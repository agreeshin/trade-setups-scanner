use axum::{
    Json, Router,
    extract::{
        Path, Query, Request, State,
        rejection::{PathRejection, QueryRejection},
    },
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
    routing::get,
};
use market_data::storage::{
    read::{
        Page, Purpose, Snapshot,
        coverage::{Coverage, CoverageRange, RangeQuery},
    },
    summaries::coverage_summaries,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use std::{collections::HashSet, sync::Arc};

type Failure = (StatusCode, Json<Value>);
type Keys = Arc<HashSet<String>>;

pub fn routes(keys: &str) -> Router<PgPool> {
    let keys: Keys = Arc::new(
        keys.split(',')
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(str::to_owned)
            .collect(),
    );
    Router::new()
        .route("/candles", get(candles))
        .route("/instruments/coverage-summary", get(summary))
        .route("/instruments/{id}/coverage", get(coverage))
        .route("/instruments/{id}/coverage-range", get(range))
        .route_layer(middleware::from_fn_with_state(keys, authorize))
}

async fn authorize(
    State(keys): State<Keys>,
    request: Request,
    next: Next,
) -> Result<Response, Failure> {
    let mut values = request.headers().get_all("x-api-key").iter();
    let key = values.next().and_then(|v| v.to_str().ok());
    if values.next().is_some() || !key.is_some_and(|k| keys.contains(k)) {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"unauthorized"})),
        ));
    }
    Ok(next.run(request).await)
}

fn invalid() -> Failure {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error":"invalid coverage range or split"})),
    )
}

fn database(error: sqlx::Error) -> Failure {
    let code = error.as_database_error().and_then(|e| e.code());
    eprintln!("market-data v1 database failure sqlstate={code:?}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({"error":"internal server error"})),
    )
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct CandleQuery {
    instrument_id: i32,
    from_unix: i64,
    to_unix: i64,
    after_unix: Option<i64>,
    limit: Option<usize>,
}

async fn candles(
    State(pool): State<PgPool>,
    query: Result<Query<CandleQuery>, QueryRejection>,
) -> Result<Json<Page>, Failure> {
    let invalid_query = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid candle query"})),
        )
    };
    let Query(q) = query.map_err(|_| invalid_query())?;
    if q.limit.is_some_and(|n| !(1..=5000).contains(&n)) {
        return Err(invalid_query());
    }
    let from = chrono::DateTime::from_timestamp(q.from_unix, 0).ok_or_else(invalid_query)?;
    let to = chrono::DateTime::from_timestamp(q.to_unix, 0).ok_or_else(invalid_query)?;
    let mut db = pool.acquire().await.map_err(database)?;
    let mut snapshot = Snapshot::begin(&mut db).await.map_err(database)?;
    let page = snapshot
        .page(
            q.instrument_id,
            from,
            to,
            q.after_unix,
            q.limit,
            Purpose::Standard,
        )
        .await
        .map_err(|e| match e {
            sqlx::Error::InvalidArgument(_) => invalid_query(),
            other => database(other),
        })?;
    snapshot.finish().await.map_err(database)?;
    Ok(Json(page))
}

async fn summary(State(pool): State<PgPool>) -> Result<Json<Value>, Failure> {
    let mut db = pool.acquire().await.map_err(database)?;
    let rows = coverage_summaries(&mut db).await.map_err(database)?;
    Ok(Json(json!({"instruments":rows})))
}

async fn coverage(
    State(pool): State<PgPool>,
    path: Result<Path<i32>, PathRejection>,
) -> Result<Json<Coverage>, Failure> {
    let Path(id) = path.map_err(|_| invalid())?;
    let mut db = pool.acquire().await.map_err(database)?;
    let mut snapshot = Snapshot::begin(&mut db).await.map_err(database)?;
    let result = snapshot.coverage(id).await.map_err(database)?;
    snapshot.finish().await.map_err(database)?;
    Ok(Json(result))
}

async fn range(
    State(pool): State<PgPool>,
    path: Result<Path<i32>, PathRejection>,
    query: Result<Query<RangeQuery>, QueryRejection>,
) -> Result<Json<CoverageRange>, Failure> {
    let Path(id) = path.map_err(|_| invalid())?;
    let Query(q) = query.map_err(|_| invalid())?;
    let mut db = pool.acquire().await.map_err(database)?;
    let mut snapshot = Snapshot::begin(&mut db).await.map_err(database)?;
    let result = snapshot.coverage_range(id, &q).await.map_err(|e| match e {
        sqlx::Error::InvalidArgument(_) => invalid(),
        other => database(other),
    })?;
    snapshot.finish().await.map_err(database)?;
    result.map(Json).ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"instrument not found"})),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use tower::ServiceExt;

    async fn probe(app: &Router, path: &str, keys: &[&str], status: u16) -> Value {
        let mut req = Request::get(path);
        for key in keys {
            req = req.header("x-api-key", *key);
        }
        let response = app
            .clone()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{path}");
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap()
    }

    #[tokio::test]
    async fn protected_before_database_access() {
        let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
        pool.close().await;
        for keys in [" , ", "first, second ,"] {
            let app = crate::app(pool.clone(), keys);
            for path in [
                "/v1/candles?instrumentId=1&fromUnix=0&toUnix=120",
                "/v1/instruments/coverage-summary",
                "/v1/instruments/1/coverage",
                "/v1/instruments/1/coverage-range?fromUnix=0&toUnix=120&splitUnix=60",
            ] {
                for headers in [&[][..], &["wrong"], &[""], &["first", "wrong"]] {
                    assert_eq!(
                        probe(&app, path, headers, 401).await,
                        json!({"error":"unauthorized"})
                    );
                }
                if keys == " , " {
                    probe(&app, path, &["first"], 401).await;
                }
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
    async fn coverage_and_candles_http() -> Result<(), sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await?;
        sqlx::raw_sql("CREATE SCHEMA md_http; SET search_path=md_http")
            .execute(&pool)
            .await?;
        market_data::migrations::run(&mut *pool.acquire().await?).await?;
        sqlx::raw_sql("INSERT INTO exchanges(code,name) VALUES ('bybit','Bybit'); INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','A')").execute(&pool).await?;
        let app = crate::app(pool.clone(), "first, second ,");
        let list = probe(&app, "/v1/instruments/coverage-summary", &["second"], 200).await;
        assert_eq!(list["instruments"][0]["summaryStatus"], "fresh");
        assert_eq!(
            probe(&app, "/v1/instruments/1/coverage", &["first"], 200).await,
            json!({"instrumentId":1,"totalCandles":0,"firstMinuteUnix":null,"lastMinuteUnix":null,"intervals":[],"gaps":[]})
        );
        let url = "/v1/instruments/1/coverage-range?fromUnix=0&toUnix=120&splitUnix=60";
        let body = probe(&app, url, &["first"], 200).await;
        assert_eq!(body["gaps"], json!([{"fromUnix":0,"toUnix":120}]));
        assert_eq!(body["limit"], 50);
        assert_eq!(
            probe(&app, &url.replace("/1/", "/2/"), &["first"], 404).await,
            json!({"error":"instrument not found"})
        );
        for bad in [
            format!("{url}&limit=101"),
            url.replace("splitUnix=60", "splitUnix=121"),
            url.replace("/1/", "/bad/"),
            url.replace("fromUnix=0", "fromUnix=1.5"),
        ] {
            probe(&app, &bad, &["second"], 400).await;
        }
        let rows = [0, 60, 120].map(|at| market_data::storage::Observation {
            instrument_id: 1,
            open_time: chrono::DateTime::from_timestamp(at, 0).unwrap(),
            open: "100".into(),
            high: "105".into(),
            low: "98".into(),
            close: "100.000000000000000001".into(),
            volume: "1.50".into(),
            quote_turnover: "150.25".into(),
        });
        market_data::storage::insert_candle_batch(&mut *pool.acquire().await?, &rows, None).await?;
        let url = "/v1/candles?instrumentId=1&fromUnix=0&toUnix=120";
        let first = probe(&app, &format!("{url}&limit=1"), &["first"], 200).await;
        assert_eq!(
            first,
            json!({"candles":[{"instrumentId":1,"openTimeUnix":0,"open":"100","high":"105","low":"98","close":"100.000000000000000001","volume":"1.50","quoteTurnover":"150.25","source":"bybit"}],"nextCursorUnix":0})
        );
        let last = probe(&app, &format!("{url}&afterUnix=0"), &["second"], 200).await;
        assert_eq!(last["candles"].as_array().unwrap().len(), 1);
        assert_eq!(last["candles"][0]["openTimeUnix"], 60);
        assert_eq!(last.get("nextCursorUnix"), Some(&Value::Null));
        assert_eq!(
            probe(
                &app,
                &format!("{url}&afterUnix=60&limit=5000"),
                &["first"],
                200
            )
            .await,
            json!({"candles":[],"nextCursorUnix":null})
        );
        for bad in [
            "limit=0",
            "limit=5001",
            "afterUnix=1.5",
            "afterUnix=9223372036854775807",
        ] {
            probe(&app, &format!("{url}&{bad}"), &["first"], 400).await;
        }
        sqlx::query("DROP SCHEMA md_http CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
