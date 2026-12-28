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
        Snapshot,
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
    async fn coverage_http() -> Result<(), sqlx::Error> {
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
        sqlx::query("DROP SCHEMA md_http CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
