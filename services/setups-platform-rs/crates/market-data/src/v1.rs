mod aggregates;
mod backup;
mod chart;
mod jobs;
mod plans;
mod targets;

use axum::{
    Json, Router,
    extract::{
        Path, Query, Request, State,
        rejection::{PathRejection, QueryRejection},
    },
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
};
use market_data::storage::{
    read::{
        Page, Purpose, Snapshot,
        coverage::{Coverage, CoverageRange, RangeQuery},
        tail::{TailError, TailQuery},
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
        .route("/admin/restore", get(backup::status).post(backup::stage))
        .route(
            "/admin/backup",
            get(backup::download).layer(axum::Extension(Arc::new(tokio::sync::Semaphore::new(1)))),
        )
        .route(
            "/chart/live",
            get(chart::snapshot).layer(axum::Extension(chart::Hub::new())),
        )
        .route(
            "/aggregates/jobs",
            get(aggregates::jobs).post(aggregates::create),
        )
        .route("/aggregates/jobs/{id}", get(aggregates::job))
        .route("/aggregates/jobs/{id}/cancel", post(aggregates::cancel))
        .route("/aggregates/live", get(aggregates::live))
        .route("/aggregates/status", get(aggregates::status))
        .route("/aggregates/targets", get(aggregates::targets))
        .route(
            "/aggregates/targets/{instrumentId}",
            axum::routing::put(aggregates::managed),
        )
        .route("/aggregates/heads", get(aggregates::heads))
        .route("/aggregates/candles", get(aggregates::read::<false>))
        .route("/aggregates/coverage", get(aggregates::read::<true>))
        .route("/backfill-jobs/{id}/cancel", post(jobs::cancel))
        .route("/gap-repairs", get(gap_repairs).post(create_repairs))
        .route("/backfill-plans", get(plans::list).post(plans::create))
        .route("/backfill-plans/{id}/retry-failed", post(plans::retry))
        .route("/backfill-plans/{id}/cancel", post(plans::cancel))
        .route("/backfill-plans/{id}/items", get(plans::items))
        .route("/backfill-plans/{id}", get(plans::detail))
        .route("/backfill-jobs/batch", post(jobs::batch))
        .route("/backfill-jobs", get(jobs::list).post(jobs::create))
        .route("/candles", get(candles))
        .route(
            "/candles/tail-batch",
            post(tail_batch).layer(axum::extract::DefaultBodyLimit::max(1024 * 1024)),
        )
        .route(
            "/collection-targets",
            get(collection_targets).put(targets::bulk),
        )
        .route(
            "/collection-targets/{id}",
            axum::routing::put(targets::single),
        )
        .route("/instruments/listing", get(listing))
        .route("/instruments", get(instruments))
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

async fn tail_batch(
    State(pool): State<PgPool>,
    body: Result<Json<TailQuery>, axum::extract::rejection::JsonRejection>,
) -> Result<([(&'static str, &'static str); 1], Vec<u8>), Failure> {
    let bad = |message: &str| (StatusCode::BAD_REQUEST, Json(json!({"error":message})));
    let Json(q) = body.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE | StatusCode::UNSUPPORTED_MEDIA_TYPE => (
            e.status(),
            Json(json!({"error":"invalid tail request body"})),
        ),
        _ => bad("invalid tail request body"),
    })?;
    if q.from_unix % 60 != 0
        || q.to_unix % 60 != 0
        || q.to_unix <= q.from_unix
        || q.to_unix.abs_diff(q.from_unix) > 1800
    {
        return Err(bad(
            "tail range must be minute-aligned, nonempty and at most 30 minutes",
        ));
    }
    if !(1..=200).contains(&q.instrument_ids.len()) || q.read_guards.len() > 200 {
        return Err(bad("invalid tail request body"));
    }
    let mut guarded = HashSet::new();
    for g in &q.read_guards {
        if !q.instrument_ids.contains(&g.instrument_id) || !guarded.insert(g.instrument_id) {
            return Err(bad(
                "readGuards require at most one entry per requested instrument",
            ));
        }
        if g.from_unix < 0
            || g.from_unix > g.to_unix
            || g.to_unix > 9_007_199_254_740_991
            || g.from_unix % 60 != 0
            || g.to_unix % 60 != 0
        {
            return Err(bad(
                "readGuard causal range must be safe, nonnegative, minute-aligned and ordered",
            ));
        }
    }
    let mut db = pool.acquire().await.map_err(database)?;
    let mut snapshot = Snapshot::begin(&mut db).await.map_err(database)?;
    let bytes = snapshot.tail_batch(&q).await.map_err(|e| match e {
        TailError::Invalid => bad("invalid tail request body"),
        TailError::TooLarge => (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({"error":"tail response exceeds byte limit"})),
        ),
        TailError::TooManyItems => (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({"error":"tail response exceeds item limit"})),
        ),
        TailError::Database(e) => database(e),
        TailError::Encoding(e) => {
            eprintln!("market-data tail encoding failure: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"internal server error"})),
            )
        }
    })?;
    snapshot.finish().await.map_err(database)?;
    Ok(([("content-type", "application/json")], bytes))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct TargetQuery {
    limit: Option<i64>,
    after_instrument_id: Option<i32>,
}

async fn collection_targets(
    State(pool): State<PgPool>,
    query: Result<Query<TargetQuery>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid collection target query"})),
        )
    };
    let Query(q) = query.map_err(|_| invalid())?;
    let limit = q.limit.unwrap_or(500);
    if !(1..=1000).contains(&limit) || q.after_instrument_id.is_some_and(|id| id < 1) {
        return Err(invalid());
    }
    let mut rows = sqlx::query_as::<
        _,
        (
            i32,
            bool,
            Option<chrono::DateTime<chrono::Utc>>,
            chrono::DateTime<chrono::Utc>,
        ),
    >(
        "SELECT instrument_id,enabled,last_collected_ts,updated_at FROM collection_targets
         WHERE instrument_id > $1 ORDER BY instrument_id LIMIT $2",
    )
    .bind(q.after_instrument_id.unwrap_or(0))
    .bind(limit + 1)
    .fetch_all(&pool)
    .await
    .map_err(database)?;
    let next = (rows.len() > limit as usize).then(|| rows[limit as usize - 1].0);
    rows.truncate(limit as usize);
    let targets: Vec<_> = rows
        .into_iter()
        .map(|(id, enabled, last, updated)| {
            json!({
                "instrumentId":id,"enabled":enabled,"lastCollectedUnix":last.map(|t|t.timestamp()),
                "updatedAt":updated.to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
            })
        })
        .collect();
    Ok(Json(
        json!({"targets":targets,"nextAfterInstrumentId":next,"onlyMissingSupported":true}),
    ))
}

#[derive(serde::Deserialize)]
struct RepairQuery {
    limit: Option<i64>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RepairBatch {
    instrument_ids: Vec<i32>,
}

async fn create_repairs(
    State(pool): State<PgPool>,
    body: Result<Json<RepairBatch>, axum::extract::rejection::JsonRejection>,
) -> Result<(StatusCode, Json<Value>), Failure> {
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid repair batch"})),
        )
    };
    let Json(RepairBatch {
        instrument_ids: ids,
    }) = body.map_err(|_| invalid())?;
    if !(1..=1000).contains(&ids.len())
        || ids.iter().any(|&id| id <= 0)
        || ids.iter().collect::<std::collections::HashSet<_>>().len() != ids.len()
    {
        return Err(invalid());
    }
    let created=sqlx::query("INSERT INTO gap_repair_jobs(instrument_id,status,gaps_processed,filled_minutes,verified_minutes,error)
        SELECT id,'queued',0,0,0,NULL FROM unnest($1::int[]) WITH ORDINALITY AS batch(id,pos)
        WHERE (SELECT count(*) FROM instruments WHERE id=ANY($1))=cardinality($1) ORDER BY pos")
        .bind(&ids).execute(&pool).await.map_err(database)?.rows_affected();
    if created == 0 {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({"error":"instrument_not_found"})),
        ));
    }
    Ok((StatusCode::ACCEPTED, Json(json!({"created":created}))))
}

async fn gap_repairs(
    State(pool): State<PgPool>,
    query: Result<Query<RepairQuery>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid gap repair limit"})),
        )
    };
    let Query(q) = query.map_err(|_| invalid())?;
    let limit = q.limit.unwrap_or(100);
    if !(1..=200).contains(&limit) {
        return Err(invalid());
    }
    let jobs = sqlx::query_scalar::<_, Value>(
        r#"SELECT jsonb_build_object(
        'id',j.id,'instrumentId',j.instrument_id,'symbol',i.symbol,'status',j.status,
        'gapsProcessed',j.gaps_processed,'filledMinutes',j.filled_minutes,
        'verifiedMinutes',j.verified_minutes,'error',j.error,
        'createdAt',to_char(j.created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
        'updatedAt',to_char(j.updated_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'))
        FROM gap_repair_jobs j JOIN instruments i ON i.id=j.instrument_id
        ORDER BY j.id DESC LIMIT $1"#,
    )
    .bind(limit)
    .fetch_all(&pool)
    .await
    .map_err(database)?;
    Ok(Json(json!({"jobs":jobs})))
}

#[derive(Clone)]
pub(crate) struct Listing(
    pub reqwest::Client,
    pub reqwest::Url,
    pub std::sync::Arc<market_data::bybit::gate::Gate>,
);

async fn listing(
    State(pool): State<PgPool>,
    source: Option<axum::Extension<Listing>>,
) -> Result<Json<Value>, Failure> {
    let Some(axum::Extension(Listing(client, base, gate))) = source else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"exchange_listing_unavailable"})),
        ));
    };
    let symbols =
        market_data::bybit::linear_perpetual_usdt_symbols(&client, &base, &gate, Some(&pool))
            .await
            .map_err(|error| {
                use market_data::bybit::ListingError;
                let error = match error {
                    ListingError::Transport(e) => ListingError::Transport(e.without_url()),
                    other => other,
                };
                eprintln!("exchange listing fetch failed: {error:?}");
                (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error":"exchange_listing_failed"})),
                )
            })?;
    let mut db = pool.acquire().await.map_err(database)?;
    let rows =
        market_data::storage::instruments::ensure_instruments(&mut db, "bybit", "linear", &symbols)
            .await
            .map_err(database)?;
    let instruments:Vec<_>=rows.into_iter().map(|row|json!({"id":row.id,"exchange":"bybit","category":"linear","symbol":row.symbol,"status":row.status})).collect();
    Ok(Json(json!({"instruments":instruments})))
}

async fn instruments(State(pool): State<PgPool>) -> Result<Json<Value>, Failure> {
    let rows = sqlx::query_scalar::<_, Value>(
        "SELECT jsonb_build_object('id',i.id,'exchange',e.code,'category',i.category,
                                   'symbol',i.symbol,'status',i.status)
         FROM instruments i JOIN exchanges e ON e.id=i.exchange_id
         ORDER BY e.code,i.symbol",
    )
    .fetch_all(&pool)
    .await
    .map_err(database)?;
    Ok(Json(json!({"instruments":rows})))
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

    async fn tail(app: &Router, body: &Value, key: &str, status: u16) -> Value {
        post_json(app, "/v1/candles/tail-batch", body, key, status).await
    }

    pub(super) async fn post_json(
        app: &Router,
        path: &str,
        body: &Value,
        key: &str,
        status: u16,
    ) -> Value {
        let req = Request::post(path)
            .header("content-type", "application/json")
            .header("x-api-key", key)
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = app.clone().oneshot(req).await.unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()["content-type"], "application/json");
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap()
    }

    pub(super) async fn probe(app: &Router, path: &str, keys: &[&str], status: u16) -> Value {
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
        serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap()
    }

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
    async fn collection_writes() -> Result<(), sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .after_connect(|db, _| {
                Box::pin(async move {
                    sqlx::query("SET search_path=md_put").execute(db).await?;
                    Ok(())
                })
            })
            .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await?;
        sqlx::query("CREATE SCHEMA md_put").execute(&pool).await?;
        market_data::migrations::run(&mut *pool.acquire().await?).await?;
        sqlx::raw_sql("INSERT INTO exchanges(code,name) VALUES ('bybit','Bybit'); INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','A'),(1,'linear','B')").execute(&pool).await?;
        let app = crate::app(pool.clone(), "test", Default::default());
        let put = |suffix: &str, body: Value, key: &str, status: u16| {
            let req = Request::put(format!("/v1/collection-targets{suffix}"))
                .header("x-api-key", key)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            let router = app.clone();
            async move {
                let res = router.oneshot(req).await.unwrap();
                assert_eq!(res.status(), status);
                serde_json::from_slice::<Value>(&to_bytes(res.into_body(), 8192).await.unwrap())
                    .unwrap()
            }
        };
        put("/1", json!({"enabled":true}), "wrong", 401).await;
        put(
            "",
            json!({"instrumentIds":[1,1],"enabled":true}),
            "test",
            400,
        )
        .await;
        put(
            "",
            json!({"instrumentIds":[1,3],"enabled":true}),
            "test",
            404,
        )
        .await;
        assert_eq!(
            probe(&app, "/v1/collection-targets", &["test"], 200).await["targets"],
            json!([])
        );
        let missing = json!({"instrumentIds":[2,1],"enabled":true,"onlyMissing":true});
        let (admin, bulk) = tokio::join!(
            put("/1", json!({"enabled":false}), "test", 200),
            put("", missing.clone(), "test", 200)
        );
        assert_eq!(admin, json!({"instrumentId":1,"enabled":false}));
        assert!(matches!(bulk["updated"].as_i64(), Some(1 | 2)));
        assert_eq!(put("", missing, "test", 200).await["updated"], 0);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM aggregation_targets WHERE enabled=(instrument_id=2)"
            )
            .fetch_one(&pool)
            .await?,
            22
        );
        sqlx::raw_sql("WITH jobs AS (INSERT INTO aggregation_jobs(id,instrument_id,kind,idempotency_key,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,status,lease_token,lease_until)
            SELECT gen_random_uuid(),2,k,key,'test',ARRAY['15m'],0,60,0,60,0,gen_random_uuid(),'running',gen_random_uuid(),now() FROM (VALUES ('live','live'),('history','live-warmup:window:test'),('history','manual')) t(k,key) RETURNING id)
            INSERT INTO aggregation_fences(job_id,instrument_id,from_unix,to_unix) SELECT id,2,0,60 FROM jobs").execute(&pool).await?;
        assert_eq!(
            put(
                "",
                json!({"instrumentIds":[2],"enabled":false}),
                "test",
                200
            )
            .await["updated"],
            1
        );
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM aggregation_jobs WHERE status='cancelled' AND lease_token IS NULL AND lease_until IS NULL").fetch_one(&pool).await?,2);
        assert_eq!(
            sqlx::query_scalar::<_, String>(
                "SELECT idempotency_key FROM aggregation_jobs JOIN aggregation_fences ON job_id=id"
            )
            .fetch_all(&pool)
            .await?,
            ["manual"]
        );
        use market_data::storage::targets::reconcile_collection_targets;
        sqlx::raw_sql("INSERT INTO instruments(exchange_id,category,symbol) SELECT 1,'linear','S'||n FROM generate_series(3,129) n;
            INSERT INTO collection_targets(instrument_id,enabled) SELECT n,true FROM generate_series(3,128) n;
            DELETE FROM aggregation_targets WHERE instrument_id IN (1,2);
            INSERT INTO aggregation_targets(instrument_id,timeframe,enabled) VALUES(129,'1h',true)").execute(&pool).await?;
        let mut admin = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
            .execute(&mut *admin)
            .await?;
        sqlx::query("UPDATE collection_targets SET enabled=false WHERE instrument_id=3")
            .execute(&mut *admin)
            .await?;
        let release = async move {
            while !sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND objid=716243921 AND NOT granted)").fetch_one(&mut *admin).await? {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            admin.commit().await
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::try_join!(reconcile_collection_targets(&pool), release)
        })
        .await
        .unwrap()?;
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM aggregation_targets WHERE instrument_id<=128 AND enabled=(instrument_id>3)").fetch_one(&pool).await?,128*11);
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT enabled FROM aggregation_targets WHERE instrument_id=129"
            )
            .fetch_one(&pool)
            .await?
        );
        reconcile_collection_targets(&pool).await?;
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM aggregation_targets WHERE instrument_id=129 AND NOT enabled"
            )
            .fetch_one(&pool)
            .await?,
            11
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM collection_targets")
                .fetch_one(&pool)
                .await?,
            128
        );
        sqlx::query("DROP SCHEMA md_put CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn protected_before_database_access() {
        let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
        pool.close().await;
        for keys in [" , ", "first, second ,"] {
            let app = crate::app(pool.clone(), keys, Default::default());
            for path in [
                "/v1/candles?instrumentId=1&fromUnix=0&toUnix=120",
                "/v1/gap-repairs",
                "/v1/backfill-plans",
                "/v1/backfill-jobs",
                "/v1/collection-targets",
                "/v1/instruments/listing",
                "/v1/instruments",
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
        let app = crate::app(pool.clone(), "first, second ,", Default::default());
        assert_eq!(
            probe(&app, "/v1/instruments", &["first"], 200).await,
            json!({"instruments":[]})
        );
        sqlx::raw_sql("INSERT INTO exchanges(code,name) VALUES ('bybit','Bybit'); INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','A')").execute(&pool).await?;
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
        let chart = "/v1/chart/live?instrumentId=1";
        probe(&app, chart, &[], 401).await;
        assert_eq!(
            probe(&app, chart, &["first"], 200).await["reason"],
            "ingest_disabled"
        );
        probe(
            &app,
            "/v1/chart/live?instrumentId=2147483647",
            &["first"],
            404,
        )
        .await;
        aggregates::test_page(&app, &pool).await?;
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
        let mut batch = json!({"instrumentIds":[1,2],"fromUnix":0,"toUnix":180,"readGuards":[{"instrumentId":1,"fromUnix":0,"toUnix":240}]});
        tail(&app, &batch, "wrong", 401).await;
        tail(&app, &batch, "first", 400).await;
        batch["readGuards"][0]["previous"] = Value::Null;
        let body = tail(&app, &batch, "first", 200).await;
        assert_eq!(body["instruments"][1]["status"], "not_found");
        assert_eq!(body["instruments"][0]["candles"][0], first["candles"][0]);
        let token = &body["instruments"][0]["readGuard"]["token"];
        assert!(token.is_object());
        batch["readGuards"][0]["previous"] = token.clone();
        assert_eq!(
            tail(&app, &batch, "first", 200).await["instruments"][0]["readGuard"]["status"],
            "valid"
        );
        let mut late = rows[0].clone();
        late.open_time = chrono::DateTime::from_timestamp(180, 0).unwrap();
        market_data::storage::insert_candle_batch(&mut *pool.acquire().await?, &[late], None)
            .await?;
        assert_eq!(
            tail(&app, &batch, "first", 200).await["instruments"][0]["readGuard"]["status"],
            "invalid"
        );
        sqlx::query("UPDATE candles SET source=repeat('x',3000000) WHERE instrument_id=1")
            .execute(&pool)
            .await?;
        assert_eq!(
            tail(&app, &batch, "first", 413).await,
            json!({"error":"tail response exceeds byte limit"})
        );
        sqlx::raw_sql(
            "INSERT INTO exchanges(code,name) VALUES ('alpha','Alpha');
            INSERT INTO instruments(exchange_id,category,symbol,status) VALUES
            (2,'linear','Z','Trading'),(2,'linear','B','Closed')",
        )
        .execute(&pool)
        .await?;
        let catalog = probe(&app, "/v1/instruments", &["second"], 200).await;
        let items = catalog["instruments"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(
            items[0],
            json!({"id":3,"exchange":"alpha","category":"linear","symbol":"B","status":"Closed"})
        );
        assert_eq!(items[1]["symbol"], "Z");
        assert_eq!(items[2]["symbol"], "A");
        let url = "/v1/collection-targets";
        assert_eq!(
            probe(&app, url, &["first"], 200).await,
            json!({"targets":[],"nextAfterInstrumentId":null,"onlyMissingSupported":true})
        );
        sqlx::query("INSERT INTO collection_targets(instrument_id,enabled,last_collected_ts,updated_at) VALUES (3,true,to_timestamp(120),now()),(1,false,NULL,to_timestamp(0))").execute(&pool).await?;
        let page = probe(&app, &format!("{url}?limit=1"), &["first"], 200).await;
        assert_eq!(
            page["targets"],
            json!([{"instrumentId":1,"enabled":false,"lastCollectedUnix":null,"updatedAt":"1970-01-01T00:00:00.000Z"}])
        );
        assert_eq!(page["nextAfterInstrumentId"], 1);
        let last = probe(
            &app,
            &format!("{url}?afterInstrumentId=1&limit=1"),
            &["second"],
            200,
        )
        .await;
        assert_eq!(last["targets"][0]["instrumentId"], 3);
        assert_eq!(last["targets"][0]["lastCollectedUnix"], 120);
        assert_eq!(last.get("nextAfterInstrumentId"), Some(&Value::Null));
        for bad in [
            "afterInstrumentId=0",
            "afterInstrumentId=2147483648",
            "limit=0",
            "limit=1001",
        ] {
            probe(&app, &format!("{url}?{bad}"), &["first"], 400).await;
        }
        let repairs = "/v1/gap-repairs";
        assert_eq!(
            probe(&app, repairs, &["first"], 200).await,
            json!({"jobs":[]})
        );
        sqlx::query("INSERT INTO gap_repair_jobs(instrument_id,status,gaps_processed,filled_minutes,verified_minutes,error,created_at,updated_at)
            SELECT 1,CASE WHEN n=101 THEN 'failed' ELSE 'done' END,2,7,13,CASE WHEN n=101 THEN 'timeout' END,to_timestamp(0),to_timestamp(60)
            FROM generate_series(1,101) n ORDER BY n").execute(&pool).await?;
        let symbol: String = sqlx::query_scalar("SELECT symbol FROM instruments WHERE id=1")
            .fetch_one(&pool)
            .await?;
        assert_eq!(
            probe(&app, "/v1/gap-repairs?limit=1", &["first"], 200).await,
            json!({"jobs":[{"id":101,"instrumentId":1,"symbol":symbol,"status":"failed","gapsProcessed":2,"filledMinutes":7,"verifiedMinutes":13,"error":"timeout","createdAt":"1970-01-01T00:00:00.000Z","updatedAt":"1970-01-01T00:01:00.000Z"}]})
        );
        let page = probe(&app, repairs, &["second"], 200).await;
        assert_eq!(page["jobs"].as_array().unwrap().len(), 100);
        assert_eq!(page["jobs"][99]["id"], 2);
        for bad in ["0", "201", "bad"] {
            probe(&app, &format!("{repairs}?limit={bad}"), &["first"], 400).await;
        }
        let batch = json!({"instrumentIds":[3,1]});
        post_json(&app, repairs, &batch, "wrong", 401).await;
        for ids in [vec![], vec![1, 1], vec![0], (1..=1001).collect()] {
            post_json(&app, repairs, &json!({"instrumentIds":ids}), "first", 400).await;
        }
        assert_eq!(
            post_json(
                &app,
                repairs,
                &json!({"instrumentIds":[1,999]}),
                "first",
                404
            )
            .await,
            json!({"error":"instrument_not_found"})
        );
        assert_eq!(
            post_json(&app, repairs, &batch, "first", 202).await,
            json!({"created":2})
        );
        let rows=sqlx::query_as::<_,(i32,bool)>("SELECT instrument_id,status='queued' AND gaps_processed=0 AND filled_minutes=0 AND verified_minutes=0 AND error IS NULL FROM gap_repair_jobs WHERE id>101 ORDER BY id").fetch_all(&pool).await?;
        assert_eq!(rows, [(3, true), (1, true)]);
        let path = "/v1/instruments/listing";
        assert_eq!(
            probe(&app, path, &["first"], 503).await,
            json!({"error":"exchange_listing_unavailable"})
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base =
            reqwest::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let upstream=Router::new().route("/v5/market/instruments-info",get(move ||{
            let n=calls.fetch_add(1,std::sync::atomic::Ordering::Relaxed);
            async move {use axum::response::IntoResponse; match n {
                2=>Json(json!({"retCode":10006})).into_response(),
                3=>StatusCode::BAD_GATEWAY.into_response(),
                5=>StatusCode::FORBIDDEN.into_response(),
                6..=usize::MAX=>(StatusCode::TOO_MANY_REQUESTS,[("retry-after","60")]).into_response(),
                _=>Json(json!({"retCode":0,"result":{"list":[{"symbol":"ABCUSDT","status":"Trading","contractType":"LinearPerpetual","quoteCoin":"USDT"}]}})).into_response()
            }}
        }));
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        let gate = std::sync::Arc::new(
            market_data::bybit::gate::Gate::restore(
                &mut *pool.acquire().await?,
                Default::default(),
            )
            .await?,
        );
        let app = app.layer(axum::Extension(Listing(
            reqwest::Client::builder().no_proxy().build().unwrap(),
            base,
            gate.clone(),
        )));
        probe(&app, path, &[], 401).await;
        let mut expected = probe(&app, path, &["first"], 200).await;
        let id = expected["instruments"][0]["id"].as_i64().unwrap() as i32;
        assert_eq!(
            expected,
            json!({"instruments":[{"id":id,"exchange":"bybit","category":"linear","symbol":"ABCUSDT","status":"active"}]})
        );
        sqlx::query("UPDATE instruments SET status='delisted' WHERE id=$1")
            .bind(id)
            .execute(&pool)
            .await?;
        expected["instruments"][0]["status"] = json!("delisted");
        assert_eq!(probe(&app, path, &["first"], 200).await, expected);
        use tokio::time::{Duration, timeout};
        let started = tokio::time::Instant::now();
        assert_eq!(probe(&app, path, &["first"], 200).await, expected);
        assert!(started.elapsed() >= Duration::from_millis(900));
        assert_eq!(
            timeout(Duration::from_secs(2), probe(&app, path, &["first"], 502))
                .await
                .unwrap(),
            json!({"error":"exchange_listing_failed"})
        );
        let mut pending = std::pin::pin!(probe(&app, path, &["first"], 502));
        assert!(timeout(Duration::from_secs(1), &mut pending).await.is_err());
        assert!(sqlx::query_scalar::<_,bool>("SELECT (value->>'cooldownUntilIso')::timestamptz>now()+interval '50 seconds' FROM service_state WHERE key='bybit_gate'").fetch_one(&pool).await?);
        gate.stop();
        timeout(Duration::from_secs(1), pending).await.unwrap();
        server.abort();
        let _ = server.await;
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM instruments WHERE id=$1")
                .bind(id)
                .fetch_one(&pool)
                .await?,
            "delisted"
        );
        sqlx::query("DROP SCHEMA md_http CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
