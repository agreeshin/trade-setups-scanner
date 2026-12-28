use super::{Failure, database};
use axum::{
    Json,
    extract::{Query, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
};
use market_data::storage::backfill::{AdmissionError, Limits, request_backfill};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;

pub(super) fn caller(headers: &HeaderMap) -> String {
    format!("api:{:x}", Sha256::digest(headers["x-api-key"].as_bytes()))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Create {
    instrument_id: i32,
    from_unix: i64,
    to_unix: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Batch {
    instrument_ids: Vec<i32>,
    from_unix: i64,
    to_unix: i64,
}

pub(super) async fn batch(
    State(pool): State<PgPool>,
    axum::Extension(limits): axum::Extension<Limits>,
    headers: HeaderMap,
    body: Result<Json<Batch>, axum::extract::rejection::JsonRejection>,
) -> Result<(StatusCode, Json<Value>), Failure> {
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid backfill batch"})),
        )
    };
    let Json(Batch {
        instrument_ids: ids,
        from_unix,
        to_unix,
    }) = body.map_err(|_| invalid())?;
    if !(1..=1000).contains(&ids.len())
        || ids.iter().any(|&id| id <= 0)
        || ids.iter().collect::<std::collections::HashSet<_>>().len() != ids.len()
    {
        return Err(invalid());
    }
    let (from, to) = range(from_unix, to_unix)?;
    let found: i64 = sqlx::query_scalar("SELECT count(*) FROM instruments WHERE id=ANY($1)")
        .bind(&ids)
        .fetch_one(&pool)
        .await
        .map_err(database)?;
    if found != ids.len() as i64 {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({"error":"instrument_not_found"})),
        ));
    }
    let owner = caller(&headers);
    let mut jobs = Vec::new();
    let mut result = json!({});
    for &id in &ids {
        let mut db = pool.acquire().await.map_err(database)?;
        match submit_job(&mut db, id, from, to, &owner, limits).await {
            Ok(job) => jobs.push(job),
            Err((StatusCode::TOO_MANY_REQUESTS, Json(limit))) => {
                result["limit"] = limit;
                break;
            }
            Err(e) => return Err(e),
        }
    }
    result["created"] = json!(jobs.len());
    result["declined"] = json!(ids.len() - jobs.len());
    result["jobs"] = Value::Array(jobs);
    Ok((StatusCode::ACCEPTED, Json(result)))
}

pub(super) async fn create(
    State(pool): State<PgPool>,
    axum::Extension(limits): axum::Extension<Limits>,
    headers: HeaderMap,
    body: Result<Json<Create>, axum::extract::rejection::JsonRejection>,
) -> Result<(StatusCode, Json<Value>), Failure> {
    let Json(Create {
        instrument_id: id,
        from_unix: lo,
        to_unix: hi,
    }) = body.map_err(|_| invalid_range())?;
    if id <= 0 {
        return Err(invalid_range());
    }
    let (from, to) = range(lo, hi)?;
    let mut db = pool.acquire().await.map_err(database)?;
    if !sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT FROM instruments WHERE id=$1)")
        .bind(id)
        .fetch_one(&mut *db)
        .await
        .map_err(database)?
    {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({"error":"instrument_not_found"})),
        ));
    }
    let job = submit_job(&mut db, id, from, to, &caller(&headers), limits).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({"job":job}))))
}

fn invalid_range() -> Failure {
    (
        StatusCode::BAD_REQUEST,
        Json(
            json!({"error":"invalid_range: require closed minutes in [fromUnix,toUnix), maximum 1830 days"}),
        ),
    )
}
type Timestamp = chrono::DateTime<chrono::Utc>;
pub(super) fn range(lo: i64, hi: i64) -> Result<(Timestamp, Timestamp), Failure> {
    if lo < 0
        || hi <= lo
        || lo % 60 != 0
        || hi % 60 != 0
        || hi > chrono::Utc::now().timestamp()
        || hi - lo > 1830 * 86400
    {
        return Err(invalid_range());
    }
    Ok((
        Timestamp::from_timestamp(lo, 0).ok_or_else(invalid_range)?,
        Timestamp::from_timestamp(hi - 60, 0).ok_or_else(invalid_range)?,
    ))
}

async fn submit_job(
    db: &mut sqlx::PgConnection,
    id: i32,
    from: Timestamp,
    to: Timestamp,
    owner: &str,
    limits: Limits,
) -> Result<Value, Failure> {
    let job_id=request_backfill(db,id,from,to,owner,limits).await.map_err(|e|match e{
        AdmissionError::Database(e)=>database(e),
        AdmissionError::Limit{resource,limit,requested}=>(StatusCode::TOO_MANY_REQUESTS,Json(json!({"error":format!("resource_limit_exceeded:{resource}:{requested}:{limit}"),"resource":resource,"requested":requested,"limit":limit})))
    })?;
    read_job(db, job_id, owner).await
}

pub(super) async fn cancel(
    State(pool): State<PgPool>,
    headers: HeaderMap,
    path: Result<axum::extract::Path<i32>, axum::extract::rejection::PathRejection>,
) -> Result<Json<Value>, Failure> {
    let id = path.ok().map(|p| p.0).filter(|id| *id > 0).ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid job id"})),
        )
    })?;
    let owner = caller(&headers);
    let mut tx = pool.begin().await.map_err(database)?;
    // Serialize ownership changes with admission, including revival of cancel_requested jobs.
    sqlx::query("SELECT pg_advisory_xact_lock(72423413)")
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    let (direct, plan) = sqlx::query_as::<_, (bool, bool)>(
        "SELECT $2=ANY(requested_by),
        EXISTS(SELECT FROM unnest(requested_by) interest WHERE starts_with(interest,$2||':plan:'))
        FROM backfill_jobs WHERE id=$1 FOR UPDATE",
    )
    .bind(id)
    .bind(&owner)
    .fetch_optional(&mut *tx)
    .await
    .map_err(database)?
    .ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"job_not_found"})),
        )
    })?;
    if direct {
        sqlx::query("UPDATE backfill_jobs SET requested_by=array_remove(requested_by,$2),
            status=CASE WHEN cardinality(array_remove(requested_by,$2))=0 THEN 'cancel_requested' ELSE status END,
            updated_at=statement_timestamp() WHERE id=$1 AND status IN ('queued','running','cancel_requested')")
            .bind(id).bind(&owner).execute(&mut *tx).await.map_err(database)?;
    } else if plan {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({"error":"managed_by_history_plan"})),
        ));
    }
    let job = read_job(&mut tx, id, &owner).await?;
    tx.commit().await.map_err(database)?;
    Ok(Json(json!({"job":job})))
}

async fn read_job(db: &mut sqlx::PgConnection, job_id: i32, owner: &str) -> Result<Value, Failure> {
    let job:Value=sqlx::query_scalar("SELECT jsonb_build_object('id',id,'instrumentId',instrument_id,'status',status,'error',left(error,1000),
        'fromUnix',extract(epoch FROM from_ts)::bigint,'toUnix',extract(epoch FROM to_ts)::bigint+60,
        'checkpointUnix',extract(epoch FROM checkpoint_ts)::bigint,
        'createdAt',to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'),
        'updatedAt',to_char(updated_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'),
        'requestedByCaller',$2=ANY(requested_by)) FROM backfill_jobs WHERE id=$1").bind(job_id).bind(owner).fetch_one(&mut *db).await.map_err(database)?;
    Ok(job)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ListQuery {
    limit: Option<i64>,
    before_id: Option<i32>,
    instrument_id: Option<i32>,
}

pub(super) async fn list(
    State(pool): State<PgPool>,
    headers: HeaderMap,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Result<Json<Value>, Failure> {
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid backfill jobs query"})),
        )
    };
    let Query(q) = query.map_err(|_| invalid())?;
    let limit = q.limit.unwrap_or(50);
    if !(1..=200).contains(&limit)
        || q.before_id.is_some_and(|id| id < 1)
        || q.instrument_id.is_some_and(|id| id < 1)
    {
        return Err(invalid());
    }
    let caller = caller(&headers);
    let result = sqlx::query_scalar(include_str!("jobs.sql"))
        .bind(caller)
        .bind(q.before_id)
        .bind(q.instrument_id)
        .bind(limit)
        .fetch_one(&pool)
        .await
        .map_err(database)?;
    Ok(Json(result))
}

#[cfg(test)]
mod tests {
    use super::super::tests::probe;
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
    async fn job_pages_and_callers() -> Result<(), sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await?;
        sqlx::raw_sql("CREATE SCHEMA md_jobs; SET search_path=md_jobs")
            .execute(&pool)
            .await?;
        market_data::migrations::run(&mut *pool.acquire().await?).await?;
        let app = crate::app(
            pool.clone(),
            "first,second",
            Limits {
                jobs: 2,
                ..Default::default()
            },
        );
        let path = "/v1/backfill-jobs";
        assert_eq!(probe(&app, path, &["first"], 200).await["jobs"], json!([]));
        sqlx::raw_sql("INSERT INTO exchanges(code,name) VALUES ('bybit','Bybit');
            INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','A'),(1,'linear','B');
            INSERT INTO backfill_jobs(instrument_id,from_ts,to_ts,status,checkpoint_ts,error,requested_by,created_at,updated_at)
            SELECT id,to_timestamp(0),to_timestamp(120),s,to_timestamp(60),repeat('x',1005),
            ARRAY['continuous','api:'||encode(sha256('first'::bytea),'hex')],to_timestamp(0),to_timestamp(60)
            FROM (VALUES(1,'done'),(2,'queued'),(1,'failed')) t(id,s)").execute(&pool).await?;
        let page = probe(
            &app,
            "/v1/backfill-jobs?instrumentId=1&limit=1",
            &["first"],
            200,
        )
        .await;
        assert_eq!(
            page,
            json!({"jobs":[{"id":3,"instrumentId":1,"fromUnix":0,"toUnix":180,"checkpointUnix":60,"error":"x".repeat(1000),"status":"failed","createdAt":"1970-01-01T00:00:00.000Z","updatedAt":"1970-01-01T00:01:00.000Z","requestedByCaller":true}],"nextBeforeId":3,"counts":{"queued":1,"running":0,"done":1,"cancel_requested":0,"cancelled":0,"failed":1}})
        );
        let next = probe(
            &app,
            "/v1/backfill-jobs?instrumentId=1&beforeId=3",
            &["second"],
            200,
        )
        .await;
        assert_eq!(next["jobs"][0]["id"], 1);
        assert_eq!(next["jobs"][0]["requestedByCaller"], false);
        assert_eq!(next["counts"], page["counts"]);
        assert_eq!(next.get("nextBeforeId"), Some(&Value::Null));
        for bad in ["limit=201", "instrumentId=0", "beforeId=-1"] {
            probe(&app, &format!("{path}?{bad}"), &["first"], 400).await;
        }
        use axum::{
            body::{Body, to_bytes},
            http::Request,
        };
        use tower::ServiceExt;
        let submit = |id: i32, lo: i64, hi: i64, key: &str, status: u16| {
            let req = Request::post(path)
                .header("content-type", "application/json")
                .header("x-api-key", key)
                .body(Body::from(
                    json!({"instrumentId":id,"fromUnix":lo,"toUnix":hi}).to_string(),
                ))
                .unwrap();
            let router = app.clone();
            async move {
                let res = router.oneshot(req).await.unwrap();
                assert_eq!(res.status(), status);
                serde_json::from_slice::<Value>(&to_bytes(res.into_body(), 8192).await.unwrap())
                    .unwrap()
            }
        };
        submit(1, 0, 180, "wrong", 401).await;
        submit(1, 1, 180, "first", 400).await;
        submit(1, 0, 253402300740, "first", 400).await;
        submit(3, 0, 180, "first", 404).await;
        let created = submit(1, 0, 180, "first", 202).await;
        assert_eq!(
            created["job"],
            probe(&app, path, &["first"], 200).await["jobs"][0]
        );
        let shared = submit(1, 60, 120, "second", 202).await;
        assert_eq!(shared["job"]["id"], created["job"]["id"]);
        assert_eq!(shared["job"]["requestedByCaller"], true);
        assert_eq!(shared["job"]["toUnix"], 180);
        assert_eq!(
            submit(1, 180, 240, "first", 429).await,
            json!({"error":"resource_limit_exceeded:queue_jobs:3:2","resource":"queue_jobs","requested":3,"limit":2})
        );
        let batch = |ids: Vec<i32>, key: &str, status: u16| {
            let req = Request::post("/v1/backfill-jobs/batch")
                .header("content-type", "application/json")
                .header("x-api-key", key)
                .body(Body::from(
                    json!({"instrumentIds":ids,"fromUnix":180,"toUnix":240}).to_string(),
                ))
                .unwrap();
            let router = app.clone();
            async move {
                let res = router.oneshot(req).await.unwrap();
                assert_eq!(res.status(), status);
                serde_json::from_slice::<Value>(&to_bytes(res.into_body(), 8192).await.unwrap())
                    .unwrap()
            }
        };
        sqlx::query("UPDATE backfill_jobs SET status='done'")
            .execute(&pool)
            .await?;
        sqlx::query("INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','C')")
            .execute(&pool)
            .await?;
        batch(vec![1], "wrong", 401).await;
        batch(vec![1, 1], "first", 400).await;
        batch(vec![1, 4], "first", 404).await;
        let partial = batch(vec![3, 2, 1], "first", 202).await;
        assert_eq!(partial["created"], 2);
        assert_eq!(partial["declined"], 1);
        assert_eq!(partial["jobs"][0]["instrumentId"], 3);
        assert_eq!(partial["jobs"][1]["instrumentId"], 2);
        assert_eq!(partial["limit"]["resource"], "queue_jobs");
        let retry = batch(vec![2, 3], "second", 202).await;
        assert_eq!(retry["declined"], 0);
        assert!(retry.get("limit").is_none());
        assert_eq!(retry["jobs"][0]["id"], partial["jobs"][1]["id"]);
        assert_eq!(retry["jobs"][0]["requestedByCaller"], true);
        assert_eq!(batch(vec![1, 3], "first", 202).await["declined"], 2);
        let cancel = |id: i64, key: &str, status: u16| {
            let req = Request::post(format!("{path}/{id}/cancel"))
                .header("x-api-key", key)
                .body(Body::empty())
                .unwrap();
            let router = app.clone();
            async move {
                let res = router.oneshot(req).await.unwrap();
                assert_eq!(res.status(), status);
                serde_json::from_slice::<Value>(&to_bytes(res.into_body(), 8192).await.unwrap())
                    .unwrap()
            }
        };
        let id = partial["jobs"][0]["id"].as_i64().unwrap();
        cancel(id, "wrong", 401).await;
        cancel(0, "first", 400).await;
        cancel(999, "first", 404).await;
        let released = cancel(id, "first", 200).await;
        assert_eq!(released["job"]["requestedByCaller"], false);
        assert_eq!(released["job"]["status"], "queued");
        assert_eq!(cancel(id, "first", 200).await, released);
        assert_eq!(
            cancel(id, "second", 200).await["job"]["status"],
            "cancel_requested"
        );
        sqlx::query("UPDATE backfill_jobs SET requested_by=array_append(requested_by,requested_by[1]||':plan:7') WHERE id=$1").bind(id+1).execute(&pool).await?;
        assert_eq!(
            cancel(id + 1, "first", 200).await["job"]["status"],
            "queued"
        );
        assert_eq!(
            cancel(id + 1, "first", 409).await,
            json!({"error":"managed_by_history_plan"})
        );
        assert_eq!(
            cancel(id + 1, "second", 200).await["job"]["status"],
            "queued"
        );
        assert_eq!(
            cancel(1, "first", 200).await["job"]["requestedByCaller"],
            true
        );
        sqlx::query("DROP SCHEMA md_jobs CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
