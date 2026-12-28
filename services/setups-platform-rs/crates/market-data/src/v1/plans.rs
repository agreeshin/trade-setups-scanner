use super::{Failure, database};
use axum::{
    Json,
    extract::{Path, State, rejection::PathRejection},
    http::StatusCode,
};
use market_data::storage::backfill::{Limits, dispatch_plan};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Create {
    instrument_ids: Vec<i32>,
    from_unix: i64,
    to_unix: i64,
    #[serde(default, deserialize_with = "explicit_key")]
    idempotency_key: Option<String>,
}
fn explicit_key<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    <String as serde::Deserialize>::deserialize(d).map(Some)
}

type Timestamp = chrono::DateTime<chrono::Utc>;
fn request_hash(ids: &[i32], from: Timestamp, to: Timestamp) -> String {
    let canonical = json!([
        ids,
        from.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        to.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    ]);
    format!("{:x}", Sha256::digest(canonical.to_string()))
}

pub(super) async fn cancel(
    State(pool): State<PgPool>,
    path: Result<Path<i32>, PathRejection>,
) -> Result<Json<Value>, Failure> {
    let id = plan_id(path)?;
    let mut tx = pool.begin().await.map_err(database)?;
    let (version,mut owner)=sqlx::query_as::<_,(i32,String)>("UPDATE backfill_plans SET status='cancelled',updated_at=statement_timestamp() WHERE id=$1 RETURNING workflow_version,requested_by")
        .bind(id).fetch_optional(&mut *tx).await.map_err(database)?.ok_or_else(||(StatusCode::NOT_FOUND,Json(json!({"error":"plan_not_found"}))))?;
    if version == 1 {
        owner.push_str(&format!(":plan:{id}"));
    }
    sqlx::query("UPDATE backfill_plan_items SET status='cancelled',updated_at=statement_timestamp() WHERE plan_id=$1 AND status='pending'").bind(id).execute(&mut *tx).await.map_err(database)?;
    sqlx::query("SELECT pg_advisory_xact_lock(72423413)")
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    sqlx::query("UPDATE backfill_jobs SET requested_by=array_remove(requested_by,$2),
        status=CASE WHEN cardinality(array_remove(requested_by,$2))=0 THEN 'cancel_requested' ELSE status END,
        updated_at=statement_timestamp() WHERE id IN (SELECT job_id FROM backfill_plan_items WHERE plan_id=$1)
        AND $2=ANY(requested_by) AND status IN ('queued','running','cancel_requested')")
        .bind(id).bind(owner).execute(&mut *tx).await.map_err(database)?;
    if version == 1 {
        // Lock history owners before their fences in canonical instrument order.
        sqlx::query("WITH children AS MATERIALIZED (
            SELECT id FROM aggregation_jobs WHERE kind='history' AND id IN
                (SELECT aggregation_job_id FROM backfill_plan_items WHERE plan_id=$1)
            ORDER BY instrument_id,id FOR UPDATE
        ), cancelled AS (
            UPDATE aggregation_jobs SET status='cancelled',lease_token=NULL,lease_until=NULL,updated_at=statement_timestamp()
            WHERE id IN (SELECT id FROM children) AND status IN ('queued','running')
        ), fences AS MATERIALIZED (
            SELECT job_id FROM aggregation_fences WHERE job_id IN (SELECT id FROM children)
            ORDER BY instrument_id,job_id FOR UPDATE
        ) DELETE FROM aggregation_fences WHERE job_id IN (SELECT job_id FROM fences)").bind(id).execute(&mut *tx).await.map_err(database)?;
    }
    tx.commit().await.map_err(database)?;
    detail(State(pool), Ok(Path(id))).await
}

pub(super) async fn retry(
    State(pool): State<PgPool>,
    axum::Extension(limits): axum::Extension<Limits>,
    headers: axum::http::HeaderMap,
    path: Result<Path<i32>, PathRejection>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> Result<(StatusCode, Json<Value>), Failure> {
    let parent = plan_id(path)?;
    if !matches!(body,Ok(Json(Value::Object(ref fields))) if fields.is_empty()) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid retry body"})),
        ));
    }
    let owner = super::jobs::caller(&headers);
    let mut tx = pool.begin().await.map_err(database)?;
    let (from, to, allowed) = sqlx::query_as::<_, (Timestamp, Timestamp, bool)>(
        "SELECT from_ts,to_ts,requested_by=$2 FROM backfill_plans WHERE id=$1 FOR UPDATE",
    )
    .bind(parent)
    .bind(&owner)
    .fetch_optional(&mut *tx)
    .await
    .map_err(database)?
    .ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"plan_not_found"})),
        )
    })?;
    if !allowed {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({"error":"plan_forbidden"})),
        ));
    }
    // A lost response must replay the accepted child even after its cancellation.
    let accepted =
        sqlx::query_scalar::<_, i32>("SELECT id FROM backfill_plans WHERE retry_of_plan_id=$1")
            .bind(parent)
            .fetch_optional(&mut *tx)
            .await
            .map_err(database)?;
    let id = if let Some(id) = accepted {
        id
    } else {
        let state = sqlx::query_scalar::<_, Value>(PLANS)
            .bind(parent)
            .fetch_one(&mut *tx)
            .await
            .map_err(database)?;
        if state["retryEligible"] != true {
            return Err((
                StatusCode::CONFLICT,
                Json(json!({"error":"retry_not_available"})),
            ));
        }
        let failed=sqlx::query_as::<_,(i32,bool)>(concat!(include_str!("item_states.sql"),"
            SELECT instrument_id,phase='done' FROM items WHERE phase<>'cancelled' AND htf<>'cancelled'
            AND (phase='failed' OR htf='failed') ORDER BY instrument_id LIMIT 1001"))
            .bind(parent).fetch_all(&mut *tx).await.map_err(database)?;
        if !(1..=1000).contains(&failed.len()) || state["failedInstruments"] != failed.len() {
            return Err(database(sqlx::Error::Protocol("invalid retry set".into())));
        }
        let (ids, ready): (Vec<_>, Vec<_>) = failed.into_iter().unzip();
        let status = if ready.iter().all(|v| *v) {
            "completed"
        } else {
            "active"
        };
        let id:i32=sqlx::query_scalar("INSERT INTO backfill_plans(from_ts,to_ts,requested_by,status,workflow_version,retry_of_plan_id,request_hash)
            VALUES($1,$2,$3,$4,1,$5,$6) RETURNING id").bind(from).bind(to).bind(owner).bind(status).bind(parent).bind(request_hash(&ids,from,to)).fetch_one(&mut *tx).await.map_err(database)?;
        sqlx::query("INSERT INTO backfill_plan_items(plan_id,instrument_id,status,raw_ready,aggregation_status)
            SELECT $1,id,CASE WHEN ready THEN 'enqueued' ELSE 'pending' END,ready,
            CASE WHEN ready THEN 'pending' ELSE 'waiting_raw' END FROM unnest($2::int[],$3::boolean[]) t(id,ready)")
            .bind(id).bind(ids).bind(ready).execute(&mut *tx).await.map_err(database)?;
        id
    };
    tx.commit().await.map_err(database)?;
    dispatch_plan(&pool, id, limits).await.map_err(database)?;
    let Json(mut response) = detail(State(pool), Ok(Path(id))).await?;
    response["created"] = json!(accepted.is_none());
    Ok((StatusCode::ACCEPTED, Json(response)))
}

pub(super) async fn create(
    State(pool): State<PgPool>,
    axum::Extension(limits): axum::Extension<Limits>,
    headers: axum::http::HeaderMap,
    body: Result<Json<Create>, axum::extract::rejection::JsonRejection>,
) -> Result<(StatusCode, Json<Value>), Failure> {
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid plan"})),
        )
    };
    let Json(Create {
        instrument_ids: mut ids,
        from_unix,
        to_unix,
        idempotency_key: key,
    }) = body.map_err(|_| invalid())?;
    if !(1..=1000).contains(&ids.len())
        || key.as_ref().is_some_and(|k| {
            !(1..=128).contains(&k.len())
                || !k
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
        })
    {
        return Err(invalid());
    }
    ids.sort_unstable();
    if ids[0] < 1 || ids.windows(2).any(|p| p[0] == p[1]) {
        return Err(invalid());
    }
    let (from, to) = super::jobs::range(from_unix, to_unix)?;
    let owner = super::jobs::caller(&headers);
    let hash = request_hash(&ids, from, to);
    let mut tx = pool.begin().await.map_err(database)?;
    let found: i64 = sqlx::query_scalar("SELECT count(*) FROM instruments WHERE id=ANY($1)")
        .bind(&ids)
        .fetch_one(&mut *tx)
        .await
        .map_err(database)?;
    if found != ids.len() as i64 {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({"error":"instrument_not_found"})),
        ));
    }
    sqlx::query("SELECT pg_advisory_xact_lock(72423413)")
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    let previous = sqlx::query_as::<_, (i32, Option<String>)>(
        "SELECT id,request_hash FROM backfill_plans WHERE requested_by=$1 AND idempotency_key=$2",
    )
    .bind(&owner)
    .bind(&key)
    .fetch_optional(&mut *tx)
    .await
    .map_err(database)?;
    let id = if let Some((id, saved)) = previous {
        if saved.as_ref() != Some(&hash) {
            return Err((
                StatusCode::CONFLICT,
                Json(json!({"error":"idempotency_conflict"})),
            ));
        }
        id
    } else {
        let id:i32=sqlx::query_scalar("INSERT INTO backfill_plans(from_ts,to_ts,requested_by,workflow_version,idempotency_key,request_hash) VALUES($1,$2,$3,1,$4,$5) RETURNING id").bind(from).bind(to).bind(owner).bind(key).bind(hash).fetch_one(&mut *tx).await.map_err(database)?;
        sqlx::query(
            "INSERT INTO backfill_plan_items(plan_id,instrument_id) SELECT $1,unnest($2::int[])",
        )
        .bind(id)
        .bind(ids)
        .execute(&mut *tx)
        .await
        .map_err(database)?;
        id
    };
    tx.commit().await.map_err(database)?;
    dispatch_plan(&pool, id, limits).await.map_err(database)?;
    Ok((
        StatusCode::ACCEPTED,
        detail(State(pool), Ok(Path(id))).await?,
    ))
}

const PLANS: &str = concat!(include_str!("item_states.sql"), include_str!("plans.sql"));

pub(super) async fn list(State(pool): State<PgPool>) -> Result<Json<Value>, Failure> {
    let plans = sqlx::query_scalar::<_, Value>(PLANS)
        .bind(None::<i32>)
        .fetch_all(&pool)
        .await
        .map_err(database)?;
    Ok(Json(json!({"plans":plans})))
}

fn plan_id(path: Result<Path<i32>, PathRejection>) -> Result<i32, Failure> {
    path.ok().map(|p| p.0).filter(|id| *id > 0).ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid plan id"})),
        )
    })
}

pub(super) async fn items(
    State(pool): State<PgPool>,
    path: Result<Path<i32>, PathRejection>,
    query: Result<
        axum::extract::Query<super::TargetQuery>,
        axum::extract::rejection::QueryRejection,
    >,
) -> Result<Json<Value>, Failure> {
    let id = plan_id(path)?;
    let invalid = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid plan items query"})),
        )
    };
    let axum::extract::Query(q) = query.map_err(|_| invalid())?;
    let limit = q.limit.unwrap_or(100);
    if !(1..=200).contains(&limit) || q.after_instrument_id.is_some_and(|id| id < 1) {
        return Err(invalid());
    }
    let result=sqlx::query_scalar(concat!(include_str!("item_states.sql"),"
        , candidates AS (SELECT * FROM items WHERE instrument_id>$2 ORDER BY instrument_id LIMIT ($3::bigint+1)),
        page AS (SELECT * FROM candidates ORDER BY instrument_id LIMIT $3)
        SELECT jsonb_build_object('items',coalesce(jsonb_agg(jsonb_build_object(
            'instrumentId',instrument_id,'dispatchStatus',dispatch,'rawStatus',phase,'htfStatus',htf,
            'rawJobId',job_id,'aggregationJobId',aggregation_job_id,'aggregationCursorUnix',cursor_unix,
            'rawError',left(raw_error,1000),'htfError',left(coalesce(aggregate_error,aggregation_error,
                CASE WHEN phase='failed' THEN 'raw_failed' END),1000)) ORDER BY instrument_id),'[]'::jsonb),
            'nextAfterInstrumentId',CASE WHEN (SELECT count(*) FROM candidates)>$3 THEN max(instrument_id) END)
        FROM page HAVING EXISTS(SELECT FROM backfill_plans WHERE id=$1)"))
        .bind(id).bind(q.after_instrument_id.unwrap_or(0)).bind(limit).fetch_optional(&pool).await.map_err(database)?
        .ok_or_else(||(StatusCode::NOT_FOUND,Json(json!({"error":"plan_not_found"}))))?;
    Ok(Json(result))
}

pub(super) async fn detail(
    State(pool): State<PgPool>,
    path: Result<Path<i32>, PathRejection>,
) -> Result<Json<Value>, Failure> {
    let plan = sqlx::query_scalar::<_, Value>(PLANS)
        .bind(plan_id(path)?)
        .fetch_optional(&pool)
        .await
        .map_err(database)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"plan_not_found"})),
            )
        })?;
    Ok(Json(json!({"plan":plan})))
}

#[cfg(test)]
mod tests {
    use super::super::tests::probe;
    use super::*;
    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
    async fn concurrent_retry() -> Result<(), sqlx::Error> {
        use axum::{
            body::{Body, to_bytes},
            http::Request,
        };
        use tower::ServiceExt;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .after_connect(|db, _| {
                Box::pin(async move {
                    sqlx::query("SET search_path=md_retry").execute(db).await?;
                    Ok(())
                })
            })
            .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await?;
        sqlx::query("CREATE SCHEMA md_retry").execute(&pool).await?;
        market_data::migrations::run(&mut *pool.acquire().await?).await?;
        sqlx::raw_sql("INSERT INTO exchanges(code,name) VALUES ('bybit','Bybit'); INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','A'),(1,'linear','B');
            INSERT INTO backfill_plans(from_ts,to_ts,requested_by,status,workflow_version) SELECT to_timestamp(0),to_timestamp(60),'api:'||encode(sha256('first'::bytea),'hex'),s,1 FROM (VALUES ('completed'),('cancelled')) t(s);
            INSERT INTO backfill_plan_items(plan_id,instrument_id,status,raw_ready,aggregation_status) VALUES (1,1,'failed',false,'waiting_raw'),(1,2,'enqueued',true,'failed'),(1,3,'enqueued',true,'done'),(1,4,'cancelled',false,'cancelled')").execute(&pool).await?;
        let app = crate::app(pool.clone(), "first,second", Default::default());
        let retry = |id: i32, key: &str, status: u16| {
            let req = Request::post(format!("/v1/backfill-plans/{id}/retry-failed"))
                .header("content-type", "application/json")
                .header("x-api-key", key)
                .body(Body::from("{}"))
                .unwrap();
            let router = app.clone();
            async move {
                let res = router.oneshot(req).await.unwrap();
                assert_eq!(res.status(), status);
                serde_json::from_slice::<Value>(&to_bytes(res.into_body(), 8192).await.unwrap())
                    .unwrap()
            }
        };
        retry(1, "bad", 401).await;
        retry(1, "second", 403).await;
        retry(2, "first", 409).await;
        retry(9, "first", 404).await;
        let (a, b) = tokio::join!(retry(1, "first", 202), retry(1, "first", 202));
        assert_ne!(a["created"], b["created"]);
        assert_eq!(a["plan"]["id"], b["plan"]["id"]);
        assert_eq!(a["plan"]["counts"]["total"], 2);
        assert_eq!(sqlx::query_as::<_,(i32,bool,bool)>("SELECT instrument_id,raw_ready,job_id IS NOT NULL FROM backfill_plan_items WHERE plan_id>2 ORDER BY instrument_id").fetch_all(&pool).await?,[(1,false,true),(2,true,false)]);
        let child = a["plan"]["id"].as_i64().unwrap() as i32;
        assert_eq!(sqlx::query_as::<_,(String,i64,i64)>("SELECT request_hash,effective_from_unix,effective_to_unix FROM aggregation_jobs WHERE kind='history'").fetch_all(&pool).await?,[("934d41cb296f7de5d4b403d814685809555ef19fefb070e5e98a60d3b4ef1337".to_owned(),-259200,2678400)]);
        sqlx::raw_sql("UPDATE backfill_jobs SET requested_by=array_append(requested_by,'continuous');
            WITH jobs AS (INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch,status,lease_token,lease_until)
            SELECT gen_random_uuid(),2,'live','test',ARRAY['15m'],0,60,0,60,0,gen_random_uuid(),'running',gen_random_uuid(),now() RETURNING id)
            INSERT INTO aggregation_fences(job_id,instrument_id,from_unix,to_unix) SELECT id,2,0,60 FROM jobs UNION ALL SELECT id,2,0,60 FROM aggregation_jobs WHERE kind='history';
            UPDATE aggregation_jobs SET status='running',lease_token=gen_random_uuid(),lease_until=now() WHERE kind='history'").execute(&pool).await?;
        let cancel = |id: i32, key: &str, status: u16| {
            let req = Request::post(format!("/v1/backfill-plans/{id}/cancel"))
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
        cancel(child, "bad", 401).await;
        cancel(999, "first", 404).await;
        assert_eq!(
            cancel(child, "second", 200).await["plan"]["status"],
            "cancelled"
        );
        cancel(child, "first", 200).await;
        assert_eq!(retry(1, "first", 202).await["created"], false);
        retry(1, "second", 403).await;
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT status='queued' AND requested_by=ARRAY['continuous'] FROM backfill_jobs"
            )
            .fetch_one(&pool)
            .await?
        );
        assert!(sqlx::query_scalar::<_,bool>("SELECT status='cancelled' AND lease_token IS NULL AND lease_until IS NULL FROM aggregation_jobs WHERE kind='history'").fetch_one(&pool).await?);
        assert_eq!(
            sqlx::query_scalar::<_, String>(
                "SELECT kind FROM aggregation_jobs JOIN aggregation_fences ON job_id=id"
            )
            .fetch_all(&pool)
            .await?,
            ["live"]
        );
        sqlx::query("DROP SCHEMA md_retry CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
    async fn plan_progress() -> Result<(), sqlx::Error> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await?;
        sqlx::raw_sql("CREATE SCHEMA md_plans; SET search_path=md_plans")
            .execute(&pool)
            .await?;
        market_data::migrations::run(&mut *pool.acquire().await?).await?;
        let app = crate::app(pool.clone(), "test", Default::default());
        let path = "/v1/backfill-plans";
        assert_eq!(probe(&app, path, &["test"], 200).await, json!({"plans":[]}));
        sqlx::raw_sql("INSERT INTO backfill_plans(from_ts,to_ts,requested_by,status,workflow_version) VALUES
            (now(),now(),'legacy','completed',0),(to_timestamp(0),to_timestamp(60),'owner','completed',1);
            INSERT INTO backfill_plan_items(plan_id,instrument_id,status,raw_ready,aggregation_status) VALUES
            (2,1,'failed',false,'waiting_raw'),(2,2,'enqueued',true,'waiting_raw')").execute(&pool).await?;
        let result = probe(&app, path, &["test"], 200).await;
        let p = &result["plans"][0];
        assert_eq!(p["toUnix"], 120);
        assert_eq!(p["pipeline"]["status"], "running");
        assert_eq!(p["pipeline"]["htf"]["pending"], 1);
        assert_eq!(p["counts"]["total"], 2);
        assert_eq!(p["retryEligible"], false);
        assert_eq!(result["plans"][1].get("pipeline"), Some(&Value::Null));
        sqlx::query(
            "UPDATE backfill_plan_items SET aggregation_status='done' WHERE instrument_id=2",
        )
        .execute(&pool)
        .await?;
        let result = probe(&app, path, &["test"], 200).await;
        let p = &result["plans"][0];
        assert_eq!(p["retryEligible"], true);
        assert_eq!(p["failedInstruments"], 1);
        assert_eq!(p["pipeline"]["completedInstruments"], 1);
        sqlx::raw_sql("INSERT INTO backfill_plans(from_ts,to_ts,requested_by,workflow_version,retry_of_plan_id) VALUES(to_timestamp(0),to_timestamp(60),'owner',1,2);
            INSERT INTO backfill_plan_items(plan_id,instrument_id) VALUES(3,1)").execute(&pool).await?;
        let result = probe(&app, path, &["test"], 200).await;
        assert_eq!(result["plans"][0]["retryOfPlanId"], 2);
        assert_eq!(result["plans"][0]["pipeline"]["status"], "pending");
        assert_eq!(result["plans"][1]["retryPlanId"], 3);
        assert_eq!(result["plans"][1]["retryEligible"], false);
        probe(&app, "/v1/backfill-plans/1", &[], 401).await;
        for id in ["0", "2147483648", "bad"] {
            probe(&app, &format!("{path}/{id}"), &["test"], 400).await;
        }
        assert_eq!(
            probe(&app, "/v1/backfill-plans/4", &["test"], 404).await,
            json!({"error":"plan_not_found"})
        );
        for plan in result["plans"].as_array().unwrap() {
            let url = format!("{path}/{}", plan["id"]);
            assert_eq!(
                probe(&app, &url, &["test"], 200).await,
                json!({"plan":plan})
            );
        }
        let url = "/v1/backfill-plans/2/items";
        probe(&app, url, &[], 401).await;
        probe(&app, "/v1/backfill-plans/4/items", &["test"], 404).await;
        for bad in ["limit=201", "afterInstrumentId=0"] {
            probe(&app, &format!("{url}?{bad}"), &["test"], 400).await;
        }
        let first = probe(&app, &format!("{url}?limit=1"), &["test"], 200).await;
        assert_eq!(
            first,
            json!({"items":[{"instrumentId":1,"dispatchStatus":"failed","rawStatus":"failed","htfStatus":"failed","rawJobId":null,"aggregationJobId":null,"aggregationCursorUnix":null,"rawError":null,"htfError":"raw_failed"}],"nextAfterInstrumentId":1})
        );
        let last = probe(&app, &format!("{url}?afterInstrumentId=1"), &["test"], 200).await;
        assert_eq!(last["items"][0]["instrumentId"], 2);
        assert_eq!(last["items"][0]["htfStatus"], "done");
        assert_eq!(last.get("nextAfterInstrumentId"), Some(&Value::Null));
        assert_eq!(
            probe(&app, &format!("{url}?afterInstrumentId=2"), &["test"], 200).await,
            json!({"items":[],"nextAfterInstrumentId":null})
        );
        use axum::{
            body::{Body, to_bytes},
            http::Request,
        };
        use tower::ServiceExt;
        sqlx::raw_sql("INSERT INTO exchanges(code,name) VALUES ('bybit','Bybit'); INSERT INTO instruments(exchange_id,category,symbol) VALUES (1,'linear','A'),(1,'linear','B')").execute(&pool).await?;
        let post = |body: Value, status: u16| {
            let req = Request::post(path)
                .header("content-type", "application/json")
                .header("x-api-key", "test")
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
        let mut body =
            json!({"instrumentIds":[2,1],"fromUnix":0,"toUnix":120,"idempotencyKey":"test:1"});
        let created = post(body.clone(), 202).await;
        assert_eq!(created["plan"]["activeJobs"], 2);
        assert_eq!(created["plan"]["status"], "completed");
        assert_eq!(
            sqlx::query_scalar::<_, String>(
                "SELECT request_hash FROM backfill_plans WHERE idempotency_key='test:1'"
            )
            .fetch_one(&pool)
            .await?,
            "9c50cc35a0bb0002d5e66607280d636d6288b4f1d731c2d6108683967d10b57a"
        );
        body["instrumentIds"] = json!([1, 2]);
        assert_eq!(post(body.clone(), 202).await, created);
        body["toUnix"] = json!(180);
        assert_eq!(
            post(body.clone(), 409).await,
            json!({"error":"idempotency_conflict"})
        );
        body.as_object_mut().unwrap().remove("idempotencyKey");
        assert_ne!(
            post(body.clone(), 202).await["plan"]["id"],
            post(body.clone(), 202).await["plan"]["id"]
        );
        body["instrumentIds"] = json!([1, 1]);
        post(body.clone(), 400).await;
        body["instrumentIds"] = json!([99]);
        post(body, 404).await;
        sqlx::query("DROP SCHEMA md_plans CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
