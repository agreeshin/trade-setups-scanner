use super::{Failure, database};
use axum::{
    Json,
    extract::{Query, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;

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
    let caller = format!("api:{:x}", Sha256::digest(headers["x-api-key"].as_bytes()));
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
        let app = crate::app(pool.clone(), "first,second");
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
        sqlx::query("DROP SCHEMA md_jobs CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
