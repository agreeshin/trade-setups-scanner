use super::{Failure, database};
use axum::{
    Json,
    extract::{Path, State, rejection::PathRejection},
    http::StatusCode,
};
use serde_json::{Value, json};
use sqlx::PgPool;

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
        sqlx::query("DROP SCHEMA md_plans CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
