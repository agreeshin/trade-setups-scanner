use super::{Failure, database};
use axum::{
    Json,
    extract::{Path, State, rejection::PathRejection},
    http::StatusCode,
};
use serde_json::{Value, json};
use sqlx::PgPool;

pub(super) async fn list(State(pool): State<PgPool>) -> Result<Json<Value>, Failure> {
    let plans = sqlx::query_scalar::<_, Value>(include_str!("plans.sql"))
        .bind(None::<i32>)
        .fetch_all(&pool)
        .await
        .map_err(database)?;
    Ok(Json(json!({"plans":plans})))
}

pub(super) async fn detail(
    State(pool): State<PgPool>,
    path: Result<Path<i32>, PathRejection>,
) -> Result<Json<Value>, Failure> {
    let id = path.ok().map(|p| p.0).filter(|id| *id > 0).ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid plan id"})),
        )
    })?;
    let plan = sqlx::query_scalar::<_, Value>(include_str!("plans.sql"))
        .bind(id)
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
        sqlx::query("DROP SCHEMA md_plans CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
