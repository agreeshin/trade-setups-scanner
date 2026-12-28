use super::{Failure, database};
use axum::{Json, extract::State};
use serde_json::{Value, json};
use sqlx::PgPool;

pub(super) async fn list(State(pool): State<PgPool>) -> Result<Json<Value>, Failure> {
    let plans = sqlx::query_scalar::<_, Value>(include_str!("plans.sql"))
        .fetch_all(&pool)
        .await
        .map_err(database)?;
    Ok(Json(json!({"plans":plans})))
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
        sqlx::query("DROP SCHEMA md_plans CASCADE")
            .execute(&pool)
            .await?;
        pool.close().await;
        Ok(())
    }
}
