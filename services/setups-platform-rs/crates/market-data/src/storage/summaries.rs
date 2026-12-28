use serde_json::Value;
use sqlx::{Connection, Error, PgConnection};

pub const PAGE_ROWS: i64 = 10_000;

/// Saved values only, even when bootstrap is incomplete.
pub async fn coverage_summaries(db: &mut PgConnection) -> Result<Vec<Value>, Error> {
    sqlx::query_scalar(include_str!("summaries.sql"))
        .fetch_all(db)
        .await
}

pub async fn build_coverage_summary_page(
    db: &mut PgConnection,
    id: i32,
    rows: i64,
) -> Result<bool, Error> {
    if !(1..=PAGE_ROWS).contains(&rows) {
        return Err(Error::InvalidArgument("invalid coverage page size".into()));
    }
    let mut tx = db.begin().await?;
    sqlx::raw_sql(
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
        SET LOCAL statement_timeout = 2000; SET LOCAL lock_timeout = 250;
        SET LOCAL idle_in_transaction_session_timeout = 5000",
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query(include_str!("ensure_watermarks.sql"))
        .bind(&[id][..])
        .execute(&mut *tx)
        .await?;
    // Match writer lock order; read the page in a new statement after both locks.
    sqlx::query(
        "SELECT instrument_id FROM instrument_watermarks WHERE instrument_id=$1 FOR UPDATE",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    let mut complete: bool = sqlx::query_scalar(
        "SELECT build_complete FROM coverage_summaries WHERE instrument_id=$1 FOR UPDATE",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    if !complete {
        let revision: i64 =
            sqlx::query_scalar("SELECT revision FROM candle_insert_heads WHERE instrument_id=$1")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        sqlx::query("UPDATE coverage_summaries SET build_revision=$2, candle_cursor=NULL,
            verification_cursor=0, build_total=0, build_first=NULL, build_last=NULL, build_verified=0
            WHERE instrument_id=$1 AND build_revision IS DISTINCT FROM $2")
            .bind(id).bind(revision).execute(&mut *tx).await?;
        complete = sqlx::query_scalar(include_str!("summary_page.sql"))
            .bind(id)
            .bind(rows)
            .fetch_one(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(complete)
}
