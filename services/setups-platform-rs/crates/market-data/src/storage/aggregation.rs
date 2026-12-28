use sqlx::{Error, Postgres, Transaction};

pub struct Limits {
    pub jobs: i64,
    pub live_reserve: i64,
    pub minutes: i64,
    pub bytes: i64,
    pub raw_reserve: i64,
    pub targets: i64,
    pub page_size: i64,
}

/// Call after taking the shared admission lock and checking the idempotency key.
/// Keep that transaction through insertion so capacity cannot be spent twice.
pub async fn history_rejection(
    tx: &mut Transaction<'_, Postgres>,
    instrument: i32,
    minutes: i64,
    limits: &Limits,
) -> Result<Option<String>, Error> {
    sqlx::query_scalar(include_str!("history_capacity.sql"))
        .bind(instrument)
        .bind(minutes)
        .bind(limits.jobs)
        .bind(limits.live_reserve)
        .bind(limits.minutes)
        .bind(limits.bytes)
        .bind(limits.raw_reserve)
        .bind(limits.targets)
        .bind(limits.page_size)
        .fetch_one(&mut **tx)
        .await
}
