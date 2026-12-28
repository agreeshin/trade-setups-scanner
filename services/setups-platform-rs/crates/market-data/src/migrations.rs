use sqlx::{Connection, Error, PgConnection};

macro_rules! migrations {
    ($($name:literal),+ $(,)?) => {
        &[$(($name, include_str!(concat!("../migrations/", $name, ".sql")))),+]
    };
}

const STEPS: &[(&str, &str)] = migrations![
    "001_initial",
    "002_ingest_state",
    "003_backfill_plans",
    "004_gap_verifications",
    "005_fresh_watermarks",
    "006_canonical_insert_journal",
    "007_coverage_summaries",
    "008_aggregates",
    "009_history_pipeline",
    "010_history_plan_retries",
];

pub async fn run(db: &mut PgConnection) -> Result<usize, Error> {
    migrate(db, STEPS).await
}

async fn migrate(db: &mut PgConnection, steps: &[(&str, &str)]) -> Result<usize, Error> {
    let mut tx = db.begin().await?;
    // Same advisory key as Kysely's PostgresAdapter, released even on rollback.
    sqlx::raw_sql(
        "SET LOCAL lock_timeout = '30s';
         SELECT pg_advisory_xact_lock(3853314791062309107);
         SELECT set_config('search_path', quote_ident(current_schema()), true);
         CREATE TABLE IF NOT EXISTS kysely_migration (
            name varchar(255) PRIMARY KEY, timestamp varchar(255) NOT NULL
         );
         CREATE TABLE IF NOT EXISTS kysely_migration_lock (
            id varchar(255) PRIMARY KEY, is_locked integer NOT NULL DEFAULT 0
         );
         INSERT INTO kysely_migration_lock(id) VALUES ('migration_lock') ON CONFLICT DO NOTHING;",
    )
    .execute(&mut *tx)
    .await?;
    let applied = sqlx::query_scalar::<_, String>(
        "SELECT name FROM kysely_migration ORDER BY timestamp::timestamptz, name",
    )
    .fetch_all(&mut *tx)
    .await?;
    for (index, name) in applied.iter().enumerate() {
        if steps.get(index).map(|step| step.0) != Some(name.as_str()) {
            return Err(Error::Protocol(format!(
                "incompatible market-data migration at position {}",
                index + 1
            )));
        }
    }
    for (name, script) in &steps[applied.len()..] {
        sqlx::raw_sql(script).execute(&mut *tx).await?;
        // Backups identify the latest migration by timestamp alone.
        sqlx::query(
            r#"INSERT INTO kysely_migration(name, timestamp)
               SELECT $1, to_char(greatest(clock_timestamp(), max(timestamp::timestamptz) + interval '1 ms')
                 AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') FROM kysely_migration"#,
        )
        .bind(name)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(steps.len() - applied.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
    async fn upgrade_preserves_legacy_plans_and_rejects_downgrade() -> Result<(), Error> {
        let mut db = PgConnection::connect(&std::env::var("TEST_DATABASE_URL").unwrap()).await?;
        let mut tx = db.begin().await?;
        sqlx::raw_sql(
            "CREATE SCHEMA market_upgrade_test; SET LOCAL search_path = market_upgrade_test;",
        )
        .execute(&mut *tx)
        .await?;
        let legacy = &STEPS[..8];
        assert_eq!(migrate(&mut tx, legacy).await?, 8);
        sqlx::query("INSERT INTO backfill_plans(from_ts,to_ts,requested_by) VALUES (to_timestamp(0),to_timestamp(600),'fixture')")
            .execute(&mut *tx).await?;
        assert_eq!(run(&mut tx).await?, STEPS.len() - 8);
        let plan = sqlx::query_as::<_, (i32, Option<i32>)>(
            "SELECT workflow_version, retry_of_plan_id FROM backfill_plans WHERE requested_by='fixture'",
        ).fetch_one(&mut *tx).await?;
        assert_eq!(plan, (0, None));
        assert!(matches!(
            migrate(&mut tx, legacy).await,
            Err(Error::Protocol(_))
        ));
        tx.rollback().await
    }

    #[tokio::test]
    #[ignore = "requires TEST_DATABASE_URL and CREATE SCHEMA"]
    async fn fresh_restart_and_incompatible_history() -> Result<(), Error> {
        let mut db = PgConnection::connect(&std::env::var("TEST_DATABASE_URL").unwrap()).await?;
        let mut tx = db.begin().await?;
        sqlx::raw_sql(
            "CREATE SCHEMA market_migration_test; SET LOCAL search_path = market_migration_test;",
        )
        .execute(&mut *tx)
        .await?;
        assert_eq!(run(&mut tx).await?, STEPS.len());
        let epoch = sqlx::query_scalar::<_, String>(
            "SELECT epoch::text FROM candle_source_identity WHERE id=1",
        )
        .fetch_one(&mut *tx)
        .await?;
        assert_eq!(run(&mut tx).await?, 0);
        assert_eq!(
            sqlx::query_scalar::<_, String>(
                "SELECT epoch::text FROM candle_source_identity WHERE id=1"
            )
            .fetch_one(&mut *tx)
            .await?,
            epoch
        );
        sqlx::query("DELETE FROM kysely_migration WHERE name='006_canonical_insert_journal'")
            .execute(&mut *tx)
            .await?;
        assert!(matches!(run(&mut tx).await, Err(Error::Protocol(_))));
        tx.rollback().await
    }
}
