use super::*;
use sqlx::Connection;

async fn schema(upgrade: bool) {
    let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
        .expect("explicit private TEST_DATABASE_URL required")
        .parse()
        .unwrap();
    assert!(options.get_database().unwrap().ends_with("_test"));
    let name = format!(
        "strong_schema_{}_{}_test",
        std::process::id(),
        if upgrade { "upgrade" } else { "fresh" }
    );
    let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("create database {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    // The existing baseline contains PG17/psql-only directives. This private
    // PG16 bootstrap removes only those, never edits the checked-in migration.
    let baseline = migration_source(MIGRATIONS[0])
        .lines()
        .filter(|s| !s.starts_with('\\') && !s.starts_with("SET transaction_timeout"))
        .collect::<Vec<_>>()
        .join("\n");
    sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0010_baseline.sql','fixture');"))
        .execute(&pool).await.unwrap();
    if upgrade {
        let last = MIGRATIONS
            .iter()
            .position(|name| *name == NATIVE_STOPPED_SEALER)
            .expect("0040 prefix boundary must be registered");
        let mut connection = pool.acquire().await.unwrap();
        for name in &MIGRATIONS[1..=last] {
            sqlx::raw_sql(migration_source(name))
                .execute(&mut *connection)
                .await
                .unwrap();
            sqlx::query("insert into kysely_migration values($1,'prefix-fixture')")
                .bind(name)
                .execute(&mut *connection)
                .await
                .unwrap();
        }
    }
    let history: Vec<(String, String)> =
        sqlx::query_as("select name,timestamp from kysely_migration order by name")
            .fetch_all(&pool)
            .await
            .unwrap();
    if upgrade {
        assert_eq!(
            history.last().map(|(name, _)| name.as_str()),
            Some(NATIVE_STOPPED_SEALER)
        );
        assert!(!history.iter().any(|(name, _)| name == NATIVE_HOT_COMMIT_IDENTITY));
        let absent: bool = sqlx::query_scalar(
            "select to_regclass('public.adaptive_native_hot_commit_identity') is null",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(absent, "0041 table must not exist in the exact 0040 fixture");
    }
    let summary = ensure_migrations(&pool).await.unwrap();
    assert_eq!(
        summary,
        format!(
            "{} applied, {} up to date",
            MIGRATIONS.len() - history.len(),
            history.len()
        )
    );
    let after: Vec<(String, String)> =
        sqlx::query_as("select name,timestamp from kysely_migration order by name")
            .fetch_all(&pool)
            .await
            .unwrap();
    for row in history {
        assert!(
            after.contains(&row),
            "historical registration must not be rewritten"
        );
    }
    let count: i64 = sqlx::query_scalar("select count(*) from adaptive_native_hot_commit_identity")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "no attribution backfill from any historical metadata"
    );
    let columns:i64=sqlx::query_scalar("select count(*) from information_schema.columns where table_schema='public' and table_name='adaptive_native_hot_commit_identity'").fetch_one(&pool).await.unwrap();
    assert_eq!(columns, 16);
    assert_eq!(
        ensure_migrations(&pool).await.unwrap(),
        format!("0 applied, {} up to date", MIGRATIONS.len())
    );
    pool.close().await;
    sqlx::query(&format!("drop database {name} with (force)"))
        .execute(&mut admin)
        .await
        .unwrap();
}
#[tokio::test]
async fn strong_v2_schema_fresh_supported_pg16_bootstrap() {
    schema(false).await;
}
#[tokio::test]
async fn strong_v2_schema_upgraded_from_exact_0040_prefix() {
    schema(true).await;
}
