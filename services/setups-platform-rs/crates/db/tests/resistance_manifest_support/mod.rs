//! Manifest-only fixtures. Every run creates/drops its own child database.
use serde_json::{Value, json};
use setups_db::{
    continuous::{self, scheduler},
    optimization::{self, manual},
};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{future::Future, str::FromStr};

pub async fn isolated<F, Fut>(body: F)
where
    F: FnOnce(PgPool) -> Fut + 'static,
    Fut: Future<Output = ()> + 'static,
{
    let options = PgConnectOptions::from_str(
        &std::env::var("TEST_DATABASE_URL").expect("isolated *_test URL required"),
    )
    .unwrap();
    assert!(
        options.get_database().is_some_and(|s| s.ends_with("_test")),
        "refusing non-test database"
    );
    let socket = options
        .get_socket()
        .expect("manifest fixture requires an explicitly selected Unix socket")
        .canonicalize()
        .expect("manifest fixture socket directory must exist");
    let root = std::path::Path::new("/tmp/opencode");
    assert!(
        socket.starts_with(root)
            && socket.strip_prefix(root).ok().and_then(|path| path.components().next())
                .is_some_and(|part| part.as_os_str().to_string_lossy().starts_with("resistance-manifest-db.")),
        "manifest fixture requires a private resistance manifest test socket"
    );
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    let name = format!(
        "resistance_manifest_{}_{}_test",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    );
    assert!(name.len() < 63 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
    sqlx::query(&format!("create database {name}"))
        .execute(&admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect_with(options.database(&name))
        .await
        .unwrap();
    let child = pool.clone();
    let result=tokio::task::LocalSet::new().run_until(async move{tokio::task::spawn_local(async move{
        let baseline=include_str!("../../migrations/0010_baseline.sql").lines()
            .filter(|s|!s.starts_with('\\')&&!s.starts_with("SET transaction_timeout")&&!s.contains("set_config('search_path'"))
            .collect::<Vec<_>>().join("\n");
        sqlx::raw_sql(&baseline).execute(&child).await.unwrap();
        sqlx::raw_sql("set search_path to public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);insert into kysely_migration values('0009_legacy','fixture')").execute(&child).await.unwrap();
        setups_db::migrate::ensure_migrations(&child).await.unwrap();
        let mut runtime=child.acquire().await.unwrap();
        sqlx::query("select pg_advisory_lock($1)").bind(optimization::RUNTIME_LOCK).execute(&mut *runtime).await.unwrap();
        body(child).await;
        sqlx::query("select pg_advisory_unlock($1)").bind(optimization::RUNTIME_LOCK).execute(&mut *runtime).await.unwrap();
    }).await}).await;
    pool.close().await;
    sqlx::query(&format!("drop database {name} with(force)"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}
pub fn identity() -> Value {
    json!({"fixture":"manifest-only","frozenInput":{"version":2,"codec":"framed-cbor-2","kind":"resistance_hlc_1m"}})
}
pub async fn manual_job(pool: &PgPool, owner: &str) -> manual::Job {
    match manual::create(
        pool,
        owner,
        "price_volume_spike",
        &json!({"algorithmId":"price_volume_spike","maxSeconds":30,"maxTrials":1,"seed":42}),
        &json!({}),
        None,
        &Default::default(),
    )
    .await
    .unwrap()
    {
        optimization::Admission::Created(_) => {}
        _ => panic!("fixture admission"),
    }
    manual::claim(pool, None).await.unwrap().unwrap()
}
pub async fn chain_job(pool: &PgPool, owner: &str) -> scheduler::ChainJob {
    let config = json!({"lookbackDays":1,"minSetupsPerDay":[0],"minMeanExpectancy":0.15,"adaptiveEnabled":false,"study":{
        "algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","algorithmParams":setups_domain::SpikeParams::default(),"algorithmSearch":{},
        "analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null},"analyticsSearch":{},
        "instruments":[{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}],"direction":"short","tpLevels":[1],"slLevels":[1],"horizonMinutes":2,"maxTrials":1,"maxSeconds":3600,"seed":42}});
    assert!(
        continuous::configure(pool, owner, "price_volume_spike", &config, &[0.0])
            .await
            .unwrap()
    );
    assert!(
        continuous::start(pool, owner, "price_volume_spike")
            .await
            .unwrap()
    );
    let lease = scheduler::claim_owner(pool, "manifest-fixture")
        .await
        .unwrap()
        .unwrap();
    scheduler::prepare_next(pool, &lease)
        .await
        .unwrap()
        .unwrap()
}
