use sqlx::PgPool;
use std::collections::HashSet;

const BASELINE: &str = "0010_baseline.sql";
const RUN_NAMES: &str = "0011_run_names.sql";
const OPTIMIZATION_STUDIES: &str = "0012_optimization_studies.sql";
const CONTINUOUS_STUDIES: &str = "0013_continuous_studies.sql";
const ADAPTIVE_LIVE_READINESS: &str = "0014_adaptive_live_readiness.sql";
const CONTINUOUS_HISTORY_CLEANUP: &str = "0015_continuous_history_cleanup.sql";
const INDEPENDENT_LIVE_INITIALIZATION: &str = "0016_independent_live_initialization.sql";
const CONTINUOUS_RESUME: &str = "0017_continuous_resume.sql";
const LIVE_READMISSION: &str = "0018_live_readmission.sql";
const TELEGRAM_RELAY: &str = "0019_telegram_relay.sql";
const STUDY_EXPECTANCY: &str = "0020_study_expectancy.sql";
const TELEGRAM_V2_QUEUE: &str = "0021_telegram_v2_queue.sql";
const HISTORICAL_EXPECTANCY: &str = "0022_historical_expectancy.sql";
const STANDALONE_PROFILES: &str = "0023_standalone_adaptive_profiles.sql";
const CONTINUOUS_PENDING_CONFIG: &str = "0024_continuous_pending_config.sql";
const LIVE_SETUP_TRADE_OUTCOME: &str = "0025_live_setup_trade_outcome.sql";
const STUDY_ACTUAL: &str = "0026_study_actual.sql";
const STUDY_ORIGINAL_OUTCOMES: &str = "0027_study_original_outcomes.sql";
const MANUAL_ORIGINAL_OUTCOMES: &str = "0028_manual_original_outcomes.sql";
const STUDY_ACTUAL_CONTINUOUS: &str = "0029_study_actual_continuous.sql";
const CONTINUOUS_USER_PAUSE: &str = "0030_continuous_user_pause.sql";
const MANUAL_RESUME_QUEUE: &str = "0031_manual_resume_queue.sql";
const STUDY_CURRENT_PRESENTATION: &str = "0032_study_current_presentation.sql";
const CHART_WORKSPACE: &str = "0033_chart_workspace.sql";
const RESISTANCE_LIVE_STATE: &str = "0034_resistance_live_state.sql";
const RESISTANCE_FIXED_FENCE: &str = "0035_resistance_fixed_fence.sql";
const RESISTANCE_FIXED_PROGRESS: &str = "0036_resistance_fixed_progress.sql";
const RESISTANCE_MANUAL_ORIGINAL: &str = "0037_resistance_manual_original.sql";
const NATIVE_ACTIVATION_AUTHORITY: &str = "0038_native_activation_authority.sql";
const NATIVE_STOPPED_PREDECESSOR: &str = "0039_native_stopped_predecessor.sql";
const NATIVE_STOPPED_SEALER: &str = "0040_native_stopped_sealer.sql";
const NATIVE_HOT_COMMIT_IDENTITY: &str = "0041_native_hot_commit_identity.sql";
const RESISTANCE_CONTINUOUS_ORIGINAL: &str = "0042_resistance_continuous_original.sql";
const STUDY_ACTUAL_NATIVE_DISABLED: &str = "0043_study_actual_native_disabled.sql";
const REPLAY_QUEUE_INDEXES: &str = "0044_replay_queue_indexes.sql";
const CHART_DRAWINGS: &str = "0045_chart_drawings.sql";
const CHART_DRAWING_DEFAULTS: &str = "0046_chart_drawing_defaults.sql";
const TRIANGLE_FIXED_CHECKPOINTS: &str = "0047_triangle_fixed_checkpoints.sql";
const TRIANGLE_FIXED_IDENTITY: &str = "0048_triangle_fixed_identity.sql";
const TRIANGLE_FIXED_EMIT_FROM: &str = "0049_triangle_fixed_emit_from.sql";
const TRIANGLE_PENDING_CHECKPOINTS: &str = "0050_triangle_pending_checkpoints.sql";
const TRIANGLE_ACTIVE_CHECKPOINTS: &str = "0051_triangle_active_checkpoints.sql";
const TRIANGLE_ADAPTIVE_IDENTITY: &str = "0052_triangle_adaptive_identity.sql";
const ADAPTIVE_NOTIFICATION_TTL: &str = "0053_adaptive_notification_ttl.sql";
const TRIANGLE_STUDY_ACTUAL_CONTINUOUS: &str = "0054_triangle_study_actual_continuous.sql";
const TELEGRAM_ROUTES: &str = "0055_telegram_routes.sql";
const TRIANGLE_BOUNDED_FRAME_CHECKPOINTS: &str = "0056_triangle_bounded_frame_checkpoints.sql";
const TRIANGLE_FIXED_GEOMETRY: &str = "0056_triangle_fixed_geometry.sql";
const FIXED_RECOMMENDATION: &str = "0057_fixed_recommendation.sql";
const TELEGRAM_IMAGE_SETTINGS: &str = "0058_telegram_image_settings.sql";
const TELEGRAM_EDIT_QUEUE: &str = "0059_telegram_edit_queue.sql";
const TELEGRAM_EDIT_FENCE: &str = "0060_telegram_edit_fence.sql";
const PROFILES_FIXED_LIVE: &str = "0061_profiles_fixed_live.sql";
pub(crate) const PROFILE_TELEGRAM_ROUTES: &str = "0062_profile_telegram_routes.sql";
const FIXED_PROFILE_VERSIONS: &str = "0063_fixed_profile_versions.sql";
const TRIANGLE_VERSION_EPOCH: &str = "0064_triangle_version_epoch.sql";
const FIXED_PROFILE_ARCHIVE: &str = "0065_fixed_profile_archive.sql";
const MANUAL_PROFILE_ARCHIVE: &str = "0066_manual_profile_archive.sql";
const LIVE_READMISSION_SLOT: &str = "0067_live_readmission_slot.sql";
#[cfg(test)]
#[path = "native_hot_schema_tests.rs"]
mod native_hot_schema_tests;
const MIGRATIONS: &[&str] = &[
    BASELINE,
    RUN_NAMES,
    OPTIMIZATION_STUDIES,
    CONTINUOUS_STUDIES,
    ADAPTIVE_LIVE_READINESS,
    CONTINUOUS_HISTORY_CLEANUP,
    INDEPENDENT_LIVE_INITIALIZATION,
    CONTINUOUS_RESUME,
    LIVE_READMISSION,
    TELEGRAM_RELAY,
    STUDY_EXPECTANCY,
    TELEGRAM_V2_QUEUE,
    HISTORICAL_EXPECTANCY,
    STANDALONE_PROFILES,
    CONTINUOUS_PENDING_CONFIG,
    LIVE_SETUP_TRADE_OUTCOME,
    STUDY_ACTUAL,
    STUDY_ORIGINAL_OUTCOMES,
    MANUAL_ORIGINAL_OUTCOMES,
    STUDY_ACTUAL_CONTINUOUS,
    CONTINUOUS_USER_PAUSE,
    MANUAL_RESUME_QUEUE,
    STUDY_CURRENT_PRESENTATION,
    CHART_WORKSPACE,
    RESISTANCE_LIVE_STATE,
    RESISTANCE_FIXED_FENCE,
    RESISTANCE_FIXED_PROGRESS,
    RESISTANCE_MANUAL_ORIGINAL,
    NATIVE_ACTIVATION_AUTHORITY,
    NATIVE_STOPPED_PREDECESSOR,
    NATIVE_STOPPED_SEALER,
    NATIVE_HOT_COMMIT_IDENTITY,
    RESISTANCE_CONTINUOUS_ORIGINAL,
    STUDY_ACTUAL_NATIVE_DISABLED,
    REPLAY_QUEUE_INDEXES,
    CHART_DRAWINGS,
    CHART_DRAWING_DEFAULTS,
    TRIANGLE_FIXED_CHECKPOINTS,
    TRIANGLE_FIXED_IDENTITY,
    TRIANGLE_FIXED_EMIT_FROM,
    TRIANGLE_PENDING_CHECKPOINTS,
    TRIANGLE_ACTIVE_CHECKPOINTS,
    TRIANGLE_ADAPTIVE_IDENTITY,
    ADAPTIVE_NOTIFICATION_TTL,
    TRIANGLE_STUDY_ACTUAL_CONTINUOUS,
    TELEGRAM_ROUTES,
    TRIANGLE_BOUNDED_FRAME_CHECKPOINTS,
    TRIANGLE_FIXED_GEOMETRY,
    FIXED_RECOMMENDATION,
    TELEGRAM_IMAGE_SETTINGS,
    TELEGRAM_EDIT_QUEUE,
    TELEGRAM_EDIT_FENCE,
    PROFILES_FIXED_LIVE,
    PROFILE_TELEGRAM_ROUTES,
    FIXED_PROFILE_VERSIONS,
    TRIANGLE_VERSION_EPOCH,
    FIXED_PROFILE_ARCHIVE,
    MANUAL_PROFILE_ARCHIVE,
    LIVE_READMISSION_SLOT,
];

pub(crate) fn migration_source(name: &str) -> &'static str {
    match name {
        BASELINE => include_str!("../migrations/0010_baseline.sql"),
        RUN_NAMES => include_str!("../migrations/0011_run_names.sql"),
        OPTIMIZATION_STUDIES => include_str!("../migrations/0012_optimization_studies.sql"),
        CONTINUOUS_STUDIES => include_str!("../migrations/0013_continuous_studies.sql"),
        ADAPTIVE_LIVE_READINESS => include_str!("../migrations/0014_adaptive_live_readiness.sql"),
        CONTINUOUS_HISTORY_CLEANUP => {
            include_str!("../migrations/0015_continuous_history_cleanup.sql")
        }
        INDEPENDENT_LIVE_INITIALIZATION => {
            include_str!("../migrations/0016_independent_live_initialization.sql")
        }
        CONTINUOUS_RESUME => include_str!("../migrations/0017_continuous_resume.sql"),
        LIVE_READMISSION => include_str!("../migrations/0018_live_readmission.sql"),
        TELEGRAM_RELAY => include_str!("../migrations/0019_telegram_relay.sql"),
        STUDY_EXPECTANCY => include_str!("../migrations/0020_study_expectancy.sql"),
        TELEGRAM_V2_QUEUE => include_str!("../migrations/0021_telegram_v2_queue.sql"),
        HISTORICAL_EXPECTANCY => include_str!("../migrations/0022_historical_expectancy.sql"),
        STANDALONE_PROFILES => include_str!("../migrations/0023_standalone_adaptive_profiles.sql"),
        CONTINUOUS_PENDING_CONFIG => {
            include_str!("../migrations/0024_continuous_pending_config.sql")
        }
        LIVE_SETUP_TRADE_OUTCOME => include_str!("../migrations/0025_live_setup_trade_outcome.sql"),
        STUDY_ACTUAL => include_str!("../migrations/0026_study_actual.sql"),
        STUDY_ORIGINAL_OUTCOMES => include_str!("../migrations/0027_study_original_outcomes.sql"),
        MANUAL_ORIGINAL_OUTCOMES => include_str!("../migrations/0028_manual_original_outcomes.sql"),
        STUDY_ACTUAL_CONTINUOUS => include_str!("../migrations/0029_study_actual_continuous.sql"),
        CONTINUOUS_USER_PAUSE => include_str!("../migrations/0030_continuous_user_pause.sql"),
        MANUAL_RESUME_QUEUE => include_str!("../migrations/0031_manual_resume_queue.sql"),
        STUDY_CURRENT_PRESENTATION => include_str!("../migrations/0032_study_current_presentation.sql"),
        CHART_WORKSPACE => include_str!("../migrations/0033_chart_workspace.sql"),
        RESISTANCE_LIVE_STATE => include_str!("../migrations/0034_resistance_live_state.sql"),
        RESISTANCE_FIXED_FENCE => include_str!("../migrations/0035_resistance_fixed_fence.sql"),
        RESISTANCE_FIXED_PROGRESS => include_str!("../migrations/0036_resistance_fixed_progress.sql"),
        RESISTANCE_MANUAL_ORIGINAL => include_str!("../migrations/0037_resistance_manual_original.sql"),
        NATIVE_ACTIVATION_AUTHORITY => include_str!("../migrations/0038_native_activation_authority.sql"),
        NATIVE_STOPPED_PREDECESSOR => include_str!("../migrations/0039_native_stopped_predecessor.sql"),
        NATIVE_STOPPED_SEALER => include_str!("../migrations/0040_native_stopped_sealer.sql"),
        NATIVE_HOT_COMMIT_IDENTITY => include_str!("../migrations/0041_native_hot_commit_identity.sql"),
        RESISTANCE_CONTINUOUS_ORIGINAL => include_str!("../migrations/0042_resistance_continuous_original.sql"),
        STUDY_ACTUAL_NATIVE_DISABLED => include_str!("../migrations/0043_study_actual_native_disabled.sql"),
        REPLAY_QUEUE_INDEXES => include_str!("../migrations/0044_replay_queue_indexes.sql"),
        CHART_DRAWINGS => include_str!("../migrations/0045_chart_drawings.sql"),
        CHART_DRAWING_DEFAULTS => include_str!("../migrations/0046_chart_drawing_defaults.sql"),
        TRIANGLE_FIXED_CHECKPOINTS => include_str!("../migrations/0047_triangle_fixed_checkpoints.sql"),
        TRIANGLE_FIXED_IDENTITY => include_str!("../migrations/0048_triangle_fixed_identity.sql"),
        TRIANGLE_FIXED_EMIT_FROM => include_str!("../migrations/0049_triangle_fixed_emit_from.sql"),
        TRIANGLE_PENDING_CHECKPOINTS => include_str!("../migrations/0050_triangle_pending_checkpoints.sql"),
        TRIANGLE_ACTIVE_CHECKPOINTS => include_str!("../migrations/0051_triangle_active_checkpoints.sql"),
        TRIANGLE_ADAPTIVE_IDENTITY => include_str!("../migrations/0052_triangle_adaptive_identity.sql"),
        ADAPTIVE_NOTIFICATION_TTL => include_str!("../migrations/0053_adaptive_notification_ttl.sql"),
        TRIANGLE_STUDY_ACTUAL_CONTINUOUS => include_str!("../migrations/0054_triangle_study_actual_continuous.sql"),
        TELEGRAM_ROUTES => include_str!("../migrations/0055_telegram_routes.sql"),
        TRIANGLE_FIXED_GEOMETRY => include_str!("../migrations/0056_triangle_fixed_geometry.sql"),
        FIXED_RECOMMENDATION => include_str!("../migrations/0057_fixed_recommendation.sql"),
        TELEGRAM_IMAGE_SETTINGS => include_str!("../migrations/0058_telegram_image_settings.sql"),
        TELEGRAM_EDIT_QUEUE => include_str!("../migrations/0059_telegram_edit_queue.sql"),
        TELEGRAM_EDIT_FENCE => include_str!("../migrations/0060_telegram_edit_fence.sql"),
        PROFILES_FIXED_LIVE => include_str!("../migrations/0061_profiles_fixed_live.sql"),
        PROFILE_TELEGRAM_ROUTES => include_str!("../migrations/0062_profile_telegram_routes.sql"),
        FIXED_PROFILE_VERSIONS => include_str!("../migrations/0063_fixed_profile_versions.sql"),
        TRIANGLE_VERSION_EPOCH => include_str!("../migrations/0064_triangle_version_epoch.sql"),
        FIXED_PROFILE_ARCHIVE => include_str!("../migrations/0065_fixed_profile_archive.sql"),
        MANUAL_PROFILE_ARCHIVE => include_str!("../migrations/0066_manual_profile_archive.sql"),
        LIVE_READMISSION_SLOT => include_str!("../migrations/0067_live_readmission_slot.sql"),
        TRIANGLE_BOUNDED_FRAME_CHECKPOINTS => include_str!(
            "../migrations/0056_triangle_bounded_frame_checkpoints.sql"
        ),
        other => unreachable!("unknown migration {other}"),
    }
}

/// Applies embedded SQL migrations, recording progress in the legacy
/// `kysely_migration` table so history from the retired TS engine carries over.
/// On databases that already have TS migration history the baseline is
/// recorded without executing: the schema is already established there.
pub async fn ensure_migrations(pool: &PgPool) -> Result<String, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("select pg_advisory_xact_lock(918273645)")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        r#"create table if not exists public.kysely_migration (
            name varchar(255) primary key,
            "timestamp" varchar(255) not null
        )"#,
    )
    .execute(&mut *tx)
    .await?;
    let applied: HashSet<String> = sqlx::query_scalar("select name from public.kysely_migration")
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .collect();
    let history_present = applied
        .iter()
        .any(|name| !MIGRATIONS.contains(&name.as_str()));
    let mut applied_now = 0usize;
    for name in MIGRATIONS {
        if applied.contains(*name) {
            continue;
        }
        if !(history_present && *name == BASELINE) {
            sqlx::raw_sql(migration_source(name))
                .execute(&mut *tx)
                .await?;
            sqlx::query("select pg_catalog.set_config('search_path', 'public', false)")
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(r#"insert into public.kysely_migration (name, "timestamp") values ($1, $2)"#)
            .bind(name)
            .bind(chrono::Utc::now().to_rfc3339())
            .execute(&mut *tx)
            .await?;
        applied_now += 1;
    }
    tx.commit().await?;
    Ok(format!(
        "{applied_now} applied, {} up to date",
        MIGRATIONS.len() - applied_now
    ))
}

#[cfg(test)]
mod profiles_fixed_live_upgrade {
    use super::*;

    /// Production state before 0061: one enabled bullish triangle scan in settings
    /// with its 848-style checkpoints, a disabled algorithm, and legacy fixed setups.
    const BULLISH_PARAMS: &str = r#"{"flatPct":"10","maxBars":180,"minBars":8,"atrPeriod":14,"signalMode":"recognition",
        "timeframes":["1h","30m","15m"],"requirePole":true,"bullishAscending":true,"volumeMultiplier":"1.5"}"#;

    #[tokio::test]
    #[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn profiles_fixed_live_upgrade_keeps_running_scan_first_with_checkpoints() {
        use sqlx::Connection as _;
        let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
            .expect("explicit isolated TEST_DATABASE_URL")
            .parse()
            .unwrap();
        assert!(options.get_database().unwrap().ends_with("_test"));
        assert!(matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1"));
        let name = format!("profiles_fixed_upgrade_{}_test", std::process::id());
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
        let baseline = migration_source(BASELINE)
            .lines()
            .filter(|line| !line.starts_with('\\') && !line.starts_with("SET transaction_timeout"))
            .collect::<Vec<_>>()
            .join("\n");
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql(&format!(
            "{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);"
        ))
        .execute(&mut *tx)
        .await
        .unwrap();
        for migration in MIGRATIONS.iter().take_while(|m| **m != PROFILES_FIXED_LIVE) {
            if *migration != BASELINE {
                sqlx::raw_sql(migration_source(migration)).execute(&mut *tx).await.unwrap();
            }
            sqlx::query("insert into kysely_migration values($1,'prefix-fixture')")
                .bind(migration)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        let analytics = serde_json::json!({"direction":"long","tpPct":null,"slPct":null,"timeShiftMinutes":0,"priceChangePct":null});
        sqlx::query("insert into settings(key,value) values('algorithm:price_volume_spike',$1),('algorithm:triangles_bearish',$2),('algorithm:triangles_bullish',$3),('algorithm:price_drop_volume_spike',$4),('algorithm:unregistered',$5)")
            .bind(serde_json::json!({"algorithmVersion":setups_domain::SPIKE_ALGORITHM_VERSION,"params":{"priceGrowthPct":"17"},"fixedAnalytics":analytics}))
            .bind(serde_json::json!({"enabled":false,"algorithmVersion":"1","params":{"atrPeriod":9}}))
            .bind(serde_json::json!({"enabled":true,"algorithmVersion":"1","params":serde_json::from_str::<serde_json::Value>(BULLISH_PARAMS).unwrap(),"fixedAnalytics":analytics}))
            .bind(serde_json::json!({"enabled":false,"fixedAnalytics":null}))
            .bind(serde_json::json!({"enabled":true,"params":{}}))
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("insert into triangle_fixed_checkpoints(algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open)
            select 'triangles_bullish','1','bybit','S'||n,n,1800000000,repeat(md5(n::text),2)::bytea,1799990040 from generate_series(1,846) n")
            .execute(&mut *tx).await.unwrap();
        let checkpoint = vec![7u8; 64];
        sqlx::query("insert into triangle_fixed_checkpoints(algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open) values('triangles_bullish','1','bybit','BTCUSDT',12,1800000000,$1,1799990040),('triangles_bullish','1','bybit','ETHUSDT',3,1800000060,$1,null)")
            .bind(&checkpoint)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details) values('bybit','linear','BTCUSDT','triangles_bullish','1','{}',to_timestamp(1799999940),to_timestamp(1800000000),'100','{\"figure\":{\"id\":\"legacy-1\"}}'),('bybit','linear','ETHUSDT','price_volume_spike','1','{}',to_timestamp(1799999940),to_timestamp(1800000000),'100','{}')")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let history: Vec<(String, String)> =
            sqlx::query_as("select name,timestamp from kysely_migration order by name")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(ensure_migrations(&pool).await.unwrap(), format!("{} applied, {} up to date", MIGRATIONS.len() - history.len(), history.len()));
        assert_eq!(ensure_migrations(&pool).await.unwrap(), format!("0 applied, {} up to date", MIGRATIONS.len()));

        // The running bullish scan becomes the first profile with exactly its current parameters and analytics.
        let profiles: Vec<(i64, String, bool, String, serde_json::Value, serde_json::Value)> = sqlx::query_as(
            "select id,algorithm_id,enabled,algorithm_version,params,coalesce(fixed_analytics,'null'::jsonb) from fixed_live_profiles order by id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(profiles.len(), 4);
        assert_eq!(profiles[0].1, "triangles_bullish");
        assert!(profiles[0].2);
        assert_eq!(profiles[0].3, "1");
        assert_eq!(profiles[0].4, serde_json::from_str::<serde_json::Value>(BULLISH_PARAMS).unwrap());
        assert_eq!(profiles[0].5, analytics);
        // Then the remaining algorithms alphabetically, each with its own enabled flag.
        assert_eq!(profiles[1].1, setups_domain::SPIKE_DROP_ALGORITHM_ID);
        assert!(!profiles[1].2);
        assert_eq!(profiles[1].5, setups_domain::parameter_metadata::fixed_analytics(&profiles[1].1, None).unwrap());
        assert_eq!(profiles[2].1, setups_domain::SPIKE_ALGORITHM_ID);
        assert!(profiles[2].2);
        assert_eq!(profiles[2].5, analytics);
        for (_, algorithm, _, version, params, _) in &profiles[1..3] {
            let legacy = crate::runs::get_algorithm_params(&pool, algorithm).await.unwrap();
            assert_eq!(version, legacy.algorithm_version());
            assert_eq!(params, &serde_json::json!(legacy));
        }
        assert_eq!(profiles[3].1, "triangles_bearish");
        assert!(!profiles[3].2);
        for (profile, wrong_version) in [(profiles[0].0, "1.1.1"), (profiles[1].0, "1"), (profiles[2].0, "2")] {
            let err = sqlx::query("update fixed_live_profiles set algorithm_version=$2 where id=$1")
                .bind(profile).bind(wrong_version).execute(&pool).await.unwrap_err();
            assert_eq!(err.as_database_error().unwrap().constraint(), Some("fixed_live_profiles_algorithm_version_check"));
        }

        // Checkpoints move with generation/emit_from intact so the restart resumes without duplicate setups.
        let checkpoints: Vec<(i64, String, i64, i64, Option<i64>, i64)> = sqlx::query_as(
            "select profile_id,instrument,generation,next_open,emit_from_open,octet_length(checkpoint)::bigint from triangle_fixed_profile_checkpoints where instrument in ('BTCUSDT','ETHUSDT') order by instrument",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            checkpoints,
            vec![
                (profiles[0].0, "BTCUSDT".into(), 12, 1_800_000_000, Some(1_799_990_040), 64),
                (profiles[0].0, "ETHUSDT".into(), 3, 1_800_000_060, None, 64),
            ]
        );
        let legacy: i64 = sqlx::query_scalar("select count(*) from triangle_fixed_checkpoints")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(legacy, 848);
        let matching = async || sqlx::query_scalar::<_, i64>("select count(*) from triangle_fixed_profile_checkpoints p
            join triangle_fixed_checkpoints c using(algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint)
            where p.profile_id=$1 and p.emit_from_open is not distinct from c.emit_from_open")
            .bind(profiles[0].0).fetch_one(&pool).await.unwrap();
        assert_eq!(matching().await, 848);

        // Legacy setups keep their identity: the old conflict target still infers the partial unique index,
        // and a profile-owned setup may coexist with a legacy setup of the same figure.
        let legacy_again = sqlx::query_scalar::<_, Option<i32>>(
            "insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details) values('bybit','linear','BTCUSDT','triangles_bullish','1','{}',to_timestamp(1799999940),to_timestamp(1800000000),'100','{\"figure\":{\"id\":\"legacy-1\"}}') on conflict (exchange_code,category,symbol,algorithm_id,algorithm_version,open_time,coalesce(details#>>'{figure,id}','')) where adaptive_slot_id is null and fixed_profile_id is null and algorithm_id in ('triangles_bullish','triangles_bearish') do nothing returning id",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert!(legacy_again.is_none());
        let profile_setup: i32 = sqlx::query_scalar(
            "insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,fixed_profile_id) values('bybit','linear','BTCUSDT','triangles_bullish','1','{}',to_timestamp(1799999940),to_timestamp(1800000000),'100','{\"figure\":{\"id\":\"legacy-1\"}}',$1) on conflict (exchange_code,category,symbol,algorithm_id,algorithm_version,open_time,fixed_profile_id,coalesce(details#>>'{figure,id}','')) where adaptive_slot_id is null and fixed_profile_id is not null and algorithm_id in ('triangles_bullish','triangles_bearish') do nothing returning id",
        )
        .bind(profiles[0].0)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(profile_setup > 0);
        let setups: i64 = sqlx::query_scalar("select count(*) from live_setups")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(setups, 3);
        for (version, count) in [("1",848), ("2",0), ("1",0)] {
            let result = crate::fixed_profiles::update(&pool, "admin", profiles[0].0, &profiles[0].1, Some("Renamed"),
                version, &profiles[0].4, Some(&analytics)).await.unwrap();
            assert!(matches!(result, crate::fixed_profiles::FixedProfileOutcome::Applied(_)));
            assert_eq!(matching().await, count);
        }
        assert_eq!(sqlx::query_scalar::<_,i64>("select fixed_profile_id from live_setups where id=$1")
            .bind(profile_setup).fetch_one(&pool).await.unwrap(), profiles[0].0);
        sqlx::query("insert into triangle_fixed_profile_checkpoints(profile_id,algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open)
            values($1,'triangles_bullish','1','bybit','BTCUSDT',1,1800000000,repeat('a',64)::bytea,1800000000)")
            .bind(profiles[0].0).execute(&pool).await.unwrap();
        crate::fixed_profiles::delete(&pool,"admin",profiles[0].0).await.unwrap();
        crate::fixed_profiles::purge_deleted(&pool,"admin").await.unwrap();
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from triangle_fixed_profile_checkpoints where profile_id=$1")
            .bind(profiles[0].0).fetch_one(&pool).await.unwrap(),0);
        assert_eq!(sqlx::query_scalar::<_,i64>("select fixed_profile_id from live_setups where id=$1")
            .bind(profile_setup).fetch_one(&pool).await.unwrap(), profiles[0].0);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&pool).await.unwrap(),3);
        pool.close().await;
        sqlx::query(&format!("drop database {name} with (force)"))
            .execute(&mut admin)
            .await
            .unwrap();
    }
}

#[cfg(test)]
mod profile_telegram_routes_upgrade {
    use super::*;

    /// Queue rows admitted before 0062 learn their fixed profile from the
    /// admitted setup, so lease renewal, edits and image settings resolve the
    /// same effective route after the restart. The view is replaced in place.
    #[tokio::test]
    #[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn profile_telegram_routes_upgrade_backfills_fixed_profile_queue_identity() {
        use sqlx::Connection as _;
        let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
            .expect("explicit isolated TEST_DATABASE_URL")
            .parse()
            .unwrap();
        assert!(options.get_database().unwrap().ends_with("_test"));
        assert!(matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1"));
        let name = format!("profile_telegram_upgrade_{}_test", std::process::id());
        let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("create database {name}")).execute(&mut admin).await.unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new().max_connections(2)
            .connect_with(options.database(&name)).await.unwrap();
        {
            let baseline = migration_source(BASELINE).lines()
                .filter(|line| !line.starts_with('\\') && !line.starts_with("SET transaction_timeout"))
                .collect::<Vec<_>>().join("\n");
            let mut tx = pool.begin().await.unwrap();
            sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);"))
                .execute(&mut *tx).await.unwrap();
            for migration in MIGRATIONS.iter().take_while(|m| **m != PROFILE_TELEGRAM_ROUTES) {
                if *migration != BASELINE {
                    sqlx::raw_sql(migration_source(migration)).execute(&mut *tx).await.unwrap();
                }
                sqlx::query("insert into kysely_migration values($1,'prefix-fixture')").bind(migration).execute(&mut *tx).await.unwrap();
            }
            sqlx::query("update telegram_relay_config set enabled=true,endpoint_url='https://relay.example/',revision=1 where id=1").execute(&mut *tx).await.unwrap();
            sqlx::query("update telegram_registry set channels='[{\"id\":\"c\",\"name\":\"C\"}]' where owner_id='admin'").execute(&mut *tx).await.unwrap();
            // Reproduce the original 0061 constraint and stopped profile, not the corrected bootstrap.
            sqlx::raw_sql("alter table fixed_live_profiles drop constraint fixed_live_profiles_algorithm_version_check;
                alter table fixed_live_profiles add constraint fixed_live_profiles_algorithm_version_check check (algorithm_version in ('1','2'));
                insert into settings(key,value) values('algorithm:price_volume_spike','{\"enabled\":true}');")
                .execute(&mut *tx).await.unwrap();
            let profile: i64 = sqlx::query_scalar("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,enabled) values('admin','price_volume_spike','1','{\"windowMinutes\":17}',false) returning id")
                .fetch_one(&mut *tx).await.unwrap();
            let setup: i32 = sqlx::query_scalar("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details,fixed_profile_id) values('bybit','linear','BTCUSDT','price_volume_spike','1','{}',to_timestamp(0),to_timestamp(60),'1','{}',$1) returning id")
                .bind(profile).fetch_one(&mut *tx).await.unwrap();
            let legacy: i32 = sqlx::query_scalar("insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,params,open_time,close_time,close_price,details) values('bybit','linear','ETHUSDT','price_volume_spike','1','{}',to_timestamp(0),to_timestamp(60),'1','{}') returning id")
                .fetch_one(&mut *tx).await.unwrap();
            for (id, delivery) in [(setup, "live:1:1"), (legacy, "live:1:2")] {
                sqlx::query("insert into telegram_delivery_outbox(setup_id,delivery_id,endpoint_url,settings_revision,owner_id,algorithm_id,fixed_config,raw_close_unix,expires_at,payload,wire_version,channel_id) values($1,$2,'https://relay.example/',1,'admin','price_volume_spike','{}',60,clock_timestamp()+interval '1 hour','{}',3,'c')")
                    .bind(id).bind(delivery).execute(&mut *tx).await.unwrap();
                sqlx::query("insert into telegram_edit_outbox(setup_id,delivery_id,original_delivery_id,channel_id,message_id,original_body_hash,text,entities,payload,settings,algorithm_id,owner_id,endpoint_url,raw_close_unix,expires_at,settings_revision) values($1,$2,$3,'c',1,$4,'t','[]','{}','{}','price_volume_spike','admin','https://relay.example/',60,clock_timestamp()+interval '1 hour',1)")
                    .bind(id).bind(format!("edit:{delivery}")).bind(delivery).bind("0".repeat(64)).execute(&mut *tx).await.unwrap();
            }
            tx.commit().await.unwrap();

            let history = sqlx::query_scalar::<_, i64>("select count(*) from kysely_migration").fetch_one(&pool).await.unwrap();
            assert_eq!(ensure_migrations(&pool).await.unwrap(), format!("{} applied, {} up to date", MIGRATIONS.len() as i64 - history, history));
            let repaired: (String, bool, serde_json::Value, serde_json::Value) = sqlx::query_as(
                "select algorithm_version,enabled,params,fixed_analytics from fixed_live_profiles where id=$1")
                .bind(profile).fetch_one(&pool).await.unwrap();
            assert_eq!(repaired.0, setups_domain::SPIKE_ALGORITHM_VERSION);
            assert!(!repaired.1, "stale settings must not undo Stop");
            assert_eq!(repaired.2, serde_json::json!(setups_domain::SpikeParams { window_minutes: 17, ..Default::default() }));
            assert_eq!(repaired.3, setups_domain::parameter_metadata::fixed_analytics(setups_domain::SPIKE_ALGORITHM_ID, None).unwrap());
            let rows: Vec<(i32, Option<i64>)> = sqlx::query_as("select setup_id,fixed_profile_id from telegram_delivery_outbox order by setup_id").fetch_all(&pool).await.unwrap();
            assert_eq!(rows, vec![(setup, Some(profile)), (legacy, None)]);
            let edits: Vec<(i32, Option<i64>)> = sqlx::query_as("select setup_id,fixed_profile_id from telegram_edit_outbox order by setup_id").fetch_all(&pool).await.unwrap();
            assert_eq!(edits, vec![(setup, Some(profile)), (legacy, None)]);
            // Without any route the inherited route is empty; a profile override is honoured by the view.
            let allowed: i64 = sqlx::query_scalar("select count(*) from telegram_allowed_edits").fetch_one(&pool).await.unwrap();
            assert_eq!(allowed, 0);
            sqlx::query("insert into profile_telegram_routes(owner_id,fixed_profile_id,channel_ids,mode,enabled) values('admin',$1,array['c'],'immediate',true)").bind(profile).execute(&pool).await.unwrap();
            let allowed: i64 = sqlx::query_scalar("select count(*) from telegram_allowed_edits e join telegram_edit_outbox o on o.id=e.id where o.fixed_profile_id=$1").bind(profile).fetch_one(&pool).await.unwrap();
            assert_eq!(allowed, 1);
            crate::fixed_profiles::delete(&pool,"admin",profile).await.unwrap();
            assert_eq!(sqlx::query_scalar::<_,i32>("select setup_id from telegram_edit_outbox").fetch_all(&pool).await.unwrap(),[legacy]);
            assert_eq!(sqlx::query_scalar::<_,i32>("select setup_id from telegram_delivery_outbox").fetch_all(&pool).await.unwrap(),[legacy]);
        }
        pool.close().await;
        sqlx::query(&format!("drop database {name} with (force)")).execute(&mut admin).await.unwrap();
    }

    #[test]
    fn profile_telegram_routes_migration_is_registered() {
        assert!(MIGRATIONS.windows(2).any(|pair| pair == [PROFILE_TELEGRAM_ROUTES, FIXED_PROFILE_VERSIONS]));
        let source = migration_source(PROFILE_TELEGRAM_ROUTES);
        assert!(source.contains("CREATE TABLE profile_telegram_routes"));
        assert!(source.contains("CREATE FUNCTION telegram_effective_route"));
        assert!(source.contains("CREATE FUNCTION telegram_route_allows"));
        assert!(source.contains("DROP VIEW telegram_allowed_edits"));
        assert!(source.contains("ADD COLUMN fixed_profile_id bigint"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resistance_live_state_migration_is_registered() {
        assert!(MIGRATIONS.contains(&RESISTANCE_LIVE_STATE));
        let source = migration_source(RESISTANCE_LIVE_STATE);
        assert!(source.contains("CREATE TABLE resistance_live_states"));
        assert!(source.contains("CREATE TABLE resistance_live_references"));
        assert!(!source.contains("ALTER TABLE"));
    }

    #[test]
    fn resistance_fixed_fence_migration_is_registered() {
        assert!(MIGRATIONS.contains(&RESISTANCE_FIXED_FENCE));
        assert!(migration_source(RESISTANCE_FIXED_FENCE).contains("DEFERRABLE INITIALLY DEFERRED"));
    }

    #[test]
    fn resistance_fixed_progress_migration_is_registered() {
        assert!(MIGRATIONS.contains(&RESISTANCE_FIXED_PROGRESS));
        assert!(migration_source(RESISTANCE_FIXED_PROGRESS).contains("CREATE TABLE resistance_fixed_progress"));
    }

    #[test]
    fn telegram_image_and_edit_migrations_are_registered() {
        assert!(MIGRATIONS.contains(&TELEGRAM_IMAGE_SETTINGS));
        assert!(MIGRATIONS.contains(&TELEGRAM_EDIT_QUEUE));
        let image = migration_source(TELEGRAM_IMAGE_SETTINGS);
        assert!(image.contains("ADD COLUMN image_expectancy boolean"));
        assert!(image.contains("ADD COLUMN image_candles boolean"));
        assert!(image.contains("ADD COLUMN delivery_mode text"));
        let edit = migration_source(TELEGRAM_EDIT_QUEUE);
        assert!(edit.contains("CREATE TABLE telegram_edit_outbox"));
        assert!(edit.contains("CREATE TRIGGER telegram_edit_insert_budget"));
    }

    #[test]
    fn run_names_migration_is_registered_after_baseline() {
        assert_eq!(
            MIGRATIONS,
            &[
                BASELINE,
                RUN_NAMES,
                OPTIMIZATION_STUDIES,
                CONTINUOUS_STUDIES,
                ADAPTIVE_LIVE_READINESS,
                CONTINUOUS_HISTORY_CLEANUP,
                INDEPENDENT_LIVE_INITIALIZATION,
                CONTINUOUS_RESUME,
                LIVE_READMISSION,
                TELEGRAM_RELAY,
                STUDY_EXPECTANCY,
                TELEGRAM_V2_QUEUE,
                HISTORICAL_EXPECTANCY,
                STANDALONE_PROFILES,
                CONTINUOUS_PENDING_CONFIG,
                LIVE_SETUP_TRADE_OUTCOME,
                STUDY_ACTUAL,
                STUDY_ORIGINAL_OUTCOMES,
                MANUAL_ORIGINAL_OUTCOMES,
                STUDY_ACTUAL_CONTINUOUS,
                CONTINUOUS_USER_PAUSE,
                MANUAL_RESUME_QUEUE,
                STUDY_CURRENT_PRESENTATION,
                CHART_WORKSPACE,
                RESISTANCE_LIVE_STATE,
                RESISTANCE_FIXED_FENCE,
                RESISTANCE_FIXED_PROGRESS,
                RESISTANCE_MANUAL_ORIGINAL,
                NATIVE_ACTIVATION_AUTHORITY,
                NATIVE_STOPPED_PREDECESSOR,
                NATIVE_STOPPED_SEALER,
                NATIVE_HOT_COMMIT_IDENTITY,
                RESISTANCE_CONTINUOUS_ORIGINAL,
                STUDY_ACTUAL_NATIVE_DISABLED,
                REPLAY_QUEUE_INDEXES,
                CHART_DRAWINGS,
                CHART_DRAWING_DEFAULTS,
                TRIANGLE_FIXED_CHECKPOINTS,
                TRIANGLE_FIXED_IDENTITY,
                TRIANGLE_FIXED_EMIT_FROM,
                TRIANGLE_PENDING_CHECKPOINTS,
                TRIANGLE_ACTIVE_CHECKPOINTS,
                TRIANGLE_ADAPTIVE_IDENTITY,
                ADAPTIVE_NOTIFICATION_TTL,
                TRIANGLE_STUDY_ACTUAL_CONTINUOUS,
                TELEGRAM_ROUTES,
                TRIANGLE_BOUNDED_FRAME_CHECKPOINTS,
                TRIANGLE_FIXED_GEOMETRY,
                FIXED_RECOMMENDATION,
                TELEGRAM_IMAGE_SETTINGS,
                TELEGRAM_EDIT_QUEUE,
                TELEGRAM_EDIT_FENCE,
                PROFILES_FIXED_LIVE,
                PROFILE_TELEGRAM_ROUTES,
                FIXED_PROFILE_VERSIONS,
                TRIANGLE_VERSION_EPOCH,
                FIXED_PROFILE_ARCHIVE,
                MANUAL_PROFILE_ARCHIVE,
                LIVE_READMISSION_SLOT,
            ]
        );
        let source = migration_source(RUN_NAMES);
        assert!(
            source.contains("ALTER TABLE public.replay_runs ADD COLUMN IF NOT EXISTS name text")
        );
        assert!(
            source.contains("ALTER TABLE public.replay_batches ADD COLUMN IF NOT EXISTS name text")
        );
    }

    #[test]
    fn baseline_is_registered_without_execution_when_history_present() {
        // История TS (001..007) существует — baseline должен только
        // фиксироваться; правило проверяется на живой БД в деплой-верификации.
        assert_eq!(BASELINE, "0010_baseline.sql");
        assert!(migration_source(BASELINE).contains("CREATE TABLE"));
    }

    #[test]
    fn resistance_continuous_original_migration_is_registered() {
        let source = migration_source(RESISTANCE_CONTINUOUS_ORIGINAL);
        assert!(source.contains("original-resistance-continuous-close-1"));
        assert!(source.contains("original-historical-close-1"));
        assert!(!source.contains("UPDATE "));
    }

    #[test]
    fn stopped_sealer_lineage_migration_is_registered() {
        assert!(MIGRATIONS.windows(2).any(|pair|pair==[NATIVE_STOPPED_SEALER,NATIVE_HOT_COMMIT_IDENTITY]));
        let source=migration_source(NATIVE_STOPPED_SEALER);
        assert!(source.contains("CREATE TABLE native_stopped_generation_dependencies"));
        assert!(source.contains("native_stopped_pin_source_dependency"));
        assert!(source.contains("explicit source evidence migration"));
    }

    #[test]
    fn native_hot_commit_identity_is_registered_after_stopped_sealer() {
        assert!(MIGRATIONS.windows(2).any(|pair|pair==[NATIVE_STOPPED_SEALER,NATIVE_HOT_COMMIT_IDENTITY]));
        assert_eq!(MIGRATIONS.iter().filter(|name|**name==NATIVE_HOT_COMMIT_IDENTITY).count(),1);
        let source=migration_source(NATIVE_HOT_COMMIT_IDENTITY);
        assert!(source.contains("create table adaptive_native_hot_commit_identity"));
        assert!(source.contains("generation_id bigint primary key"));
        assert!(source.contains("paid_token bigint not null"));
        assert!(source.contains("paid_attempt integer not null"));
        assert!(source.contains("paid_deadline_unix bigint not null"));
        assert!(source.contains("intent_hash text not null"));
        assert!(!source.to_ascii_uppercase().contains("INSERT INTO"));
        assert!(!source.to_ascii_uppercase().contains("UPDATE "));
    }

    #[test]
    fn triangle_study_actual_continuous_migration_expands_only_the_algorithm_constraint() {
        assert!(MIGRATIONS.windows(2).any(|pair|pair==[ADAPTIVE_NOTIFICATION_TTL,TRIANGLE_STUDY_ACTUAL_CONTINUOUS]));
        let source=migration_source(TRIANGLE_STUDY_ACTUAL_CONTINUOUS);
        for id in ["price_volume_spike","price_drop_volume_spike","resistance_short","triangles_bullish","triangles_bearish"] {
            assert!(source.contains(id));
        }
        assert!(!source.to_ascii_uppercase().contains("UPDATE "));
        assert!(!source.to_ascii_uppercase().contains("INSERT INTO"));
    }

    #[test]
    fn stopped_predecessor_storage_is_registered_without_data_backfill() {
        assert!(MIGRATIONS.contains(&NATIVE_STOPPED_PREDECESSOR));
        let source=migration_source(NATIVE_STOPPED_PREDECESSOR);
        assert!(source.contains("CREATE TABLE native_stopped_predecessors"));
        assert!(source.contains("CREATE TABLE native_stopped_body_pins"));
        assert!(source.contains("ON UPDATE RESTRICT ON DELETE RESTRICT"));
    }

    #[test]
    fn native_activation_authority_migration_is_registered_dormant() {
        assert!(MIGRATIONS.contains(&NATIVE_ACTIVATION_AUTHORITY));
        let source=migration_source(NATIVE_ACTIVATION_AUTHORITY);
        assert!(source.contains("ADD COLUMN native_activation jsonb"));
        assert!(source.contains("adaptive_profiles_native_activation_v1"));
        assert!(!source.contains("UPDATE "));assert!(!source.contains("INSERT "));
    }

    #[tokio::test]
    #[ignore = "requires explicit local TEST_DATABASE_URL ending _test with CREATEDB"]
    async fn replay_queue_indexes_upgrade_preserves_history() {
        use sqlx::Connection as _;
        let options: sqlx::postgres::PgConnectOptions = std::env::var("TEST_DATABASE_URL")
            .expect("explicit isolated TEST_DATABASE_URL")
            .parse().unwrap();
        assert!(options.get_database().unwrap().ends_with("_test"));
        assert!(matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1"));
        let name = format!("replay_queue_upgrade_{}_test", std::process::id());
        let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("create database {name}"))
            .execute(&mut admin).await.unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new().max_connections(2)
            .connect_with(options.database(&name)).await.unwrap();
        let baseline = migration_source(BASELINE).lines()
            .filter(|line| !line.starts_with('\\') && !line.starts_with("SET transaction_timeout"))
            .collect::<Vec<_>>().join("\n");
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql(&format!("{baseline}\nset search_path=public;create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null);"))
            .execute(&mut *tx).await.unwrap();
        for migration in MIGRATIONS.iter().take_while(|m| **m != REPLAY_QUEUE_INDEXES) {
            if *migration != BASELINE {
                sqlx::raw_sql(migration_source(migration)).execute(&mut *tx).await.unwrap();
            }
            sqlx::query("insert into kysely_migration values($1,'prefix-fixture')")
                .bind(migration).execute(&mut *tx).await.unwrap();
        }
        sqlx::query("insert into replay_runs(exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status,origin,error,processed_minutes) select 'bybit','linear','FIXTURE',to_timestamp(1754006400),to_timestamp(1758206400),'resistance_short','fixture','{}'::jsonb,status,origin,case when status='failed' then 'original error' end,10000 from (values ('done','manual'),('failed','manual'),('running','manual'),('cancel_requested','manual'),('queued','manual'),('queued','manual'),('running','continuous'),('queued','study_actual')) as fixture(status,origin)")
            .execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        let snapshot = || async {
            sqlx::query_scalar::<_, serde_json::Value>("select jsonb_agg(to_jsonb(r) order by id) from replay_runs r")
                .fetch_one(&pool).await.unwrap()
        };
        let before = snapshot().await;
        let history: Vec<(String,String)> = sqlx::query_as("select name,timestamp from kysely_migration order by name")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(history.last().unwrap().0, STUDY_ACTUAL_NATIVE_DISABLED);
        assert_eq!(ensure_migrations(&pool).await.unwrap(), format!("{} applied, {} up to date", MIGRATIONS.len()-history.len(), history.len()));
        let indexes: Vec<(String, bool, bool)> = sqlx::query_as("select indexrelid::regclass::text,indisvalid,indisready from pg_index where indrelid='replay_runs'::regclass and indexrelid::regclass::text in ('replay_runs_manual_active','replay_runs_manual_queued') order by 1")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(indexes, vec![("replay_runs_manual_active".into(),true,true),("replay_runs_manual_queued".into(),true,true)]);
        assert_eq!(snapshot().await, before);
        let active: i64 = sqlx::query_scalar("select (select count(*) from replay_runs where origin='manual' and status in ('running','cancel_requested'))+(select count(*) from study_actualizations where status='running')")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(active,2);
        let mut locked = pool.begin().await.unwrap();
        let first: i32 = sqlx::query_scalar("select id from replay_runs where origin='manual' and status='queued' order by id for update skip locked limit 1")
            .fetch_one(&mut *locked).await.unwrap();
        let second: i32 = sqlx::query_scalar("select id from replay_runs where origin='manual' and status='queued' order by id for update skip locked limit 1")
            .fetch_one(&pool).await.unwrap();
        assert_eq!((first,second),(5,6));
        locked.rollback().await.unwrap();
        assert_eq!(ensure_migrations(&pool).await.unwrap(), format!("0 applied, {} up to date", MIGRATIONS.len()));
        let after: Vec<(String,String)> = sqlx::query_as("select name,timestamp from kysely_migration order by name")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(&after[..history.len()], &history);
        assert_eq!(after[history.len()].0, REPLAY_QUEUE_INDEXES);
        assert_eq!(after.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), MIGRATIONS);
        assert_eq!(snapshot().await, before);
        pool.close().await;
        sqlx::query(&format!("drop database {name} with (force)"))
            .execute(&mut admin).await.unwrap();
    }

    #[tokio::test]
    async fn ensure_migrations_bootstraps_fresh_database() {
        use sqlx::Connection as _;
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL absent; fresh-database migration test skipped");
            return;
        };
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        assert!(options.get_database().unwrap_or("").ends_with("_test"));
        assert!(matches!(
            options.get_host(),
            "localhost" | "127.0.0.1" | "::1"
        ));
        let name = format!("migrate_fresh_{}_test", std::process::id());
        let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("drop database if exists {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
        sqlx::query(&format!("create database {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options.database(&name))
            .await
            .unwrap();
        let summary = ensure_migrations(&pool).await.unwrap();
        assert_eq!(
            summary,
            format!("{} applied, 0 up to date", MIGRATIONS.len())
        );
        let runs: i64 = sqlx::query_scalar("select count(*) from replay_runs")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(runs, 0);
        let again = ensure_migrations(&pool).await.unwrap();
        assert_eq!(again, format!("0 applied, {} up to date", MIGRATIONS.len()));
        pool.close().await;
        sqlx::query(&format!("drop database {name} with (force)"))
            .execute(&mut admin)
            .await
            .unwrap();
    }
}
