use serde_json::Value;
use setups_db::admission::{ReplayAdmissionLimits, admit_replay_cache_miss, interrupt_queued_runs};
use setups_db::runs::complete_run_from_cache_by_key;
use setups_db::{DbError, ReplayRun, settings_get};
use setups_db::{canonical_cache_key, fail_interrupted_runs, module_replay_cache_key, run_query};
use setups_detector::PriceVolumeSpikeDetector;
use setups_detector::quality::{QualityInterval, ReplayQuality};
pub use setups_detector::quality::ReplayQualityTracker;
use setups_domain::decimal::DecimalError;
use setups_domain::{
    AlgorithmParams, DetectorBar, PushResult, PushStatus, SkipReason,
    parameter_metadata::{AlgorithmIdentity, SPIKE_DROP_IDENTITY, SPIKE_IDENTITY},
};
use setups_mdclient::{ApiCandleSource, MarketDataClient};
use setups_replay::{CandleSource, CandleSourceQuery, PAGE_LIMIT};
use sqlx::Row;
use sqlx::postgres::PgPool;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;

pub mod adaptive;
pub mod live;
pub mod telegram;
mod preparation;
pub mod resistance_replay;
pub mod triangle_frames;

const CACHE_LOCK_KEY: i64 = 72_423_411;
const PAUSE_POLL: Duration = Duration::from_secs(1);

type IntervalColumns = (Vec<i64>, Vec<i64>, Vec<String>);

#[derive(Debug)]
pub enum WorkerError {
    Db(DbError),
    NativeAdaptive(Box<adaptive::resistance::Error>),
    Detector(DecimalError),
    UnsupportedReplayAlgorithm,
    Source(String),
    PageLimitExceeded(usize),
    Json(String),
    WarmupFailure {cause:Box<WorkerError>,report:adaptive::WarmupFailureReportOutcome},
    WarmupControl(adaptive::WarmupControlOutcome),
    /// Error ownership, not a SQLSTATE/message classifier. Shared live control
    /// operations can fail while an unrelated candidate owns the warmup lane.
    LiveControl {stage: &'static str, cause: Box<WorkerError>},
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WorkerError::Db(error) => write!(f, "{error}"),
            WorkerError::NativeAdaptive(error) => write!(f,"{error}"),
            WorkerError::Detector(error) => write!(f, "detector error: {error}"),
            WorkerError::UnsupportedReplayAlgorithm => f.write_str(UNSUPPORTED_ALGORITHM),
            WorkerError::Source(message) => write!(f, "replay source error: {message}"),
            WorkerError::PageLimitExceeded(size) => {
                write!(f, "replay source exceeded page limit: {size}")
            }
            WorkerError::Json(message) => write!(f, "json error: {message}"),
            WorkerError::WarmupFailure {cause,report} => write!(f,"{cause}; warmup failure report: {report:?}"),
            WorkerError::WarmupControl(outcome)=>write!(f,"warmup supervision lost: {outcome:?}"),
            WorkerError::LiveControl {stage,cause}=>write!(f,"shared live control ({stage}): {cause}"),
        }
    }
}

impl std::error::Error for WorkerError {
    fn source(&self)->Option<&(dyn std::error::Error+'static)> {
        match self {Self::WarmupFailure {cause,..}|Self::LiveControl {cause,..}=>Some(cause.as_ref()),Self::Db(error)=>Some(error),Self::NativeAdaptive(error)=>Some(error.as_ref()),_=>None}
    }
}

impl From<DbError> for WorkerError {
    fn from(error: DbError) -> Self {
        WorkerError::Db(error)
    }
}

impl From<adaptive::resistance::Error> for WorkerError {
    fn from(error:adaptive::resistance::Error)->Self {Self::NativeAdaptive(Box::new(error))}
}

impl From<DecimalError> for WorkerError {
    fn from(error: DecimalError) -> Self {
        WorkerError::Detector(error)
    }
}

impl From<sqlx::Error> for WorkerError {
    fn from(error: sqlx::Error) -> Self {
        WorkerError::Db(DbError::Sqlx(error))
    }
}

impl From<serde_json::Error> for WorkerError {
    fn from(error: serde_json::Error) -> Self {
        WorkerError::Json(error.to_string())
    }
}

impl From<setups_db::admission::QueueError> for WorkerError {
    fn from(error: setups_db::admission::QueueError) -> Self {
        match error {
            setups_db::admission::QueueError::Db(db) => WorkerError::Db(db),
            other => WorkerError::Source(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunOutcome {
    Completed,
    Cancelled,
}

struct ReplayStep {
    status: PushStatus,
    skip_reason: Option<SkipReason>,
    missing_minutes: Option<u32>,
    setup: Option<Value>,
}

impl TryFrom<PushResult> for ReplayStep {
    type Error = serde_json::Error;

    fn try_from(result: PushResult) -> Result<Self, Self::Error> {
        Ok(Self {
            status: result.status,
            skip_reason: result.skip_reason,
            missing_minutes: result.missing_minutes,
            setup: result.setup.map(serde_json::to_value).transpose()?,
        })
    }
}

type ReplayDetector = Box<dyn FnMut(&DetectorBar) -> Result<ReplayStep, WorkerError> + Send>;
type PreparedNumericReplay = (ReplayDetector, u64);
type ReplayFactory = fn(&ReplayRun) -> Result<PreparedNumericReplay, WorkerError>;

const NUMERIC_REPLAY_FACTORIES: &[(AlgorithmIdentity, ReplayFactory)] = &[
    (SPIKE_IDENTITY, |run| {
        let AlgorithmParams::Spike(params) = run_query(run)?.params else {
            return Err(WorkerError::UnsupportedReplayAlgorithm);
        };
        let mut detector = PriceVolumeSpikeDetector::new(params.clone(), None)?;
        Ok((Box::new(move |bar| Ok(detector.push(bar)?.try_into()?)), u64::from(params.baseline_long_days) * 1440))
    }),
    (SPIKE_DROP_IDENTITY, |run| {
        let AlgorithmParams::SpikeDrop(params) = run_query(run)?.params else {
            return Err(WorkerError::UnsupportedReplayAlgorithm);
        };
        let mut detector = PriceVolumeSpikeDetector::new_drop(params.clone(), None)?;
        Ok((Box::new(move |bar| Ok(detector.push(bar)?.try_into()?)), u64::from(params.baseline_long_days) * 1440))
    }),
];

#[cfg(test)]
mod replay_factory_tests {
    use super::*;
    use setups_domain::SpikeSetup;
    use setups_replay::{ArrayCandleSource, CandleBarDto};
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

    #[test]
    fn triangle_description_has_no_replay_factory_or_live_path() {
        use setups_domain::{parameter_metadata, triangles::TRIANGLES_IDENTITY};
        let id = TRIANGLES_IDENTITY.algorithm_id;
        assert!(parameter_metadata::algorithm_description(id, TRIANGLES_IDENTITY.version).is_some());
        assert!(parameter_metadata::algorithm_registration(id).is_none());
        assert!(NUMERIC_REPLAY_FACTORIES.iter().all(|(identity, _)| identity.algorithm_id != id));
        assert!(NUMERIC_REPLAY_FACTORIES.iter().map(|(identity, _)| *identity)
            .eq([SPIKE_IDENTITY, SPIKE_DROP_IDENTITY]));
    }

    #[test]
    fn triangle_replay_cache_keys_match_admission_and_isolate_identity_and_tf_order() {
        use serde_json::json;
        use setups_domain::triangles::{DirectionalTrianglesParams, TRIANGLES_IDENTITY, TrianglesParams};
        use std::collections::BTreeSet;

        let mut keys = BTreeSet::new();
        for frames in [["15m", "1h"], ["1h", "15m"]] {
            let input = json!({"timeframes": frames});
            let legacy = json!(serde_json::from_value::<TrianglesParams>(input.clone()).unwrap());
            let mut same_json = BTreeSet::new();
            for (identity, params) in [
                (TRIANGLES_IDENTITY, legacy.clone()),
                (DirectionalTrianglesParams::<true>::IDENTITY, json!(serde_json::from_value::<DirectionalTrianglesParams<true>>(input.clone()).unwrap())),
                (DirectionalTrianglesParams::<false>::IDENTITY, json!(serde_json::from_value::<DirectionalTrianglesParams<false>>(input).unwrap())),
            ] {
                assert_eq!(params["timeframes"], json!(frames));
                let expected = module_replay_cache_key((identity.algorithm_id, identity.version),
                    ("fixture", "linear", "TEST"), (120, 240), params.clone());
                let mut run = ReplayRun {
                    id: 1, batch_id: None, exchange_code: "fixture".into(), category: "linear".into(), symbol: "TEST".into(),
                    from_ts: chrono::DateTime::from_timestamp(120, 0).unwrap(), to_ts: chrono::DateTime::from_timestamp(240, 0).unwrap(),
                    algorithm_id: identity.algorithm_id.into(), algorithm_version: identity.version.into(),
                    params, status: "running".into(), cache_hit: false,
                };
                assert_eq!(replay_cache_key(&run).unwrap(), expected);
                run.id += 1;
                assert_eq!(replay_cache_key(&run).unwrap(), expected);
                run.algorithm_version = "2".into();
                assert_ne!(replay_cache_key(&run).unwrap(), expected);
                keys.insert(expected);
                // Hold JSON and version fixed to isolate the ID from schema differences.
                run.algorithm_version = "1".into();
                run.params = legacy.clone();
                same_json.insert(replay_cache_key(&run).unwrap());
            }
            assert_eq!(same_json.len(), 3);
        }
        assert_eq!(keys.len(), 6);
    }

    #[test]
    fn legacy_replay_projection_keeps_setup_and_quality_fields() {
        for params in [AlgorithmParams::default(), AlgorithmParams::SpikeDrop(setups_domain::SpikeDropParams::default())] {
            let setup = SpikeSetup {
                algorithm_id: params.algorithm_id().into(), algorithm_version: params.algorithm_version().into(),
                open_time_unix: 60, close_time_unix: 120, close_price: "123.00000001".into(), params, details: None,
            };
            let expected = serde_json::to_value(&setup).unwrap();
            let step = ReplayStep::try_from(PushResult {
                status: PushStatus::Evaluated, continuous_minutes: 3,
                skip_reason: Some(SkipReason::RecentGap), missing_minutes: Some(1), setup: Some(setup),
            }).unwrap();
            assert_eq!(step.setup, Some(expected));
            assert_eq!(step.status, PushStatus::Evaluated);
            assert_eq!(step.skip_reason, Some(SkipReason::RecentGap));
            assert_eq!(step.missing_minutes, Some(1));
        }
    }

    async fn replay_fixture_pool() -> PgPool {
        let options: PgConnectOptions = std::env::var("TEST_DATABASE_URL").unwrap().parse().unwrap();
        assert!(options.get_socket().is_some());
        assert!(options.get_database().is_some_and(|name| {
            name.starts_with("replay_factory_") && name.ends_with("_test")
        }));
        let pool = PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
        let baseline = include_str!("../../db/migrations/0010_baseline.sql")
            .lines()
            .filter(|line| {
                !line.starts_with('\\')
                    && !line.starts_with("SET transaction_timeout")
                    && !line.contains("set_config('search_path'")
            })
            .collect::<Vec<_>>()
            .join("\n");
        sqlx::raw_sql(&baseline).execute(&pool).await.unwrap();

        sqlx::raw_sql("create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null); insert into kysely_migration values('0009_legacy','fixture')")
            .execute(&pool).await.unwrap();
        setups_db::migrate::ensure_migrations(&pool).await.unwrap();
        pool
    }

    #[tokio::test]
    #[ignore = "requires fresh replay_factory_triangle_test on private PG16 socket"]
    async fn triangle_replay_cache_pg_isolates_results_and_quality() {
        use serde_json::json;
        use setups_domain::triangles::{DirectionalTrianglesParams, TRIANGLES_IDENTITY, TrianglesParams};
        let options: PgConnectOptions = std::env::var("TEST_DATABASE_URL").unwrap().parse().unwrap();
        assert_eq!(options.get_database(), Some("replay_factory_triangle_test"));
        let socket = options.get_socket().unwrap();
        assert_eq!(socket.parent(), Some(std::path::Path::new("/tmp/opencode")));
        assert!(socket.file_name().unwrap().to_str().unwrap().starts_with("triangle-cache."));
        let pool = replay_fixture_pool().await;
        let generation = current_generation(&pool).await.unwrap();
        let input = json!({"timeframes":["15m","1h"]});
        let mut published: Vec<(ReplayRun, Value, Value, i32)> = Vec::new();
        for (identity, params, side) in [
            (DirectionalTrianglesParams::<true>::IDENTITY, json!(serde_json::from_value::<DirectionalTrianglesParams<true>>(input.clone()).unwrap()), "long"),
            (DirectionalTrianglesParams::<false>::IDENTITY, json!(serde_json::from_value::<DirectionalTrianglesParams<false>>(input.clone()).unwrap()), "short"),
            (TRIANGLES_IDENTITY, json!(serde_json::from_value::<TrianglesParams>(input).unwrap()), "long"),
        ] {
            let id: i32 = sqlx::query_scalar("insert into replay_runs (exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, status) \
                values ('fixture','linear','TEST',$1,$2,$3,to_timestamp(600),to_timestamp(780),'queued') returning id")
                .bind(identity.algorithm_id).bind(identity.version).bind(&params).fetch_one(&pool).await.unwrap();
            let run = setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap();
            assert_eq!(run.id, i64::from(id));
            let key = replay_cache_key(&run).unwrap();
            assert!(!complete_run_from_cache_by_key(&pool,run.id,&key).await.unwrap());
            for (prior, _, _, _) in &published {
                let foreign = module_replay_cache_key((identity.algorithm_id,identity.version),
                    ("fixture","linear","TEST"),(600,780),prior.params.clone());
                assert!(setups_db::runs::preflight_cache_metadata(&pool,&[foreign]).await.unwrap().is_empty());
            }
            let warmup = published.len() as i64 + 1;
            let mut tracker = ReplayQualityTracker::new(600,780,warmup as u64);
            for at in [600,660,720] { tracker.observe_status(at,PushStatus::Evaluated,None,None); }
            tracker.finish();
            let quality = *tracker.quality();
            let setups = [json!({"algorithmId":identity.algorithm_id,"algorithmVersion":identity.version,
                "params":params,"openTimeUnix":540+60*warmup,"closeTimeUnix":600+60*warmup,
                "closePrice":(100+warmup).to_string(),"details":{"direction":side,"signalMode":"recognition"}})];
            let mut tx = pool.begin().await.unwrap();
            save_page_tx(&mut tx,run.id,&setups,&tracker.drain(),warmup,3,&quality).await.unwrap();
            publish_locked(&mut tx,&run,&generation,&quality,warmup,3,&key).await.unwrap();
            tx.commit().await.unwrap();
            published.push((run,json!(setups),json!(quality),warmup as i32));
        }
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from replay_cache").fetch_one(&pool).await.unwrap(),3);
        for (run,setups,quality,warmup) in published {
            let mut wrong_version = run.clone();
            wrong_version.algorithm_version = "2".into();
            let mut reversed = run.clone();
            reversed.params["timeframes"].as_array_mut().unwrap().reverse();
            for candidate in [wrong_version,reversed] {
                assert!(!complete_run_from_cache_by_key(&pool,run.id,&replay_cache_key(&candidate).unwrap()).await.unwrap());
            }
            let key = module_replay_cache_key((&run.algorithm_id,&run.algorithm_version),
                ("fixture","linear","TEST"),(600,780),run.params.clone());
            for _ in 0..2 {
                let repeat: i32 = sqlx::query_scalar("insert into replay_runs (exchange_code,category,symbol,algorithm_id,algorithm_version,params,from_ts,to_ts,status) \
                    select exchange_code,category,symbol,algorithm_id,algorithm_version,params,from_ts,to_ts,'running' from replay_runs where id=$1 returning id")
                    .bind(run.id as i32).fetch_one(&pool).await.unwrap();
                assert!(complete_run_from_cache_by_key(&pool,i64::from(repeat),&key).await.unwrap());
                let row: (Value,Value,i32,i32,i32) = sqlx::query_as("select setups,quality,quality_source_run_id,warmup_minutes,processed_minutes \
                    from replay_runs where id=$1 and cache_hit and status='done'").bind(repeat).fetch_one(&pool).await.unwrap();
                assert_eq!(row,(setups.clone(),quality.clone(),run.id as i32,warmup,3));
            }
        }
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires a fresh disposable PostgreSQL database on a local socket"]
    async fn registered_detector_drives_historical_replay() {
        let pool = replay_fixture_pool().await;

        let identity = AlgorithmIdentity { algorithm_id: "replay-reservation-fixture", version: "1" };
        let params = serde_json::json!({"warmupMinutes": 1, "shape": {"values": ["a,b"], "enabled": true}});
        assert!(serde_json::from_value::<AlgorithmParams>(params.clone()).is_err());
        let admission_key = module_replay_cache_key(
            (identity.algorithm_id, identity.version), ("fixture", "linear", "TEST"), (120, 240), params.clone(),
        );
        let id: i32 = sqlx::query_scalar(
            "insert into replay_runs (exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, status) \
             values ('fixture', 'linear', 'TEST', $1, $2, $3, to_timestamp(120), to_timestamp(240), 'queued') returning id",
        ).bind(identity.algorithm_id).bind(identity.version)
            .bind(&params).fetch_one(&pool).await.unwrap();
        let run = setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap();
        assert_eq!(run.id, i64::from(id));
        assert_eq!(run.params, params);
        assert_eq!(replay_cache_key(&run).unwrap(), admission_key);
        let factories: &[(AlgorithmIdentity, ReplayFactory)] = &[(identity, |run| {
            let warmup = run.params["warmupMinutes"].as_u64()
                .expect("fixture warmup must be persisted as an integer");
            let run = run.clone();
            let mut observed = 0;
            Ok((Box::new(move |bar| {
                observed += 1;
                Ok(ReplayStep {
                    status: if observed == 1 { PushStatus::Warmup } else { PushStatus::Evaluated },
                    setup: (observed == 2).then(|| serde_json::json!({
                        "algorithmId": run.algorithm_id, "algorithmVersion": run.algorithm_version,
                        "openTimeUnix": bar.open_time_unix, "closeTimeUnix": bar.open_time_unix + 60,
                        "closePrice": bar.close, "params": run.params, "details": null,
                    })),
                    skip_reason: None, missing_minutes: (observed == 2).then_some(1),
                })
            }), warmup))
        })];
        let source = ArrayCandleSource::new([60, 120, 180].into_iter().map(|open_time_unix| CandleBarDto {
            open_time_unix, close: "123".into(), volume: "1".into(), quote_turnover: "123".into(),
        }).collect());
        assert!(matches!(prepare_numeric_replay(&run, NUMERIC_REPLAY_FACTORIES), Err(WorkerError::UnsupportedReplayAlgorithm)));
        let prepare = || prepare_numeric_replay(&run, factories).map(|detector| (replay_cache_key(&run).unwrap(), detector));
        let stopped = AtomicBool::new(false);
        let blocked: ReplayAdmission = |_| Box::pin(std::future::pending());
        let waiting = run_one_prepared(&pool, &run, &source, prepare(), Some((blocked, &stopped)));
        tokio::pin!(waiting);
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut waiting).await.is_err());
        stopped.store(true, Ordering::SeqCst);
        assert_eq!(tokio::time::timeout(Duration::from_secs(3), waiting).await.unwrap().unwrap(), RunOutcome::Cancelled);
        stopped.store(false, Ordering::SeqCst);
        let admit: ReplayAdmission = |bars| {
            assert_eq!(bars, 3);
            Box::pin(async { Box::new(()) as Box<dyn Send> })
        };
        assert_eq!(run_one_prepared(&pool, &run, &source, prepare(), Some((admit, &stopped))).await.unwrap(), RunOutcome::Completed);
        let (status, warmup, processed, setups): (String, i32, i32, Value) = sqlx::query_as(
            "select status, warmup_minutes, processed_minutes, setups from replay_runs where id = $1",
        ).bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!((status.as_str(), warmup, processed), ("done", 1, 2));
        assert_eq!(setups, serde_json::json!([{
            "algorithmId": run.algorithm_id, "algorithmVersion": run.algorithm_version,
            "openTimeUnix": 120, "closeTimeUnix": 180, "closePrice": "123",
            "params": params, "details": null,
        }]));
        let quality: Value = sqlx::query_scalar("select quality from replay_runs where id = $1")
            .bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!(quality["evaluatedWithGapsMinutes"], 1);
        let cached: (Value, Value) = sqlx::query_as("select setups, params from replay_cache where cache_key = $1")
            .bind(&admission_key).fetch_one(&pool).await.unwrap();
        assert_eq!(cached, (setups.clone(), params));

        let repeat_id: i32 = sqlx::query_scalar(
            "insert into replay_runs (exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, status, cache_hit) \
             select exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, 'queued', true \
             from replay_runs where id = $1 returning id",
        ).bind(id).fetch_one(&pool).await.unwrap();
        let repeat = setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap();
        assert_eq!(repeat.id, i64::from(repeat_id));
        assert_eq!(replay_cache_key(&repeat).unwrap(), admission_key);
        assert!(matches!(prepare_numeric_replay(&repeat, NUMERIC_REPLAY_FACTORIES), Err(WorkerError::UnsupportedReplayAlgorithm)));
        execute_inner(&pool, &repeat, "not-a-url", "", None).await.unwrap();
        let from_cache: (String, bool, Value, Value, i32, i32, i32) = sqlx::query_as(
            "select status, cache_hit, setups, quality, warmup_minutes, processed_minutes, quality_source_run_id \
             from replay_runs where id = $1",
        ).bind(repeat_id).fetch_one(&pool).await.unwrap();
        assert_eq!(from_cache, ("done".into(), true, setups, quality, warmup, processed, id));

        // The TS writer at 11ba1a7 persisted six fields, with no gap settings.
        let historical = serde_json::json!({"priceGrowthPct":"12", "windowMinutes":5,
            "baselineLongDays":30, "baselineShortDays":7, "volumeMultiplier":"3", "cooldownMinutes":5});
        let historical_key = "price_volume_spike@1.0.0|fixture/linear/TEST|120-240|baselineLongDays:30,baselineShortDays:7,cooldownMinutes:5,priceGrowthPct:12,volumeMultiplier:3,windowMinutes:5";
        let historical_setups = serde_json::json!([{"algorithmId":"price_volume_spike", "algorithmVersion":"1.0.0",
            "openTimeUnix":120, "closeTimeUnix":180, "closePrice":"123", "params":historical}]);
        sqlx::query("insert into replay_cache (cache_key, exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, setups, warmup_minutes, processed_minutes) \
             values ($1, 'fixture', 'linear', 'TEST', 'price_volume_spike', '1.0.0', $2, to_timestamp(120), to_timestamp(240), $3, 1, 2)")
            .bind(historical_key).bind(&historical).bind(&historical_setups).execute(&pool).await.unwrap();
        for expected_hit in [true, false] {
            if !expected_hit {
                sqlx::query("delete from replay_cache where cache_key = $1").bind(historical_key).execute(&pool).await.unwrap();
            }
            let id: i32 = sqlx::query_scalar(
                "insert into replay_runs (exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, status) \
                 values ('fixture', 'linear', 'TEST', 'price_volume_spike', '1.0.0', $1, to_timestamp(120), to_timestamp(240), 'queued') returning id",
            ).bind(&historical).fetch_one(&pool).await.unwrap();
            let claimed = setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap();
            assert_eq!(claimed.id, i64::from(id));
            let outcome = execute_inner(&pool, &claimed, "not-a-url", "", None).await;
            if expected_hit {
                outcome.unwrap();
                let result: (String, bool, Value, Value) = sqlx::query_as(
                    "select status, cache_hit, params, setups from replay_runs where id = $1",
                ).bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(result, ("done".into(), true, historical.clone(), historical_setups.clone()));
            } else {
                assert_eq!(outcome.unwrap_err(), UNSUPPORTED_ALGORITHM);
            }
        }
    }
}

fn prepare_numeric_replay(
    run: &ReplayRun,
    factories: &[(AlgorithmIdentity, ReplayFactory)],
) -> Result<PreparedNumericReplay, WorkerError> {
    let (_, factory) = factories.iter().find(|(identity, _)| {
        identity.algorithm_id == run.algorithm_id && identity.version == run.algorithm_version
    }).ok_or(WorkerError::UnsupportedReplayAlgorithm)?;
    factory(run)
}

fn replay_cache_key(run: &ReplayRun) -> Result<String, DbError> {
    if (run.algorithm_id.as_str(), run.algorithm_version.as_str()) == (setups_domain::SPIKE_ALGORITHM_ID, "1.0.0") {
        // The original TS writer keyed the saved object without adding defaults.
        if !run.params.is_object() {
            return Err(DbError::Json("expected historical Spike parameters object".into()));
        }
        return Ok(format!(
            "{}@{}|{}/{}/{}|{}-{}|{}",
            run.algorithm_id, run.algorithm_version, run.exchange_code, run.category, run.symbol,
            run.from_ts.timestamp(), run.to_ts.timestamp(), setups_db::canonical_params(&run.params),
        ));
    }
    if matches!(run.algorithm_id.as_str(), setups_domain::SPIKE_ALGORITHM_ID | setups_domain::SPIKE_DROP_ALGORITHM_ID) {
        return Ok(canonical_cache_key(&run_query(run)?));
    }
    Ok(module_replay_cache_key(
        (&run.algorithm_id, &run.algorithm_version),
        (&run.exchange_code, &run.category, &run.symbol),
        (run.from_ts.timestamp(), run.to_ts.timestamp()),
        run.params.clone(),
    ))
}

pub async fn run_one<S: CandleSource>(
    pool: &PgPool,
    run: &ReplayRun,
    source: &S,
) -> Result<RunOutcome, WorkerError> {
    let prepared = replay_cache_key(run).map_err(WorkerError::from)
        .and_then(|key| Ok((key, prepare_numeric_replay(run, NUMERIC_REPLAY_FACTORIES)?)));
    run_one_prepared(pool, run, source, prepared, None).await
}

pub use setups_replay::ReplayAdmission;

async fn run_one_prepared<S: CandleSource>(
    pool: &PgPool,
    run: &ReplayRun,
    source: &S,
    prepared: Result<(String, PreparedNumericReplay), WorkerError>,
    admission: Option<(ReplayAdmission, &AtomicBool)>,
) -> Result<RunOutcome, WorkerError> {
    let result = match prepared {
        Ok((cache_key, (detector, required_minutes))) => {
            run_one_inner(pool, run, source, detector, required_minutes, &cache_key, admission).await
        }
        Err(error) => Err(error),
    };
    if let Err(error) = &result {
        let message = error.to_string();
        let truncated: String = message.chars().take(300).collect();
        let _ = mark_run_failed(pool, run.id, &truncated).await;
    }
    result
}

async fn run_one_inner<S: CandleSource>(
    pool: &PgPool,
    run: &ReplayRun,
    source: &S,
    mut detect: ReplayDetector,
    required_minutes: u64,
    cache_key: &str,
    admission: Option<(ReplayAdmission, &AtomicBool)>,
) -> Result<RunOutcome, WorkerError> {
    let generation = current_generation(pool).await?;
    let from_unix = run.from_ts.timestamp();
    let to_unix = run.to_ts.timestamp();
    let mut tracker = ReplayQualityTracker::new(from_unix, to_unix, required_minutes);
    let warmup_from = from_unix - required_minutes as i64 * 60;
    let mut warmup_minutes: i64 = 0;
    let mut processed_minutes: i64 = 0;
    let mut cursor: Option<i64> = None;

    loop {
        if admission.is_some_and(|(_, stopped)| stopped.load(Ordering::SeqCst))
            || run_status(pool, run.id).await? == "cancel_requested" {
            return Ok(RunOutcome::Cancelled);
        }
        if replay_paused(pool).await? {
            tokio::time::sleep(PAUSE_POLL).await;
            continue;
        }
        let page = source
            .read(&CandleSourceQuery {
                from_unix: warmup_from,
                to_unix,
                after_unix: cursor,
                limit: Some(PAGE_LIMIT as u32),
            })
            .await
            .map_err(WorkerError::Source)?;
        if page.bars.is_empty() {
            break;
        }
        if page.bars.len() > PAGE_LIMIT {
            return Err(WorkerError::PageLimitExceeded(page.bars.len()));
        }
        let lease = if let Some((acquire, stopped)) = admission {
            loop {
                if let Ok(permit) = tokio::time::timeout(PAUSE_POLL, acquire(page.bars.len())).await {
                    break Some(permit);
                }
                loop {
                    if stopped.load(Ordering::SeqCst) || run_status(pool, run.id).await? == "cancel_requested" {
                        return Ok(RunOutcome::Cancelled);
                    }
                    if !replay_paused(pool).await? { break; }
                    tokio::time::sleep(PAUSE_POLL).await;
                }
            }
        } else { None };
        let mut setups_page: Vec<Value> = Vec::new();
        for bar in &page.bars {
            let result = detect(&DetectorBar {
                open_time_unix: bar.open_time_unix,
                close: bar.close.clone(),
                quote_turnover: bar.quote_turnover.clone(),
            })?;
            tracker.observe_status(bar.open_time_unix, result.status, result.skip_reason, result.missing_minutes);
            match result.status {
                PushStatus::Warmup => warmup_minutes += 1,
                PushStatus::Evaluated => processed_minutes += 1,
            }
            if let Some(setup) = result.setup
                && bar.open_time_unix >= from_unix
            {
                setups_page.push(setup);
            }
        }
        let intervals = tracker.drain();
        drop(lease);
        save_page(
            pool,
            run.id,
            &setups_page,
            &intervals,
            warmup_minutes,
            processed_minutes,
            tracker.quality(),
        )
        .await?;
        let Some(next) = page.next_cursor_unix else {
            break;
        };
        if let Some(current) = cursor
            && next <= current
        {
            return Err(WorkerError::Source(
                "replay source cursor did not advance".into(),
            ));
        }
        cursor = Some(next);
    }

    tracker.finish();
    let intervals = tracker.drain();
    publish_run(
        pool,
        run,
        &generation,
        tracker.quality(),
        warmup_minutes,
        processed_minutes,
        &intervals,
        cache_key,
    )
    .await?;
    Ok(RunOutcome::Completed)
}

async fn run_status(pool: &PgPool, run_id: i64) -> Result<String, WorkerError> {
    let row = sqlx::query("select status from replay_runs where id = $1")
        .bind(run_id as i32)
        .fetch_one(pool)
        .await?;
    Ok(row.try_get::<String, _>("status")?)
}

async fn replay_paused(pool: &PgPool) -> Result<bool, WorkerError> {
    Ok(settings_get(pool, "replay")
        .await?
        .and_then(|value| value.get("paused").cloned())
        .is_some_and(|paused| paused == Value::Bool(true)))
}

async fn current_generation(pool: &PgPool) -> Result<String, WorkerError> {
    Ok(settings_get(pool, "replay-cache-generation")
        .await?
        .and_then(|value| {
            value
                .get("generation")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_else(|| "initial".to_string()))
}

fn interval_columns(intervals: &[QualityInterval]) -> Result<IntervalColumns, WorkerError> {
    let mut from_unix = Vec::with_capacity(intervals.len());
    let mut to_unix = Vec::with_capacity(intervals.len());
    let mut reasons = Vec::with_capacity(intervals.len());
    for interval in intervals {
        from_unix.push(interval.from_unix);
        to_unix.push(interval.to_unix);
        reasons.push(
            serde_json::to_value(interval.reason)?
                .as_str()
                .map(str::to_string)
                .unwrap_or_default(),
        );
    }
    Ok((from_unix, to_unix, reasons))
}

/// Persist drained quality intervals with TS `saveQualityPage` semantics: if the
/// run's last stored interval is adjacent to the first drained one and carries
/// the same reason, extend it instead of inserting a new row.
async fn insert_intervals_merged(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: i64,
    intervals: &[QualityInterval],
) -> Result<(), WorkerError> {
    if intervals.is_empty() {
        return Ok(());
    }
    let first = &intervals[0];
    let first_reason = serde_json::to_value(first.reason)?
        .as_str()
        .map(str::to_string)
        .unwrap_or_default();
    let last = sqlx::query(
        "select from_unix::bigint as from_unix, to_unix::bigint as to_unix, reason \
         from replay_quality_intervals where run_id = $1 \
         order by from_unix desc limit 1",
    )
    .bind(run_id as i32)
    .fetch_optional(&mut **tx)
    .await?;
    let mut start = 0;
    if let Some(last) = last {
        let last_from: i64 = last.try_get("from_unix")?;
        let last_to: i64 = last.try_get("to_unix")?;
        let last_reason: String = last.try_get("reason")?;
        if last_reason == first_reason && last_to == first.from_unix {
            sqlx::query(
                "update replay_quality_intervals set to_unix = $2::bigint \
                 where run_id = $1 and from_unix = $3::bigint",
            )
            .bind(run_id as i32)
            .bind(first.to_unix)
            .bind(last_from)
            .execute(&mut **tx)
            .await?;
            start = 1;
        }
    }
    if start < intervals.len() {
        let (from_unix, to_unix, reasons) = interval_columns(&intervals[start..])?;
        sqlx::query(
            "insert into replay_quality_intervals (run_id, from_unix, to_unix, reason) \
             select $1, f, t, r from unnest($2::bigint[], $3::bigint[], $4::text[]) as x(f, t, r)",
        )
        .bind(run_id as i32)
        .bind(&from_unix)
        .bind(&to_unix)
        .bind(&reasons)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn save_page(
    pool: &PgPool,
    run_id: i64,
    setups: &[Value],
    intervals: &[QualityInterval],
    warmup_minutes: i64,
    processed_minutes: i64,
    quality: &ReplayQuality,
) -> Result<(), WorkerError> {
    let mut tx = pool.begin().await?;
    save_page_tx(&mut tx, run_id, setups, intervals, warmup_minutes, processed_minutes, quality).await?;
    tx.commit().await?;
    Ok(())
}

async fn save_page_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, run_id: i64, setups: &[Value],
    intervals: &[QualityInterval], warmup_minutes: i64, processed_minutes: i64, quality: &ReplayQuality,
) -> Result<(), WorkerError> {
    let quality_json = serde_json::to_value(quality)?;
    insert_intervals_merged(tx, run_id, intervals).await?;
    sqlx::query(
        "update replay_runs set setups = coalesce(setups, '[]'::jsonb) || $2::jsonb, \
         warmup_minutes = $3, processed_minutes = $4, quality = $5, \
         quality_source_run_id = $1, updated_at = now() \
         where id = $1 and status in ('running', 'cancel_requested')",
    )
    .bind(run_id as i32)
    .bind(sqlx::types::Json(setups))
    .bind(warmup_minutes as i32)
    .bind(processed_minutes as i32)
    .bind(&quality_json)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn publish_run(
    pool: &PgPool,
    run: &ReplayRun,
    generation: &str,
    quality: &ReplayQuality,
    warmup_minutes: i64,
    processed_minutes: i64,
    intervals: &[QualityInterval],
    cache_key: &str,
) -> Result<(), WorkerError> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query("select status from replay_runs where id = $1 for update")
        .bind(run.id as i32)
        .fetch_one(&mut *tx)
        .await?;
    if row.try_get::<String, _>("status")? != "running" {
        tx.commit().await?;
        return Ok(());
    }
    insert_intervals_merged(&mut tx, run.id, intervals).await?;
    publish_locked(&mut tx, run, generation, quality, warmup_minutes, processed_minutes, cache_key).await?;
    tx.commit().await?;
    Ok(())
}

async fn publish_locked(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, run: &ReplayRun, generation: &str,
    quality: &ReplayQuality, warmup_minutes: i64, processed_minutes: i64, cache_key: &str,
) -> Result<(), WorkerError> {
    let quality_json = serde_json::to_value(quality)?;
    sqlx::query(
        "update replay_runs set status = 'done', quality = $2, quality_source_run_id = id, \
         quality_computed_at = now(), updated_at = now() where id = $1",
    )
    .bind(run.id as i32)
    .bind(&quality_json)
    .execute(&mut **tx)
    .await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(CACHE_LOCK_KEY)
        .execute(&mut **tx)
        .await?;
    let settings_row = settings_get_tx(tx).await?;
    let current = settings_row
        .as_ref()
        .and_then(|value| value.get("generation").and_then(Value::as_str))
        .unwrap_or("initial");
    if current == generation {
        sqlx::query("savepoint replay_cache_publish")
            .execute(&mut **tx)
            .await?;
        let publish = sqlx::query(
            "insert into replay_cache \
             (cache_key, exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, setups, warmup_minutes, processed_minutes, quality, quality_source_run_id, computed_at) \
             select $2, exchange_code, category, symbol, algorithm_id, algorithm_version, params, from_ts, to_ts, \
             coalesce(setups, '[]'::jsonb), $3, $4, quality, quality_source_run_id, now() \
             from replay_runs where id = $1 \
             on conflict (cache_key) do update set \
             setups = excluded.setups, warmup_minutes = excluded.warmup_minutes, \
             processed_minutes = excluded.processed_minutes, quality = excluded.quality, \
             quality_source_run_id = excluded.quality_source_run_id, computed_at = excluded.computed_at",
        )
        .bind(run.id as i32)
        .bind(cache_key)
        .bind(warmup_minutes as i32)
        .bind(processed_minutes as i32)
        .execute(&mut **tx)
        .await;
        if let Err(error) = publish {
            sqlx::query("rollback to savepoint replay_cache_publish")
                .execute(&mut **tx)
                .await?;
            let message: String = error.to_string().chars().take(300).collect();
            sqlx::query("update replay_runs set error = $2 where id = $1")
                .bind(run.id as i32)
                .bind(&message)
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(())
}

fn directional_id(id: &str) -> bool {
    use setups_domain::triangles::DirectionalTrianglesParams;
    id == DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id
        || id == DirectionalTrianglesParams::<false>::IDENTITY.algorithm_id
}

pub enum TriangleRoute<'a> {
    Miss(TriangleRun<'a>),
    Finished(RunOutcome),
}

/// A single claimed manual cache miss. The queue returns a pre-update (queued)
/// snapshot; the locked database row, not that snapshot, owns the lifecycle.
pub struct TriangleRun<'a> {
    run: &'a ReplayRun,
    owner: &'a str,
    generation: String,
    expected_hit: bool,
}

impl<'a> TriangleRun<'a> {
    pub async fn begin(pool: &PgPool, run: &'a ReplayRun, owner: &'a str) -> Result<Self, WorkerError> {
        Self::begin_bound(pool, run, owner, setups_domain::triangles::TRIANGLES_IDENTITY).await
    }

    pub async fn begin_directional(pool: &PgPool, run: &'a ReplayRun, owner: &'a str) -> Result<Self, WorkerError> {
        if run.cache_hit || !Self::valid_binding(run, owner) { return Err(WorkerError::UnsupportedReplayAlgorithm); }
        Self::directional_claim(pool, run, owner).await
    }

    async fn directional_claim(pool: &PgPool, run: &'a ReplayRun, owner: &'a str) -> Result<Self, WorkerError> {
        use setups_domain::triangles::{DirectionalTrianglesParams, VersionedTrianglesParams};
        fn canonical<const B: bool>(run: &ReplayRun) -> bool {
            VersionedTrianglesParams::<B>::decode(&run.algorithm_id, &run.algorithm_version, run.params.clone())
                .and_then(serde_json::to_value).is_ok_and(|value| value == run.params)
        }
        let valid = if run.algorithm_id == DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id {
            canonical::<true>(run)
        } else {
            canonical::<false>(run)
        };
        if !valid { return Err(WorkerError::UnsupportedReplayAlgorithm); }
        let (from, to) = (run.from_ts.timestamp(), run.to_ts.timestamp());
        if from < 0 || from >= to || from % 60 != 0 || to % 60 != 0 || (to-from)/60 > i32::MAX as i64
            || run.from_ts.timestamp_subsec_nanos() != 0 || run.to_ts.timestamp_subsec_nanos() != 0
            || to > chrono::Utc::now().timestamp()
        {
            return Err(WorkerError::Source("invalid directional replay range".into()));
        }
        Ok(Self { run, owner, generation: current_generation(pool).await?, expected_hit: run.cache_hit })
    }

    /// Resolve hits under the same row fence as publication. Only an admitted miss can read the market.
    pub async fn route_directional(pool: &PgPool, run: &'a ReplayRun, owner: &'a str,
        limits: &ReplayAdmissionLimits, stopped: impl Fn() -> bool)
        -> Result<TriangleRoute<'a>, WorkerError> {
        if !Self::valid_binding(run, owner) || !directional_id(&run.algorithm_id) {
            return Err(WorkerError::UnsupportedReplayAlgorithm);
        }
        let mut claim = Self::directional_claim(pool, run, owner).await?;
        let mut tx = if run.cache_hit { setups_db::admission::begin_replay_readmission(pool).await? }
            else { pool.begin().await? };
        if claim.locked_state(&mut tx).await?.0 || stopped() {
            tx.rollback().await?;
            return claim.finish(pool, Ok(None), stopped).await.map(TriangleRoute::Finished);
        }
        sqlx::query("select pg_advisory_xact_lock($1)").bind(CACHE_LOCK_KEY).execute(&mut *tx).await?;
        let hit = sqlx::query("update replay_runs r set status='done',cache_hit=true,setups=c.setups,
            quality=c.quality,quality_source_run_id=c.quality_source_run_id,quality_computed_at=c.computed_at,
            warmup_minutes=c.warmup_minutes,processed_minutes=c.processed_minutes,updated_at=now()
            from replay_cache c where r.id=$1 and c.cache_key=$2 and c.algorithm_id=r.algorithm_id
            and c.algorithm_version=r.algorithm_version and c.params=r.params and c.from_ts=r.from_ts and c.to_ts=r.to_ts
            and c.exchange_code=r.exchange_code and c.category=r.category and c.symbol=r.symbol")
            .bind(run.id as i32).bind(replay_cache_key(run)?).execute(&mut *tx).await?.rows_affected() == 1;
        if stopped() {
            tx.rollback().await?;
            return claim.finish(pool, Ok(None), stopped).await.map(TriangleRoute::Finished);
        }
        if !hit && run.cache_hit {
            if let Err(error) = setups_db::admission::admit_locked_replay_miss(&mut tx, run, limits).await {
                tx.rollback().await?;
                // The queue settles rejected claims against the original cache_hit fence.
                return Err(WorkerError::Source(error.to_string()));
            }
            if stopped() {
                tx.rollback().await?;
                return claim.finish(pool, Ok(None), stopped).await.map(TriangleRoute::Finished);
            }
            claim.expected_hit = false;
        }
        tx.commit().await?;
        if hit { return Ok(TriangleRoute::Finished(RunOutcome::Completed)); }
        Ok(TriangleRoute::Miss(claim))
    }

    pub fn binding(&self) -> &'a ReplayRun { self.run }

    fn valid_binding(run: &ReplayRun, owner: &str) -> bool {
        (1..=i32::MAX as i64).contains(&run.id) && run.batch_id.is_none_or(|id|
            directional_id(&run.algorithm_id) && (1..=i32::MAX as i64).contains(&id))
            && matches!(run.status.as_str(), "queued" | "running") && !owner.is_empty()
    }

    async fn begin_bound(pool: &PgPool, run: &'a ReplayRun, owner: &'a str, identity: AlgorithmIdentity) -> Result<Self, WorkerError> {
        if !Self::valid_binding(run, owner) || run.cache_hit
            || run.algorithm_id != identity.algorithm_id || run.algorithm_version != identity.version
        {
            return Err(WorkerError::UnsupportedReplayAlgorithm);
        }
        Ok(Self { run, owner, generation: current_generation(pool).await?, expected_hit: run.cache_hit })
    }

    async fn locked_state(&self, tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) -> Result<(bool, Option<Value>), WorkerError> {
        if let Some(batch) = self.run.batch_id {
            let valid = sqlx::query_scalar::<_, bool>("select true from replay_batches where id=$1
                and owner_id=$2 and origin='manual' and algorithm_id=$3 and algorithm_version=$4
                and params=$5 and from_ts=$6 and to_ts=$7 and exchange_code=$8 and category=$9
                and instrument_count between 2 and 1000 for share")
                .bind(batch as i32).bind(self.owner).bind(&self.run.algorithm_id).bind(&self.run.algorithm_version)
                .bind(&self.run.params).bind(self.run.from_ts).bind(self.run.to_ts)
                .bind(&self.run.exchange_code).bind(&self.run.category).fetch_optional(&mut **tx).await?;
            if valid.is_none() { return Err(WorkerError::Source("invalid directional replay parent".into())); }
        }
        self.locked_child(tx).await
    }

    async fn locked_child(&self, tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) -> Result<(bool, Option<Value>), WorkerError> {
        let run = self.run;
        sqlx::query_as("select status='cancel_requested',quality #> '{source,canonicalStart}' from replay_runs where id=$1 and owner_id=$2
            and origin='manual' and batch_id is not distinct from $12 and cache_hit=$11 and status in ('running','cancel_requested')
            and algorithm_id=$3 and algorithm_version=$4 and params=$5 and from_ts=$6 and to_ts=$7
            and exchange_code=$8 and category=$9 and symbol=$10 and coalesce(setups,'[]'::jsonb)='[]'::jsonb
            and quality_source_run_id is null and not exists(select 1 from replay_quality_intervals where run_id=$1)
            for update")
            .bind(run.id as i32).bind(self.owner).bind(&run.algorithm_id).bind(&run.algorithm_version)
            .bind(&run.params).bind(run.from_ts).bind(run.to_ts).bind(&run.exchange_code).bind(&run.category).bind(&run.symbol).bind(self.expected_hit)
            .bind(run.batch_id.map(|id| id as i32))
            .fetch_optional(&mut **tx).await?.ok_or_else(|| WorkerError::Source("stale or foreign triangle run".into()))
    }

    pub async fn cancellation_requested(&self, pool: &PgPool) -> Result<bool, WorkerError> {
        Ok(self.reservation_state(pool).await?.0)
    }

    pub async fn reservation_state(&self, pool: &PgPool) -> Result<(bool, i64), WorkerError> {
        let mut tx = pool.begin().await?;
        let (cancel, start) = self.locked_state(&mut tx).await?;
        tx.commit().await?;
        let floor = start.and_then(|v| v.as_i64()).filter(|s| directional_id(&self.run.algorithm_id)
            && (0..self.run.to_ts.timestamp()).contains(s) && s % 60 == 0).unwrap_or(0);
        Ok((cancel, floor))
    }

    pub async fn finish(
        self, pool: &PgPool, result: Result<Option<(Vec<Value>, ReplayQualityTracker)>, WorkerError>,
        stopped: impl Fn() -> bool,
    ) -> Result<RunOutcome, WorkerError> {
        let mut progress = None;
        let result = result.map(|out| out.map(|(setups, tracker)| {
            progress = Some(tracker);
            setups
        }));
        self.finish_observed(pool, result, progress, stopped).await
    }

    pub async fn finish_observed(
        self, pool: &PgPool, result: Result<Option<Vec<Value>>, WorkerError>,
        progress: Option<ReplayQualityTracker>, stopped: impl Fn() -> bool,
    ) -> Result<RunOutcome, WorkerError> {
        let mut tx = pool.begin().await?;
        // A rejected claim may only settle its own child, never read or publish a result.
        let cancel = if result.is_err() && progress.is_none() {
            self.locked_child(&mut tx).await?.0
        } else {
            self.locked_state(&mut tx).await?.0
        } || stopped();
        let mut tracker = progress.unwrap_or_else(|| ReplayQualityTracker::new(
            self.run.from_ts.timestamp(), self.run.to_ts.timestamp(), 0));
        let quality = *tracker.quality();
        let intervals = tracker.drain();
        let warmup = quality.required_history_minutes as i64;
        let processed = quality.evaluated_minutes as i64;
        let mut failure = None;
        if !cancel {
            match result {
                Ok(Some(setups)) if !self.matches_result(&setups, &quality) => {
                    failure = Some(WorkerError::Source("triangle replay result binding mismatch".into()));
                }
                Ok(Some(setups)) => {
                    sqlx::query("savepoint triangle_result").execute(&mut *tx).await?;
                    save_page_tx(&mut tx, self.run.id, &setups, &intervals, warmup, processed, &quality).await?;
                    publish_locked(&mut tx, self.run, &self.generation, &quality, warmup, processed, &replay_cache_key(self.run)?).await?;
                    if !stopped() {
                        tx.commit().await?;
                        return Ok(RunOutcome::Completed);
                    }
                    sqlx::query("rollback to savepoint triangle_result").execute(&mut *tx).await?;
                }
                Ok(None) => (),
                Err(error) => failure = Some(error),
            }
        }
        if directional_id(&self.run.algorithm_id) {
            for page in intervals.chunks(1024) {
                insert_intervals_merged(&mut tx, self.run.id, page).await?;
            }
            sqlx::query("update replay_runs set quality=$2,quality_source_run_id=id,warmup_minutes=$3,
                processed_minutes=$4 where id=$1")
                .bind(self.run.id as i32).bind(serde_json::to_value(quality)?)
                .bind(warmup as i32).bind(processed as i32).execute(&mut *tx).await?;
        }
        sqlx::query("update replay_runs set status=$2, error=$3, updated_at=now() where id=$1")
            .bind(self.run.id as i32).bind(if failure.is_some() { "failed" } else { "cancelled" })
            .bind(failure.as_ref().map(|e| e.to_string().chars().take(300).collect::<String>()))
            .execute(&mut *tx).await?;
        tx.commit().await?;
        failure.map_or(Ok(RunOutcome::Cancelled), Err)
    }

    fn matches_result(&self, setups: &[Value], quality: &ReplayQuality) -> bool {
        use setups_domain::triangles::{DirectionalTrianglesParams, TRIANGLES_IDENTITY};
        let run = self.run;
        if run.algorithm_id == TRIANGLES_IDENTITY.algorithm_id { return true; }
        let side = if run.algorithm_id == DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id { "long" } else { "short" };
        let (from, to) = (run.from_ts.timestamp(), run.to_ts.timestamp());
        quality.requested_minutes == ((to - from) / 60) as u64 && quality.assessed_through_unix == to
            && quality.required_history_minutes <= i32::MAX as u64 && setups.iter().all(|setup| {
                setup["algorithmId"] == run.algorithm_id && setup["algorithmVersion"] == run.algorithm_version
                    && setup["params"] == run.params && setup["details"]["direction"] == side
                    && setup["details"]["signalMode"] == run.params["signalMode"]
                    && (run.algorithm_version != "2" || setup["details"]["quality"].as_u64()
                        .is_some_and(|score| score <= 100 && run.params["minQuality"].as_u64().is_some_and(|min| score >= min)))
                    && setup["openTimeUnix"].as_i64().is_some_and(|at| (from..to).contains(&at)
                        && at % 60 == 0 && setup["closeTimeUnix"] == at + 60)
            })
    }
}

async fn settings_get_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<Option<Value>, WorkerError> {
    let row = sqlx::query("select value from settings where key = 'replay-cache-generation'")
        .fetch_optional(&mut **tx)
        .await?;
    row.map(|row| row.try_get::<Value, _>("value"))
        .transpose()
        .map_err(|error| WorkerError::Db(DbError::Sqlx(error)))
}

async fn mark_run_failed(pool: &PgPool, run_id: i64, message: &str) -> Result<(), WorkerError> {
    sqlx::query(
        "update replay_runs set status = 'failed', error = $2, updated_at = now() where id = $1",
    )
    .bind(run_id as i32)
    .bind(message)
    .execute(pool)
    .await?;
    Ok(())
}

const SHUTDOWN_ERROR: &str = "interrupted by application shutdown";
const UNSUPPORTED_ALGORITHM: &str =
    "unsupported_algorithm_version: create a new run using the current algorithm";

pub struct JobsHandle {
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl JobsHandle {
    pub async fn stop(mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
}

pub async fn start_replay_jobs(
    pool: PgPool,
    market_url: String,
    market_key: String,
    workers: usize,
    poll: Duration,
) -> Result<JobsHandle, WorkerError> {
    start_replay_jobs_with_admission(pool, market_url, market_key, workers, poll, None).await
}

pub async fn start_replay_jobs_with_admission(
    pool: PgPool, market_url: String, market_key: String, workers: usize, poll: Duration,
    admission: Option<ReplayAdmission>,
) -> Result<JobsHandle, WorkerError> {
    start_replay_jobs_with_routes(pool, market_url, market_key, workers, poll, admission, None).await
}

pub type DirectionalReplay = Arc<dyn for<'a> Fn(&'a PgPool, &'a ReplayRun, &'a str, &'a str, &'a AtomicBool)
    -> futures::future::BoxFuture<'a, Result<RunOutcome, WorkerError>> + Send + Sync>;

pub async fn start_replay_jobs_with_routes(
    pool: PgPool, market_url: String, market_key: String, workers: usize, poll: Duration,
    admission: Option<ReplayAdmission>, directional: Option<DirectionalReplay>,
) -> Result<JobsHandle, WorkerError> {
    if workers == 0 {
        // Shadow mode: serve the API without claiming replay work or
        // mutating run state during startup recovery.
        let stopped = Arc::new(AtomicBool::new(true));
        let notify = Arc::new(Notify::new());
        return Ok(JobsHandle {
            stopped,
            notify,
            tasks: Vec::new(),
        });
    }
    fail_interrupted_runs(&pool).await?;
    interrupt_queued_runs(&pool).await?;
    sqlx::query(
        "update replay_runs set status = 'cancelled', updated_at = now() \
         where origin='manual' and status = 'cancel_requested'",
    )
    .execute(&pool)
    .await?;
    let stopped = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(Notify::new());
    let mut tasks = Vec::new();
    for _ in 0..workers.max(1) {
        let worker_pool = pool.clone();
        let worker_market_url = market_url.clone();
        let worker_market_key = market_key.clone();
        let worker_stopped = stopped.clone();
        let worker_notify = notify.clone();
        let directional = directional.clone();
        tasks.push(tokio::spawn(async move {
            worker_loop(
                worker_pool,
                worker_market_url,
                worker_market_key,
                worker_stopped,
                worker_notify,
                poll,
                admission,
                workers,
                directional,
            )
            .await;
        }));
    }
    Ok(JobsHandle {
        stopped,
        notify,
        tasks,
    })
}

async fn worker_loop(
    pool: PgPool,
    market_url: String,
    market_key: String,
    stopped: Arc<AtomicBool>,
    notify: Arc<Notify>,
    poll: Duration,
    admission: Option<ReplayAdmission>,
    capacity: usize,
    directional: Option<DirectionalReplay>,
) {
    loop {
        if stopped.load(Ordering::SeqCst) {
            break;
        }
        let paused = replay_paused(&pool).await.unwrap_or(false);
        let claimed = if paused {
            None
        } else {
            setups_db::runs::resistance::claim(&pool,capacity as i64).await.ok().flatten()
        };
        if let Some(run) = claimed {
            match run {
                setups_db::runs::resistance::Claimed::Legacy(run) if directional_id(&run.algorithm_id) => {
                    let result = match &directional {
                        Some(execute) => execute(&pool, &run, &market_url, &market_key, &stopped).await,
                        None => Err(WorkerError::UnsupportedReplayAlgorithm),
                    };
                    if let Err(error) = result {
                        // Only the queue owns terminal failure for rejected claims (including batches).
                        // finish re-locks the complete binding; terminal, foreign and stale rows are untouched.
                        let rejected = TriangleRun { run: &run, owner: "admin", generation: String::new(), expected_hit: run.cache_hit };
                        if let Err(error) = rejected.finish(&pool, Err(error), || false).await {
                            eprintln!("directional replay failed run_id={} error={error}", run.id);
                        }
                    }
                }
                setups_db::runs::resistance::Claimed::Legacy(run)=>execute_admitted(&pool,&run,&market_url,&market_key,&stopped,admission).await,
                setups_db::runs::resistance::Claimed::Native(run)=>{let _=resistance_replay::execute_market_admitted(&pool,&run,&market_url,&market_key,&stopped,admission).await;}
            }
            continue;
        }
        tokio::select! {
            _ = notify.notified() => {}
            _ = tokio::time::sleep(poll) => {}
        }
    }
}

pub async fn execute_queued_run(
    pool: &PgPool,
    run: &ReplayRun,
    market_url: &str,
    market_key: &str,
    stopped: &AtomicBool,
) {
    execute_admitted(pool, run, market_url, market_key, stopped, None).await;
}

async fn execute_admitted(pool: &PgPool, run: &ReplayRun, market_url: &str, market_key: &str,
    stopped: &AtomicBool, admission: Option<ReplayAdmission>) {
    let outcome = execute_inner(pool, run, market_url, market_key, admission.map(|a| (a, stopped))).await;
    if let Err(message) = &outcome {
        let truncated: String = message.chars().take(500).collect();
        let _ = sqlx::query(
            "update replay_runs set status = 'failed', error = $2, updated_at = now() \
             where id = $1 and status = 'running'",
        )
        .bind(run.id as i32)
        .bind(&truncated)
        .execute(pool)
        .await;
    }
    let _ = sqlx::query(
        "update replay_runs set status = 'cancelled', updated_at = now() \
         where id = $1 and status = 'cancel_requested'",
    )
    .bind(run.id as i32)
    .execute(pool)
    .await;
    if stopped.load(Ordering::SeqCst) {
        let _ = sqlx::query(
            "update replay_runs set status = 'failed', error = $2, updated_at = now() \
             where id = $1 and status = 'running'",
        )
        .bind(run.id as i32)
        .bind(SHUTDOWN_ERROR)
        .execute(pool)
        .await;
    }
}

async fn execute_inner(
    pool: &PgPool,
    run: &ReplayRun,
    market_url: &str,
    market_key: &str,
    admission: Option<(ReplayAdmission, &AtomicBool)>,
) -> Result<(), String> {
    if directional_id(&run.algorithm_id) { return Err(UNSUPPORTED_ALGORITHM.into()); }
    let cache_key = replay_cache_key(run).map_err(|error| error.to_string())?;
    if complete_run_from_cache_by_key(pool, run.id, &cache_key)
        .await
        .map_err(|error| error.to_string())?
    {
        return Ok(());
    }
    if run.cache_hit {
        admit_replay_cache_miss(pool, run, &ReplayAdmissionLimits::default())
            .await
            .map_err(|error| error.to_string())?;
    }
    let prepared = prepare_numeric_replay(run, NUMERIC_REPLAY_FACTORIES);
    #[cfg(feature = "replay-test-support")]
    let prepared = {
        if let Some(module) = setups_detector::replay_test_support::replay_module(&run.algorithm_id, &run.algorithm_version) {
            let (mut detect, warmup) = module.detector(&run.params).map_err(str::to_string)?;
            let detector: ReplayDetector = Box::new(move |bar| {
                let (status, setup) = detect(bar);
                Ok(ReplayStep { status, setup, skip_reason: None, missing_minutes: None })
            });
            Ok((detector, warmup))
        } else {
            prepared
        }
    };
    if matches!(&prepared, Err(WorkerError::UnsupportedReplayAlgorithm)) {
        return Err(UNSUPPORTED_ALGORITHM.to_string());
    }
    let catalog = MarketDataClient::new(market_url, market_key)
        .instruments()
        .await
        .map_err(|error| error.to_string())?;
    let instrument = catalog
        .iter()
        .find(|item| {
            item.exchange == run.exchange_code
                && item.category == run.category
                && item.symbol == run.symbol
        })
        .ok_or_else(|| "instrument not found in market data catalog".to_string())?;
    let source = ApiCandleSource::new(market_url, market_key, instrument.id);
    run_one_prepared(pool, run, &source, prepared.map(|detector| (cache_key, detector)), admission)
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}
