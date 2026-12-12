//! Test-only continuation of a completed search. No entry from the
//! runtime scheduler, HTTP admission or live execution.
use super::*;
use setups_detector::replay_test_support::CONTINUOUS_FIXTURE;

async fn replay_saved_module(
    pool: &PgPool, job: &ChainJob, config: &ContinuousRuntimeConfig,
    cancel: &CancellationToken, allowed: &[(&str, &str)], persistence: &Persistence,
    capture: Option<core::ContinuousCaptureCell>,
) -> Result<(i32, core::CapturedContinuousAnalysis), JobError> {
    let spec: StudyRequest = serde_json::from_value(job.spec.clone())
        .map_err(|e| JobError::new("invalid_persisted_spec", e.to_string()))?;
    let pair = (job.algorithm_id.as_str(), spec.algorithm_version.as_str());
    if job.algorithm_id != spec.algorithm_id || !allowed.contains(&pair) {
        return Err(JobError::new("fixture_module_unavailable", "Saved pair is not allowed"));
    }
    let state = recovery::load(pool, job, &super::super::frozen::identity(job)).await.map_err(database)?;
    if !state.snapshot_committed || state.gate.is_some() {
        return Err(JobError::new("fixture_missing_frozen_search", "Expected a frozen input before finalization"));
    }
    let outcome: core::StudyOutcome = serde_json::from_value(state.search_result.ok_or_else(||
        JobError::new("fixture_missing_frozen_search", "Expected a completed search"))?)
        .map_err(|e| JobError::new("resume_search_result_invalid", e.to_string()))?;
    let best = outcome.best.filter(|_| outcome.reason != TerminationReason::Cancelled)
        .ok_or_else(|| JobError::new("fixture_missing_frozen_search", "Expected a saved winner"))?;
    let context = ContinuousContext { observation_cutoff: job.observation_cutoff };
    let prepared = core::fixture::SavedFixture::prepare(&spec, &best, context).map_err(compute_error)?;
    let deadline = job.research_deadline.ok_or_else(|| JobError::new("resume_deadline_missing", "Missing original deadline"))?;
    let remaining = (deadline - chrono::Utc::now()).to_std().unwrap_or_default();
    if remaining.is_zero() { return Err(interrupted()); }
    let end = std::time::Instant::now() + remaining;
    let input = Arc::new(super::super::frozen::load(pool, job, config.optimizer.max_snapshot_bytes, cancel).await?);
    if !state.replay_committed {
        let estimate = config.optimizer.max_setups_per_candidate.saturating_mul(4096)
            .saturating_add(spec.tp_levels.len().saturating_mul(spec.sl_levels.len()).saturating_mul(4096))
            .saturating_add(config.optimizer.max_request_bytes.saturating_mul(2)).saturating_add(8*1024*1024);
        let budget = db::reserve_storage(pool, job, i64::try_from(estimate).unwrap_or(i64::MAX),
            config.max_database_bytes, &config.replay_admission).await.map_err(database)?.ok_or_else(interrupted)?;
        if !budget.admitted { return Err(JobError::new("resource_limit", "Continuous database budget exceeded")); }
        change_phase(pool, job, "replay", persistence).await?;
        let (cpu_spec, cpu_best, cpu_input, limits) = (spec.clone(), best.clone(), input.clone(), config.optimizer.study_limits());
        let (output, _) = blocking(cancel, None, move |token| {
            let prepared = core::fixture::SavedFixture::prepare(&cpu_spec, &cpu_best, context)?;
            let Some(replay) = prepared.materialize(&cpu_input, &limits, &token, end)? else {return Ok(None);};
            let Some(prefix) = prepared.prefix(&cpu_input, &token)? else {return Ok(None);};
            Ok(Some((replay,prefix)))
        }).await?;
        let (replay,prefix) = output.ok_or_else(interrupted)?;
        if cancel.is_cancelled() || std::time::Instant::now() >= end { return Err(interrupted()); }
        let mut manifest = replay_manifest(&replay);
        manifest["fixtureIdentity"] = json!([pair.0,pair.1]);
        manifest["frozenPrefix"] = json!(prefix);
        let runs = replay.instruments.into_iter().map(|raw| ServiceReplayRun {
            exchange: raw.instrument.exchange, category: raw.instrument.category, symbol: raw.instrument.symbol,
            setups: Value::Array(raw.setups), warmup_minutes: raw.warmup_minutes as i64,
            evaluated_minutes: raw.evaluated_minutes as i64,
        }).collect::<Vec<_>>();
        persistence.call("replay", || db::persist_replay(pool, job, prepared.params(), manifest.clone(), &runs)).await?
            .ok_or_else(interrupted)?;
    }
    change_phase(pool, job, "analytics", persistence).await?;
    let stored = db::load_replay(pool, job, config.optimizer.max_working_bytes).await.map_err(database)?;
    if stored["fixtureIdentity"] != json!([pair.0,pair.1]) {
        return Err(JobError::new("invalid_persisted_replay", "Saved fixture identity differs"));
    }
    let prefix = stored["frozenPrefix"].clone();
    let replay: ContinuousReplay<Value> = serde_json::from_value(stored)
        .map_err(|e| JobError::new("invalid_persisted_replay", e.to_string()))?;
    let limits = config.optimizer.study_limits();
    let (result, _) = blocking(cancel, None, move |token| {
        let prepared = core::fixture::SavedFixture::prepare(&spec, &best, context)?;
        let Some(expected_prefix) = prepared.prefix(&input, &token)? else {return Ok(None);};
        if prefix != json!(expected_prefix) {
            return Err(core::StudyError::InvalidInput("Saved fixture prefix differs".into()));
        }
        let Some(result) = prepared.evaluate(&input, &replay, &limits, &token, end, capture)? else {return Ok(None);};
        if result.evaluation.evaluation.matrix != best.matrix || result.evaluation.evaluation.summary.selected_setup_count != best.support.selected_setup_count {
            return Err(core::StudyError::InvalidInput("Saved fixture outcomes differ from frozen winner".into()));
        }
        Ok(Some(result))
    }).await?;
    let batch = sqlx::query_scalar("select replay_batch_id from continuous_generations where id=$1")
        .bind(job.generation_id).fetch_one(pool).await.map_err(setups_db::DbError::from).map_err(database)?;
    Ok((batch,result.ok_or_else(interrupted)?))
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn continuous_saved_module_uses_exact_pair_and_frozen_json() {
    use sqlx::Row;
    use std::sync::atomic::AtomicUsize;

    persistence_tests::isolated(|pool| async move {
        let module = &CONTINUOUS_FIXTURE;
        let algorithm = module.identity.algorithm_id;
        let version = module.identity.version;
        let allowed = [(algorithm, version)];
        assert!(crate::controls::continuous_adapter(algorithm).is_none());
        let baseline = (module.defaults)();
        let params = json!({"history":{"minutes":4},"trigger":{"close":"110"}});
        let config = ContinuousRuntimeConfig::default();
        let dto = json!({"lookbackDays":1.0/24.0,"minSetupsPerDay":[0],"minMeanExpectancy":0.0,"adaptiveEnabled":false,"study":{
            "algorithmId":algorithm,"algorithmVersion":version,"algorithmParams":baseline,
            "analyticsParams":{"clusterEnabled":true,"clusterGapMinutes":5,"timeShiftMinutes":0,"priceChangePct":null},
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}],
            "direction":"short","tpLevels":[1.0],"slLevels":[1.0],"horizonMinutes":2,"minClosedPerCell":1,"maxTrials":1,"maxSeconds":120,"seed":42}});
        // Bypass HTTP only to seed an internally consistent test generation.
        assert!(setups_db::continuous::configure(&pool,"admin",algorithm,&dto,&[0.0]).await.unwrap());
        assert!(setups_db::continuous::start(&pool,"admin",algorithm).await.unwrap());
        let lease = db::claim_owner(&pool,"module-fixture").await.unwrap().unwrap();
        let mut job = db::prepare_next(&pool,&lease).await.unwrap().unwrap();
        let from = job.observation_cutoff - 3600;
        job.spec["fromUnix"] = json!(from);
        sqlx::query("update continuous_generations set spec=$2 where id=$1")
            .bind(job.generation_id).bind(&job.spec).execute(&pool).await.unwrap();
        sqlx::query("update optimization_studies set spec=$2 where id=$1")
            .bind(job.study_id).bind(&job.spec).execute(&pool).await.unwrap();
        let spec: StudyRequest = serde_json::from_value(job.spec.clone()).unwrap();
        let start = from - 60 - (4 + 5) * 60;
        let is_signal = |open| [from - 240,from - 60,from + 540].contains(&open);
        let input = Arc::new(core::StudyInput {
            instruments: vec![core::InstrumentInput { instrument: spec.instruments[0].clone(),
                detector_bars: (start..job.observation_cutoff).step_by(60).map(|open_time_unix| setups_domain::DetectorBar {
                    open_time_unix, close: if is_signal(open_time_unix) { "110" } else { "100" }.into(), quote_turnover: "1000".into(),
                }).collect(),
                candles: (from-60..job.observation_cutoff).step_by(60).map(|open_time_unix| {
                    let close = if is_signal(open_time_unix) { 110.0 } else { 100.0 };
                    setups_analytics::OhlcCandle { open_time_unix, open: close, high: close, low: close, close }
                }).collect(),
            }],
            snapshot_hash: "synthetic-continuous-module-winner".into(), captured_at: "2026-12-12T00:00:00Z".into(),
        });
        let cancel = CancellationToken::new();
        super::super::frozen::persist(&pool,&job,input.clone(),config.optimizer.max_snapshot_bytes,config.max_runtime_bytes,
            config.max_database_bytes,&config.replay_admission,&cancel).await.unwrap();
        setups_db::continuous::maintenance::set_paused(&pool,"admin",true).await.unwrap();
        let mut outcome = json!({"progress":{"phase":"cleanup","evaluatedCandidates":1,"scorableCandidates":1,"maxTrials":1,"elapsedSeconds":0.0,"bestScore":1.0},
            "reason":"trial_budget","invalidProposals":0,"detectorPasses":1,"baseline":null,"best":{
                "score":1.0,"partial":false,"params":params,
                "analytics":{"clusterEnabled":true,"clusterGapMinutes":5,"timeShiftMinutes":0,"priceChangePct":null,"setupMaturity":0.0,"horizonMinutes":2},
                "matrix":[{"tpPct":1.0,"slPct":1.0,"riskExpectancy":1.0,"avgMovePct":1.0,"closedCount":1,"tpCount":1,"slCount":0,"unclosedCount":0,"noDataCount":0,"priceChangeFilteredCount":0}],
                "provenance":{"optimizerVersion":core::CONTINUOUS_OPTIMIZER_VERSION,"seed":42,"snapshotHash":input.snapshot_hash,"capturedAt":input.captured_at},
                "conclusions":[],"support":{"score":1.0,"setupCount":2,"selectedSetupCount":1,"evaluatedMinutes":60,"warmupMinutes":4},"trialIndex":0}});
        let valid = outcome.clone();
        outcome["best"]["params"]["history"]["minutes"] = json!(0);
        db::finish_search(&pool,&job,&outcome,true).await.unwrap();
        let commits = Arc::new(AtomicUsize::new(0));
        let seen = commits.clone();
        let persistence = Persistence { after_success: Some(Arc::new(move |stage| {
            if stage == "replay" { seen.fetch_add(1,Ordering::SeqCst); }
            Ok(())
        })), ..Persistence::default() };
        let mut wrong = job.clone();
        wrong.spec["algorithmVersion"] = json!("0");
        assert_eq!(replay_saved_module(&pool,&wrong,&config,&cancel,&allowed,&persistence,None).await.unwrap_err().code,"fixture_module_unavailable");
        let error = replay_saved_module(&pool,&job,&config,&cancel,&allowed,&persistence,None).await.unwrap_err();
        assert!(error.message.contains("invalid_continuous_fixture_parameters"),"{error:?}");
        assert!(!sqlx::query_scalar::<_,bool>("select exists(select 1 from replay_batches)").fetch_one(&pool).await.unwrap());
        assert_eq!(commits.load(Ordering::SeqCst),0);
        sqlx::query("update optimization_studies set result=$2 where id=$1").bind(job.study_id).bind(&valid).execute(&pool).await.unwrap();
        let first = replay_saved_module(&pool,&job,&config,&cancel,&allowed,&persistence,None).await.unwrap();
        assert_eq!(first.1.evaluation.evaluation.summary.warmup_minutes,4);
        assert_eq!(first.1.evaluation.evaluation.summary.setup_count,2);
        assert_eq!(first.1.evaluation.evaluation.summary.selected_setup_count,1);
        let stored = db::load_replay(&pool,&job,config.optimizer.max_working_bytes).await.unwrap();
        assert_eq!(stored["instruments"][0]["previousRawCloseUnix"],from-180);
        assert_eq!(stored["instruments"][0]["lastRawCloseUnix"],from+600);
        assert_eq!(stored["instruments"][0]["setups"][0]["eventKind"],"fixture_threshold");
        assert_eq!(stored["instruments"][0]["setups"][0]["params"],params);
        let prefix = &stored["frozenPrefix"];
        let end = prefix["toOpenUnix"].as_i64().unwrap();
        let proof = core::detector_prefix_fingerprint(&input.instruments[0].detector_bars,start,end).unwrap();
        assert_eq!(prefix["fromOpenUnix"],start);
        assert_eq!(prefix["instruments"][0]["sha256"],proof.sha256);
        assert_eq!(prefix["instruments"][0]["barCount"],proof.bar_count);
        let row = sqlx::query("select b.algorithm_id,b.algorithm_version,b.params,r.params run_params,r.setups from replay_batches b join replay_runs r on r.batch_id=b.id where b.id=$1")
            .bind(first.0).fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<String,_>("algorithm_id"),algorithm);
        assert_eq!(row.get::<String,_>("algorithm_version"),version);
        assert_eq!(row.get::<Value,_>("params"),params);
        assert_eq!(row.get::<Value,_>("run_params"),params);
        assert_eq!(row.get::<Value,_>("setups"),stored["instruments"][0]["setups"]);
        let second = replay_saved_module(&pool,&job,&config,&cancel,&allowed,&persistence,None).await.unwrap();
        assert_eq!(first,second);
        assert_eq!(commits.load(Ordering::SeqCst),1);
        let state = recovery::load(&pool,&job,&super::super::frozen::identity(&job)).await.unwrap();
        assert!(state.replay_committed && state.snapshot_committed && state.checkpoint.is_none() && state.gate.is_none());
        assert_eq!(state.search_result.unwrap(),valid);
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from replay_batches),(select count(*) from replay_runs)")
            .fetch_one(&pool).await.unwrap(),(1,1));
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn continuous_searched_module_winner_replays_from_postgres() {
    check_searched_module(1.0, false).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn continuous_searched_module_hands_off_once_without_live_permission() {
    check_searched_module(29.0 / 36.0, true).await;
}

async fn check_searched_module(min_mean: f64, expect_accepted: bool) {
    use setups_db::continuous::{active_adaptive_slots, live, profiles};
    use setups_domain::expectancy::ExpectancyArtifact;
    use sqlx::Row;
    use std::sync::atomic::AtomicUsize;

    persistence_tests::isolated(move |pool| async move {
        let module = &CONTINUOUS_FIXTURE;
        let (algorithm, version) = (module.identity.algorithm_id, module.identity.version);
        let allowed = [(algorithm, version)];
        assert!(crate::controls::continuous_adapter(algorithm).is_none());
        let params = json!({"history":{"minutes":4},"trigger":{"close":"110"}});
        let dto = json!({"lookbackDays":1.0/24.0,"minSetupsPerDay":[0],"minMeanExpectancy":min_mean,"adaptiveEnabled":false,"study":{
            "algorithmId":algorithm,"algorithmVersion":version,
            "algorithmParams":{"history":{"minutes":1},"trigger":{"close":"110"}},
            "algorithmSearch":{"history":[{"minutes":1},{"minutes":4}]},
            "analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":5,"timeShiftMinutes":0,"priceChangePct":null},
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}],
            "direction":"short","tpLevels":[1.0,2.0,4.0],"slLevels":[1.0,2.0,4.0],"horizonMinutes":2,"minClosedPerCell":1,"maxTrials":2,"maxSeconds":120,"seed":42}});
        let config = ContinuousRuntimeConfig::default();
        assert!(setups_db::continuous::configure(&pool,"admin",algorithm,&dto,&[0.0]).await.unwrap());
        assert!(setups_db::continuous::start(&pool,"admin",algorithm).await.unwrap());
        let lease = db::claim_owner(&pool,"searched-module-fixture").await.unwrap().unwrap();
        let job = db::prepare_next(&pool,&lease).await.unwrap().unwrap();
        let spec: StudyRequest = serde_json::from_value(job.spec.clone()).unwrap();
        let signal_open = ((spec.from_unix + 59) / 60) * 60 - 60;
        let start = signal_open - 4*60;
        let cutoff = job.observation_cutoff;
        let prices: Vec<_> = (start..cutoff).step_by(60).filter(|open| *open != start+60)
            .map(|open| (open, match open-signal_open {
                0 | 300 | 600 => 110, 60 | 720 => 116, 360 => 104, 660 => 106, _ => 100,
            })).collect();
        // The prehistory hole hides the initial SL from the four-bar candidate.
        // Its first trade hits every TP; the second hits 1%/2% TP but 4% TP loses to SL.
        let input = Arc::new(core::StudyInput {
            instruments: vec![core::InstrumentInput { instrument: spec.instruments[0].clone(),
                detector_bars: prices.iter().map(|&(open_time_unix, close)| setups_domain::DetectorBar {
                    open_time_unix, close: close.to_string(), quote_turnover: "1000".into(),
                }).collect(),
                candles: prices.iter().filter(|(open,_)| *open >= signal_open).map(|&(open_time_unix, price)| {
                    let close = f64::from(price);
                    setups_analytics::OhlcCandle { open_time_unix, open: close, high: close, low: close, close }
                }).collect(),
            }],
            snapshot_hash: "searched-continuous-module-winner".into(), captured_at: "2026-12-12T00:00:00Z".into(),
        });
        let cancel = CancellationToken::new();
        let identity = super::super::frozen::identity(&job);
        super::super::frozen::persist(&pool,&job,input,config.optimizer.max_snapshot_bytes,config.max_runtime_bytes,
            config.max_database_bytes,&config.replay_admission,&cancel).await.unwrap();
        setups_db::continuous::maintenance::set_paused(&pool,"admin",true).await.unwrap();
        let frozen = super::super::frozen::load(&pool,&job,config.optimizer.max_snapshot_bytes,&cancel).await.unwrap();
        let context = ContinuousContext { observation_cutoff: cutoff };
        let (cpu_spec, cpu_pool, cpu_job, cpu_identity) = (spec.clone(), pool.clone(), job.clone(), identity.clone());
        let limits = config.optimizer.study_limits();
        let max_runtime = config.max_runtime_bytes;
        let handle = tokio::runtime::Handle::current();
        let (outcome, _) = blocking(&cancel, None, move |token| {
            let pause = CancelToken::new();
            let remaining_budget = (cpu_job.research_deadline.unwrap() - chrono::Utc::now()).to_std().unwrap_or_default();
            core::fixture::search_resumable(&cpu_spec,&frozen,context,&limits,core::ContinuousSearchControl {
                cancel: &token, pause: &pause, remaining_budget, resume_checkpoint: None,
                max_checkpoint_bytes: recovery::MAX_CHECKPOINT_BYTES,
            }, |_| {}, |_, bytes| {
                handle.block_on(recovery::save_checkpoint(&cpu_pool,&cpu_job,&cpu_identity,bytes,max_runtime))
                    .map_err(|error| core::StudyError::Execution(error.to_string()))?;
                Ok(core::CheckpointAction::Continue)
            })
        }).await.unwrap();
        let core::ContinuousSearchExit::Completed(outcome) = outcome else { panic!("expected a completed search") };
        assert_eq!(outcome.reason,TerminationReason::TrialBudget);
        assert_eq!(outcome.detector_passes,2);
        assert_eq!(outcome.baseline.as_ref().unwrap().warmup_minutes,1);
        let best = outcome.best.as_ref().unwrap();
        assert_eq!(best.trial_index,1);
        assert_eq!(json!(best.params),params);
        assert_eq!(best.support.warmup_minutes,4);
        assert_eq!(best.analytics.setup_maturity,None);
        let expected_mean = 29.0_f64 / 36.0;
        assert_eq!(best.score,expected_mean);
        let valid = json!(outcome);
        db::finish_search(&pool,&job,&valid,true).await.unwrap();

        let commits = Arc::new(AtomicUsize::new(0));
        let seen = commits.clone();
        let persistence = Persistence { after_success: Some(Arc::new(move |stage| {
            if stage == "replay" { seen.fetch_add(1,Ordering::SeqCst); }
            Ok(())
        })), ..Persistence::default() };
        let mut wrong = valid.clone();
        wrong["best"]["params"]["history"]["minutes"] = json!(3);
        sqlx::query("update optimization_studies set result=$2 where id=$1").bind(job.study_id).bind(&wrong).execute(&pool).await.unwrap();
        let error = replay_saved_module(&pool,&job,&config,&cancel,&allowed,&persistence,None).await.unwrap_err();
        assert!(error.message.contains("fixture winner outside search domain"),"{error:?}");
        assert!(!sqlx::query_scalar::<_,bool>("select exists(select 1 from replay_batches)").fetch_one(&pool).await.unwrap());
        assert_eq!(commits.load(Ordering::SeqCst),0);
        sqlx::query("update optimization_studies set result=$2 where id=$1").bind(job.study_id).bind(&valid).execute(&pool).await.unwrap();

        let (batch, first) = replay_saved_module(&pool,&job,&config,&cancel,&allowed,&persistence,None).await.unwrap();
        let evaluation = first.evaluation;
        assert_eq!(evaluation.evaluation.matrix,best.matrix);
        assert_eq!(evaluation.evaluation.summary,best.support);
        assert!(first.selected_daily.is_none() && first.selected_minutes.is_none());
        let expected_grid = [[1.0,0.5,0.25],[2.0,1.0,0.5],[1.5,0.5,0.0]];
        let levels = [1.0,2.0,4.0];
        let matrix = &evaluation.evaluation.matrix;
        assert_eq!(matrix.len(),9);
        for (i,tp) in levels.into_iter().enumerate() {
            for (j,sl) in levels.into_iter().enumerate() {
                let cell = matrix.iter().find(|cell| (cell.tp_pct,cell.sl_pct) == (tp,sl)).unwrap();
                assert_eq!(cell.risk_expectancy,Some(expected_grid[i][j]),"TP={tp}, SL={sl}");
                assert_eq!((cell.tp_count,cell.sl_count),if i == 2 { (1,1) } else { (2,0) });
            }
        }
        let prepared = core::fixture::SavedFixture::prepare(&spec,best,context).unwrap();
        let selected = prepared.evaluate_gate(&evaluation,expected_mean).unwrap().expect("mean gate accepts equality");
        assert_eq!((selected.tp_pct,selected.sl_pct),(4.0,1.0));
        assert_eq!((selected.raw_r,selected.mean_r,selected.robust_score),(1.5,expected_mean,1.25));
        assert!(prepared.evaluate_gate(&evaluation,expected_mean.next_up()).unwrap().is_none());
        let recommendation = prepared.recommend(&evaluation,expected_mean).unwrap().unwrap();
        assert_eq!(json!(recommendation),json!({
            "direction":"short", "tpPct":4.0, "slPct":1.0, "rawR":1.5, "meanR":expected_mean, "robustScore":1.25,
            "timeShiftMinutes":0, "priceChangePct":null, "clusterEnabled":false, "clusterGapMinutes":null,
            "provenance":{
                "algorithmId":algorithm, "algorithmVersion":version, "optimizerVersion":core::CONTINUOUS_OPTIMIZER_VERSION,
                "seed":42, "snapshotHash":best.provenance.snapshot_hash, "capturedAt":best.provenance.captured_at,
                "fromUnix":spec.from_unix, "toUnix":spec.to_unix, "observationCutoff":cutoff
            }
        }));
        assert!(prepared.recommend(&evaluation,expected_mean.next_up()).unwrap().is_none());
        let mut mismatched = evaluation.clone();
        mismatched.evaluation.matrix[0].closed_count += 1;
        assert!(matches!(prepared.recommend(&mismatched,expected_mean), Err(core::StudyError::InvalidInput(_))));
        mismatched.evaluation.matrix = best.matrix.clone();
        mismatched.evaluation.summary.selected_setup_count += 1;
        assert!(matches!(prepared.recommend(&mismatched,expected_mean), Err(core::StudyError::InvalidInput(_))));
        let candidate = core::StudyCandidate { params: best.params.clone(), analytics: spec.analytics_params.clone() };
        assert_eq!(core::recommend_continuous(&spec,&candidate,&evaluation,&best.provenance,context,expected_mean),
            Err(core::StudyError::InvalidRequest("unknown_algorithm".into())));
        let stored = db::load_replay(&pool,&job,config.optimizer.max_working_bytes).await.unwrap();
        assert_eq!(stored["fromUnix"],spec.from_unix);
        assert_eq!(stored["toUnix"],spec.to_unix);
        assert_eq!(stored["context"]["observationCutoff"],cutoff);
        assert_eq!(stored["provenance"],json!(best.provenance));
        assert_eq!(stored["frozenPrefix"]["fromOpenUnix"],start);
        let end = ((spec.to_unix-1)/60*60).min(cutoff);
        assert_eq!(stored["frozenPrefix"]["toOpenUnix"],end);
        assert_eq!(stored["instruments"][0]["lastRawCloseUnix"],signal_open+660);
        let row = sqlx::query("select b.algorithm_id,b.algorithm_version,b.params,r.algorithm_id run_algorithm_id,r.algorithm_version run_algorithm_version,r.params run_params,r.setups from replay_batches b join replay_runs r on r.batch_id=b.id where b.id=$1")
            .bind(batch).fetch_one(&pool).await.unwrap();
        for column in ["algorithm_id", "run_algorithm_id"] { assert_eq!(row.get::<String,_>(column),algorithm); }
        for column in ["algorithm_version", "run_algorithm_version"] { assert_eq!(row.get::<String,_>(column),version); }
        for column in ["params", "run_params"] { assert_eq!(row.get::<Value,_>(column),params); }
        assert_eq!(row.get::<Value,_>("setups"),stored["instruments"][0]["setups"]);
        let capture = core::ContinuousCaptureCell { tp_pct: selected.tp_pct, sl_pct: selected.sl_pct };
        let (read_batch, captured) = replay_saved_module(&pool,&job,&config,&cancel,&allowed,&persistence,Some(capture)).await.unwrap();
        assert_eq!(read_batch,batch);
        assert_eq!(captured.evaluation,evaluation);
        let daily = captured.selected_daily.unwrap();
        let minutes = captured.selected_minutes.unwrap();
        assert_eq!((daily.tp_pct,daily.sl_pct),(4.0,1.0));
        assert_eq!((minutes.tp_pct,minutes.sl_pct),(4.0,1.0));
        assert_eq!(minutes.version,core::CONTINUOUS_SELECTED_MINUTES_VERSION);
        assert_eq!(minutes.evaluator,core::CONTINUOUS_SELECTED_MINUTES_EVALUATOR);
        let closes = [signal_open+360,signal_open+660];
        assert_eq!(minutes.points,[
            core::ContinuousSelectedMinute { signal_close_unix: closes[0], sum_r: 4.0, closed_count: 1, tp_count: 1, sl_count: 0 },
            core::ContinuousSelectedMinute { signal_close_unix: closes[1], sum_r: -1.0, closed_count: 1, tp_count: 0, sl_count: 1 },
        ]);
        let days = closes.map(|close| close.div_euclid(86_400)*86_400);
        let points: Vec<_> = daily.points.iter().map(|p| {
            (p.day_start_unix,p.row_count,p.tp_count,p.sl_count,p.mean_r)
        }).collect();
        if days[0] == days[1] {
            assert_eq!(points,[(days[0],2,1,1,Some(1.5))]);
        } else {
            assert_eq!(points,[(days[0],1,1,0,Some(4.0)),(days[1],1,0,1,Some(-1.0))]);
        }
        let sum_r: f64 = minutes.points.iter().map(|p| p.sum_r).sum();
        let closed: u64 = minutes.points.iter().map(|p| p.closed_count).sum();
        assert_eq!(sum_r,3.0);
        assert_eq!(sum_r/closed as f64,selected.raw_r);

        let expected_minutes = json!(minutes.points);
        let original_minutes = post_chain_minutes(Some(&selected),Some(minutes)).unwrap().unwrap();
        assert_eq!(json!(original_minutes),expected_minutes);
        let (source, numerical) = post_chain_expectancy(&job,&spec,best,&captured.evaluation,Some(&selected),Some(daily))
            .unwrap().unwrap();
        assert_eq!((source.generation_id,source.study_id,source.slot_id),(job.generation_id,job.study_id,job.slot_id));
        assert_eq!((source.from_unix,source.to_unix,source.observation_cutoff),(spec.from_unix,spec.to_unix,cutoff));
        assert_eq!((source.tp_pct,source.sl_pct),(4.0,1.0));
        assert_eq!(source.provenance,stored["provenance"]);
        assert_eq!(source.effective_analytics,json!(best.analytics));
        let artifact = ExpectancyArtifact::from_json(&serde_json::to_vec(&numerical).unwrap()).unwrap();
        assert_eq!(artifact.source.derived_snapshot_id,setups_db::expectancy::artifact_key(&source).unwrap());
        assert_eq!(artifact.source.study_id,job.study_id.to_string());
        assert_eq!(artifact.source.generation_id,Some(job.generation_id.to_string()));
        assert_eq!(artifact.source.profile_id,Some(job.slot_id.to_string()));
        assert_eq!((artifact.source.tp_pct,artifact.source.sl_pct),(4.0,1.0));
        let provenance = &artifact.source.provenance;
        assert_eq!((provenance.algorithm_id.as_str(),provenance.algorithm_version.as_str()),(algorithm,version));
        assert_eq!((provenance.from_unix,provenance.to_unix,provenance.observation_cutoff),(spec.from_unix,spec.to_unix,cutoff));
        assert_eq!(provenance.optimizer_version,best.provenance.optimizer_version);
        assert_eq!(provenance.seed,best.provenance.seed);
        assert_eq!(provenance.snapshot_hash,best.provenance.snapshot_hash);
        assert_eq!(provenance.captured_at,best.provenance.captured_at);
        let cell = artifact.selected_cell.as_ref().unwrap();
        assert_eq!(cell.raw_r.as_ref().copied(),Some(1.5));
        assert_eq!((cell.closed_count,cell.tp_count,cell.sl_count),(2,1,1));
        assert_eq!(artifact.matrix_mean_r.as_ref().copied(),Some(expected_mean));
        let artifact_points: Vec<_> = artifact.daily.as_ref().unwrap().iter().map(|p| {
            (p.day_start_unix,p.row_count,p.tp_count,p.sl_count,p.mean_r)
        }).collect();
        assert_eq!(artifact_points,points);
        assert_eq!(commits.load(Ordering::SeqCst),1);
        let state = recovery::load(&pool,&job,&identity).await.unwrap();
        assert!(state.replay_committed && state.snapshot_committed && state.gate.is_none());
        assert!(!sqlx::query_scalar::<_,bool>("select exists(select 1 from adaptive_profile_handoffs where generation_id=$1)")
            .bind(job.generation_id).fetch_one(&pool).await.unwrap());
        assert!(!sqlx::query_scalar::<_,bool>("select exists(select 1 from study_expectancy_artifacts)")
            .fetch_one(&pool).await.unwrap());
        assert_eq!(state.search_result.unwrap(),valid);

        let threshold = job.config["minMeanExpectancy"].as_f64().unwrap();
        assert_eq!(threshold,min_mean);
        let expected_recommendation = if expect_accepted { json!(recommendation) } else { Value::Null };
        let recommendation = prepared.recommend(&captured.evaluation,threshold).unwrap();
        assert_eq!(json!(recommendation),expected_recommendation);
        let gate = recovery::Gate {
            result: json!({"best":best,"selectedCell":selected,"meanExpectancy":expected_mean,
                "analytics":captured.evaluation,"recommendation":recommendation,"setupSetId":format!("batch-{batch}")}),
            accepted: recommendation.is_some(),
            mean: Some(expected_mean),
            selected: Some(json!(selected)),
        };
        let mut first_artifact_id = None;
        for _ in 0..2 {
            assert!(recovery::save_gate_with_expectancy_minutes(&pool,&job,&identity,&gate,
                Some((&source,&numerical)),Some(&original_minutes)).await.unwrap());
            let state = recovery::load(&pool,&job,&identity).await.unwrap();
            assert!(state.replay_committed && state.snapshot_committed);
            assert_eq!(state.search_result.unwrap(),valid);
            let saved = state.gate.unwrap();
            assert_eq!(saved.accepted,expect_accepted);
            assert_eq!(saved.mean,gate.mean);
            assert_eq!(saved.result["recommendation"],expected_recommendation);
            let sealed = setups_db::expectancy::get_by_identity(&pool,&source).await.unwrap().unwrap();
            assert_eq!(sealed.identity,source);
            assert_eq!(sealed.key,artifact.source.derived_snapshot_id);
            assert_eq!(*first_artifact_id.get_or_insert(sealed.id),sealed.id);
            let persisted = ExpectancyArtifact::from_json(&serde_json::to_vec(&sealed.numerical_snapshot).unwrap()).unwrap();
            assert_eq!(persisted,artifact);
            // Compare JSONB without treating PostgreSQL's numeric notation as a payload change.
            let linked: bool = sqlx::query_scalar(
                "select exists(select 1 from continuous_generations g
                 join continuous_runtime_artifacts r on r.generation_id=g.id
                 join replay_batches b on b.id=g.replay_batch_id and b.continuous_generation_id=g.id
                 join study_expectancy_artifacts a on a.id=g.expectancy_artifact_id and a.id=b.expectancy_artifact_id
                 join study_original_outcomes o on o.artifact_id=a.id and o.source_key=a.artifact_key
                 where g.id=$1 and g.study_id=$2 and g.status='running' and b.id=$3 and a.id=$4
                 and a.source_generation_id=g.id and a.source_study_id=g.study_id and a.source_slot_id=g.slot_id
                 and r.gate_result=$5::jsonb and r.gate_selected=$6::jsonb and r.gate_expectancy_required
                 and o.kernel=$7 and o.minutes=$8::jsonb)")
                .bind(job.generation_id).bind(job.study_id).bind(batch).bind(sealed.id)
                .bind(&gate.result).bind(&gate.selected).bind(core::CONTINUOUS_SELECTED_MINUTES_EVALUATOR)
                .bind(&expected_minutes).fetch_one(&pool).await.unwrap();
            assert!(linked,"gate, numerical artifact and minute ledger must share the original generation and replay");
        }

        assert!(sqlx::query_scalar::<_,bool>("select exists(select 1 from continuous_frozen_chunks where generation_id=$1)")
            .bind(job.generation_id).fetch_one(&pool).await.unwrap());
        let saved = recovery::load(&pool,&job,&identity).await.unwrap().gate.unwrap();
        assert!(db::finalize(&pool,&job,&saved.result,saved.accepted,saved.mean,saved.selected.as_ref()).await.unwrap());

        let retained: bool = sqlx::query_scalar(
            "select exists(select 1 from continuous_generations g
             join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id
             join replay_batches b on b.id=g.replay_batch_id and b.continuous_generation_id=g.id
             join study_expectancy_artifacts a on a.id=g.expectancy_artifact_id and a.id=b.expectancy_artifact_id
             join study_original_outcomes o on o.artifact_id=a.id and o.source_key=a.artifact_key
             where g.id=$1 and s.id=$2 and b.id=$3 and a.id=$4
             and g.status='completed' and g.phase='completed' and g.accepted=$9
             and s.status='completed' and g.result=$5::jsonb and s.result=$6::jsonb
             and a.numerical_snapshot=$7::jsonb and o.minutes=$8::jsonb)")
            .bind(job.generation_id).bind(job.study_id).bind(batch).bind(first_artifact_id.unwrap())
            .bind(&saved.result).bind(&valid).bind(&numerical).bind(&expected_minutes).bind(expect_accepted)
            .fetch_one(&pool).await.unwrap();
        assert!(retained,"finalization must preserve the exact saved study and outcomes");
        assert_eq!(db::load_replay(&pool,&job,config.optimizer.max_working_bytes).await.unwrap(),stored);
        assert_eq!(sqlx::query_as::<_,(i64,i64,i64)>("select (select count(*) from continuous_generations),
            (select count(*) from continuous_runtime_artifacts),(select count(*) from continuous_frozen_chunks)")
            .fetch_one(&pool).await.unwrap(),(1,0,0));

        let owner = job.lease.owner_id.as_str();
        if expect_accepted {
            let handoff = || sqlx::query_scalar::<_,String>(
                "select status from adaptive_profile_handoffs where owner_id=$1 and slot_id=$2 and generation_id=$3")
                .bind(owner).bind(job.slot_id).bind(job.generation_id).fetch_one(&pool);
            assert_eq!(handoff().await.unwrap(),"pending");
            assert!(profiles::detail(&pool,owner,job.slot_id).await.unwrap().is_none());
            assert_eq!(profiles::accept_handoffs(&pool,owner).await.unwrap(),1);
            assert_eq!(profiles::accept_handoffs(&pool,owner).await.unwrap(),0);
            assert_eq!(handoff().await.unwrap(),"accepted");

            let listed = profiles::list(&pool,owner,None,0,10).await.unwrap();
            assert_eq!(listed["total"],1);
            let profile = &listed["profiles"][0];
            assert_eq!(profile["id"],job.slot_id);
            assert_eq!(profile["algorithmId"],algorithm);
            assert_eq!(profile["studyId"],job.study_id);
            assert_eq!(profile["acceptedGenerationId"],job.generation_id);
            assert_eq!(profile["pendingGenerationId"],job.generation_id);
            assert_eq!(profile["status"],"warming");
            assert_eq!(profile["pendingStatus"],"warming");
            assert_eq!(profile["meanExpectancy"].as_f64(),Some(expected_mean));
            assert_eq!(profile["selectedCell"],json!(selected));
            assert_eq!(profile["adaptiveEnabled"],false);
            assert_eq!(profile["blockingReason"],"adaptive_permission_disabled");
            assert!(profile["activeGenerationId"].is_null());
            let detail = profiles::detail(&pool,owner,job.slot_id).await.unwrap().unwrap();
            assert_eq!(detail["spec"],job.spec);
            assert_eq!(detail["result"],saved.result);
            assert_eq!(detail["result"]["best"]["params"],params);
            assert_eq!(detail["result"]["recommendation"],expected_recommendation);
            assert!(live::pending_adaptive_slots(&pool,owner).await.unwrap().is_empty());
            assert!(active_adaptive_slots(&pool,owner).await.unwrap().is_empty());
            return;
        }
        let artifact_id = first_artifact_id.unwrap();
        let archive = setups_db::study_display::original_observed(&pool,owner,job.study_id,Some(artifact_id),"UTC")
            .await.unwrap().expect("finalized original archive remains readable");
        assert_eq!(archive.fidelity,"native_original");
        assert_eq!(archive.daily.iter().map(|p| (p.day_unix,p.closed_count,p.tp_count,p.sl_count,p.mean_r))
            .collect::<Vec<_>>(),points);
        assert!(setups_db::study_display::original_observed(&pool,"foreign-owner",job.study_id,Some(artifact_id),"UTC")
            .await.unwrap().is_none());

        use crate::study_actual::model;
        use setups_domain::parameter_metadata::AlgorithmIdentity;
        const EXACT: &[AlgorithmIdentity] = &[CONTINUOUS_FIXTURE.identity];
        const WRONG_VERSION: &[AlgorithmIdentity] = &[AlgorithmIdentity {
            algorithm_id: CONTINUOUS_FIXTURE.identity.algorithm_id, version: "0",
        }];
        let view = model::fixture_original_view(&pool,job.study_id,owner,EXACT).await.unwrap();
        assert_eq!((view.algorithm_id.as_str(),view.algorithm_version.as_str()),(algorithm,version));
        assert_eq!((view.tp_pct,view.sl_pct),(4.0,1.0));
        assert_eq!(view.source_artifact_id,Some(artifact_id));
        assert_eq!(view.artifact.as_ref(),Some(&artifact));
        assert_eq!(model::fixture_original_view(&pool,job.study_id,"foreign-owner",EXACT).await.unwrap_err(),"study_not_found");
        assert_eq!(model::fixture_original_view(&pool,job.study_id,owner,WRONG_VERSION).await.unwrap_err(),"algorithm_version_unavailable");

        use crate::study_presentation as presentation;
        let (original, observed, identity) = presentation::original(&pool,owner,job.study_id,&view).await.unwrap();
        assert_eq!(original,artifact);
        assert_eq!(identity,view.source_identity);
        assert_eq!(observed.iter().map(|p| (p.day_unix,p.closed_count,p.tp_count,p.sl_count,p.mean_r))
            .collect::<Vec<_>>(),points);
        let prepared = presentation::render_owned(&pool,||presentation::prepare(
            owner,job.study_id,&view,&original,observed,&[],vec![],cutoff,None,None)).await.unwrap();
        assert_eq!(prepared.numerical,numerical);
        let snapshot = &prepared.snapshot;
        assert_eq!(snapshot["source"],"initial");
        assert!(snapshot["sourceRevision"].is_null());
        assert_eq!(snapshot["studyId"],job.study_id);
        assert_eq!(snapshot["generationId"],job.generation_id);
        assert_eq!(snapshot["sourceArtifactId"],artifact_id);
        assert_eq!(snapshot["observationCutoff"],cutoff);
        assert_eq!((snapshot["tpPct"].as_f64(),snapshot["slPct"].as_f64()),(Some(4.0),Some(1.0)));
        assert_eq!(snapshot["meanR"],1.5);
        assert_eq!(snapshot["decisionR"],1.5);
        assert_eq!(snapshot["closedCount"],2);
        assert_eq!(snapshot["tpCount"],1);
        assert_eq!(snapshot["slCount"],1);
        assert!(prepared.png.starts_with(b"\x89PNG\r\n\x1a\n") && prepared.png.len()>8);
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from study_current_presentations),
            (select count(*) from study_actualizations)").fetch_one(&pool).await.unwrap(),(0,0));

        let mut invalid = valid.clone();
        invalid["best"]["params"]["history"]["minutes"] = json!(0);
        for result in [&invalid,&valid] {
            sqlx::query("update optimization_studies set result=$2 where id=$1")
                .bind(job.study_id).bind(result).execute(&pool).await.unwrap();
            let view = model::fixture_original_view(&pool,job.study_id,owner,EXACT).await;
            if result == &invalid {
                assert_eq!(view.unwrap_err(),"winning_parameters_unavailable");
            } else {
                assert_eq!(view.unwrap().source_artifact_id,Some(artifact_id));
            }
        }

        // The test allowlist is not used by normal presentation or refresh.
        assert_eq!(model::original_view(&pool,job.study_id,owner).await.unwrap_err(),"winning_parameters_unavailable");
        assert_eq!(model::original_view(&pool,job.study_id,"foreign-owner").await.unwrap_err(),"study_not_found");
        assert_eq!(model::source(&pool,job.study_id,owner,cutoff+60).await.unwrap_err(),"winning_parameters_unavailable");

        use setups_db::study_presentation as saved_presentation;
        assert!(saved_presentation::publish_initial(&pool,&prepared).await.unwrap());
        let summary = saved_presentation::summary(&pool,owner,job.study_id).await.unwrap();
        assert_eq!(summary["status"],"available");
        let mut published = summary["snapshot"].as_object().unwrap().clone();
        let revision = published.remove("revision").unwrap().as_i64().unwrap();
        assert_eq!(revision,1);
        assert!(published.remove("publishedAt").unwrap().is_string());
        assert!(published.remove("pngSha256").unwrap().is_string());
        let mut expected = snapshot.clone();
        expected.as_object_mut().unwrap().remove("revision");
        assert_eq!(Value::Object(published),expected);

        assert!(!saved_presentation::publish_initial(&pool,&prepared).await.unwrap());
        assert_eq!(saved_presentation::summary(&pool,owner,job.study_id).await.unwrap(),summary);
        assert!(matches!(saved_presentation::png(&pool,owner,job.study_id,revision).await.unwrap(),
            saved_presentation::Png::Available(bytes) if bytes == prepared.png));
        assert_eq!(saved_presentation::summary(&pool,"foreign-owner",job.study_id).await.unwrap(),
            saved_presentation::unavailable("study_presentation_not_initialized"));
        assert!(matches!(saved_presentation::png(&pool,"foreign-owner",job.study_id,revision).await.unwrap(),
            saved_presentation::Png::Unavailable));

        use axum::{body::Body, http::{Request, StatusCode}};
        use http_body_util::BodyExt;
        use tower::ServiceExt;
        let app = crate::optimization::optimization_router(Arc::new(crate::optimization::OptimizationState {
            pool: pool.clone(),
            auth: Arc::new(crate::SessionAuth::new(&["fixture-key".into()])),
            config: Default::default(),
            notify: Arc::new(tokio::sync::Notify::new()),
            available: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        }));
        let get = |path: &str, authorized| {
            let mut request = Request::builder().uri(path);
            if authorized { request = request.header("x-api-key", "fixture-key"); }
            app.clone().oneshot(request.body(Body::empty()).unwrap())
        };
        let detail = format!("/v1/optimization-studies/{}",job.study_id);
        let png = format!("{detail}/presentation.png?revision={revision}");
        for path in [&detail,&png] {
            assert_eq!(get(path,false).await.unwrap().status(),StatusCode::UNAUTHORIZED);
        }
        let response = get(&detail,true).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["currentPresentation"],summary);
        let response = get("/v1/optimization-studies",true).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        let page: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(page["total"],1);
        let studies = page["studies"].as_array().unwrap();
        assert_eq!(studies.len(),1);
        assert_eq!(studies[0]["id"],job.study_id);
        assert_eq!(studies[0]["spec"]["algorithmId"],algorithm);
        assert_eq!(studies[0]["spec"]["algorithmVersion"],version);
        assert_eq!(studies[0]["currentPresentation"],body["currentPresentation"]);
        let response = get(&format!("/v1/optimization-studies?algorithmId={algorithm}"),true).await.unwrap();
        assert_eq!(response.status(),StatusCode::BAD_REQUEST);
        let rejected: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(rejected["error"],"invalid_query");
        let response = get(&format!("/v1/optimization-studies?algorithmId={}",setups_domain::SPIKE_ALGORITHM_ID),true).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        let empty: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(empty["total"],0);
        assert_eq!(empty["studies"],json!([]));
        let response = get(&png,true).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        assert_eq!(response.headers()["content-type"],"image/png");
        assert_eq!(response.into_body().collect().await.unwrap().to_bytes().as_ref(),prepared.png.as_slice());
        let response = get(&format!("{detail}/presentation.png?revision={}",revision+1),true).await.unwrap();
        assert_eq!(response.status(),StatusCode::CONFLICT);
        let body: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["error"],"study_presentation_revision_changed");
        assert_eq!(saved_presentation::summary(&pool,owner,job.study_id).await.unwrap(),summary);
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from study_current_presentations),
            (select count(*) from study_actualizations)").fetch_one(&pool).await.unwrap(),(1,0));

        assert!(!sqlx::query_scalar::<_,bool>("select exists(select 1 from adaptive_profile_handoffs where generation_id=$1)")
            .bind(job.generation_id).fetch_one(&pool).await.unwrap());
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from study_expectancy_artifacts),(select count(*) from study_original_outcomes)")
            .fetch_one(&pool).await.unwrap(),(1,1));
        assert_eq!(sqlx::query_scalar::<_,Value>("select spec from optimization_studies where id=$1").bind(job.study_id).fetch_one(&pool).await.unwrap(),job.spec);
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from replay_batches),(select count(*) from replay_runs)")
            .fetch_one(&pool).await.unwrap(),(1,1));
    }).await;
}
