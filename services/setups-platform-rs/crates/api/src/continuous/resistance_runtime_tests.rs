use super::*;
#[path = "resistance_original_storage_tests.rs"]
mod original_storage;
use setups_analytics::OhlcCandle;
use sqlx::Row;
use std::sync::atomic::AtomicUsize;

fn admitted(job: &ChainJob) -> Admitted {
    let from = job.spec["fromUnix"].as_i64().unwrap();
    let to = job.spec["toUnix"].as_i64().unwrap();
    let mut limits = core::ResistancePostChainLimits::default();
    limits.study.research.detector.max_working_bytes = 16 * 1024 * 1024;
    limits.study.research.detector.max_output_bytes = 4 * 1024 * 1024;
    limits.study.research.detector.core.max_evidence_items = 64;
    limits.max_replay_bytes = 4 * 1024 * 1024;
    limits.max_analysis_bytes = 2 * 1024 * 1024;
    let mut archive_limits = core::ResistanceOperationArchiveLimits::default();
    archive_limits.max_entries = 2;
    archive_limits.max_metadata_bytes = 1024 * 1024;
    archive_limits.codec.max_seal_metadata_bytes = 256 * 1024;
    archive_limits.codec.max_record_bytes = 128 * 1024;
    archive_limits.codec.max_page_bytes = 512 * 1024;
    Admitted {
        spec: core::ResistanceNativeStudySpec {
            plan: core::ResistanceBatchPlan {
                base: serde_json::from_value(json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":0,"requireDivergence":false,
                    "pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},"imbalance":{"timeframes":["15m"],"minWidthPercent":10000},
                    "divergenceTimeframes":["1m"],"divergence":{"length":3,"leftBars":1,"rightBars":1,"maxLag":0,"minMultiplicity":1}})).unwrap(),
                search: serde_json::from_value(json!({"minScore":[1,2,3]})).unwrap(),
            },
            options: core::ResistanceBatchOptions { run_id: format!("continuous/{}/{}", job.generation_id, job.study_id),
                from_unix: from, to_unix: to, bootstrap: serde_json::from_value(json!({"kind":"causal_warmup","emission_floor":from})).unwrap() },
            research: core::ResistanceResearchSpec { analytics: core::AnalyticsParams { cluster_enabled: false, ..Default::default() },
                setup_maturity: 0.0, tp_levels: vec![1.0], sl_levels: vec![1.0], horizon_minutes: 1, min_closed_per_cell: 1, required_setup_count: 0 },
            objective: core::ResistanceResearchObjective { observation_cutoff: Some(job.observation_cutoff), min_mean_expectancy: -2.0, ..Default::default() },
            analytics_search: Default::default(), profile: core::ResistanceAdmittedFrequencyProfile { profile_id: job.slot_id.to_string(), min_setups_per_day: 0.0,
                duration_seconds: (to - from) as u64, required_setup_count: Some(0) },
            seed: 42, max_trials: 3, packet_size: 1, started_at_unix_ms: job.execution_started_at.timestamp_millis(),
            deadline_unix_ms: job.research_deadline.unwrap().timestamp_millis(),
        },
        instruments: vec![core::StudyInstrument { exchange: "venue".into(), category: "linear".into(), symbol: "TEST".into() }],
        bounds: ResistanceSnapshotBounds { through_unix: job.observation_cutoff, candles_from_unix: from.div_euclid(60)*60,
            candles_to_unix: job.observation_cutoff, observation_cutoff: job.observation_cutoff },
        limits, archive_root: std::env::temp_dir(), archive_limits,
    }
}

async fn fixture(
    pool: &PgPool,
    seconds: i64,
    mapper: fn(&ChainJob) -> Admitted,
) -> (ChainJob, ContinuousRuntimeConfig, Value) {
    fixture_with_threshold(pool,seconds,mapper,-2.0).await
}
async fn fixture_with_threshold(
    pool: &PgPool, seconds: i64, mapper: fn(&ChainJob) -> Admitted, threshold:f64,
) -> (ChainJob, ContinuousRuntimeConfig, Value) {
    let config = ContinuousRuntimeConfig::default();
    let request = json!({"lookbackDays":600.0/86400.0,"minSetupsPerDay":[0],"minMeanExpectancy":threshold,"adaptiveEnabled":true,"study":{
        "algorithmId":"resistance_short","algorithmVersion":RESISTANCE_SHORT_ALGORITHM_VERSION,"direction":"short",
        "algorithmParams":{"approachDistancePct":100,"minScore":1,"cooldownMinutes":0,"requireDivergence":false,
            "pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},"imbalance":{"timeframes":["15m"],"minWidthPercent":10000},
            "divergenceTimeframes":["1m"],"divergence":{"length":3,"leftBars":1,"rightBars":1,"maxLag":0,"minMultiplicity":1}},
        "algorithmSearch":{"minScore":[1,2,3]},"analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null},
        "analyticsSearch":{},"instruments":[{"exchange":"venue","category":"linear","symbol":"TEST"}],"tpLevels":[1],"slLevels":[1],
        "horizonMinutes":1,"minClosedPerCell":1,"seed":42,"maxTrials":3,"maxSeconds":seconds}});
    let request = json!(crate::continuous::normalize_config_with_runtime(serde_json::from_value(request).unwrap(), "resistance_short", &config).unwrap());
    setups_db::continuous::configure(pool, "admin", "resistance_short", &request, &[0.0])
        .await
        .unwrap();
    setups_db::continuous::start(pool, "admin", "resistance_short")
        .await
        .unwrap();
    let lease = db::claim_owner(pool, "native-fixture")
        .await
        .unwrap()
        .unwrap();
    let job = db::prepare_next(pool, &lease).await.unwrap().unwrap();
    let admitted = mapper(&job);
    // At least three complete 15m candles are required for imbalance readiness;
    // this is real canonical prehistory, not a bypass of score completeness.
    let first = admitted.bounds.candles_from_unix - 3600;
    let bars: Vec<_> = (first..job.observation_cutoff)
        .step_by(60)
        .enumerate()
        .map(|(i, open_time_unix)| core::ResistanceInputBar {
            open_time_unix,
            high: if i == 1 { "200" } else { "100" }.into(),
            low: if i == 1 { "1" } else { "98" }.into(),
            close: "100".into(),
        })
        .collect();
    let candles = bars
        .iter()
        .filter(|b| b.open_time_unix >= admitted.bounds.candles_from_unix)
        .map(|b| OhlcCandle {
            open_time_unix: b.open_time_unix,
            open: 100.0,
            high: b.high.parse().unwrap(),
            low: b.low.parse().unwrap(),
            close: 100.0,
        })
        .collect();
    let input = Arc::new(core::ResistanceStudyInput {
        snapshot_hash: "frozen-native-exact-source".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
        instruments: vec![core::ResistanceInstrumentInput {
            source: core::ResistanceSourceDescriptor {
                instrument: admitted.instruments[0].clone(),
                instrument_id: 7,
                source: "saved-canonical-1m-v1".into(),
                canonical_start_unix: first,
                through_unix: job.observation_cutoff,
                observation_cutoff: job.observation_cutoff,
                read_epoch: "epoch-original".into(),
                read_revision: "3".into(),
            },
            bars,
            candles,
        }],
    });
    let identity = admitted.identity(&job).unwrap();
    frozen::persist(
        frozen::Owner::Continuous {
            pool,
            job: &job,
            max_runtime_bytes: config.max_runtime_bytes,
            max_database_bytes: config.max_database_bytes,
            admission: &config.replay_admission,
        },
        &identity,
        &admitted.scope(),
        input,
        config.optimizer.max_snapshot_bytes,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    (job, config, identity)
}

fn lost_ack(stage: &'static str) -> (Persistence, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    (
        Persistence {
            after_success: Some(Arc::new(move |operation| {
                if operation == stage {
                    seen.fetch_add(1, Ordering::SeqCst);
                    return Err(setups_db::DbError::Sqlx(sqlx::Error::PoolTimedOut));
                }
                Ok(())
            })),
            ..Persistence::default()
        },
        calls,
    )
}

#[derive(Debug)]
struct DropProbe(Arc<AtomicUsize>);
impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn native_replay_wait_is_interruptible_and_releases_before_persistence() {
    let budget = crate::resources::ComputeBudget::new(0, 0, 800);
    let manual = budget.try_acquire(1, 1, 0).unwrap();
    for stop in [true, false] {
        let cancel = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let replay = post_cpu::<()>(&budget, 800, Duration::from_secs(30), &cancel, &shutdown, |_| panic!("not admitted"));
        tokio::pin!(replay);
        assert!(tokio::time::timeout(Duration::from_millis(10), &mut replay).await.is_err());
        if stop { cancel.cancel(); } else { shutdown.cancel(); }
        assert_eq!(replay.await.unwrap_err().code, if stop { "chain_interrupted" } else { "chain_suspended" });
    }
    let cancel = CancellationToken::new();
    let shutdown = CancellationToken::new();
    let error = post_cpu::<()>(&budget, 800, Duration::ZERO, &cancel, &shutdown, |_| panic!("not admitted"))
        .await.unwrap_err();
    assert_eq!(error.code, "resource_limit");
    drop(manual);
    let probe = budget.clone();
    let result = post_cpu(&budget, 800, Duration::from_secs(30), &cancel, &shutdown, move |_| {
        assert!(probe.try_acquire(1, 1, 0).is_none());
        Ok(vec![42])
    }).await.unwrap();
    assert!(budget.try_acquire(1, 800, 0).is_some());
    assert_eq!(result, [42]);
}

#[tokio::test]
async fn search_blocks_replay_but_leaves_one_interactive_graph_slot() {
    let mut limits = core::ResistanceStudyLimits::default();
    limits.max_retained_bytes = 12 << 20;
    limits.max_checkpoint_bytes = 4 << 20;
    let budget = crate::resources::ComputeBudget::new(0, 0, 20 << 20);
    let lane = Arc::new(tokio::sync::Semaphore::new(1));
    let cancel = CancellationToken::new();
    let shutdown = CancellationToken::new();
    let search = search_slot(&budget, &limits, SearchWork::Initial { threads: 1 }, &cancel, &shutdown, 0)
        .await.unwrap();
    let replay = post_cpu(&budget, 20 << 20, Duration::from_secs(2), &cancel, &shutdown, |_| Ok(()));
    tokio::pin!(replay);
    tokio::select! {
        biased;
        result = &mut replay => panic!("replay did not wait for search: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    let graph = crate::analytics::graph_permit(&budget, &lane).unwrap();
    assert_eq!(lane.available_permits(), 0);
    assert!(crate::analytics::graph_permit(&budget, &lane).is_none());
    drop(search);
    replay.await.unwrap();
    // The first graph still owns the fallback; a new one must use shared capacity.
    let shared = crate::analytics::graph_permit(&budget, &lane).unwrap();
    assert!(budget.try_acquire(1, 20 << 20, 0).is_none());
    drop((shared, graph));
    assert_eq!(lane.available_permits(), 1);
    assert!(budget.try_acquire(1, 20 << 20, 0).is_some());
}

#[tokio::test]
async fn native_initial_slot_respects_shared_memory_and_shutdown_before_checkpoint() {
    let limits = core::ResistanceStudyLimits::default();
    let bytes = (limits.max_retained_bytes + limits.max_checkpoint_bytes) as u64 + (4 << 20);
    let budget = crate::resources::ComputeBudget::new(0, 0, bytes);
    let cancel = CancellationToken::new();
    let shutdown = CancellationToken::new();
    let acquire = || search_slot(&budget, &limits, SearchWork::Initial { threads: 8 }, &cancel, &shutdown, 0);
    let lease = acquire().await.unwrap();
    assert_eq!(lease.threads(), 1);
    assert!(budget.try_acquire(1, 1, 0).is_none());
    let waiting = acquire();
    tokio::pin!(waiting);
    assert!(tokio::time::timeout(Duration::from_millis(10), &mut waiting).await.is_err());
    shutdown.cancel();
    assert_eq!(waiting.await.err().unwrap().code, "chain_suspended");
    drop(lease);
    assert!(budget.try_acquire(1, bytes, 0).is_some());
}

#[tokio::test]
async fn native_search_slot_shares_manual_budget_and_releases_before_persistence() {
    use crate::resources::ComputeBudget;
    let mut limits = core::ResistanceStudyLimits::default();
    limits.max_retained_bytes = 100;
    limits.max_checkpoint_bytes = 100;
    limits.research.detector.max_output_bytes = 100;
    limits.research.detector.max_working_bytes = 500;
    let budget = ComputeBudget::new(0, 0, 800);
    let manual = budget.try_acquire(1, 1, 0).unwrap();
    for stop in [true, false] {
        let cancel = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let slot = search_slot(&budget, &limits, SearchWork::Packet, &cancel, &shutdown, 0);
        tokio::pin!(slot);
        assert!(tokio::time::timeout(Duration::from_millis(10), &mut slot).await.is_err());
        if stop { cancel.cancel(); } else { shutdown.cancel(); }
        let error = slot.await.err().expect("blocked search must not start");
        assert_eq!(error.code, if stop { "chain_interrupted" } else { "chain_suspended" });
    }
    drop(manual);
    let cancel = CancellationToken::new();
    let shutdown = CancellationToken::new();
    let lease = search_slot(&budget, &limits, SearchWork::Packet, &cancel, &shutdown, 0).await.unwrap();
    let probe = budget.clone();
    cpu(&cancel, move |_| {
        let _lease = lease;
        assert!(probe.try_acquire(1, 1, 0).is_none());
        Ok(())
    }).await.unwrap();
    assert!(budget.try_acquire(1, 800, 0).is_some());
}

#[tokio::test]
async fn native_cpu_worker_error_drops_resources_before_returning() {
    let drops = Arc::new(AtomicUsize::new(0));
    let owned = drops.clone();
    let error = cpu(&CancellationToken::new(), move |_| {
        let _probe = DropProbe(owned);
        Err::<(), _>(JobError::new("test_worker_error", "injected worker failure"))
    })
    .await
    .unwrap_err();
    assert_eq!(error.code, "test_worker_error");
    assert_eq!(drops.load(Ordering::SeqCst), 1, "worker must be joined and its owned resources dropped");
}

#[tokio::test]
async fn native_cpu_late_cancel_joins_worker_and_drops_late_success() {
    let budget = crate::resources::ComputeBudget::new(0, 0, 800);
    let cancel = CancellationToken::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let owned = drops.clone();
    let (started, worker_started) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn({
        let cancel = cancel.clone();
        let budget = budget.clone();
        async move {
            post_cpu(&budget, 800, Duration::from_secs(30), &cancel, &CancellationToken::new(), move |token| {
                started.send(()).unwrap();
                while !token.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(DropProbe(owned))
            })
            .await
        }
    });
    worker_started.await.unwrap();
    assert!(budget.try_acquire(1, 1, 0).is_none());
    cancel.cancel();
    let error = tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .expect("cancelled blocking worker must join")
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "chain_interrupted");
    assert!(budget.try_acquire(1, 800, 0).is_some());
    assert_eq!(drops.load(Ordering::SeqCst), 1, "late successful value must be dropped after join");
}

async fn recover(pool: &PgPool, previous: &ChainJob) -> ChainJob {
    db::release(pool, &previous.lease).await.unwrap();
    let lease = db::claim_owner(pool, "native-recovered")
        .await
        .unwrap()
        .unwrap();
    db::recover_owner(pool, &lease).await.unwrap();
    let same = recovery::active_job(pool, &lease).await.unwrap().unwrap();
    assert_eq!(same.study_id, previous.study_id);
    assert_eq!(same.generation_id, previous.generation_id);
    assert_eq!(same.execution_started_at, previous.execution_started_at);
    assert_eq!(same.research_deadline, previous.research_deadline);
    assert_eq!(same.observation_cutoff, previous.observation_cutoff);
    same
}

fn assert_policy_roundtrip(
    value: &Value,
    hash: &str,
    cap: usize,
) -> core::ResistanceNativeStudyOutcome {
    assert_eq!(value["failurePolicy"], "continuous_setup_cap_infeasible");
    assert_eq!(value["candidateSetupCap"], cap);
    let outcome = serde_json::from_value::<SearchResult>(value.clone())
        .unwrap()
        .into_native(hash, cap)
        .unwrap();
    let encoded =
        serde_json::to_value(SearchResult::from_native(outcome.clone(), hash.to_owned())).unwrap();
    assert_eq!(
        encoded, *value,
        "native metadata and numerical values must survive unchanged"
    );
    assert_eq!(
        serde_json::from_value::<SearchResult>(encoded)
            .unwrap()
            .into_native(hash, cap)
            .unwrap(),
        outcome
    );
    assert!(
        serde_json::from_value::<SearchResult>(value.clone())
            .unwrap()
            .into_native(hash, cap + 1)
            .is_err()
    );
    let mut strict = value.clone();
    strict["failurePolicy"] = json!("fail_fast");
    strict["candidateSetupCap"] = Value::Null;
    assert!(
        serde_json::from_value::<SearchResult>(strict)
            .unwrap()
            .into_native(hash, cap)
            .is_err()
    );
    outcome
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_finalizer_accepted_policies_commit_together_and_preserve_historical_outcome() {
    for policy in [storage::HandoffPolicy::Blocked,storage::HandoffPolicy::NativeConsumerV1] {
        super::super::persistence_tests::isolated(move |pool| async move {
            let (job,config,identity)=fixture(&pool,120,admitted).await;
            let gate=finalizer_ready_gate(&pool,&job,&config,&identity).await;
            let before=finalizer_snapshot(&pool,&job).await;
            run_with_handoff_policy(&pool,&job,admitted(&job),"http://127.0.0.1:1","unused",&config,
                &CancellationToken::new(),&CancellationToken::new(),&Persistence::default(),policy).await.unwrap();
            let after=finalizer_snapshot(&pool,&job).await;
            assert_eq!(after["generation"]["status"],"completed");
            assert_eq!(after["generation"]["accepted"],true);
            assert_eq!(after["generation"]["result"],gate.result);
            for key in ["spec","start","deadline","cutoff","attempts","attemptLimit"] {
                assert_eq!(after["generation"][key],before["generation"][key],"{key}");
            }
            assert_eq!(after["artifact"]["id"],Value::Null);
            assert_eq!(after["activeGeneration"],Value::Null);
            assert_eq!(after["handoff"]["generation_id"],job.generation_id);
            assert_eq!(after["handoff"]["slot_id"],job.slot_id);
            assert_finalizer_handoff(policy,after["handoff"]["status"].as_str().unwrap(),after["handoff"]["error"]["code"].as_str());
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_profiles").fetch_one(&pool).await.unwrap(),0);
            let other=if policy==storage::HandoffPolicy::Blocked {storage::HandoffPolicy::NativeConsumerV1}else{storage::HandoffPolicy::Blocked};
            assert!(storage::finalize_with_handoff_policy(&pool,&job,&identity,&gate,other).await.unwrap());
            assert_eq!(finalizer_snapshot(&pool,&job).await,after,"exact completed ACK must not release old blocked rows or downgrade pending rows");
            db::release(&pool,&job.lease).await.unwrap();
        }).await;
    }
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_finalizer_late_abort_rolls_back_then_recovers_same_gate_atomically() {
    super::super::persistence_tests::isolated(|pool| async move {
        let (job,config,identity)=fixture(&pool,120,admitted).await;
        let gate=finalizer_ready_gate(&pool,&job,&config,&identity).await;
        let before=finalizer_snapshot(&pool,&job).await;
        // This fires after the accepted result/handoff/head updates, at private
        // cleanup just before COMMIT. It is isolated fixture fault injection.
        sqlx::raw_sql(r#"create function native_finalizer_abort() returns trigger language plpgsql as $$
            begin
                if not exists(select 1 from continuous_generations g
                    join adaptive_profile_handoffs h on h.generation_id=g.id
                    join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
                    where g.id=old.generation_id and g.status='completed' and g.accepted
                        and h.status='pending' and p.active_generation_id is null) then
                    raise exception 'native_finalizer_not_atomic' using errcode='23514';
                end if;
                raise exception 'native_finalizer_late_abort' using errcode='40001';
                return old;
            end $$;
            create trigger native_finalizer_abort after delete on continuous_runtime_artifacts
                for each row execute function native_finalizer_abort();"#).execute(&pool).await.unwrap();
        let error=run_with_handoff_policy(&pool,&job,admitted(&job),"http://127.0.0.1:1","unused",&config,
            &CancellationToken::new(),&CancellationToken::new(),&Persistence::default(),storage::HandoffPolicy::NativeConsumerV1).await.unwrap_err();
        assert_eq!(error.code,"persistence_unconfirmed");
        assert_eq!(finalizer_snapshot(&pool,&job).await,before,"late failure must roll back science, handoff, released head and artifact deletion together");
        sqlx::raw_sql("drop trigger native_finalizer_abort on continuous_runtime_artifacts;drop function native_finalizer_abort();").execute(&pool).await.unwrap();
        let resumed=recover(&pool,&job).await;
        assert!(!storage::finalize_with_handoff_policy(&pool,&job,&identity,&gate,storage::HandoffPolicy::NativeConsumerV1).await.unwrap(),"stale lease cannot finalize a running head");
        run_with_handoff_policy(&pool,&resumed,admitted(&resumed),"http://127.0.0.1:1","unused",&config,
            &CancellationToken::new(),&CancellationToken::new(),&Persistence::default(),storage::HandoffPolicy::NativeConsumerV1).await.unwrap();
        let after=finalizer_snapshot(&pool,&resumed).await;
        assert_eq!(after["generation"]["result"],gate.result);
        assert_eq!(after["handoff"]["status"],"pending");
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_profile_handoffs where generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap(),1);
        assert_eq!(after["artifact"]["id"],Value::Null);
        db::release(&pool,&resumed.lease).await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_finalizer_lost_commit_ack_never_duplicates_requeues_or_resets_attempts() {
    super::super::persistence_tests::isolated(|pool| async move {
        let (job,config,identity)=fixture(&pool,120,admitted).await;
        let gate=finalizer_ready_gate(&pool,&job,&config,&identity).await;
        let (fault,calls)=lost_ack("native_finalize");
        let error=run_with_handoff_policy(&pool,&job,admitted(&job),"http://127.0.0.1:1","unused",&config,
            &CancellationToken::new(),&CancellationToken::new(),&fault,storage::HandoffPolicy::NativeConsumerV1).await.unwrap_err();
        assert_eq!(error.code,"persistence_unconfirmed");
        assert_eq!(calls.load(Ordering::SeqCst),3);
        let committed=finalizer_snapshot(&pool,&job).await;
        assert_eq!(committed["generation"]["result"],gate.result);
        assert_eq!(committed["generation"]["status"],"completed");
        assert_eq!(committed["handoff"]["status"],"pending");
        assert_eq!(committed["artifact"]["id"],Value::Null);
        assert!(recovery::active_job(&pool,&job.lease).await.unwrap().is_none());
        db::release(&pool,&job.lease).await.unwrap();
        assert!(storage::finalize(&pool,&job,&identity,&gate).await.unwrap(),"exact completed ACK is lease-independent and stays pending under Blocked policy");
        assert_eq!(finalizer_snapshot(&pool,&job).await,committed);
        // Model a consumer admission-limit outcome, not fabricated science.
        sqlx::query(r#"update adaptive_profile_handoffs set status='blocked',error='{"code":"profile_total_limit","limit":1}'::jsonb where generation_id=$1"#).bind(job.generation_id).execute(&pool).await.unwrap();
        let limited=finalizer_snapshot(&pool,&job).await;
        assert!(storage::finalize_with_handoff_policy(&pool,&job,&identity,&gate,storage::HandoffPolicy::NativeConsumerV1).await.unwrap());
        assert!(!storage::queue_handoff_after_native_consumer_ready(&pool,"admin",job.generation_id).await.unwrap());
        assert_eq!(finalizer_snapshot(&pool,&job).await,limited,"neither ACK retry nor historical release bypasses profile limits");
        sqlx::query("update adaptive_profile_handoffs set status='pending',error=null where generation_id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
        assert_eq!(setups_db::continuous::profiles::accept_handoffs(&pool,"admin").await.unwrap(),1);
        assert_eq!(setups_db::continuous::profiles::accept_handoffs(&pool,"admin").await.unwrap(),0);
        // Simulate already charged consumer progress; finalization ACKs must
        // never grant a new initialization attempt or overwrite its outcome.
        sqlx::query("update continuous_generations set live_init_attempts=1,live_init_status='retry' where id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
        let consumed=finalizer_snapshot(&pool,&job).await;
        assert!(storage::finalize_with_handoff_policy(&pool,&job,&identity,&gate,storage::HandoffPolicy::NativeConsumerV1).await.unwrap());
        assert_eq!(finalizer_snapshot(&pool,&job).await,consumed);
        assert_eq!(consumed["handoff"]["status"],"accepted");
        assert_eq!(consumed["generation"]["attempts"],1);
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_finalizer_ready_no_winner_never_creates_handoff() {
    fn infeasible(job:&ChainJob)->Admitted {
        let mut a=admitted(job);
        a.spec.plan.search=serde_json::from_value(json!({"cooldownMinutes":[0]})).unwrap();
        a.spec.analytics_search.insert("timeShiftMinutes".into(),vec![json!(0),json!(1),json!(2)]);
        a
    }
    super::super::persistence_tests::isolated(|pool| async move {
        let (job,mut config,_)=fixture(&pool,120,infeasible).await;
        config.optimizer.max_setups_per_candidate=1;
        run_with_handoff_policy(&pool,&job,infeasible(&job),"http://127.0.0.1:1","unused",&config,
            &CancellationToken::new(),&CancellationToken::new(),&Persistence::default(),storage::HandoffPolicy::NativeConsumerV1).await.unwrap();
        let after=finalizer_snapshot(&pool,&job).await;
        assert_eq!(after["generation"]["accepted"],false);
        assert_eq!(after["generation"]["result"]["reason"],"no_winner");
        assert_eq!(after["handoff"],Value::Null);
        assert_eq!(after["artifact"]["id"],Value::Null);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_profiles").fetch_one(&pool).await.unwrap(),0);
        db::release(&pool,&job.lease).await.unwrap();
    }).await;
}

#[test]
fn native_finalizer_policy_default_is_blocked() {
    assert_eq!(storage::HandoffPolicy::default(),storage::HandoffPolicy::Blocked);
}

fn assert_finalizer_handoff(policy:storage::HandoffPolicy,status:&str,code:Option<&str>) {
    match policy {
        storage::HandoffPolicy::Blocked=>{assert_eq!(status,"blocked");assert_eq!(code,Some(storage::HANDOFF_UNAVAILABLE));},
        storage::HandoffPolicy::NativeConsumerV1=>{assert_eq!(status,"pending");assert_eq!(code,None);},
    }
}

async fn finalizer_ready_gate(pool:&PgPool,job:&ChainJob,config:&ContinuousRuntimeConfig,identity:&Value)->recovery::Gate {
    setups_db::continuous::pause(pool,"admin","resistance_short").await.unwrap();
    setups_db::continuous::maintenance::set_paused(pool,"admin",true).await.unwrap();
    let (fault,calls)=lost_ack("native_gate");
    let error=run_with_handoff_policy(pool,job,admitted(job),"http://127.0.0.1:1","unused",config,
        &CancellationToken::new(),&CancellationToken::new(),&fault,storage::HandoffPolicy::Blocked).await.unwrap_err();
    assert_eq!(error.code,"persistence_unconfirmed");
    assert_eq!(calls.load(Ordering::SeqCst),3);
    let gate=recovery::load(pool,job,identity).await.unwrap().gate.unwrap();
    assert!(gate.accepted,"fixture requires genuine accepted native analytics");
    gate
}

async fn finalizer_snapshot(pool:&PgPool,job:&ChainJob)->Value {
    sqlx::query_scalar(r#"select jsonb_build_object(
        'generation',jsonb_build_object('status',g.status,'phase',g.phase,'accepted',g.accepted,'result',g.result,'spec',g.spec,
            'start',g.execution_started_at,'deadline',g.research_deadline,'cutoff',g.observation_cutoff,
            'attempts',g.live_init_attempts,'attemptLimit',g.live_init_attempt_limit,'reserved',g.reserved_bytes),
        'activeGeneration',p.active_generation_id,'activeStudy',p.active_study_id,'nextSlot',p.next_slot,'retryCount',p.retry_count,
        'artifact',jsonb_build_object('id',a.generation_id,'identity',a.identity,'gate',a.gate_result),
        'handoff',(select to_jsonb(h) from adaptive_profile_handoffs h where h.generation_id=g.id))
        from continuous_generations g join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
        left join continuous_runtime_artifacts a on a.generation_id=g.id where g.id=$1"#)
        .bind(job.generation_id).fetch_one(pool).await.unwrap()
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_handoff_explicit_bridge_preserves_accepted_science_and_profile_controls() {
    use setups_db::continuous::{live, profiles};
    super::super::persistence_tests::isolated(|pool| async move {
        let (job, config, _) = fixture(&pool, 120, admitted).await;
        run_with_handoff_policy(&pool, &job, admitted(&job), "http://127.0.0.1:1", "unused", &config,
            &CancellationToken::new(), &CancellationToken::new(), &Persistence::default(), storage::HandoffPolicy::Blocked).await.unwrap();
        let before: Value = sqlx::query_scalar("select jsonb_build_object('spec',spec,'result',result,'start',execution_started_at,'deadline',research_deadline,'cutoff',observation_cutoff) from continuous_generations where id=$1")
            .bind(job.generation_id).fetch_one(&pool).await.unwrap();
        assert_eq!(profiles::accept_handoffs(&pool, "admin").await.unwrap(), 0, "default finalization is still blocked");
        // Test-only explicit readiness boundary. There is deliberately no
        // production caller until the Adaptive pending owner is proven ready.
        assert!(storage::queue_handoff_after_native_consumer_ready(&pool, "admin", job.generation_id).await.unwrap());
        assert!(!storage::queue_handoff_after_native_consumer_ready(&pool, "admin", job.generation_id).await.unwrap());
        assert!(!storage::queue_handoff_after_native_consumer_ready(&pool, "other-owner", job.generation_id).await.unwrap());
        assert_eq!(profiles::accept_handoffs(&pool, "admin").await.unwrap(), 1);
        assert_eq!(profiles::accept_handoffs(&pool, "admin").await.unwrap(), 0);
        assert!(matches!(profiles::set_permission(&pool, "admin", "resistance_short", true).await.unwrap(),
            profiles::PermissionOutcome::Conflict("native_activation_authority_cut_closed")));
        let listed = profiles::list(&pool, "admin", Some("resistance_short"), 0, 100).await.unwrap();
        let profile = &listed["profiles"][0];
        assert_eq!(profile["id"], job.slot_id);
        assert_eq!(profile["acceptedGenerationId"], job.generation_id);
        assert_eq!(profile["pendingGenerationId"], job.generation_id);
        assert_eq!(profile["pendingStatus"], "warming");
        assert_eq!(profile["desiredRunning"], true);
        assert_eq!(profile["adaptiveEnabled"], false);
        assert_eq!(profile["blockingReason"], "adaptive_permission_disabled");
        assert_eq!(profile["selectedCell"], before["result"]["analytics"]["winner"]["recommendation"]);
        assert_eq!(profile["meanExpectancy"].as_f64(), before["result"]["analytics"]["winner"]["mean_score"].as_f64());
        let blocked = live::resistance::slot_projections(&pool, "admin").await.unwrap();
        assert!(blocked.active.is_empty() && blocked.pending.is_empty());

        // Model a previously admitted profile only in this disposable database.
        let changed = sqlx::query("update adaptive_live_permissions set enabled=true where owner_id='admin' and algorithm_id='resistance_short' and not enabled")
            .execute(&pool).await.unwrap();
        assert_eq!(changed.rows_affected(), 1);
        let projected = live::resistance::slot_projections(&pool, "admin").await.unwrap();
        assert!(projected.active.is_empty());
        assert_eq!(projected.pending.len(), 1);
        let pending = &projected.pending[0];
        assert_eq!(pending.profile.slot.slot_id, job.slot_id);
        assert_eq!(pending.profile.slot.generation_id, job.generation_id);
        assert_eq!(pending.profile.slot.spec, before["spec"]);
        assert_eq!(pending.profile.slot.result, before["result"]);
        assert_eq!(pending.profile.slot.selected_cell, before["result"]["analytics"]["winner"]["recommendation"]);
        assert_eq!(pending.profile.slot.min_setups_per_day, job.spec["minSetupsPerDay"].as_f64().unwrap());
        setups_worker::adaptive::resistance::Profile::parse(pending.profile.slot.clone()).unwrap();
        assert!(matches!(profiles::set_permission(&pool, "admin", "resistance_short", false).await.unwrap(),
            profiles::PermissionOutcome::Saved));

        let stop = profiles::ProfileCommand {expected_revision:1,expected_generation_id:job.generation_id,request_id:"native-handoff-stop-0001".into()};
        assert!(matches!(profiles::command(&pool, "admin", job.slot_id, false, &stop).await.unwrap(), profiles::CommandOutcome::Applied(_)));
        assert!(!storage::queue_handoff_after_native_consumer_ready(&pool, "admin", job.generation_id).await.unwrap());
        assert!(live::resistance::slot_projections(&pool, "admin").await.unwrap().pending.is_empty());
        profiles::acknowledge_stops(&pool, "admin").await.unwrap();
        let play = profiles::ProfileCommand {expected_revision:2,request_id:"native-handoff-play-0001".into(),..stop};
        assert!(matches!(profiles::command(&pool, "admin", job.slot_id, true, &play).await.unwrap(),
            profiles::CommandOutcome::Conflict("native_activation_authority_cut_closed")));
        let listed = profiles::list(&pool, "admin", Some("resistance_short"), 0, 100).await.unwrap();
        let stopped = &listed["profiles"][0];
        assert_eq!(stopped["status"], "stopped");
        assert_eq!(stopped["controlRevision"], 2);
        assert_eq!(stopped["acceptedGenerationId"], job.generation_id);
        assert_eq!(stopped["adaptiveEnabled"], false);
        assert!(stopped["pendingGenerationId"].is_null());
        let projected = live::resistance::slot_projections(&pool, "admin").await.unwrap();
        assert!(projected.active.is_empty() && projected.pending.is_empty());
        let after: Value = sqlx::query_scalar("select jsonb_build_object('spec',spec,'result',result,'start',execution_started_at,'deadline',research_deadline,'cutoff',observation_cutoff) from continuous_generations where id=$1")
            .bind(job.generation_id).fetch_one(&pool).await.unwrap();
        assert_eq!(after, before, "handoff and controls cannot rewrite accepted science/start provenance");
        assert_eq!(sqlx::query_scalar::<_,i32>("select live_init_attempts from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap(), 0);
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_handoff_bridge_rejects_nonaccepted_or_corrupt_science_without_rewriting_it() {
    super::super::persistence_tests::isolated(|pool| async move {
        let (job, config, _) = fixture(&pool, 120, admitted).await;
        run_with_handoff_policy(&pool, &job, admitted(&job), "http://127.0.0.1:1", "unused", &config,
            &CancellationToken::new(), &CancellationToken::new(), &Persistence::default(), storage::HandoffPolicy::Blocked).await.unwrap();
        let original: Value = sqlx::query_scalar("select result from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
        sqlx::query("update continuous_generations set accepted=false where id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
        assert!(storage::queue_handoff_after_native_consumer_ready(&pool, "admin", job.generation_id).await.is_err());
        sqlx::query("update continuous_generations set accepted=true where id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
        for path in ["{studyHash}","{analytics,winner,recommendation}","{liveOrigin,seed}","{analytics,origin,options,to_unix}"] {
            let corrupted: Value = sqlx::query_scalar("update continuous_generations set result=jsonb_set($2,$3::text[], '\"incompatible\"'::jsonb) where id=$1 returning result")
                .bind(job.generation_id).bind(&original).bind(path).fetch_one(&pool).await.unwrap();
            assert!(storage::queue_handoff_after_native_consumer_ready(&pool, "admin", job.generation_id).await.is_err(), "{path}");
            let retained: Value = sqlx::query_scalar("select result from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
            assert_eq!(retained, corrupted, "rejection must not repair or reinterpret immutable science");
        }
        let status: String = sqlx::query_scalar("select status from adaptive_profile_handoffs where generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
        assert_eq!(status, "blocked");
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_profiles").fetch_one(&pool).await.unwrap(), 0);
        sqlx::query("update continuous_generations set result=$2 where id=$1").bind(job.generation_id).bind(&original).execute(&pool).await.unwrap();
        sqlx::query(r#"update adaptive_profile_handoffs set error='{"code":"profile_total_limit","limit":1}'::jsonb where generation_id=$1"#).bind(job.generation_id).execute(&pool).await.unwrap();
        assert!(!storage::queue_handoff_after_native_consumer_ready(&pool, "admin", job.generation_id).await.unwrap(), "consumer readiness cannot clear a profile admission limit");
        assert_eq!(sqlx::query_scalar::<_,String>("select error->>'code' from adaptive_profile_handoffs where generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap(), "profile_total_limit");
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_continuous_owner_dispatch_preserves_frozen_input_monitor_and_policy_handoff() {
    fn mapped(job: &ChainJob) -> Admitted {
        let config = ContinuousRuntimeConfig::default();
        super::super::resistance_admission::map_job(job, &config, &super::super::resistance_resources(&config)).unwrap()
    }
    super::super::persistence_tests::isolated(|pool| async move {
        let (job, config, identity) = fixture(&pool, 120, mapped).await;
        setups_db::continuous::pause(&pool, "admin", "resistance_short").await.unwrap();
        setups_db::continuous::maintenance::set_paused(&pool, "admin", true).await.unwrap();
        let job = recover(&pool, &job).await;
        assert_eq!(mapped(&job).identity(&job).unwrap(), identity);
        let observed = Arc::new(AtomicUsize::new(0)); let seen = observed.clone();
        let persistence = Persistence { after_success: Some(Arc::new(move |stage| {
            assert_ne!(stage, "load", "native dispatch must precede legacy recovery/DTO decoding");
            if stage == "native_load" {seen.fetch_add(1, Ordering::SeqCst);}
            Ok(())
        })), ..Persistence::default() };
        let shutdown = CancellationToken::new();
        super::super::run_owner(&pool, &job.lease, "http://127.0.0.1:1", "unused", &config, &shutdown, LeaseInstant::now(), &persistence).await.unwrap();
        assert_eq!(observed.load(Ordering::SeqCst), 1);
        let row = sqlx::query("select status,accepted,result,error,study_id,spec,execution_started_at,research_deadline,observation_cutoff from continuous_generations where id=$1")
            .bind(job.generation_id).fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<String,_>("status"), "completed", "native owner failed: {:?}", row.get::<Option<Value>,_>("error"));
        assert!(row.get::<bool,_>("accepted"));
        assert_eq!(row.get::<i64,_>("study_id"), job.study_id);
        assert_eq!(row.get::<Value,_>("spec"), job.spec);
        assert_eq!(row.get::<chrono::DateTime<chrono::Utc>,_>("execution_started_at"), job.execution_started_at);
        assert_eq!(row.get::<Option<chrono::DateTime<chrono::Utc>>,_>("research_deadline"), job.research_deadline);
        assert_eq!(row.get::<i64,_>("observation_cutoff"), job.observation_cutoff);
        let result = row.get::<Value,_>("result");
        assert_eq!(result["liveOrigin"], json!({"version":1,"capturedAt":"2026-12-04T00:00:00Z","seed":42}));
        let saved: Value = sqlx::query_scalar("select result from optimization_studies where id=$1").bind(job.study_id).fetch_one(&pool).await.unwrap();
        assert_eq!(saved["nativeSpecSha256"], identity["nativeStudySha256"]);
        assert_eq!(result["studyHash"], saved["studyHash"]);
        assert_eq!(result["inputHash"], saved["inputHash"]);
        let handoff = sqlx::query("select status,error->>'code' code from adaptive_profile_handoffs where generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
        let code=handoff.get::<Option<String>,_>("code");
        assert_finalizer_handoff(NATIVE_HANDOFF_POLICY,&handoff.get::<String,_>("status"),code.as_deref());
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_generations").fetch_one(&pool).await.unwrap(), 1);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from replay_runs where continuous_generation_id=$1 and status='done'").bind(job.generation_id).fetch_one(&pool).await.unwrap(), 1);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_profiles").fetch_one(&pool).await.unwrap(), 0);
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_runtime_artifacts").fetch_one(&pool).await.unwrap(), 0);
        assert!(db::prepare_next(&pool, &job.lease).await.unwrap().is_none());
        db::release(&pool, &job.lease).await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_checkpoint_committed_ack_retry_reuses_compact_store_for_next_packet() {
    super::super::persistence_tests::isolated(|pool| async move {
        let (job, config, identity) = fixture(&pool, 120, admitted).await;
        let checkpoint_calls = Arc::new(AtomicUsize::new(0));
        let progress_calls = Arc::new(AtomicUsize::new(0));
        let checkpoints = checkpoint_calls.clone();
        let progresses = progress_calls.clone();
        let persistence = Persistence {
            after_success: Some(Arc::new(move |stage| match stage {
                "native_checkpoint" => {
                    if checkpoints.fetch_add(1, Ordering::SeqCst) == 0 {
                        Err(sqlx::Error::PoolTimedOut.into())
                    } else {
                        Ok(())
                    }
                }
                "native_progress" => {
                    if progresses.fetch_add(1, Ordering::SeqCst) == 1 {
                        // Stop immediately after the second committed checkpoint;
                        // post-chain and process recovery are covered separately.
                        Err(setups_db::DbError::Json("focused second-packet stop".into()))
                    } else {
                        Ok(())
                    }
                }
                _ => Ok(()),
            })),
            ..Persistence::default()
        };
        let error = run(
            &pool,
            &job,
            admitted(&job),
            "http://127.0.0.1:1",
            "unused",
            &config,
            &CancellationToken::new(),
            &CancellationToken::new(),
            &persistence,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "database_error");
        assert_eq!(checkpoint_calls.load(Ordering::SeqCst), 3, "commit, lost ACK retry, next packet");
        assert_eq!(progress_calls.load(Ordering::SeqCst), 2);

        let state = recovery::load(&pool, &job, &identity).await.unwrap();
        assert_eq!(state.checkpoint_sequence, 3, "genesis plus two distinct committed packets");
        let saved: Value = serde_json::from_slice(state.checkpoint.as_ref().unwrap()).unwrap();
        assert_eq!(saved["progress"]["committed_trials"], 2);
        assert_eq!(saved["progress"]["committed_packets"], 2);
        let ledger = saved["ledger"].as_array().unwrap();
        assert_eq!(ledger.len(), 2);
        let first_core = ledger[0]["core_steps"].as_u64().unwrap();
        let second_core = ledger[1]["core_steps"].as_u64().unwrap();
        let committed_core = saved["progress"]["committed_core_steps"].as_u64().unwrap();
        assert!(first_core > 0, "baseline must contain a genuine core walk");
        assert_eq!(second_core, 0, "compatible later packet must replay the retained compact tape");
        assert_eq!(committed_core, first_core + second_core);
        assert_eq!(committed_core, first_core, "same-store reuse adds no second genuine core walk");
        println!("compact_same_store first_core={first_core} second_core={second_core} committed_core={committed_core}");
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from optimization_studies").fetch_one(&pool).await.unwrap(), 1);
        db::release(&pool, &job.lease).await.unwrap();
    })
    .await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_continuous_search_replay_analytics_gate_resume_preserves_original_chain() {
    super::super::persistence_tests::isolated(|pool| async move {
        let (mut job, config, identity) = fixture(&pool, 120, admitted).await;
        let mut restart_observed = false;
        let cancel = CancellationToken::new(); let shutdown = CancellationToken::new();
        let stale = job.clone();
        // Both admission pauses leave this already-admitted full chain eligible.
        setups_db::continuous::pause(&pool, "admin", "resistance_short").await.unwrap();
        setups_db::continuous::maintenance::set_paused(&pool, "admin", true).await.unwrap();
        for stage in ["native_initial_checkpoint", "native_checkpoint", "native_search", "native_replay", "native_gate"] {
            let (fault, calls) = lost_ack(stage);
            let error = run(&pool, &job, admitted(&job), "http://127.0.0.1:1", "unused", &config, &cancel, &shutdown, &fault).await.expect_err(stage);
            assert_eq!(error.code, "persistence_unconfirmed", "{stage}: {}", error.message);
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            let state = recovery::load(&pool, &job, &identity).await.unwrap();
            assert!(state.snapshot_committed);
            match stage {
                "native_initial_checkpoint" => {
                    assert_eq!(state.checkpoint_sequence, 1);
                    assert!(state.search_result.is_none());
                    assert!(!state.replay_committed);
                    let saved: Value = serde_json::from_slice(state.checkpoint.as_ref().unwrap()).unwrap();
                    assert_eq!(saved["failure_policy"], "continuous_setup_cap_infeasible");
                    assert_eq!(saved["candidate_setup_cap"], config.optimizer.max_setups_per_candidate);
                    assert_eq!(saved["progress"]["committed_trials"], 0);
                    assert_eq!(saved["progress"]["committed_core_steps"], 0);
                    assert!(saved["baseline"].is_null());
                    assert!(saved["winner"].is_null());
                },
                "native_checkpoint" => {
                    assert_eq!(state.checkpoint_sequence, 2, "genesis then first joined packet");
                    assert!(state.search_result.is_none());
                    let saved: Value = serde_json::from_slice(state.checkpoint.as_ref().unwrap()).unwrap();
                    assert_eq!(saved["failure_policy"], "continuous_setup_cap_infeasible");
                    assert_eq!(saved["candidate_setup_cap"], config.optimizer.max_setups_per_candidate);
                    let ledger = saved["ledger"].as_array().unwrap();
                    assert_eq!(ledger.len(), 1);
                    let first_core = ledger[0]["core_steps"].as_u64().unwrap();
                    assert!(first_core > 0, "saved first packet must contain a genuine core walk");
                    assert_eq!(saved["progress"]["committed_core_steps"], first_core);
                    job = recover(&pool, &job).await;
                    assert_eq!(admitted(&job).identity(&job).unwrap(), identity);
                    let (second_fault, second_calls) = lost_ack("native_checkpoint");
                    let error = run(&pool, &job, admitted(&job), "http://127.0.0.1:1", "unused", &config, &cancel, &shutdown, &second_fault).await.unwrap_err();
                    assert_eq!(error.code, "persistence_unconfirmed");
                    assert_eq!(second_calls.load(Ordering::SeqCst), 3);
                    let second = recovery::load(&pool, &job, &identity).await.unwrap();
                    assert_eq!(second.checkpoint_sequence, 3);
                    let saved: Value = serde_json::from_slice(second.checkpoint.as_ref().unwrap()).unwrap();
                    let ledger = saved["ledger"].as_array().unwrap();
                    assert_eq!(ledger.len(), 2);
                    let rebuilt_core = ledger[1]["core_steps"].as_u64().unwrap();
                    assert!(rebuilt_core > 0, "process recovery must rebuild compact performance state");
                    assert!(saved["progress"]["committed_core_steps"].as_u64().unwrap() > first_core);
                    restart_observed = true;
                    println!("compact_restart first_core={first_core} rebuilt_core={rebuilt_core} committed_core={}", saved["progress"]["committed_core_steps"].as_u64().unwrap());
                },
                "native_search" => {
                    let result = state.search_result.as_ref().unwrap();
                    assert!(result["best"].is_object(), "fixture needs a native winner: {result}");
                    assert!(!state.replay_committed);
                },
                "native_replay" => {
                    assert!(state.replay_committed); assert!(state.gate.is_none());
                    let original: Value = sqlx::query_scalar("select setups from replay_runs where continuous_generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
                    sqlx::query("update replay_runs set setups='[]' where continuous_generation_id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
                    let error = run_admitted_chain(&pool, &job, admitted(&job), "http://127.0.0.1:1", "unused", &config, &cancel, &shutdown).await.unwrap_err();
                    assert_eq!(error.code, "continuous_native_incompatible");
                    assert!(error.message.contains("saved setup set differs"));
                    let failed = recovery::load(&pool, &job, &identity).await.unwrap();
                    assert!(failed.replay_committed && failed.gate.is_none());
                    sqlx::query("update replay_runs set setups=$2 where continuous_generation_id=$1").bind(job.generation_id).bind(original).execute(&pool).await.unwrap();
                },
                "native_gate" => assert!(state.gate.as_ref().unwrap().accepted),
                _ => unreachable!(),
            }
            job = recover(&pool, &job).await;
            assert_eq!(admitted(&job).identity(&job).unwrap(), identity);
        }
        let state = recovery::load(&pool, &job, &identity).await.unwrap();
        let gate = state.gate.unwrap();
        assert_eq!(gate.result["liveOrigin"], json!({"version":1,"capturedAt":"2026-12-04T00:00:00Z","seed":42}));
        let search = state.search_result.as_ref().unwrap();
        let outcome = assert_policy_roundtrip(search, identity["nativeStudySha256"].as_str().unwrap(), config.optimizer.max_setups_per_candidate);
        assert!(restart_observed, "exhausted ACK recovery must exercise a second joined packet");
        assert!(!outcome.baseline_infeasible);
        assert_eq!(outcome.progress.infeasible_trials, 0);
        assert_eq!(gate.result["failurePolicy"], search["failurePolicy"]);
        assert_eq!(gate.result["candidateSetupCap"], search["candidateSetupCap"]);
        assert_eq!(gate.result["baselineInfeasible"], search["baselineInfeasible"]);
        assert_eq!(search["nativeSpecSha256"], identity["nativeStudySha256"]);
        assert_eq!(gate.result["studyHash"], search["studyHash"]);
        assert_eq!(gate.result["inputHash"], search["inputHash"]);
        assert_eq!(gate.result["analytics"]["analysisCoreSteps"], 0);
        assert!(gate.result["analytics"]["rawSetupCount"].as_u64().unwrap() > 0);
        assert_eq!(gate.result["analytics"]["winner"]["matrix"].as_array().unwrap().len(), 1);
        assert!(!storage::finalize(&pool, &stale, &identity, &gate).await.unwrap());
        // Recovery with a ready gate needs neither input nor market access.
        run_admitted_chain(&pool, &job, admitted(&job), "http://127.0.0.1:1", "unused", &config, &cancel, &shutdown).await.unwrap();
        assert!(storage::finalize(&pool, &stale, &identity, &gate).await.unwrap(), "an exact completed ACK is idempotent even with an old lease");
        let row = sqlx::query("select status,accepted,result from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<String, _>("status"), "completed");
        assert!(row.get::<bool, _>("accepted"));
        assert_eq!(row.get::<Value, _>("result"), gate.result);
        let handoff = sqlx::query("select status,error->>'code' code from adaptive_profile_handoffs where generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
        let code=handoff.get::<Option<String>,_>("code");
        assert_finalizer_handoff(NATIVE_HANDOFF_POLICY,&handoff.get::<String,_>("status"),code.as_deref());
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from adaptive_profiles").fetch_one(&pool).await.unwrap(), 0);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts").fetch_one(&pool).await.unwrap(), 0);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from replay_runs where status='done' and algorithm_id='resistance_short'").fetch_one(&pool).await.unwrap(), 1);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from optimization_studies").fetch_one(&pool).await.unwrap(), 1);
        assert!(db::prepare_next(&pool, &job.lease).await.unwrap().is_none());
        db::release(&pool, &job.lease).await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_continuous_all_infeasible_resumes_without_replay_or_replacing_prior_profile() {
    fn infeasible_admitted(job: &ChainJob) -> Admitted {
        let mut admitted = admitted(job);
        admitted.spec.plan.search = serde_json::from_value(json!({"cooldownMinutes":[0]})).unwrap();
        admitted.spec.analytics_search.insert(
            "timeShiftMinutes".into(),
            vec![json!(0), json!(1), json!(2)],
        );
        admitted
    }
    super::super::persistence_tests::isolated(|pool| async move {
        let (mut job, mut config, identity) = fixture(&pool, 120, infeasible_admitted).await;
        config.optimizer.max_setups_per_candidate = 1;
        // A pre-existing accepted profile is independent of this new research.
        let prior: i64 = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,spec,execution_started_at,observation_cutoff,status,phase,accepted,result) select owner_id,algorithm_id,slot_id,config_revision,lease_token,spec,execution_started_at,observation_cutoff,'completed','completed',true,'{\"fixture\":\"accepted-before-research\"}'::jsonb from continuous_generations where id=$1 returning id")
            .bind(job.generation_id).fetch_one(&pool).await.unwrap();
        sqlx::query("insert into adaptive_live_permissions(owner_id,algorithm_id,enabled) values('admin','resistance_short',true) on conflict do nothing").execute(&pool).await.unwrap();
        sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,control_revision,accepted_generation_id) values($1,'admin','resistance_short',0,7,$2)")
            .bind(job.slot_id).bind(prior).execute(&pool).await.unwrap();
        let profile: Value = sqlx::query_scalar("select to_jsonb(p) from adaptive_profiles p where id=$1").bind(job.slot_id).fetch_one(&pool).await.unwrap();
        let cancel = CancellationToken::new(); let shutdown = CancellationToken::new();
        for stage in ["native_checkpoint", "native_search"] {
            let (fault, calls) = lost_ack(stage);
            let error = run(&pool, &job, infeasible_admitted(&job), "http://127.0.0.1:1", "unused", &config, &cancel, &shutdown, &fault).await.expect_err(stage);
            assert_eq!(error.code, "persistence_unconfirmed", "{stage}: {}", error.message);
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            let state = recovery::load(&pool, &job, &identity).await.unwrap();
            assert!(state.snapshot_committed);
            assert!(!state.replay_committed);
            if stage == "native_checkpoint" {
                assert_eq!(state.checkpoint_sequence, 2);
                let saved: Value = serde_json::from_slice(state.checkpoint.as_ref().unwrap()).unwrap();
                assert_eq!(saved["failure_policy"], "continuous_setup_cap_infeasible");
                assert_eq!(saved["candidate_setup_cap"], 1);
                assert_eq!(saved["baseline_infeasible"], true);
                assert!(saved["baseline"].is_null());
                assert_eq!(saved["progress"]["committed_trials"], 1);
                assert_eq!(saved["progress"]["infeasible_trials"], 1);
                for record in saved["ledger"].as_array().unwrap() {
                    for field in ["raw", "clustered", "eligible", "research_hash", "evaluation_hash"] {
                        assert!(record.get(field).is_none(), "infeasible trials have no invented {field}");
                    }
                    assert_eq!(record["infeasible"]["observed_raw_at_least"], 2);
                    assert_eq!(record["infeasible"]["allowed_raw"], 1);
                }
                // A changed runtime cap cannot reinterpret this saved frontier.
                let mut changed = config.clone(); changed.optimizer.max_setups_per_candidate = 2;
                let error = run_admitted_chain(&pool, &job, infeasible_admitted(&job), "http://127.0.0.1:1", "unused", &changed, &cancel, &shutdown).await.unwrap_err();
                assert_eq!(error.code, "continuous_native_evaluation");
            }
            job = recover(&pool, &job).await;
        }
        let state = recovery::load(&pool, &job, &identity).await.unwrap();
        let search = state.search_result.as_ref().unwrap();
        let outcome = assert_policy_roundtrip(search, identity["nativeStudySha256"].as_str().unwrap(), 1);
        assert!(outcome.baseline_infeasible);
        assert!(outcome.baseline.is_none());
        assert!(outcome.best.is_none());
        assert_eq!(outcome.progress.committed_trials, 3);
        assert_eq!(outcome.progress.infeasible_trials, 3);
        assert_eq!(outcome.progress.scorable_trials, 0);
        assert_eq!(outcome.progress.best_score, None);
        let event = outcome.progress.last_infeasible.unwrap();
        assert_eq!(event.allowed_raw, 1);
        assert_eq!(event.observed_raw_at_least, 2);
        run_admitted_chain(&pool, &job, infeasible_admitted(&job), "http://127.0.0.1:1", "unused", &config, &cancel, &shutdown).await.unwrap();
        let row = sqlx::query("select status,accepted,result from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<String, _>("status"), "completed");
        assert!(!row.get::<bool, _>("accepted"));
        let gate: Value = row.get("result");
        assert_eq!(gate["reason"], "no_winner");
        assert!(gate["best"].is_null());
        assert!(gate.get("analytics").is_none());
        assert_eq!(gate["failurePolicy"], search["failurePolicy"]);
        assert_eq!(gate["candidateSetupCap"], 1);
        assert_eq!(gate["baselineInfeasible"], true);
        assert_eq!(gate["progress"], search["progress"]);
        assert_eq!(gate["terminationReason"], search["reason"]);
        assert_eq!(gate["liveOrigin"], json!({"version":1,"capturedAt":"2026-12-04T00:00:00Z","seed":42}));
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from replay_runs where continuous_generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap(), 0);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from adaptive_profile_handoffs where generation_id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap(), 0);
        assert_eq!(sqlx::query_scalar::<_, Value>("select to_jsonb(p) from adaptive_profiles p where id=$1").bind(job.slot_id).fetch_one(&pool).await.unwrap(), profile);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts").fetch_one(&pool).await.unwrap(), 0);
        db::release(&pool, &job.lease).await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_continuous_shutdown_deadline_and_stop_fence_are_not_new_admission() {
    super::super::persistence_tests::isolated(|pool| async move {
        let (job, config, identity) = fixture(&pool, 120, admitted).await;
        let cancelled = CancellationToken::new();
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        assert_eq!(
            run_admitted_chain(
                &pool,
                &job,
                admitted(&job),
                "http://127.0.0.1:1",
                "unused",
                &config,
                &cancelled,
                &shutdown
            )
            .await
            .unwrap_err()
            .code,
            "chain_suspended"
        );
        let mut changed = admitted(&job);
        changed.spec.deadline_unix_ms += 1;
        assert!(changed.identity(&job).is_err());
        let mut changed = admitted(&job);
        changed.spec.plan.base.min_score += 1;
        let wrong_identity = changed.identity(&job).unwrap();
        assert!(
            recovery::load(&pool, &job, &wrong_identity).await.is_err(),
            "typed spec hash is bound before any checkpoint"
        );
        setups_db::continuous::stop(&pool, "admin", "resistance_short")
            .await
            .unwrap();
        assert!(!db::current(&pool, &job).await.unwrap());
        assert!(
            run_admitted_chain(
                &pool,
                &job,
                admitted(&job),
                "http://127.0.0.1:1",
                "unused",
                &config,
                &cancelled,
                &CancellationToken::new()
            )
            .await
            .is_err()
        );
        let gate = recovery::Gate {
            result: json!({"format":storage::FORMAT,"best":null}),
            accepted: false,
            mean: None,
            selected: None,
        };
        assert!(
            !storage::finalize(&pool, &job, &identity, &gate)
                .await
                .unwrap()
        );
        db::drain_stops(&pool, &job.lease).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("select count(*) from continuous_runtime_artifacts")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        db::release(&pool, &job.lease).await.unwrap();
    })
    .await;
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn native_continuous_expired_original_deadline_retains_incumbent_and_finishes_post_chain() {
    super::super::persistence_tests::isolated(|pool| async move {
        let (job, config, _) = fixture(&pool, 1, admitted).await;
        let cancel = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let (fault, _) = lost_ack("native_checkpoint");
        let error = run(
            &pool,
            &job,
            admitted(&job),
            "http://127.0.0.1:1",
            "unused",
            &config,
            &cancel,
            &shutdown,
            &fault,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "persistence_unconfirmed");
        let delay = job
            .research_deadline
            .unwrap()
            .signed_duration_since(chrono::Utc::now())
            .to_std()
            .unwrap_or_default()
            + Duration::from_millis(30);
        tokio::time::sleep(delay).await;
        let resumed = recover(&pool, &job).await;
        run_admitted_chain(
            &pool,
            &resumed,
            admitted(&resumed),
            "http://127.0.0.1:1",
            "unused",
            &config,
            &cancel,
            &shutdown,
        )
        .await
        .unwrap();
        let result: Value =
            sqlx::query_scalar("select result from optimization_studies where id=$1")
                .bind(job.study_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(result["reason"], "time_budget");
        assert_eq!(result["progress"]["committed_trials"], 1);
        assert!(result["best"].is_object());
        let row = sqlx::query(
            "select status,accepted,research_deadline from continuous_generations where id=$1",
        )
        .bind(job.generation_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row.get::<String, _>("status"), "completed");
        assert!(row.get::<bool, _>("accepted"));
        assert_eq!(
            row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("research_deadline"),
            job.research_deadline
        );
        db::release(&pool, &resumed.lease).await.unwrap();
    })
    .await;
}
