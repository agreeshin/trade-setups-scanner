use super::*;
use setups_analytics::OhlcCandle;
use setups_optimizer::{
    ResistanceInputBar, ResistanceInstrumentInput, ResistanceSourceDescriptor, StudyInstrument,
};

fn uncommitted_fixture() -> Prepared {
    let bars: Vec<_> = (0..5)
        .map(|i| ResistanceInputBar {
            open_time_unix: i * 60,
            high: if i == 1 { "200" } else { "100" }.into(),
            low: if i == 1 { "1" } else { "100" }.into(),
            close: "100".into(),
        })
        .collect();
    let candles = bars
        .iter()
        .map(|b| OhlcCandle {
            open_time_unix: b.open_time_unix,
            open: 100.0,
            high: b.high.parse().unwrap(),
            low: b.low.parse().unwrap(),
            close: 100.0,
        })
        .collect();
    let input = core::ResistanceStudyInput {
        snapshot_hash: "native-original-hlc".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
        instruments: vec![ResistanceInstrumentInput {
            source: ResistanceSourceDescriptor {
                instrument: StudyInstrument {
                    exchange: "venue".into(),
                    category: "linear".into(),
                    symbol: "TEST".into(),
                },
                instrument_id: 7,
                source: "saved-canonical-1m-v1".into(),
                canonical_start_unix: 0,
                through_unix: 300,
                observation_cutoff: 300,
                read_epoch: "epoch-1".into(),
                read_revision: "3".into(),
            },
            bars,
            candles,
        }],
    };
    let spec=ResistanceNativeStudySpec{
        plan:core::ResistanceBatchPlan{base:serde_json::from_value(json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":0,"requireDivergence":false,
            "pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},"imbalance":{"timeframes":["15m"],"minWidthPercent":10000},
            "divergenceTimeframes":["1m"],"divergence":{"length":3,"leftBars":1,"rightBars":1,"maxLag":0,"minMultiplicity":1}})).unwrap(),
            search:serde_json::from_value(json!({"minScore":[1,2,3]})).unwrap()},
        options:core::ResistanceBatchOptions{run_id:"manual/native/7".into(),from_unix:180,to_unix:300,
            bootstrap:serde_json::from_value(json!({"kind":"independent_replay","emission_floor":180})).unwrap()},
        research:core::ResistanceResearchSpec{analytics:core::AnalyticsParams{cluster_enabled:false,..Default::default()},setup_maturity:0.0,
            tp_levels:vec![1.0],sl_levels:vec![1.0],horizon_minutes:1,min_closed_per_cell:1,required_setup_count:0},
        objective:core::ResistanceResearchObjective{observation_cutoff:Some(300),..Default::default()},
        analytics_search:Default::default(),profile:core::ResistanceAdmittedFrequencyProfile{profile_id:"manual/frequency/0".into(),min_setups_per_day:0.0,duration_seconds:120,required_setup_count:Some(0)},
        seed:42,max_trials:3,packet_size:1,started_at_unix_ms:1000,deadline_unix_ms:61000,
    };
    Prepared {
        identity: json!({}),
        input_hash: String::new(),
        spec: Arc::new(spec),
        input: Arc::new(input),
        limits: ResistanceStudyLimits::default(),
        clock: ActiveClock {
            original_start_ms: 1000,
            spent_ms: 0,
            segment_started_at: None,
        },
        state: State::Ready(None),
        progress: Default::default(),
        archives: Some(
            core::ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default())
                .unwrap(),
        ),
        archive_stats: Default::default(),
    }
}

fn fixture() -> Prepared {
    let mut prepared = uncommitted_fixture().initialize().unwrap();
    assert_eq!(
        prepared.confirm(Ok("running".into())).unwrap(),
        BoundaryAction::Continue
    );
    prepared
}

#[tokio::test]
async fn native_manual_packet_requires_same_checkpoint_ack_and_keeps_original_active_deadline() {
    let mut prepared = fixture();
    let hash = spec_hash(&prepared.spec).unwrap();
    let original_deadline = prepared.spec.deadline_unix_ms;
    let input = Arc::downgrade(&prepared.input);
    let (sender, receiver) = watch::channel(Default::default());
    assert!(matches!(
        prepared
            .run_packet(Arc::new(core::CancelToken::new()), sender.clone())
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    assert_eq!(receiver.borrow().committed_trials, 1);
    assert_eq!(prepared.progress().native.committed_packets, 1);
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("checkpoint required");
    };
    let bytes = pending.checkpoint.bytes.clone();
    let sha = pending.checkpoint.sha256.clone();
    let sequence = pending.sequence;
    assert_eq!(sequence, 1);
    assert_eq!(setups_db::continuous::frozen::checksum(&bytes), sha);
    assert_eq!(Arc::strong_count(&prepared.input), 1);
    let first = prepared.archive_stats();
    assert!(first.builds > 0);
    assert!(first.core_steps > 0);
    assert!(
        prepared
            .confirm(Err(JobError::new(
                "persistence_unconfirmed",
                "simulated COMMIT ACK loss"
            )))
            .is_err()
    );
    assert!(
        prepared
            .run_packet(Arc::new(core::CancelToken::new()), sender.clone())
            .await
            .is_err()
    );
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("ACK loss must retain bytes");
    };
    assert_eq!(pending.sequence, sequence);
    assert_eq!(pending.checkpoint.bytes, bytes);
    assert_eq!(pending.checkpoint.sha256, sha);
    assert_eq!(
        prepared.confirm(Ok("running".into())).unwrap(),
        BoundaryAction::Continue
    );
    assert!(matches!(
        prepared
            .run_packet(Arc::new(core::CancelToken::new()), sender.clone())
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    let second = prepared.archive_stats();
    assert_eq!(second.builds, first.builds);
    assert_eq!(second.core_steps, first.core_steps);
    assert!(second.hits > first.hits);
    assert_eq!(prepared.progress().native.committed_trials, 2);
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("second checkpoint required");
    };
    assert_eq!(pending.sequence, 2);
    let archived: serde_json::Value = serde_json::from_slice(&pending.checkpoint.bytes).unwrap();
    let mut cold = core::ResistanceColdStudyEvaluator {
        input: &prepared.input,
        limits: &prepared.limits.research,
    };
    let core::ResistanceNativeStudyExit::Suspended(reference) =
        core::run_resistance_study_with_evaluator(
            &prepared.spec,
            &prepared.input,
            &prepared.limits,
            &core::CancelToken::new(),
            None,
            Some(2),
            || 1000,
            &mut cold,
            |_| {},
        )
        .unwrap()
    else {
        panic!("reference packet boundary required");
    };
    let (reference, _) = reference.encode(&prepared.limits).unwrap();
    let reference: serde_json::Value = serde_json::from_slice(&reference).unwrap();
    let sequence = |value: &serde_json::Value| {
        value["ledger"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| json!([record["trial"], record["key"], record["coordinates"]]))
            .collect::<Vec<_>>()
    };
    assert_eq!(sequence(&archived), sequence(&reference));
    let directory = prepared.archives.as_ref().unwrap().directory().to_owned();
    assert_eq!(
        prepared.confirm(Ok("pausing".into())).unwrap(),
        BoundaryAction::Pause
    );
    assert!(!directory.exists());
    assert!(prepared.archives.is_none());
    assert_eq!(prepared.spec.deadline_unix_ms, original_deadline);
    assert_eq!(spec_hash(&prepared.spec).unwrap(), hash);
    // User-paused/queued wall time is not added. The original virtual deadline
    // remains fixed; consuming the remaining active budget does not reset it.
    assert_eq!(prepared.clock.now(), 1000);
    // A resumed operation reconstructs performance-only files, not science.
    let State::Ready(checkpoint) = std::mem::replace(&mut prepared.state, State::Finished) else {
        panic!("confirmed checkpoint required");
    };
    let mut resumed = fixture();
    resumed.state = State::Ready(checkpoint);
    resumed.clock.spent_ms = 60000;
    let resumed_directory = resumed.archives.as_ref().unwrap().directory().to_owned();
    let PacketExit::Finished(outcome) = resumed
        .run_packet(Arc::new(core::CancelToken::new()), sender)
        .await
        .unwrap()
    else {
        panic!("budget completion expected");
    };
    assert_eq!(outcome.reason, core::TerminationReason::TimeBudget);
    assert_eq!(outcome.progress.committed_trials, 2);
    assert!(outcome.baseline.is_some());
    assert_eq!(resumed.spec.deadline_unix_ms, original_deadline);
    assert!(!resumed_directory.exists());
    assert_eq!(
        serde_json::to_value(resumed.progress()).unwrap()["phase"],
        "finished"
    );
    drop(prepared);
    assert!(input.upgrade().is_none());
    let abandoned = fixture();
    let directory = abandoned.archives.as_ref().unwrap().directory().to_owned();
    drop(abandoned);
    assert!(!directory.exists());
    let mut cancelled = fixture();
    let directory = cancelled.archives.as_ref().unwrap().directory().to_owned();
    let cancel = Arc::new(core::CancelToken::new());
    cancel.cancel();
    assert!(
        cancelled
            .run_packet(cancel, watch::channel(Default::default()).0)
            .await
            .is_err()
    );
    assert!(!directory.exists());
    let mut failed = fixture();
    failed.limits.max_checkpoint_bytes = 1;
    let directory = failed.archives.as_ref().unwrap().directory().to_owned();
    assert!(
        failed
            .run_packet(
                Arc::new(core::CancelToken::new()),
                watch::channel(Default::default()).0
            )
            .await
            .is_err()
    );
    assert!(!directory.exists());
}

#[tokio::test]
async fn native_manual_genesis_blocks_cpu_and_retains_zero_cursor_through_ack_loss_and_pause() {
    let mut prepared = uncommitted_fixture().initialize().unwrap();
    let input = Arc::downgrade(&prepared.input);
    let directory = prepared.archives.as_ref().unwrap().directory().to_owned();
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("genesis pending");
    };
    assert_eq!(pending.sequence, 0);
    let bytes = pending.checkpoint.bytes.clone();
    let sha = pending.checkpoint.sha256.clone();
    let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(wire["ledger"], json!([]));
    assert_eq!(prepared.archive_stats().builds, 0);
    assert!(
        prepared
            .run_packet(
                Arc::new(core::CancelToken::new()),
                watch::channel(Default::default()).0
            )
            .await
            .is_err()
    );
    assert!(
        prepared
            .confirm(Err(JobError::new("persistence_unconfirmed", "ACK lost")))
            .is_err()
    );
    let State::AwaitingAck(pending) = &prepared.state else {
        panic!("same genesis pending");
    };
    assert_eq!(pending.checkpoint.bytes, bytes);
    assert_eq!(pending.checkpoint.sha256, sha);
    assert_eq!(
        prepared.confirm(Ok("pausing".into())).unwrap(),
        BoundaryAction::Pause
    );
    assert!(!directory.exists());
    let progress = prepared.into_pause().unwrap();
    assert_eq!(progress["evaluatedCandidates"], 0);
    assert_eq!(progress["bestScore"], serde_json::Value::Null);
    assert!(input.upgrade().is_none());
}
#[tokio::test]
async fn native_manual_stop_exports_only_committed_partial_and_releases_input() {
    let mut prepared = fixture();
    let input = Arc::downgrade(&prepared.input);
    let directory = prepared.archives.as_ref().unwrap().directory().to_owned();
    let (sender, _) = watch::channel(Default::default());
    assert!(matches!(
        prepared
            .run_packet(Arc::new(core::CancelToken::new()), sender)
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    assert_eq!(
        prepared.confirm(Ok("cancel_requested".into())).unwrap(),
        BoundaryAction::Stop
    );
    let hash = prepared.input_hash.clone();
    let steps = prepared.progress.committed_core_steps;
    let result = prepared.into_stopped_result().unwrap();
    assert_eq!(result.outcome.reason, core::TerminationReason::Cancelled);
    assert_eq!(
        result.outcome.failure_policy,
        core::ResistanceStudyFailurePolicy::FailFast
    );
    assert_eq!(result.outcome.input_hash, hash);
    assert_eq!(result.outcome.progress.committed_trials, 1);
    assert_eq!(result.outcome.progress.committed_core_steps, steps);
    assert!(result.outcome.baseline.is_some());
    assert!(!directory.exists());
    assert!(input.upgrade().is_none());
    let limits = ResistanceStudyLimits::default();
    let (bytes, sha) = result.encode(&limits).unwrap();
    assert_eq!(
        core::ResistanceNativeStudyResultV1::decode(&bytes, &sha, &limits).unwrap(),
        result
    );
}
#[tokio::test]
async fn native_manual_resume_restores_progress_before_cpu_and_checks_independent_input_pin() {
    let mut first = fixture();
    assert!(matches!(
        first
            .run_packet(
                Arc::new(core::CancelToken::new()),
                watch::channel(Default::default()).0
            )
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    first.confirm(Ok("running".into())).unwrap();
    let State::Ready(Some(saved)) = &first.state else {
        panic!("committed cursor");
    };
    let bytes = saved.bytes.clone();
    let sha = saved.sha256.clone();
    let identity = first.identity.clone();
    let hash = first.input_hash.clone();
    let deadline = first.spec.deadline_unix_ms;
    drop(first);
    let mut resumed = uncommitted_fixture();
    resumed.identity = identity.clone();
    resumed.state = State::Ready(Some(VerifiedCheckpoint {
        bytes: bytes.clone(),
        sha256: sha.clone(),
    }));
    let mut resumed = resumed.initialize().unwrap();
    assert_eq!(resumed.progress.committed_trials, 1);
    assert_eq!(resumed.input_hash, hash);
    assert_eq!(resumed.spec.deadline_unix_ms, deadline);
    assert_eq!(resumed.archive_stats().builds, 0);
    assert!(matches!(
        resumed
            .run_packet(
                Arc::new(core::CancelToken::new()),
                watch::channel(Default::default()).0
            )
            .await
            .unwrap(),
        PacketExit::CheckpointReady
    ));
    let State::AwaitingAck(pending) = &resumed.state else {
        panic!("second packet pending");
    };
    assert_eq!(pending.sequence, 2);
    let mut wrong = uncommitted_fixture();
    wrong.identity = identity;
    wrong.identity["nativeInputSha256"] = json!("0".repeat(64));
    wrong.state = State::Ready(Some(VerifiedCheckpoint { bytes, sha256: sha }));
    assert!(wrong.initialize().is_err());
}
#[test]
fn native_manual_server_binding_uses_original_clock_study_id_and_exact_scope() {
    let prepared = uncommitted_fixture();
    let instruments = prepared
        .input
        .instruments
        .iter()
        .map(|i| i.source.instrument.clone())
        .collect::<Vec<_>>();
    let scope = frozen::Scope {
        instruments: &instruments,
        bounds: crate::optimization::snapshot::resistance::ResistanceSnapshotBounds {
            through_unix: 300,
            candles_from_unix: 0,
            candles_to_unix: 300,
            observation_cutoff: 300,
        },
    };
    let request = json!({"algorithmId":"resistance_short","algorithmVersion":"1.0.0","direction":"short",
        "algorithmParams":prepared.spec.plan.base,"algorithmSearch":prepared.spec.plan.search,
        "analyticsParams":prepared.spec.research.analytics,"analyticsSearch":{},"instruments":instruments,
        "fromUnix":180,"toUnix":300,"setupMaturity":0,"horizonMinutes":1,"tpLevels":[1],"slLevels":[1],
        "minClosedPerCell":1,"minSetupsPerDay":0,"seed":42,"maxTrials":3,"maxSeconds":60});
    let config = OptimizationConfig::default();
    let bound = admitted_execution(
        &request,
        &config,
        ResistanceStudyLimits::default(),
        7,
        300000,
        scope,
    )
    .unwrap();
    assert_eq!(bound.spec.options.run_id, "manual/resistance/7");
    assert_eq!(bound.spec.started_at_unix_ms, 300000);
    assert_eq!(bound.spec.deadline_unix_ms, 360000);
    assert_eq!(bound.spec.objective.observation_cutoff, Some(300));
    assert!(
        admitted_execution(
            &request,
            &config,
            ResistanceStudyLimits::default(),
            0,
            300000,
            scope
        )
        .is_err()
    );
    let mut injected = request.clone();
    injected["startedAtUnixMs"] = json!(0);
    assert!(
        admitted_execution(
            &injected,
            &config,
            ResistanceStudyLimits::default(),
            7,
            300000,
            scope
        )
        .is_err()
    );
    let mut mismatch = instruments.clone();
    mismatch[0].symbol = "OTHER".into();
    assert!(
        admitted_execution(
            &request,
            &config,
            ResistanceStudyLimits::default(),
            7,
            300000,
            frozen::Scope {
                instruments: &mismatch,
                ..scope
            }
        )
        .is_err()
    );
}
#[test]
fn native_manual_cancelled_error_is_distinct_from_strict_resource_failure() {
    let cancelled = engine(core::ResistanceStudyError::Evaluation(
        core::ResistanceEvaluationError::Cancelled { core_steps: 7 },
    ));
    assert_eq!(cancelled.code, "manual_native_cancelled");
    let resource = engine(core::ResistanceStudyError::Evaluation(
        core::ResistanceEvaluationError::ResourceLimit {
            resource: "setups",
            requested: 2,
            limit: 1,
        },
    ));
    assert_eq!(resource.code, "resource_limit");
}
