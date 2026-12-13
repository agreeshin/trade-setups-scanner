use super::super::tests::{options, plan};
use super::*;
use serde_json::json;
use std::{cell::Cell, rc::Rc};

#[test]
fn manual_archived_candidates_reuse_only_the_verified_input() {
    use std::sync::Arc;
    let mut input = Arc::new(analytics_input());
    let spec = spec();
    let limits = ResistanceStudyLimits::default();
    let cancel = CancelToken::new();
    let mut store = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
    ResistanceStudyCheckpoint::initial_manual(&spec, &input, &limits, &cancel, 1, &mut store).unwrap();
    let run = |input: &ResistanceStudyInput, store: &mut ResistanceOperationArchives, limits: &ResistanceResearchLimits| {
        evaluate_resistance_research_batch_with_archives(
            input, &spec.plan, &[ResistanceBatchCandidate {
                id: "cached".into(), params: spec.plan.base.clone(),
            }], &spec.options, &spec.research, &spec.objective, limits, &cancel, store, |_| {},
        )
    };
    let cold = run(&input, &mut store, &limits.research).unwrap();
    let bytes = store.binding_bytes();
    assert!(bytes > 64);
    let warm = run(&input, &mut store, &limits.research).unwrap();
    assert_eq!(cold.research_hash, warm.research_hash);
    assert_eq!(format!("{:?}", cold.scores), format!("{:?}", warm.scores));
    assert_eq!(store.binding_bytes(), bytes);
    let mut tighter = limits.research;
    tighter.detector.max_input_bytes = 1;
    assert!(run(&input, &mut store, &tighter).is_err());
    Arc::make_mut(&mut input).instruments[0].source.instrument_id += 1;
    assert_ne!(run(&input, &mut store, &limits.research).unwrap().research_hash, cold.research_hash);
    store.close().unwrap();
}

#[test]
fn manual_verified_hash_is_bound_to_the_live_snapshot_and_admitted_limit() {
    use std::sync::Arc;
    let mut input = Arc::new(analytics_input());
    let spec = spec();
    let limits = ResistanceStudyLimits::default();
    let cancel = CancelToken::new();
    let mut archives = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
    let initial = ResistanceStudyCheckpoint::initial_manual(
        &spec, &input, &limits, &cancel, 1, &mut archives,
    ).unwrap();
    let proof = archives.verified.as_ref().unwrap();
    assert_eq!(proof.matching_hash(&input, &limits).as_deref(), Some(initial.input_hash()));
    assert_eq!(Arc::strong_count(&input), 1);
    let mut tighter = limits;
    tighter.research.detector.max_input_bytes = 1;
    assert!(frozen_scope(&spec, &input, &tighter, &cancel, 1, Some(proof)).is_err());
    assert!(proof.matching_hash(&input.as_ref().clone(), &limits).is_none());
    Arc::make_mut(&mut input).instruments[0].source.instrument_id += 1;
    assert!(proof.matching_hash(&input, &limits).is_none());
    assert_ne!(frozen_scope(&spec, &input, &limits, &cancel, 1, Some(proof)).unwrap().1,
        initial.input_hash());
    archives.close().unwrap();
}

#[test]
fn parallel_genesis_preserves_frozen_bytes_and_first_source_error() {
    let mut input = analytics_input();
    for i in 1..8 {
        let mut next = input.instruments[0].clone();
        next.source.instrument_id += i;
        next.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(next);
    }
    let spec = spec();
    let limits = ResistanceStudyLimits::default();
    let cancel = CancelToken::new();
    let genesis = |input: &ResistanceStudyInput, threads| {
        ResistanceStudyCheckpoint::initial_with_threads(
            &spec, input, &limits, &cancel, ResistanceStudyFailurePolicy::FailFast, threads,
        ).and_then(|checkpoint| checkpoint.encode(&limits))
    };
    let serial = genesis(&input, 1).unwrap();
    for threads in [2, 8, 56] {
        assert_eq!(genesis(&input, threads).unwrap(), serial);
    }
    input.instruments[1].source.instrument_id = input.instruments[0].source.instrument_id;
    input.instruments[2].source.instrument.symbol.clear();
    assert_eq!(format!("{:?}", genesis(&input, 8).unwrap_err()),
        format!("{:?}", genesis(&input, 1).unwrap_err()));
}

#[test]
fn manual_setup_reservation_fits_four_slot_budget_with_or_without_diagnostics() {
    let input = analytics_input();
    let mut spec = spec();
    spec.max_trials = 1;
    spec.objective.observation_cutoff = Some(3120);
    let mut limits = ResistanceStudyLimits::default();
    let reference = evaluate_resistance_research_batch_with_objective(
        &input,
        &spec.plan,
        &[ResistanceBatchCandidate {
            id: "manual-reservation-reference".into(),
            params: spec.plan.base.clone(),
        }],
        &spec.options,
        &spec.research,
        &spec.objective,
        &limits.research,
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    let setups = &reference.detector.candidates[0].instruments[0].setups;
    assert!(setups.len() > 4 && setups.len() < 64);
    assert_eq!(setups.capacity(), 64);
    let saved_slots = 64 - setups.len().div_ceil(4) * 4;
    limits.research.detector.max_output_bytes =
        reference.reserved_output_bytes - saved_slots * std::mem::size_of::<ResistanceShortSetup>();
    let mut outcomes = Vec::new();
    for observe in [false, true] {
        let mut failure = None;
        let calls = Cell::new(0);
        let mut evaluator = ResistanceManualStudyEvaluator {
            detector_observer: None,
            input: &input,
            limits: &limits.research,
            archives: ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default())
                .unwrap(),
            output_budget_failure: observe.then_some(&mut failure),
            visit_failure: None,
        };
        let outcome = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                None,
                || {
                    let n = calls.get();
                    calls.set(n + 1);
                    if n == 0 { 1000 } else { 11000 }
                },
                &mut evaluator,
                |_| {},
            )
            .expect("Manual must not reserve 64 slots for a sparse setup vector"),
        );
        assert_eq!(outcome.progress.committed_trials, 1);
        assert_eq!(outcome.progress.elapsed_ms, 10000);
        let best = outcome.best.as_ref().unwrap();
        assert_eq!(best.matrix, reference.scores[0].matrix);
        assert_eq!(best.diagnostics, reference.scores[0].diagnostics);
        assert_eq!(
            best.eligible_setup_count,
            reference.scores[0].eligible_setup_count
        );
        assert!(best.original.is_some());
        outcomes.push(serde_json::to_value(outcome).unwrap());
        evaluator.archives.close().unwrap();
        assert!(failure.is_none());
    }
    assert_eq!(outcomes[0], outcomes[1]);
}

#[test]
#[ignore = "dense Manual SHORT release regression"]
fn manual_dense_bitmap_matches_full_setups_and_original() {
    check_dense_manual(2100, 16);
}

#[test]
#[ignore = "dense single-instrument Manual SHORT release regression"]
fn manual_dense_single_instrument_fits_analytics_workspace() {
    check_dense_manual(22_740 + 46, 1);
}

#[test]
#[ignore = "dense Manual SHORT release regression at the setup limit"]
fn manual_dense_at_setup_limit_preserves_original() {
    check_dense_manual(2_000 + 46, 50);
}

#[test]
#[ignore = "dense Manual SHORT release regression above the setup limit"]
fn manual_dense_fail_fast_rejects_one_extra_setup() {
    check_dense_manual(9_091 + 46, 11);
}

fn check_dense_manual(minutes: i64, instruments: i64) {
    let mut input = analytics_input();
    let row = &mut input.instruments[0];
    for i in 52..minutes {
        let mut bar = row.bars[2].clone();
        bar.open_time_unix = i * 60;
        row.bars.push(bar);
        row.candles.push(setups_analytics::OhlcCandle {
            open_time_unix: i * 60,
            ..row.candles[2].clone()
        });
    }
    row.source.through_unix = minutes * 60;
    row.source.observation_cutoff = minutes * 60;
    for i in 1..instruments {
        let mut next = input.instruments[0].clone();
        next.source.instrument_id += i;
        next.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(next);
    }
    let mut spec = spec();
    spec.plan.base = super::super::tests::candidates()[12].params.clone();
    spec.max_trials = 1;
    spec.options.to_unix = minutes * 60 + 1;
    spec.profile.duration_seconds = (spec.options.to_unix - spec.options.from_unix) as u64;
    spec.objective.observation_cutoff = Some(minutes * 60);
    // The short price excursion before the flat tail must close every cell.
    spec.research.tp_levels = (1..=9).map(|i| f64::from(i) / 10.0).collect();
    spec.research.sl_levels = spec.research.tp_levels.clone();
    spec.research.horizon_minutes = 10080;
    let cancel = CancelToken::new();
    let run = |limits: &ResistanceStudyLimits| {
        let mut evaluator = ResistanceManualStudyEvaluator {
            detector_observer: None,
            input: &input,
            limits: &limits.research,
            archives: ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap(),
            output_budget_failure: None,
            visit_failure: None,
        };
        let result = run_resistance_study_with_evaluator(
            &spec, &input, limits, &cancel, None, None, || 1000, &mut evaluator, |_| {},
        );
        evaluator.archives.close().unwrap();
        result
    };
    let mut limits = ResistanceStudyLimits::default();
    assert_eq!(limits.research.detector.max_output_bytes, 16 << 20);
    let rows = ((minutes - 46) * instruments) as u64;
    if rows == 100_001 {
        limits.research.max_matrix_updates = 8_200_000;
        assert!(matches!(run(&limits), Err(ResistanceStudyError::Evaluation(
            ResistanceEvaluationError::ResourceLimit {
                resource: "setups", requested: 100_001, limit: 100_000,
            }
        ))));
        return;
    }
    if instruments == 1 || rows == 100_000 {
        assert_eq!(limits.research.detector.max_working_bytes, 128 << 20);
        assert_eq!(limits.research.detector.max_setups, 100_000);
        limits.research.max_matrix_updates = rows * 82;
        let best = finished(run(&limits).unwrap()).best.unwrap();
        assert_eq!(best.matrix.len(), 81);
        assert_eq!(best.original.unwrap().model_daily.iter().map(|d| d.row_count).sum::<u64>(), rows);
        return;
    }
    assert!(matches!(run(&limits), Err(ResistanceStudyError::Evaluation(
        ResistanceEvaluationError::ResourceLimit {
            resource: "matrix_updates", requested: 1_164_618, limit: 1_000_000,
        }
    ))));
    // Both passes share the same update budget. Only the reference needs more output space.
    limits.research.max_matrix_updates = 32_864 * 82;
    let best = finished(run(&limits).unwrap()).best.unwrap();
    limits.research.detector.max_output_bytes = 32 << 20;
    let full = research::evaluate_resistance_research_archived_with_output_budget(
        &input, &spec.plan, &[ResistanceBatchCandidate {
            id: best.trial.candidate_id.clone(), params: spec.plan.base.clone(),
        }], &spec.options, &spec.research, &spec.objective, &limits.research, &cancel,
        &mut ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap(),
        SetupReservation::Manual, None, |_| {},
    ).unwrap();
    assert_eq!(full.progress.detector.setups, 32_864);
    assert!(full.reserved_output_bytes > 16 << 20);
    assert_eq!(best.matrix, full.scores[0].matrix);
    assert_eq!(best.diagnostics, full.scores[0].diagnostics);
    let pair = crate::select_robust_cell_for_mode(
        &best.matrix, &spec.research.tp_levels, &spec.research.sl_levels,
        spec.research.min_closed_per_cell, spec.objective.trend_mode,
    ).unwrap().unwrap();
    let original = capture_resistance_manual_original(
        &input, &spec.plan, &spec.options, &spec.research, &spec.objective,
        &limits.research, &cancel, full, pair,
    ).unwrap();
    assert_eq!(best.original.unwrap(), original);
}

#[test]
fn manual_short_fractional_gap_preserves_original_across_word_boundaries() {
    let mut input = analytics_input();
    let row = &mut input.instruments[0];
    for i in 52..175 {
        let mut b = row.bars[2].clone();
        b.open_time_unix = i * 60;
        b.high = "102.12500".into();
        b.low = "98.12500".into();
        b.close = "100.12500".into();
        row.bars.push(b);
        row.candles.push(setups_analytics::OhlcCandle {open_time_unix:i*60,open:100.125,high:102.125,low:98.125,close:100.125});
    }
    row.source.through_unix = 175*60;
    row.source.observation_cutoff = 175*60;
    let mut other = row.clone();
    other.source.instrument_id += 1;
    other.source.instrument.symbol.push('2');
    other.bars.remove(112);
    other.candles.remove(112);
    input.instruments.push(other);
    let mut spec = spec();
    spec.max_trials = 1;
    spec.options.to_unix = 175*60+1;
    spec.profile.duration_seconds = (spec.options.to_unix-spec.options.from_unix) as u64;
    spec.objective.observation_cutoff = Some(175*60);
    spec.research.tp_levels = (1..=9).map(|i| f64::from(i)/10.).collect();
    spec.research.sl_levels = spec.research.tp_levels.clone();
    let limits = ResistanceStudyLimits::default();
    let mut evaluator = ResistanceManualStudyEvaluator {
        detector_observer: None, input: &input, limits: &limits.research,
        archives: ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap(),
        output_budget_failure: None, visit_failure: None,
    };
    let result = run_resistance_study_with_evaluator(&spec,&input,&limits,&CancelToken::new(),None,None,||1000,&mut evaluator,|_|{}).unwrap();
    evaluator.archives.close().unwrap();
    let best = finished(result).best.unwrap();
    // Recorded with full detector setups, including the selected Original ledger.
    assert_eq!(format!("{:x}", Sha256::digest(serde_json::to_vec(&best).unwrap())),
        "801243695f6bca38d3be4fa55f35289844c458e5990e6d5610a409c8e7f3453a");
    assert_eq!(best.matrix.len(),81);
    let original = best.original.unwrap();
    assert!(original.minutes.iter().any(|m| m.signal_close_unix > (47 + 64) * 60));
    assert!(original.minutes.iter().any(|m| m.closed_count == 2));
    assert!(original.minutes.iter().filter(|m| m.signal_close_unix > 112 * 60).all(|m| m.closed_count == 1));
}

#[test]
fn manual_short_multi_instrument_original_shares_matrix_budget() {
    let mut input = analytics_input();
    for i in 1..4 {
        let mut row = input.instruments[0].clone();
        row.source.instrument_id += i;
        row.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(row);
    }
    let mut spec = spec();
    spec.max_trials = 1;
    spec.objective.observation_cutoff = Some(3120);
    spec.research.tp_levels = (1..=9).map(|i| f64::from(i) / 10.0).collect();
    spec.research.sl_levels = spec.research.tp_levels.clone();
    let run = |updates| {
        let mut limits = ResistanceStudyLimits::default();
        limits.research.max_matrix_updates = updates;
        let mut evaluator = ResistanceManualStudyEvaluator {
            detector_observer: None,
            input: &input,
            limits: &limits.research,
            archives: ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap(),
            output_budget_failure: None,
            visit_failure: None,
        };
        let result = run_resistance_study_with_evaluator(
            &spec, &input, &limits, &CancelToken::new(), None, None, || 1000, &mut evaluator, |_| {},
        );
        evaluator.archives.close().unwrap();
        result
    };
    // Six raw signals per instrument, including the final unclosed minute.
    let updates = 4 * 6 * (81 + 1);
    let best = finished(run(updates).unwrap()).best.unwrap();
    assert_eq!(best.matrix.len(), 81);
    assert!(best.matrix.iter().all(|cell| cell.closed_count == 20));
    let original = best.original.unwrap();
    assert_eq!(original.minutes.len(), 5);
    assert!(original.minutes.iter().all(|minute| minute.closed_count == 4));
    assert!(matches!(run(updates - 1), Err(ResistanceStudyError::Evaluation(
        ResistanceEvaluationError::ResourceLimit { resource: "matrix_updates", requested: 24, limit: 23 }
    ))));
}

#[test]
fn manual_short_grid_and_original_share_exact_visit_budget() {
    let input = analytics_input();
    let mut spec = spec();
    spec.max_trials = 1;
    spec.objective.observation_cutoff = Some(3120);
    spec.research.tp_levels = (1..=9).map(|i| f64::from(i) / 10.0).collect();
    spec.research.sl_levels = spec.research.tp_levels.clone();
    let run = |budget, spec: &ResistanceNativeStudySpec| {
        let mut limits = ResistanceStudyLimits::default();
        limits.research.max_reserved_candle_visits = budget;
        let mut evaluator = ResistanceManualStudyEvaluator {
            detector_observer: None,
            input: &input,
            limits: &limits.research,
            archives: ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default())
                .unwrap(),
            output_budget_failure: None,
            visit_failure: None,
        };
        let result = run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {},
        );
        evaluator.archives.close().unwrap();
        (result, evaluator.visit_failure)
    };
    // Minute 46 closes at the emission floor (47). Entries 46..50 each need one bar.
    let (result, diagnostic) = run(10, &spec);
    assert!(diagnostic.is_none());
    let best = finished(result.unwrap()).best.unwrap();
    assert_eq!(best.matrix.len(), 81);
    assert!(best.matrix.iter().all(|cell| cell.closed_count == 5));
    assert_eq!(
        best.original
            .unwrap()
            .minutes
            .iter()
            .map(|m| m.closed_count)
            .sum::<u64>(),
        5
    );
    let (result, diagnostic) = run(9, &spec);
    let d = diagnostic.unwrap();
    assert!(d.in_original);
    assert_eq!((d.matrix.paid, d.matrix.distinct), (5, 5));
    assert_eq!((d.original.paid, d.original.distinct, d.failed_window_paid), (4, 4, 0));
    assert!(matches!(
        result,
        Err(ResistanceStudyError::Evaluation(
            ResistanceEvaluationError::ResourceLimit {
                resource: "reserved_candle_visits",
                requested: 5,
                limit: 4,
            }
        ))
    ));
    spec.research.tp_levels = vec![50.0];
    spec.research.sl_levels = vec![50.0];
    // No touches: the five overlapping windows cover just five distinct bars.
    let (result, diagnostic) = run(5, &spec);
    assert!(diagnostic.is_none());
    assert!(finished(result.unwrap()).best.is_none());
    let (result, diagnostic) = run(4, &spec);
    assert!(matches!(result, Err(ResistanceStudyError::Evaluation(
        ResistanceEvaluationError::ResourceLimit {
            resource: "reserved_candle_visits", requested: 5, limit: 4,
        }
    ))));
    let d = diagnostic.unwrap();
    assert!(!d.in_original);
    assert_eq!((d.matrix.paid, d.matrix.distinct, d.failed_window_paid), (4, 4, 4));
    assert_eq!(d.original, VisitPrefix::default());
}

#[test]
fn manual_output_budget_sidecar_is_optional_and_checkpoint_neutral() {
    fn budget_error(error: ResistanceStudyError) -> (&'static str, u128, u128) {
        match error {
            ResistanceStudyError::Evaluation(ResistanceEvaluationError::ResourceLimit {
                resource,
                requested,
                limit,
            }) => (resource, requested, limit),
            other => panic!("unexpected error {other:?}"),
        }
    }
    let input = analytics_input();
    let mut spec = spec();
    spec.max_trials = 4;
    spec.packet_size = 1;
    spec.objective.observation_cutoff = Some(3120);
    let limits = ResistanceStudyLimits::default();
    let make_archive =
        || ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
    let candidates = [ResistanceBatchCandidate {
        id: "manual-budget-fixture".into(),
        params: spec.plan.base.clone(),
    }];
    let baseline = evaluate_resistance_research_batch_with_objective(
        &input,
        &spec.plan,
        &candidates,
        &spec.options,
        &spec.research,
        &spec.objective,
        &limits.research,
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    assert!(baseline.progress.detector.setups > 1);
    let mut failure_limits = limits;
    let setups = &baseline.detector.candidates[0].instruments[0].setups;
    let slot_bytes = std::mem::size_of::<ResistanceShortSetup>();
    let fixed = baseline.detector.reserved_output_bytes
        - setups.capacity() * slot_bytes
        - setups.iter().map(super::super::setup_heap).sum::<usize>();
    failure_limits.research.detector.max_output_bytes = fixed
        + size_of::<super::super::ManualSignals>() + size_of::<(usize, usize)>() + 8 - 1;
    let mut plain = ResistanceManualStudyEvaluator {
        detector_observer: None,
        input: &input,
        limits: &failure_limits.research,
        archives: make_archive(),
        output_budget_failure: None,
        visit_failure: None,
    };
    let expected = budget_error(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &failure_limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut plain,
            |_| {},
        )
        .err()
        .unwrap(),
    );
    plain.archives.close().unwrap();
    let mut sidecar = None;
    let mut observed = ResistanceManualStudyEvaluator {
        detector_observer: None,
        input: &input,
        limits: &failure_limits.research,
        archives: make_archive(),
        output_budget_failure: Some(&mut sidecar),
        visit_failure: None,
    };
    let actual = budget_error(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &failure_limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut observed,
            |_| {},
        )
        .err()
        .unwrap(),
    );
    observed.archives.close().unwrap();
    assert_eq!(actual, expected);
    let failure = sidecar.take().unwrap();
    assert_eq!(
        (failure.resource, failure.requested, failure.limit),
        expected
    );
    assert_eq!(failure.stage, "output_bytes_initial");
    assert_eq!(failure.emitted_setups, 0);
    assert_eq!(
        (failure.accepted_prefix_budget_bytes + failure.pending_failed_charge_bytes) as u128,
        failure.requested
    );
    // Unrelated adapters keep their 64-slot reservation and cannot observe the
    // Manual sidecar. They fail earlier at the same unchanged byte cap.
    sidecar = Some(failure);
    let mut archived = ResistanceArchivedStudyEvaluator {
        input: &input,
        limits: &failure_limits.research,
        archives: make_archive(),
    };
    let sibling_error = budget_error(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &failure_limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut archived,
            |_| {},
        )
        .err()
        .unwrap(),
    );
    assert_eq!(sibling_error.0, "output_bytes");
    assert_eq!(sibling_error.2, expected.2);
    assert!(sibling_error.1 > expected.1);
    archived.close().unwrap();
    let mut cold = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &failure_limits.research,
    };
    assert_eq!(
        budget_error(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &failure_limits,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut cold,
                |_| {}
            )
            .err()
            .unwrap()
        ),
        sibling_error
    );
    let mut compact =
        ResistanceCompactStudyEvaluator::new(&input, &failure_limits.research).unwrap();
    assert_eq!(
        budget_error(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &failure_limits,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut compact,
                |_| {}
            )
            .err()
            .unwrap()
        ),
        sibling_error
    );
    compact.close().unwrap();
    assert_eq!(sidecar, Some(failure));
    let mut checkpoints = Vec::new();
    for observe in [false, true] {
        let mut evaluator = ResistanceManualStudyEvaluator {
            detector_observer: None,
            input: &input,
            limits: &limits.research,
            archives: make_archive(),
            output_budget_failure: observe.then_some(&mut sidecar),
            visit_failure: None,
        };
        let directory = evaluator.archives.directory().to_owned();
        let calls = Cell::new(0);
        let checkpoint = paused(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                Some(1),
                || {
                    let n = calls.get();
                    calls.set(n + 1);
                    if n == 0 { 1000 } else { 11000 }
                },
                &mut evaluator,
                |_| {},
            )
            .unwrap(),
        );
        assert_eq!(checkpoint.progress().elapsed_ms, 10000);
        assert_eq!(checkpoint.progress().committed_trials, 1);
        assert!(
            !checkpoint
                .wire
                .winner
                .as_ref()
                .unwrap()
                .original
                .as_ref()
                .unwrap()
                .minutes
                .is_empty()
        );
        let (bytes, sha) = checkpoint.encode(&limits).unwrap();
        assert_eq!(
            ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits)
                .unwrap()
                .encode(&limits)
                .unwrap(),
            (bytes.clone(), sha.clone())
        );
        assert!(!String::from_utf8_lossy(&bytes).contains("output_budget"));
        checkpoints.push((bytes, sha));
        evaluator.archives.close().unwrap();
        assert!(!directory.exists());
    }
    assert_eq!(checkpoints[0], checkpoints[1]);
    assert!(
        sidecar.is_none(),
        "a successful evaluation clears stale failure metadata"
    );
    // Other terminal errors must not carry a previous budget summary either.
    sidecar = Some(failure);
    let mut setup_limits = limits;
    setup_limits.research.detector.max_setups = 1;
    let mut evaluator = ResistanceManualStudyEvaluator {
        detector_observer: None,
        input: &input,
        limits: &setup_limits.research,
        archives: make_archive(),
        output_budget_failure: Some(&mut sidecar),
        visit_failure: None,
    };
    let error = budget_error(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &setup_limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .err()
        .unwrap(),
    );
    assert_eq!(error.0, "setups");
    evaluator.archives.close().unwrap();
    assert!(sidecar.is_none());
}

#[test]
fn compact_study_matches_cold_mean_forecast_blend_with_one_genuine_core_walk() {
    let mut input = analytics_input();
    for bar in &mut input.instruments[0].candles {
        if bar.open_time_unix >= 47 * 60 {
            bar.low = 1.0;
        }
    }
    let limits = ResistanceStudyLimits::default();
    for mode in [
        crate::TrendMode::Mean,
        crate::TrendMode::Forecast,
        crate::TrendMode::Blend,
    ] {
        let mut spec = spec();
        spec.max_trials = 6;
        spec.research.tp_levels = vec![4.0];
        spec.research.sl_levels = vec![50.0];
        spec.objective.trend_mode = mode;
        spec.objective.observation_cutoff = Some(3120);
        spec.objective.forecast = Some(crate::ForecastRecipe::engineering_baseline());
        let mut cold = ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        };
        let expected = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut cold,
                |_| {},
            )
            .unwrap(),
        );
        let mut compact = ResistanceCompactStudyEvaluator::new(&input, &limits.research).unwrap();
        assert_eq!(compact.stats(), ResistanceCompactStoreStats::default());
        let actual = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut compact,
                |_| {},
            )
            .unwrap(),
        );
        assert_eq!(actual.study_hash, expected.study_hash);
        assert_eq!(actual.best, expected.best);
        assert_eq!(actual.baseline, expected.baseline);
        assert_eq!(actual.reason, expected.reason);
        assert!(actual.best.as_ref().unwrap().recommendation.is_some());
        assert_eq!(actual.progress.committed_core_steps, 52);
        assert_eq!(expected.progress.committed_core_steps, 6 * 52);
        assert_eq!(compact.stats().core_steps, 52);
        assert_eq!(compact.stats().hits, 5);
        assert_eq!(compact.stats().source_validations, 1);
        assert_eq!(compact.stats().replayed_rows, 5 * 52);
        compact.close().unwrap();
    }
}

#[test]
fn compact_store_moves_across_packet_ack_and_restart_only_rebuilds_performance_state() {
    let mut spec = spec();
    spec.max_trials = 8;
    spec.packet_size = 2;
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let mut full = NativeTrace {
        inner: ResistanceCompactStudyEvaluator::new(&input, &limits.research).unwrap(),
        trials: Vec::new(),
    };
    let expected = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut full,
            |_| {},
        )
        .unwrap(),
    );
    let mut split = NativeTrace {
        inner: ResistanceCompactStudyEvaluator::new(&input, &limits.research).unwrap(),
        trials: Vec::new(),
    };
    let checkpoint = paused(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            Some(1),
            || 1000,
            &mut split,
            |_| {},
        )
        .unwrap(),
    );
    let (bytes, sha) = checkpoint.encode(&limits).unwrap();
    let encoded = String::from_utf8_lossy(&bytes);
    assert!(!encoded.contains("compact") && !encoded.contains("recorded_rows"));
    let prefix = split.trials.clone();
    // Exactly the runtime ownership seam: no source references travel in store.
    let store = std::thread::spawn(move || split.inner.store)
        .join()
        .unwrap();
    let mut split = NativeTrace {
        inner: ResistanceCompactStudyEvaluator {
            input: &input,
            limits: &limits.research,
            store,
        },
        trials: prefix.clone(),
    };
    let resumed = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap()),
            None,
            || 1000,
            &mut split,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(full.trials, split.trials);
    assert_eq!(resumed.best, expected.best);
    assert_eq!(resumed.baseline, expected.baseline);
    assert_eq!(resumed.progress.committed_core_steps, 52);
    assert_eq!(split.inner.stats().builds, 1);
    assert_eq!(split.inner.stats().source_validations, 1);
    split.inner.close().unwrap();
    let mut restarted = NativeTrace {
        inner: ResistanceCompactStudyEvaluator::new(&input, &limits.research).unwrap(),
        trials: prefix,
    };
    let resumed = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap()),
            None,
            || 1000,
            &mut restarted,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(full.trials, restarted.trials);
    assert_eq!(resumed.best, expected.best);
    assert_eq!(resumed.progress.committed_core_steps, 104);
    assert_eq!(restarted.inner.stats().core_steps, 52);
    restarted.inner.close().unwrap();
    full.inner.close().unwrap();
}

#[test]
fn compact_study_cancellation_and_original_deadline_do_not_commit_partial_trials() {
    let spec = spec();
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    for expire in [false, true] {
        let cancel = CancelToken::new();
        let calls = Cell::new(0);
        let mut compact = ResistanceCompactStudyEvaluator::new(&input, &limits.research).unwrap();
        let outcome = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &cancel,
                None,
                None,
                || {
                    calls.set(calls.get() + 1);
                    if calls.get() >= 10 {
                        if expire {
                            return spec.deadline_unix_ms;
                        }
                        cancel.cancel();
                    }
                    1000
                },
                &mut compact,
                |_| {},
            )
            .unwrap(),
        );
        assert_eq!(
            outcome.reason,
            if expire {
                TerminationReason::TimeBudget
            } else {
                TerminationReason::Cancelled
            }
        );
        assert_eq!(outcome.progress.committed_trials, 0);
        assert!(outcome.best.is_none());
        assert!(compact.stats().core_steps > 0 && compact.stats().core_steps < 52);
        assert_eq!(compact.stats().builds, 0);
        compact.close().unwrap();
    }
}

#[test]
fn compact_continuous_setup_cap_uses_existing_infeasibility_policy() {
    let mut spec = spec();
    spec.max_trials = 4;
    spec.options.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    };
    spec.objective.observation_cutoff = Some(3120);
    let input = analytics_input();
    let mut limits = ResistanceStudyLimits::default();
    limits.research.detector.max_setups = 0;
    let mut cold = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &limits.research,
    };
    let expected = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible,
            None,
            None,
            || 1000,
            &mut cold,
            |_| {},
        )
        .unwrap(),
    );
    let mut compact = ResistanceCompactStudyEvaluator::new(&input, &limits.research).unwrap();
    let actual = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible,
            None,
            None,
            || 1000,
            &mut compact,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(actual.best, expected.best);
    assert_eq!(actual.baseline, expected.baseline);
    assert_eq!(
        actual.progress.infeasible_trials,
        expected.progress.infeasible_trials
    );
    assert_eq!(
        actual.progress.last_infeasible,
        expected.progress.last_infeasible
    );
    assert_eq!(
        actual.progress.committed_trials,
        expected.progress.committed_trials
    );
    compact.close().unwrap();
}

fn analytics_input() -> ResistanceStudyInput {
    let mut input = super::super::tests::input();
    input.instruments[0].candles = input.instruments[0]
        .bars
        .iter()
        .map(|bar| setups_analytics::OhlcCandle {
            open_time_unix: bar.open_time_unix,
            open: bar.close.parse().unwrap(),
            high: bar.high.parse().unwrap(),
            low: bar.low.parse().unwrap(),
            close: bar.close.parse().unwrap(),
        })
        .collect();
    input
}
fn research_spec() -> ResistanceResearchSpec {
    ResistanceResearchSpec {
        analytics: AnalyticsParams {
            cluster_enabled: false,
            ..Default::default()
        },
        setup_maturity: 0.0,
        tp_levels: vec![0.5, 2.0],
        sl_levels: vec![0.5, 2.0],
        horizon_minutes: 10,
        min_closed_per_cell: 1,
        required_setup_count: 0,
    }
}

fn spec() -> ResistanceNativeStudySpec {
    let mut plan = plan();
    plan.base.require_divergence = false;
    plan.base.min_score = 1;
    plan.base.cooldown_minutes = 0;
    plan.search = serde_json::from_value(json!({"minScore":[2,3,4,5,6,7,8,9,10]})).unwrap();
    let mut research = research_spec();
    research.tp_levels = vec![1.0];
    research.sl_levels = vec![1.0];
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    ResistanceNativeStudySpec {
        profile: ResistanceAdmittedFrequencyProfile {
            profile_id: "frequency/0".into(),
            min_setups_per_day: 0.0,
            duration_seconds: (options.to_unix - options.from_unix) as u64,
            required_setup_count: Some(0),
        },
        plan,
        options,
        research,
        objective: ResistanceResearchObjective {
            min_mean_expectancy: -2.0,
            ..Default::default()
        },
        analytics_search: BTreeMap::new(),
        seed: 42,
        max_trials: 12,
        packet_size: 3,
        started_at_unix_ms: 1000,
        deadline_unix_ms: 61000,
    }
}
#[derive(Default)]
struct Fake {
    calls: Vec<ResistanceStudyTrial>,
    cancel_at: Option<usize>,
    expire_at: Option<usize>,
    clock: Option<Rc<Cell<i64>>>,
    corrupt: bool,
}
impl ResistanceStudyEvaluator for Fake {
    fn evaluate(
        &mut self,
        spec: &ResistanceNativeStudySpec,
        trial: &ResistanceStudyTrial,
        control: &ResistanceStudyEvaluationControl<'_>,
    ) -> StudyResult<ResistanceStudyTrialEvaluation> {
        self.calls.push(trial.clone());
        let n = if trial.params.min_score == 1 { 2 } else { 6 };
        let tp = if n == 2 { 2 } else { 4 };
        let sl = n - tp;
        let mut matrix = Vec::new();
        for &tp_pct in &spec.research.tp_levels {
            for &sl_pct in &spec.research.sl_levels {
                let sum = std::iter::repeat_n(tp_pct, tp)
                    .chain(std::iter::repeat_n(-sl_pct, sl))
                    .fold(0.0, |sum, value| sum + value);
                let mean = sum / n as f64 / sl_pct;
                let forward = !spec.objective.trend_mode.is_mean();
                let f = mean / 2.0;
                let risk = if forward {
                    setups_domain::forecast::decision_r(
                        spec.objective.trend_mode,
                        Some(mean),
                        Some(f),
                        spec.objective.trend_blend_lambda,
                    )
                    .unwrap()
                } else {
                    Some(mean)
                };
                matrix.push(MatrixCell {
                    tp_pct,
                    sl_pct,
                    risk_expectancy: risk,
                    avg_move_pct: Some(sum / n as f64),
                    closed_count: n,
                    tp_count: tp,
                    sl_count: sl,
                    no_data_count: 0,
                    unclosed_count: 0,
                    price_change_filtered_count: 0,
                    mean_risk_expectancy: forward.then_some(mean),
                    forecast_risk_expectancy: forward.then_some(f),
                });
            }
        }
        let diagnostics = if spec.objective.observation_cutoff.is_some() {
            matrix
                .iter()
                .map(|cell| ContinuousCellDiagnostics {
                    tp_pct: cell.tp_pct,
                    sl_pct: cell.sl_pct,
                    future_entry_count: 0,
                    missing_entry_count: 0,
                    right_censored_count: 0,
                    observation_gap_count: 0,
                    horizon_expired_count: 0,
                })
                .collect()
        } else {
            Vec::new()
        };
        if self.cancel_at == Some(self.calls.len()) {
            control.cancel.cancel();
        }
        if self.expire_at == Some(self.calls.len()) {
            self.clock.as_ref().unwrap().set(spec.deadline_unix_ms);
        }
        Ok(ResistanceStudyTrialEvaluation {
            original: None,
            candidate_id: if self.corrupt {
                "wrong".into()
            } else {
                trial.candidate_id.clone()
            },
            research_hash: digest(&(&trial.params, &trial.analytics))?,
            matrix,
            diagnostics,
            raw_setup_count: n,
            cluster_selected_count: n,
            eligible_setup_count: n,
            core_steps: 52,
            assessments: 52,
        })
    }
}
fn finished(exit: ResistanceNativeStudyExit) -> ResistanceNativeStudyOutcome {
    match exit {
        ResistanceNativeStudyExit::Finished(outcome) => outcome,
        _ => panic!("expected completion"),
    }
}
fn paused(exit: ResistanceNativeStudyExit) -> ResistanceStudyCheckpoint {
    match exit {
        ResistanceNativeStudyExit::Suspended(checkpoint) => checkpoint,
        _ => panic!("expected native pause"),
    }
}
fn run(
    spec: &ResistanceNativeStudySpec,
    input: &ResistanceStudyInput,
    evaluator: &mut Fake,
) -> ResistanceNativeStudyOutcome {
    finished(
        run_resistance_study_with_evaluator(
            spec,
            input,
            &ResistanceStudyLimits::default(),
            &CancelToken::new(),
            None,
            None,
            || 1000,
            evaluator,
            |_| {},
        )
        .unwrap(),
    )
}
fn large_domains() -> ResistanceSearchDomains {
    let fields = setups_domain::resistance::resistance_short_fields();
    let mut map = BTreeMap::new();
    for field in fields.as_array().unwrap() {
        let coordinate: ResistanceCoordinate =
            serde_json::from_value(field["key"].clone()).unwrap();
        let values = match field["type"].as_str().unwrap() {
            "boolean" => vec![json!(false), json!(true)],
            "timeframe_set" => {
                let options = field["options"].as_array().unwrap();
                (1_u32..=64)
                    .map(|mask| {
                        Value::Array(
                            options
                                .iter()
                                .enumerate()
                                .filter(|(index, _)| mask & (1 << index) != 0)
                                .map(|(_, value)| value.clone())
                                .collect(),
                        )
                    })
                    .collect()
            }
            "integer" => {
                let low = field["min"].as_u64().unwrap();
                let high = field["max"].as_u64().unwrap();
                (low..=high.min(low + 63)).map(|n| json!(n)).collect()
            }
            "decimal" => {
                let low = u64::from(coordinate == ResistanceCoordinate::ApproachDistancePct);
                (low..low + 64).map(|n| json!(n)).collect()
            }
            _ => panic!("new typed field needs search test"),
        };
        map.insert(coordinate, values);
    }
    ResistanceSearchDomains::new(map).unwrap()
}

#[test]
fn lazy_huge_product_covers_all_typed_and_shared_coordinates_with_bounded_deterministic_trials() {
    let mut spec = spec();
    spec.plan.search = large_domains();
    spec.max_trials = 64;
    spec.packet_size = 4;
    spec.analytics_search = BTreeMap::from([
        ("clusterEnabled".into(), vec![json!(false), json!(true)]),
        ("clusterGapMinutes".into(), vec![json!(60), json!(480)]),
        (
            "timeShiftMinutes".into(),
            vec![json!(0), json!(1), json!(7)],
        ),
        (
            "priceChangePct".into(),
            vec![Value::Null, json!(0), json!(-1), json!(1e-20)],
        ),
    ]);
    assert!(spec.plan.search.combination_count() > u64::MAX as u128);
    let scheduler = Scheduler::new(&spec, &ResistanceStudyLimits::default()).unwrap();
    assert_eq!(scheduler.dimensions(), 20);
    let mut first = Fake::default();
    let a = run(&spec, &analytics_input(), &mut first);
    let mut second = Fake::default();
    let b = run(&spec, &analytics_input(), &mut second);
    assert_eq!(a.reason, TerminationReason::TrialBudget);
    assert_eq!(a.progress.committed_trials, 64);
    assert_eq!(first.calls, second.calls);
    assert_eq!(a.best, b.best);
    assert_eq!(first.calls[0].params, spec.plan.base);
    assert_eq!(
        first
            .calls
            .iter()
            .map(|trial| &trial.candidate_id)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        64
    );
    assert!(a.progress.attempted_proposals <= spec.max_trials * 128 + 4096);
    assert!(
        first
            .calls
            .iter()
            .any(|trial| trial.phase == StudyPhase::Sensitivity)
    );
    assert!(
        first
            .calls
            .iter()
            .any(|trial| trial.phase == StudyPhase::Refinement)
    );
    for trial in first.calls {
        trial.params.validate().unwrap();
        crate::validation::validate_analytics(&trial.analytics).unwrap();
    }
}

#[test]
fn baseline_outside_domain_is_trial_zero_and_complete_native_resume_reconstructs_exact_cursor() {
    let mut spec = spec();
    spec.max_trials = 8;
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let mut full = Fake::default();
    let expected = run(&spec, &input, &mut full);
    let mut before = Fake::default();
    let checkpoint = paused(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            Some(2),
            || 1000,
            &mut before,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(checkpoint.wire.progress.committed_trials, 4);
    assert_eq!(before.calls[0].params.min_score, 1);
    let (bytes, hash) = checkpoint.encode(&limits).unwrap();
    let restored = ResistanceStudyCheckpoint::decode(&bytes, &hash, &limits).unwrap();
    let mut after = Fake::default();
    let actual = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(restored),
            None,
            || 1000,
            &mut after,
            |_| {},
        )
        .unwrap(),
    );
    before.calls.extend(after.calls);
    assert_eq!(full.calls, before.calls);
    assert_eq!(actual.best, expected.best);
    assert_eq!(actual.baseline, expected.baseline);
    assert_eq!(actual.study_hash, expected.study_hash);
    assert_eq!(
        actual.progress.committed_core_steps,
        expected.progress.committed_core_steps
    );
    assert_eq!(
        actual.progress.attempted_proposals,
        expected.progress.attempted_proposals
    );
}

#[test]
fn exact_admitted_frequency_profiles_remain_independent_and_never_use_display_averages() {
    let mut spec = spec();
    let mut input = analytics_input();
    spec.options.from_unix = 0;
    spec.options.to_unix = 10 * 86400;
    spec.options.bootstrap = ResistanceBootstrap::IndependentReplay { emission_floor: 0 };
    spec.profile.duration_seconds = 10 * 86400;
    input.instruments[0].source.through_unix = 10 * 86400;
    input.instruments[0].source.observation_cutoff = 10 * 86400;
    let mut identities = std::collections::BTreeSet::new();
    for (index, (threshold, minimum, winner)) in [
        (0.0, Some(0), Some(true)),
        (0.6, Some(6), Some(false)),
        (0.6000000000000001, Some(7), None),
        (f64::MAX, None, None),
    ]
    .into_iter()
    .enumerate()
    {
        spec.profile.min_setups_per_day = threshold;
        spec.profile.required_setup_count = minimum;
        spec.profile.profile_id = format!("frequency/{index}");
        let outcome = run(&spec, &input, &mut Fake::default());
        identities.insert(outcome.study_hash);
        if let Some(rare) = winner {
            assert_eq!(outcome.best.unwrap().trial.params.min_score == 1, rare);
        } else {
            assert!(outcome.best.is_none());
        }
    }
    assert_eq!(identities.len(), 4);
    spec.profile.min_setups_per_day = 4.0;
    spec.profile.duration_seconds = 864060;
    spec.profile.required_setup_count = Some(41);
    spec.options.to_unix = 864060;
    input.instruments[0].source.through_unix = 864060;
    input.instruments[0].source.observation_cutoff = 864060;
    assert!(run(&spec, &input, &mut Fake::default()).best.is_none());
}

#[test]
fn cold_native_mean_forecast_blend_objectives_and_recommendations_match_existing_batch_kernel() {
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    for mode in [
        crate::TrendMode::Mean,
        crate::TrendMode::Forecast,
        crate::TrendMode::Blend,
    ] {
        let mut spec = spec();
        spec.max_trials = 1;
        spec.research = research_spec();
        spec.objective.trend_mode = mode;
        if !mode.is_mean() {
            spec.objective.forecast = Some(crate::ForecastRecipe::engineering_baseline());
            spec.objective.observation_cutoff = Some(3120);
        }
        let mut evaluator = ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        };
        let outcome = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut evaluator,
                |_| {},
            )
            .unwrap(),
        );
        assert_eq!(outcome.progress.committed_core_steps, 52);
        let winner = outcome.best.unwrap();
        let native = evaluate_resistance_research_batch_with_objective(
            &input,
            &spec.plan,
            &[ResistanceBatchCandidate {
                id: winner.trial.candidate_id.clone(),
                params: winner.trial.params.clone(),
            }],
            &spec.options,
            &spec.research,
            &spec.objective,
            &limits.research,
            &CancelToken::new(),
            |_| {},
        )
        .unwrap();
        assert_eq!(winner.matrix, native.scores[0].matrix);
        assert_eq!(
            Some(winner.objective_score),
            native.scores[0].objective_score
        );
        assert_eq!(winner.mean_score, native.scores[0].mean_score);
        assert_eq!(winner.research_hash, native.research_hash);
        assert_eq!(
            winner.recommendation,
            native.recommendation.map(|r| r.selected_cell)
        );
        spec.max_trials = 2;
        let checkpoint = paused(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                Some(1),
                || 1000,
                &mut evaluator,
                |_| {},
            )
            .unwrap(),
        );
        let original = checkpoint.wire.winner.clone();
        let (bytes, hash) = checkpoint.encode(&limits).unwrap();
        let restored = ResistanceStudyCheckpoint::decode(&bytes, &hash, &limits).unwrap();
        assert_eq!(restored.wire.winner, original);
        let resumed = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                Some(restored),
                None,
                || 1000,
                &mut evaluator,
                |_| {},
            )
            .unwrap(),
        );
        assert_eq!(resumed.best, original);
    }
}

#[test]
fn admitted_native_forward_recommendations_preserve_full_matrix_provenance_without_mean_gate() {
    let mut input = analytics_input();
    for bar in &mut input.instruments[0].bars {
        if bar.open_time_unix >= 47 * 60 {
            bar.low = "1".into();
        }
    }
    for candle in &mut input.instruments[0].candles {
        if candle.open_time_unix >= 47 * 60 {
            candle.low = 1.0;
        }
    }
    let limits = ResistanceStudyLimits::default();
    for mode in [crate::TrendMode::Forecast, crate::TrendMode::Blend] {
        let mut spec = spec();
        spec.max_trials = 1;
        spec.research.tp_levels = vec![4.0];
        spec.research.sl_levels = vec![50.0];
        spec.objective.trend_mode = mode;
        spec.objective.forecast = Some(crate::ForecastRecipe::engineering_baseline());
        spec.objective.observation_cutoff = Some(3120);
        spec.objective.min_mean_expectancy = 1000.0;
        let mut evaluator = ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        };
        let outcome = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut evaluator,
                |_| {},
            )
            .unwrap(),
        );
        let winner = outcome.best.unwrap();
        let selected = winner.recommendation.unwrap();
        assert!(winner.mean_score.unwrap() < 1000.0 && winner.objective_score > 0.0);
        assert!(!winner.has_neighbors);
        assert!(selected.forecast_matrix_r.is_some());
        assert_eq!(
            selected.blend_matrix_r.is_some(),
            mode == crate::TrendMode::Blend
        );
        let native = evaluate_resistance_research_batch_with_objective(
            &input,
            &spec.plan,
            &[ResistanceBatchCandidate {
                id: winner.trial.candidate_id.clone(),
                params: winner.trial.params.clone(),
            }],
            &spec.options,
            &spec.research,
            &spec.objective,
            &limits.research,
            &CancelToken::new(),
            |_| {},
        )
        .unwrap();
        assert_eq!(
            Some(selected),
            native.recommendation.map(|value| value.selected_cell)
        );
    }
}

#[test]
fn cancellation_and_deadline_discard_incomplete_packets_but_keep_the_previous_complete_winner() {
    let spec = spec();
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let mut cancel = Fake {
        cancel_at: Some(2),
        ..Default::default()
    };
    let outcome = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut cancel,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(outcome.reason, TerminationReason::Cancelled);
    assert_eq!(outcome.progress.committed_trials, 1);
    assert_eq!(outcome.best.unwrap().trial.trial_index, 0);
    let clock = Rc::new(Cell::new(1000));
    let mut timeout = Fake {
        expire_at: Some(2),
        clock: Some(clock.clone()),
        ..Default::default()
    };
    let outcome = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || clock.get(),
            &mut timeout,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(outcome.reason, TerminationReason::TimeBudget);
    assert_eq!(outcome.progress.committed_trials, 1);
    let mut never = Fake::default();
    let outcome = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 61000,
            &mut never,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(outcome.reason, TerminationReason::TimeBudget);
    assert!(never.calls.is_empty());
}

#[test]
fn manual_deadline_mid_packet_preserves_committed_original() {
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let run = |max_trials| {
        let mut spec = spec();
        spec.objective.observation_cutoff = Some(3120);
        spec.packet_size = 4;
        spec.max_trials = max_trials;
        let clock = Cell::new(1000);
        let mut observe = |index, _| {
            if index == 2 {
                clock.set(spec.deadline_unix_ms);
            }
        };
        let mut evaluator = ResistanceManualStudyEvaluator {
            detector_observer: Some(&mut observe),
            input: &input,
            limits: &limits.research,
            archives: ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap(),
            output_budget_failure: None,
            visit_failure: None,
        };
        let outcome = finished(run_resistance_study_with_evaluator(
            &spec, &input, &limits, &CancelToken::new(), None, None,
            || clock.get(), &mut evaluator, |_| {},
        ).unwrap());
        evaluator.archives.close().unwrap();
        outcome
    };
    let baseline = run(1).best.unwrap();
    let expired = run(5);
    assert_eq!(expired.reason, TerminationReason::TimeBudget);
    assert_eq!(expired.progress.committed_trials, 1);
    let best = expired.best.unwrap();
    assert_eq!(best.trial.trial_index, 0);
    assert_eq!(best.matrix, baseline.matrix);
    assert_eq!(best.original.unwrap(), baseline.original.unwrap());
}

#[test]
fn deadline_during_fifth_evaluation_keeps_only_complete_packets() {
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    for (packet_size, committed) in [(1, 4), (4, 1)] {
        let mut spec = spec();
        spec.packet_size = packet_size;
        let clock = Rc::new(Cell::new(1000));
        let mut evaluator = Fake {
            expire_at: Some(5),
            clock: Some(clock.clone()),
            ..Default::default()
        };
        let outcome = finished(run_resistance_study_with_evaluator(
            &spec, &input, &limits, &CancelToken::new(), None, None,
            || clock.get(), &mut evaluator, |_| {},
        ).unwrap());
        assert_eq!(evaluator.calls.len(), 5);
        assert_eq!(outcome.reason, TerminationReason::TimeBudget);
        assert_eq!(outcome.progress.committed_trials, committed);
    }
}

#[test]
fn checkpoint_digest_cursor_input_profile_and_original_deadline_are_strict() {
    let spec = spec();
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let checkpoint = paused(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            Some(1),
            || 1000,
            &mut Fake::default(),
            |_| {},
        )
        .unwrap(),
    );
    let (bytes, hash) = checkpoint.encode(&limits).unwrap();
    assert!(ResistanceStudyCheckpoint::decode(&bytes, "wrong", &limits).is_err());
    for variant in 0..5 {
        let mut changed = spec.clone();
        let mut data = input.clone();
        match variant {
            0 => changed.seed += 1,
            1 => changed.profile.profile_id = "other-profile".into(),
            2 => changed.deadline_unix_ms += 1,
            3 => changed.packet_size = 1,
            _ => data.instruments[0].bars[0].high = "100.00000001".into(),
        }
        let restored = ResistanceStudyCheckpoint::decode(&bytes, &hash, &limits).unwrap();
        assert!(matches!(
            run_resistance_study_with_evaluator(
                &changed,
                &data,
                &limits,
                &CancelToken::new(),
                Some(restored),
                None,
                || 1000,
                &mut Fake::default(),
                |_| {}
            ),
            Err(ResistanceStudyError::InvalidCheckpoint(_))
        ));
    }
    let mut malformed: Value = serde_json::from_slice(&bytes).unwrap();
    malformed["ledger"][0]["coordinates"] = json!([999]);
    let malformed = serde_json::to_vec(&malformed).unwrap();
    let digest = format!("{:x}", Sha256::digest(&malformed));
    let restored = ResistanceStudyCheckpoint::decode(&malformed, &digest, &limits).unwrap();
    assert!(matches!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(restored),
            None,
            || 1000,
            &mut Fake::default(),
            |_| {}
        ),
        Err(ResistanceStudyError::InvalidCheckpoint(_))
    ));
    let restored = ResistanceStudyCheckpoint::decode(&bytes, &hash, &limits).unwrap();
    let mut never = Fake::default();
    let expired = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(restored),
            None,
            || 61000,
            &mut never,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(expired.reason, TerminationReason::TimeBudget);
    assert!(never.calls.is_empty());
}

#[test]
fn continuous_cap_policy_siblings_have_no_fabricated_science_and_resume_without_detector_work() {
    let mut spec = spec();
    spec.max_trials = 4;
    spec.plan.search = ResistanceSearchDomains::new(BTreeMap::new()).unwrap();
    spec.analytics_search.insert(
        "timeShiftMinutes".into(),
        vec![json!(0), json!(1), json!(2), json!(3)],
    );
    spec.options.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    };
    spec.objective.observation_cutoff = Some(3120);
    let input = analytics_input();
    let mut limits = ResistanceStudyLimits::default();
    limits.research.detector.max_setups = 1;
    let policy = ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible;
    let tight = ResistanceStudyLimits {
        max_retained_bytes: retained_bytes(&spec),
        ..limits
    };
    validate_resistance_study_spec(&spec, &tight).unwrap();
    assert!(validate_resistance_study_spec_with_policy(&spec, &tight, policy).is_err());
    let mut full = NativeTrace {
        inner: ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        },
        trials: Vec::new(),
    };
    let expected = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            None,
            None,
            || 1000,
            &mut full,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(expected.progress.committed_trials, 4);
    assert_eq!(expected.progress.infeasible_trials, 4);
    assert_eq!(expected.progress.scorable_trials, 0);
    assert!(expected.best.is_none());
    assert!(expected.baseline.is_none());
    assert!(expected.baseline_infeasible);
    assert_eq!(full.trials.len(), 1);
    assert!(expected.progress.committed_core_steps > 0);
    assert_eq!(expected.reason, TerminationReason::TrialBudget);
    let mut split = NativeTrace {
        inner: ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        },
        trials: Vec::new(),
    };
    let checkpoint = paused(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            None,
            Some(1),
            || 1000,
            &mut split,
            |_| {},
        )
        .unwrap(),
    );
    assert!(checkpoint.wire.baseline_infeasible);
    assert_eq!(checkpoint.wire.ledger.len(), 1);
    let (bytes, sha) = checkpoint.encode(&limits).unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    let record = &value["ledger"][0];
    for key in [
        "raw",
        "clustered",
        "eligible",
        "research_hash",
        "evaluation_hash",
    ] {
        assert!(record.get(key).is_none());
    }
    assert!(record["score_bits"].is_null());
    assert_eq!(record["infeasible"]["observed_raw_at_least"], 2);
    let restored = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    let resumed = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            Some(restored),
            None,
            || 1000,
            &mut split,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(full.trials, split.trials);
    assert_eq!(resumed.best, expected.best);
    assert_eq!(resumed.baseline, expected.baseline);
    let mut actual_progress = resumed.progress;
    actual_progress.elapsed_ms = 0;
    let mut expected_progress = expected.progress;
    expected_progress.elapsed_ms = 0;
    assert_eq!(actual_progress, expected_progress);
    let dto = ResistanceNativeStudyResultV1::from_outcome(resumed);
    let (result, hash) = dto.encode(&limits).unwrap();
    assert_eq!(
        ResistanceNativeStudyResultV1::decode(&result, &hash, &limits)
            .unwrap()
            .outcome
            .progress
            .infeasible_trials,
        4
    );
    let mut fabricated = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    fabricated.wire.ledger[0].raw = Some(0);
    let mut never = Fake::default();
    assert!(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            Some(fabricated),
            None,
            || 1000,
            &mut never,
            |_| {}
        )
        .is_err()
    );
    assert!(never.calls.is_empty());
}

#[test]
fn continuous_cap_policy_outside_baseline_uses_marker_not_record_and_other_groups_continue() {
    let mut spec = spec();
    spec.max_trials = 5;
    spec.plan.search = serde_json::from_value(json!({"cooldownMinutes":[5,10]})).unwrap();
    spec.analytics_search
        .insert("timeShiftMinutes".into(), vec![json!(0), json!(1)]);
    spec.options.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    };
    spec.objective.observation_cutoff = Some(3120);
    let input = analytics_input();
    let mut limits = ResistanceStudyLimits::default();
    limits.research.detector.max_setups = 1;
    let policy = ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible;
    let genesis = ResistanceStudyCheckpoint::initial_with_policy(
        &spec,
        &input,
        &limits,
        &CancelToken::new(),
        policy,
    )
    .unwrap();
    let mut evaluator = NativeTrace {
        inner: ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        },
        trials: Vec::new(),
    };
    let checkpoint = paused(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            Some(genesis),
            Some(1),
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    assert!(checkpoint.wire.baseline_infeasible);
    assert!(checkpoint.wire.baseline.is_none());
    assert!(checkpoint.wire.ledger.is_empty());
    assert_eq!(checkpoint.progress().committed_trials, 1);
    let input_hash = checkpoint.input_hash().to_owned();
    let (bytes, sha) = checkpoint.encode(&limits).unwrap();
    let restored = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    let stopped = restored
        .into_cancelled_outcome(&spec, &input_hash, &limits, 1100)
        .unwrap();
    assert!(stopped.baseline_infeasible);
    assert!(stopped.baseline.is_none());
    let restore = || ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    let result = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            Some(restore()),
            None,
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(result.progress.committed_trials, 5);
    assert_eq!(result.progress.infeasible_trials, 1);
    assert!(result.best.is_some());
    assert!(result.best.as_ref().unwrap().trial.params.cooldown_minutes >= 5);
    assert!(result.baseline.is_none());
    let mut uninterrupted = NativeTrace {
        inner: ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        },
        trials: Vec::new(),
    };
    let expected = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            None,
            None,
            || 1000,
            &mut uninterrupted,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(uninterrupted.trials, evaluator.trials);
    assert_eq!(expected.best, result.best);
    let mut continuous = expected.progress;
    continuous.elapsed_ms = 0;
    let mut resumed = result.progress;
    resumed.elapsed_ms = 0;
    assert_eq!(continuous, resumed);
    let mut never = Fake::default();
    assert!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(restore()),
            None,
            || 1000,
            &mut never,
            |_| {}
        )
        .is_err()
    );
    let mut changed = limits;
    changed.research.detector.max_setups = 2;
    assert!(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &changed,
            &CancelToken::new(),
            policy,
            Some(restore()),
            None,
            || 1000,
            &mut never,
            |_| {}
        )
        .is_err()
    );
    assert!(never.calls.is_empty());
    let mut corrupted = restore();
    corrupted.wire.baseline_infeasible = false;
    assert!(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            Some(corrupted),
            None,
            || 1000,
            &mut never,
            |_| {}
        )
        .is_err()
    );
}

#[test]
fn continuous_cap_policy_manual_exact_limit_post_chain_and_non_cap_failures_remain_strict() {
    let mut spec = spec();
    spec.max_trials = 1;
    spec.options.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    };
    spec.objective.observation_cutoff = Some(3120);
    let input = analytics_input();
    let mut limits = ResistanceStudyLimits::default();
    limits.research.detector.max_setups = 1;
    let mut cold = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &limits.research,
    };
    assert!(matches!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut cold,
            |_| {}
        ),
        Err(ResistanceStudyError::Evaluation(
            ResistanceEvaluationError::ResourceLimit {
                resource: "setups",
                ..
            }
        ))
    ));
    struct Broken;
    impl ResistanceStudyEvaluator for Broken {
        fn evaluate(
            &mut self,
            _: &ResistanceNativeStudySpec,
            _: &ResistanceStudyTrial,
            _: &ResistanceStudyEvaluationControl<'_>,
        ) -> StudyResult<ResistanceStudyTrialEvaluation> {
            Err(ResistanceStudyError::Evaluation(
                ResistanceEvaluationError::ResourceLimit {
                    resource: "working_bytes",
                    requested: 2,
                    limit: 1,
                },
            ))
        }
    }
    let policy = ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible;
    assert!(matches!(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            None,
            None,
            || 1000,
            &mut Broken,
            |_| {}
        ),
        Err(ResistanceStudyError::Evaluation(
            ResistanceEvaluationError::ResourceLimit {
                resource: "working_bytes",
                ..
            }
        ))
    ));
    let generous = ResistanceStudyLimits::default();
    let mut good = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &generous.research,
    };
    let original = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &generous,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut good,
            |_| {},
        )
        .unwrap(),
    );
    let post_limits = ResistancePostChainLimits {
        study: limits,
        ..Default::default()
    };
    assert!(matches!(
        materialize_resistance_winner(
            &spec,
            &original,
            &input,
            &post_limits,
            &CancelToken::new(),
            None,
            |_| {}
        ),
        Err(ResistanceStudyError::Evaluation(
            ResistanceEvaluationError::ResourceLimit {
                resource: "setups",
                ..
            }
        ))
    ));
    spec.plan.base.cooldown_minutes = 5;
    spec.plan.search = ResistanceSearchDomains::new(BTreeMap::new()).unwrap();
    let mut exact = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &limits.research,
    };
    let result = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            None,
            None,
            || 1000,
            &mut exact,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(result.progress.infeasible_trials, 0);
    assert!(!result.baseline_infeasible);
    assert_eq!(result.baseline.as_ref().unwrap().eligible_setup_count, 1);
    let strict =
        ResistanceStudyCheckpoint::initial(&spec, &input, &limits, &CancelToken::new()).unwrap();
    let (bytes, _) = strict.encode(&limits).unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 7);
    assert!(value.get("failure_policy").is_none());
    assert_eq!(
        strict.study_hash(),
        study_scope_hash(&spec, strict.input_hash()).unwrap()
    );
}

#[test]
fn continuous_cap_policy_cancel_universe_scope_and_post_chain_keep_their_distinct_contracts() {
    let mut spec = spec();
    spec.max_trials = 5;
    spec.plan.search = serde_json::from_value(json!({"cooldownMinutes":[5,10]})).unwrap();
    spec.analytics_search
        .insert("timeShiftMinutes".into(), vec![json!(0), json!(1)]);
    spec.options.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    };
    spec.objective.observation_cutoff = Some(3120);
    let input = analytics_input();
    let mut limits = ResistanceStudyLimits::default();
    limits.research.detector.max_setups = 1;
    let policy = ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible;
    let mut evaluator = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &limits.research,
    };
    let outcome = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            policy,
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    let post_limits = ResistancePostChainLimits {
        study: limits,
        ..Default::default()
    };
    let replay = materialize_resistance_winner(
        &spec,
        &outcome,
        &input,
        &post_limits,
        &CancelToken::new(),
        None,
        |_| {},
    )
    .unwrap();
    let analysis = analyze_resistance_winner(
        &spec,
        &outcome,
        &input,
        replay,
        &post_limits,
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    assert_eq!(analysis.winner, *outcome.best.as_ref().unwrap());
    assert_eq!(analysis.analysis_core_steps, 0);
    struct CancelCap<'a> {
        inner: ResistanceColdStudyEvaluator<'a>,
        cancel: &'a CancelToken,
    }
    impl ResistanceStudyEvaluator for CancelCap<'_> {
        fn evaluate(
            &mut self,
            spec: &ResistanceNativeStudySpec,
            trial: &ResistanceStudyTrial,
            control: &ResistanceStudyEvaluationControl<'_>,
        ) -> StudyResult<ResistanceStudyTrialEvaluation> {
            let result = self.inner.evaluate(spec, trial, control);
            if result.as_ref().is_err_and(|e| is_setup_cap(e)) {
                self.cancel.cancel();
            }
            result
        }
    }
    let cancel = CancelToken::new();
    let mut evaluator = CancelCap {
        inner: ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        },
        cancel: &cancel,
    };
    let stopped = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &input,
            &limits,
            &cancel,
            policy,
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(stopped.reason, TerminationReason::Cancelled);
    assert_eq!(stopped.progress.committed_trials, 0);
    assert_eq!(stopped.progress.infeasible_trials, 0);
    assert!(!stopped.baseline_infeasible);
    spec.plan.base.cooldown_minutes = 5;
    spec.plan.search = ResistanceSearchDomains::new(BTreeMap::new()).unwrap();
    spec.analytics_search.clear();
    spec.max_trials = 1;
    let mut universe = input.clone();
    let mut second = universe.instruments[0].clone();
    second.source.instrument_id += 1;
    second.source.instrument.symbol.push('2');
    universe.instruments.push(second);
    let mut evaluator = ResistanceColdStudyEvaluator {
        input: &universe,
        limits: &limits.research,
    };
    let all = finished(
        run_resistance_study_with_evaluator_and_policy(
            &spec,
            &universe,
            &limits,
            &CancelToken::new(),
            policy,
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(all.progress.infeasible_trials, 1);
    assert_eq!(
        all.progress.last_infeasible.unwrap().observed_raw_at_least,
        2
    );
    assert!(all.best.is_none());
    spec.max_trials = 2;
    spec.analytics_search
        .insert("timeShiftMinutes".into(), vec![json!(0), json!(1)]);
    let mut evaluator = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &limits.research,
    };
    let mut checkpoint = paused(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            Some(1),
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    assert!(checkpoint.wire.baseline.is_some());
    assert!(!checkpoint.wire.baseline_infeasible);
    checkpoint.wire.baseline = None;
    let mut never = Fake::default();
    assert!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(checkpoint),
            None,
            || 1000,
            &mut never,
            |_| {}
        )
        .is_err()
    );
    assert!(never.calls.is_empty());
}

#[test]
fn lifecycle_native_exact_frequency_constructor_and_input_free_admission_share_validation() {
    for (threshold, seconds, count) in [
        (0.6, 864000, Some(6)),
        (0.6000000000000001, 864000, Some(7)),
        (4.0, 864060, Some(41)),
        (4.0, 129600, Some(6)),
        (0.0, 60, Some(0)),
        (-0.0, 60, Some(0)),
        (f64::from_bits(1), 864000, Some(1)),
        (f64::MAX, 864000, None),
    ] {
        let profile =
            ResistanceAdmittedFrequencyProfile::new("exact", threshold, 120, 120 + seconds)
                .unwrap();
        assert_eq!(profile.duration_seconds, seconds as u64);
        assert_eq!(profile.required_setup_count, count);
    }
    for threshold in [f64::NAN, f64::INFINITY, -1.0] {
        assert!(ResistanceAdmittedFrequencyProfile::new("bad", threshold, 0, 60).is_err());
    }
    assert!(ResistanceAdmittedFrequencyProfile::new("", 0.0, 0, 60).is_err());
    assert!(ResistanceAdmittedFrequencyProfile::new("bad", 0.0, 60, 60).is_err());
    let mut spec = spec();
    let limits = ResistanceStudyLimits::default();
    validate_resistance_study_spec(&spec, &limits).unwrap();
    spec.profile.required_setup_count = Some(1);
    assert!(validate_resistance_study_spec(&spec, &limits).is_err());
    spec.profile = ResistanceAdmittedFrequencyProfile::new(
        "frequency/0",
        0.0,
        spec.options.from_unix,
        spec.options.to_unix,
    )
    .unwrap();
    spec.analytics_search
        .insert("setupMaturity".into(), vec![json!(0)]);
    assert!(validate_resistance_study_spec(&spec, &limits).is_err());
    let mut fake = Fake::default();
    assert!(
        run_resistance_study_with_evaluator(
            &spec,
            &analytics_input(),
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut fake,
            |_| {}
        )
        .is_err()
    );
    assert!(fake.calls.is_empty());
}

#[test]
fn lifecycle_native_initial_checkpoint_resumes_exact_baseline_sequence_and_original_deadline() {
    let spec = spec();
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let initial =
        ResistanceStudyCheckpoint::initial(&spec, &input, &limits, &CancelToken::new()).unwrap();
    assert_eq!(initial.progress(), ResistanceNativeStudyProgress::default());
    assert!(initial.wire.baseline.is_none());
    assert!(initial.wire.winner.is_none());
    let (bytes, sha) = initial.encode(&limits).unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 7);
    assert_eq!(value["version"], RESISTANCE_STUDY_VERSION);
    assert_eq!(value["ledger"], json!([]));
    let mut expected = Fake::default();
    let full = run(&spec, &input, &mut expected);
    let restored = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    let mut resumed = Fake::default();
    let result = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(restored),
            None,
            || 1000,
            &mut resumed,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(expected.calls, resumed.calls);
    assert_eq!(result.best, full.best);
    assert_eq!(result.baseline, full.baseline);
    assert_eq!(result.study_hash, full.study_hash);
    let restored = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    let mut never = Fake::default();
    let expired = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(restored),
            None,
            || 61000,
            &mut never,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(expired.reason, TerminationReason::TimeBudget);
    assert!(never.calls.is_empty());
    assert!(expired.baseline.is_none());
    assert!(expired.best.is_none());
    let stopped = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits)
        .unwrap()
        .into_cancelled_outcome(&spec, initial.input_hash(), &limits, 1100)
        .unwrap();
    assert_eq!(stopped.progress.committed_trials, 0);
    assert!(stopped.baseline.is_none());
    assert!(stopped.best.is_none());
    let mut corrupted = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    corrupted.wire.progress.attempted_proposals = 1;
    assert!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(corrupted),
            None,
            || 1000,
            &mut never,
            |_| {}
        )
        .is_err()
    );
    assert!(never.calls.is_empty());
    let cancelled = CancelToken::new();
    cancelled.cancel();
    assert!(ResistanceStudyCheckpoint::initial(&spec, &input, &limits, &cancelled).is_err());
    assert!(
        ResistanceStudyCheckpoint::initial(
            &spec,
            &input,
            &ResistanceStudyLimits {
                max_checkpoint_bytes: 1,
                ..limits
            },
            &CancelToken::new()
        )
        .is_err()
    );
}

#[test]
fn lifecycle_native_verified_stop_exports_committed_partial_without_evaluator_or_input_reload() {
    let spec = spec();
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let mut evaluator = Fake::default();
    let checkpoint = paused(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            Some(2),
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    let expected_best = checkpoint.wire.winner.clone();
    let expected_baseline = checkpoint.wire.baseline;
    let expected_progress = checkpoint.progress();
    let expected_input = checkpoint.input_hash().to_owned();
    let (bytes, sha) = checkpoint.encode(&limits).unwrap();
    let calls = evaluator.calls.len();
    drop(input);
    let stopped = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits)
        .unwrap()
        .into_cancelled_outcome(&spec, &expected_input, &limits, 62000)
        .unwrap();
    assert_eq!(stopped.reason, TerminationReason::Cancelled);
    assert_eq!(stopped.best, expected_best);
    assert_eq!(stopped.baseline, expected_baseline);
    assert_eq!(
        stopped.progress.committed_trials,
        expected_progress.committed_trials
    );
    assert_eq!(
        stopped.progress.committed_core_steps,
        expected_progress.committed_core_steps
    );
    assert!(stopped.progress.elapsed_ms >= 61000);
    assert_eq!(evaluator.calls.len(), calls);
    let restore = || ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    assert!(
        restore()
            .into_cancelled_outcome(&spec, &"f".repeat(64), &limits, 1100)
            .is_err()
    );
    let mut wrong = spec.clone();
    wrong.seed += 1;
    assert!(
        restore()
            .into_cancelled_outcome(&wrong, &expected_input, &limits, 1100)
            .is_err()
    );
    wrong = spec.clone();
    wrong.deadline_unix_ms += 1;
    assert!(
        restore()
            .into_cancelled_outcome(&wrong, &expected_input, &limits, 1100)
            .is_err()
    );
    assert!(
        restore()
            .into_cancelled_outcome(
                &spec,
                &expected_input,
                &ResistanceStudyLimits {
                    max_committed_core_steps: 0,
                    ..limits
                },
                1100
            )
            .is_err()
    );
    assert!(
        restore()
            .into_cancelled_outcome(
                &spec,
                &expected_input,
                &ResistanceStudyLimits {
                    max_checkpoint_bytes: 1,
                    ..limits
                },
                1100
            )
            .is_err()
    );
    assert!(
        restore()
            .into_cancelled_outcome(&spec, &expected_input, &limits, 0)
            .is_err()
    );
    assert_eq!(evaluator.calls.len(), calls);
}

#[test]
fn lifecycle_native_versioned_original_outcome_codec_preserves_native_best_and_baseline() {
    let spec = spec();
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let outcome = run(&spec, &input, &mut Fake::default());
    let dto = ResistanceNativeStudyResultV1::from_outcome(outcome.clone());
    let (bytes, sha) = dto.encode(&limits).unwrap();
    let decoded = ResistanceNativeStudyResultV1::decode(&bytes, &sha, &limits).unwrap();
    assert_eq!(decoded.outcome, outcome);
    assert_eq!(decoded.version, 1);
    assert!(
        dto.encode(&ResistanceStudyLimits {
            max_checkpoint_bytes: 1,
            ..limits
        })
        .is_err()
    );
    assert!(ResistanceNativeStudyResultV1::decode(&bytes, &"f".repeat(64), &limits).is_err());
    assert!(
        ResistanceNativeStudyResultV1::decode(
            &bytes,
            &sha,
            &ResistanceStudyLimits {
                max_checkpoint_bytes: 1,
                ..limits
            }
        )
        .is_err()
    );
    let mut wrong = dto;
    wrong.version = 2;
    assert!(wrong.encode(&limits).is_err());
}

#[test]
fn post_chain_native_raw_effective_counts_matrix_and_robust_winner_match_all_objectives() {
    let input = analytics_input();
    let limits = ResistancePostChainLimits::default();
    for mode in [
        crate::TrendMode::Mean,
        crate::TrendMode::Forecast,
        crate::TrendMode::Blend,
    ] {
        let mut spec = spec();
        spec.max_trials = 1;
        spec.options.from_unix = 0;
        spec.options.bootstrap = ResistanceBootstrap::CausalWarmup { emission_floor: 0 };
        spec.profile.duration_seconds = (spec.options.to_unix - spec.options.from_unix) as u64;
        spec.research.analytics.cluster_enabled = true;
        spec.research.analytics.cluster_gap_minutes = 480;
        spec.research.tp_levels = vec![2.0, 0.5];
        spec.research.sl_levels = vec![2.0, 0.5];
        spec.objective.observation_cutoff = Some(3120);
        spec.objective.trend_mode = mode;
        spec.objective.forecast = Some(crate::ForecastRecipe::engineering_baseline());
        let mut evaluator = ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.study.research,
        };
        let outcome = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits.study,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut evaluator,
                |_| {},
            )
            .unwrap(),
        );
        assert!(outcome.best.is_some());
        let replay = materialize_resistance_winner(
            &spec,
            &outcome,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            |_| {},
        )
        .unwrap();
        assert!(replay.raw_setup_count() > 1);
        assert_eq!(replay.origin().options, spec.options);
        let (bytes, sha) = replay.encode(&limits, &CancelToken::new()).unwrap();
        let replay =
            ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
        let result = analyze_resistance_winner(
            &spec,
            &outcome,
            &input,
            replay,
            &limits,
            &CancelToken::new(),
            |_| {},
        )
        .unwrap();
        assert_eq!(result.winner, *outcome.best.as_ref().unwrap());
        assert_eq!(result.winner.matrix.len(), 4);
        assert!(result.raw_setup_count > result.effective_setup_count);
        assert_eq!(result.effective_setup_count, 1);
        assert_eq!(result.cluster_excluded_count, result.raw_setup_count - 1);
        assert_eq!(result.analysis_core_steps, 0);
        assert_eq!(
            result.gate_passed,
            outcome.best.as_ref().unwrap().recommendation.is_some()
        );
        let (encoded, _) = result.encode(&limits, &CancelToken::new()).unwrap();
        assert!(!encoded.is_empty());
        let replay =
            ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
        let (captured_analysis, original) = analyze_resistance_winner_with_original(
            &spec,
            &outcome,
            &input,
            replay,
            &limits,
            &CancelToken::new(),
            |_| {},
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(
            captured_analysis
                .encode(&limits, &CancelToken::new())
                .unwrap()
                .0,
            encoded,
            "sidecar never changes public scientific JSON or counters"
        );
        assert_eq!(original.origin, captured_analysis.origin);
        assert_eq!(original.origin.options.bootstrap, spec.options.bootstrap);
        assert_eq!(
            original.selection,
            crate::select_robust_cell_for_mode(
                &result.winner.matrix,
                &spec.research.tp_levels,
                &spec.research.sl_levels,
                spec.research.min_closed_per_cell,
                spec.objective.trend_mode
            )
            .unwrap()
            .unwrap()
        );
        assert!(
            result
                .winner
                .recommendation
                .is_none_or(|pair| pair == original.selection)
        );
        assert_eq!(original.snapshot_hash, input.snapshot_hash);
        assert_eq!(original.captured_at, input.captured_at);
        assert_eq!(original.kernel, RESISTANCE_CONTINUOUS_ORIGINAL_KERNEL);
        assert_eq!(original.version, RESISTANCE_CONTINUOUS_ORIGINAL_VERSION);
        assert_eq!(
            original.selected_cell.tp_count as u64,
            original.minutes.iter().map(|m| m.tp_count).sum::<u64>()
        );
        assert_eq!(
            original.selected_cell.sl_count as u64,
            original.minutes.iter().map(|m| m.sl_count).sum::<u64>()
        );
        assert_eq!(
            original
                .model_daily
                .iter()
                .map(|d| d.row_count)
                .sum::<u64>(),
            result.effective_setup_count as u64
        );
        assert!(original.capture_matrix_updates > 0);
        assert!(original.encode(1, &limits, &CancelToken::new()).is_err());
        let encoded_original = original
            .encode(1024 * 1024, &limits, &CancelToken::new())
            .unwrap();
        assert_eq!(
            encoded_original,
            original
                .encode(1024 * 1024, &limits, &CancelToken::new())
                .unwrap()
        );
        // Public Manual capture API remains compatible. The reference runs the
        // genuine same kernel independently; production did not rerun detection.
        let research = evaluate_resistance_research_batch_with_objective(
            &input,
            &spec.plan,
            &[ResistanceBatchCandidate {
                id: original.origin.candidate_id.clone(),
                params: original.origin.params.clone(),
            }],
            &spec.options,
            &original.origin.research,
            &original.origin.objective,
            &limits.study.research,
            &CancelToken::new(),
            |_| {},
        )
        .unwrap();
        let manual = capture_resistance_manual_original(
            &input,
            &spec.plan,
            &spec.options,
            &original.origin.research,
            &original.origin.objective,
            &limits.study.research,
            &CancelToken::new(),
            research,
            original.selection,
        )
        .unwrap();
        assert_eq!(manual.kernel, RESISTANCE_MANUAL_ORIGINAL_KERNEL);
        assert_eq!(manual.minutes, original.minutes);
        assert_eq!(manual.model_daily, original.model_daily);
        let mut damaged = evaluate_resistance_research_batch_with_objective(
            &input,
            &spec.plan,
            &[ResistanceBatchCandidate {
                id: original.origin.candidate_id.clone(),
                params: original.origin.params.clone(),
            }],
            &spec.options,
            &original.origin.research,
            &original.origin.objective,
            &limits.study.research,
            &CancelToken::new(),
            |_| {},
        )
        .unwrap();
        let damaged_cell = damaged.scores[0]
            .matrix
            .iter_mut()
            .find(|cell| {
                cell.tp_pct == original.selection.tp_pct && cell.sl_pct == original.selection.sl_pct
            })
            .unwrap();
        damaged_cell.avg_move_pct = Some(damaged_cell.avg_move_pct.unwrap() + 1.0);
        assert!(
            research::capture_resistance_original_with_budget(
                &input,
                &spec.plan,
                &spec.options,
                &original.origin.research,
                &original.origin.objective,
                &limits.study.research,
                &CancelToken::new(),
                damaged,
                original.selection,
                1024 * 1024,
                SetupReservation::Standard,
                None,
            )
            .is_err(),
            "capture must compare the complete cell, not merely TP/SL counts"
        );
    }
}

#[test]
fn post_chain_native_missing_entries_and_historical_seed_keep_frozen_winner_parity() {
    let mut input = analytics_input();
    let mut spec = spec();
    let limits = ResistancePostChainLimits::default();
    spec.max_trials = 1;
    spec.options.from_unix = 2880;
    spec.options.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2880,
    };
    spec.profile.duration_seconds = (spec.options.to_unix - spec.options.from_unix) as u64;
    spec.objective.observation_cutoff = Some(3120);
    // Frozen analytics can lack an entry even when exact indicator HLC exists.
    input.instruments[0]
        .candles
        .retain(|c| c.open_time_unix != 47 * 60);
    let mut evaluator = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &limits.study.research,
    };
    let outcome = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits.study,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    let replay = materialize_resistance_winner(
        &spec,
        &outcome,
        &input,
        &limits,
        &CancelToken::new(),
        None,
        |_| {},
    )
    .unwrap();
    assert!(replay.instruments()[0].previous_raw_close_unix.is_some());
    let seed = replay.instruments()[0].previous_raw_close_unix;
    let (bytes, sha) = replay.encode(&limits, &CancelToken::new()).unwrap();
    let replay =
        ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
    assert_eq!(replay.instruments()[0].previous_raw_close_unix, seed);
    let analysis = analyze_resistance_winner(
        &spec,
        &outcome,
        &input,
        replay,
        &limits,
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    assert_eq!(analysis.winner, *outcome.best.as_ref().unwrap());
    assert!(analysis.winner.matrix.iter().any(|c| c.no_data_count > 0));
    assert!(
        analysis
            .winner
            .diagnostics
            .iter()
            .any(|d| d.missing_entry_count > 0)
    );
    assert!(analysis.raw_setup_count > analysis.eligible_setup_count);
    let replay =
        ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
    let (captured_analysis, original) = analyze_resistance_winner_with_original(
        &spec,
        &outcome,
        &input,
        replay,
        &limits,
        &CancelToken::new(),
        |_| {},
        1024 * 1024,
    )
    .unwrap();
    assert_eq!(
        captured_analysis
            .encode(&limits, &CancelToken::new())
            .unwrap(),
        analysis.encode(&limits, &CancelToken::new()).unwrap()
    );
    assert_eq!(
        original
            .model_daily
            .iter()
            .map(|d| d.row_count)
            .sum::<u64>(),
        analysis.effective_setup_count as u64,
        "scientific weights retain missing-entry rows, not just TP/SL"
    );
    assert!(
        original
            .model_daily
            .iter()
            .map(|d| d.row_count)
            .sum::<u64>()
            > original
                .model_daily
                .iter()
                .map(|d| d.tp_count + d.sl_count)
                .sum::<u64>()
    );
    assert_eq!(original.origin.options.bootstrap, spec.options.bootstrap);
    let mut changed = input.clone();
    changed.instruments[0].bars.pop();
    assert!(
        materialize_resistance_winner(
            &spec,
            &outcome,
            &changed,
            &limits,
            &CancelToken::new(),
            None,
            |_| {}
        )
        .is_err()
    );
}

#[test]
fn post_chain_native_cancellation_authenticated_codec_caps_and_nonpass_remain_explicit() {
    let input = analytics_input();
    let mut spec = spec();
    let limits = ResistancePostChainLimits::default();
    spec.max_trials = 1;
    spec.options.bootstrap = ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    };
    spec.objective.observation_cutoff = Some(3120);
    spec.objective.min_mean_expectancy = 100.0;
    let mut evaluator = ResistanceColdStudyEvaluator {
        input: &input,
        limits: &limits.study.research,
    };
    let outcome = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits.study,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    let cancel = CancelToken::new();
    assert!(
        materialize_resistance_winner(&spec, &outcome, &input, &limits, &cancel, None, |p| {
            if p.core_steps == 2 {
                cancel.cancel();
            }
        })
        .is_err()
    );
    let replay = materialize_resistance_winner(
        &spec,
        &outcome,
        &input,
        &limits,
        &CancelToken::new(),
        None,
        |_| {},
    )
    .unwrap();
    let tiny = ResistancePostChainLimits {
        max_replay_bytes: 1,
        ..limits
    };
    assert!(replay.encode(&tiny, &CancelToken::new()).is_err());
    let (bytes, sha) = replay.encode(&limits, &CancelToken::new()).unwrap();
    assert!(
        ResistanceWinnerReplay::decode(&bytes, &"f".repeat(64), &limits, &CancelToken::new())
            .is_err()
    );
    let mut missing_seed: Value = serde_json::from_slice(&bytes).unwrap();
    missing_seed["detector"]["candidates"][0]["instruments"][0]
        .as_object_mut()
        .unwrap()
        .remove("previous_raw_close_unix");
    let missing_seed = serde_json::to_vec(&missing_seed).unwrap();
    let digest = format!("{:x}", Sha256::digest(&missing_seed));
    assert!(
        ResistanceWinnerReplay::decode(&missing_seed, &digest, &limits, &CancelToken::new())
            .is_err()
    );
    let stopped = CancelToken::new();
    stopped.cancel();
    let decoded =
        ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
    assert!(
        analyze_resistance_winner(&spec, &outcome, &input, decoded, &limits, &stopped, |_| {})
            .is_err()
    );
    let decoded =
        ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
    let analysis = analyze_resistance_winner(
        &spec,
        &outcome,
        &input,
        decoded,
        &limits,
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    assert!(!analysis.gate_passed);
    assert_eq!(analysis.winner, *outcome.best.as_ref().unwrap());
    assert_eq!(format!("{:x}", Sha256::digest(&bytes)), sha);
    let before = serde_json::to_vec(&outcome).unwrap();
    let replay =
        ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
    let (captured_analysis, original) = analyze_resistance_winner_with_original(
        &spec,
        &outcome,
        &input,
        replay,
        &limits,
        &CancelToken::new(),
        |_| {},
        1024 * 1024,
    )
    .unwrap();
    assert!(!captured_analysis.gate_passed);
    assert!(captured_analysis.winner.recommendation.is_none());
    assert_eq!(
        original.selection,
        crate::select_robust_cell_for_mode(
            &analysis.winner.matrix,
            &spec.research.tp_levels,
            &spec.research.sl_levels,
            spec.research.min_closed_per_cell,
            spec.objective.trend_mode
        )
        .unwrap()
        .unwrap()
    );
    assert_eq!(
        captured_analysis
            .encode(&limits, &CancelToken::new())
            .unwrap(),
        analysis.encode(&limits, &CancelToken::new()).unwrap()
    );
    assert_eq!(serde_json::to_vec(&outcome).unwrap(), before);
    for (budget, cancel) in [(1usize, CancelToken::new()), (1024 * 1024, stopped)] {
        let replay =
            ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
        assert!(
            analyze_resistance_winner_with_original(
                &spec,
                &outcome,
                &input,
                replay,
                &limits,
                &cancel,
                |_| {},
                budget
            )
            .is_err()
        );
    }
    let mut wrong_input = outcome.clone();
    wrong_input.input_hash = "f".repeat(64);
    let replay =
        ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
    assert!(
        analyze_resistance_winner_with_original(
            &spec,
            &wrong_input,
            &input,
            replay,
            &limits,
            &CancelToken::new(),
            |_| {},
            1024 * 1024
        )
        .is_err()
    );
    let mut altered = outcome;
    altered.best.as_mut().unwrap().matrix[0].risk_expectancy = Some(999.0);
    let replay =
        ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
    assert!(
        analyze_resistance_winner_with_original(
            &spec,
            &altered,
            &input,
            replay,
            &limits,
            &CancelToken::new(),
            |_| {},
            1024 * 1024
        )
        .is_err()
    );
    let decoded =
        ResistanceWinnerReplay::decode(&bytes, &sha, &limits, &CancelToken::new()).unwrap();
    assert!(
        analyze_resistance_winner(
            &spec,
            &altered,
            &input,
            decoded,
            &limits,
            &CancelToken::new(),
            |_| {}
        )
        .is_err()
    );
}

#[test]
fn sealed_study_reuse_matches_native_objectives_recommendations_and_actual_core_counters() {
    let mut input = analytics_input();
    for bar in &mut input.instruments[0].bars {
        if bar.open_time_unix >= 47 * 60 {
            bar.low = "1".into();
        }
    }
    for bar in &mut input.instruments[0].candles {
        if bar.open_time_unix >= 47 * 60 {
            bar.low = 1.0;
        }
    }
    let limits = ResistanceStudyLimits::default();
    for mode in [
        crate::TrendMode::Mean,
        crate::TrendMode::Forecast,
        crate::TrendMode::Blend,
    ] {
        let mut spec = spec();
        spec.max_trials = 6;
        spec.research.tp_levels = vec![4.0];
        spec.research.sl_levels = vec![50.0];
        spec.objective.trend_mode = mode;
        spec.objective.observation_cutoff = Some(3120);
        spec.objective.forecast = Some(crate::ForecastRecipe::engineering_baseline());
        let mut cold = ResistanceColdStudyEvaluator {
            input: &input,
            limits: &limits.research,
        };
        let expected = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut cold,
                |_| {},
            )
            .unwrap(),
        );
        let mut archived = ResistanceArchivedStudyEvaluator::new(
            &input,
            &limits.research,
            &std::env::temp_dir(),
            Default::default(),
        )
        .unwrap();
        let actual = finished(
            run_resistance_study_with_evaluator(
                &spec,
                &input,
                &limits,
                &CancelToken::new(),
                None,
                None,
                || 1000,
                &mut archived,
                |_| {},
            )
            .unwrap(),
        );
        assert_eq!(actual.study_hash, expected.study_hash);
        assert_eq!(actual.best, expected.best);
        assert_eq!(actual.baseline, expected.baseline);
        assert!(actual.best.as_ref().unwrap().recommendation.is_some());
        assert_eq!(expected.progress.committed_core_steps, 6 * 52);
        assert_eq!(actual.progress.committed_core_steps, 52);
        assert_eq!(archived.archives.stats().core_steps, 52);
        assert_eq!(archived.archives.stats().replayed_frames, 5 * 52);
        let directory = archived.archives.directory().to_owned();
        archived.close().unwrap();
        assert!(!directory.exists());
    }
}

struct NativeTrace<E> {
    inner: E,
    trials: Vec<ResistanceStudyTrial>,
}
impl<E: ResistanceStudyEvaluator> ResistanceStudyEvaluator for NativeTrace<E> {
    fn evaluate(
        &mut self,
        spec: &ResistanceNativeStudySpec,
        trial: &ResistanceStudyTrial,
        control: &ResistanceStudyEvaluationControl<'_>,
    ) -> StudyResult<ResistanceStudyTrialEvaluation> {
        self.trials.push(trial.clone());
        self.inner.evaluate(spec, trial, control)
    }
}
#[test]
fn sealed_study_resume_keeps_exact_sequence_and_rebuilds_only_performance_state_after_restart() {
    let mut spec = spec();
    spec.max_trials = 8;
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let factory = || {
        ResistanceArchivedStudyEvaluator::new(
            &input,
            &limits.research,
            &std::env::temp_dir(),
            Default::default(),
        )
        .unwrap()
    };
    let mut full = NativeTrace {
        inner: factory(),
        trials: Vec::new(),
    };
    let expected = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut full,
            |_| {},
        )
        .unwrap(),
    );
    let mut split = NativeTrace {
        inner: factory(),
        trials: Vec::new(),
    };
    let checkpoint = paused(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            Some(2),
            || 1000,
            &mut split,
            |_| {},
        )
        .unwrap(),
    );
    let prefix = split.trials.clone();
    let (bytes, sha) = checkpoint.encode(&limits).unwrap();
    let restored = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    let resumed = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(restored),
            None,
            || 1000,
            &mut split,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(full.trials, split.trials);
    assert_eq!(resumed.best, expected.best);
    assert_eq!(resumed.progress.committed_core_steps, 52);
    split.inner.close().unwrap();
    full.inner.close().unwrap();
    let mut restarted = NativeTrace {
        inner: factory(),
        trials: prefix,
    };
    let restored = ResistanceStudyCheckpoint::decode(&bytes, &sha, &limits).unwrap();
    let resumed = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            Some(restored),
            None,
            || 1000,
            &mut restarted,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(full.trials, restarted.trials);
    assert_eq!(resumed.best, expected.best);
    assert_eq!(resumed.progress.committed_core_steps, 104);
    assert_eq!(restarted.inner.archives.stats().core_steps, 52);
    restarted.inner.close().unwrap();
}

#[test]
fn sealed_study_cooperative_cancellation_drops_unsealed_files_without_promoting_partial_trials() {
    let spec = spec();
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    let cancel = CancelToken::new();
    let calls = Cell::new(0);
    let mut evaluator = ResistanceArchivedStudyEvaluator::new(
        &input,
        &limits.research,
        &std::env::temp_dir(),
        Default::default(),
    )
    .unwrap();
    let result = finished(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &cancel,
            None,
            None,
            || {
                calls.set(calls.get() + 1);
                if calls.get() == 10 {
                    cancel.cancel();
                }
                1000
            },
            &mut evaluator,
            |_| {},
        )
        .unwrap(),
    );
    assert_eq!(result.reason, TerminationReason::Cancelled);
    assert_eq!(result.progress.committed_trials, 0);
    assert!(result.best.is_none());
    assert!(
        evaluator.archives.stats().core_steps > 0 && evaluator.archives.stats().core_steps < 52
    );
    assert_eq!(evaluator.archives.resident_archives(), 0);
    assert_eq!(
        std::fs::read_dir(evaluator.archives.directory())
            .unwrap()
            .count(),
        0
    );
    let directory = evaluator.archives.directory().to_owned();
    evaluator.close().unwrap();
    assert!(!directory.exists());
}

#[test]
fn native_spec_schema_is_checked_before_bounded_hash_serialization() {
    let mut spec = spec();
    let input = analytics_input();
    let limits = ResistanceStudyLimits::default();
    spec.analytics_search.insert(
        "timeShiftMinutes".into(),
        vec![json!({"invalid":"x".repeat(1024*1024)})],
    );
    let mut evaluator = Fake::default();
    assert!(matches!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {}
        ),
        Err(ResistanceStudyError::InvalidRequest(_))
    ));
    assert!(evaluator.calls.is_empty());
    spec.analytics_search.clear();
    spec.analytics_search.insert(
        "priceChangePct".into(),
        (1..=2048)
            .map(|i| serde_json::from_str(&format!("0.{}{:04}", "0".repeat(315), i)).unwrap())
            .collect(),
    );
    assert!(matches!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut evaluator,
            |_| {}
        ),
        Err(ResistanceStudyError::ResourceLimit {
            resource: "native_spec_bytes",
            ..
        })
    ));
    assert!(evaluator.calls.is_empty());
    spec.analytics_search.clear();
    spec.options.run_id = "s".repeat(256);
    spec.max_trials = 1;
    assert_eq!(
        run(&spec, &input, &mut evaluator).progress.committed_trials,
        1
    );
}

#[test]
fn inactive_coordinates_unknown_analytics_resource_and_evaluator_failures_are_explicit() {
    let mut spec = spec();
    let input = analytics_input();
    spec.research.analytics.cluster_enabled = false;
    spec.analytics_search
        .insert("clusterGapMinutes".into(), vec![json!(60), json!(480)]);
    assert_eq!(
        Scheduler::new(&spec, &ResistanceStudyLimits::default())
            .unwrap()
            .dimensions(),
        1
    );
    spec.analytics_search
        .insert("setupMaturity".into(), vec![json!(0)]);
    assert!(matches!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &ResistanceStudyLimits::default(),
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut Fake::default(),
            |_| {}
        ),
        Err(ResistanceStudyError::InvalidRequest(_))
    ));
    spec.analytics_search.remove("setupMaturity");
    let limits = ResistanceStudyLimits {
        max_retained_bytes: 1,
        ..Default::default()
    };
    assert!(matches!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &limits,
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut Fake::default(),
            |_| {}
        ),
        Err(ResistanceStudyError::ResourceLimit { .. })
    ));
    assert!(matches!(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &ResistanceStudyLimits::default(),
            &CancelToken::new(),
            None,
            None,
            || 1000,
            &mut Fake {
                corrupt: true,
                ..Default::default()
            },
            |_| {}
        ),
        Err(ResistanceStudyError::EvaluatorContract(_))
    ));
    let checkpoint = paused(
        run_resistance_study_with_evaluator(
            &spec,
            &input,
            &ResistanceStudyLimits::default(),
            &CancelToken::new(),
            None,
            Some(1),
            || 1000,
            &mut Fake::default(),
            |_| {},
        )
        .unwrap(),
    );
    assert!(matches!(
        checkpoint.encode(&ResistanceStudyLimits {
            max_checkpoint_bytes: 1,
            ..Default::default()
        }),
        Err(ResistanceStudyError::ResourceLimit {
            resource: "checkpoint_bytes",
            ..
        })
    ));
}
