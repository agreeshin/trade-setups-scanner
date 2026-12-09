use super::*;
use crate::resistance_evaluation::tests as fixtures;
use setups_indicators::ResistanceGate;

struct Tape<'a> {
    seal: &'a ResistanceCompactSeal,
    bytes: &'a [u8],
}
fn tape(entry: &Entry) -> Tape<'_> {
    let segment = &entry.segments[0];
    Tape {
        seal: &segment.seal,
        bytes: &entry.bytes[segment.start..segment.end],
    }
}

fn universe(count: usize) -> ResistanceStudyInput {
    let mut input = fixtures::input();
    for index in 1..count {
        let mut source = input.instruments[0].clone();
        source.source.instrument_id += index as i64;
        source.source.instrument.symbol.push_str(&index.to_string());
        input.instruments.push(source);
    }
    input
}

#[test]
fn one_buffer_reuses_all_instruments_and_evicts_only_whole_effective_groups() {
    let input = universe(2);
    let plan = fixtures::plan();
    let options = options();
    let hash = scope_hash(&input, &plan, &options);
    let cancel = CancelToken::new();
    let mut candidates = fixtures::candidates();
    candidates.truncate(1);
    let mut second = candidates[0].clone();
    second.id.push_str("/another-group");
    second.params.pivot.right_minutes = 2;
    candidates.push(second);
    let mut store = store();
    let limits = ResistanceBatchLimits::default();
    let actual = batch(
        &input,
        &plan,
        &candidates,
        &options,
        &limits,
        &hash,
        &mut store,
        &cancel,
        |_| {},
    )
    .unwrap();
    let expected = evaluate_resistance_batch(
        &input,
        &plan,
        &candidates,
        &options,
        &limits,
        &cancel,
        |_| {},
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(actual.candidates).unwrap(),
        serde_json::to_value(expected.candidates).unwrap()
    );
    assert_eq!(store.stats().core_steps, 208);
    assert_eq!(store.stats().builds, 2);
    assert_eq!(store.stats().evictions, 1);
    assert_eq!(store.entry.as_ref().unwrap().segments.len(), 2);
    let late = batch(
        &input,
        &plan,
        &candidates[1..],
        &options,
        &limits,
        &hash,
        &mut store,
        &cancel,
        |_| {},
    )
    .unwrap();
    assert_eq!(late.progress.core_steps, 0);
    assert_eq!(store.stats().core_steps, 208);
    assert_eq!(store.stats().hits, 2);
    assert_eq!(store.stats().source_validations, 1);
    assert!(store.staging.is_none());
    assert!(store.stats().retained_bytes <= store.limits.max_retained_bytes);
}

#[test]
fn whole_universe_budget_and_second_source_cancellation_never_publish_partial_groups() {
    let plan = fixtures::plan();
    let options = options();
    let cancel = CancelToken::new();
    let candidates = fixtures::candidates();
    let input = universe(5);
    let hash = scope_hash(&input, &plan, &options);
    let mut small = ResistanceCompactStudyStore::new(ResistanceCompactStoreLimits {
        max_retained_bytes: 28 * 1024,
        ..Default::default()
    })
    .unwrap();
    assert!(
        batch(
            &input,
            &plan,
            &candidates[..1],
            &options,
            &Default::default(),
            &hash,
            &mut small,
            &cancel,
            |_| {}
        )
        .is_err()
    );
    assert_eq!(small.stats().core_steps, 0);
    assert!(small.entry.is_none() && small.staging.is_none());
    let input = universe(2);
    let hash = scope_hash(&input, &plan, &options);
    for stop in [53, 104] {
        let mut store = store();
        let cancel = CancelToken::new();
        assert!(
            batch(
                &input,
                &plan,
                &candidates[..1],
                &options,
                &Default::default(),
                &hash,
                &mut store,
                &cancel,
                |p| {
                    if p.core_steps == stop {
                        cancel.cancel();
                    }
                }
            )
            .is_err()
        );
        assert_eq!(store.stats().core_steps, stop);
        assert_eq!(store.stats().builds, 0);
        assert!(store.entry.is_none() && store.staging.is_none());
    }
}

fn scope_hash(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    options: &ResistanceBatchOptions,
) -> String {
    let identities = validate_sources(
        input,
        &ResistanceBatchLimits::default(),
        &CancelToken::new(),
    )
    .unwrap();
    digest(&(
        identities,
        plan,
        options,
        research::candle_hash(input, &CancelToken::new()).unwrap(),
    ))
    .unwrap()
}
fn options() -> ResistanceBatchOptions {
    fixtures::options(ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    })
}
fn store() -> ResistanceCompactStudyStore {
    ResistanceCompactStudyStore::new(Default::default()).unwrap()
}
fn batch(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    limits: &ResistanceBatchLimits,
    hash: &str,
    store: &mut ResistanceCompactStudyStore,
    cancel: &CancelToken,
    mut progress: impl FnMut(ResistanceBatchProgress),
) -> Result<ResistanceBatchResult> {
    evaluate_resistance_batch_impl(
        input,
        plan,
        candidates,
        options,
        limits,
        cancel,
        Some(ResistanceBatchStorage::Compact(
            store,
            Scope {
                input,
                hash,
                options,
            },
        )),
        &mut progress,
    )
}
fn record_all(
    store: &mut ResistanceCompactStudyStore,
    input: &ResistanceStudyInput,
    params: &ResistanceParams,
    cancel: &CancelToken,
) -> Result<()> {
    let plan = fixtures::plan();
    let options = options();
    let limits = ResistanceBatchLimits::default();
    let hash = scope_hash(input, &plan, &options);
    store.sources(
        input,
        Scope {
            input,
            hash: &hash,
            options: &options,
        },
        &limits,
        cancel,
    )?;
    let identity = store.identities().remove(0);
    let queries = queries(&plan, 256)?;
    let mut frames = store.frames(&identity, params, 3120, limits.core, &queries, cancel)?;
    let mut row = 0;
    for at in (0..3120).step_by(60) {
        let value = if input.instruments[0]
            .bars
            .get(row)
            .is_some_and(|b| b.open_time_unix == at)
        {
            let value = hlc(&input.instruments[0].bars[row])?;
            row += 1;
            Some(value)
        } else {
            None
        };
        let prepared = frames.next(at, value)?;
        frames.capture(&prepared)?;
    }
    frames.finish(cancel)
}

#[test]
fn empty_store_is_owned_send_static_and_close_is_idempotent() {
    fn send_static<T: Send + 'static>() {}
    send_static::<ResistanceCompactStudyStore>();
    let mut store = std::thread::spawn(store).join().unwrap();
    assert_eq!(store.stats(), ResistanceCompactStoreStats::default());
    store.close();
    store.close();
    assert!(store.entry.is_none() && store.sources.is_none());
    assert_eq!(store.stats().retained_bytes, 0);
    assert!(
        record_all(
            &mut store,
            &fixtures::input(),
            &fixtures::params().core_params().unwrap(),
            &CancelToken::new()
        )
        .is_err()
    );
}

#[test]
fn native_recording_projects_every_query_and_late_reads_add_no_core_steps() {
    let input = fixtures::input();
    let plan = fixtures::plan();
    let cancel = CancelToken::new();
    let limits = ResistanceBatchLimits::default();
    let params = fixtures::params().core_params().unwrap();
    let mut store = store();
    record_all(&mut store, &input, &params, &cancel).unwrap();
    assert_eq!(store.stats().core_steps, 52);
    assert_eq!(store.stats().builds, 1);
    let entry = tape(store.entry.as_ref().unwrap());
    let reader = entry.seal.open(&entry.bytes).unwrap();
    assert_eq!(entry.bytes.len(), 3744);
    let row = reader.record(44).unwrap();
    for (band, gate, score, divergence) in [
        ("100", false, Some(2), ResistanceGate::Bypassed),
        ("3", false, Some(0), ResistanceGate::Bypassed),
        ("3", true, Some(0), ResistanceGate::Unavailable),
    ] {
        let assessment = row
            .assess(ResistanceFeatureQuery {
                approach_distance_pct: band.parse().unwrap(),
                require_divergence: gate,
            })
            .unwrap();
        assert_eq!(assessment.as_of(), 2700);
        assert_eq!(assessment.score(), score);
        assert_eq!(assessment.divergence_gate(), divergence);
        assert!(assessment.materialize(&params).is_err());
    }
    let identity = store.identities().remove(0);
    let queries = queries(&plan, 256).unwrap();
    for _ in 0..2 {
        let mut frames = store
            .frames(&identity, &params, 3120, limits.core, &queries, &cancel)
            .unwrap();
        assert!(!frames.uses_core());
        for at in (0..3120).step_by(60) {
            let row = frames.next(at, None).unwrap();
            for &query in &queries {
                row.assess(query).unwrap();
            }
        }
        frames.finish(&cancel).unwrap();
    }
    assert_eq!(store.stats().core_steps, 52);
    assert_eq!(store.stats().hits, 2);
    assert_eq!(store.stats().replayed_rows, 104);
    assert!(store.stats().retained_bytes <= store.limits.max_retained_bytes);
}

#[test]
fn compact_multi_candidate_and_late_query_reports_match_cold_exactly() {
    let input = fixtures::input();
    let plan = fixtures::plan();
    let candidates = fixtures::candidates();
    let limits = ResistanceBatchLimits::default();
    let cancel = CancelToken::new();
    for bootstrap in [
        ResistanceBootstrap::CausalWarmup {
            emission_floor: 2820,
        },
        ResistanceBootstrap::IndependentReplay {
            emission_floor: 2820,
        },
    ] {
        let options = fixtures::options(bootstrap);
        let hash = scope_hash(&input, &plan, &options);
        let mut store = store();
        let first = batch(
            &input,
            &plan,
            &candidates[..1],
            &options,
            &limits,
            &hash,
            &mut store,
            &cancel,
            |_| {},
        )
        .unwrap();
        assert_eq!(first.progress.core_steps, 52);
        let actual = batch(
            &input,
            &plan,
            &candidates,
            &options,
            &limits,
            &hash,
            &mut store,
            &cancel,
            |_| {},
        )
        .unwrap();
        let expected = evaluate_resistance_batch(
            &input,
            &plan,
            &candidates,
            &options,
            &limits,
            &cancel,
            |_| {},
        )
        .unwrap();
        assert_eq!(actual.plan_hash, expected.plan_hash);
        assert_eq!(
            serde_json::to_value(&actual.candidates).unwrap(),
            serde_json::to_value(&expected.candidates).unwrap()
        );
        assert_eq!(actual.progress.core_steps, 0);
        assert_eq!(store.stats().core_steps, 52);
        assert_eq!(store.stats().builds, 1);
        assert_eq!(store.stats().source_validations, 1);
        assert_eq!(actual.progress.assessments, expected.progress.assessments);
        assert!(actual.peak_working_bytes <= limits.max_working_bytes);
    }
}

#[test]
fn native_gap_is_after_ready_and_stays_unavailable_on_real_resumption() {
    let mut input = fixtures::input();
    input.instruments[0]
        .bars
        .retain(|b| b.open_time_unix != 2880);
    let mut store = store();
    record_all(
        &mut store,
        &input,
        &fixtures::params().core_params().unwrap(),
        &CancelToken::new(),
    )
    .unwrap();
    let entry = tape(store.entry.as_ref().unwrap());
    let reader = entry.seal.open(&entry.bytes).unwrap();
    let query = ResistanceFeatureQuery {
        approach_distance_pct: "100".parse().unwrap(),
        require_divergence: false,
    };
    let before = reader.record(47).unwrap();
    let before = before.assess(query).unwrap();
    assert_eq!(before.readiness(), &ResistanceReadiness::Ready);
    assert!(before.score().is_some());
    for index in 48..52 {
        let row = reader.record(index).unwrap();
        let assessment = row.assess(query).unwrap();
        assert_eq!(assessment.as_of(), (index as i64 + 1) * 60);
        assert_eq!(
            assessment.readiness(),
            &ResistanceReadiness::HistoricalGap { from_at: 2880 }
        );
        assert_eq!(assessment.close().is_some(), index != 48);
        assert_eq!(assessment.score(), None);
    }
    let plan = fixtures::plan();
    let options = options();
    let hash = scope_hash(&input, &plan, &options);
    let mut batch_store = super::tests::store();
    let candidates = fixtures::candidates();
    let actual = batch(
        &input,
        &plan,
        &candidates,
        &options,
        &Default::default(),
        &hash,
        &mut batch_store,
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    let cold = evaluate_resistance_batch(
        &input,
        &plan,
        &candidates,
        &options,
        &Default::default(),
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(actual.candidates).unwrap(),
        serde_json::to_value(cold.candidates).unwrap()
    );
}

#[test]
fn native_binding_tail_limits_query_corruption_and_truncation_are_rejected() {
    let input = fixtures::input();
    let params = fixtures::params().core_params().unwrap();
    let mut store = store();
    record_all(&mut store, &input, &params, &CancelToken::new()).unwrap();
    let sources = store.sources.as_ref().unwrap();
    let identity = &sources.identities[0];
    let entry = tape(store.entry.as_ref().unwrap());
    let limits = ResistanceBatchLimits::default().core;
    let queries = queries(&fixtures::plan(), 256).unwrap();
    entry
        .seal
        .validate_for(sources.context, identity, &params, limits, 3120, &queries)
        .unwrap();
    assert!(
        entry
            .seal
            .validate_for([0; 32], identity, &params, limits, 3120, &queries)
            .is_err()
    );
    let mut id = identity.clone();
    id.snapshot.push('x');
    assert!(
        entry
            .seal
            .validate_for(sources.context, &id, &params, limits, 3120, &queries)
            .is_err()
    );
    assert!(
        entry
            .seal
            .validate_for(sources.context, identity, &params, limits, 3060, &queries)
            .is_err()
    );
    let mut changed_limits = limits;
    changed_limits.max_evidence_items -= 1;
    assert!(
        entry
            .seal
            .validate_for(
                sources.context,
                identity,
                &params,
                changed_limits,
                3120,
                &queries
            )
            .is_err()
    );
    let mut changed_params = params.clone();
    changed_params.pivot_confirmation_minutes += 1;
    assert!(
        entry
            .seal
            .validate_for(
                sources.context,
                identity,
                &changed_params,
                limits,
                3120,
                &queries
            )
            .is_err()
    );
    let unknown = ResistanceFeatureQuery {
        approach_distance_pct: "2".parse().unwrap(),
        require_divergence: false,
    };
    assert!(
        entry
            .seal
            .validate_for(sources.context, identity, &params, limits, 3120, &[unknown])
            .is_err()
    );
    assert!(
        entry
            .seal
            .open(&entry.bytes)
            .unwrap()
            .record(0)
            .unwrap()
            .assess(unknown)
            .is_err()
    );
    let entry = store.entry.as_mut().unwrap();
    entry.bytes[0] ^= 1;
    assert!(entry.segments[0].seal.open(&entry.bytes).is_err());
    entry.bytes[0] ^= 1;
    entry.bytes.pop();
    assert!(entry.segments[0].seal.open(&entry.bytes).is_err());
    assert_eq!(store.stats().core_steps, 52);
}

#[test]
fn operation_options_bootstrap_and_source_rebinding_fail_closed() {
    let input = fixtures::input();
    let plan = fixtures::plan();
    let options = options();
    let limits = ResistanceBatchLimits::default();
    let cancel = CancelToken::new();
    let mut store = store();
    record_all(
        &mut store,
        &input,
        &fixtures::params().core_params().unwrap(),
        &cancel,
    )
    .unwrap();
    for changed in [
        ResistanceBatchOptions {
            to_unix: 3181,
            ..options.clone()
        },
        ResistanceBatchOptions {
            bootstrap: ResistanceBootstrap::IndependentReplay {
                emission_floor: 2820,
            },
            ..options.clone()
        },
    ] {
        let hash = scope_hash(&input, &plan, &changed);
        assert!(
            store
                .sources(
                    &input,
                    Scope {
                        input: &input,
                        hash: &hash,
                        options: &changed,
                    },
                    &limits,
                    &cancel
                )
                .is_err()
        );
    }
    let mut changed = fixtures::input();
    changed.instruments[0].source.read_revision.push('0');
    let hash = scope_hash(&changed, &plan, &options);
    assert!(
        store
            .sources(
                &changed,
                Scope {
                    input: &changed,
                    hash: &hash,
                    options: &options,
                },
                &limits,
                &cancel
            )
            .is_err()
    );
    let hash = scope_hash(&input, &plan, &options);
    let mut changed_limits = limits;
    changed_limits.core.max_evidence_items -= 1;
    assert!(
        store
            .sources(
                &input,
                Scope {
                    input: &input,
                    hash: &hash,
                    options: &options,
                },
                &changed_limits,
                &cancel
            )
            .is_err()
    );
    assert!(
        store
            .sources(
                &changed,
                Scope {
                    input: &input,
                    hash: &hash,
                    options: &options,
                },
                &limits,
                &cancel
            )
            .is_err()
    );
    assert_eq!(store.stats().builds, 1);
}

#[test]
fn allocation_query_and_working_budgets_fail_before_core_steps() {
    let input = fixtures::input();
    let plan = fixtures::plan();
    let candidates = fixtures::candidates();
    let options = options();
    let hash = scope_hash(&input, &plan, &options);
    for quota in [
        ResistanceCompactStoreLimits {
            max_retained_bytes: 20 * 1024,
            max_queries: 256,
        },
        ResistanceCompactStoreLimits {
            max_queries: 1,
            ..Default::default()
        },
    ] {
        let mut store = ResistanceCompactStudyStore::new(quota).unwrap();
        assert!(
            batch(
                &input,
                &plan,
                &candidates[..1],
                &options,
                &Default::default(),
                &hash,
                &mut store,
                &CancelToken::new(),
                |_| {}
            )
            .is_err()
        );
        assert_eq!(store.stats().core_steps, 0);
        assert!(store.entry.is_none());
    }
    let mut store = store();
    let limits = ResistanceBatchLimits {
        max_working_bytes: 8 * 1024 * 1024,
        ..Default::default()
    };
    assert!(
        batch(
            &input,
            &plan,
            &candidates[..1],
            &options,
            &limits,
            &hash,
            &mut store,
            &CancelToken::new(),
            |_| {}
        )
        .is_err()
    );
    assert!(store.sources.is_none());
    assert_eq!(store.stats().core_steps, 0);
}

#[test]
fn incomplete_failed_and_cancelled_recordings_never_publish() {
    let input = fixtures::input();
    let params = fixtures::params().core_params().unwrap();
    let plan = fixtures::plan();
    let options = options();
    let hash = scope_hash(&input, &plan, &options);
    let limits = ResistanceBatchLimits::default();
    for mode in 0..3 {
        let cancel = CancelToken::new();
        let mut store = store();
        store
            .sources(
                &input,
                Scope {
                    input: &input,
                    hash: &hash,
                    options: &options,
                },
                &limits,
                &cancel,
            )
            .unwrap();
        let identity = store.identities().remove(0);
        let queries = queries(&plan, 256).unwrap();
        let mut frames = store
            .frames(&identity, &params, 3120, limits.core, &queries, &cancel)
            .unwrap();
        if mode > 0 {
            let row = frames
                .next(0, Some(hlc(&input.instruments[0].bars[0]).unwrap()))
                .unwrap();
            frames.capture(&row).unwrap();
            if mode == 1 {
                assert!(frames.capture(&row).is_err());
            } else {
                cancel.cancel();
            }
        }
        assert!(frames.finish(&cancel).is_err());
        assert!(store.entry.is_none());
        assert_eq!(store.stats().builds, 0);
        store.close();
        assert_eq!(store.stats().retained_bytes, 0);
    }
}

#[test]
fn cancellation_mid_build_and_after_complete_rows_prevents_publication() {
    let input = fixtures::input();
    let plan = fixtures::plan();
    let options = options();
    let candidates = fixtures::candidates();
    let hash = scope_hash(&input, &plan, &options);
    for stop in [3, 52] {
        let mut store = store();
        let cancel = CancelToken::new();
        let result = batch(
            &input,
            &plan,
            &candidates[..1],
            &options,
            &Default::default(),
            &hash,
            &mut store,
            &cancel,
            |p| {
                if p.core_steps == stop {
                    cancel.cancel();
                }
            },
        );
        assert!(matches!(
            result,
            Err(ResistanceEvaluationError::Cancelled { .. })
        ));
        assert_eq!(store.stats().core_steps, stop);
        assert!(store.entry.is_none());
        assert_eq!(store.stats().builds, 0);
    }
}

#[test]
fn sequential_groups_evict_previous_tape_and_release_all_owned_state() {
    let input = fixtures::input();
    let cancel = CancelToken::new();
    let mut store = store();
    let mut params = fixtures::params().core_params().unwrap();
    for confirmation in [1, 2, 1] {
        params.pivot_confirmation_minutes = confirmation;
        record_all(&mut store, &input, &params, &cancel).unwrap();
        assert!(store.stats().retained_bytes <= store.limits.max_retained_bytes);
    }
    assert_eq!(store.stats().builds, 3);
    assert_eq!(store.stats().evictions, 2);
    assert_eq!(store.stats().core_steps, 156);
    store.close();
    assert_eq!(store.stats().retained_bytes, 0);
    assert!(store.entry.is_none() && store.sources.is_none());
}
