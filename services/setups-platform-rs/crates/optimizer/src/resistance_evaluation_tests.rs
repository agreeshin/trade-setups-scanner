use super::*;
use crate::{ResistanceInputBar, ResistanceInstrumentInput, StudyInstrument};
use serde_json::json;
use setups_detector::ResistanceShortDetector;

pub(super) fn params() -> ResistanceShortParams {
    serde_json::from_value(json!({"approachDistancePct":100,"minScore":2,"cooldownMinutes":5,
        "requireDivergence":true,"pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
        "imbalance":{"timeframes":["15m"],"minWidthPercent":10000},"divergenceTimeframes":["1m","1h"],
        "divergence":{"length":3,"leftBars":1,"rightBars":1,"maxLag":0,"minMultiplicity":1}})).unwrap()
}
pub(super) fn plan() -> ResistanceBatchPlan {
    ResistanceBatchPlan {
        base: params(),
        search: serde_json::from_value(json!({
            "requireDivergence":[false,true],"approachDistancePct":[1,3,100],"minScore":[1,2,3],
            "cooldownMinutes":[0,5],"divergence.length":[3,7],"pivot.rightMinutes":[1,2]
        }))
        .unwrap(),
    }
}
fn bar(minute: i64, h: i64, l: i64, c: i64) -> ResistanceInputBar {
    ResistanceInputBar {
        open_time_unix: minute * 60,
        high: h.to_string(),
        low: l.to_string(),
        close: c.to_string(),
    }
}
pub(super) fn input() -> ResistanceStudyInput {
    let mut bars: Vec<_> = (0..45)
        .map(|i| {
            if i == 1 {
                bar(i, 200, 1, 100)
            } else {
                bar(i, 100, 100, 100)
            }
        })
        .collect();
    for (i, (c, h)) in [
        (99, 99),
        (101, 101),
        (103, 103),
        (106, 106),
        (108, 108),
        (107, 107),
        (107, 109),
    ]
    .into_iter()
    .enumerate()
    {
        bars.push(bar(45 + i as i64, h, c, c));
    }
    ResistanceStudyInput {
        snapshot_hash: "frozen-original-exact-hlc".into(),
        captured_at: "2026-12-04T00:00:00Z".into(),
        instruments: vec![ResistanceInstrumentInput {
            source: ResistanceSourceDescriptor {
                instrument: StudyInstrument {
                    exchange: "venue".into(),
                    category: "linear".into(),
                    symbol: "TEST".into(),
                },
                instrument_id: 7,
                source: "canonical-1m".into(),
                canonical_start_unix: 0,
                through_unix: bars.len() as i64 * 60,
                observation_cutoff: bars.len() as i64 * 60,
                read_epoch: "epoch-1".into(),
                read_revision: "3".into(),
            },
            bars,
            candles: Vec::new(),
        }],
    }
}
pub(super) fn options(bootstrap: ResistanceBootstrap) -> ResistanceBatchOptions {
    ResistanceBatchOptions {
        run_id: "research/run/full-id".into(),
        from_unix: 2820,
        to_unix: 3121,
        bootstrap,
    }
}
pub(super) fn candidates() -> Vec<ResistanceBatchCandidate> {
    let mut candidates = Vec::new();
    for gate in [false, true] {
        for distance in ["1", "3", "100"] {
            for min_score in [1, 2, 3] {
                for cooldown in [0, 5] {
                    let mut p = params();
                    p.require_divergence = gate;
                    p.approach_distance_pct = distance.parse().unwrap();
                    p.min_score = min_score;
                    p.cooldown_minutes = cooldown;
                    if !gate {
                        p.divergence.length = 7;
                    }
                    candidates.push(ResistanceBatchCandidate {
                        id: format!("full/candidate/{gate}/{distance}/{min_score}/{cooldown}"),
                        params: p,
                    });
                }
            }
        }
    }
    candidates
}
fn evaluate(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
) -> ResistanceBatchResult {
    evaluate_resistance_batch(
        input,
        plan,
        candidates,
        options,
        &ResistanceBatchLimits::default(),
        &CancelToken::new(),
        |_| {},
    )
    .unwrap()
}

#[test]
fn manual_bitmap_eight_matches_serial_and_respects_wave_budget() {
    let mut input = input();
    for i in 1..8 {
        let mut row = input.instruments[0].clone();
        row.source.instrument_id += i;
        row.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(row);
    }
    let opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 });
    let limits = ResistanceBatchLimits::default();
    let run = |threads: usize, mib: usize, ceiling: usize, expected| {
        let mut store = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
        let demand = store.reader_demand(&input, &opts, &ResistanceBatchLimits {
            max_working_bytes: 512 << 20, ..limits
        });
        assert_eq!(demand, 8);
        let token = std::sync::Arc::new(());
        store.set_reader_budget(threads.min(2), (mib.min(256)) << 20);
        if threads > 2 {
            let guard = token.clone();
            store.set_extra_readers(demand, ceiling << 20, move |extra, bytes| {
                assert_eq!(std::sync::Arc::strong_count(&guard), 2);
                if bytes == 0 { assert_eq!(extra, 2); }
                (extra + 2 <= threads && bytes <= mib.saturating_sub(256) << 20)
                    .then(|| Box::new(guard.clone()) as Box<dyn Send>)
            });
        }
        let mut account = OutputBudgetAccounting::default();
        let signals = ManualSignals::new(&input, &opts, limits.max_output_bytes, &mut account).unwrap();
        let result = evaluate_resistance_batch_with_output_budget_impl(
            &input, &plan(), &candidates()[13..14], &opts, &limits, &CancelToken::new(),
            Some(ResistanceBatchStorage::Archived(&mut store)), SetupReservation::Bitmap(&signals),
            Some(&mut account), &mut |_| {},
        ).unwrap();
        assert_eq!(store.stats().widest_wave, expected);
        assert_eq!(std::sync::Arc::strong_count(&token), if threads > 2 { 2 } else { 1 });
        assert!(result.peak_working_bytes <= mib << 20);
        let indices: Vec<_> = (0..8).map(|i| signals.indices(i).collect::<Vec<_>>()).collect();
        assert!(result.progress.setups > 0);
        store.close().unwrap();
        (result.progress, indices, serde_json::to_vec(&result.candidates).unwrap())
    };
    let serial = run(1, 128, 128, 0);
    assert_eq!(run(4, 512, 512, 4), serial);
    assert_eq!(run(8, 256, 512, 4), serial);
    assert_eq!(run(3, 256, 512, 2), serial);
    assert_eq!(run(8, 128, 512, 2), serial);
    for (mib, width) in [(512, 8), (256, 4), (128, 2)] {
        assert_eq!(run(8, mib, mib, width), serial);
    }
}

#[test]
fn manual_archive_four_matches_serial_and_falls_back_to_pairs() {
    let mut input = input();
    for i in 1..4 {
        let mut row = input.instruments[0].clone();
        row.source.instrument_id += i;
        row.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(row);
    }
    let opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 });
    let limits = ResistanceBatchLimits::default();
    let run = |threads: usize, entries, stop, mib, grant: bool| {
        let limits = ResistanceBatchLimits { max_working_bytes: mib << 20, ..limits };
        let mut store = ResistanceOperationArchives::new(&std::env::temp_dir(),
            ResistanceOperationArchiveLimits { max_entries: entries, ..Default::default() }).unwrap();
        assert_eq!(store.reader_demand(&input, &opts, &limits), if mib == 128 { 2 } else { 4 });
        store.set_reader_threads(threads.min(2));
        let token = std::sync::Arc::new(());
        if threads == 4 {
            let guard = token.clone();
            store.set_extra_readers(4, limits.max_working_bytes, move |_, _| grant.then(|| Box::new(guard.clone()) as Box<dyn Send>));
        }
        let cancel = CancelToken::new();
        let mut reported = 0;
        let mut account = OutputBudgetAccounting::default();
        let result = evaluate_resistance_batch_with_output_budget_impl(
            &input, &plan(), &candidates()[12..13], &opts, &limits, &cancel,
            Some(ResistanceBatchStorage::Archived(&mut store)), SetupReservation::Manual,
            Some(&mut account), &mut |p| {
                reported = p.core_steps;
                if stop && reported == 40 {
                    assert_eq!(std::sync::Arc::strong_count(&token), if grant && entries == 4 && mib == 256 { 3 } else { 2 });
                    cancel.cancel();
                }
            });
        assert_eq!(std::sync::Arc::strong_count(&token), if threads == 4 { 2 } else { 1 });
        assert_eq!(reported, store.stats().core_steps);
        if stop {
            assert!(matches!(result, Err(ResistanceEvaluationError::Cancelled { core_steps }) if core_steps == reported));
            assert_eq!(store.stats().builds, if mib == 128 || !grant { 2 } else { entries as u64 });
            assert_eq!(store.resident_archives(), 0);
            assert_eq!(std::fs::read_dir(store.directory()).unwrap().count(), 0);
            return None;
        }
        let result = result.unwrap();
        assert!(result.peak_working_bytes <= limits.max_working_bytes);
        assert_eq!(account.emitted_setups, result.progress.setups);
        Some((result.progress, result.reserved_output_bytes, serde_json::to_vec(&result.candidates).unwrap()))
    };
    let serial = run(1usize, 4, false, 256usize, false);
    for (entries, mib, grant) in [(4, 256, true), (2, 256, true), (4, 128, true), (4, 256, false)] {
        assert_eq!(run(4, entries, false, mib, grant), serial);
        assert!(run(4, entries, true, mib, grant).is_none());
    }
}

#[test]
fn manual_archive_pair_matches_serial_replay() {
    let mut input = input();
    let mut other = input.instruments[0].clone();
    other.source.instrument_id += 1;
    other.source.instrument.symbol.push('2');
    input.instruments.push(other);
    let mut store = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
    let mut run = |threads| {
        store.set_reader_threads(threads);
        let mut updates = 0;
        let mut accounting = OutputBudgetAccounting::default();
        let result = evaluate_resistance_batch_with_output_budget_impl(
            &input, &plan(), &candidates()[12..13],
            &options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 }),
            &ResistanceBatchLimits::default(),
            &CancelToken::new(), Some(ResistanceBatchStorage::Archived(&mut store)),
            SetupReservation::Manual, Some(&mut accounting), &mut |_| updates += 1,
        ).unwrap();
        assert_eq!(accounting.emitted_setups, result.progress.setups);
        (result, updates)
    };
    let (built, build_updates) = run(2);
    assert_eq!(built.progress.core_steps, 104);
    let (serial, full) = run(1);
    assert!(build_updates < full);
    assert_eq!(built.reserved_output_bytes, serial.reserved_output_bytes);
    assert_eq!(serde_json::to_vec(&built.candidates).unwrap(), serde_json::to_vec(&serial.candidates).unwrap());
    let (pair, updates) = run(2);
    assert!(updates < full);
    assert_eq!(pair.progress, serial.progress);
    assert_eq!(pair.reserved_output_bytes, serial.reserved_output_bytes);
    assert_eq!(serde_json::to_vec(&pair.candidates).unwrap(), serde_json::to_vec(&serial.candidates).unwrap());
    assert_eq!(store.stats().hits, 4);
    let mut opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 });
    let demand = |input: &ResistanceStudyInput, opts: &ResistanceBatchOptions| {
        store.reader_demand(input, opts, &ResistanceBatchLimits::default())
    };
    assert_eq!(demand(&input, &opts), 2);
    opts.to_unix = 10_487 * 60 + 1;
    for data in &mut input.instruments {
        data.source.through_unix = opts.to_unix - 1;
    }
    assert_eq!(demand(&input, &opts), 2);
    input.instruments[1].source.through_unix = 0;
    input.instruments[0].source.through_unix = 4096 * 60;
    assert_eq!(demand(&input, &opts), 1);
    input.instruments[1].source.through_unix = 4096 * 60;
    assert_eq!(demand(&input, &opts), 2);
    store.close().unwrap();
}

#[test]
fn manual_packet_demand_checks_full_window_before_reserving_cpu() {
    let mut input = input();
    let mut opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 });
    opts.to_unix = opts.from_unix + 22_740 * 60;
    input.instruments[0].source.through_unix = opts.to_unix - 60;
    input.instruments.resize(848, input.instruments[0].clone());
    let store = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
    let mut limits = ResistanceBatchLimits::default();
    assert_eq!(store.reader_demand(&input, &opts, &limits), 2);
    limits.max_output_bytes = initial_output_bytes(848, 1) + size_of::<ResistanceShortSetup>();
    assert_eq!(store.reader_demand(&input, &opts, &limits), 2);
    limits.max_output_bytes -= 1;
    assert_eq!(store.reader_demand(&input, &opts, &limits), 1);
    store.close().unwrap();
}

#[test]
#[ignore = "full-window archive replay and output boundary probe"]
fn manual_full_window_asymmetric_signal_budget() {
    let mut input = input();
    let mut opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 });
    opts.to_unix = opts.from_unix + 22_740 * 60;
    let end = (opts.to_unix - 1) / 60;
    let data = &mut input.instruments[0];
    data.source.through_unix = end * 60;
    data.source.observation_cutoff = end * 60;
    let mut other = data.clone();
    other.source.instrument_id += 1;
    other.source.instrument.symbol.push('2');
    other.bars.truncate(47);
    data.bars.extend((52..end).map(|i| bar(i, 100, 100, 100)));
    input.instruments.push(other);
    let mut plan = plan();
    plan.search = serde_json::from_value(json!({"cooldownMinutes":[0,5,15]})).unwrap();
    plan.base.require_divergence = false;
    plan.base.min_score = 1;
    let mut store = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
    for cooldown in [0, 5, 15] {
        let mut params = plan.base.clone();
        params.cooldown_minutes = cooldown;
        let batch = [ResistanceBatchCandidate { id: "window".into(), params }];
        let mut run = |threads, max_output_bytes| {
            store.set_reader_threads(threads);
            let mut account = OutputBudgetAccounting::default();
            let result = evaluate_resistance_batch_with_output_budget_impl(
                &input, &plan, &batch, &opts,
                &ResistanceBatchLimits { max_output_bytes, ..Default::default() },
                &CancelToken::new(), Some(ResistanceBatchStorage::Archived(&mut store)),
                SetupReservation::Manual, Some(&mut account), &mut |_| {},
            );
            (result, account)
        };
        let (reference, account) = run(1, ResistanceBatchLimits::default().max_output_bytes);
        let reference = reference.unwrap();
        let rows = &reference.candidates[0].instruments;
        assert!(rows[0].setups.len() > rows[1].setups.len());
        let required = reference.reserved_output_bytes;
        assert_eq!(required, account.fixed_overhead_bytes + account.accepted_setup_heap_bytes
            + account.reserved_setup_slots * size_of::<ResistanceShortSetup>());
        eprintln!("cooldown={cooldown} counts={:?} fixed={} total={required}",
            rows.iter().map(|r| r.setups.len()).collect::<Vec<_>>(), account.fixed_overhead_bytes);
        let exact = run(2, required).0.unwrap();
        assert_eq!(exact.reserved_output_bytes, required);
        assert_eq!(exact.progress.core_steps, 0);
        assert_eq!(serde_json::to_vec(&reference.candidates).unwrap(), serde_json::to_vec(&exact.candidates).unwrap());
        let minimum = account.fixed_overhead_bytes + account.accepted_setup_heap_bytes
            + reference.progress.setups * size_of::<ResistanceShortSetup>();
        let (failed, diagnostics) = run(2, minimum - 1);
        assert!(matches!(failed, Err(ResistanceEvaluationError::ResourceLimit { resource: "output_bytes", .. })));
        assert!(diagnostics.failure.is_some());
        assert_eq!(store.stats().core_steps, 2 * end as u64);
    }
    store.close().unwrap();
}

#[test]
#[ignore = "release-only cold archive timing probe"]
fn manual_cold_wave_timing() {
    let mut input = input();
    let count = 22_740;
    let data = &mut input.instruments[0];
    data.bars.extend((52..count).map(|i| bar(i, 100, 100, 100)));
    data.source.through_unix = count * 60;
    data.source.observation_cutoff = count * 60;
    for i in 1..4 {
        let mut other = input.instruments[0].clone();
        other.source.instrument_id += i;
        other.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(other);
    }
    let plan = plan();
    let batch = candidates();
    for floor in [20_000, 47] {
        let mut opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: floor * 60 });
        opts.from_unix = floor * 60;
        opts.to_unix = count * 60 + 1;
        let mut reference: Option<(ResistanceBatchProgress, usize, Vec<u8>)> = None;
        let mut limits = ResistanceBatchLimits::default();
        for (threads, expected) in [(1, 0), (2, 2), (4, 4), (4, 4), (2, 2), (1, 0), (4, 2), (1, 0)] {
            if threads == 4 && expected == 2 {
                // Enough for every actual signal, but not four independent final blocks.
                limits.max_setups = reference.take().unwrap().0.setups;
            }
            let mut store = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
            store.set_reader_budget(threads, 256 << 20);
            let mut updates = 0;
            let start = std::time::Instant::now();
            let result = evaluate_resistance_batch_with_output_budget_impl(
                &input, &plan, &batch[13..14], &opts, &limits,
                &CancelToken::new(), Some(ResistanceBatchStorage::Archived(&mut store)),
                SetupReservation::Manual, None, &mut |_| updates += 1,
            ).unwrap();
            let elapsed = start.elapsed();
            assert_eq!(store.stats().core_steps, 4 * count as u64);
            assert_eq!(store.stats().builds, 4);
            assert_eq!(store.stats().hits, 0);
            assert_eq!(store.stats().widest_wave, expected);
            let first = result.candidates[0].instruments[1].setups[0].close_time_unix / 60;
            assert!((floor..floor + 60).contains(&first));
            eprintln!("floor={floor} first={first} threads={threads} wave={expected} cap={} elapsed={elapsed:?} updates={updates}", limits.max_setups);
            let value = (result.progress, result.reserved_output_bytes, serde_json::to_vec(&result.candidates).unwrap());
            if let Some(expected) = &reference {
                assert_eq!(&value, expected);
            } else {
                reference = Some(value);
            }
            store.close().unwrap();
        }
    }
}

#[test]
fn long_archive_pair_respects_cooldown_and_serial_output() {
    let mut input = input();
    let data = &mut input.instruments[0];
    data.bars.extend((52..5000).map(|i| bar(i, 100, 100, 100)));
    data.source.through_unix = 5000 * 60;
    data.source.observation_cutoff = data.source.through_unix;
    let mut other = data.clone();
    other.source.instrument_id += 1;
    other.source.instrument.symbol.push('2');
    input.instruments.push(other);
    let mut opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 });
    opts.to_unix = 5000 * 60 + 1;
    let run = |threads| {
        let mut store = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
        store.set_reader_threads(threads);
        let mut updates = 0;
        let result = evaluate_resistance_batch_with_output_budget_impl(
            &input, &plan(), &candidates()[13..14], &opts,
            &ResistanceBatchLimits::default(), &CancelToken::new(),
            Some(ResistanceBatchStorage::Archived(&mut store)), SetupReservation::Manual,
            None, &mut |_| updates += 1,
        ).unwrap();
        store.close().unwrap();
        (result, updates)
    };
    let (serial, full) = run(1);
    let (pair, updates) = run(2);
    assert!(updates < full);
    assert!(pair.progress.setups > 0);
    assert_eq!(pair.progress, serial.progress);
    assert_eq!(pair.reserved_output_bytes, serial.reserved_output_bytes);
    assert_eq!(serde_json::to_vec(&pair.candidates).unwrap(), serde_json::to_vec(&serial.candidates).unwrap());
}

#[test]
fn archive_wait_polls_control_until_cancel_or_worker_exit() {
    let cancel = CancelToken::new();
    let (worker, done) = std::sync::mpsc::sync_channel(0);
    let mut checks = 0;
    wait_for_archive_worker(done, &cancel, || {
        checks += 1;
        cancel.cancel();
    });
    assert_eq!(checks, 1);
    drop(worker);

    let (worker, done) = std::sync::mpsc::sync_channel(0);
    drop(worker);
    wait_for_archive_worker(done, &CancelToken::new(), || panic!("worker already exited"));
}

#[test]
fn manual_archive_pair_cancel_and_shared_step_limit() {
    let mut input = input();
    let mut other = input.instruments[0].clone();
    other.source.instrument_id += 1;
    other.source.instrument.symbol.push('2');
    input.instruments.push(other);
    let opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 });
    for (budget, stop) in [(104, true), (103, false)] {
        let mut store = ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap();
        assert_eq!(store.reader_demand(&input, &opts, &ResistanceBatchLimits::default()), 2);
        store.set_reader_threads(2);
        let cancel = CancelToken::new();
        let mut reported = 0;
        let error = evaluate_resistance_batch_with_archives(
            &input, &plan(), &candidates()[12..13], &opts,
            &ResistanceBatchLimits { max_core_steps: budget, ..Default::default() },
            &cancel, &mut store, |p| {
                reported = p.core_steps;
                if stop && p.core_steps == 40 { cancel.cancel(); }
            },
        ).unwrap_err();
        if stop {
            let actual = store.stats().core_steps;
            assert_eq!(reported, actual);
            assert!(matches!(error, ResistanceEvaluationError::Cancelled { core_steps } if core_steps == actual));
            assert_eq!(store.stats().builds, 2);
            assert_eq!(store.resident_archives(), 0);
            assert_eq!(std::fs::read_dir(store.directory()).unwrap().count(), 0);
        } else {
            assert!(matches!(error, ResistanceEvaluationError::ResourceLimit { resource: "core_steps", .. }));
            assert_eq!(store.stats().core_steps, budget);
            assert_eq!(store.resident_archives(), 1);
        }
        store.close().unwrap();
    }
}

#[test]
fn cold_parallel_visits_preserve_order_and_shared_caps() {
    let mut input = input();
    for i in 1..5 {
        let mut data = input.instruments[0].clone();
        data.source.instrument_id += i;
        data.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(data);
    }
    let plan = plan();
    let options = options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 });
    let candidates = candidates();
    let candidates = &candidates[12..13];
    let mut limits = ResistanceBatchLimits::default();
    limits.max_working_bytes = 256 << 20;
    let cancel = CancelToken::new();
    let serial = evaluate_resistance_batch(&input, &plan, candidates, &options, &limits, &cancel, |_| {}).unwrap();
    let mut updates = 0;
    let parallel = evaluate_resistance_batch_parallel(&input, &plan, candidates, &options, &limits,
        &cancel, 2, |_| updates += 1).unwrap();
    assert!(updates < serial.progress.core_steps as usize);
    assert!(serial.progress.setups > 0);
    assert_eq!(serial.progress, parallel.progress);
    assert_eq!(serial.reserved_output_bytes, parallel.reserved_output_bytes);
    assert_eq!(serde_json::to_vec(&serial.candidates).unwrap(), serde_json::to_vec(&parallel.candidates).unwrap());
    assert!(parallel.peak_working_bytes <= limits.max_working_bytes);
    limits.max_output_bytes = serial.reserved_output_bytes;
    let mut bounded_updates = 0;
    let bounded = evaluate_resistance_batch_parallel(&input, &plan, candidates, &options, &limits,
        &cancel, 2, |_| bounded_updates += 1).unwrap();
    assert!(bounded_updates > updates);
    assert_eq!(bounded.reserved_output_bytes, serial.reserved_output_bytes);
    assert_eq!(bounded.progress, serial.progress);
    limits.max_output_bytes -= 1;
    assert!(evaluate_resistance_batch_parallel(&input, &plan, candidates, &options, &limits, &cancel, 2, |_| {}).is_err());
    limits.max_output_bytes = ResistanceBatchLimits::default().max_output_bytes;
    limits.max_core_steps = serial.progress.core_steps - 1;
    assert!(evaluate_resistance_batch_parallel(&input, &plan, candidates, &options, &limits, &cancel, 2, |_| {}).is_err());
}

#[test]
fn manual_setup_reservation_accounts_actual_capacity_and_shrinks_at_byte_boundary() {
    let input = input();
    let plan = plan();
    let mut params = plan.base.clone();
    params.require_divergence = false;
    params.min_score = 1;
    params.cooldown_minutes = 0;
    let candidates = [ResistanceBatchCandidate {
        id: "manual-slots".into(),
        params,
    }];
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let limits = ResistanceBatchLimits::default();
    assert_eq!(limits.max_output_bytes, 16 * 1024 * 1024);
    let standard = evaluate(&input, &plan, &candidates, &options);
    let mut accounting = OutputBudgetAccounting::default();
    let manual = evaluate_resistance_batch_with_output_budget_impl(
        &input,
        &plan,
        &candidates,
        &options,
        &limits,
        &CancelToken::new(),
        None,
        SetupReservation::Manual,
        Some(&mut accounting),
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&manual.candidates).unwrap(),
        serde_json::to_value(&standard.candidates).unwrap()
    );
    assert_eq!(manual.progress, standard.progress);
    assert_eq!(manual.plan_hash, standard.plan_hash);
    let setups = &manual.candidates[0].instruments[0].setups;
    assert!(setups.len() > 4 && setups.len() < 64);
    assert_eq!(standard.candidates[0].instruments[0].setups.capacity(), 64);
    assert_eq!(setups.capacity(), setups.len().div_ceil(4) * 4);
    assert_eq!(accounting.reserved_setup_slots, setups.capacity());
    assert_eq!(
        accounting.accepted_setup_heap_bytes,
        setups.iter().map(setup_heap).sum::<usize>()
    );
    assert_eq!(
        manual.reserved_output_bytes,
        accounting.fixed_overhead_bytes
            + setups.capacity() * size_of::<ResistanceShortSetup>()
            + accounting.accepted_setup_heap_bytes
    );
    assert!(manual.reserved_output_bytes < standard.reserved_output_bytes);

    let mut one = options;
    one.to_unix = setups[0].close_time_unix + 1;
    let reference = evaluate(&input, &plan, &candidates, &one);
    let setup = &reference.candidates[0].instruments[0].setups;
    assert_eq!(setup.len(), 1);
    let slot_bytes = size_of::<ResistanceShortSetup>();
    let heap = setup_heap(&setup[0]);
    let fixed = reference.reserved_output_bytes - setup.capacity() * slot_bytes - heap;
    for slots in 1..=3 {
        let limits = ResistanceBatchLimits {
            max_output_bytes: fixed + slots * slot_bytes + heap,
            ..limits
        };
        let mut accounting = OutputBudgetAccounting::default();
        let actual = evaluate_resistance_batch_with_output_budget_impl(
            &input,
            &plan,
            &candidates,
            &one,
            &limits,
            &CancelToken::new(),
            None,
            SetupReservation::Manual,
            Some(&mut accounting),
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(actual.candidates[0].instruments[0].setups.capacity(), slots);
        assert_eq!(actual.reserved_output_bytes, limits.max_output_bytes);
        assert_eq!(accounting.reserved_setup_slots, slots);
        assert_eq!(accounting.accepted_setup_heap_bytes, heap);
        assert_eq!(
            serde_json::to_value(&actual.candidates).unwrap(),
            serde_json::to_value(&reference.candidates).unwrap()
        );
    }
    for (stage, limit) in [
        ("output_bytes_slots", fixed + slot_bytes - 1),
        ("output_bytes_heap", fixed + slot_bytes + heap - 1),
    ] {
        let limits = ResistanceBatchLimits {
            max_output_bytes: limit,
            ..limits
        };
        let mut accounting = OutputBudgetAccounting::default();
        let error = evaluate_resistance_batch_with_output_budget_impl(
            &input,
            &plan,
            &candidates,
            &one,
            &limits,
            &CancelToken::new(),
            None,
            SetupReservation::Manual,
            Some(&mut accounting),
            &mut |_| {},
        )
        .unwrap_err();
        let failure = accounting.failure.unwrap();
        assert_eq!(failure.stage, stage);
        assert_eq!(
            failure.accepted_prefix_budget_bytes + failure.pending_failed_charge_bytes,
            failure.requested as usize
        );
        assert!(failure.requested > failure.limit);
        assert!(matches!(error, ResistanceEvaluationError::ResourceLimit {
            resource: "output_bytes", requested, limit
        } if requested == failure.requested && limit == failure.limit));
    }
}

#[test]
fn grouped_matches_standalone_exact_setups_ids_decisions_cursors_and_both_bootstraps() {
    let input = input();
    let plan = plan();
    let candidates = candidates();
    for bootstrap in [
        ResistanceBootstrap::IndependentReplay {
            emission_floor: 2820,
        },
        ResistanceBootstrap::CausalWarmup {
            emission_floor: 2820,
        },
    ] {
        let options = options(bootstrap);
        let actual = evaluate(&input, &plan, &candidates, &options);
        assert_eq!(actual.group_count, 1);
        assert_eq!(actual.progress.core_steps, 52);
        assert_eq!(actual.progress.assessments, 52 * 6);
        assert!(actual.peak_working_bytes <= ResistanceBatchLimits::default().max_working_bytes);
        assert!(actual.reserved_output_bytes <= ResistanceBatchLimits::default().max_output_bytes);
        let mut standalone_steps = 0;
        let mut true_emitted = false;
        let mut false_emitted = false;
        for (result, candidate) in actual.candidates.iter().zip(&candidates) {
            assert_eq!(result.id, candidate.id);
            assert_eq!(result.params, candidate.params);
            let report = &result.instruments[0];
            let data = &input.instruments[0];
            let mut detector = ResistanceShortDetector::new(
                report.identity.clone(),
                candidate.params.clone(),
                bootstrap,
                ResistanceLimits::default(),
            )
            .unwrap();
            let mut expected = Vec::new();
            let mut decisions = ResistanceDecisionCounts::default();
            for bar in &data.bars {
                let pushed = detector
                    .push(
                        bar.open_time_unix,
                        Some(hlc(bar).unwrap()),
                        data.source.observation_cutoff,
                    )
                    .unwrap();
                standalone_steps += 1;
                decisions.record(pushed.decision);
                if let Some(setup) = pushed.setup.filter(|s| {
                    s.close_time_unix >= options.from_unix && s.close_time_unix < options.to_unix
                }) {
                    expected.push(setup);
                }
            }
            assert_eq!(report.setups, expected);
            assert_eq!(report.decisions, decisions);
            assert_eq!(report.last_signal_at, detector.last_signal_at());
            assert_eq!(report.next_open_at, detector.next_open_at());
            let analytics: Vec<_> = report.analytics_setups().collect();
            assert_eq!(analytics.len(), report.setups.len());
            for (event, setup) in analytics.iter().zip(&report.setups) {
                assert_eq!(event.close_price, setup.close_price.to_string());
                assert_eq!(event.symbol, "TEST");
                assert_eq!(event.close_time_unix, setup.close_time_unix);
            }
            if !expected.is_empty() {
                if candidate.params.require_divergence {
                    true_emitted = true;
                } else {
                    false_emitted = true;
                }
            }
        }
        assert!(true_emitted && false_emitted);
        assert_eq!(
            standalone_steps,
            actual.progress.core_steps * candidates.len() as u64
        );
        assert_eq!(
            actual.progress.setups,
            actual
                .candidates
                .iter()
                .map(|r| r.instruments[0].setups.len())
                .sum::<usize>()
        );
    }
}

#[test]
fn envelope_and_true_capability_come_from_plan_not_only_current_false_batch() {
    let mut plan = plan();
    plan.base.approach_distance_pct = "1".parse().unwrap();
    plan.base.require_divergence = false;
    let mut p = plan.base.clone();
    p.divergence.length = 7;
    let batch = vec![ResistanceBatchCandidate {
        id: "inactive/config/full/id".into(),
        params: p,
    }];
    let groups = groups(&plan, &batch, &ResistanceBatchLimits::default()).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0].params.approach_distance_pct,
        "100".parse().unwrap()
    );
    assert!(groups[0].params.require_divergence);
    assert_eq!(groups[0].params.divergence, plan.base.divergence);
    assert_eq!(batch[0].params.divergence.length, 7);
}

#[test]
fn exact_active_configs_split_groups_but_threshold_cooldown_and_inactive_divergence_do_not() {
    let input = input();
    let plan = plan();
    let mut candidates = candidates();
    let mut other = candidates
        .iter()
        .find(|c| c.params.require_divergence)
        .unwrap()
        .clone();
    other.id = "another/exact/pivot-config".into();
    other.params.pivot.right_minutes = 2;
    candidates.push(other);
    let result = evaluate(
        &input,
        &plan,
        &candidates,
        &options(ResistanceBootstrap::CausalWarmup {
            emission_floor: 2820,
        }),
    );
    assert_eq!(result.group_count, 2);
    assert_eq!(result.progress.core_steps, 104);
    let mut limits = ResistanceBatchLimits::default();
    limits.max_groups = 1;
    assert!(matches!(
        evaluate_resistance_batch(
            &input,
            &plan,
            &candidates,
            &options(ResistanceBootstrap::CausalWarmup {
                emission_floor: 2820
            }),
            &limits,
            &CancelToken::new(),
            |_| {}
        ),
        Err(ResistanceEvaluationError::ResourceLimit {
            resource: "groups",
            ..
        })
    ));
}

#[test]
fn historical_hole_is_a_real_missing_step_and_stays_unavailable_with_no_recent_tail_reset() {
    let mut input = input();
    input.instruments[0]
        .bars
        .retain(|b| b.open_time_unix != 46 * 60);
    let plan = plan();
    let batch = candidates();
    let options = options(ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    });
    let result = evaluate(&input, &plan, &batch, &options);
    assert_eq!(result.progress.core_steps, 52);
    for (candidate, report) in batch.iter().zip(&result.candidates) {
        let report = &report.instruments[0];
        assert_eq!(report.historical_gap_from, Some(46 * 60));
        assert!(report.unavailable_export_minutes > 0);
        assert!(report.setups.iter().all(|s| s.close_time_unix <= 46 * 60));
        let mut single = ResistanceShortDetector::new(
            report.identity.clone(),
            candidate.params.clone(),
            options.bootstrap,
            ResistanceLimits::default(),
        )
        .unwrap();
        let mut expected = Vec::new();
        let mut counts = ResistanceDecisionCounts::default();
        for minute in 0..52 {
            let value = input.instruments[0]
                .bars
                .iter()
                .find(|b| b.open_time_unix == minute * 60)
                .map(|b| hlc(b).unwrap());
            let pushed = single
                .push(
                    minute * 60,
                    value,
                    input.instruments[0].source.observation_cutoff,
                )
                .unwrap();
            counts.record(pushed.decision);
            if let Some(setup) = pushed
                .setup
                .filter(|s| s.close_time_unix >= options.from_unix)
            {
                expected.push(setup);
            }
        }
        assert_eq!(report.setups, expected);
        assert_eq!(report.decisions, counts);
    }
}

#[test]
fn signal_close_bounds_are_half_open_and_future_frozen_prefix_is_not_stepped() {
    let input = input();
    let mut options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    options.from_unix = 2821;
    options.to_unix = 3000;
    let result = evaluate(&input, &plan(), &candidates(), &options);
    assert_eq!(result.progress.core_steps, 49);
    for candidate in result.candidates {
        let report = &candidate.instruments[0];
        assert_eq!(report.export_minutes, 2);
        assert_eq!(report.next_open_at, 2940);
        assert!(
            report
                .setups
                .iter()
                .all(|s| s.close_time_unix >= 2821 && s.close_time_unix < 3000)
        );
    }
}

#[test]
fn short_frozen_prefix_cannot_claim_export_coverage_even_with_a_later_observation_cutoff() {
    let mut input = input();
    let plan = plan();
    let batch = candidates();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    input.instruments[0].source.through_unix = 48 * 60;
    input.instruments[0]
        .bars
        .retain(|b| b.open_time_unix + 60 <= 48 * 60);
    assert_eq!(input.instruments[0].source.observation_cutoff, 52 * 60);
    let mut stepped = false;
    assert!(
        matches!(evaluate_resistance_batch(&input,&plan,&batch,&options,&ResistanceBatchLimits::default(),&CancelToken::new(),|_|stepped=true),
        Err(ResistanceEvaluationError::InvalidInput(message)) if message.contains("last signal close"))
    );
    assert!(!stepped);
}

#[test]
fn fractional_exclusive_bound_needs_only_actual_eligible_closes_and_known_later_origin_is_empty() {
    let mut input = input();
    let plan = plan();
    let batch = candidates();
    let mut options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    options.from_unix = 2821;
    options.to_unix = 3000;
    input.instruments[0].source.through_unix = 2940;
    input.instruments[0].source.observation_cutoff = 2940;
    input.instruments[0]
        .bars
        .retain(|b| b.open_time_unix + 60 <= 2940);
    let result = evaluate(&input, &plan, &batch, &options);
    assert_eq!(result.progress.core_steps, 49);
    assert_eq!(result.candidates[0].instruments[0].export_minutes, 2);
    options.to_unix = 3001;
    assert!(matches!(
        evaluate_resistance_batch(
            &input,
            &plan,
            &batch,
            &options,
            &ResistanceBatchLimits::default(),
            &CancelToken::new(),
            |_| {}
        ),
        Err(ResistanceEvaluationError::InvalidInput(_))
    ));
    input.instruments[0].source.canonical_start_unix = 3600;
    input.instruments[0].source.through_unix = 0;
    input.instruments[0].source.observation_cutoff = 0;
    input.instruments[0].bars.clear();
    let empty = evaluate(&input, &plan, &batch, &options);
    assert_eq!(empty.progress.core_steps, 0);
    assert_eq!(empty.progress.setups, 0);
    assert!(
        empty
            .candidates
            .iter()
            .all(|c| c.instruments[0].export_minutes == 0 && c.instruments[0].next_open_at == 3600)
    );
}

#[test]
fn full_source_and_candidate_identities_are_bound_even_with_same_symbol_close_and_snapshot_seed() {
    let input = input();
    let plan = plan();
    let batch = candidates();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let original = evaluate(&input, &plan, &batch, &options);
    let source = &original.candidates[0].instruments[0].identity.source;
    for field in [
        "category",
        "instrument_id",
        "epoch",
        "revision",
        "cutoff",
        "high",
    ] {
        let mut changed = input.clone();
        let data = &mut changed.instruments[0];
        match field {
            "category" => data.source.instrument.category = "spot".into(),
            "instrument_id" => data.source.instrument_id += 1,
            "epoch" => data.source.read_epoch.push('2'),
            "revision" => data.source.read_revision = "4".into(),
            "cutoff" => data.source.observation_cutoff += 60,
            _ => data.bars[0].high = "100.00000001".into(),
        }
        let changed = evaluate(&changed, &plan, &batch, &options);
        assert_ne!(
            source.snapshot,
            changed.candidates[0].instruments[0]
                .identity
                .source
                .snapshot,
            "{field}"
        );
    }
    let mut batch = batch;
    batch[0].id.push_str("/another-full-candidate-id");
    let changed = evaluate(&input, &plan, &batch, &options);
    assert_eq!(
        original.candidates[0].instruments[0].identity.source,
        changed.candidates[0].instruments[0].identity.source
    );
    assert_ne!(
        original.candidates[0].instruments[0].identity.consumer,
        changed.candidates[0].instruments[0].identity.consumer
    );
}

#[test]
fn fixed_precision_never_rounds_and_analytics_f64_is_not_a_detector_source() {
    let mut input = input();
    let plan = plan();
    let batch = candidates();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    input.instruments[0].bars[0].high = "100.000000001".into();
    assert!(matches!(
        evaluate_resistance_batch(
            &input,
            &plan,
            &batch,
            &options,
            &ResistanceBatchLimits::default(),
            &CancelToken::new(),
            |_| {}
        ),
        Err(ResistanceEvaluationError::InvalidInput(_))
    ));
    input.instruments[0].bars[0].high = "100.000000000".into();
    let exact = evaluate(&input, &plan, &batch, &options);
    input.instruments[0]
        .candles
        .push(setups_analytics::OhlcCandle {
            open_time_unix: 0,
            open: 900.0,
            high: 999.0,
            low: 800.0,
            close: 901.0,
        });
    let independent = evaluate(&input, &plan, &batch, &options);
    assert_eq!(
        exact.candidates[0].instruments[0].setups,
        independent.candidates[0].instruments[0].setups
    );
    input.instruments[0].bars[0].open_time_unix = 60;
    assert!(
        evaluate_resistance_batch(
            &input,
            &plan,
            &batch,
            &options,
            &ResistanceBatchLimits::default(),
            &CancelToken::new(),
            |_| {}
        )
        .is_err()
    );
}

#[test]
fn cancellation_is_explicit_before_and_during_work_with_no_partial_success_or_retained_run() {
    let input = input();
    let plan = plan();
    let batch = candidates();
    let options = options(ResistanceBootstrap::CausalWarmup {
        emission_floor: 2820,
    });
    let cancel = CancelToken::new();
    cancel.cancel();
    assert!(matches!(
        evaluate_resistance_batch(
            &input,
            &plan,
            &batch,
            &options,
            &ResistanceBatchLimits::default(),
            &cancel,
            |_| {}
        ),
        Err(ResistanceEvaluationError::Cancelled { core_steps: 0 })
    ));
    let cancel = CancelToken::new();
    assert!(matches!(
        evaluate_resistance_batch(
            &input,
            &plan,
            &batch,
            &options,
            &ResistanceBatchLimits::default(),
            &cancel,
            |p| if p.core_steps == 3 {
                cancel.cancel();
            }
        ),
        Err(ResistanceEvaluationError::Cancelled { core_steps: 3 })
    ));
    for _ in 0..3 {
        let next = evaluate(&input, &plan, &batch, &options);
        assert_eq!(next.progress.core_steps, 52);
    }
}

#[test]
fn limits_and_undeclared_or_duplicate_candidates_fail_explicitly() {
    let input = input();
    let plan = plan();
    let batch = candidates();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    for resource in [
        "candidates",
        "core_steps",
        "snapshot_bytes",
        "working_bytes",
        "output_bytes",
        "setups",
    ] {
        let mut limits = ResistanceBatchLimits::default();
        match resource {
            "candidates" => limits.max_candidates = 1,
            "core_steps" => limits.max_core_steps = 1,
            "snapshot_bytes" => limits.max_input_bytes = 1,
            "working_bytes" => limits.max_working_bytes = 1,
            "output_bytes" => limits.max_output_bytes = 1,
            _ => limits.max_setups = 0,
        }
        assert!(
            matches!(evaluate_resistance_batch(&input,&plan,&batch,&options,&limits,&CancelToken::new(),|_|{}),
            Err(ResistanceEvaluationError::ResourceLimit{resource:actual,..}) if actual==resource),
            "{resource}"
        );
    }
    let mut changed = batch.clone();
    changed[0].params.cooldown_minutes = 4;
    assert!(matches!(
        evaluate_resistance_batch(
            &input,
            &plan,
            &changed,
            &options,
            &ResistanceBatchLimits::default(),
            &CancelToken::new(),
            |_| {}
        ),
        Err(ResistanceEvaluationError::InvalidRequest(_))
    ));
    changed = batch.clone();
    changed[1].id = changed[0].id.clone();
    assert!(matches!(
        evaluate_resistance_batch(
            &input,
            &plan,
            &changed,
            &options,
            &ResistanceBatchLimits::default(),
            &CancelToken::new(),
            |_| {}
        ),
        Err(ResistanceEvaluationError::InvalidRequest(_))
    ));
}

#[test]
fn complete_canonical_prefix_beyond_65536_minutes_is_not_recent_tail_truncated() {
    let mut input = input();
    let count = 65_537;
    input.instruments[0].bars = (0..count).map(|i| bar(i, 100, 100, 100)).collect();
    input.instruments[0].source.through_unix = count * 60;
    input.instruments[0].source.observation_cutoff = count * 60;
    let mut base = params();
    base.require_divergence = false;
    let plan = ResistanceBatchPlan {
        base: base.clone(),
        search: ResistanceSearchDomains::default(),
    };
    let batch = [ResistanceBatchCandidate {
        id: "long/full-prefix/candidate".into(),
        params: base,
    }];
    let from = (count - 2) * 60;
    let options = ResistanceBatchOptions {
        run_id: "long-prefix-independent".into(),
        from_unix: from,
        to_unix: count * 60 + 1,
        bootstrap: ResistanceBootstrap::IndependentReplay {
            emission_floor: from,
        },
    };
    let result = evaluate(&input, &plan, &batch, &options);
    assert_eq!(result.progress.core_steps, count as u64);
    assert_eq!(result.progress.assessments, count as u64);
    assert_eq!(result.candidates[0].instruments[0].next_open_at, count * 60);
    assert_eq!(result.candidates[0].instruments[0].export_minutes, 3);
    assert!(
        result.candidates[0].instruments[0]
            .historical_gap_from
            .is_none()
    );
    assert!(result.candidates[0].instruments[0].setups.is_empty());
    assert!(result.peak_working_bytes <= ResistanceBatchLimits::default().max_working_bytes);
}
