use super::super::tests::{candidates, input, options, plan};
use super::*;
use std::io::{Seek, SeekFrom, Write};

fn store() -> ResistanceOperationArchives {
    ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap()
}

#[test]
fn manual_output_budget_accounting_reconciles_four_failure_stages() {
    use super::super::{
        OutputBudgetAccounting, ResistanceResearchLimits, ResistanceResearchObjective,
        ResistanceResearchSpec, evaluate_resistance_research_batch_with_archives,
        research::evaluate_resistance_research_archived_with_output_budget, setup_heap,
    };
    let mut input = input();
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
    let plan = plan();
    let candidates = candidates();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let spec = ResistanceResearchSpec {
        analytics: crate::AnalyticsParams {
            cluster_enabled: false,
            ..Default::default()
        },
        setup_maturity: 0.0,
        tp_levels: vec![0.5, 2.0],
        sl_levels: vec![0.5, 2.0],
        horizon_minutes: 10,
        min_closed_per_cell: 1,
        required_setup_count: 0,
    };
    let objective = ResistanceResearchObjective::default();
    let mut archive = store();
    evaluate_resistance_batch_with_archives(
        &input,
        &plan,
        &candidates[..1],
        &options,
        &Default::default(),
        &CancelToken::new(),
        &mut archive,
        |_| {},
    )
    .unwrap();
    let baseline = evaluate_resistance_research_batch_with_archives(
        &input,
        &plan,
        &candidates,
        &options,
        &spec,
        &objective,
        &Default::default(),
        &CancelToken::new(),
        &mut archive,
        |_| {},
    )
    .unwrap();
    let mut accounting = OutputBudgetAccounting::default();
    let observed = evaluate_resistance_research_archived_with_output_budget(
        &input,
        &plan,
        &candidates,
        &options,
        &spec,
        &objective,
        &Default::default(),
        &CancelToken::new(),
        &mut archive,
        SetupReservation::Standard,
        Some(&mut accounting),
        |_| {},
    )
    .unwrap();
    assert!(accounting.failure.is_none());
    assert_eq!(observed.progress, baseline.progress);
    assert_eq!(observed.progress.detector.core_steps, 0);
    assert_eq!(observed.progress.detector.setups, 26);
    same(&observed.detector, &baseline.detector);
    assert_eq!(
        observed.detector.reserved_output_bytes,
        baseline.detector.reserved_output_bytes
    );
    assert_eq!(
        observed.reserved_output_bytes,
        baseline.reserved_output_bytes
    );
    assert_eq!(observed.research_hash, baseline.research_hash);
    assert_eq!(
        format!("{:?}", observed.scores),
        format!("{:?}", baseline.scores)
    );
    assert_eq!(observed.best_candidate_index, baseline.best_candidate_index);
    assert_eq!(
        format!("{:?}", observed.recommendation),
        format!("{:?}", baseline.recommendation)
    );
    let fixed = accounting.fixed_overhead_bytes;
    let first_heap = baseline
        .detector
        .candidates
        .iter()
        .flat_map(|c| &c.instruments)
        .flat_map(|r| &r.setups)
        .map(setup_heap)
        .next()
        .unwrap();
    let slot_bytes = std::mem::size_of::<setups_detector::ResistanceShortSetup>();
    let stages = [
        ("output_bytes_initial", fixed - 1),
        ("output_bytes_slots", fixed + 64 * slot_bytes + first_heap),
        (
            "output_bytes_heap",
            baseline.detector.reserved_output_bytes - 1,
        ),
        ("research_output_bytes", baseline.reserved_output_bytes - 1),
    ];
    for (stage, limit) in stages {
        let mut limits = ResistanceResearchLimits::default();
        limits.detector.max_output_bytes = limit;
        let expected = evaluate_resistance_research_batch_with_archives(
            &input,
            &plan,
            &candidates,
            &options,
            &spec,
            &objective,
            &limits,
            &CancelToken::new(),
            &mut archive,
            |_| {},
        )
        .unwrap_err();
        let mut accounting = OutputBudgetAccounting::default();
        let mut work = super::super::ResistanceResearchProgress::default();
        let actual = evaluate_resistance_research_archived_with_output_budget(
            &input,
            &plan,
            &candidates,
            &options,
            &spec,
            &objective,
            &limits,
            &CancelToken::new(),
            &mut archive,
            SetupReservation::Standard,
            Some(&mut accounting),
            |p| work = p,
        )
        .unwrap_err();
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
        let failure = accounting.failure.unwrap();
        let ResistanceEvaluationError::ResourceLimit {
            resource,
            requested,
            limit,
        } = actual
        else {
            panic!("budget error required")
        };
        assert_eq!(
            (failure.resource, failure.requested, failure.limit),
            (resource, requested, limit)
        );
        assert_eq!(failure.stage, stage);
        assert_eq!(failure.used_setup_slots, failure.emitted_setups);
        assert_eq!(failure.setup_slot_bytes, slot_bytes);
        assert_eq!(
            failure.fixed_overhead_bytes
                + failure.reserved_setup_slots * slot_bytes
                + failure.accepted_setup_heap_bytes,
            failure.accepted_prefix_budget_bytes
        );
        assert_eq!(
            (failure.accepted_prefix_budget_bytes + failure.pending_failed_charge_bytes) as u128,
            requested
        );
        assert!(failure.accepted_prefix_budget_bytes as u128 <= limit && requested > limit);
        match stage {
            "output_bytes_initial" => {
                assert_eq!(failure.accepted_prefix_budget_bytes, 0);
                assert_eq!(failure.pending_failed_charge_bytes, fixed);
                assert_eq!(failure.emitted_setups, 0);
            }
            "output_bytes_slots" => {
                assert_eq!(failure.emitted_setups, 1);
                assert_eq!(failure.nonempty_vectors, 1);
                assert_eq!(failure.reserved_setup_slots, 64);
                assert_eq!(failure.pending_failed_charge_bytes, 64 * slot_bytes);
            }
            "output_bytes_heap" => assert_eq!(
                failure.emitted_setups,
                baseline.progress.detector.setups - 1
            ),
            "research_output_bytes" => {
                assert_eq!(
                    failure.accepted_prefix_budget_bytes,
                    baseline.detector.reserved_output_bytes
                );
                assert_eq!(failure.emitted_setups, baseline.progress.detector.setups);
                assert_eq!(work.matrix_updates, 0);
                assert_eq!(work.outcome_evaluations, 0);
            }
            _ => unreachable!(),
        }
    }
    let directory = archive.directory().to_owned();
    archive.close().unwrap();
    assert!(!directory.exists());
}
fn same(cold: &ResistanceBatchResult, warm: &ResistanceBatchResult) {
    assert_eq!(cold.plan_hash, warm.plan_hash);
    assert_eq!(cold.group_count, warm.group_count);
    assert_eq!(cold.progress.assessments, warm.progress.assessments);
    assert_eq!(cold.progress.setups, warm.progress.setups);
    for (a, b) in cold.candidates.iter().zip(&warm.candidates) {
        assert_eq!(a.id, b.id);
        assert_eq!(a.params, b.params);
        assert_eq!(a.instruments.len(), b.instruments.len());
        for (a, b) in a.instruments.iter().zip(&b.instruments) {
            assert_eq!(a.identity, b.identity);
            assert_eq!(a.source, b.source);
            assert_eq!(a.decisions, b.decisions);
            assert_eq!(a.export_minutes, b.export_minutes);
            assert_eq!(a.unavailable_export_minutes, b.unavailable_export_minutes);
            assert_eq!(a.historical_gap_from, b.historical_gap_from);
            assert_eq!(a.previous_raw_close_unix, b.previous_raw_close_unix);
            assert_eq!(a.next_open_at, b.next_open_at);
            assert_eq!(a.last_signal_at, b.last_signal_at);
            assert_eq!(a.setups, b.setups);
        }
    }
}
#[test]
fn operation_archives_reuse_two_instruments_and_late_queries_with_exact_native_consumer_parity() {
    let mut input = input();
    let mut second = input.instruments[0].clone();
    second.source.instrument_id += 1;
    second.source.instrument.symbol.push('2');
    input.instruments.push(second);
    let plan = plan();
    let candidates = candidates();
    let limits = ResistanceBatchLimits::default();
    let mut archives = store();
    for bootstrap in [
        ResistanceBootstrap::IndependentReplay {
            emission_floor: 2820,
        },
        ResistanceBootstrap::CausalWarmup {
            emission_floor: 2820,
        },
    ] {
        let opts = options(bootstrap);
        let first = evaluate_resistance_batch_with_archives(
            &input,
            &plan,
            &candidates[..1],
            &opts,
            &limits,
            &CancelToken::new(),
            &mut archives,
            |_| {},
        )
        .unwrap();
        if matches!(bootstrap, ResistanceBootstrap::IndependentReplay { .. }) {
            assert_eq!(first.progress.core_steps, 104);
        } else {
            assert_eq!(first.progress.core_steps, 0);
        }
        let cold = evaluate_resistance_batch(
            &input,
            &plan,
            &candidates,
            &opts,
            &limits,
            &CancelToken::new(),
            |_| {},
        )
        .unwrap();
        let warm = evaluate_resistance_batch_with_archives(
            &input,
            &plan,
            &candidates,
            &opts,
            &limits,
            &CancelToken::new(),
            &mut archives,
            |_| {},
        )
        .unwrap();
        same(&cold, &warm);
        assert_eq!(warm.progress.core_steps, 0);
        assert!(cold.progress.core_steps > 0);
    }
    assert_eq!(archives.stats().core_steps, 104);
    assert_eq!(archives.resident_archives(), 2);
    let before = archives.stats();
    let first_key = archives.entries[0].seal.binding().clone();
    let second_key = archives.entries[1].seal.binding().clone();
    let core_limits = archives.entries[0].core_limits;
    let sequence = archives.sequence;
    let used = archives.entries[1].used;
    let original = archives.entries[0].core_limits;
    archives.entries[0].core_limits.max_retained_bytes -= 1;
    assert!(archives.admit_readers([&second_key, &first_key], core_limits, usize::MAX).unwrap().is_none());
    assert_eq!(archives.sequence, sequence);
    assert_eq!(archives.entries[1].used, used);
    assert_eq!(archives.stats(), before);
    archives.entries[0].core_limits = original;
    assert!(archives.admit_readers([&second_key, &first_key], core_limits, 0).unwrap().is_none());
    assert_eq!(archives.stats(), before);
    let [a, b] = archives.admit_readers([&second_key, &first_key], core_limits, usize::MAX).unwrap().unwrap();
    assert_eq!([a, b], [1, 0]);
    assert_eq!(archives.entries[a].used, sequence + 1);
    assert_eq!(archives.entries[b].used, sequence + 2);
    assert_eq!(archives.stats().hits, before.hits + 2);
    std::thread::scope(|scope| {
        let mut first = archives.open_reader(a, &second_key).unwrap();
        let mut second = archives.open_reader(b, &first_key).unwrap();
        scope.spawn(move || {
            first.next(0, None).unwrap();
            // Early drop still charges the one successfully replayed frame.
        });
        for i in 0..52 {
            second.next(i * 60, None).unwrap();
        }
        second.finish().unwrap();
    });
    assert_eq!(archives.stats().replayed_frames, before.replayed_frames + 53);
    assert_eq!(archives.stats().core_steps, before.core_steps);
    assert!(archives.metadata_bytes() <= archives.limits.max_metadata_bytes);
    assert_eq!(
        archives.metadata_bytes(),
        size_of::<ResistanceOperationArchives>()
            + archives.directory.capacity()
            + archives.entries.capacity() * size_of::<Entry>()
            + archives
                .entries
                .iter()
                .map(|entry| entry.file.0.capacity() + entry.seal.metadata_capacity_bytes())
                .sum::<usize>()
    );
    assert!(archives.stats().hits >= 6);
    let directory = archives.directory().to_owned();
    archives.close().unwrap();
    assert!(!directory.exists());
}

#[test]
fn operation_archives_isolate_every_causal_coordinate_and_sticky_gaps() {
    let mut input = input();
    input.instruments[0]
        .bars
        .retain(|bar| bar.open_time_unix != 48 * 60);
    let mut plan = plan();
    let base = plan.base.clone();
    let fields = setups_domain::resistance::resistance_short_fields();
    let limits = ResistanceBatchLimits::default();
    let opts = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let mut archives = store();
    for field in fields.as_array().unwrap() {
        let coordinate: ResistanceCoordinate =
            serde_json::from_value(field["key"].clone()).unwrap();
        let mut effective = serde_json::to_value(&base).unwrap();
        let choice = field["optimization"]["values"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| Some(*v) != effective.pointer(coordinate.pointer()))
            .unwrap();
        *effective.pointer_mut(coordinate.pointer()).unwrap() = choice.clone();
        let params: ResistanceShortParams = serde_json::from_value(effective).unwrap();
        plan.search = ResistanceSearchDomains::new(std::collections::BTreeMap::from([(
            coordinate,
            vec![choice.clone()],
        )]))
        .unwrap();
        let candidate = vec![ResistanceBatchCandidate {
            id: format!("coordinate/{}", coordinate.key()),
            params,
        }];
        let cold = evaluate_resistance_batch(
            &input,
            &plan,
            &candidate,
            &opts,
            &limits,
            &CancelToken::new(),
            |_| {},
        )
        .unwrap();
        let first = evaluate_resistance_batch_with_archives(
            &input,
            &plan,
            &candidate,
            &opts,
            &limits,
            &CancelToken::new(),
            &mut archives,
            |_| {},
        )
        .unwrap();
        same(&cold, &first);
        let second = evaluate_resistance_batch_with_archives(
            &input,
            &plan,
            &candidate,
            &opts,
            &limits,
            &CancelToken::new(),
            &mut archives,
            |_| {},
        )
        .unwrap();
        same(&cold, &second);
        assert_eq!(second.progress.core_steps, 0);
    }
    archives.close().unwrap();
}

#[test]
fn full_archive_keeps_pair_admission_across_848_instruments() {
    let mut input = input();
    let mut template = input.instruments.pop().unwrap();
    template.bars.truncate(2);
    template.source.through_unix = 120;
    for i in 0..848 {
        let mut data = template.clone();
        data.source.instrument_id += i;
        data.source.instrument.symbol.push_str(&i.to_string());
        input.instruments.push(data);
    }
    let mut opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 60 });
    opts.from_unix = 60;
    opts.to_unix = 121;
    let mut archives = store();
    archives.set_reader_threads(2);
    let mut pairs = 0;
    let mut previous = 0;
    let result = evaluate_resistance_batch_with_archives(
        &input, &plan(), &candidates()[..1], &opts,
        &ResistanceBatchLimits::default(),
        &CancelToken::new(), &mut archives,
        |p| {
            pairs += usize::from(p.core_steps - previous == 2);
            previous = p.core_steps;
        },
    ).unwrap();
    assert_eq!(result.progress.core_steps, 1696);
    assert!(result.peak_working_bytes <= ResistanceBatchLimits::default().max_working_bytes);
    assert_eq!(archives.resident_archives(), 16);
    assert_eq!(archives.stats().evictions, 832);
    assert_eq!(pairs, 424);
    archives.close().unwrap();
}

#[test]
fn writer_pair_reserves_before_open_and_releases_unpublished_files() {
    let input = input();
    let mut seed = store();
    evaluate_resistance_batch_with_archives(
        &input, &plan(), &candidates()[..1],
        &options(ResistanceBootstrap::IndependentReplay { emission_floor: 2820 }),
        &ResistanceBatchLimits::default(), &CancelToken::new(), &mut seed, |_| {},
    ).unwrap();
    let first = seed.entries[0].seal.binding().clone();
    let core = seed.entries[0].core_limits;
    let mut id = first.identity().clone();
    id.instrument.push('2');
    let second = ResistanceArchiveBinding::new(id, first.params().clone(), first.through_at()).unwrap();
    let keys = [first, second];
    let mut archives = store();
    let codec = archives.limits.codec;
    let ram = archives.working_reservation() + codec.working_buffer_bytes() + codec.max_seal_metadata_bytes;
    archives.limits.max_disk_bytes = 2 * codec.max_disk_bytes - 1;
    assert!(archives.writer_wave(keys.clone(), core, ram).unwrap().is_none());
    archives.limits.max_disk_bytes += 1;
    assert!(archives.writer_wave(keys.clone(), core, ram - 1).unwrap().is_none());
    let metadata = archives.limits.max_metadata_bytes;
    archives.limits.max_metadata_bytes = 2 * codec.max_seal_metadata_bytes;
    assert!(archives.writer_wave(keys.clone(), core, ram).unwrap().is_none());
    archives.limits.max_metadata_bytes = metadata;
    assert_eq!(archives.sequence, 0);
    assert_eq!(archives.stats().builds, 0);
    let directory = archives.directory().to_owned();
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);
    {
        let mut pair = archives.writer_wave(keys.clone(), core, ram).unwrap().unwrap();
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 2);
        pair[0].next(0, None).unwrap();
    }
    assert_eq!(archives.stats().core_steps, 1);
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);
    let [mut left, mut right] = archives.writer_wave(keys.clone(), core, ram).unwrap().unwrap();
    for bar in &input.instruments[0].bars {
        left.next(bar.open_time_unix, Some(hlc(bar).unwrap())).unwrap();
        right.next(bar.open_time_unix, Some(hlc(bar).unwrap())).unwrap();
    }
    let b = right.finish().unwrap().unwrap();
    let a = left.finish().unwrap().unwrap();
    archives.publish(a).unwrap();
    archives.publish(b).unwrap();
    assert_eq!(archives.entries[0].seal.binding(), &keys[0]);
    assert_eq!(archives.entries[1].seal.binding(), &keys[1]);
    assert!(archives.entries[0].used < archives.entries[1].used);
    let next = keys.clone().map(|key| {
        let mut id = key.identity().clone();
        id.instrument.push('3');
        ResistanceArchiveBinding::new(id, key.params().clone(), key.through_at()).unwrap()
    });
    let four = std::array::from_fn::<_, 4, _>(|i| {
        let mut id = next[0].identity().clone();
        id.instrument.push_str(&i.to_string());
        ResistanceArchiveBinding::new(id, next[0].params().clone(), next[0].through_at()).unwrap()
    });
    let mut wide = store();
    let wide_ram = wide.working_reservation() + 3 * wide.extra_stream_bytes();
    wide.limits.max_disk_bytes = 4 * codec.max_disk_bytes - 1;
    assert!(wide.writer_wave(four.clone(), core, wide_ram).unwrap().is_none());
    assert_eq!(wide.sequence, 0);
    drop(wide.writer_wave(next.clone(), core, ram).unwrap().unwrap());
    wide.limits.max_disk_bytes += 1;
    assert!(wide.writer_wave(four.clone(), core, wide_ram - 1).unwrap().is_none());
    assert_eq!(wide.sequence, 2);
    let dir = wide.directory().to_owned();
    let streams = wide.writer_wave(four, core, wide_ram).unwrap().unwrap();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 4);
    drop(streams);
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    wide.close().unwrap();
    archives.limits.max_entries = 3;
    let ram = archives.working_reservation() + archives.extra_stream_bytes();
    let before = archives.stats();
    assert!(archives.writer_wave(next.clone(), core, ram).unwrap().is_none());
    assert_eq!(archives.stats(), before);
    archives.limits.max_disk_bytes = 2 * codec.max_disk_bytes + archives.disk_bytes() - 1;
    assert!(archives.writer_wave(next.clone(), core, ram - 1).unwrap().is_none());
    assert_eq!(archives.stats(), before);
    drop(archives.writer_wave(next, core, ram).unwrap().expect("mandatory eviction frees space"));
    assert_eq!(archives.stats().evictions, before.evictions + 1);
    assert_eq!(archives.resident_archives(), 1);
    assert_eq!(archives.entries[0].seal.binding(), &keys[1]);
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 1);
    archives.close().unwrap();
    assert!(!directory.exists());
}

#[test]
fn operation_archive_cancel_failure_corruption_and_quota_cleanup_are_explicit() {
    let input = input();
    let plan = plan();
    let candidates = candidates();
    let opts = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let limits = ResistanceBatchLimits::default();
    let mut archives = store();
    let cancel = CancelToken::new();
    assert!(matches!(
        evaluate_resistance_batch_with_archives(
            &input,
            &plan,
            &candidates[..1],
            &opts,
            &limits,
            &cancel,
            &mut archives,
            |p| if p.core_steps == 3 {
                cancel.cancel();
            }
        ),
        Err(ResistanceEvaluationError::Cancelled { core_steps: 3 })
    ));
    assert_eq!(archives.stats().core_steps, 3);
    assert_eq!(archives.resident_archives(), 0);
    assert_eq!(fs::read_dir(archives.directory()).unwrap().count(), 0);
    evaluate_resistance_batch_with_archives(
        &input,
        &plan,
        &candidates[..1],
        &opts,
        &limits,
        &CancelToken::new(),
        &mut archives,
        |_| {},
    )
    .unwrap();
    let mut file = OpenOptions::new()
        .write(true)
        .open(&archives.entries[0].file.0)
        .unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(&[255]).unwrap();
    drop(file);
    assert!(matches!(
        evaluate_resistance_batch_with_archives(
            &input,
            &plan,
            &candidates[..1],
            &opts,
            &limits,
            &CancelToken::new(),
            &mut archives,
            |_| {}
        ),
        Err(ResistanceEvaluationError::Archive(_))
    ));
    let directory = archives.directory().to_owned();
    archives.close().unwrap();
    assert!(!directory.exists());
    let mut quota = ResistanceOperationArchiveLimits::default();
    quota.codec.max_disk_bytes = 32;
    quota.max_disk_bytes = 64;
    let mut archives = ResistanceOperationArchives::new(&std::env::temp_dir(), quota).unwrap();
    assert!(matches!(
        evaluate_resistance_batch_with_archives(
            &input,
            &plan,
            &candidates[..1],
            &opts,
            &limits,
            &CancelToken::new(),
            &mut archives,
            |_| {}
        ),
        Err(ResistanceEvaluationError::Archive(_))
    ));
    assert_eq!(archives.stats().core_steps, 0);
    assert_eq!(archives.resident_archives(), 0);
    assert_eq!(fs::read_dir(archives.directory()).unwrap().count(), 0);
    let directory = archives.directory().to_owned();
    drop(archives);
    assert!(!directory.exists());
}

#[test]
fn operation_archive_eviction_and_changed_frozen_source_never_reuse_stale_seals() {
    let mut input = input();
    let plan = plan();
    let candidates = candidates();
    let opts = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let limits = ResistanceBatchLimits::default();
    let mut quota = ResistanceOperationArchiveLimits::default();
    quota.max_entries = 1;
    let mut archives = ResistanceOperationArchives::new(&std::env::temp_dir(), quota).unwrap();
    evaluate_resistance_batch_with_archives(
        &input,
        &plan,
        &candidates[..1],
        &opts,
        &limits,
        &CancelToken::new(),
        &mut archives,
        |_| {},
    )
    .unwrap();
    input.instruments[0].bars[0].high = "200.00000001".into();
    let changed = evaluate_resistance_batch_with_archives(
        &input,
        &plan,
        &candidates[..1],
        &opts,
        &limits,
        &CancelToken::new(),
        &mut archives,
        |_| {},
    )
    .unwrap();
    assert_eq!(changed.progress.core_steps, 52);
    assert_eq!(archives.stats().evictions, 1);
    assert_eq!(archives.resident_archives(), 1);
    assert_eq!(fs::read_dir(archives.directory()).unwrap().count(), 1);
    let zero = ResistanceBatchLimits {
        max_core_steps: 0,
        ..limits
    };
    let hit = evaluate_resistance_batch_with_archives(
        &input,
        &plan,
        &candidates[..1],
        &opts,
        &zero,
        &CancelToken::new(),
        &mut archives,
        |_| {},
    )
    .unwrap();
    assert_eq!(hit.progress.core_steps, 0);
    archives.close().unwrap();
}

#[test]
fn operation_archive_hybrid_workspace_is_charged_before_any_core_or_spool() {
    let quota = ResistanceOperationArchiveLimits::default();
    assert_eq!(quota.codec.max_pages, 8192);
    assert_eq!(quota.codec.max_seal_metadata_bytes, 512 * 1024);
    assert_eq!(quota.codec.max_disk_bytes, 64 * 1024 * 1024);
    assert_eq!(quota.codec.working_buffer_bytes(), 12_648_704);
    let mut archives = store();
    let reservation = archives.working_reservation();
    assert_eq!(
        reservation,
        quota.max_metadata_bytes
            + quota.codec.max_seal_metadata_bytes
            + quota.codec.working_buffer_bytes()
            + quota.max_entries * size_of::<Entry>()
    );
    assert_eq!(
        ResistanceBatchLimits::default().max_working_bytes,
        128 * 1024 * 1024
    );
    assert!(reservation < ResistanceBatchLimits::default().max_working_bytes);
    let limits = ResistanceBatchLimits {
        max_working_bytes: reservation - 1,
        ..Default::default()
    };
    // Existing input helper only; this checks admission, not a new market recipe.
    assert!(matches!(
        evaluate_resistance_batch_with_archives(
            &input(),
            &plan(),
            &candidates()[..1],
            &options(ResistanceBootstrap::IndependentReplay {
                emission_floor: 2820
            }),
            &limits,
            &CancelToken::new(),
            &mut archives,
            |_| {}
        ),
        Err(ResistanceEvaluationError::ResourceLimit {
            resource: "working_bytes",
            ..
        })
    ));
    assert_eq!(archives.stats().core_steps, 0);
    assert_eq!(archives.stats().builds, 0);
    assert_eq!(fs::read_dir(archives.directory()).unwrap().count(), 0);
    let directory = archives.directory().to_owned();
    archives.close().unwrap();
    assert!(!directory.exists());
}
