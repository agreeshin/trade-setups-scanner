use super::super::tests::{candidates, input, options, plan};
use super::*;
use std::io::{Seek, SeekFrom, Write};

fn store() -> ResistanceOperationArchives {
    ResistanceOperationArchives::new(&std::env::temp_dir(), Default::default()).unwrap()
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
