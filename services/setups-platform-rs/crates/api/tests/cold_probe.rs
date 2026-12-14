//! Opt-in benchmark: cargo test -p setups-api --features replay-test-support --test cold_probe -- cold_probe --ignored --nocapture
#![cfg(feature = "replay-test-support")]

#[path = "../../worker/tests/adaptive_live.rs"]
mod fixture;

#[tokio::test(flavor="multi_thread", worker_threads=4)]
#[ignore = "run alone with disposable TEST_DATABASE_URL, at least two CPUs and free memory"]
async fn live_extra_recovers_after_compute_pressure() {
    let budget = setups_api::resources::ComputeBudget::process();
    let cpus = std::thread::available_parallelism().unwrap().get();
    let slots = budget.try_acquire(cpus, 0, 0).unwrap().threads();
    // Keep the live callback enabled under pressure so serial fallback is exercised.
    let pairs = fixture::cold_runs(
        |n, bytes| setups_api::resources::ComputeBudget::process().try_live_extra(n, bytes),
        &[false, true, true],
        |run, _| (run == 1).then(|| {
            let held = budget.try_acquire(cpus, 16 << 20, 0).unwrap();
            assert_eq!(held.threads(), slots);
            assert!(budget.try_live_extra(2, 1 << 20).is_none());
            held
        }),
    ).await;
    assert_eq!(&pairs[..2], &[0, 0]);
    assert!(pairs[2] > 0, "live did not reuse released capacity");
    assert_eq!(budget.try_acquire(cpus, 16 << 20, 0).unwrap().threads(), slots);
}

#[tokio::test(flavor="multi_thread", worker_threads=4)]
#[ignore = "run alone with disposable TEST_DATABASE_URL and two or four CPUs"]
async fn live_during_spike_search() {
    use setups_api::resources::ComputeBudget;
    use setups_optimizer as core;
    use std::{sync::{Arc, Mutex}, time::{Duration, Instant}};

    let budget = ComputeBudget::process();
    let slots = budget.try_acquire(4, 0, 0).unwrap().threads();
    let mut spec: core::StudyRequest = serde_json::from_value(fixture::profile(1_790_000_040).0).unwrap();
    spec.analytics_params.price_change_pct = None;
    spec.max_trials = 32;
    spec.algorithm_search.insert("cooldownMinutes".into(), (1..=32).map(serde_json::Value::from).collect());
    let context = core::ContinuousContext { observation_cutoff: spec.to_unix };
    let bounds = core::required_continuous_input_bounds(&spec, context).unwrap();
    let input = core::StudyInput {
        snapshot_hash: format!("{:064x}", 42), captured_at: "2026-11-14T00:00:00Z".into(),
        instruments: spec.instruments.iter().map(|instrument| core::InstrumentInput {
            instrument: instrument.clone(),
            detector_bars: (bounds.detector_from_unix..bounds.detector_to_unix).step_by(60)
                .map(|open_time_unix| setups_domain::DetectorBar { open_time_unix, close:"100".into(), quote_turnover:"1000".into() }).collect(),
            candles: (bounds.candles_from_unix..bounds.candles_to_unix).step_by(60)
                .map(|open_time_unix| setups_analytics::OhlcCandle { open_time_unix, open:100., high:100., low:80., close:100. }).collect(),
        }).collect(),
    };
    let search = move |width, reads: Arc<Mutex<Vec<i64>>>| {
        let mut checkpoints = Vec::new();
        let cancel = core::CancelToken::new();
        let limits = core::StudyLimits { cpu_threads:width, batch_size:4, ..Default::default() };
        let exit = core::search_continuous_packets(&spec, &input, context, &limits,
            core::ContinuousSearchControl { cancel:&cancel, pause:&cancel, remaining_budget:Duration::from_secs(60),
                resume_checkpoint:None, max_checkpoint_bytes:4 << 20 },
            &|wanted, bytes, deadline| loop {
                if let Some(lease) = budget.try_acquire(wanted, bytes as u64, 0) {
                    break Some((lease.threads(), Box::new(lease)));
                }
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }, &|_| None, |_| {}, |info, _| {
                checkpoints.push((info.progress.evaluated_candidates, reads.lock().unwrap().len()));
                Ok(core::CheckpointAction::Continue)
            }).unwrap();
        let core::ContinuousSearchExit::Completed(mut outcome) = exit else { panic!("paused") };
        assert_eq!(outcome.progress.evaluated_candidates, spec.max_trials);
        outcome.progress.elapsed_seconds = 0.;
        (outcome, checkpoints)
    };
    let (search, reference) = tokio::task::spawn_blocking(move || {
        let reference = search(1, Arc::default()).0;
        (search, reference)
    }).await.unwrap();
    let mut search = Some(search);
    let mut worker = None;
    let pairs = fixture::cold_runs(|n, bytes| ComputeBudget::process().try_live_extra(n, bytes),
        &[false, true, true], |run, reads| {
            if run == 1 {
                let search = search.take().unwrap();
                worker = Some(tokio::task::spawn_blocking(move || search(slots, reads)));
            }
        }).await;
    let (outcome, checkpoints) = worker.unwrap().await.unwrap();
    assert_eq!(outcome, reference);
    eprintln!("search checkpoints during live={checkpoints:?} pairs={pairs:?}");
    assert!(checkpoints.iter().any(|&(n, reads)| n > 0 && n < 32 && (1..96).contains(&reads)));
    assert!(pairs[2] > 0);
    assert_eq!(budget.try_acquire(4, 0, 0).unwrap().threads(), slots);
}

#[tokio::test(flavor="multi_thread", worker_threads=4)]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn busy_live_probe() {
    fixture::live_during_cold(|n, bytes| setups_api::resources::ComputeBudget::process().try_live_extra(n, bytes)).await;
}

#[tokio::test(flavor="multi_thread", worker_threads=4)]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn cold_probe() {
    fixture::compare_cold(|n, bytes| setups_api::resources::ComputeBudget::process().try_live_extra(n, bytes)).await;
}
