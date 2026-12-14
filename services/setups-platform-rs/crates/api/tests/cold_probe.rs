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
        |run| (run == 1).then(|| {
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
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn busy_live_probe() {
    fixture::live_during_cold(|n, bytes| setups_api::resources::ComputeBudget::process().try_live_extra(n, bytes)).await;
}

#[tokio::test(flavor="multi_thread", worker_threads=4)]
#[ignore = "requires isolated TEST_DATABASE_URL ending _test with CREATEDB"]
async fn cold_probe() {
    fixture::compare_cold(|n, bytes| setups_api::resources::ComputeBudget::process().try_live_extra(n, bytes)).await;
}
