//! Opt-in benchmark: cargo test -p setups-api --features replay-test-support --test cold_probe -- cold_probe --ignored --nocapture
#![cfg(feature = "replay-test-support")]

#[path = "../../worker/tests/adaptive_live.rs"]
mod fixture;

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
