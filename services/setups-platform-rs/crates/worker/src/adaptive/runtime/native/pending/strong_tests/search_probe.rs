use serde_json::json;
use setups_api::resources::ComputeBudget;
use setups_optimizer as core;
use std::time::{Duration, Instant};

pub(super) async fn start() -> tokio::task::JoinHandle<Vec<(usize, Instant)>> {
    let (ready, started) = tokio::sync::oneshot::channel();
    let task = tokio::task::spawn_blocking(move || {
        let budget = ComputeBudget::process();
        let slots = budget.try_acquire(4, 0, 0).unwrap().threads();
        let end = 1_790_000_040;
        let mut spec: core::StudyRequest = serde_json::from_value(json!({
            "algorithmId":"price_volume_spike", "algorithmVersion":"1.1.1",
            "algorithmParams": setups_domain::AlgorithmParams::Spike(setups_domain::SpikeParams {
                baseline_long_days:1, baseline_short_days:1, window_minutes:1,
                price_growth_pct:"0".into(), volume_multiplier:"0.5".into(), ..Default::default()
            }),
            "analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":3},
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}],
            "fromUnix":end-86400,"toUnix":end,"direction":"short","seed":42,"minSetupsPerDay":0
        }))
        .unwrap();
        spec.max_trials = 128;
        spec.algorithm_search.insert(
            "cooldownMinutes".into(),
            (1..=128).map(serde_json::Value::from).collect(),
        );
        let context = core::ContinuousContext {
            observation_cutoff: spec.to_unix,
        };
        let b = core::required_continuous_input_bounds(&spec, context).unwrap();
        let input = core::StudyInput {
            snapshot_hash: format!("{:064x}", 42),
            captured_at: "2026-11-14T00:00:00Z".into(),
            instruments: vec![core::InstrumentInput {
                instrument: spec.instruments[0].clone(),
                detector_bars: (b.detector_from_unix..b.detector_to_unix)
                    .step_by(60)
                    .map(|open_time_unix| setups_domain::DetectorBar {
                        open_time_unix,
                        close: "100".into(),
                        quote_turnover: "1000".into(),
                    })
                    .collect(),
                candles: (b.candles_from_unix..b.candles_to_unix)
                    .step_by(60)
                    .map(|open_time_unix| setups_analytics::OhlcCandle {
                        open_time_unix,
                        open: 100.,
                        high: 100.,
                        low: 80.,
                        close: 100.,
                    })
                    .collect(),
            }],
        };
        let search = |width, mut notify: Option<tokio::sync::oneshot::Sender<()>>| {
            let mut checkpoints = Vec::new();
            let cancel = core::CancelToken::new();
            let limits = core::StudyLimits {
                cpu_threads: width,
                batch_size: 4,
                ..Default::default()
            };
            let exit = core::search_continuous_packets(
                &spec,
                &input,
                context,
                &limits,
                core::ContinuousSearchControl {
                    cancel: &cancel,
                    pause: &cancel,
                    remaining_budget: Duration::from_secs(60),
                    resume_checkpoint: None,
                    max_checkpoint_bytes: 4 << 20,
                },
                &|wanted, bytes, _| {
                    let lease = budget.try_acquire(wanted, bytes as u64, 0).unwrap();
                    Some((lease.threads(), Box::new(lease)))
                },
                &|_| None,
                |_| {},
                |info, _| {
                    checkpoints.push((info.progress.evaluated_candidates as usize, Instant::now()));
                    if let Some(tx) = notify.take() {
                        tx.send(()).unwrap();
                    }
                    Ok(core::CheckpointAction::Continue)
                },
            )
            .unwrap();
            let core::ContinuousSearchExit::Completed(mut outcome) = exit else {
                panic!("paused")
            };
            assert_eq!(outcome.progress.evaluated_candidates, spec.max_trials);
            outcome.progress.elapsed_seconds = 0.;
            (outcome, checkpoints)
        };
        let (actual, checkpoints) = search(slots, Some(ready));
        assert_eq!(budget.try_acquire(4, 0, 0).unwrap().threads(), slots);
        assert_eq!(actual, search(1, None).0);
        checkpoints
    });
    if started.await.is_err() {
        task.await.unwrap();
        panic!("no search checkpoint");
    }
    task
}
