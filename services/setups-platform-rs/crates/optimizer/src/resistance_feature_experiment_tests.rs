//! Test-only bounded experiment, NOT a production archive or a deserialize path.
//! It retains genuine producer-owned frames for a tiny admitted fixture. Large
//! prefixes fail their frame/byte budget rather than silently retaining a tail.
use super::tests::{candidates, input, options, plan};
use super::*;
use setups_detector::ResistanceShortDetector;
use setups_indicators::{
    ResistanceDivergenceEvidence, ResistanceFrame, ResistanceImbalanceEvidence,
    ResistanceImbalancePart, ResistancePreparedFrame, ResistanceRayEvidence,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct Retained {
    frame: ResistancePreparedFrame,
    live: Arc<AtomicUsize>,
}
impl Drop for Retained {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}
struct ProofStore {
    identity: Identity,
    params: ResistanceParams,
    end_close: i64,
    frames: Vec<Retained>,
    bytes: usize,
}
impl ProofStore {
    fn check(&self, identity: &Identity, params: &ResistanceParams, end_close: i64) -> Result<()> {
        if self.identity != *identity || self.params != *params || self.end_close != end_close {
            return Err(ResistanceEvaluationError::InvalidInput(
                "opaque experiment source/config/envelope/range mismatch".into(),
            ));
        }
        Ok(())
    }
}
fn frame_heap(frame: &ResistanceFrame) -> usize {
    let id = &frame.identity;
    let p = &frame.params;
    id.venue.capacity()
        + id.instrument.capacity()
        + id.source.capacity()
        + id.snapshot.capacity()
        + p.imbalance_timeframes.capacity() * size_of::<String>()
        + p.imbalance_timeframes
            .iter()
            .map(String::capacity)
            .sum::<usize>()
        + p.divergence_timeframes.capacity() * size_of::<Timeframe>()
        + frame.rays.capacity() * size_of::<ResistanceRayEvidence>()
        + frame.imbalances.capacity() * size_of::<ResistanceImbalanceEvidence>()
        + frame
            .imbalances
            .iter()
            .map(|r| {
                r.root_id.capacity()
                    + r.timeframe.capacity()
                    + r.parts.capacity() * size_of::<ResistanceImbalancePart>()
            })
            .sum::<usize>()
        + frame.divergences.capacity() * size_of::<ResistanceDivergenceEvidence>()
}
#[derive(Clone, Copy)]
struct Budget {
    frames: usize,
    bytes: usize,
    cancel_after: Option<usize>,
}
fn capture(
    input: &ResistanceStudyInput,
    budget: Budget,
    cancel: &CancelToken,
    live: &Arc<AtomicUsize>,
    steps: &mut u64,
) -> Result<ProofStore> {
    let limits = ResistanceBatchLimits::default();
    let identity = validate_sources(input, &limits, cancel)?.remove(0);
    let params = groups(&plan(), &candidates(), &limits)?.remove(0).params;
    let data = &input.instruments[0];
    let count = ((data.source.through_unix - identity.canonical_start) / 60) as usize;
    cap("experiment_frames", count as u128, budget.frames as u128)?;
    let bytes = 4096 + count * size_of::<Retained>();
    cap("experiment_bytes", bytes as u128, budget.bytes as u128)?;
    let mut store = ProofStore {
        identity: identity.clone(),
        params: params.clone(),
        end_close: data.source.through_unix,
        frames: Vec::with_capacity(count),
        bytes,
    };
    let mut core_limits = limits.core;
    core_limits.max_evidence_items = 128;
    let mut core = ResistanceCore::new(identity, params, core_limits)
        .map_err(ResistanceEvaluationError::Core)?;
    for minute in 0..count {
        cancelled(cancel, *steps)?;
        let at = core.identity().canonical_start + minute as i64 * 60;
        let value = data
            .bars
            .iter()
            .find(|b| b.open_time_unix == at)
            .map(hlc)
            .transpose()?;
        let frame = core
            .step_shared(at, value)
            .map_err(ResistanceEvaluationError::Core)?;
        *steps += 1;
        let bytes = store.bytes + frame_heap(frame.frame());
        cap("experiment_bytes", bytes as u128, budget.bytes as u128)?;
        store.bytes = bytes;
        live.fetch_add(1, Ordering::SeqCst);
        store.frames.push(Retained {
            frame,
            live: live.clone(),
        });
        if budget.cancel_after == Some(store.frames.len()) {
            cancel.cancel();
        }
    }
    cancelled(cancel, *steps)?;
    Ok(store)
}

#[test]
fn opaque_experiment_reuses_actual_features_across_late_batches_and_both_bootstraps_without_core_steps()
 {
    let input = input();
    let live = Arc::new(AtomicUsize::new(0));
    let mut steps = 0;
    let store = capture(
        &input,
        Budget {
            frames: 64,
            bytes: 1024 * 1024,
            cancel_after: None,
        },
        &CancelToken::new(),
        &live,
        &mut steps,
    )
    .unwrap();
    assert_eq!(steps, 52);
    assert_eq!(live.load(Ordering::SeqCst), 52);
    assert!(store.bytes <= 1024 * 1024);
    let all = candidates();
    let mut batches = 0;
    for bootstrap in [
        ResistanceBootstrap::IndependentReplay {
            emission_floor: 2820,
        },
        ResistanceBootstrap::CausalWarmup {
            emission_floor: 2820,
        },
    ] {
        let opts = options(bootstrap);
        let plan_hash = digest(&(
            RESISTANCE_SHORT_ALGORITHM_ID,
            RESISTANCE_SHORT_ALGORITHM_VERSION,
            RESISTANCE_DEPENDENCIES,
            plan(),
            &opts,
        ))
        .unwrap();
        for batch in all.chunks(18) {
            store.check(&store.identity, &store.params, 3120).unwrap();
            for candidate in batch {
                let identity = ResistanceDetectorIdentity {
                    source: store.identity.clone(),
                    consumer: digest(&(&plan_hash, &candidate.id, &candidate.params)).unwrap(),
                };
                let mut consumer = ResistanceShortConsumer::new(
                    identity.clone(),
                    candidate.params.clone(),
                    bootstrap,
                )
                .unwrap();
                let mut single = ResistanceShortDetector::new(
                    identity,
                    candidate.params.clone(),
                    bootstrap,
                    ResistanceLimits::default(),
                )
                .unwrap();
                let p = candidate.params.core_params().unwrap();
                for retained in &store.frames {
                    let frame = &retained.frame;
                    let at = frame.frame().as_of - 60;
                    let assessment = frame
                        .assess(ResistanceFeatureQuery {
                            approach_distance_pct: p.approach_distance_pct,
                            require_divergence: p.require_divergence,
                        })
                        .unwrap();
                    let actual = consumer
                        .push_features(&assessment, input.instruments[0].source.observation_cutoff)
                        .unwrap();
                    let bar = input.instruments[0]
                        .bars
                        .iter()
                        .find(|b| b.open_time_unix == at)
                        .map(|b| hlc(b).unwrap());
                    let expected = single
                        .push(at, bar, input.instruments[0].source.observation_cutoff)
                        .unwrap();
                    assert_eq!(actual.decision, expected.decision);
                    assert_eq!(actual.setup, expected.setup);
                }
                assert_eq!(consumer.last_signal_at(), single.last_signal_at());
            }
            batches += 1;
            assert_eq!(steps, 52); // replay has no core or HLC reconstruction
        }
    }
    assert_eq!(batches, 4);
    // The production entry point is still cold-batch; do not claim the test
    // archive has been wired into it or that a disk codec exists.
    let opts = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let first = evaluate_resistance_batch(
        &input,
        &plan(),
        &all[..18],
        &opts,
        &ResistanceBatchLimits::default(),
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    let second = evaluate_resistance_batch(
        &input,
        &plan(),
        &all[18..],
        &opts,
        &ResistanceBatchLimits::default(),
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    assert_eq!(first.progress.core_steps + second.progress.core_steps, 104);
    drop(store);
    assert_eq!(live.load(Ordering::SeqCst), 0);
}

#[test]
fn opaque_experiment_rejects_source_config_envelope_and_short_prefix_mismatches() {
    let input = input();
    let live = Arc::new(AtomicUsize::new(0));
    let mut steps = 0;
    let store = capture(
        &input,
        Budget {
            frames: 64,
            bytes: 1024 * 1024,
            cancel_after: None,
        },
        &CancelToken::new(),
        &live,
        &mut steps,
    )
    .unwrap();
    let mut changed = input.clone();
    changed.instruments[0].bars[0].high = "100.00000001".into();
    let different = validate_sources(
        &changed,
        &ResistanceBatchLimits::default(),
        &CancelToken::new(),
    )
    .unwrap()
    .remove(0);
    assert!(store.check(&different, &store.params, 3120).is_err());
    let mut config = store.params.clone();
    config.pivot.right_minutes += 1;
    assert!(store.check(&store.identity, &config, 3120).is_err());
    config = store.params.clone();
    config.approach_distance_pct = "101".parse().unwrap();
    assert!(store.check(&store.identity, &config, 3120).is_err());
    assert!(
        store.frames[0]
            .frame
            .assess(ResistanceFeatureQuery {
                approach_distance_pct: "101".parse().unwrap(),
                require_divergence: true
            })
            .is_err()
    );
    assert!(store.check(&store.identity, &store.params, 3180).is_err());
}

#[test]
fn opaque_experiment_gap_parity_resource_pressure_and_cancel_release_every_retained_frame() {
    let live = Arc::new(AtomicUsize::new(0));
    let mut steps = 0;
    let input = input();
    let cancel = CancelToken::new();
    assert!(matches!(
        capture(
            &input,
            Budget {
                frames: 64,
                bytes: 1024 * 1024,
                cancel_after: Some(3)
            },
            &cancel,
            &live,
            &mut steps
        ),
        Err(ResistanceEvaluationError::Cancelled { core_steps: 3 })
    ));
    assert_eq!(live.load(Ordering::SeqCst), 0);
    for budget in [
        Budget {
            frames: 1,
            bytes: 1024 * 1024,
            cancel_after: None,
        },
        Budget {
            frames: 64,
            bytes: 1,
            cancel_after: None,
        },
    ] {
        assert!(matches!(
            capture(&input, budget, &CancelToken::new(), &live, &mut 0),
            Err(ResistanceEvaluationError::ResourceLimit { .. })
        ));
        assert_eq!(live.load(Ordering::SeqCst), 0);
    }
    let mut gap = input.clone();
    gap.instruments[0]
        .bars
        .retain(|b| b.open_time_unix != 46 * 60);
    let store = capture(
        &gap,
        Budget {
            frames: 64,
            bytes: 1024 * 1024,
            cancel_after: None,
        },
        &CancelToken::new(),
        &live,
        &mut 0,
    )
    .unwrap();
    for retained in &store.frames[46..] {
        assert_eq!(
            retained.frame.frame().readiness,
            ResistanceReadiness::HistoricalGap { from_at: 46 * 60 }
        );
        assert_eq!(
            retained
                .frame
                .assess(ResistanceFeatureQuery {
                    approach_distance_pct: "100".parse().unwrap(),
                    require_divergence: false
                })
                .unwrap()
                .score(),
            None
        );
    }
    drop(store);
    assert_eq!(live.load(Ordering::SeqCst), 0);
}
