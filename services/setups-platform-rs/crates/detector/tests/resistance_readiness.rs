use serde_json::json;
use setups_detector::{ResistanceBootstrap, ResistanceDetectorIdentity, ResistanceShortDetector};
use setups_domain::ResistanceShortParams;
use setups_indicators::{
    Fixed, Identity, ResistanceCore, ResistanceGate, ResistanceHlc, ResistanceReadiness, Timeframe,
};

fn identity() -> ResistanceDetectorIdentity {
    ResistanceDetectorIdentity {
        consumer: "summary-parity".into(),
        source: Identity {
            venue: "bybit".into(),
            instrument: "TEST".into(),
            source: "canonical-1m".into(),
            snapshot: "frozen/0".into(),
            canonical_start: 0,
            timeframe: Timeframe::MINUTE,
        },
    }
}
fn params() -> ResistanceShortParams {
    serde_json::from_value(
        json!({"approachDistancePct":100,"minScore":1,"cooldownMinutes":5,"requireDivergence":false,
        "pivot":{"leftMinutes":1,"rightMinutes":1,"confirmationMinutes":1},
        "imbalance":{"timeframes":["15m"],"minWidthPercent":10000}}),
    )
    .unwrap()
}
fn hlc(h: i64, l: i64, c: i64) -> ResistanceHlc {
    let f = |v| Fixed::from_units(i128::from(v) * Fixed::SCALE).unwrap();
    ResistanceHlc {
        high: f(h),
        low: f(l),
        close: f(c),
    }
}
fn assert_restored(
    run: &ResistanceShortDetector,
    core: &ResistanceCore,
    expected: &(ResistanceReadiness, ResistanceGate),
) {
    let bytes = run.encode_checkpoint().unwrap();
    let last = run.last_signal_at();
    let cursor = run.next_open_at();
    for _ in 0..8 {
        assert_eq!(run.readiness_summary().unwrap().as_ref(), Some(expected));
    }
    assert_eq!(run.encode_checkpoint().unwrap(), bytes);
    let restored = ResistanceShortDetector::from_checkpoint(
        &bytes,
        run.identity(),
        run.params().clone(),
        run.bootstrap(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        restored.readiness_summary().unwrap().as_ref(),
        Some(expected)
    );
    assert_eq!(restored.encode_checkpoint().unwrap(), bytes);
    assert_eq!(restored.next_open_at(), cursor);
    assert_eq!(restored.last_signal_at(), last);
    let bytes = core.encode_checkpoint().unwrap();
    let restored = ResistanceCore::from_checkpoint(
        &bytes,
        core.identity(),
        core.params().clone(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(
        restored.readiness_summary().unwrap().as_ref(),
        Some(expected)
    );
    assert_eq!(restored.encode_checkpoint().unwrap(), bytes);
}

#[test]
fn readiness_summary_real_frames_origin_warmup_ready_cooldown_and_gaps() {
    for gap in [0, 1, 2] {
        let mut p = params();
        p.imbalance.timeframes = serde_json::from_value(json!(["15m", "1h"])).unwrap();
        let mut core = ResistanceCore::new(
            identity().source,
            p.core_params().unwrap(),
            Default::default(),
        )
        .unwrap();
        let mut run = ResistanceShortDetector::new(
            identity(),
            p,
            ResistanceBootstrap::CausalWarmup { emission_floor: 0 },
            Default::default(),
        )
        .unwrap();
        assert_eq!(run.readiness_summary().unwrap(), None);
        assert_eq!(core.readiness_summary().unwrap(), None);
        let origin = run.encode_checkpoint().unwrap();
        let restored = ResistanceShortDetector::from_checkpoint(
            &origin,
            run.identity(),
            run.params().clone(),
            run.bootstrap(),
            Default::default(),
        )
        .unwrap();
        assert_eq!(restored.readiness_summary().unwrap(), None);
        assert_eq!(restored.encode_checkpoint().unwrap(), origin);
        let mut ready = false;
        let mut warmup = false;
        for i in 0..190 {
            let at = if gap == 2 && i >= 2 {
                (i + 1) * 60
            } else {
                i * 60
            };
            let input = if gap == 1 && i == 2 {
                None
            } else {
                Some(if i == 1 {
                    hlc(200, 1, 100)
                } else {
                    hlc(100, 50, 100)
                })
            };
            let frame = core.step(at, input).unwrap();
            let pushed = run.push(at, input, at + 60).unwrap();
            let expected = (frame.readiness.clone(), frame.divergence_gate);
            assert_eq!(
                (pushed.features.readiness, pushed.features.divergence_gate),
                expected
            );
            assert_eq!(core.readiness_summary().unwrap().as_ref(), Some(&expected));
            assert_eq!(run.readiness_summary().unwrap().as_ref(), Some(&expected));
            ready |= expected.0 == ResistanceReadiness::Ready;
            warmup |= matches!(expected.0, ResistanceReadiness::Warmup { .. });
            if [0, 1, 2, 44, 179, 189].contains(&i) {
                assert_restored(&run, &core, &expected);
            }
            if gap != 0 && i >= 2 {
                assert!(matches!(
                    expected.0,
                    ResistanceReadiness::HistoricalGap { from_at: 120 }
                ));
            }
        }
        assert!(warmup);
        if gap == 0 {
            assert!(ready);
            assert!(
                run.last_signal_at().is_some(),
                "actual raw/cooldown history survives summary"
            );
        } else {
            assert!(!ready);
        }
    }
}

#[test]
fn readiness_summary_divergence_unavailable_notmatched_passed_and_partial_bucket() {
    let mut seen_unavailable = false;
    let mut seen_notmatched = false;
    let mut seen_passed = false;
    for multi in [false, true] {
        let mut p = params();
        p.require_divergence = true;
        p.divergence_timeframes = serde_json::from_value(if multi {
            json!(["1m", "1h"])
        } else {
            json!(["1m"])
        })
        .unwrap();
        p.divergence.length = 3;
        p.divergence.left_bars = 1;
        p.divergence.right_bars = 1;
        p.divergence.max_lag = 0;
        p.divergence.min_multiplicity = 1;
        let mut core = ResistanceCore::new(
            identity().source,
            p.core_params().unwrap(),
            Default::default(),
        )
        .unwrap();
        let mut run = ResistanceShortDetector::new(
            identity(),
            p,
            ResistanceBootstrap::CausalWarmup { emission_floor: 0 },
            Default::default(),
        )
        .unwrap();
        let bars = vec![(100, 100); 8]
            .into_iter()
            .chain([
                (99, 99),
                (101, 101),
                (103, 103),
                (106, 106),
                (108, 108),
                (107, 107),
                (107, 109),
                (107, 108),
            ])
            .chain(std::iter::repeat_n((120, 120), 45));
        for (i, (c, h)) in bars.enumerate() {
            let at = i as i64 * 60;
            let input = Some(hlc(h, c, c));
            let frame = core.step(at, input).unwrap();
            let pushed = run.push(at, input, at + 60).unwrap();
            let expected = (frame.readiness.clone(), frame.divergence_gate);
            assert_eq!(
                (pushed.features.readiness, pushed.features.divergence_gate),
                expected
            );
            assert_eq!(run.readiness_summary().unwrap().as_ref(), Some(&expected));
            assert_eq!(core.readiness_summary().unwrap().as_ref(), Some(&expected));
            seen_unavailable |= expected.1 == ResistanceGate::Unavailable;
            seen_notmatched |= expected.1 == ResistanceGate::NotMatched;
            seen_passed |= expected.1 == ResistanceGate::Passed;
            if [0, 7, 14, 15, 44, 60].contains(&i) {
                assert_restored(&run, &core, &expected);
            }
            if multi && i == 14 {
                assert_eq!(
                    expected.1,
                    ResistanceGate::Passed,
                    "one real bearish zone wins while higher timeframe is incomplete"
                );
            }
        }
    }
    assert!(
        seen_unavailable && seen_notmatched && seen_passed,
        "real frames must cover all three required divergence gates"
    );
}
