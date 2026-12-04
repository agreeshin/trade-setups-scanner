use setups_indicators::ResistanceFeatureQuery;
use setups_indicators::{
    Direction, DivergenceParams, Error, Fixed, Identity, PivotParams, ResistanceCore,
    ResistanceError, ResistanceGate, ResistanceHlc, ResistanceLimits, ResistanceParams,
    ResistanceReadiness, Timeframe, VersionedDivergence,
};

fn f(value: i64) -> Fixed {
    Fixed::from_units(i128::from(value) * Fixed::SCALE).unwrap()
}
fn hlc(high: i64, low: i64, close: i64) -> ResistanceHlc {
    ResistanceHlc {
        high: f(high),
        low: f(low),
        close: f(close),
    }
}
fn identity() -> Identity {
    Identity {
        venue: "venue".into(),
        instrument: "linear:TEST".into(),
        source: "canonical-1m".into(),
        snapshot: "frozen-1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    }
}
fn params() -> ResistanceParams {
    ResistanceParams {
        pivot: PivotParams {
            left_minutes: 1,
            right_minutes: 1,
        },
        pivot_confirmation_minutes: 5,
        imbalance_timeframes: vec!["15m".into()],
        approach_distance_pct: f(20),
        require_divergence: false,
        ..Default::default()
    }
}
fn run() -> ResistanceCore {
    ResistanceCore::new(identity(), params(), ResistanceLimits::default()).unwrap()
}

#[test]
fn v2_confirmation_retains_subsequent_preconfirmation_lows_but_not_anchor_low_and_wick_ends_first()
{
    let mut run = run();
    for (index, bar) in [
        hlc(80, 70, 75),
        hlc(100, 1, 80),
        hlc(90, 60, 80),
        hlc(89, 50, 80),
    ]
    .into_iter()
    .enumerate()
    {
        assert!(
            run.step(index as i64 * 60, Some(bar))
                .unwrap()
                .rays
                .is_empty()
        );
    }
    let confirmed = run.step(240, Some(hlc(90, 60, 90))).unwrap();
    assert_eq!(confirmed.rays.len(), 1);
    let evidence = &confirmed.rays[0];
    assert_eq!(evidence.ray.available_at, 300);
    assert_eq!(evidence.minimum_low, f(50));
    assert_eq!(evidence.minimum_low_at, 180);
    assert_eq!(evidence.drawdown_score, 2);
    assert_eq!(evidence.drawdown_percent, f(50));
    assert_eq!(evidence.age_score, 0);
    let ended = run.step(300, Some(hlc(100, 80, 90))).unwrap();
    assert!(ended.rays.is_empty());
    assert_eq!(
        confirmed.rays[0].ray.ended_at, None,
        "future steps cannot rewrite a returned prefix"
    );
}

#[test]
fn full_score_has_no_rising_close_or_crossing_requirement_and_empty_ready_is_zero() {
    let mut run = run();
    for index in 0..45 {
        run.step(index * 60, Some(hlc(100, 90, 95))).unwrap();
    }
    let frame = run.step(2700, Some(hlc(100, 90, 94))).unwrap();
    assert_eq!(frame.readiness, ResistanceReadiness::Ready);
    assert_eq!(frame.score, Some(0));
    assert_eq!(frame.divergence_gate, ResistanceGate::Bypassed);
    assert!(frame.divergences.is_empty());
}

#[test]
fn bearish_fragments_deduplicate_the_original_root_and_fills_precede_scoring() {
    let mut run = run();
    for i in 0..45 {
        let bar = match i / 15 {
            0 => hlc(120, 110, 115),
            1 => hlc(110, 100, 105),
            _ => hlc(100, 90, 95),
        };
        run.step(i * 60, Some(bar)).unwrap();
    }
    run.step(2700, Some(hlc(106, 104, 105))).unwrap();
    let split = run.step(2760, Some(hlc(99, 95, 99))).unwrap();
    assert_eq!(split.imbalances.len(), 1);
    let root = &split.imbalances[0];
    assert_eq!(root.direction, Direction::Bearish);
    assert_eq!(root.original_lower, f(100));
    assert_eq!(root.original_upper, f(110));
    assert_eq!(root.contributing_fragments, 2);
    let ended = run.step(2820, Some(hlc(111, 99, 99))).unwrap();
    assert!(ended.imbalances.is_empty());
    assert_eq!(split.imbalances[0].contributing_fragments, 2);
}

#[test]
fn shared_assessment_refilters_remaining_fragments_then_deduplicates_roots() {
    let wide_params = params();
    let mut narrow_params = wide_params.clone();
    narrow_params.approach_distance_pct = f(5);
    let mut wide =
        ResistanceCore::new(identity(), wide_params, ResistanceLimits::default()).unwrap();
    let mut narrow = ResistanceCore::new(
        identity(),
        narrow_params.clone(),
        ResistanceLimits::default(),
    )
    .unwrap();
    for i in 0..47 {
        let bar = if i < 45 {
            match i / 15 {
                0 => hlc(120, 110, 115),
                1 => hlc(110, 100, 105),
                _ => hlc(100, 90, 95),
            }
        } else if i == 45 {
            hlc(106, 104, 105)
        } else {
            hlc(99, 95, 99)
        };
        let prepared = wide.step_shared(i * 60, Some(bar)).unwrap();
        let projected = prepared
            .assess(ResistanceFeatureQuery {
                approach_distance_pct: f(5),
                require_divergence: false,
            })
            .unwrap();
        assert_eq!(
            projected.materialize(&narrow_params).unwrap(),
            narrow.step(i * 60, Some(bar)).unwrap()
        );
        if i == 46 {
            assert_eq!(prepared.frame().imbalances[0].contributing_fragments, 2);
            let frame = projected.materialize(&narrow_params).unwrap();
            assert_eq!(frame.score, Some(1));
            assert_eq!(frame.imbalances.len(), 1);
            assert_eq!(frame.imbalances[0].parts.len(), 1);
            assert_eq!(frame.imbalances[0].contributing_fragments, 1);
            assert_eq!(frame.imbalances[0].parts[0].lower, f(100));
        }
    }
}

#[test]
fn assessment_uses_exact_inclusive_upper_band_boundary_not_the_wide_scalar() {
    let mut p = params();
    p.approach_distance_pct = f(3);
    p.pivot_confirmation_minutes = 1;
    p.imbalance_min_width_percent = f(10000);
    let mut wide = ResistanceCore::new(identity(), p.clone(), ResistanceLimits::default()).unwrap();
    for i in 0..45 {
        let bar = match i {
            0 => hlc(80, 70, 75),
            1 => hlc(102, 1, 80),
            _ => hlc(101, 50, 100),
        };
        let prepared = wide.step_shared(i * 60, Some(bar)).unwrap();
        if i == 44 {
            assert_eq!(prepared.frame().score, Some(2));
            for (distance, expected) in [("1.99999999", 0), ("2", 2), ("2.00000001", 2)] {
                let query = ResistanceFeatureQuery {
                    approach_distance_pct: distance.parse().unwrap(),
                    require_divergence: false,
                };
                assert_eq!(prepared.assess(query).unwrap().score(), Some(expected));
            }
            assert!(
                prepared
                    .assess(ResistanceFeatureQuery {
                        approach_distance_pct: f(4),
                        require_divergence: false
                    })
                    .is_err()
            );
            assert!(
                prepared
                    .assess(ResistanceFeatureQuery {
                        approach_distance_pct: f(2),
                        require_divergence: true
                    })
                    .is_err()
            );
        }
    }
}

#[test]
fn gap_is_sticky_for_explicit_missing_no_trade_or_omitted_timestamps_and_releases_engines() {
    for jump in [false, true] {
        let mut run = run();
        let before = run.retained_capacity_bytes();
        run.step(0, Some(hlc(100, 90, 95))).unwrap();
        let first = if jump {
            run.step(120, Some(hlc(100, 90, 95)))
        } else {
            run.step(60, None)
        }
        .unwrap();
        assert_eq!(
            first.readiness,
            ResistanceReadiness::HistoricalGap { from_at: 60 }
        );
        assert!(run.retained_capacity_bytes() < before);
        for _ in 0..100 {
            let at = run.next_open_at();
            let frame = run.step(at, Some(hlc(100, 90, 95))).unwrap();
            assert_eq!(frame.score, None);
            assert_eq!(frame.readiness, first.readiness);
        }
        let mut repaired_identity = identity();
        repaired_identity.snapshot = "repaired-2".into();
        let mut repaired =
            ResistanceCore::new(repaired_identity, params(), ResistanceLimits::default()).unwrap();
        for i in 0..45 {
            repaired.step(i * 60, Some(hlc(100, 90, 95))).unwrap();
        }
        assert_eq!(
            repaired.step(2700, Some(hlc(100, 90, 95))).unwrap().score,
            Some(0)
        );
        assert_eq!(
            first.score, None,
            "new preparation does not repair the frozen old run"
        );
    }
}

#[test]
fn divergence_uses_version_two_and_any_selected_timeframe_while_off_bypasses_readiness() {
    let mut p = params();
    p.require_divergence = true;
    p.divergence = DivergenceParams {
        length: 3,
        left_bars: 1,
        right_bars: 1,
        max_lag: 0,
        min_multiplicity: 1,
        ..Default::default()
    };
    p.divergence_timeframes = vec![
        Timeframe::MINUTE,
        Timeframe::Fixed {
            seconds: 3600,
            alignment_offset_seconds: 0,
        },
    ];
    let mut run = ResistanceCore::new(identity(), p.clone(), ResistanceLimits::default()).unwrap();
    let mut shared = VersionedDivergence::new(2, identity(), p.divergence).unwrap();
    for (i, (c, h)) in [(100, 100); 8]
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
        .enumerate()
    {
        let at = i as i64 * 60;
        let bar = hlc(h, c, c);
        let expected = shared
            .step(at, at + 60, Some((bar.high, bar.low, bar.close)))
            .unwrap();
        let frame = run.step(at, Some(bar)).unwrap();
        assert!(run.retained_capacity_bytes() <= run.reserved_capacity_bytes());
        assert_eq!(frame.divergences[0].active, expected.active);
        assert_eq!(frame.divergences[0].quality, expected.quality);
        if i == 14 {
            assert_eq!(frame.divergence_gate, ResistanceGate::Passed);
            assert_eq!(
                frame.divergences[0].active.as_ref().unwrap().direction,
                Direction::Bearish
            );
            assert_ne!(
                frame.divergences[1].quality,
                setups_indicators::Quality::Ready
            );
        }
        if i % 2 == 0 {
            run = ResistanceCore::from_checkpoint(
                &run.encode_checkpoint().unwrap(),
                &identity(),
                p.clone(),
                ResistanceLimits::default(),
            )
            .unwrap();
        }
    }
    p.require_divergence = false;
    let mut off = ResistanceCore::new(identity(), p, ResistanceLimits::default()).unwrap();
    assert_eq!(
        off.step(0, Some(hlc(100, 90, 95))).unwrap().divergence_gate,
        ResistanceGate::Bypassed
    );
}

#[test]
fn resource_failure_is_explicit_terminal_and_invalid_input_does_not_mutate() {
    let tiny = ResistanceLimits {
        max_retained_bytes: 1,
        ..Default::default()
    };
    assert!(matches!(
        ResistanceCore::new(identity(), params(), tiny),
        Err(ResistanceError::ResourceLimit { .. })
    ));
    let mut p = params();
    p.require_divergence = true;
    p.divergence_timeframes = vec![Timeframe::MINUTE, Timeframe::MONDAY_WEEK];
    let mut run = ResistanceCore::new(
        identity(),
        p,
        ResistanceLimits {
            max_evidence_items: 1,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        run.step(0, Some(hlc(90, 100, 95))),
        Err(ResistanceError::Indicator(Error::InvalidPrice))
    );
    assert_eq!(run.next_open_at(), 0);
    let error = run.step(0, Some(hlc(100, 90, 95))).unwrap_err();
    assert!(matches!(error, ResistanceError::ResourceLimit { .. }));
    assert_eq!(run.step(0, Some(hlc(100, 90, 95))), Err(error));
}

#[test]
fn all_shared_chart_divergence_timeframes_accept_exact_utc_alignment() {
    let mut p = params();
    p.require_divergence = true;
    p.divergence_timeframes = [60, 120, 300, 600, 900, 1800, 3600, 7200, 14400, 86400]
        .map(|seconds| Timeframe::Fixed {
            seconds,
            alignment_offset_seconds: 0,
        })
        .to_vec();
    p.divergence_timeframes
        .extend([Timeframe::MONDAY_WEEK, Timeframe::UtcCalendarMonth]);
    let mut source = identity();
    source.canonical_start = 1799971260; // midway through UTC buckets
    let mut run = ResistanceCore::new(source.clone(), p, ResistanceLimits::default()).unwrap();
    assert_eq!(
        run.step(source.canonical_start, Some(hlc(100, 90, 95)))
            .unwrap()
            .divergences
            .len(),
        12
    );
}

#[test]
fn full_state_checkpoint_parity_across_confirmation_split_and_partial_htf_pages() {
    let mut p = params();
    p.require_divergence = true;
    p.divergence = DivergenceParams {
        length: 3,
        left_bars: 1,
        right_bars: 1,
        max_lag: 0,
        min_multiplicity: 1,
        ..Default::default()
    };
    p.divergence_timeframes = vec![
        Timeframe::MINUTE,
        Timeframe::Fixed {
            seconds: 3600,
            alignment_offset_seconds: 0,
        },
    ];
    let limits = ResistanceLimits::default();
    let mut whole = ResistanceCore::new(identity(), p.clone(), limits).unwrap();
    let mut pages = ResistanceCore::from_checkpoint(
        &whole.encode_checkpoint().unwrap(),
        &identity(),
        p.clone(),
        limits,
    )
    .unwrap();
    for i in 0..180 {
        let bar = match i {
            0 => hlc(80, 70, 75),
            1 => hlc(100, 1, 80),
            2..=14 => hlc(90, 50, 80),
            15..=29 => hlc(85, 75, 80),
            30..=44 => hlc(70, 60, 65),
            45 => hlc(80, 78, 79),
            _ => hlc(65, 60, 62),
        };
        assert_eq!(
            whole.step(i * 60, Some(bar)).unwrap(),
            pages.step(i * 60, Some(bar)).unwrap()
        );
        if i < 6 || i % 7 == 0 || [44, 45, 59, 60].contains(&i) {
            let bytes = pages.encode_checkpoint().unwrap();
            pages =
                ResistanceCore::from_checkpoint(&bytes, &identity(), p.clone(), limits).unwrap();
            assert_eq!(pages.encode_checkpoint().unwrap(), bytes);
        }
    }
    assert_eq!(
        whole.encode_checkpoint().unwrap(),
        pages.encode_checkpoint().unwrap()
    );
}

#[test]
fn checkpoints_bind_source_versions_effective_params_and_preserve_sticky_gap() {
    let mut original = run();
    original.step(0, Some(hlc(100, 90, 95))).unwrap();
    original.step(60, None).unwrap();
    let bytes = original.encode_checkpoint().unwrap();
    let mut restored =
        ResistanceCore::from_checkpoint(&bytes, &identity(), params(), ResistanceLimits::default())
            .unwrap();
    let frame = restored.step(120, Some(hlc(100, 90, 95))).unwrap();
    assert_eq!(
        frame.readiness,
        ResistanceReadiness::HistoricalGap { from_at: 60 }
    );
    assert_eq!(frame.score, None);
    let mut wrong_identity = identity();
    wrong_identity.snapshot.push('2');
    assert!(matches!(
        ResistanceCore::from_checkpoint(
            &bytes,
            &wrong_identity,
            params(),
            ResistanceLimits::default()
        ),
        Err(ResistanceError::Indicator(Error::IncompatibleCheckpoint))
    ));
    let mut wrong_params = params();
    wrong_params.pivot_confirmation_minutes += 1;
    assert!(matches!(
        ResistanceCore::from_checkpoint(
            &bytes,
            &identity(),
            wrong_params,
            ResistanceLimits::default()
        ),
        Err(ResistanceError::Indicator(Error::IncompatibleCheckpoint))
    ));
    let mut envelope: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    envelope["format_version"] = serde_json::json!(999);
    assert!(matches!(
        ResistanceCore::from_checkpoint(
            &serde_json::to_vec(&envelope).unwrap(),
            &identity(),
            params(),
            ResistanceLimits::default()
        ),
        Err(ResistanceError::Indicator(Error::IncompatibleCheckpoint))
    ));
    for truncated in [&bytes[..0], &bytes[..bytes.len() - 1]] {
        assert!(
            ResistanceCore::from_checkpoint(
                truncated,
                &identity(),
                params(),
                ResistanceLimits::default()
            )
            .is_err()
        );
    }
}

#[test]
fn old_active_ray_survives_more_than_65536_minutes_with_bounded_state_and_resume() {
    let p = params();
    let limits = ResistanceLimits::default();
    let mut run = ResistanceCore::new(identity(), p.clone(), limits).unwrap();
    let budget = run.retained_capacity_bytes();
    for i in 0..65_540 {
        let bar = match i {
            0 => hlc(80, 70, 75),
            1 => hlc(100, 1, 80),
            _ => hlc(90, 60, 90),
        };
        let frame = run.step(i * 60, Some(bar)).unwrap();
        assert_eq!(run.retained_capacity_bytes(), budget);
        if i == 65_536 {
            run = ResistanceCore::from_checkpoint(
                &run.encode_checkpoint().unwrap(),
                &identity(),
                p.clone(),
                limits,
            )
            .unwrap();
        }
        if i == 65_539 {
            assert_eq!(frame.rays.len(), 1);
            assert_eq!(frame.rays[0].ray.anchor_at, 60);
            assert_eq!(frame.rays[0].minimum_low_at, 120);
            assert_eq!(frame.rays[0].age_score, 1);
            assert_eq!(frame.score, Some(2));
        }
    }
}
