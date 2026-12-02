use setups_indicators::{
    Bar, Error, Fixed, Identity, MAX_WINDOW, PivotHighRay, PivotLimits, PivotParams, Quality, Ray,
    RayEvent, ScheduledPivotHighRay, Timeframe,
};
use std::mem::size_of;

fn fixed(n: u64) -> Fixed {
    Fixed::from_units(i128::from(n) * Fixed::SCALE).unwrap()
}

fn identity() -> Identity {
    Identity {
        venue: "venue".into(),
        instrument: "BTC-USD".into(),
        source: "canonical-1m-v1".into(),
        snapshot: "frozen-1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    }
}

fn params(left: u32, right: u32) -> PivotParams {
    PivotParams {
        left_minutes: left,
        right_minutes: right,
    }
}

fn run(left: u32, right: u32) -> PivotHighRay {
    PivotHighRay::new(identity(), params(left, right), PivotLimits::default()).unwrap()
}

fn bar(index: i64, high: u64) -> Bar {
    Bar {
        open_at: index * 60,
        close_at: (index + 1) * 60,
        high: fixed(high),
        close: fixed(1),
    }
}

fn input(highs: &[u64]) -> Vec<Bar> {
    highs
        .iter()
        .enumerate()
        .map(|(i, &high)| bar(i as i64, high))
        .collect()
}

fn confirmed(events: &[RayEvent]) -> Vec<Ray> {
    events
        .iter()
        .filter_map(|event| {
            if let RayEvent::Confirmed(ray) = event {
                Some(*ray)
            } else {
                None
            }
        })
        .collect()
}

#[test]
fn scheduled_confirmation_and_minute_invalidation_are_causal() {
    let mut run = ScheduledPivotHighRay::new(identity(), params(1, 1), PivotLimits::default(), 5).unwrap();
    for (i, high) in [1, 9, 1, 2, 1, 9].into_iter().enumerate() {
        let frame = run.step(bar(i as i64, high)).unwrap();
        match i {
            0..=3 => assert!(frame.events.is_empty()),
            4 => {
                let rays = confirmed(&frame.events);
                assert_eq!(rays.len(), 2);
                assert!(rays.iter().all(|ray| ray.available_at == 300));
                assert_eq!(run.active_rays().len(), 2);
            }
            5 => {
                assert_eq!(frame.events.len(), 2);
                assert!(frame.events.iter().all(|event| matches!(event, RayEvent::Ended { ray, available_at: 360 } if ray.ended_at == Some(300))));
                assert!(run.active_rays().is_empty());
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn confirmation_is_causal_and_anchors_use_explicit_open_times() {
    let bars = input(&[2, 4, 9, 5, 3, 2]);
    let mut run = run(2, 2);
    let frames: Vec<_> = bars.iter().map(|&bar| run.step(bar).unwrap()).collect();
    assert!(
        frames[..4]
            .iter()
            .all(|f| f.events.is_empty() && f.active_count == 0)
    );
    assert_eq!(
        frames[3].quality,
        Quality::Warmup {
            observed: 4,
            required: 5
        }
    );
    let peak = confirmed(&frames[4].events)[0];
    assert_eq!(
        (peak.anchor_at, peak.available_at, peak.price, peak.ended_at),
        (120, 300, fixed(9), None)
    );
    assert_eq!(frames[4].quality, Quality::Ready);
    assert!(frames[5].events.is_empty());
    assert_eq!(run.active_rays(), &[peak]);
    // Appending future input cannot retroactively end an owned earlier event.
    run.step(bar(6, 20)).unwrap();
    assert_eq!(confirmed(&frames[4].events)[0], peak);
    assert_eq!(peak.ended_at, None);
}

#[test]
fn equality_anywhere_on_either_side_disqualifies() {
    for highs in [
        [9, 4, 9, 4, 3],
        [2, 9, 9, 4, 3],
        [2, 4, 9, 9, 3],
        [2, 4, 9, 4, 9],
        [9; 5],
    ] {
        let mut run = run(2, 2);
        for bar in input(&highs) {
            assert!(run.step(bar).unwrap().events.is_empty());
        }
        assert_eq!(run.quality(), Quality::Ready);
        assert!(run.active_rays().is_empty());
    }
}

#[test]
fn independent_rays_are_not_replaced_and_end_on_first_equal_wick() {
    let mut run = run(1, 1);
    let frames: Vec<_> = input(&[2, 10, 3, 8, 2])
        .into_iter()
        .map(|bar| run.step(bar).unwrap())
        .collect();
    let high = confirmed(&frames[2].events)[0];
    let low = confirmed(&frames[4].events)[0];
    assert_eq!(run.active_rays(), &[high, low]);
    let ended = run.step(bar(5, 8)).unwrap(); // close=1, wick equals lower ray.
    assert_eq!(
        ended.events,
        vec![RayEvent::Ended {
            ray: Ray {
                ended_at: Some(300),
                ..low
            },
            available_at: 360
        }]
    );
    assert_eq!(run.active_rays(), &[high]);
    let ended = run.step(bar(6, 11)).unwrap(); // wick above higher ray.
    assert_eq!(
        ended.events,
        vec![RayEvent::Ended {
            ray: Ray {
                ended_at: Some(360),
                ..high
            },
            available_at: 420
        }]
    );
    assert!(run.active_rays().is_empty());
    assert!(
        run.step(bar(7, 1))
            .unwrap()
            .events
            .iter()
            .all(|e| !matches!(e, RayEvent::Ended { .. }))
    );
}

#[test]
fn simultaneous_ends_are_in_anchor_order_and_not_repeated() {
    let mut run = run(1, 1);
    for bar in input(&[2, 10, 3, 8, 2, 6, 1]) {
        run.step(bar).unwrap();
    }
    let rays = run.active_rays().to_vec();
    assert_eq!(rays.len(), 3);
    let frame = run.step(bar(7, 10)).unwrap();
    assert_eq!(frame.events.len(), 3);
    for (event, ray) in frame.events.iter().zip(rays) {
        assert_eq!(
            *event,
            RayEvent::Ended {
                ray: Ray {
                    ended_at: Some(420),
                    ..ray
                },
                available_at: 480
            }
        );
    }
    assert!(run.step(bar(8, 10)).unwrap().events.is_empty());
}

#[test]
fn defaults_and_maximum_window_confirm_at_the_exact_minute() {
    assert_eq!(PivotParams::default(), params(720, 720));
    for params in [PivotParams::default(), params(MAX_WINDOW, MAX_WINDOW)] {
        let mut run = PivotHighRay::new(identity(), params, PivotLimits::default()).unwrap();
        let left = i64::from(params.left_minutes);
        let full = left + i64::from(params.right_minutes) + 1;
        for index in 0..full + 10 {
            let frame = run
                .step(bar(index, if index == left { 9 } else { 2 }))
                .unwrap();
            if index < full - 1 {
                assert!(frame.events.is_empty());
            }
            if index == full - 1 {
                let ray = confirmed(&frame.events)[0];
                assert_eq!(ray.anchor_at, left * 60);
                assert_eq!(ray.available_at, full * 60);
            }
            assert!(run.pending_bars() <= full as usize);
            assert!(run.max_queue_len() <= full as usize);
        }
    }
    for params in [
        params(0, 1),
        params(1, 0),
        params(MAX_WINDOW + 1, 1),
        params(1, u32::MAX),
    ] {
        assert_eq!(
            PivotHighRay::new(identity(), params, PivotLimits::default()),
            Err(Error::InvalidParams)
        );
    }
    let mut wrong = identity();
    wrong.timeframe = Timeframe::Fixed {
        seconds: 300,
        alignment_offset_seconds: 0,
    };
    assert_eq!(
        PivotHighRay::new(wrong, params(1, 1), PivotLimits::default()),
        Err(Error::InvalidIdentity)
    );
}

#[test]
fn monotonic_queue_matches_an_independent_naive_strict_oracle() {
    // Many repeated equal highs, wrap/expire boundaries, asymmetric windows.
    let mut seed = 73_u64;
    let highs: Vec<u64> = (0..1200)
        .map(|_| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            seed % 29 + 1
        })
        .collect();
    for (left, right) in [(1, 1), (1, 7), (7, 1), (6, 9)] {
        let mut run = run(left, right);
        for (index, &high) in highs.iter().enumerate() {
            let frame = run.step(bar(index as i64, high)).unwrap();
            let expected = if index >= (left + right) as usize {
                let candidate = index - right as usize;
                let price = highs[candidate];
                ((index - (left + right) as usize)..=index)
                    .all(|i| i == candidate || highs[i] < price)
                    .then_some((candidate as i64 * 60, fixed(price)))
            } else {
                None
            };
            let actual = confirmed(&frame.events);
            assert_eq!(
                actual.first().map(|ray| (ray.anchor_at, ray.price)),
                expected,
                "left={left} right={right} index={index}"
            );
        }
    }
}

#[test]
fn every_split_serialized_restart_preserves_events_ids_quality_and_state() {
    let bars = input(&[2, 12, 3, 8, 8, 2, 10, 4, 9, 3, 6, 2, 11, 1]);
    for params in [params(1, 1), params(1, 3), params(3, 1), params(2, 2)] {
        let mut reference = PivotHighRay::new(identity(), params, PivotLimits::default()).unwrap();
        let expected: Vec<_> = bars
            .iter()
            .map(|&bar| reference.step(bar).unwrap())
            .collect();
        for split in 0..=bars.len() {
            let mut prefix = PivotHighRay::new(identity(), params, PivotLimits::default()).unwrap();
            let mut actual: Vec<_> = bars[..split]
                .iter()
                .map(|&bar| prefix.step(bar).unwrap())
                .collect();
            let bytes = prefix.encode_checkpoint().unwrap();
            let mut restored =
                PivotHighRay::from_checkpoint(&bytes, &identity(), params, PivotLimits::default())
                    .unwrap();
            assert_eq!(restored.encode_checkpoint().unwrap(), bytes);
            actual.extend(bars[split..].iter().map(|&bar| restored.step(bar).unwrap()));
            assert_eq!(actual, expected, "split={split} params={params:?}");
            assert_eq!(restored, reference);
            assert_eq!(restored.encode_checkpoint(), reference.encode_checkpoint());
        }
    }
}

#[test]
fn ids_bind_source_snapshot_instrument_venue_params_and_canonical_start() {
    let peak_id = |identity: Identity, params: PivotParams| {
        let mut run = PivotHighRay::new(identity.clone(), params, PivotLimits::default()).unwrap();
        let start = identity.canonical_start / 60;
        let mut result = None;
        for i in start..5 {
            for ray in confirmed(
                &run.step(bar(i, if i == 2 { 10 } else { 1 }))
                    .unwrap()
                    .events,
            ) {
                result = Some(ray.id);
            }
        }
        result.unwrap()
    };
    let original = peak_id(identity(), params(1, 1));
    assert_eq!(original, peak_id(identity(), params(1, 1)));
    let mut alternatives = Vec::new();
    let mut other = identity();
    other.source.push('2');
    alternatives.push(other);
    let mut other = identity();
    other.snapshot.push('2');
    alternatives.push(other);
    let mut other = identity();
    other.instrument.push('2');
    alternatives.push(other);
    let mut other = identity();
    other.venue.push('2');
    alternatives.push(other);
    let mut other = identity();
    other.canonical_start = 60;
    alternatives.push(other);
    for other in alternatives {
        assert_ne!(original, peak_id(other, params(1, 1)));
    }
    assert_ne!(original, peak_id(identity(), params(2, 1)));
    assert_ne!(original, peak_id(identity(), params(1, 2)));
}

#[test]
fn malformed_duplicate_reversed_gapped_input_never_mutates() {
    let mut run = run(1, 1);
    for bar in input(&[1, 10, 2]) {
        run.step(bar).unwrap();
    }
    let before = run.encode_checkpoint().unwrap();
    let mut invalid = vec![bar(0, 3), bar(2, 3), bar(4, 3)];
    let mut bad = bar(3, 3);
    bad.close_at += 1;
    invalid.push(bad);
    let mut bad = bar(3, 3);
    bad.open_at += 1;
    invalid.push(bad);
    let mut bad = bar(3, 3);
    bad.close = Fixed::ZERO;
    invalid.push(bad);
    let mut bad = bar(3, 3);
    bad.close = fixed(4);
    invalid.push(bad);
    for bar in invalid {
        assert!(run.step(bar).is_err());
        assert_eq!(run.encode_checkpoint().unwrap(), before);
    }
    let mut fresh = PivotHighRay::new(identity(), params(1, 1), PivotLimits::default()).unwrap();
    assert!(fresh.step(bar(1, 3)).is_err()); // cannot silently shift canonical start
}

#[test]
fn active_count_and_byte_limits_fail_explicitly_without_partial_mutation() {
    for limits in [
        PivotLimits {
            max_active_rays: 1,
            max_active_bytes: 10 * size_of::<Ray>(),
        },
        PivotLimits {
            max_active_rays: 10,
            max_active_bytes: size_of::<Ray>(),
        },
    ] {
        let mut run = PivotHighRay::new(identity(), params(1, 1), limits).unwrap();
        for bar in input(&[2, 10, 3, 8]) {
            run.step(bar).unwrap();
        }
        let before = run.encode_checkpoint().unwrap();
        assert_eq!(
            run.step(bar(4, 2)),
            Err(Error::ActiveLimit {
                required: 2,
                allowed: 1
            })
        );
        assert_eq!(run.encode_checkpoint().unwrap(), before);
        assert_eq!(run.active_rays()[0].price, fixed(10));
        run.step(bar(4, 10)).unwrap(); // same cursor can be retried
        assert!(run.active_rays().is_empty());
    }
}

#[test]
fn bounded_queues_allocations_clone_and_drop_survive_repeated_runs() {
    let params = params(17, 19);
    let limits = PivotLimits {
        max_active_rays: 3,
        max_active_bytes: 3 * size_of::<Ray>(),
    };
    for _ in 0..8 {
        let mut run = PivotHighRay::new(identity(), params, limits).unwrap();
        let bound = run.retained_capacity_bytes();
        for index in 0..1500 {
            run.step(bar(index, 5)).unwrap(); // worst queue size: all equal
            if index % 23 == 0 {
                run = run.clone();
            }
            assert!(run.pending_bars() <= 37);
            assert!(run.max_queue_len() <= 37);
            assert_eq!(run.retained_capacity_bytes(), bound);
        }
        assert_eq!(run.max_queue_len(), 37);
        drop(run); // ownership ends here, no global/cache/history retained
    }
}

#[test]
fn invalid_resource_and_identity_budgets_and_timestamp_overflow_are_atomic() {
    for limits in [
        PivotLimits {
            max_active_rays: 0,
            max_active_bytes: 1024,
        },
        PivotLimits {
            max_active_rays: PivotLimits::HARD_MAX_RAYS + 1,
            max_active_bytes: 1024,
        },
        PivotLimits {
            max_active_rays: 1,
            max_active_bytes: size_of::<Ray>() - 1,
        },
        PivotLimits {
            max_active_rays: 1,
            max_active_bytes: PivotLimits::HARD_MAX_BYTES + 1,
        },
    ] {
        assert_eq!(
            PivotHighRay::new(identity(), params(1, 1), limits),
            Err(Error::InvalidParams)
        );
    }
    let mut invalid = identity();
    invalid.snapshot = "x".repeat(129);
    assert_eq!(
        PivotHighRay::new(invalid, params(1, 1), PivotLimits::default()),
        Err(Error::InvalidIdentity)
    );
    let mut last = identity();
    last.canonical_start = i64::MAX - i64::MAX.rem_euclid(60);
    let mut run = PivotHighRay::new(last.clone(), params(1, 1), PivotLimits::default()).unwrap();
    let before = run.encode_checkpoint().unwrap();
    let invalid = Bar {
        open_at: last.canonical_start,
        close_at: i64::MAX,
        high: fixed(1),
        close: fixed(1),
    };
    assert_eq!(run.step(invalid), Err(Error::TimestampOverflow));
    assert_eq!(run.encode_checkpoint().unwrap(), before);
}
