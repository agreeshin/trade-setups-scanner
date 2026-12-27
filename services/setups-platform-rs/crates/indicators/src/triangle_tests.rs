use super::*;
use crate::{AtrWilder, GapReason, Quality};

fn f(n: i128) -> Fixed {
    Fixed::from_units(n * Fixed::SCALE).unwrap()
}
fn identity() -> Identity {
    Identity {
        venue: "test".into(),
        instrument: "abc".into(),
        source: "saved".into(),
        snapshot: "a".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    }
}
#[test]
fn directional_v1_wire_format() {
    use sha2::{Digest, Sha256};
    let p = DirectionalTriangles::<true>::default();
    let mut stream = p.stream(0).unwrap();
    stream.step(0, Some(TriangleMinute {
        open: Some(f(100)), high: f(102), low: f(98), close: f(101), volume: f(4),
    })).unwrap();
    let bytes = stream.encode_checkpoint(&identity()).unwrap();
    let hash = Sha256::new().chain_update(serde_json::to_vec(&p).unwrap()).chain_update(&bytes);
    assert_eq!(format!("{:x}", hash.finalize()), "fb17b4b1ae3ebbc313b2cb7c27d8631a8dcbe1d537e80cc01a6c39e6ea6a6f8f");
    let restored = TriangleStream::from_directional_checkpoint_for(&bytes, &identity(), &p, 60, "stream").unwrap();
    assert_eq!(restored.encode_checkpoint(&identity()).unwrap(), bytes);
}

#[test]
fn geometry_parameters_are_explicit_and_directional() {
    fn check<const B: bool>() {
        let mut p = GeometryTriangles::<B>::default();
        p.validate().unwrap();
        assert_eq!(p.pivot_windows().collect::<Vec<_>>(), [(2, 2), (3, 2), (4, 3), (6, 4)]);
        let mut json = serde_json::to_value(&p).unwrap();
        assert_eq!(serde_json::from_value::<GeometryTriangles<B>>(json.clone()).unwrap(), p);
        assert!(serde_json::from_value::<DirectionalTriangles<B>>(json.clone()).is_err());
        let old = serde_json::to_value(DirectionalTriangles::<B>::default()).unwrap();
        assert!(serde_json::from_value::<GeometryTriangles<B>>(old).is_err());
        json["leftBars"] = 256.into();
        json["touchAtr"] = 0.125.into();
        let large: GeometryTriangles<B> = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(large.params().touch_atr, 0.125);
        assert_eq!(large.pivot_windows().collect::<Vec<_>>(), [(256, 2)]);
        json[if B { "bearishAscending" } else { "bullishAscending" }] = true.into();
        assert!(serde_json::from_value::<GeometryTriangles<B>>(json).is_err());
        p.multi_scale = false;
        assert_eq!(p.pivot_windows().collect::<Vec<_>>(), [(2, 2)]);
        p.min_quality = 101;
        assert_eq!(p.validate(), Err(Error::InvalidParams));
    }
    check::<true>();
    check::<false>();
}

#[test]
fn stream_checkpoint_preserves_partial_frames_gaps_and_every_prefix() {
    let id = Identity { canonical_start: 60, ..identity() };
    let p = TriangleParams { timeframes: vec!["2m".into(), "1m".into(), "1M".into()], ..params() };
    let mut reference = TriangleStream::new(p.clone(), 60).unwrap();
    let mut resumed = reference.clone();
    for i in 0..36 {
        let at = (i + 1) * 60;
        let bytes = resumed.encode_checkpoint(&id).unwrap();
        resumed = TriangleStream::from_checkpoint(&bytes, &id, &p, at).unwrap();
        assert_eq!(resumed.next_open_at(), at);
        assert_eq!(resumed.encode_checkpoint(&id).unwrap(), reference.encode_checkpoint(&id).unwrap());
        let b = bar(i, Ascending);
        let row = (i != 17).then_some(TriangleMinute {
            open: Some(b.open), high: b.high, low: b.low, close: b.close, volume: b.volume,
        });
        assert_eq!(resumed.step(at,row).unwrap(), reference.step(at,row).unwrap());
        assert_eq!(resumed.has_gap(),reference.has_gap());
        assert_eq!(resumed.observed(),reference.observed());
    }
}

#[test]
fn stream_checkpoint_checks_binding_integrity_and_size() {
    let p = TriangleParams { timeframes: vec!["2m".into(),"1m".into()], ..params() };
    let id = identity();
    let mut run = TriangleStream::new(p.clone(), 0).unwrap();
    run.step(0,None).unwrap();
    let bytes = run.encode_checkpoint(&id).unwrap();
    let restore = |data: &[u8], source: &Identity, params: &TriangleParams, at| {
        TriangleStream::from_checkpoint(data,source,params,at).err()
    };
    let wrong_start = Identity {canonical_start:60,..id.clone()};
    assert_eq!(run.encode_checkpoint(&wrong_start),Err(Error::IncompatibleCheckpoint));
    for source in [wrong_start,Identity {snapshot:"later".into(),..id.clone()},Identity {instrument:"other".into(),..id.clone()}] {
        assert_eq!(restore(&bytes,&source,&p,60),Some(Error::IncompatibleCheckpoint));
    }
    let mut reordered = p.clone();
    reordered.timeframes.reverse();
    for other in [reordered,TriangleParams {atr_period:3,..p.clone()}] {
        assert_eq!(restore(&bytes,&id,&other,60),Some(Error::IncompatibleCheckpoint));
    }
    for at in [0,120] {
        assert_eq!(restore(&bytes,&id,&p,at),Some(Error::IncompatibleCheckpoint));
    }
    let mut corrupt = bytes.clone();
    let pos = corrupt.windows(15).position(|w| w == b"triangle-stream").unwrap();
    corrupt[pos] = b'T';
    assert_eq!(restore(&corrupt,&id,&p,60),Some(Error::ChecksumMismatch));
    assert_eq!(restore(&bytes[..bytes.len()-1],&id,&p,60),Some(Error::InvalidCheckpoint));
    assert_eq!(restore(&vec![0;crate::MAX_CHECKPOINT_BYTES+1],&id,&p,60),Some(Error::CheckpointTooLarge));
    assert!(TriangleEngine::from_checkpoint(&bytes,&id,&p).is_err());
    let legacy = TriangleEngine::new(p.clone()).unwrap().encode_checkpoint(&id).unwrap();
    assert!(restore(&legacy,&id,&p,0).is_some());
}

#[test]
fn minute_stream_matches_closed_frames_on_every_prefix() {
    let p = TriangleParams { timeframes: vec!["2m".into(), "1m".into()], ..params() };
    let mut stream = TriangleStream::new(p.clone(), 0).unwrap();
    let mut direct = TriangleEngine::new(p).unwrap();
    let mut detected = false;
    for i in 0..32 {
        let b = bar(i, Ascending);
        let at = i * 60;
        let minute = TriangleMinute { open: Some(b.open), high: b.high, low: b.low, close: b.close, volume: b.volume };
        let mut expected = Vec::new();
        if i % 2 == 1 {
            let a = bar(i - 1, Ascending);
            let pair = TriangleBar {
                open_at: at - 60, open: a.open, high: a.high.max(b.high), low: a.low.min(b.low),
                close: b.close, volume: Fixed::from_units(a.volume.units() + b.volume.units()).unwrap(),
            };
            expected.extend(direct.step("2m", at + 60, (i != 17).then_some(pair)).unwrap());
        }
        expected.extend(direct.step("1m", at + 60, (i != 17).then_some(b)).unwrap());
        let actual = stream.step(at, (i != 17).then_some(minute)).unwrap();
        assert_eq!(actual, expected);
        detected |= !actual.is_empty();
        if i == 17 { assert!(stream.has_gap()); }
    }
    assert!(detected);
}

#[test]
fn atr_seed_price_jump_smoothing_gap_and_restore() {
    let id = identity();
    let mut atr = AtrWilder::new(id.clone(), 2).unwrap();
    assert_eq!(atr.step(0, 60, Some((f(10), f(8), f(9)))).unwrap(), None);
    assert_eq!(
        atr.quality(),
        Quality::Warmup {
            observed: 1,
            required: 2
        }
    );
    let mut atr = AtrWilder::from_checkpoint(&atr.encode_checkpoint().unwrap(), &id, 2).unwrap();
    assert_eq!(
        atr.step(60, 120, Some((f(15), f(14), f(14)))).unwrap(),
        Some(f(4))
    );
    assert_eq!(
        atr.step(120, 180, Some((f(9), f(8), f(9)))).unwrap(),
        Some(f(5))
    );
    assert!(atr.step(240, 300, None).is_err());
    assert_eq!(atr.step(180, 240, None).unwrap(), None);
    assert_eq!(atr.quality(), Quality::Unavailable(GapReason::Missing));
    assert_eq!(
        atr.step(240, 300, Some((f(51), f(49), f(50)))).unwrap(),
        None
    );
    assert_eq!(
        atr.step(300, 360, Some((f(51), f(49), f(50)))).unwrap(),
        Some(f(2))
    );
    assert!(AtrWilder::from_checkpoint(&atr.encode_checkpoint().unwrap(), &id, 3).is_err());
}
fn params() -> TriangleParams {
    TriangleParams {
        timeframes: vec!["1m".into()],
        atr_period: 2,
        left_bars: 1,
        right_bars: 1,
        min_height_atr: 1.,
        min_wave_atr: 0.2,
        breakout_atr: 0.,
        ..Default::default()
    }
}
fn bar(i: i64, kind: TriangleKind) -> TriangleBar {
    let mut h = 102;
    let mut l = 98;
    if [2, 6, 10].contains(&i) {
        h = if kind == Ascending {
            120
        } else {
            120 - (i - 2)
        }
    }
    if [4, 8].contains(&i) {
        l = if kind == Descending {
            80
        } else {
            80 + (i - 4) * 2
        }
    }
    TriangleBar {
        open_at: i * 60,
        open: f(100),
        high: f(h.into()),
        low: f(l.into()),
        close: f(100),
        volume: f(1),
    }
}
fn feed(e: &mut TriangleEngine, i: i64, b: TriangleBar) -> Vec<Triangle> {
    e.step("1m", (i + 1) * 60, Some(b)).unwrap()
}
#[test]
fn oscillations_count_body_centers_not_wicks_and_resume_at_recognition() {
    let detect = |p: TriangleParams, swings: &[i64]| {
        let mut engine = TriangleEngine::new(p.clone()).unwrap();
        for i in 0..11 {
            let mut candle = bar(i, Symmetrical);
            if swings.contains(&i) {
                candle.open = if i == 4 || i == 8 { candle.low } else { candle.high };
            }
            assert!(feed(&mut engine, i, candle).is_empty());
        }
        let bytes = engine.encode_checkpoint(&identity()).unwrap();
        let mut restored = TriangleEngine::from_checkpoint(&bytes, &identity(), &p).unwrap();
        let mut last = bar(11, Symmetrical);
        last.close = f(101);
        let output = feed(&mut engine, 11, last);
        assert_eq!(feed(&mut restored, 11, last), output);
        output
    };
    let enabled = TriangleParams { require_oscillations: true, ..params() };
    let original = detect(params(), &[]);
    assert_eq!(original.len(), 1);
    assert!(detect(enabled.clone(), &[]).is_empty());
    assert!(detect(enabled.clone(), &[4, 8]).is_empty());
    // Two visits per side in ten candles, with middle candles between visits.
    let swings = [2, 4, 6, 8];
    assert_eq!(detect(enabled.clone(), &swings), original);
    assert!(detect(TriangleParams { min_transitions: 4, ..enabled.clone() }, &swings).is_empty());
    assert!(detect(TriangleParams { min_lower_third_pct: 20.1, ..enabled.clone() }, &swings).is_empty());
    assert!(detect(TriangleParams { min_upper_third_pct: 20.1, ..enabled }, &swings).is_empty());
}

#[test]
fn oscillation_defaults_and_limits() {
    let legacy: TriangleParams = serde_json::from_str(r#"{"minTouches":6}"#).unwrap();
    assert_eq!(legacy, TriangleParams { min_touches: 6, ..Default::default() });
    assert!(!legacy.require_oscillations);
    assert_eq!((legacy.min_upper_third_pct, legacy.min_lower_third_pct, legacy.min_transitions), (20., 20., 3));
    assert!(TriangleParams { min_lower_third_pct: 81., ..params() }.validate().is_err());
    assert!(TriangleParams { min_transitions: 512, ..params() }.validate().is_err());
}

#[test]
fn geometry_recognition_is_causal_and_checkpoint_continues() {
    for kind in [Ascending, Descending, Symmetrical] {
        let p = TriangleParams {
            min_compression_pct: 20.,
            ..params()
        };
        let mut engine = TriangleEngine::new(p.clone()).unwrap();
        for i in 0..11 {
            assert!(feed(&mut engine, i, bar(i, kind)).is_empty())
        }
        let mut restored = TriangleEngine::from_checkpoint(
            &engine.encode_checkpoint(&identity()).unwrap(),
            &identity(),
            &p,
        )
        .unwrap();
        let output = feed(&mut engine, 11, bar(11, kind));
        assert_eq!(output, feed(&mut restored, 11, bar(11, kind)));
        let first = &output[0];
        assert_eq!(first.kind, kind);
        assert_eq!(first.touches.len(), 5);
        assert_eq!(
            (
                first.available_at,
                first.start_at,
                first.state,
                first.direction
            ),
            (720, 120, Active, Neutral)
        );
        let bytes = engine.encode_checkpoint(&identity()).unwrap();
        let mut resumed = TriangleEngine::from_checkpoint(&bytes, &identity(), &p).unwrap();
        let wick = TriangleBar {
            high: f(145),
            ..bar(12, kind)
        };
        let next = feed(&mut engine, 12, wick);
        assert_eq!(next, feed(&mut resumed, 12, wick));
        assert_eq!(next[0].state, Active);
        let breakout = TriangleBar {
            high: f(145),
            close: f(140),
            ..bar(13, kind)
        };
        let after = feed(&mut engine, 13, breakout);
        assert_eq!(after[0].state, BreakoutUp);
        assert_eq!(after[0].direction, Bullish);
        assert_eq!(after[0].id, first.id);
        assert_eq!(after[0].touches, first.touches);
        assert_eq!(first.state, Active);
        assert_eq!(after[0].end_at, 840);
        assert_eq!(after[0].retest_at, None);
        let mut restored = TriangleEngine::from_checkpoint(
            &engine.encode_checkpoint(&identity()).unwrap(), &identity(), &p,
        ).unwrap();
        let away = TriangleBar { low: f(139), open_at: 840, ..breakout };
        let touch = TriangleBar { low: f(90), open_at: 900, ..breakout };
        let mut expected = after[0].clone();
        expected.retest_at = Some(960);
        for run in [&mut engine, &mut restored] {
            assert!(feed(run, 14, away).is_empty());
            assert_eq!(feed(run, 15, touch), [expected.clone()], "{kind:?}");
        }
        assert!(
            TriangleEngine::from_checkpoint(
                &bytes,
                &Identity {
                    snapshot: "b".into(),
                    ..identity()
                },
                &p
            )
            .is_err()
        );
    }
}
#[test]
fn internal_pullback_separates_two_resistance_touches() {
    // Bybit linear PORTALUSDT, 2026-12-08 02:00..16:30 UTC, 15m HLC in 1e-6.
    // Volume filters are off; the first 33 bars warm ATR and the pole window.
    let hlc = [
        (11194,11094,11120), (11130,11034,11120), (11255,11108,11230), (11232,10977,11001),
        (12694,10996,12338), (12539,11777,12081), (12154,11766,11838), (11895,11715,11715),
        (11770,11651,11658), (11741,11593,11646), (11974,11088,11266), (11409,11059,11205),
        (11231,11040,11086), (11107,10905,11033), (11056,10945,11011), (11242,10966,11232),
        (11280,11145,11172), (11270,11124,11226), (11230,11011,11070), (11094,11012,11042),
        (11154,11038,11145), (11166,11070,11102), (11112,10912,10970), (11045,10920,11034),
        (11076,10972,11048), (11086,10984,11017), (11122,11017,11059), (11088,11017,11060),
        (11156,11053,11151), (11241,11063,11074), (12275,11017,11681), (12390,11490,12239),
        (13400,12168,13082), (13423,12752,13032), (13144,12662,12806), (12808,12378,12433),
        (12486,12081,12138), (12353,12087,12137), (13341,12125,13217), (13280,13075,13132),
        (13254,13052,13137), (13233,13034,13206), (13224,13107,13119), (13186,12927,13173),
        (13266,12972,13091), (13299,13084,13150), (13237,13126,13181), (13326,13134,13142),
        (13213,12648,12846), (12956,12689,12697), (12807,12587,12596), (12701,12478,12660),
        (13207,12590,13026), (13173,12954,13066), (13143,12889,12942), (13104,12866,12965),
        (13137,12950,13137), (13162,12794,12805), (14534,12737,14456),
    ];
    let at = |i: i64| 1_796_695_200 + i * 900;
    let price = |v: i128| Fixed::from_units(v * 100).unwrap();
    let mut engine = TriangleEngine::new(TriangleParams {
        timeframes: vec!["15m".into()], ..Default::default()
    }).unwrap();
    for (i, (h, l, c)) in (0..).zip(hlc) {
        let b = TriangleBar { open_at: at(i), open: price(c), high: price(h), low: price(l), close: price(c), volume: f(1) };
        let out = engine.step("15m", at(i + 1), Some(b)).unwrap();
        if i < 53 {
            assert!(out.is_empty());
            continue;
        }
        assert_eq!(out.len(), 1, "bar {i}");
        let t = &out[0];
        assert_eq!((t.kind, t.direction, t.available_at), (Ascending, Bullish, at(54)));
        assert_eq!(t.pole.as_ref().map(|p| (p.start_at, p.end_at)), Some((at(23), at(33))));
        assert_eq!(t.pole.unwrap().end_price, price(13423));
        assert!((t.pole_ratio - 1.7500905985837791).abs() < 1e-9);
        assert_eq!(t.touches.iter().map(|t| t.at).collect::<Vec<_>>(), [33, 36, 38, 47, 51].map(at));
        assert_eq!(t.state, if i == 58 { BreakoutUp } else { Active });
        assert_eq!(t.end_at, at(i + 1));
    }
}

#[test]
fn pullback_must_be_inward_and_separate_both_touches() {
    let mut points = [80, 120, 100, 115, 90].map(|v| TriangleTouch { at: 0, side: Lower, price: f(v) });
    for (i, t) in points.iter_mut().enumerate() {
        t.at = i as i64 * 60;
        if i % 2 == 1 { t.side = Upper; }
    }
    let candidate = |p: &[TriangleTouch]| Stream::pullback(p, f(10).units() as f64, f(2).units() as f64);
    assert_eq!(candidate(&points), Some(2));
    points[2].price = f(108); // Only seven units back to the second high.
    assert_eq!(candidate(&points), None);
    points[2].price = f(70); // Outside support, never discard as an interior wave.
    assert_eq!(candidate(&points), None);
}

#[test]
fn parallel_channel_and_rising_wedge_are_not_triangles() {
    for wedge in [false, true] {
        let mut engine = TriangleEngine::new(params()).unwrap();
        for i in 0..12 {
            let mut b = bar(i, Ascending);
            // Same five alternating pivots. The wedge rises on both sides,
            // narrowing from 56 to 36 (36%), above the 25% threshold.
            if wedge && matches!(i, 2 | 6 | 10) {
                b.high = f(i128::from(120 + i - 2));
            }
            if matches!(i, 4 | 8) {
                b.low = f(if wedge { i128::from(70 + 3 * (i - 4)) } else { 80 });
            }
            assert!(feed(&mut engine, i, b).is_empty());
        }
        assert_eq!(engine.0.streams[0].pivots.len(), 5);
    }
}
#[test]
fn pole_filters_are_independent_mirrored_and_use_first_figure_body() {
    for bearish in [false, true] {
        let run = |p: TriangleParams, first_open, has_pole: bool| {
            let mut engine = TriangleEngine::new(p.clone()).unwrap();
            for i in 0..12 {
                let mut b = bar(i, Ascending);
                if i == 0 && has_pole {
                    b.open = f(20);
                    b.close = f(20);
                    b.low = f(19);
                    b.high = f(21);
                } else if i == 1 {
                    b.high = f(110);
                } else if i == 2 {
                    b.open = f(first_open);
                }
                if bearish {
                    let mirror = |v: Fixed| Fixed::from_units(f(200).units() - v.units()).unwrap();
                    (b.open, b.high, b.low, b.close) = (mirror(b.open), mirror(b.low), mirror(b.high), mirror(b.close));
                }
                if i == 10 {
                    engine = TriangleEngine::from_checkpoint(&engine.encode_checkpoint(&identity()).unwrap(), &identity(), &p).unwrap();
                }
                let out = feed(&mut engine, i, b);
                if i == 11 { return out.len(); }
                assert!(out.is_empty());
            }
            unreachable!()
        };
        // The first figure candle raises the peak from 110 to 120: height 100, midpoint 98.
        let depth = TriangleParams { require_pole_correction: true, max_pole_correction_pct: 21., ..params() };
        let body = TriangleParams { require_counter_candle: true, max_counter_candle_pct: 18., ..params() };
        assert_eq!(run(params(), 119, true), 1);
        assert_eq!(run(depth.clone(), 100, true), 0);
        assert_eq!(run(TriangleParams { max_pole_correction_pct: 22., ..depth.clone() }, 119, true), 1);
        assert_eq!(run(body.clone(), 118, true), 1);
        assert_eq!(run(body.clone(), 119, true), 0);
        assert_eq!(run(body, 100, false), 0);
        assert_eq!(run(depth, 100, false), 0);
    }
}

#[test]
fn confirmed_breakout_bar_can_start_the_next_triangle_after_restore() {
    for bearish in [false, true] {
        let p = TriangleParams { breakout_bars: 2, bullish: !bearish, bearish, ..params() };
        let mut engine = TriangleEngine::directional(p.clone()).unwrap();
        for i in 0..=22 {
            let mut b = bar(if i < 13 { i } else { i - 11 }, Ascending);
            b.open_at = i * 60;
            if i == 12 {
                b.high = f(126);
                b.close = f(125);
            } else if i >= 13 {
                let shift = |v: Fixed| Fixed::from_units(v.units() + f(30).units()).unwrap();
                (b.open, b.high, b.low, b.close) = (shift(b.open), shift(b.high), shift(b.low), shift(b.close));
            }
            if bearish {
                let mirror = |v: Fixed| Fixed::from_units(f(200).units() - v.units()).unwrap();
                (b.open, b.high, b.low, b.close) = (mirror(b.open), mirror(b.low), mirror(b.high), mirror(b.close));
            }
            let out = feed(&mut engine, i, b);
            if i == 13 {
                assert_eq!(out[0].state, if bearish { BreakoutDown } else { BreakoutUp });
                let bytes = engine.encode_frames(&identity(), "shared", &[14]).unwrap();
                engine = TriangleEngine::restore_frames(&bytes, &identity(), "shared", &p).unwrap().0;
            }
            if (13..22).contains(&i) {
                assert_eq!(engine.0.streams[0].breakout_open, Some(13 * 60));
            }
            if i == 22 {
                assert_eq!(out.last().map(|t| (t.start_at, t.state)), Some((13 * 60, Active)));
            }
        }
    }
}

#[test]
fn pole_direction_filters_and_missing_data() {
    for (enabled, gap) in [(true, false), (false, false), (true, true)] {
        let mut e = TriangleEngine::new(TriangleParams {
            require_pole: true,
            bullish: enabled,
            ..params()
        })
        .unwrap();
        let mut all = vec![];
        for i in 0..12 {
            let b = if i == 0 {
                TriangleBar {
                    high: f(21),
                    low: f(19),
                    close: f(20),
                    ..bar(i, Ascending)
                }
            } else {
                bar(i, Ascending)
            };
            all.extend(
                e.step("1m", (i + 1) * 60, (!(gap && i == 7)).then_some(b))
                    .unwrap(),
            );
        }
        assert_eq!(all.len(), usize::from(enabled && !gap));
        if let Some(t) = all.first() {
            assert_eq!(t.direction, Bullish);
            assert!(t.pole.is_some());
        }
    }
}
#[test]
fn retained_capacity_plateaus_with_active_tracking() {
    use std::mem::size_of;

    let frames = [("1m", 1), ("15m", 15), ("1h", 60)];
    let p = TriangleParams {
        timeframes: frames.map(|(tf, _)| tf.to_owned()).to_vec(),
        min_compression_pct: 20.,
        ..params()
    };
    let mut engine = TriangleEngine::new(p.clone()).unwrap();
    let mut resumed: Option<TriangleEngine> = None;
    let mut figures = 0;
    let mut previous = 0;
    let mut baseline = None;
    // Same phase on every TF, 12 minutes into a new 1m pattern.
    for cycles in [2, 10, 20] {
        let horizon = cycles * 256 * 60 + 12;
        let before = figures;
        for minute in previous + 1..=horizon {
            for (tf, scale) in frames {
                if minute % scale != 0 { continue; }
                let i = minute / scale - 1;
                let mut b = bar(i % 256, Ascending);
                b.open_at = i * scale * 60;
                let out = engine.step(tf, minute * 60, Some(b)).unwrap();
                figures += out.iter().filter(|t| t.available_at == minute * 60).count();
                if let Some(other) = &mut resumed {
                    assert_eq!(out, other.step(tf, minute * 60, Some(b)).unwrap());
                }
            }
        }
        previous = horizon;
        assert!(figures > before);
        let run = &engine.0;
        let inline = size_of::<TriangleEngine>();
        let streams = run.streams.capacity() * size_of::<Stream>();
        let params = run.params.timeframes.capacity() * size_of::<String>()
            + run.params.timeframes.iter().map(String::capacity).sum::<usize>();
        let (mut bars, mut pivots, mut tracking) = (0, 0, 0);
        for s in &run.streams {
            assert_eq!(s.bars.len(), p.max_bars + p.max_pole_bars);
            bars += s.bars.capacity() * size_of::<TriangleBar>();
            pivots += s.pivots.capacity() * size_of::<TriangleTouch>();
            // Tracking itself is inline in Stream; count only its owned buffers.
            if let Some(t) = &s.tracking {
                let f = &t.figure;
                tracking += f.id.capacity() + f.timeframe.capacity()
                    + f.touches.capacity() * size_of::<TriangleTouch>();
            }
        }
        assert!(tracking > 0 && run.streams[0].pivots.len() >= 5);
        let heap = streams + params + bars + pivots + tracking;
        eprintln!("minutes={horizon} figures={figures} inline={inline} streams={streams} params={params} bars={bars} pivots={pivots} tracking={tracking} heap_capacity={heap}");
        let fixed = (streams, params, bars, pivots);
        assert_eq!(*baseline.get_or_insert(fixed), fixed);
        // Decimal timestamps in IDs may gain digits as the series advances.
        assert!(tracking <= frames.len() * (5 * size_of::<TriangleTouch>() + 128));
        if cycles == 10 {
            let bytes = engine.encode_checkpoint(&identity()).unwrap();
            resumed = Some(TriangleEngine::from_checkpoint(&bytes, &identity(), &p).unwrap());
        }
    }
    assert_eq!(engine.encode_checkpoint(&identity()).unwrap(),
        resumed.unwrap().encode_checkpoint(&identity()).unwrap());
}

#[test]
fn directional_selection_precedes_cross_frame_reservations() {
    for (bull, expected) in [(true, Bullish), (false, Bearish)] {
        for earlier in ["neutral", "opposite", "disabled", "enabled"] {
            let p = TriangleParams {
                timeframes: vec!["2m".into(), "1m".into()],
                bullish: bull, bearish: !bull,
                bullish_descending: false, bearish_descending: false,
                min_compression_pct: 20., ..params()
            };
            let mut e = TriangleEngine::new(p).unwrap();
            e.1 = Some(vec![None; 2]);
            let mut events = Vec::new();
            for minute in 1..=24 {
                for (tf, scale) in [("2m", 2), ("1m", 1)] {
                    if minute % scale != 0 { continue; }
                    let i = minute / scale - 1;
                    let j = if scale == 1 { i - 12 } else { i };
                    let mut b = bar(j, if scale == 2 && earlier == "disabled" { Descending } else { Ascending });
                    b.open_at = i * scale * 60;
                    if i == 0 && (scale == 1 || earlier != "neutral") {
                        let price = if bull ^ (scale == 2 && earlier == "opposite") { f(20) } else { f(180) };
                        b.open = price; b.high = price; b.low = price; b.close = price;
                    }
                    events.extend(e.step(tf, minute * 60, Some(b)).unwrap());
                }
            }
            assert_eq!(events.len(), 1, "{expected:?} {earlier}: {events:?}");
            assert_eq!(events[0].direction, expected);
            assert_eq!(events[0].timeframe, if earlier == "enabled" { "2m" } else { "1m" });
        }
    }
}

#[test]
fn bounded_warmup_is_per_timeframe_and_includes_cross_frame_gap() {
    let p = TriangleParams {
        timeframes: vec!["4h".into(), "15m".into()],
        max_pole_bars: 12,
        max_bars: 180,
        atr_period: 14,
        gap_left_minutes: 60,
        gap_right_minutes: 60,
        ..params()
    };
    let target = 1_797_734_220; // 2026-12-20 02:37:00 UTC
    let frames = p.warmup_frames(target).unwrap();
    let expected_bars = u32::try_from(p.max_bars + p.max_pole_bars).unwrap();
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].timeframe, "4h");
    assert_eq!(frames[0].bars, expected_bars);
    assert_eq!(frames[0].start_unix, 1_794_960_000); // 2026-11-18 00:00:00 UTC
    assert_eq!(frames[1].timeframe, "15m");
    assert_eq!(frames[1].bars, expected_bars);
    assert_eq!(frames[1].start_unix, 1_797_553_800); // 2026-12-18 00:30:00 UTC
    assert!(TriangleParams { timeframes: vec!["1m".into()], ..p }.warmup_frames(target).is_ok());
}

#[test]
fn bounded_warmup_uses_atr_period_when_it_exceeds_triangle_and_pole() {
    let p = TriangleParams {
        timeframes: vec!["1m".into()],
        max_bars: 8,
        max_pole_bars: 4,
        atr_period: 14,
        ..params()
    };
    let frames = p.warmup_frames(60).unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].bars, p.atr_period);
}

#[test]
fn ordered_tie_break_and_bounded_streams() {
    for order in [["2m", "1m"], ["1m", "2m"]] {
        let mut e = TriangleEngine::new(TriangleParams {
            timeframes: order.map(str::to_owned).to_vec(),
            ..params()
        })
        .unwrap();
        let mut all = vec![];
        for minute in 1..=24 {
            for tf in order {
                let scale = if tf == "1m" { 1 } else { 2 };
                if minute % scale != 0 {
                    continue;
                }
                let i = minute / scale - 1;
                let mut b = bar(if scale == 1 { i - 12 } else { i }, Ascending);
                b.open_at = i * scale * 60;
                all.extend(e.step(tf, minute * 60, Some(b)).unwrap());
            }
        }
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].timeframe, order[0]);
        assert!(e.step(order[0], 1440, None).is_err());
    }
    let mut e = TriangleEngine::new(params()).unwrap();
    for i in 0..10_000 {
        feed(&mut e, i, bar(i, Ascending));
    }
    assert!(e.0.streams[0].bars.len() <= 210);
    assert!(e.0.streams[0].pivots.len() <= 180);
}
