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
