use setups_indicators::{
    Direction, Divergence, DivergenceEnd, DivergenceFrame, DivergenceParams, Fixed, Identity,
    Timeframe,
};

fn identity() -> Identity {
    Identity {
        venue: "x".into(),
        instrument: "spot:test".into(),
        source: "fixture".into(),
        snapshot: "version1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    }
}
fn params(min: u32) -> DivergenceParams {
    DivergenceParams {
        length: 3,
        left_bars: 1,
        right_bars: 1,
        max_lag: 0,
        min_multiplicity: min,
        ..Default::default()
    }
}
fn feed(run: &mut Divergence, index: usize, close: i64, wick: i64, bull: bool) -> DivergenceFrame {
    let f = |v: i64| Fixed::from_units(i128::from(v) * Fixed::SCALE).unwrap();
    let hlc = if bull {
        (f(220 - close), f(220 - wick), f(220 - close))
    } else {
        (f(wick), f(close), f(close))
    };
    run.step(index as i64 * 60, (index + 1) as i64 * 60, Some(hlc))
        .unwrap()
}
#[test]
fn zones_open_at_knowledge_time_not_at_the_pivot_and_mirror_exactly() {
    for bull in [false, true] {
        for min in [1, 2] {
            let p = params(min);
            let mut run = Divergence::new(identity(), p).unwrap();
            let bars = [
                (100, 100),
                (102, 102),
                (101, 101),
                (106, 106),
                (108, 108),
                (107, 107),
                (110, 110),
                (109, 109),
                (109, 114),
                (101, 101),
            ];
            let frames: Vec<_> = bars
                .iter()
                .enumerate()
                .map(|(i, &(c, h))| feed(&mut run, i, c, h, bull))
                .collect();
            let first = if min == 1 { 6 } else { 7 };
            assert!(frames[..first].iter().all(|f| f.active.is_none()));
            let zone = frames[first].active.as_ref().unwrap();
            assert_eq!(zone.start_at, (first as i64 + 1) * 60);
            assert_eq!(zone.multiplicity, min);
            assert_eq!(
                zone.direction,
                if bull {
                    Direction::Bullish
                } else {
                    Direction::Bearish
                }
            );
            assert_eq!(zone.anchor.price_at, if min == 1 { 240 } else { 360 });
            assert_eq!(frames[8].active.as_ref().unwrap().anchor, zone.anchor);
            assert!(frames[9].active.is_none());
            assert_eq!(
                frames[9].ended.as_ref().unwrap().end_reason,
                Some(DivergenceEnd::Midline)
            );
            for split in 0..bars.len() {
                let mut prefix = Divergence::new(identity(), p).unwrap();
                for (i, &(c, h)) in bars[..split].iter().enumerate() {
                    assert_eq!(feed(&mut prefix, i, c, h, bull), frames[i]);
                }
                let mut resumed = Divergence::from_checkpoint(
                    &prefix.encode_checkpoint().unwrap(),
                    &identity(),
                    p,
                )
                .unwrap();
                for (i, &(c, h)) in bars.iter().enumerate().skip(split) {
                    assert_eq!(feed(&mut resumed, i, c, h, bull), frames[i]);
                }
            }
        }
    }
}
