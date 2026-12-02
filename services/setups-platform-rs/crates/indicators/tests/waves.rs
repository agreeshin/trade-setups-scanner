use setups_indicators::{
    Direction, DivergenceEnd, DivergenceParams, Fixed, Identity, Timeframe, WaveDivergence,
};

// Price wicks make the second and third highs higher despite the waning RSI.
fn wave_starts(minimum: u32, tail: &[(i64, i64)]) -> Vec<(usize, usize)> {
    let id = Identity {
        venue: "test".into(),
        instrument: "waves".into(),
        source: "hlc".into(),
        snapshot: "1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    };
    let p = DivergenceParams {
        length: 3,
        left_bars: 1,
        right_bars: 1,
        max_lag: 0,
        min_multiplicity: minimum,
        ..Default::default()
    };
    let mut engine = WaveDivergence::new(id, p).unwrap();
    let mut starts = Vec::new();
    let f = |v: i64| Fixed::from_units(i128::from(v) * Fixed::SCALE).unwrap();
    for (i, (c, h)) in [(100, 100); 8]
        .into_iter()
        .chain([
            (99, 99),
            (101, 101),
            (103, 103),
            (106, 106),
            (108, 108),
            (107, 107),
        ])
        .chain(tail.iter().copied())
        .enumerate()
    {
        let close = (i as i64 + 1) * 60;
        let result = engine
            .step(close - 60, close, Some((f(h), f(c), f(c))))
            .unwrap();
        if let Some(z) = result.active.filter(|z| z.start_at == close) {
            assert_eq!(z.direction, Direction::Bearish);
            assert_eq!(z.multiplicity, minimum);
            starts.push((i, z.anchor.price_at as usize / 60));
        }
    }
    starts
}

#[test]
fn early_breakout_requires_a_significant_single_anchor_and_prior_pullback() {
    assert_eq!(wave_starts(1, &[(107, 109)]), [(14, 12)]);
    assert!(wave_starts(1, &[(107, 108)]).is_empty());
    // The second confirmed wave is a valid continuation, but its own RSI
    // peak (~69.19) cannot seed an independent min=1 breakout.
    assert!(
        wave_starts(
            1,
            &[(105, 105), (106, 106), (107, 110), (106, 106), (106, 112)]
        )
        .is_empty()
    );
}

#[test]
fn three_wave_chain_requires_the_third_strict_high_and_its_confirmation() {
    let tail = [
        (105, 105),
        (106, 106),
        (107, 110),
        (106, 106),
        (105, 105),
        (106, 106),
        (106, 112),
        (106, 106),
    ];
    assert_eq!(wave_starts(3, &tail), [(21, 20)]);
    assert!(wave_starts(3, &tail[..7]).is_empty());
    let mut flat = tail;
    flat[6].1 = 110;
    assert!(wave_starts(3, &flat).is_empty());
}

#[test]
fn hourly_market_waves_keep_knowledge_time_direction_and_resume() {
    let data = include_str!("rsi-waves-market.tsv");
    for (symbol, start, from, to) in [
        ("FIGHTUSDT", 1793934000, 1795910400, 1796094000),
        ("ETHUSDT", 1793318400, 1794873600, 1795478400),
    ] {
        for mirror in [false, true] {
            let id = Identity {
                venue: "bybit".into(),
                instrument: symbol.into(),
                source: "linear".into(),
                snapshot: "market-regression".into(),
                timeframe: Timeframe::Fixed {
                    seconds: 3600,
                    alignment_offset_seconds: 0,
                },
                canonical_start: start,
            };
            let p = DivergenceParams::default();
            let mut run = WaveDivergence::new(id.clone(), p).unwrap();
            let mut resumed = run.clone();
            let mut opens = Vec::new();
            let mut ends = Vec::new();
            let mut count = 0;
            for line in data
                .lines()
                .filter(|l| l.split('\t').next() == Some(symbol))
            {
                let mut fields = line.split('\t').skip(1);
                let at: i64 = fields.next().unwrap().parse().unwrap();
                let mut price = || fields.next().unwrap().parse::<Fixed>().unwrap();
                let (h, l, c) = (price(), price(), price());
                let reflect =
                    |x: Fixed| Fixed::from_units(5000 * Fixed::SCALE - x.units()).unwrap();
                let input = Some(if mirror {
                    (reflect(l), reflect(h), reflect(c))
                } else {
                    (h, l, c)
                });
                let f = run.step(at, at + 3600, input).unwrap();
                if symbol == "FIGHTUSDT" && at + 3600 == 1796072400 {
                    let mut gap = run.clone();
                    let missing = gap.step(at + 3600, at + 7200, None).unwrap();
                    let ended = missing.ended.unwrap();
                    assert_eq!(ended.end_reason, Some(DivergenceEnd::Gap));
                    assert_eq!(ended.end_at, Some(at + 3600));
                    assert!(
                        gap.step(at + 7200, at + 10800, input)
                            .unwrap()
                            .active
                            .is_none()
                    );
                }
                assert_eq!(f, resumed.step(at, at + 3600, input).unwrap());
                if count % 41 == 0 || (1796058000..1796076000).contains(&at) {
                    resumed = WaveDivergence::from_checkpoint(
                        &resumed.encode_checkpoint().unwrap(),
                        &id,
                        p,
                    )
                    .unwrap();
                }
                count += 1;
                if (from..=to).contains(&(at + 3600)) {
                    if let Some(z) = f.active.filter(|z| z.start_at == at + 3600) {
                        opens.push(z);
                    }
                    if let Some(z) = f.ended {
                        ends.push(z);
                    }
                }
            }
            assert_eq!(count, 600);
            if symbol == "ETHUSDT" {
                assert!(opens.is_empty(), "{opens:?}");
                continue;
            }
            assert_eq!(opens.len(), 1, "{opens:?}");
            let z = &opens[0];
            assert_eq!(z.start_at, 1796072400);
            assert_eq!(z.anchor.price_at, 1796058000);
            assert_eq!(z.anchor.rsi_at, z.anchor.price_at);
            assert_eq!(z.multiplicity, 2);
            assert_eq!(
                z.direction,
                if mirror {
                    Direction::Bullish
                } else {
                    Direction::Bearish
                }
            );
            assert_eq!(ends.last().unwrap().end_at, Some(1796094000));
            assert_eq!(
                ends.last().unwrap().end_reason,
                Some(DivergenceEnd::Midline)
            );
        }
    }
}
