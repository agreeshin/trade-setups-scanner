use setups_indicators::{Direction, Fixed, ImbalanceEngine, ImbalanceLimits};

fn p(value: &str) -> Fixed {
    value.parse().unwrap()
}

#[test]
fn imbalance_forms_at_third_close_and_only_intersection_retires() {
    for bearish in [false, true] {
        let periods = vec!["15m".to_owned(), "1h".to_owned()];
        let mut engine = ImbalanceEngine::new(periods.clone(), p("1")).unwrap();
        for i in 0..45 {
            let first = (p("100"), p("98"));
            let third = (p("103"), p("101"));
            let bar = match (i / 15, bearish) {
                (0, false) | (2, true) => first,
                (2, false) | (0, true) => third,
                _ => (p("102"), p("99")),
            };
            assert!(engine.step(i * 60, Some(bar)).unwrap().is_empty());
            if i < 44 {
                assert_eq!(engine.active_count(), 0);
            }
        }
        let zones = engine.active();
        assert_eq!(zones.len(), 1);
        let zone = &zones[0];
        assert_eq!(
            zone.direction,
            if bearish {
                Direction::Bearish
            } else {
                Direction::Bullish
            }
        );
        assert_eq!(
            (&zone.timeframe[..], zone.start_at, zone.end_at),
            ("15m", 2700, None)
        );
        assert_eq!((zone.lower, zone.upper), (p("100"), p("101")));
        assert!(
            engine
                .step(2700, Some((p("103"), p("101"))))
                .unwrap()
                .is_empty()
        );
        let closed = engine.step(2760, Some((p("100.75"), p("100.25")))).unwrap();
        assert_eq!(closed.len(), 1);
        assert_eq!(
            (closed[0].lower, closed[0].upper, closed[0].end_at),
            (p("100.25"), p("100.75"), Some(2820))
        );
        assert_eq!(engine.active_count(), 2);
        assert!(
            engine
                .step(2820, Some((p("100.75"), p("100.25"))))
                .unwrap()
                .is_empty()
        );
        let mut restored = ImbalanceEngine::from_checkpoint(
            &engine.encode_checkpoint().unwrap(),
            periods,
            p("1"),
            ImbalanceLimits::default(),
        )
        .unwrap();
        let fill = Some((p("105"), p("95")));
        let last = engine.step(2880, fill).unwrap();
        assert_eq!(restored.step(2880, fill).unwrap(), last);
        assert_eq!(last.len(), 2);
        assert!(last.iter().all(|z| z.start_at == 2700
            && z.end_at == Some(2940)
            && z.original_lower == p("100")
            && z.original_upper == p("101")));
        assert!(engine.active().is_empty());
    }
}

#[test]
fn imbalance_skips_equal_edges_subthreshold_and_incomplete_triples() {
    for (third, gap) in [("100", false), ("100.99999999", false), ("110", true)] {
        let mut engine = ImbalanceEngine::new(vec!["15m".to_owned()], p("1")).unwrap();
        for i in 0..45 {
            let v = if i < 30 { p("100") } else { p(third) };
            assert!(
                engine
                    .step(i * 60, (!(gap && i == 16)).then_some((v, v)))
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(engine.active().is_empty());
    }
}
