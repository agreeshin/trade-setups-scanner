use super::super::tests::{candidates, input, options, plan};
use super::*;
use setups_analytics::{OhlcCandle, aggregate_limit_outcomes};

pub(super) fn analytics_input() -> ResistanceStudyInput {
    let mut input = input();
    input.instruments[0].candles = input.instruments[0]
        .bars
        .iter()
        .map(|b| OhlcCandle {
            open_time_unix: b.open_time_unix,
            open: b.close.parse().unwrap(),
            high: b.high.parse().unwrap(),
            low: b.low.parse().unwrap(),
            close: b.close.parse().unwrap(),
        })
        .collect();
    input
}
pub(super) fn spec() -> ResistanceResearchSpec {
    ResistanceResearchSpec {
        analytics: AnalyticsParams {
            cluster_enabled: false,
            ..Default::default()
        },
        setup_maturity: 0.0,
        tp_levels: vec![0.5, 2.0],
        sl_levels: vec![0.5, 2.0],
        horizon_minutes: 10,
        min_closed_per_cell: 1,
        required_setup_count: 0,
    }
}
pub(super) fn run(
    input: &ResistanceStudyInput,
    spec: &ResistanceResearchSpec,
    options: &ResistanceBatchOptions,
) -> ResistanceResearchResult {
    evaluate_resistance_research_batch(
        input,
        &plan(),
        &candidates(),
        options,
        spec,
        &ResistanceResearchLimits::default(),
        &CancelToken::new(),
        |_| {},
    )
    .unwrap()
}

#[test]
fn resistance_research_mean_matrix_matches_scalar_analytics_for_every_short_candidate() {
    let input = analytics_input();
    let spec = spec();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let result = run(&input, &spec, &options);
    assert_eq!(result.progress.detector.core_steps, 52);
    for (raw, score) in result.detector.candidates.iter().zip(&result.scores) {
        assert_eq!(raw.id, score.candidate_id);
        let rows: Vec<_> = raw.instruments[0].analytics_setups().collect();
        assert_eq!(score.eligible_setup_count, rows.len());
        for cell in &score.matrix {
            let outcomes = rows
                .iter()
                .map(|setup| {
                    evaluate_limit(EvaluateLimitOptions {
                        candles: &input.instruments[0].candles,
                        setup,
                        direction: TradeDirection::Short,
                        tp_pct: cell.tp_pct,
                        sl_pct: cell.sl_pct,
                        time_shift_minutes: 0,
                        horizon_minutes: 10,
                    })
                })
                .collect::<Vec<_>>();
            let scalar = aggregate_limit_outcomes(&outcomes, cell.sl_pct);
            assert_eq!(cell.tp_count, scalar.tp_count);
            assert_eq!(cell.sl_count, scalar.sl_count);
            assert_eq!(cell.unclosed_count, scalar.unclosed_count);
            assert_eq!(cell.no_data_count, scalar.no_data_count);
            assert_eq!(cell.avg_move_pct, scalar.avg_move_pct);
            assert_eq!(cell.risk_expectancy, scalar.risk_expectancy);
        }
        assert_eq!(score.mean_score, crate::score_matrix(&score.matrix, 1));
    }
    assert!(result.progress.outcome_evaluations > 0);
    assert!(result.best_candidate_index.is_some());
}

#[test]
fn resistance_research_manual_maturity_and_causal_raw_bootstrap_have_distinct_native_selection() {
    let input = analytics_input();
    let mut spec = spec();
    spec.analytics.cluster_enabled = true;
    spec.setup_maturity = 0.5;
    let independent = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let manual = run(&input, &spec, &independent);
    for (raw, score) in manual.detector.candidates.iter().zip(&manual.scores) {
        let rows: Vec<_> = raw.instruments[0].analytics_setups().collect();
        assert_eq!(
            score.cluster_selected_count,
            select_by_maturity(&rows, 0.5, 480 * 60).rows.len()
        );
    }
    spec.setup_maturity = 0.0;
    let causal = run(
        &input,
        &spec,
        &options(ResistanceBootstrap::CausalWarmup {
            emission_floor: 2820,
        }),
    );
    let mut witnessed_suppression = false;
    for (raw, score) in causal.detector.candidates.iter().zip(&causal.scores) {
        let report = &raw.instruments[0];
        let mut cluster = CausalCluster::new(480 * 60, report.previous_raw_close_unix).unwrap();
        let expected = report
            .setups
            .iter()
            .filter(|s| cluster.observe_raw(s.close_time_unix).unwrap())
            .count();
        assert_eq!(score.cluster_selected_count, expected);
        if report.previous_raw_close_unix.is_some() && !report.setups.is_empty() && expected == 0 {
            witnessed_suppression = true;
        }
    }
    assert!(witnessed_suppression);
}

#[test]
fn resistance_research_frequency_uses_entry_eligible_population_and_exact_integer_requirement() {
    let input = analytics_input();
    let mut spec = spec();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let ordinary = run(&input, &spec, &options);
    spec.required_setup_count = usize::MAX;
    let gated = run(&input, &spec, &options);
    assert!(ordinary.scores.iter().any(|s| s.mean_score.is_some()));
    assert!(gated.scores.iter().all(|s| s.mean_score.is_none()));
    assert!(gated.best_candidate_index.is_none());
    spec.required_setup_count = 0;
    spec.analytics.price_change_pct = Some(1000.0);
    let filtered = run(&input, &spec, &options);
    assert!(
        filtered
            .scores
            .iter()
            .all(|s| s.eligible_setup_count == 0 && s.mean_score.is_none())
    );
    assert!(
        filtered
            .scores
            .iter()
            .any(|s| s.matrix.iter().any(|c| c.price_change_filtered_count > 0))
    );
    spec.analytics.price_change_pct = None;
    spec.analytics.time_shift_minutes = 100;
    let missing = run(&input, &spec, &options);
    assert!(missing.scores.iter().all(|s| s.eligible_setup_count == 0));
    assert!(
        missing
            .scores
            .iter()
            .any(|s| s.matrix.iter().any(|c| c.no_data_count > 0))
    );
}

#[test]
fn resistance_research_binds_analytics_candles_and_spec_without_reinterpreting_detector_hlc() {
    let input = analytics_input();
    let spec = spec();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let original = run(&input, &spec, &options);
    let mut changed = input.clone();
    changed.instruments[0].candles[50].high += 20.0;
    let updated = run(&changed, &spec, &options);
    assert_ne!(original.research_hash, updated.research_hash);
    assert_eq!(
        original.detector.candidates[0].instruments[0].setups,
        updated.detector.candidates[0].instruments[0].setups
    );
    let mut other = spec.clone();
    other.tp_levels = vec![1.0];
    assert_ne!(
        original.research_hash,
        run(&input, &other, &options).research_hash
    );
}

#[test]
fn manual_short_first_touch_matches_scalar_grid_and_original() {
    use setups_analytics::AnalyticsSetup;
    let setup = AnalyticsSetup {
        exchange_code: "test".into(),
        category: "linear".into(),
        symbol: "TEST".into(),
        open_time_unix: 60,
        close_time_unix: 120,
        close_price: "100".into(),
    };
    let bar = |t, spread: f64| OhlcCandle {
        open_time_unix: t,
        open: 100.,
        close: 100.,
        high: 100. + spread,
        low: 100. - spread,
    };
    let levels = (1..=9).map(f64::from).collect::<Vec<_>>();
    for (second, horizon, cutoff) in [(180, 2, 240), (240, 2, 300), (180, 1, 240), (180, 3, 240)] {
        for (high, low) in [(110., 90.), (105., 98.), (100., 95.), (100., 100.)] {
            let candles = [
                bar(60, 20.),
                OhlcCandle {
                    high,
                    low,
                    ..bar(120, 0.)
                },
                bar(second, 6.),
            ];
            let cancel = CancelToken::new();
            let prefix = observed_prefix(&candles, 60, horizon, cutoff, &cancel, 0, None).unwrap();
            let mut visits = 0;
            for axis in [&levels[..], &levels[4..5]] {
                let mut hits = ShortTouches::new(
                    100.,
                    &ResistanceResearchSpec {
                        tp_levels: axis.to_vec(),
                        sl_levels: axis.to_vec(),
                        ..spec()
                    },
                );
                let observed = observed_prefix(
                    &candles,
                    60,
                    horizon,
                    cutoff,
                    &cancel,
                    0,
                    Some((&mut hits, &mut visits, 4)),
                )
                .unwrap();
                for i in 0..axis.len() {
                    for j in 0..axis.len() {
                        let expected = evaluate_limit(EvaluateLimitOptions {
                            candles: &candles[..prefix.end_index],
                            setup: &setup,
                            direction: TradeDirection::Short,
                            tp_pct: axis[i],
                            sl_pct: axis[j],
                            time_shift_minutes: 0,
                            horizon_minutes: horizon,
                        });
                        let actual = hits.outcome(i * axis.len() + j);
                        if actual.0 == LimitStatus::Unclosed {
                            assert_eq!(
                                (observed.gap, observed.expired),
                                (prefix.gap, prefix.expired)
                            );
                        }
                        assert_eq!(actual, (expected.status, expected.close_time_unix));
                    }
                }
            }
            let scans = if high == 110. || horizon == 1 {
                2
            } else if high == 105. || low == 95. {
                3
            } else {
                4
            };
            assert_eq!(visits, scans);
        }
    }
}

#[test]
fn manual_short_overlapping_windows_match_individual_prefixes() {
    fn sweep(
        candles: &[OhlcCandle],
        entries: &[usize],
        spec: &ResistanceResearchSpec,
        cutoff: i64,
        cancel: &CancelToken,
        used: &mut u64,
        limit: u64,
    ) -> Result<Vec<(ShortTouches, ObservedPrefix)>> {
        sweep_short(
            candles,
            entries,
            spec,
            cutoff,
            cancel,
            0,
            used,
            limit,
            &mut (0, 0),
        )
    }

    let cancel = CancelToken::new();
    let levels: Vec<_> = (1..=9).map(f64::from).collect();
    let mut candles: Vec<_> = (0..=10_980)
        .map(|i| OhlcCandle {
            open_time_unix: i * 60,
            open: 100.,
            close: 100.,
            high: 100.,
            low: 100.,
        })
        .collect();
    let entries: Vec<_> = (0..10).map(|i| i * 100).collect();
    for (horizon, cutoff) in [(10_080, 10_981 * 60), (4, 600), (4, 660), (1, 600)] {
        if horizon == 4 && candles.len() > 10 {
            candles.truncate(10);
            candles[2].low = 97.;
            candles[3].high = 110.;
            candles[3].low = 90.;
            candles[6].close = 101.;
            candles[6].high = 101.;
            candles.remove(5);
        }
        let starts = if horizon == 10_080 {
            &entries[..]
        } else {
            &[0, 1, 3, 4, 5, 6, 8][..]
        };
        let (mut separate, mut shared) = (0, 0);
        for axis in [&levels[..], &levels[4..5]] {
            let grid = ResistanceResearchSpec {
                tp_levels: axis.to_vec(),
                sl_levels: axis.to_vec(),
                horizon_minutes: horizon,
                ..spec()
            };
            let rows = sweep(
                &candles,
                starts,
                &grid,
                cutoff,
                &cancel,
                &mut shared,
                21_960,
            )
            .unwrap();
            assert_eq!(rows.len(), starts.len());
            for (&idx, (hits, p)) in starts.iter().zip(rows) {
                let mut reference = ShortTouches::new(candles[idx].close, &grid);
                let q = observed_prefix(
                    &candles,
                    candles[idx].open_time_unix,
                    horizon,
                    cutoff,
                    &cancel,
                    0,
                    Some((&mut reference, &mut separate, u64::MAX)),
                )
                .unwrap();
                assert_eq!(
                    (hits.start_index, p.end_index, p.gap, p.expired),
                    (reference.start_index, q.end_index, q.gap, q.expired)
                );
                for cell in 0..axis.len().pow(2) {
                    assert_eq!(hits.outcome(cell), reference.outcome(cell));
                }
            }
            if horizon == 10_080 && axis.len() == 1 {
                assert_eq!((separate, shared), (201_600, 21_960));
                let mut paid = 10_980;
                assert!(matches!(
                    sweep(&candles, starts, &grid, cutoff, &cancel, &mut paid, 21_959),
                    Err(ResistanceEvaluationError::ResourceLimit {
                        resource: "reserved_candle_visits",
                        requested: 21_960,
                        limit: 21_959
                    })
                ));
                assert_eq!(paid, 21_959);
            }
        }
        if horizon == 4 {
            assert_eq!(shared, 16);
        }
    }
    cancel.cancel();
    let mut paid = 0;
    assert!(matches!(
        sweep(&candles, &[0], &spec(), 600, &cancel, &mut paid, 0),
        Err(ResistanceEvaluationError::Cancelled { .. })
    ));
    assert_eq!(paid, 0);
}

#[test]
fn manual_short_scan_charges_gap_and_respects_remaining_budget_and_cancel() {
    let candles = analytics_input().instruments.remove(0).candles;
    let cancel = CancelToken::new();
    let mut used = 0;
    let mut hits = ShortTouches::new(100., &spec());
    let mut scan = |limit| {
        observed_prefix(
            &candles[3..],
            60,
            10,
            600,
            &cancel,
            0,
            Some((&mut hits, &mut used, limit)),
        )
    };
    assert!(scan(1).unwrap().gap);
    assert!(matches!(
        scan(1),
        Err(ResistanceEvaluationError::ResourceLimit {
            resource: "reserved_candle_visits",
            requested: 2,
            limit: 1,
        })
    ));
    cancel.cancel();
    assert!(matches!(
        scan(2),
        Err(ResistanceEvaluationError::Cancelled { .. })
    ));
    assert_eq!(used, 1);
}

#[test]
fn research_reserves_full_grid_and_cutoff_before_scanning_short_prefix() {
    let input = analytics_input();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let mut spec = spec();
    spec.tp_levels = (1..=9).map(f64::from).collect();
    spec.sl_levels = spec.tp_levels.clone();
    let objective = ResistanceResearchObjective {
        observation_cutoff: Some(input.instruments[0].source.observation_cutoff),
        ..Default::default()
    };
    // At most five minutes remain, but the reservation charges all ten.
    let limits = ResistanceResearchLimits {
        max_reserved_candle_visits: 819,
        ..Default::default()
    };
    let mut evaluated = 0;
    let result = evaluate_research_impl(
        &input,
        &plan(),
        &candidates(),
        &options,
        &spec,
        &objective,
        &limits,
        &CancelToken::new(),
        None,
        None,
        None,
        &mut |p| evaluated = p.outcome_evaluations,
    );
    assert!(matches!(
        result,
        Err(ResistanceEvaluationError::ResourceLimit {
            resource: "reserved_candle_visits",
            requested: 820,
            limit: 819,
        })
    ));
    assert_eq!(evaluated, 0);
}

#[test]
fn resistance_research_caps_cancellation_and_invalid_causal_maturity_are_explicit() {
    let input = analytics_input();
    let spec = spec();
    let options = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    for resource in ["matrix_updates", "reserved_candle_visits"] {
        let mut limits = ResistanceResearchLimits::default();
        if resource == "matrix_updates" {
            limits.max_matrix_updates = 0;
        } else {
            limits.max_reserved_candle_visits = 0;
        }
        assert!(
            matches!(evaluate_resistance_research_batch(&input,&plan(),&candidates(),&options,&spec,&limits,&CancelToken::new(),|_|{}),
            Err(ResistanceEvaluationError::ResourceLimit{resource:actual,..}) if actual==resource)
        );
    }
    let cancel = CancelToken::new();
    assert!(matches!(
        evaluate_resistance_research_batch(
            &input,
            &plan(),
            &candidates(),
            &options,
            &spec,
            &ResistanceResearchLimits::default(),
            &cancel,
            |p| if p.outcome_evaluations > 0 {
                cancel.cancel();
            }
        ),
        Err(ResistanceEvaluationError::Cancelled { core_steps: 52 })
    ));
    let mut invalid = spec;
    invalid.setup_maturity = 0.5;
    assert!(matches!(
        evaluate_resistance_research_batch(
            &input,
            &plan(),
            &candidates(),
            &super::super::tests::options(ResistanceBootstrap::CausalWarmup {
                emission_floor: 2820
            }),
            &invalid,
            &ResistanceResearchLimits::default(),
            &CancelToken::new(),
            |_| {}
        ),
        Err(ResistanceEvaluationError::InvalidRequest(_))
    ));
}
