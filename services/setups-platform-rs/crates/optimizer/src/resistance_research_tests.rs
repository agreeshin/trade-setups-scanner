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
