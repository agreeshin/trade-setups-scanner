use super::super::tests::{candidates, options, plan};
use super::tests::{analytics_input, spec};
use super::*;
use setups_domain::forecast::{ProbabilityDay, decision_r, evaluate_probability};
use setups_domain::trend::{TrendInput, fit_weighted_trend};

fn objective(mode: TrendMode, cutoff: i64) -> ResistanceResearchObjective {
    ResistanceResearchObjective {
        trend_mode: mode,
        forecast: Some(ForecastRecipe::engineering_baseline()),
        observation_cutoff: Some(cutoff),
        ..Default::default()
    }
}
fn run(
    input: &ResistanceStudyInput,
    spec: &ResistanceResearchSpec,
    objective: &ResistanceResearchObjective,
) -> ResistanceResearchResult {
    evaluate_resistance_research_batch_with_objective(
        input,
        &plan(),
        &candidates(),
        &options(ResistanceBootstrap::IndependentReplay {
            emission_floor: 2820,
        }),
        spec,
        objective,
        &ResistanceResearchLimits::default(),
        &CancelToken::new(),
        |_| {},
    )
    .unwrap()
}

#[test]
fn native_probability_and_blend_match_scalar_closed_cohorts_and_preserve_period_mean() {
    let input = analytics_input();
    let spec = spec();
    let cutoff = input.instruments[0].source.observation_cutoff;
    let base = super::tests::run(
        &input,
        &spec,
        &options(ResistanceBootstrap::IndependentReplay {
            emission_floor: 2820,
        }),
    );
    for mode in [TrendMode::Forecast, TrendMode::Blend] {
        let objective = objective(mode, cutoff);
        let result = run(&input, &spec, &objective);
        assert_eq!(result.progress.detector.core_steps, 52);
        assert_eq!(
            result.progress.forecast_cells,
            (result.scores.len() * 4) as u64
        );
        for ((raw, score), mean) in result
            .detector
            .candidates
            .iter()
            .zip(&result.scores)
            .zip(&base.scores)
        {
            let rows: Vec<_> = raw.instruments[0].analytics_setups().collect();
            for (cell, original) in score.matrix.iter().zip(&mean.matrix) {
                let mut tp = 0;
                let mut sl = 0;
                for setup in &rows {
                    let value = evaluate_limit(EvaluateLimitOptions {
                        candles: &input.instruments[0].candles,
                        setup,
                        direction: TradeDirection::Short,
                        tp_pct: cell.tp_pct,
                        sl_pct: cell.sl_pct,
                        time_shift_minutes: 0,
                        horizon_minutes: 10,
                    });
                    match value.status {
                        LimitStatus::Tp => tp += 1,
                        LimitStatus::Sl => sl += 1,
                        _ => {}
                    }
                }
                let scalar = evaluate_probability(
                    objective.forecast.unwrap(),
                    cell.tp_pct / cell.sl_pct,
                    cutoff,
                    &[ProbabilityDay {
                        day_start_unix: 0,
                        tp_count: tp,
                        sl_count: sl,
                    }],
                )
                .unwrap();
                let f = scalar.as_ref().map(|value| value.forecast_r);
                assert_eq!(cell.mean_risk_expectancy, original.risk_expectancy);
                assert_eq!(cell.forecast_risk_expectancy, f);
                assert_eq!(
                    cell.risk_expectancy,
                    decision_r(
                        mode,
                        original.risk_expectancy,
                        f,
                        objective.trend_blend_lambda
                    )
                    .unwrap()
                );
                assert_eq!(cell.tp_count, tp as usize);
                assert_eq!(cell.sl_count, sl as usize);
            }
            assert_eq!(score.mean_score, mean.mean_score);
            assert_eq!(score.objective_score, crate::score_matrix(&score.matrix, 1));
        }
    }
}

#[test]
fn explicit_mean_skips_forecast_and_default_mean_hash_retains_published_shape() {
    let input = analytics_input();
    let spec = spec();
    let opts = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let plain = super::tests::run(&input, &spec, &opts);
    let mut hash = Sha256::new();
    for data in &input.instruments {
        hash.update(data.source.instrument_id.to_le_bytes());
        hash.update((data.candles.len() as u64).to_le_bytes());
        for candle in &data.candles {
            hash.update(candle.open_time_unix.to_le_bytes());
            for value in [candle.open, candle.high, candle.low, candle.close] {
                hash.update(value.to_bits().to_le_bytes());
            }
        }
    }
    let bindings = plain.detector.candidates[0]
        .instruments
        .iter()
        .map(|r| &r.identity.source)
        .collect::<Vec<_>>();
    assert_eq!(
        plain.research_hash,
        digest(&(
            &plain.detector.plan_hash,
            &spec,
            bindings,
            format!("{:x}", hash.finalize())
        ))
        .unwrap()
    );
    let explicit = run(&input, &spec, &objective(TrendMode::Mean, 3120));
    assert_ne!(explicit.research_hash, plain.research_hash);
    assert_eq!(explicit.objective.observation_cutoff, Some(3120));
    assert_eq!(explicit.progress.forecast_cells, 0);
    assert_eq!(explicit.progress.reserved_forecast_work, 0);
    for (a, b) in explicit.scores.iter().zip(&plain.scores) {
        assert_eq!(a.mean_score, b.mean_score);
        assert_eq!(a.objective_score, b.mean_score);
        assert!(
            a.matrix
                .iter()
                .all(|cell| cell.mean_risk_expectancy.is_none()
                    && cell.forecast_risk_expectancy.is_none())
        );
    }
}

#[test]
fn native_trend_reuses_weighted_kernel_with_null_days_own_endpoints_and_all_bends() {
    let mut spec = spec();
    spec.tp_levels = vec![4.0, 10.0];
    spec.sl_levels = vec![4.0];
    let opts = ResistanceBatchOptions {
        run_id: "native-trend".into(),
        from_unix: 0,
        to_unix: 30 * 86400,
        bootstrap: ResistanceBootstrap::IndependentReplay { emission_floor: 0 },
    };
    for bend in [
        TrendBendDays::Linear,
        TrendBendDays::Seven,
        TrendBendDays::Fourteen,
        TrendBendDays::Thirty,
    ] {
        for mode in [TrendMode::Forecast, TrendMode::Blend] {
            let objective = ResistanceResearchObjective {
                trend_mode: mode,
                forecast: Some(ForecastRecipe::Trend {
                    version: 1,
                    bend_days: bend,
                }),
                observation_cutoff: Some(30 * 86400),
                ..Default::default()
            };
            let mut model = NativeForecastMatrix::new(&spec, &opts, &objective).unwrap();
            let mut matrix = empty_matrix(&spec);
            let mut values = vec![vec![(0.0, 0_u32); 30]; 2];
            let mut weights = [0_u32; 30];
            for day in 0..30 {
                for n in 0..=day % 3 {
                    let signal = day as i64 * 86400 + 60 + n as i64 * 60;
                    let index = model.record_setup(signal).unwrap();
                    weights[day] += 1;
                    for (cell_index, cell) in matrix.iter_mut().enumerate() {
                        if day == 5 || (cell_index == 1 && day == 29) {
                            continue;
                        }
                        let status = if day < 20 {
                            LimitStatus::Tp
                        } else {
                            LimitStatus::Sl
                        };
                        let q = cell.tp_pct / cell.sl_pct;
                        model
                            .record_outcome(cell_index, index, signal, signal + 60, status, q)
                            .unwrap();
                        if status == LimitStatus::Tp {
                            cell.tp_count += 1;
                        } else {
                            cell.sl_count += 1;
                        }
                        values[cell_index][day].0 +=
                            if status == LimitStatus::Tp { q } else { -1.0 };
                        values[cell_index][day].1 += 1;
                    }
                }
            }
            for cell in &mut matrix {
                cell.closed_count = cell.tp_count + cell.sl_count;
                let sum = std::iter::repeat_n(cell.tp_pct, cell.tp_count)
                    .chain(std::iter::repeat_n(-cell.sl_pct, cell.sl_count))
                    .fold(0.0, |sum, value| sum + value);
                cell.risk_expectancy = Some(sum / cell.closed_count as f64 / cell.sl_pct);
            }
            let means = matrix
                .iter()
                .map(|cell| cell.risk_expectancy)
                .collect::<Vec<_>>();
            model
                .apply(&objective, &mut matrix, &CancelToken::new(), 0, || {})
                .unwrap();
            for (index, cell) in matrix.iter().enumerate() {
                let points = (0..30)
                    .map(|day| TrendInput {
                        day: day as f64,
                        weight: weights[day],
                        value: (values[index][day].1 > 0)
                            .then(|| values[index][day].0 / f64::from(values[index][day].1)),
                    })
                    .collect::<Vec<_>>();
                let expected = fit_weighted_trend(&points, bend)
                    .unwrap()
                    .unwrap()
                    .endpoint()
                    .value;
                assert_eq!(cell.forecast_risk_expectancy, Some(expected));
                assert_eq!(cell.mean_risk_expectancy, means[index]);
                assert_eq!(
                    cell.risk_expectancy,
                    decision_r(
                        mode,
                        means[index],
                        Some(expected),
                        objective.trend_blend_lambda
                    )
                    .unwrap()
                );
            }
        }
    }
}

fn score_with_matrix(matrix: Vec<MatrixCell>) -> ResistanceResearchScore {
    ResistanceResearchScore {
        candidate_id: "native/gate".into(),
        raw_setup_count: 4,
        cluster_selected_count: 4,
        eligible_setup_count: 4,
        required_setup_count: 0,
        avg_setups_per_day: 4.0,
        mean_score: Some(-1.0),
        objective_score: None,
        forecast_score: None,
        matrix,
        diagnostics: Vec::new(),
    }
}

#[test]
fn robust_recommendation_uses_exact_mode_gate_and_shared_sorted_median_kernel() {
    let mut spec = spec();
    spec.tp_levels = vec![3.0, 1.0, 2.0];
    spec.sl_levels = vec![2.0, 3.0, 1.0];
    for mode in [TrendMode::Mean, TrendMode::Forecast, TrendMode::Blend] {
        let objective = ResistanceResearchObjective {
            trend_mode: mode,
            min_mean_expectancy: if mode.is_mean() { -2.0 } else { 100.0 },
            min_forecast_expectancy: 0.0,
            ..Default::default()
        };
        let mut matrix = empty_matrix(&spec);
        let grid = [5.0, 5.0, 0.0, 5.0, 100.0, 0.0, 0.0, 0.0, 0.0];
        for cell in &mut matrix {
            let f = grid[(cell.tp_pct as usize - 1) * 3 + cell.sl_pct as usize - 1];
            cell.closed_count = 4;
            cell.sl_count = 4;
            if mode.is_mean() {
                cell.risk_expectancy = Some(-1.0);
            } else {
                cell.mean_risk_expectancy = Some(-1.0);
                cell.forecast_risk_expectancy = Some(f);
                cell.risk_expectancy =
                    decision_r(mode, Some(-1.0), Some(f), objective.trend_blend_lambda).unwrap();
            }
        }
        let score = score_with_matrix(matrix);
        let selected = recommended_cell(&spec, &objective, &score)
            .unwrap()
            .unwrap();
        assert_eq!(
            Some(selected),
            crate::select_robust_cell_for_mode(
                &score.matrix,
                &spec.tp_levels,
                &spec.sl_levels,
                1,
                mode
            )
            .unwrap()
        );
        assert_eq!((selected.tp_pct, selected.sl_pct), (1.0, 1.0));
        assert_eq!(selected.blend_r.is_some(), mode == TrendMode::Blend);
        let metric = crate::score_matrix(&score.matrix, 1).unwrap();
        let mut boundary = objective;
        if mode.is_mean() {
            boundary.min_mean_expectancy = metric;
            assert!(
                recommended_cell(&spec, &boundary, &score)
                    .unwrap()
                    .is_some()
            );
        } else {
            boundary.min_forecast_expectancy = metric;
            assert!(
                recommended_cell(&spec, &boundary, &score)
                    .unwrap()
                    .is_none()
            );
        }
    }
    let mut singleton = spec.clone();
    singleton.tp_levels = vec![1.0];
    singleton.sl_levels = vec![1.0];
    let mut matrix = empty_matrix(&singleton);
    matrix[0].closed_count = 4;
    matrix[0].tp_count = 4;
    matrix[0].mean_risk_expectancy = Some(10.0);
    matrix[0].forecast_risk_expectancy = Some(-1.0);
    matrix[0].risk_expectancy = decision_r(
        TrendMode::Blend,
        Some(10.0),
        Some(-1.0),
        TrendBlendLambda::default(),
    )
    .unwrap();
    let objective = ResistanceResearchObjective {
        trend_mode: TrendMode::Blend,
        min_mean_expectancy: 100.0,
        ..Default::default()
    };
    assert!(
        recommended_cell(&singleton, &objective, &score_with_matrix(matrix))
            .unwrap()
            .is_some()
    );
}

#[test]
fn native_forward_recommendation_ignores_mean_gate_but_keeps_power_frequency_and_singleton_truth() {
    let mut input = analytics_input();
    for bar in &mut input.instruments[0].bars {
        if bar.open_time_unix >= 47 * 60 {
            bar.low = "1".into();
        }
    }
    for bar in &mut input.instruments[0].candles {
        if bar.open_time_unix >= 47 * 60 {
            bar.low = 1.0;
        }
    }
    let mut spec = spec();
    spec.tp_levels = vec![4.0];
    spec.sl_levels = vec![50.0];
    let objective = ResistanceResearchObjective {
        min_mean_expectancy: 100.0,
        ..objective(TrendMode::Forecast, 3120)
    };
    let result = run(&input, &spec, &objective);
    let recommendation = result.recommendation.unwrap();
    assert!(!recommendation.has_neighbors);
    assert_eq!(
        Some(recommendation.candidate_index),
        result.best_candidate_index
    );
    assert!(recommendation.selected_cell.mean_r < 100.0);
    assert!(recommendation.selected_cell.forecast_r.unwrap() > 0.0);
    assert!(recommendation.selected_cell.blend_r.is_none());
    let winner = &result.scores[recommendation.candidate_index];
    assert_eq!(winner.objective_score, winner.forecast_score);
    spec.min_closed_per_cell = 1000;
    let underpowered = run(&input, &spec, &objective);
    assert!(underpowered.recommendation.is_none() && underpowered.best_candidate_index.is_none());
    spec.min_closed_per_cell = 1;
    spec.required_setup_count = usize::MAX;
    let rare = run(&input, &spec, &objective);
    assert!(rare.recommendation.is_none() && rare.best_candidate_index.is_none());
}

#[test]
fn native_observation_gap_censoring_and_missing_entries_never_create_forecast_labels() {
    let mut input = analytics_input();
    input.instruments[0]
        .candles
        .retain(|bar| bar.open_time_unix != 47 * 60);
    let spec = spec();
    let result = run(&input, &spec, &objective(TrendMode::Forecast, 3120));
    let mut gap = false;
    let mut censored = false;
    let mut missing = false;
    for score in &result.scores {
        for (cell, diagnostic) in score.matrix.iter().zip(&score.diagnostics) {
            gap |= diagnostic.observation_gap_count > 0;
            censored |= diagnostic.right_censored_count > 0;
            missing |= diagnostic.missing_entry_count > 0;
            assert_eq!(cell.closed_count, cell.tp_count + cell.sl_count);
            assert_eq!(
                score.eligible_setup_count,
                cell.closed_count
                    + cell.unclosed_count
                    + diagnostic.observation_gap_count
                    + diagnostic.right_censored_count
            );
            assert_eq!(
                score.cluster_selected_count,
                cell.closed_count
                    + cell.unclosed_count
                    + cell.no_data_count
                    + cell.price_change_filtered_count
                    + diagnostic.observation_gap_count
                    + diagnostic.right_censored_count
            );
            assert_eq!(cell.unclosed_count, diagnostic.horizon_expired_count);
        }
    }
    assert!(gap && censored && missing);
    let mut future = spec.clone();
    future.analytics.time_shift_minutes = 100;
    let future = run(&input, &future, &objective(TrendMode::Forecast, 3120));
    assert!(
        future
            .scores
            .iter()
            .all(|score| score.eligible_setup_count == 0 && score.forecast_score.is_none())
    );
    assert!(
        future
            .scores
            .iter()
            .any(|score| score.diagnostics.iter().any(|d| d.future_entry_count > 0))
    );
}

#[test]
fn probability_native_adapter_matches_multi_day_kernel_and_prior_never_fabricates_support() {
    let mut spec = spec();
    spec.tp_levels = vec![4.0, 10.0];
    spec.sl_levels = vec![4.0];
    let mut opts = options(ResistanceBootstrap::IndependentReplay { emission_floor: 0 });
    opts.from_unix = 0;
    opts.to_unix = 3 * 86400;
    let objective = objective(TrendMode::Forecast, 3 * 86400);
    let mut model = NativeForecastMatrix::new(&spec, &opts, &objective).unwrap();
    let mut matrix = empty_matrix(&spec);
    for (day, status) in [
        (0, LimitStatus::Tp),
        (1, LimitStatus::Sl),
        (2, LimitStatus::Tp),
    ] {
        let signal = day * 86400 + 60;
        let index = model.record_setup(signal).unwrap();
        for (i, cell) in matrix.iter_mut().enumerate() {
            // Delayed labels still belong to the ORIGINAL signal's UTC day.
            model
                .record_outcome(
                    i,
                    index,
                    signal,
                    3 * 86400,
                    status,
                    cell.tp_pct / cell.sl_pct,
                )
                .unwrap();
            if status == LimitStatus::Tp {
                cell.tp_count += 1;
            } else {
                cell.sl_count += 1;
            }
        }
    }
    for cell in &mut matrix {
        cell.closed_count = 3;
        cell.risk_expectancy = Some((2.0 * cell.tp_pct - cell.sl_pct) / 3.0 / cell.sl_pct);
    }
    model
        .apply(&objective, &mut matrix, &CancelToken::new(), 0, || {})
        .unwrap();
    let days = [
        ProbabilityDay {
            day_start_unix: 0,
            tp_count: 1,
            sl_count: 0,
        },
        ProbabilityDay {
            day_start_unix: 86400,
            tp_count: 0,
            sl_count: 1,
        },
        ProbabilityDay {
            day_start_unix: 2 * 86400,
            tp_count: 1,
            sl_count: 0,
        },
    ];
    for cell in &matrix {
        let expected = evaluate_probability(
            objective.forecast.unwrap(),
            cell.tp_pct / cell.sl_pct,
            3 * 86400,
            &days,
        )
        .unwrap();
        assert_eq!(
            cell.forecast_risk_expectancy,
            expected.as_ref().map(|value| value.forecast_r)
        );
    }
    assert!(crate::score_matrix(&matrix, 4).is_none());
    assert!(
        model
            .record_outcome(0, 0, 60, 3 * 86400 + 60, LimitStatus::Sl, 1.0)
            .is_err()
    );
    let mut empty = NativeForecastMatrix::new(&spec, &opts, &objective).unwrap();
    for _ in 0..1000 {
        empty.record_setup(60).unwrap();
    }
    let mut matrix = empty_matrix(&spec);
    empty
        .apply(&objective, &mut matrix, &CancelToken::new(), 0, || {})
        .unwrap();
    assert!(
        matrix
            .iter()
            .all(|cell| cell.forecast_risk_expectancy.is_none() && cell.risk_expectancy.is_none())
    );
    spec.tp_levels = (1..=64).map(f64::from).collect();
    spec.sl_levels = spec.tp_levels.clone();
    opts.to_unix = 3661 * 86400;
    assert!(
        NativeForecastMatrix::working_bytes(&spec, &opts, &objective).unwrap() < 4 * 1024 * 1024
    );
    let mean = ResistanceResearchObjective::default();
    assert_eq!(
        NativeForecastMatrix::working_bytes(&spec, &opts, &mean).unwrap(),
        0
    );
}

#[test]
fn objective_identity_validation_resource_limits_and_cancel_remain_explicit() {
    let input = analytics_input();
    let spec = spec();
    let objective = objective(TrendMode::Forecast, 3120);
    let opts = options(ResistanceBootstrap::IndependentReplay {
        emission_floor: 2820,
    });
    let original = run(&input, &spec, &objective);
    let mut changed = objective;
    changed.forecast = Some(ForecastRecipe::DecayedProbability {
        version: 1,
        half_life_days: 7.0,
        kappa: 5.0,
        prior_policy: setups_domain::forecast::PriorPolicy::GrossBreakEven,
    });
    assert_ne!(
        original.research_hash,
        run(&input, &spec, &changed).research_hash
    );
    changed = objective;
    changed.min_forecast_expectancy = 1.0;
    assert_ne!(
        original.research_hash,
        run(&input, &spec, &changed).research_hash
    );
    for invalid in [
        ResistanceResearchObjective {
            observation_cutoff: None,
            ..objective
        },
        ResistanceResearchObjective {
            observation_cutoff: Some(3180),
            ..objective
        },
        ResistanceResearchObjective {
            min_forecast_expectancy: -0.1,
            ..objective
        },
        ResistanceResearchObjective {
            forecast: Some(ForecastRecipe::TrendSumR {
                version: 1,
                bend_days: TrendBendDays::Linear,
            }),
            ..objective
        },
    ] {
        assert!(matches!(
            evaluate_resistance_research_batch_with_objective(
                &input,
                &plan(),
                &candidates(),
                &opts,
                &spec,
                &invalid,
                &ResistanceResearchLimits::default(),
                &CancelToken::new(),
                |_| {}
            ),
            Err(ResistanceEvaluationError::InvalidRequest(_))
        ));
    }
    let limits = ResistanceResearchLimits {
        max_forecast_work: 0,
        ..Default::default()
    };
    assert!(matches!(
        evaluate_resistance_research_batch_with_objective(
            &input,
            &plan(),
            &candidates(),
            &opts,
            &spec,
            &objective,
            &limits,
            &CancelToken::new(),
            |_| {}
        ),
        Err(ResistanceEvaluationError::ResourceLimit {
            resource: "forecast_work",
            ..
        })
    ));
    let cancel = CancelToken::new();
    assert!(matches!(
        evaluate_resistance_research_batch_with_objective(
            &input,
            &plan(),
            &candidates(),
            &opts,
            &spec,
            &objective,
            &ResistanceResearchLimits::default(),
            &cancel,
            |p| if p.forecast_cells > 0 {
                cancel.cancel();
            }
        ),
        Err(ResistanceEvaluationError::Cancelled { core_steps: 52 })
    ));
    let mut trend = objective;
    trend.forecast = None;
    let unavailable = run(&input, &spec, &trend);
    assert!(unavailable.best_candidate_index.is_none());
    assert!(
        unavailable
            .scores
            .iter()
            .all(|score| score.forecast_score.is_none())
    );
    assert!(
        unavailable
            .scores
            .iter()
            .any(|score| score.mean_score.is_some())
    );
    let mut clustered = spec.clone();
    clustered.analytics.cluster_enabled = true;
    let causal = evaluate_resistance_research_batch_with_objective(
        &input,
        &plan(),
        &candidates(),
        &options(ResistanceBootstrap::CausalWarmup {
            emission_floor: 2820,
        }),
        &clustered,
        &objective,
        &ResistanceResearchLimits::default(),
        &CancelToken::new(),
        |_| {},
    )
    .unwrap();
    assert!(
        causal
            .scores
            .iter()
            .any(|score| score.raw_setup_count > 0 && score.cluster_selected_count == 0)
    );
    assert!(
        causal
            .scores
            .iter()
            .all(|score| score.objective_score.is_none())
    );
    let mut large = spec.clone();
    large.tp_levels = (1..=64).map(f64::from).collect();
    large.sl_levels = large.tp_levels.clone();
    let mut period = opts;
    period.from_unix = 0;
    period.to_unix = 3661 * 86400;
    trend.observation_cutoff = Some(period.to_unix);
    let bytes = NativeForecastMatrix::working_bytes(&large, &period, &trend).unwrap();
    assert!(bytes > 128 * 1024 * 1024);
}
