//! Native saved original presentation, not actual-refresh execution admission.
//! Only the existing immutable archive proves observed history; no market reads.
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use setups_domain::{
    expectancy::{ExpectancyObjective, UtcDailyInput},
    forecast::ForecastRecipe,
    resistance::{
        RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION, ResistanceShortParams,
    },
    trend::{TrendBendDays, TrendBlendLambda, TrendMode},
};
use setups_optimizer::{EffectiveAnalytics, MatrixCell};
use sqlx::{PgPool, Row};

pub(crate) async fn load(
    pool: &PgPool,
    study: i64,
    owner: &str,
) -> Result<super::OriginalSource, &'static str> {
    // Caps precede decoding; operation-owned JSON and <=4096 cells / 3661 days
    // are released on return. No process-wide or cross-request accumulation.
    let row = sqlx::query("select s.algorithm_id,s.origin,s.status,s.execution_started_at,md5(s.spec::text||coalesce(s.result::text,'null')) identity,o.study_identity,case when octet_length(s.spec::text)<=8388608 then s.spec end spec,case when octet_length(s.result::text)<=8388608 then s.result end result,case when octet_length(o.source::text)<=1048576 then o.source end source from optimization_studies s left join study_manual_original_outcomes o on o.study_id=s.id and o.owner_id=s.owner_id where s.id=$1 and s.owner_id=$2")
        .bind(study).bind(owner).fetch_optional(pool).await
        .map_err(|_| "study_actual_storage_unavailable")?.ok_or("study_not_found")?;
    if row.get::<String, _>("algorithm_id") != RESISTANCE_SHORT_ALGORITHM_ID
        || row.get::<String, _>("origin") != "manual"
    {
        return Err("native_original_source_mismatch");
    }
    if !matches!(
        row.get::<String, _>("status").as_str(),
        "completed" | "cancelled" | "failed"
    ) {
        return Err("study_active");
    }
    let spec: Value = row
        .get::<Option<Value>, _>("spec")
        .ok_or("native_original_source_budget_exceeded")?;
    let result: Value = row
        .get::<Option<Value>, _>("result")
        .ok_or("winner_missing_or_result_budget_exceeded")?;
    if !result["best"].is_object() {
        return Err("winner_missing");
    }
    let saved: Value = row
        .get::<Option<Value>, _>("source")
        .ok_or("original_outcomes_not_persisted_or_budget_exceeded")?;
    let identity: String = row.get("identity");
    let start = row
        .get::<Option<DateTime<Utc>>, _>("execution_started_at")
        .ok_or("execution_start_unavailable")?;
    if row.get::<Option<String>, _>("study_identity").as_deref() != Some(identity.as_str())
        || saved["studyIdentity"].as_str() != Some(identity.as_str())
        || saved["ownerId"].as_str() != Some(owner)
        || saved["studyId"].as_i64() != Some(study)
        || saved["executionStartedAt"]
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|s| s.with_timezone(&Utc))
            != Some(start)
    {
        return Err("native_original_source_mismatch");
    }
    let native = decode(&spec, &result, &saved)?;
    // Reuse the canonical validator for source-key, payload/cached-UTC hashes,
    // ownership, kernel, exact selected pair and complete counts. No reconstruction.
    let observed = setups_db::study_display::original_observed(pool, owner, study, None, "UTC")
        .await
        .map_err(|error| match error {
            setups_db::DbError::Sqlx(_) => "study_actual_storage_unavailable",
            _ => "native_original_archive_invalid",
        })?
        .ok_or("original_outcomes_not_persisted")?;
    let (tp, sl) = observed
        .daily
        .iter()
        .try_fold((0u64, 0u64), |(tp, sl), day| {
            Some((tp.checked_add(day.tp_count)?, sl.checked_add(day.sl_count)?))
        })
        .ok_or("native_original_archive_invalid")?;
    if (tp, sl)
        != (
            native.selected.tp_count as u64,
            native.selected.sl_count as u64,
        )
    {
        return Err("native_original_archive_invalid");
    }
    let endpoint = native.endpoint()?;
    let (artifact, model_unavailable) = match native.model(study, &identity, &spec, &result) {
        Ok(artifact) => (Some(artifact), None),
        // Keep proven observed history visible even when the model is missing
        // or invalid; never fill its weights/forecast from observed aggregates.
        Err(code) => (None, Some(code)),
    };
    let end = spec["toUnix"].as_i64().ok_or("study_period_unavailable")?;
    DateTime::from_timestamp(end, 0).ok_or("study_period_unavailable")?;
    Ok(super::OriginalSource {
        algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
        algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
        start_unix: end as f64,
        execution_started_at: start,
        research_period_end_unix: Some(end),
        direction: setups_analytics::TradeDirection::Short,
        analytics: native.analytics,
        tp_pct: native.selected.tp_pct,
        sl_pct: native.selected.sl_pct,
        objective: native.objective,
        original_endpoint: endpoint,
        source_artifact_id: None,
        artifact,
        source_identity: identity,
        native_params: Some(native.params),
        model_unavailable,
        native_archive: None,
    })
}

/// Owns only the saved selected cell and bounded scientific daily weights.
/// No AlgorithmParams, replay implementation, market input or executable Source.
#[derive(Debug)]
pub(crate) struct NativeOriginal {
    pub params: ResistanceShortParams,
    pub analytics: EffectiveAnalytics,
    pub selected: MatrixCell,
    pub objective: ExpectancyObjective,
    pub observation_cutoff: i64,
    pub model_daily: Option<Vec<UtcDailyInput>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SavedBest {
    params: ResistanceShortParams,
    analytics: EffectiveAnalytics,
    matrix: Vec<MatrixCell>,
    observation_cutoff: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SavedArchive {
    tp_pct: f64,
    sl_pct: f64,
    from_unix: i64,
    to_unix: i64,
    observation_cutoff: i64,
    model_daily: Option<Vec<UtcDailyInput>>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct SavedObjective {
    #[serde(default)]
    trend_mode: TrendMode,
    #[serde(default)]
    trend_bend_days: TrendBendDays,
    #[serde(default)]
    trend_blend_lambda: TrendBlendLambda,
    #[serde(default)]
    forecast: Option<ForecastRecipe>,
}

/// Pure test seam. These JSONs must be the same terminal row and archive source,
/// read under the owner/study/source-identity binding, not request-body values.
pub(crate) fn decode(
    spec: &Value,
    result: &Value,
    archive: &Value,
) -> Result<NativeOriginal, &'static str> {
    if spec["algorithmId"] != RESISTANCE_SHORT_ALGORITHM_ID
        || spec["algorithmVersion"] != RESISTANCE_SHORT_ALGORITHM_VERSION
        || spec["direction"] != "short"
        || result["nativeResultVersion"] != 1
        || archive["version"] != 1
        || archive["kernel"] != "original-resistance-manual-close-1"
    {
        return Err("native_original_source_mismatch");
    }
    let best_value = result
        .get("best")
        .filter(|v| v.is_object())
        .ok_or("winner_missing")?;
    let matrix = best_value["matrix"]
        .as_array()
        .ok_or("native_original_matrix_invalid")?;
    if matrix.is_empty() || matrix.len() > 4096 {
        return Err("native_original_matrix_invalid");
    }
    if archive
        .get("modelDaily")
        .filter(|v| !v.is_null())
        .is_some_and(|days| {
            days.as_array()
                .is_none_or(|days| days.len() > setups_domain::expectancy::EXPECTANCY_MAX_POINTS)
        })
    {
        return Err("manual_original_weights_invalid");
    }
    let mut best: SavedBest =
        serde_json::from_value(best_value.clone()).map_err(|_| "native_original_winner_invalid")?;
    let saved: SavedArchive =
        serde_json::from_value(archive.clone()).map_err(|_| "native_original_archive_invalid")?;
    // The native producer saves the full typed params. Do not silently fill
    // missing fields using ResistanceShortParams' request/default semantics.
    if serde_json::to_value(&best.params).map_err(|_| "winning_parameters_unavailable")?
        != best_value["params"]
    {
        return Err("winning_parameters_unavailable");
    }
    if saved.from_unix < 0
        || saved.from_unix >= saved.to_unix
        || Some(saved.from_unix) != spec["fromUnix"].as_i64()
        || Some(saved.to_unix) != spec["toUnix"].as_i64()
        || saved.observation_cutoff < 0
        || saved.observation_cutoff % 60 != 0
        || saved.observation_cutoff != best.observation_cutoff
        || !saved.tp_pct.is_finite()
        || !saved.sl_pct.is_finite()
        || saved.tp_pct <= 0.0
        || saved.sl_pct <= 0.0
        || !(saved.tp_pct / saved.sl_pct).is_finite()
    {
        return Err("native_original_archive_mismatch");
    }
    let provenance = &best_value["provenance"];
    let valid_hash = |value: &Value| {
        value
            .as_str()
            .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
    };
    if !provenance.is_object()
        || archive["provenance"] != *provenance
        || archive["analytics"] != best_value["analytics"]
        || provenance["seed"].as_u64().is_none()
        || provenance["seed"] != spec["seed"]
        || provenance["optimizerVersion"]
            .as_str()
            .is_none_or(|s| s.is_empty() || s.len() > 256)
        || provenance["snapshotHash"]
            .as_str()
            .is_none_or(|s| s.is_empty() || s.len() > 256)
        || provenance["capturedAt"]
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .is_none()
        || !valid_hash(&provenance["nativeStudyHash"])
        || !valid_hash(&provenance["nativeInputHash"])
        || provenance["nativeStudyHash"] != result["nativeStudyHash"]
        || provenance["nativeInputHash"] != result["nativeInputHash"]
        || provenance["frozenInput"]
            != json!({"version":2,"codec":"framed-cbor-2","kind":"resistance_hlc_1m"})
    {
        return Err("original_provenance_invalid");
    }
    let objective: SavedObjective =
        serde_json::from_value(spec.clone()).map_err(|_| "objective_recipe_invalid")?;
    for saved_value in [best_value, archive] {
        let saved_objective: SavedObjective =
            serde_json::from_value(saved_value.clone()).map_err(|_| "objective_recipe_invalid")?;
        if saved_objective != objective {
            return Err("original_recipe_mismatch");
        }
    }
    let objective = super::saved_objective(
        objective.trend_mode,
        objective.trend_bend_days,
        objective.trend_blend_lambda,
        objective.forecast,
    )?;
    let mut matches = best
        .matrix
        .iter()
        .enumerate()
        .filter(|(_, c)| c.tp_pct == saved.tp_pct && c.sl_pct == saved.sl_pct);
    let selected_index = matches.next().ok_or("original_pair_mismatch")?.0;
    if matches.next().is_some() {
        return Err("original_pair_mismatch");
    }
    let selected = best.matrix.swap_remove(selected_index);
    if selected.tp_count.checked_add(selected.sl_count) != Some(selected.closed_count)
        || selected.risk_expectancy.is_none_or(|v| !v.is_finite())
        || selected
            .mean_risk_expectancy
            .is_some_and(|v| !v.is_finite())
        || selected
            .forecast_risk_expectancy
            .is_some_and(|v| !v.is_finite())
        || best.analytics.horizon_minutes <= 0
        || best.analytics.horizon_minutes > 525_600
        || Some(best.analytics.horizon_minutes) != spec["horizonMinutes"].as_i64()
        || best
            .analytics
            .time_shift_minutes
            .checked_abs()
            .is_none_or(|v| v > 525_600)
        || best
            .analytics
            .price_change_pct
            .is_some_and(|v| !v.is_finite())
        || best.analytics.cluster_enabled
            && best
                .analytics
                .cluster_gap_minutes
                .is_none_or(|g| g <= 0 || g > 525_600)
        || best
            .analytics
            .setup_maturity
            .is_some_and(|v| !v.is_finite() || !(0.0..=1.0).contains(&v))
    {
        return Err("native_original_selected_metrics_invalid");
    }
    Ok(NativeOriginal {
        params: best.params,
        analytics: best.analytics,
        selected,
        objective,
        observation_cutoff: saved.observation_cutoff,
        model_daily: saved.model_daily,
    })
}

impl NativeOriginal {
    fn model(
        &self,
        study: i64,
        identity: &str,
        spec: &Value,
        result: &Value,
    ) -> Result<setups_domain::expectancy::ExpectancyArtifact, &'static str> {
        use setups_domain::expectancy::*;
        let daily = self
            .model_daily
            .as_ref()
            .ok_or("manual_original_weights_unavailable")?;
        let p = &result["best"]["provenance"];
        let text = |key: &str| {
            p[key]
                .as_str()
                .map(str::to_owned)
                .ok_or("original_provenance_invalid")
        };
        let mean = self.selected.mean_risk_expectancy.or(self
            .selected
            .risk_expectancy
            .filter(|_| self.objective.trend_mode.is_mean()));
        let artifact = build_native_manual_original_expectancy_artifact(ExpectancyInput {
            source: ExpectancySource {
                study_id: study.to_string(),
                derived_snapshot_id: format!("current-native-manual-{study}-{identity}"),
                generation_id: None,
                profile_id: None,
                provenance: setups_domain::RecommendationProvenance {
                    algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
                    algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
                    optimizer_version: text("optimizerVersion")?,
                    seed: p["seed"].as_u64().ok_or("original_provenance_invalid")?,
                    snapshot_hash: text("snapshotHash")?,
                    captured_at: text("capturedAt")?,
                    from_unix: spec["fromUnix"].as_i64().ok_or("original_period_invalid")?,
                    to_unix: spec["toUnix"].as_i64().ok_or("original_period_invalid")?,
                    observation_cutoff: self.observation_cutoff,
                },
                direction: setups_domain::RecommendationDirection::Short,
                tp_pct: self.selected.tp_pct,
                sl_pct: self.selected.sl_pct,
                forecast: self.objective.forecast,
                analytics: ExpectancyAnalytics {
                    cluster_enabled: self.analytics.cluster_enabled,
                    cluster_gap_minutes: self.analytics.cluster_gap_minutes,
                    time_shift_minutes: self.analytics.time_shift_minutes,
                    price_change_pct: self.analytics.price_change_pct,
                    horizon_minutes: self.analytics.horizon_minutes,
                },
            },
            selected_cell: Some(SelectedCellInput {
                raw_r: mean,
                tp_count: self.selected.tp_count as u64,
                sl_count: self.selected.sl_count as u64,
            }),
            matrix_mean_r: None,
            daily: MetricAvailability::Available {
                value: daily.clone(),
            },
        })
        .map_err(|_| "native_original_model_invalid")?;
        let series = artifact
            .objective_series(self.objective)
            .map_err(|_| "native_original_model_invalid")?;
        let equal = |saved: Option<f64>, projected: Option<&f64>| match (saved, projected) {
            (Some(saved), Some(actual)) => (saved - *actual).abs() <= 1e-10 * saved.abs().max(1.0),
            (None, None) => true,
            _ => false,
        };
        if !equal(self.selected.risk_expectancy, series.decision_r.as_ref())
            || self.selected.forecast_risk_expectancy.is_some()
                && !equal(
                    self.selected.forecast_risk_expectancy,
                    series.forecast_r.as_ref(),
                )
        {
            return Err("native_original_model_mismatch");
        }
        Ok(artifact)
    }

    pub(crate) fn endpoint(&self) -> Result<Value, &'static str> {
        let cell = &self.selected;
        let total = [
            cell.closed_count,
            cell.unclosed_count,
            cell.no_data_count,
            cell.price_change_filtered_count,
        ]
        .into_iter()
        .try_fold(0usize, |total, n| total.checked_add(n))
        .ok_or("combined_count_overflow")?;
        let available = |value: Option<f64>| match value {
            Some(value) => json!({"status":"available","value":value}),
            None => json!({"status":"unavailable","reason":"saved_metric_unavailable"}),
        };
        let mean = cell.mean_risk_expectancy.or(cell
            .risk_expectancy
            .filter(|_| self.objective.trend_mode.is_mean()));
        // Never synthesize pure F from mean or a blend's decision R.
        Ok(
            json!({"meanR":available(mean),"forecastR":available(cell.forecast_risk_expectancy),
            "decisionR":available(cell.risk_expectancy),"atUnix":self.observation_cutoff,
            "counts":{"total":total,"closed":cell.closed_count,"tp":cell.tp_count,"sl":cell.sl_count,
                "gateFailed":cell.price_change_filtered_count,"unclosed":cell.unclosed_count,"noData":cell.no_data_count}}),
        )
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    // Synthetic decoder inputs only, not a reconstruction of actual PG science.
    pub(crate) fn saved() -> (Value, Value, Value) {
        let spec = json!({"algorithmId":"resistance_short","algorithmVersion":"1.0.0","direction":"short",
            "fromUnix":0,"toUnix":120,"horizonMinutes":1,"seed":7,"trendMode":"mean"});
        let cell = |tp, mean, tp_count, sl_count| {
            json!({"tpPct":tp,"slPct":4.0,"riskExpectancy":mean,"avgMovePct":null,
            "closedCount":tp_count + sl_count,"tpCount":tp_count,"slCount":sl_count,"unclosedCount":1,"noDataCount":0,"priceChangeFilteredCount":0})
        };
        let best = json!({"params":ResistanceShortParams::default(),
            "analytics":{"clusterEnabled":false,"clusterGapMinutes":null,"timeShiftMinutes":0,"priceChangePct":null,"setupMaturity":null,"horizonMinutes":1},
            "matrix":[cell(8.0,1.0,2u64,1u64),cell(16.0,4.0,3u64,0u64)],"observationCutoff":180,"trendMode":"mean",
            "provenance":{"optimizerVersion":"resistance-native-study-1","seed":7,"snapshotHash":"fixture-original-only",
                "capturedAt":"1970-01-01T00:03:00Z","nativeStudyHash":"a".repeat(64),"nativeInputHash":"b".repeat(64),
                "frozenInput":{"version":2,"codec":"framed-cbor-2","kind":"resistance_hlc_1m"}}});
        let archive = json!({"version":1,"kernel":"original-resistance-manual-close-1","fromUnix":0,"toUnix":120,
            "observationCutoff":180,"tpPct":8.0,"slPct":4.0,"trendMode":"mean","analytics":best["analytics"],"provenance":best["provenance"],
            "modelDaily":[{"dayStartUnix":0,"rowCount":4,"tpCount":2,"slCount":1,"meanR":1.0}]});
        let result = json!({"nativeResultVersion":1,"nativeStudyHash":"a".repeat(64),"nativeInputHash":"b".repeat(64),"best":best});
        (spec, result, archive)
    }

    #[test]
    fn native_job_source_round_trips_selected_terms_and_identity() {
        let (spec, mut result, mut archive) = saved();
        result["best"]["analytics"]["timeShiftMinutes"] = json!(5);
        result["best"]["analytics"]["priceChangePct"] = json!(-1.5);
        archive["analytics"] = result["best"]["analytics"].clone();
        let native = decode(&spec, &result, &archive).unwrap();
        let mut job = crate::study_actual::runtime::tests::source();
        assert!(json!(job).get("nativeParams").is_none());
        job.algorithm_id = RESISTANCE_SHORT_ALGORITHM_ID.into();
        job.algorithm_version = RESISTANCE_SHORT_ALGORITHM_VERSION.into();
        job.params = Value::Null;
        job.native_params = Some(native.params);
        job.continuous = false;
        job.analytics = native.analytics;
        job.tp_pct = native.selected.tp_pct;
        job.sl_pct = native.selected.sl_pct;
        job.source_identity = "a".repeat(32);
        let wire = json!(job);
        assert_eq!(wire["nativeParams"], result["best"]["params"]);
        let restored: super::super::Source = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(json!(restored), wire);
        let view = super::super::OriginalSource::from(&restored);
        assert_eq!(view.native_params, job.native_params);
        assert_eq!(view.source_identity, job.source_identity);
        assert!(matches!(view.direction, setups_analytics::TradeDirection::Short));
        assert_eq!((view.tp_pct, view.sl_pct), (8.0, 4.0));
        assert_eq!(view.analytics.time_shift_minutes, 5);
        assert_eq!(view.analytics.price_change_pct, Some(-1.5));
    }

    #[test]
    fn native_original_uses_archive_pair_not_matrix_maximum_and_keeps_native_params() {
        let (spec, result, archive) = saved();
        let source = decode(&spec, &result, &archive).unwrap();
        assert_eq!(source.selected.tp_pct, 8.0);
        assert_eq!(source.params, ResistanceShortParams::default());
        assert_eq!(source.endpoint().unwrap()["decisionR"]["value"], 1.0);
        assert_eq!(source.model_daily.as_ref().unwrap()[0].row_count, 4);
        assert_eq!(source.analytics.horizon_minutes, 1);
    }

    #[test]
    fn native_original_model_uses_saved_mean_and_full_scientific_weights() {
        let (spec, result, archive) = saved();
        let original = (spec.clone(), result.clone(), archive.clone());
        let source = decode(&spec, &result, &archive).unwrap();
        let artifact = source.model(7, &"a".repeat(32), &spec, &result).unwrap();
        assert!(artifact.native_manual_original);
        assert_eq!((artifact.from_unix, artifact.to_unix), (0, 120));
        assert!(artifact.source.forecast.is_none());
        assert_eq!(artifact.source.tp_pct, 8.0);
        assert_eq!(artifact.source.sl_pct, 4.0);
        assert_eq!(artifact.source.provenance.observation_cutoff, 180);
        assert_eq!(
            artifact.selected_cell.as_ref().unwrap().raw_r.as_ref(),
            Some(&1.0)
        );
        let point = &artifact.daily.as_ref().unwrap()[0];
        assert_eq!((point.row_count, point.tp_count, point.sl_count), (4, 2, 1));
        assert_eq!(point.mean_r, Some(1.0));
        assert_eq!((spec, result, archive), original);
    }

    #[test]
    fn native_original_missing_pair_duplicates_and_input_free_result_fail_explicitly() {
        let (spec, mut result, mut archive) = saved();
        archive["tpPct"] = json!(12.0);
        assert_eq!(
            decode(&spec, &result, &archive).unwrap_err(),
            "original_pair_mismatch"
        );
        archive["tpPct"] = json!(8.0);
        let duplicate = result["best"]["matrix"][0].clone();
        result["best"]["matrix"]
            .as_array_mut()
            .unwrap()
            .push(duplicate);
        assert_eq!(
            decode(&spec, &result, &archive).unwrap_err(),
            "original_pair_mismatch"
        );
        result["best"] = Value::Null;
        assert_eq!(
            decode(&spec, &result, &archive).unwrap_err(),
            "winner_missing"
        );
    }

    #[test]
    fn native_original_missing_daily_weights_and_forecast_stay_missing_not_fabricated() {
        let (spec, result, mut archive) = saved();
        archive.as_object_mut().unwrap().remove("modelDaily");
        let source = decode(&spec, &result, &archive).unwrap();
        assert!(source.model_daily.is_none());
        assert_eq!(
            source
                .model(7, &"a".repeat(32), &spec, &result)
                .unwrap_err(),
            "manual_original_weights_unavailable"
        );
        assert_eq!(
            source.endpoint().unwrap()["forecastR"]["status"],
            "unavailable"
        );
        assert_eq!(source.endpoint().unwrap()["counts"]["unclosed"], 1);
    }

    #[test]
    fn native_original_incomplete_params_and_archive_provenance_do_not_default_to_success() {
        let (spec, mut result, archive) = saved();
        result["best"]["params"]
            .as_object_mut()
            .unwrap()
            .remove("minScore");
        assert_eq!(
            decode(&spec, &result, &archive).unwrap_err(),
            "winning_parameters_unavailable"
        );
        let (spec, result, mut archive) = saved();
        archive["provenance"]["nativeInputHash"] = json!("c".repeat(64));
        assert_eq!(
            decode(&spec, &result, &archive).unwrap_err(),
            "original_provenance_invalid"
        );
    }

    #[test]
    fn native_original_does_not_replace_blend_decision_with_pure_forecast() {
        let (mut spec, mut result, mut archive) = saved();
        for value in [&mut spec, &mut result["best"], &mut archive] {
            value["trendMode"] = json!("blend");
            value["forecast"] = json!(ForecastRecipe::engineering_baseline());
            value["trendBlendLambda"] = json!(0.7);
        }
        let cell = &mut result["best"]["matrix"][0];
        cell["meanRiskExpectancy"] = json!(1.0);
        cell["forecastRiskExpectancy"] = json!(0.5);
        cell["riskExpectancy"] = json!(0.65);
        let source = decode(&spec, &result, &archive).unwrap();
        let endpoint = source.endpoint().unwrap();
        assert_eq!(endpoint["meanR"]["value"], 1.0);
        assert_eq!(endpoint["forecastR"]["value"], 0.5);
        assert_eq!(endpoint["decisionR"]["value"], 0.65);
        assert_eq!(source.objective.trend_mode, TrendMode::Blend);
    }

    #[test]
    fn native_original_rejects_mismatched_recipe_and_cannot_claim_actual_refresh_eligibility() {
        let (spec, mut result, archive) = saved();
        result["best"]["trendMode"] = json!("forecast");
        assert_eq!(
            decode(&spec, &result, &archive).unwrap_err(),
            "original_recipe_mismatch"
        );
        // NativeOriginal deliberately has no Source.params, replay_start(),
        // refresh_eligibility(), executable job serialization or admission hook.
    }
}
