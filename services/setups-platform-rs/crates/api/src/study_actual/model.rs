use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_domain::{
    AlgorithmParams,
    expectancy::{ExpectancyArtifact, ExpectancyObjective, MetricAvailability},
    triangles::{DirectionalTrianglesParams, GeometryTrianglesParams, TRIANGLES_IDENTITY, TrianglesParams},
};
use setups_optimizer::{EffectiveAnalytics, StudyBest, StudyInstrument, StudyRequest};
use sqlx::{PgPool, Row};

#[path = "native_original.rs"]
pub(crate) mod native_original;
#[path = "native_continuous_original.rs"]
pub(crate) mod native_continuous_original;

pub const MAX_CANDLES: i64 = 200_000;
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Source {
    pub algorithm_id: String,
    pub algorithm_version: String,
    pub params: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_params: Option<setups_domain::resistance::ResistanceShortParams>,
    pub instruments: Vec<StudyInstrument>,
    pub start_unix: f64,
    pub execution_started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub research_period_end_unix: Option<i64>,
    pub direction: setups_analytics::TradeDirection,
    pub analytics: EffectiveAnalytics,
    pub tp_pct: f64,
    pub sl_pct: f64,
    pub continuous: bool,
    pub objective: ExpectancyObjective,
    pub original_endpoint: Value,
    pub source_artifact_id: Option<i64>,
    pub artifact: Option<ExpectancyArtifact>,
    pub source_identity: String,
    pub selection_from_open_unix: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub canonical_inputs: Vec<(i64, i64)>,
}

/// Saved presentation facts only. Never serialized as an executable actual job.
/// The request owns this bounded metadata/artifact until render or read completes.
#[derive(Debug, Clone)]
pub(crate) struct OriginalSource {
    pub algorithm_id: String,
    pub algorithm_version: String,
    pub start_unix: f64,
    pub execution_started_at: DateTime<Utc>,
    pub research_period_end_unix: Option<i64>,
    pub direction: setups_analytics::TradeDirection,
    pub analytics: EffectiveAnalytics,
    pub tp_pct: f64,
    pub sl_pct: f64,
    pub objective: ExpectancyObjective,
    pub original_endpoint: Value,
    pub source_artifact_id: Option<i64>,
    pub artifact: Option<ExpectancyArtifact>,
    pub source_identity: String,
    pub native_params: Option<setups_domain::resistance::ResistanceShortParams>,
    pub model_unavailable: Option<&'static str>,
    pub native_archive: Option<native_continuous_original::NativeArchive>,
}

impl From<&Source> for OriginalSource {
    fn from(source: &Source) -> Self {
        Self {
            algorithm_id: source.algorithm_id.clone(),
            algorithm_version: source.algorithm_version.clone(),
            start_unix: source.start_unix,
            execution_started_at: source.execution_started_at,
            research_period_end_unix: source.research_period_end_unix,
            direction: source.direction,
            analytics: source.analytics.clone(),
            tp_pct: source.tp_pct,
            sl_pct: source.sl_pct,
            objective: source.objective,
            original_endpoint: source.original_endpoint.clone(),
            source_artifact_id: source.source_artifact_id,
            artifact: source.artifact.clone(),
            source_identity: source.source_identity.clone(),
            native_params: source.native_params.clone(),
            model_unavailable: None,
            native_archive: None,
        }
    }
}

impl OriginalSource {
    pub fn display_start(&self) -> Result<DateTime<Utc>, &'static str> {
        match self.research_period_end_unix {
            Some(end) => DateTime::from_timestamp(end, 0).ok_or("study_period_unavailable"),
            None => Ok(self.execution_started_at),
        }
    }
}

async fn native_study(pool: &PgPool, study: i64, owner: &str) -> Result<bool, &'static str> {
    sqlx::query_scalar("select algorithm_id='resistance_short' or coalesce(spec->>'algorithmId'='resistance_short',false) from optimization_studies where id=$1 and owner_id=$2")
        .bind(study).bind(owner).fetch_optional(pool).await
        .map_err(|_| "study_actual_storage_unavailable")?.ok_or("study_not_found")
}

pub(crate) async fn original_view(
    pool: &PgPool, study: i64, owner: &str,
) -> Result<OriginalSource, &'static str> {
    if native_study(pool, study, owner).await? {
        if let Some(source)=native_continuous_original::load(pool,study,owner).await? {return Ok(source);}
        return native_original::load(pool, study, owner).await;
    }
    match load_source(pool, study, owner, None, true, &[]).await? {
        LoadedSource::Original(source) => Ok(source),
        LoadedSource::Replay(..) => unreachable!("view-only load cannot return replay source"),
    }
}

pub async fn source(
    pool: &PgPool,
    study: i64,
    owner: &str,
    cutoff: i64,
) -> Result<Source, &'static str> {
    source_with_work(pool, study, owner, cutoff).await.map(|(source, _)| source)
}

pub(super) async fn source_with_work(
    pool: &PgPool, study: i64, owner: &str, cutoff: i64,
) -> Result<(Source, i64), &'static str> {
    let (row_id, spec_id): (String, Option<String>) = sqlx::query_as(
        "select algorithm_id, spec->>'algorithmId' from optimization_studies where id=$1 and owner_id=$2",
    )
    .bind(study)
    .bind(owner)
    .fetch_optional(pool)
    .await
    .map_err(|_| "study_actual_storage_unavailable")?
    .ok_or("study_not_found")?;
    if row_id == setups_domain::resistance::RESISTANCE_SHORT_ALGORITHM_ID && spec_id.as_ref() == Some(&row_id) {
        let manual: bool = sqlx::query_scalar("select origin='manual' from optimization_studies where id=$1 and owner_id=$2")
            .bind(study).bind(owner).fetch_one(pool).await.map_err(|_| "study_actual_storage_unavailable")?;
        if !manual { return Err("study_actual_native_refresh_unsupported"); }
        let original = native_original::load(pool, study, owner).await?;
        let artifact = original.artifact.ok_or(original.model_unavailable.unwrap_or("original_series_unavailable"))?;
        let end = original.research_period_end_unix.ok_or("study_period_unavailable")?;
        if end > cutoff || artifact.source.provenance.observation_cutoff > cutoff { return Err("combined_cutoff_invalid"); }
        let universe: Value = sqlx::query_scalar("select spec->'instruments' from optimization_studies where id=$1 and owner_id=$2 and origin='manual' and md5(spec::text||coalesce(result::text,'null'))=$3 and octet_length(spec::text)<=8388608")
            .bind(study).bind(owner).bind(&original.source_identity).fetch_optional(pool).await
            .map_err(|_| "study_actual_storage_unavailable")?.ok_or("study_actual_source_invalid")?;
        let instruments: Vec<StudyInstrument> = serde_json::from_value(universe).map_err(|_| "study_universe_unavailable")?;
        validate_universe(&instruments)?;
        let first = first_signal_open(DateTime::from_timestamp(end, 0).ok_or("study_period_unavailable")?);
        let mut selection = first;
        if original.analytics.cluster_enabled {
            let maturity = original.analytics.setup_maturity.ok_or("selection_recipe_unavailable")?;
            selection -= original.analytics.cluster_gap_minutes.ok_or("selection_recipe_unavailable")? * 60;
            if maturity > 0.0 { selection = selection.min(artifact.source.provenance.from_unix); }
        }
        let source = Source {
            algorithm_id: original.algorithm_id, algorithm_version: original.algorithm_version,
            params: Value::Null, native_params: original.native_params, instruments,
            start_unix: original.start_unix, execution_started_at: original.execution_started_at,
            research_period_end_unix: Some(end), direction: original.direction, analytics: original.analytics,
            tp_pct: original.tp_pct, sl_pct: original.sl_pct, continuous: false, objective: original.objective,
            original_endpoint: original.original_endpoint, source_artifact_id: None, artifact: Some(artifact),
            source_identity: original.source_identity, selection_from_open_unix: selection, canonical_inputs: Vec::new(),
        };
        super::runtime::validate_resistance_source(&source, cutoff)?;
        let work = source.refresh_eligibility(cutoff, 0, true)?;
        return Ok((source, work));
    }
    if crate::optimization::triangle_direction(&row_id).is_some()
        || spec_id.as_deref().and_then(crate::optimization::triangle_direction).is_some() {
        if spec_id.as_deref()!=Some(row_id.as_str()) { return Err("study_actual_native_refresh_unsupported"); }
        let value=original_source(pool,study,owner).await?;
        let cutoff=cutoff.div_euclid(60)*60;
        if value.algorithm_id!=row_id || cutoff < value.replay_start()?.timestamp() {
            return Err("study_actual_source_invalid");
        }
        crate::optimization::snapshot::exact::ExactSnapshot::directional_params(
            (&value.algorithm_id,&value.algorithm_version,value.direction),&value.params)
            .map_err(|_|"winning_parameters_unavailable")?;
        let work=value.refresh_eligibility(cutoff,0,true)?;
        return Ok((value,work));
    }
    // Unknown legacy IDs retain the errors from the normal source validation.
    if [Some(row_id.as_str()), spec_id.as_deref()]
        .into_iter()
        .flatten()
        .any(|id| crate::controls::actual_refresh_supported(id) == Some(false))
    {
        return Err("study_actual_native_refresh_unsupported");
    }
    replay_source(pool, study, owner, Some(cutoff), &[]).await
}

/// Original viewing never inherits a refresh job's current-period admission budget.
pub async fn original_source(
    pool: &PgPool,
    study: i64,
    owner: &str,
) -> Result<Source, &'static str> {
    replay_source(pool, study, owner, None, &[]).await.map(|(source, _)| source)
}

enum LoadedSource {
    Original(OriginalSource),
    Replay(Source, i64),
}

pub(super) type ActualFixtures = &'static [setups_domain::parameter_metadata::AlgorithmIdentity];

#[cfg(any(test, feature = "replay-test-support"))]
pub(super) fn fixture_module(
    allowed: ActualFixtures, id: &str, version: &str,
) -> Result<Option<&'static setups_detector::replay_test_support::ReplayModule>, &'static str> {
    if !allowed.iter().any(|entry| entry.algorithm_id == id) {
        return Ok(None);
    }
    if !allowed.iter().any(|entry| (entry.algorithm_id, entry.version) == (id, version)) {
        return Err("algorithm_version_unavailable");
    }
    setups_detector::replay_test_support::replay_module(id, version)
        .map(Some).ok_or("algorithm_version_unavailable")
}

#[cfg(test)]
pub(crate) async fn fixture_original_view(
    pool: &PgPool, study: i64, owner: &str, allowed: ActualFixtures,
) -> Result<OriginalSource, &'static str> {
    match load_source(pool, study, owner, None, true, allowed).await? {
        LoadedSource::Original(source) => Ok(source),
        LoadedSource::Replay(..) => unreachable!("view-only load cannot return replay source"),
    }
}

#[cfg(feature = "replay-test-support")]
pub(super) async fn fixture_source(
    pool: &PgPool, study: i64, owner: &str, cutoff: i64, allowed: ActualFixtures,
) -> Result<(Source, i64), &'static str> {
    replay_source(pool, study, owner, Some(cutoff), allowed).await
}

pub(super) fn validate_replay_params(
    id: &str,
    version: &str,
    params: &AlgorithmParams,
) -> Result<(), &'static str> {
    if params.algorithm_id() != id
        || !setups_domain::parameter_metadata::numeric_parameters(id)
            .is_some_and(|registration| registration.service_replay && registration.version == version)
    {
        return Err("algorithm_version_unavailable");
    }
    if crate::replay::validate_algorithm_params(params).is_some() {
        return Err("winning_parameters_unavailable");
    }
    Ok(())
}

fn triangle_id(id: &str) -> bool {
    [TRIANGLES_IDENTITY, DirectionalTrianglesParams::<true>::IDENTITY, DirectionalTrianglesParams::<false>::IDENTITY]
        .iter().any(|identity| id == identity.algorithm_id)
}

fn validate_triangle_winner(row_id: &str, spec_id: &str, version: &str, direction: setups_analytics::TradeDirection, params: &Value) -> Result<(), &'static str> {
    use setups_analytics::TradeDirection::{Long, Short};
    if row_id != spec_id {
        return Err("algorithm_version_unavailable");
    }
    let matches = |id: setups_domain::parameter_metadata::AlgorithmIdentity| (spec_id, version) == (id.algorithm_id, id.version);
    if matches(TRIANGLES_IDENTITY) {
        complete_winner::<TrianglesParams>(params)
    } else if matches(DirectionalTrianglesParams::<true>::IDENTITY) && direction == Long {
        complete_winner::<DirectionalTrianglesParams<true>>(params)
    } else if matches(DirectionalTrianglesParams::<false>::IDENTITY) && direction == Short {
        complete_winner::<DirectionalTrianglesParams<false>>(params)
    } else if matches(GeometryTrianglesParams::<true>::IDENTITY) && direction == Long {
        complete_winner::<GeometryTrianglesParams<true>>(params)
    } else if matches(GeometryTrianglesParams::<false>::IDENTITY) && direction == Short {
        complete_winner::<GeometryTrianglesParams<false>>(params)
    } else {
        Err("algorithm_version_unavailable")
    }
}

fn complete_winner<T: serde::de::DeserializeOwned + Serialize>(params: &Value) -> Result<(), &'static str> {
    let winner: T = serde_json::from_value(params.clone()).map_err(|_| "winning_parameters_unavailable")?;
    // Admission may fill defaults, but a saved winner must contain every effective field.
    if json!(winner).as_object().unwrap().keys().any(|key| params.get(key).is_none()) {
        return Err("winning_parameters_unavailable");
    }
    Ok(())
}

async fn replay_source(pool: &PgPool, study: i64, owner: &str, cutoff: Option<i64>, allowed: ActualFixtures) -> Result<(Source, i64), &'static str> {
    match load_source(pool, study, owner, cutoff, false, allowed).await? {
        LoadedSource::Replay(source, work) => Ok((source, work)),
        LoadedSource::Original(_) => unreachable!("replay load cannot return original view"),
    }
}

async fn load_source(
    pool: &PgPool,
    study: i64,
    owner: &str,
    refresh_cutoff: Option<i64>,
    view_only: bool,
    _allowed: ActualFixtures,
) -> Result<LoadedSource, &'static str> {
    let row=sqlx::query("select s.spec,s.result,s.events,s.status,s.origin,s.algorithm_id,g.id generation_id,g.expectancy_artifact_id,
        g.status generation_status, case when not $3 and s.algorithm_id in ($4,$5) and g.algorithm_id=s.algorithm_id
            and g.slot_id=s.continuous_slot_id and g.result->'best'=s.result->'best' then g.result->'selectedCell' end generation_pair,
        coalesce(g.execution_started_at,s.execution_started_at) execution_start,md5(s.spec::text||coalesce(s.result::text,'null')) identity
        from optimization_studies s left join continuous_generations g on g.id=s.continuous_generation_id and g.owner_id=s.owner_id and g.study_id=s.id
        where s.id=$1 and s.owner_id=$2")
        .bind(study).bind(owner).bind(view_only).bind(DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id)
        .bind(DirectionalTrianglesParams::<false>::IDENTITY.algorithm_id)
        .fetch_optional(pool).await.map_err(|_|"study_actual_storage_unavailable")?.ok_or("study_not_found")?;
    if !matches!(
        row.get::<String, _>("status").as_str(),
        "completed" | "cancelled" | "failed"
    ) {
        return Err("study_active");
    }
    let spec: StudyRequest =
        serde_json::from_value(row.get("spec")).map_err(|_| "study_recipe_unavailable")?;
    let period_end = DateTime::from_timestamp(spec.to_unix, 0)
        .filter(|_| spec.from_unix >= 0 && spec.from_unix < spec.to_unix)
        .ok_or("study_period_unavailable")?;
    let result: Value = row
        .get::<Option<Value>, _>("result")
        .ok_or("winner_missing")?;
    let best: StudyBest =
        serde_json::from_value(result.get("best").cloned().ok_or("winner_missing")?)
            .map_err(|_| "winner_recipe_unavailable")?;
    let start = row
        .get::<Option<DateTime<Utc>>, _>("execution_start")
        .or_else(|| {
            // Preserve legacy RFC3339 nanoseconds; malformed markers do not hide a
            // later valid retained execution event. Never substitute created_at.
            let events: Value = row.get("events");
            events
                .as_array()?
                .iter()
                .filter(|e| e["kind"] == "started")
                .find_map(|e| DateTime::parse_from_rfc3339(e["at"].as_str()?).ok())
                .map(|t| t.with_timezone(&Utc))
        })
        .ok_or("execution_start_unavailable")?;
    let origin: String = row.get("origin");
    #[cfg(any(test, feature = "replay-test-support"))]
    let fixture = fixture_module(_allowed, &spec.algorithm_id, &spec.algorithm_version)?;
    #[cfg(not(any(test, feature = "replay-test-support")))]
    let fixture = None::<()>;
    #[cfg(test)]
    if view_only && let Some(module) = fixture {
        if origin != "continuous" || row.get::<String, _>("algorithm_id") != spec.algorithm_id {
            return Err("algorithm_version_unavailable");
        }
        (module.warmup_minutes)(&json!(best.params)).map_err(|_| "winning_parameters_unavailable")?;
    }
    let row_id: &str = row.get("algorithm_id");
    let directional_chain = origin == "continuous" && crate::optimization::triangle_direction(row_id).is_some();
    let triangle = directional_chain || origin == "manual" && (triangle_id(&spec.algorithm_id) || triangle_id(row_id));
    // finish_search completes the study before the generation seals its original and final decision.
    let generation_pair = if directional_chain && !view_only {
        match row.get::<Option<&str>, _>("generation_status") {
            Some("running") => return Err("study_actual_generation_pending"),
            Some("completed") => Some(row.get::<Option<Value>, _>("generation_pair").ok_or("study_actual_source_invalid")?),
            _ => return Err("study_actual_source_invalid"),
        }
    } else { None };
    let params = if triangle {
        validate_triangle_winner(row_id, &spec.algorithm_id, &spec.algorithm_version, spec.direction, &result["best"]["params"])?;
        if !view_only && spec.algorithm_id != TRIANGLES_IDENTITY.algorithm_id
            && (row.get::<&str,_>("status")!="completed" || result["best"]["partial"]==true) {
            return Err("study_actual_source_invalid");
        }
        if !view_only && spec.algorithm_id == TRIANGLES_IDENTITY.algorithm_id {
            return Err("winning_parameters_unavailable");
        }
        None
    } else if fixture.is_some() { None } else { match setups_optimizer::saved_algorithm_params(&spec.algorithm_id, &best.params) {
        Ok(params) => {
            validate_replay_params(&spec.algorithm_id, &spec.algorithm_version, &params)?;
            Some(params)
        }
        Err(_) if view_only && origin == "manual"
            && setups_domain::parameter_metadata::numeric_parameters(&spec.algorithm_id).is_none() => {
            let module = crate::controls::manual_numeric_module(&spec.algorithm_id).ok_or("winning_parameters_unavailable")?;
            if row.get::<String, _>("algorithm_id") != spec.algorithm_id || module.parameters.algorithm_version != spec.algorithm_version {
                return Err("algorithm_version_unavailable");
            }
            module.parameters.validate_params(&best.params).map_err(|_| "winning_parameters_unavailable")?;
            None
        }
        Err(_) => return Err("winning_parameters_unavailable"),
    }};
    validate_universe(&spec.instruments)?;
    let a = &best.analytics;
    if a.horizon_minutes <= 0
        || a.horizon_minutes > 525_600
        || a.time_shift_minutes.abs() > 525_600
        || a.price_change_pct.is_some_and(|p| !p.is_finite())
        || a.cluster_enabled && a.cluster_gap_minutes.is_none_or(|g| g <= 0 || g > 525_600)
    {
        return Err("trade_conditions_unavailable");
    }
    let continuous = origin == "continuous";
    let maturity = a.setup_maturity.unwrap_or(spec.setup_maturity);
    if !maturity.is_finite() || !(0.0..=1.0).contains(&maturity) || continuous && maturity != 0.0 {
        return Err("selection_recipe_unavailable");
    }
    let selected = if spec.forecast.is_some() {
        setups_optimizer::select_robust_cell_for_mode(
            &best.matrix,
            &spec.tp_levels,
            &spec.sl_levels,
            spec.min_closed_per_cell,
            spec.trend_mode,
        )
    } else {
        setups_optimizer::select_robust_cell(
            &best.matrix,
            &spec.tp_levels,
            &spec.sl_levels,
            spec.min_closed_per_cell,
        )
    }
    .map_err(|_| "recommended_pair_unavailable")?
    .ok_or("recommended_pair_unavailable")?;
    if generation_pair.is_some_and(|pair| pair["tpPct"].as_f64() != Some(selected.tp_pct)
        || pair["slPct"].as_f64() != Some(selected.sl_pct)) {
        return Err("original_pair_mismatch");
    }
    let objective = source_objective(&spec)?;
    let cell = best
        .matrix
        .iter()
        .find(|c| c.tp_pct == selected.tp_pct && c.sl_pct == selected.sl_pct)
        .ok_or("recommended_pair_unavailable")?;
    let available = |v: Option<f64>| match v.filter(|v| v.is_finite()) {
        Some(value) => json!({"status":"available","value":value}),
        None => json!({"status":"unavailable","reason":"saved_metric_unavailable"}),
    };
    let endpoint = json!({"meanR":available(cell.mean_risk_expectancy.or(cell.risk_expectancy.filter(|_|spec.trend_mode.is_mean()))),"forecastR":available(cell.forecast_risk_expectancy.or(cell.risk_expectancy.filter(|_|spec.trend_mode==setups_domain::trend::TrendMode::Forecast))),"decisionR":available(cell.risk_expectancy),"atUnix":best.observation_cutoff,
        "counts":{"total":cell.closed_count+cell.unclosed_count+cell.no_data_count+cell.price_change_filtered_count,"closed":cell.closed_count,"tp":cell.tp_count,"sl":cell.sl_count,
            "gateFailed":cell.price_change_filtered_count,"unclosed":cell.unclosed_count,"noData":cell.no_data_count}});
    let artifact_row=sqlx::query("select id,numerical_snapshot from study_expectancy_artifacts where owner_id=$1 and source_study_id=$2 and revision_key='original' and tp_pct=$3 and sl_pct=$4 order by id desc limit 1")
        .bind(owner).bind(study).bind(selected.tp_pct).bind(selected.sl_pct).fetch_optional(pool).await.map_err(|_|"study_actual_storage_unavailable")?;
    let artifact = artifact_row
        .as_ref()
        .and_then(|r| {
            serde_json::from_value::<ExpectancyArtifact>(r.get("numerical_snapshot")).ok()
        })
        .filter(|a| {
            a.validate().is_ok()
                && a.source.study_id == study.to_string()
                && a.source.provenance.snapshot_hash == best.provenance.snapshot_hash
                && a.source.forecast == spec.forecast
        });
    let artifact_id = artifact
        .as_ref()
        .and_then(|_| artifact_row.as_ref().map(|r| r.get::<i64, _>("id")));
    if directional_chain {
        let generation = row.get::<Option<i64>, _>("generation_id").ok_or("study_actual_source_invalid")?;
        let saved = &artifact.as_ref().ok_or("original_outcomes_not_persisted")?.source;
        if artifact_id != row.get::<Option<i64>, _>("expectancy_artifact_id")
            || saved.generation_id.as_deref() != Some(generation.to_string().as_str())
            || saved.provenance.from_unix != spec.from_unix || saved.provenance.to_unix != spec.to_unix
            || saved.provenance.algorithm_id != spec.algorithm_id || saved.provenance.algorithm_version != spec.algorithm_version
            || saved.tp_pct != selected.tp_pct || saved.sl_pct != selected.sl_pct || json!(saved.direction) != json!(spec.direction)
        {
            return Err("study_actual_source_invalid");
        }
    }
    let mut analytics = best.analytics;
    analytics.setup_maturity = Some(maturity);
    let original = OriginalSource {
        algorithm_id: spec.algorithm_id, algorithm_version: spec.algorithm_version,
        start_unix: spec.to_unix as f64, execution_started_at: start, research_period_end_unix: Some(spec.to_unix),
        direction: spec.direction, analytics, tp_pct: selected.tp_pct, sl_pct: selected.sl_pct, objective,
        original_endpoint: endpoint, source_artifact_id: artifact_id, artifact, source_identity: row.get("identity"),
        native_params: None, model_unavailable: None, native_archive: None,
    };
    if view_only { return Ok(LoadedSource::Original(original)); }
    #[cfg(feature = "replay-test-support")]
    let fixture_recipe = if let Some(module) = fixture {
        if origin != "manual" || row.get::<String, _>("algorithm_id") != original.algorithm_id {
            return Err("algorithm_version_unavailable");
        }
        let value = json!(best.params);
        let minutes = (module.warmup_minutes)(&value).map_err(|_| "winning_parameters_unavailable")?;
        Some((value, minutes, 0))
    } else { None };
    #[cfg(not(feature = "replay-test-support"))]
    let fixture_recipe = None;
    let (params, warmup_minutes, cooldown_minutes) = if triangle {
        // Keep the exact validated winner (including TF order). No numeric replay adapter.
        (result["best"]["params"].clone(), None, 0)
    } else if let Some((params, minutes, cooldown)) = fixture_recipe {
        (params, Some(minutes), cooldown)
    } else {
        let params = params.ok_or("winning_parameters_unavailable")?;
        (json!(params), Some(i64::from(params.baseline_long_days()) * 1440), i64::from(params.cooldown_minutes()))
    };
    let analytics = &original.analytics;
    let context_open = first_signal_open(period_end)
        - analytics.cluster_gap_minutes
            .filter(|_| analytics.cluster_enabled)
            .unwrap_or(0)
            * 60
        - cooldown_minutes * 60;
    // Nonzero manual maturity depends on both ends of a cluster. Retain its
    // original detector interval as context, not a truncated first cluster.
    let selection_from_open_unix = if !continuous && analytics.cluster_enabled && maturity > 0.0 {
        spec.from_unix.min(context_open)
    } else {
        context_open
    };
    let value = Source {
        native_params: None,
        algorithm_id: original.algorithm_id,
        algorithm_version: original.algorithm_version,
        params,
        instruments: spec.instruments,
        start_unix: spec.to_unix as f64,
        execution_started_at: start,
        research_period_end_unix: Some(spec.to_unix),
        direction: spec.direction,
        analytics: original.analytics,
        tp_pct: selected.tp_pct,
        sl_pct: selected.sl_pct,
        continuous,
        objective,
        original_endpoint: original.original_endpoint,
        source_artifact_id: artifact_id,
        artifact: original.artifact,
        source_identity: original.source_identity,
        selection_from_open_unix,
        canonical_inputs: Vec::new(),
    };
    let work = match refresh_cutoff {
        Some(cutoff) => value.refresh_eligibility(cutoff, warmup_minutes.ok_or("study_actual_native_refresh_unsupported")?, fixture.is_some())?,
        None => 0,
    };
    Ok(LoadedSource::Replay(value, work))
}

pub(crate) fn source_objective(spec: &StudyRequest) -> Result<ExpectancyObjective, &'static str> {
    saved_objective(spec.trend_mode, spec.trend_bend_days, spec.trend_blend_lambda, spec.forecast)
}

pub(crate) fn saved_objective(
    trend_mode: setups_domain::trend::TrendMode,
    trend_bend_days: setups_domain::trend::TrendBendDays,
    trend_blend_lambda: setups_domain::trend::TrendBlendLambda,
    forecast: Option<setups_domain::forecast::ForecastRecipe>,
) -> Result<ExpectancyObjective, &'static str> {
    // Same method dispatch as optimizer::trend::effective_bend: the legacy
    // spec bend is inactive for explicit recipes. Never rewrite the saved spec.
    let bend = match forecast {
        Some(setups_domain::forecast::ForecastRecipe::TrendSumR { .. }) => return Err("unsupported_study_forecast"),
        Some(setups_domain::forecast::ForecastRecipe::Trend { bend_days, .. }) => bend_days,
        Some(setups_domain::forecast::ForecastRecipe::DecayedProbability { .. }) => {
            setups_domain::trend::TrendBendDays::Linear
        }
        None => trend_bend_days,
    };
    let objective = ExpectancyObjective {
        version: 1,
        trend_mode,
        trend_bend_days: bend,
        trend_blend_lambda,
        forecast,
    };
    objective
        .validate()
        .map_err(|_| "objective_recipe_invalid")?;
    Ok(objective)
}

fn validate_universe(instruments: &[StudyInstrument]) -> Result<(), &'static str> {
    let mut identities = std::collections::BTreeSet::new();
    if instruments.is_empty() || instruments.len() > 1000 || instruments.iter().any(|i| {
        i.exchange.is_empty() || i.category.is_empty() || i.symbol.is_empty()
            || i.exchange.len() + i.category.len() + i.symbol.len() > 390
            || !identities.insert((&i.exchange, &i.category, &i.symbol))
    }) { return Err("study_universe_unavailable"); }
    Ok(())
}

pub fn first_signal_open(start: DateTime<Utc>) -> i64 {
    let first_close = if start.timestamp() % 60 == 0 && start.timestamp_subsec_nanos() == 0 {
        start.timestamp()
    } else {
        start.timestamp().div_euclid(60) * 60 + 60
    };
    first_close - 60
}
impl Source {
    pub(super) fn canonical_work(&self, cutoff: i64) -> Result<i64, &'static str> {
        if cutoff <= 0 || cutoff % 60 != 0 || self.canonical_inputs.len() != self.instruments.len() {
            return Err("study_actual_source_invalid");
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut work = 0;
        for &(id, start) in &self.canonical_inputs {
            if !(1..=i32::MAX as i64).contains(&id) || !ids.insert(id) || !(0..cutoff).contains(&start) || start % 60 != 0 {
                return Err("study_actual_source_invalid");
            }
            let minutes = setups_db::runs::resistance::work_minutes(start, cutoff);
            if minutes > MAX_CANDLES { return Err("study_actual_period_budget_exceeded"); }
            work += minutes;
        }
        if serde_json::to_vec(self).map_or(true, |bytes| bytes.len() > 1024 * 1024) {
            return Err("study_actual_source_budget_exceeded");
        }
        Ok(work)
    }

    pub fn replay_start(&self) -> Result<DateTime<Utc>, &'static str> {
        // Jobs already queued before the change keep their admitted boundary.
        match self.research_period_end_unix {
            Some(end) => DateTime::from_timestamp(end, 0).ok_or("study_period_unavailable"),
            None => Ok(self.execution_started_at),
        }
    }

    pub(super) fn read_bounds(&self, warmup_minutes: i64) -> Result<(i64, i64), &'static str> {
        let warmup = self.selection_from_open_unix.checked_sub(warmup_minutes.checked_mul(60)
            .ok_or("study_actual_period_budget_exceeded")?).ok_or("study_actual_period_budget_exceeded")?;
        let first = first_signal_open(self.replay_start()?);
        let shifted = first.checked_add(self.analytics.time_shift_minutes.min(0).checked_mul(60)
            .ok_or("study_actual_period_budget_exceeded")?).ok_or("study_actual_period_budget_exceeded")?;
        Ok((warmup, warmup.min(shifted)))
    }

    pub(super) fn refresh_eligibility(&self, cutoff: i64, warmup_minutes: i64, fixture: bool) -> Result<i64, &'static str> {
        let input_minutes = if fixture {
            let (_, read_from) = self.read_bounds(warmup_minutes)?;
            cutoff.saturating_sub(read_from).max(0).saturating_add(59) / 60
        } else {
            cutoff.saturating_sub(self.selection_from_open_unix).max(0) / 60 + warmup_minutes
        };
        if cutoff < 0
            || input_minutes > MAX_CANDLES
            || cutoff - self.replay_start()?.timestamp() > 3660 * 86400
        {
            return Err("study_actual_period_budget_exceeded");
        }
        if serde_json::to_vec(self)
            .map_err(|_| "source_invalid")?
            .len()
            > 1024 * 1024
        {
            return Err("study_actual_source_budget_exceeded");
        }
        Ok(input_minutes.saturating_mul(self.instruments.len() as i64))
    }
}

pub fn chart(source: &OriginalSource, cutoff: i64, actual: Vec<Value>) -> Value {
    let unavailable = json!({"status":"unavailable","reason":source.model_unavailable.unwrap_or("original_series_unavailable")});
    let mut report = json!({"sourceArtifactId":source.source_artifact_id,"retrospective":true,"executionStartedAt":source.execution_started_at,"observedThroughUnix":cutoff,
        "actual":{"daily":actual},"historical":{"availability":unavailable,"daily":[]},"originalObjective":source.objective,"originalEndpoint":source.original_endpoint,
        "projection":{"availability":unavailable,"method":null,"points":[],"fittedOnPostStudyData":false}});
    if let Some(end) = source.research_period_end_unix {
        report["researchPeriodEndUnix"] = json!(end);
    }
    if let Some(artifact) = &source.artifact {
        if let MetricAvailability::Available { value } = &artifact.daily {
            report["historical"] = json!({"availability":{"status":"available"},"daily":value.iter().map(|p|json!({"dayUnix":p.day_start_unix,"plotAtUnix":(p.day_start_unix as f64).min(source.start_unix),"meanR":p.mean_r,"closedCount":p.tp_count+p.sl_count,"tpCount":p.tp_count,"slCount":p.sl_count})).collect::<Vec<_>>()});
        }
        // b1 owns the additive typed projection helper; no combined/live-series fitting here.
        if let Ok(series) = artifact.objective_series_through(source.objective, cutoff) {
            if series.decision_r.as_ref().is_some() {
                report["projection"] = json!({"availability":{"status":"available"},"method":series.method,"points":series.curve.iter().map(|(at,value)|json!({"atUnix":at,"value":value})).collect::<Vec<_>>(),"fittedOnPostStudyData":false});
            }
        }
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use setups_domain::{
        forecast::ForecastRecipe,
        trend::{TrendBendDays, TrendBlendLambda, TrendMode},
    };

    #[test]
    fn triangle_original_requires_exact_identity_and_complete_valid_winner() {
        let valid = json!(TrianglesParams::default());
        for (row, spec, version) in [("other", "triangles", "1"), ("triangles", "other", "1"), ("triangles", "triangles", "2")] {
            assert_eq!(validate_triangle_winner(row, spec, version, setups_analytics::TradeDirection::Long, &valid), Err("algorithm_version_unavailable"));
        }
        let check = |params: &Value| validate_triangle_winner("triangles", "triangles", "1", setups_analytics::TradeDirection::Short, params);
        assert_eq!(check(&valid), Ok(()));
        for (key, value) in [("signalMode", json!("late")), ("timeframes", json!(["1m", "1m"])),
            ("atrPeriod", json!(0)), ("minBars", json!(2049)), ("extra", json!(true))] {
            let mut bad = valid.clone();
            bad[key] = value;
            assert_eq!(check(&bad), Err("winning_parameters_unavailable"), "{key}");
        }
        let mut incomplete = valid;
        incomplete.as_object_mut().unwrap().remove("signalMode");
        assert_eq!(check(&incomplete), Err("winning_parameters_unavailable"));
    }

    #[test]
    fn directional_triangle_original_requires_own_complete_winner() {
        use setups_analytics::TradeDirection::{Long, Short};
        for (id, version, side, opposite, valid, foreign) in [
            ("triangles_bullish", "1", Long, Short, json!(DirectionalTrianglesParams::<true>::default()), "bearishAscending"),
            ("triangles_bearish", "1", Short, Long, json!(DirectionalTrianglesParams::<false>::default()), "bullishDescending"),
            ("triangles_bullish", "2", Long, Short, json!(GeometryTrianglesParams::<true>::default()), "bearishAscending"),
            ("triangles_bearish", "2", Short, Long, json!(GeometryTrianglesParams::<false>::default()), "bullishDescending"),
        ] {
            let check = |params: &Value| validate_triangle_winner(id,id,version,side,params);
            assert_eq!(check(&valid),Ok(()));
            assert!(crate::optimization::snapshot::exact::ExactSnapshot::directional_params((id,version,side), &valid).is_ok());
            let other = if version == "1" { "2" } else { "1" };
            assert_eq!(validate_triangle_winner(id,id,other,side,&valid),Err("winning_parameters_unavailable"));
            for (row,spec,version,direction) in [("triangles",id,version,side),(id,"other",version,side),(id,id,"3",side),(id,id,version,opposite)] {
                assert_eq!(validate_triangle_winner(row,spec,version,direction,&valid),Err("algorithm_version_unavailable"));
            }
            for key in valid.as_object().unwrap().keys() {
                let mut missing = valid.clone();
                missing.as_object_mut().unwrap().remove(key);
                assert_eq!(check(&missing),Err("winning_parameters_unavailable"),"{key}");
            }
            for (key,value) in [(foreign,json!(true)),("bullish",json!(true)),("bearish",json!(true)),
                ("timeframes",json!(["1m","1m"])),("atrPeriod",json!(0)),("signalMode",json!("bad"))] {
                let mut invalid = valid.clone();
                invalid[key] = value;
                assert_eq!(check(&invalid),Err("winning_parameters_unavailable"),"{key}");
            }
            assert!(check(&json!(TrianglesParams::default())).is_err());
        }
    }

    #[test]
    fn service_replay_preserves_numeric_validation_errors() {
        use setups_domain::{SpikeDropParams, SpikeParams, resistance::RESISTANCE_SHORT_ALGORITHM_ID};

        for (params, invalid) in [
            (AlgorithmParams::default(), AlgorithmParams::Spike(SpikeParams {
                volume_multiplier: "0".into(), ..SpikeParams::default()
            })),
            (AlgorithmParams::SpikeDrop(SpikeDropParams::default()), AlgorithmParams::SpikeDrop(SpikeDropParams {
                volume_multiplier: "0".into(), ..SpikeDropParams::default()
            })),
        ] {
            let id = params.algorithm_id();
            let version = params.algorithm_version();
            assert_eq!(validate_replay_params(id, version, &params), Ok(()));
            assert_eq!(validate_replay_params(id, "unsupported", &invalid), Err("algorithm_version_unavailable"));
            assert_eq!(validate_replay_params(id, version, &invalid), Err("winning_parameters_unavailable"));
            assert_eq!(validate_replay_params(RESISTANCE_SHORT_ALGORITHM_ID, version, &params), Err("algorithm_version_unavailable"));
        }
    }

    fn objective_spec(mode: TrendMode, forecast: Option<ForecastRecipe>) -> StudyRequest {
        serde_json::from_value(json!({
            "algorithmId":"price_volume_spike","algorithmVersion":"1.1.1",
            "algorithmParams":setups_domain::SpikeParams::default(),
            "analyticsParams":setups_optimizer::AnalyticsParams::default(),
            "instruments":[{"exchange":"fixture","category":"linear","symbol":"FIX"}],
            "fromUnix":0,"toUnix":30*86400,"direction":"short","seed":42,
            "trendMode":mode,"trendBendDays":"30","trendBlendLambda":0.6,"forecast":forecast
        }))
        .unwrap()
    }

    #[test]
    fn source_objective_probability_ignores_retained_trend_bend_without_mutating_spec() {
        for mode in [TrendMode::Forecast, TrendMode::Blend, TrendMode::Mean] {
            let spec = objective_spec(mode, Some(ForecastRecipe::engineering_baseline()));
            let before = serde_json::to_vec(&spec).unwrap();
            let objective =
                source_objective(&spec).expect("valid saved probability recipe must stay eligible");
            assert_eq!(objective.trend_bend_days, TrendBendDays::Linear);
            assert_eq!(objective.trend_mode, mode);
            assert_eq!(objective.trend_blend_lambda, spec.trend_blend_lambda);
            assert_eq!(objective.forecast, spec.forecast);
            assert_eq!(objective.version, 1);
            assert_eq!(serde_json::to_vec(&spec).unwrap(), before);
            let mean = MetricAvailability::Available { value: 0.25 };
            let forecast = MetricAvailability::Available { value: 0.75 };
            let expected = match mode {
                TrendMode::Mean => 0.25,
                TrendMode::Forecast => 0.75,
                TrendMode::Blend => spec.trend_blend_lambda.combine(0.25, 0.75),
            };
            assert_eq!(
                objective.decision(&mean, &forecast).unwrap().as_ref(),
                Some(&expected)
            );
        }
    }

    #[test]
    fn source_objective_explicit_trend_uses_its_own_bend_not_retained_legacy_bend() {
        for mode in [TrendMode::Forecast, TrendMode::Blend] {
            let recipe = ForecastRecipe::Trend {
                version: 1,
                bend_days: TrendBendDays::Seven,
            };
            let spec = objective_spec(mode, Some(recipe));
            let before = serde_json::to_vec(&spec).unwrap();
            let objective = source_objective(&spec).unwrap();
            assert_eq!(objective.trend_bend_days, TrendBendDays::Seven);
            assert_eq!(objective.trend_mode, mode);
            assert_eq!(objective.forecast, Some(recipe));
            assert_eq!(serde_json::to_vec(&spec).unwrap(), before);
        }
    }

    #[test]
    fn source_objective_preserves_legacy_bends_modes_lambda_and_missing_defaults() {
        for mode in [TrendMode::Mean, TrendMode::Forecast, TrendMode::Blend] {
            let spec = objective_spec(mode, None);
            let objective = source_objective(&spec).unwrap();
            assert_eq!(objective.trend_bend_days, TrendBendDays::Thirty);
            assert_eq!(objective.trend_mode, mode);
            assert_eq!(objective.trend_blend_lambda, spec.trend_blend_lambda);
            assert_eq!(objective.forecast, None);
        }
        let mut value = serde_json::to_value(objective_spec(TrendMode::Mean, None)).unwrap();
        for key in ["trendMode", "trendBendDays", "trendBlendLambda", "forecast"] {
            value.as_object_mut().unwrap().remove(key);
        }
        let spec: StudyRequest = serde_json::from_value(value).unwrap();
        let objective = source_objective(&spec).unwrap();
        assert_eq!(objective.trend_mode, TrendMode::Mean);
        assert_eq!(objective.trend_bend_days, TrendBendDays::Linear);
        assert_eq!(objective.trend_blend_lambda, TrendBlendLambda::default());
        assert_eq!(objective.forecast, None);
    }

    #[test]
    fn source_objective_still_rejects_invalid_or_unsupported_explicit_recipes() {
        let mut invalid = ForecastRecipe::engineering_baseline();
        if let ForecastRecipe::DecayedProbability { version, .. } = &mut invalid {
            *version = 2;
        }
        let mut invalid_parameters = ForecastRecipe::engineering_baseline();
        if let ForecastRecipe::DecayedProbability { half_life_days, .. } = &mut invalid_parameters {
            *half_life_days = 0.0;
        }
        for recipe in [
            invalid,
            invalid_parameters,
            ForecastRecipe::Trend {
                version: 2,
                bend_days: TrendBendDays::Seven,
            },
        ] {
            for mode in [TrendMode::Mean, TrendMode::Forecast, TrendMode::Blend] {
                let mut spec = objective_spec(mode, None);
                spec.forecast = Some(recipe);
                assert_eq!(source_objective(&spec), Err("objective_recipe_invalid"));
            }
        }
        let mut unknown = serde_json::to_value(objective_spec(
            TrendMode::Forecast,
            Some(ForecastRecipe::engineering_baseline()),
        ))
        .unwrap();
        unknown["forecast"]["method"] = json!("unknown_method");
        assert!(serde_json::from_value::<StudyRequest>(unknown).is_err());
    }

    #[test]
    fn fractional_start_keeps_first_legal_signal_and_exact_boundary() {
        let start = DateTime::from_timestamp(600, 500_000_000).unwrap();
        assert_eq!(first_signal_open(start), 600);
        assert_eq!(
            first_signal_open(DateTime::from_timestamp(600, 0).unwrap()),
            540
        );
    }
}
