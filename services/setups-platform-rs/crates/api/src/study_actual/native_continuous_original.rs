//! Presentation-only adapter for the validated saved native Continuous archive.
//! It never constructs model::Source or enables native actual refresh.
use super::OriginalSource;
use serde_json::{Value, json};
use setups_db::{
    native_original_reader::{self as reader, Read, SavedOriginal},
    study_display::DisplayDay,
};
use setups_optimizer::{EffectiveAnalytics, MatrixCell};
use sqlx::PgPool;

/// Request-owned observed support, NOT scientific model weights. UTC is carried
/// to the existing renderer without another read/fit or GET-time asset writes.
#[derive(Debug, Clone)]
pub(crate) struct NativeArchive {
    pub time_zone: String,
    pub identity: String,
    pub raw_replay_available: bool,
    pub daily: Vec<DisplayDay>,
}

fn failure(study: i64, error: reader::Error) -> &'static str {
    let code = error.code();
    setups_db::diagnostics::emit(
        setups_db::diagnostics::Level::Error,
        "native_original_read_failed",
        json!({"studyId":study,"code":code}),
    );
    code
}

fn source(saved: SavedOriginal) -> Result<OriginalSource, &'static str> {
    let selected: MatrixCell = serde_json::from_value(saved.proof.selected_cell.clone())
        .map_err(|_| "native_original_cell_invalid")?;
    let params = serde_json::from_value(saved.proof.origin["params"].clone())
        .map_err(|_| "native_original_params_invalid")?;
    let a = &saved.artifact.source.analytics;
    let analytics:EffectiveAnalytics=serde_json::from_value(json!({"clusterEnabled":a.cluster_enabled,"clusterGapMinutes":if a.cluster_enabled {a.cluster_gap_minutes}else{None},
        "timeShiftMinutes":a.time_shift_minutes,"priceChangePct":a.price_change_pct,"horizonMinutes":a.horizon_minutes,
        "setupMaturity":if a.cluster_enabled {saved.proof.origin["research"]["setup_maturity"].clone()}else{Value::Null}})).map_err(|_|"native_original_analytics_invalid")?;
    let metric = |v: Option<f64>| match v {
        Some(value) => json!({"status":"available","value":value}),
        None => json!({"status":"unavailable","reason":"saved_metric_unavailable"}),
    };
    let cell = saved
        .artifact
        .selected_cell
        .as_ref()
        .ok_or("native_original_cell_invalid")?;
    let total = [
        selected.closed_count,
        selected.unclosed_count,
        selected.no_data_count,
        selected.price_change_filtered_count,
    ]
    .into_iter()
    .try_fold(0usize, |sum, n| sum.checked_add(n))
    .ok_or("native_original_counts_invalid")?;
    // Period M and pure F retain their native meanings even for blend/nonpass.
    let endpoint = json!({"meanR":metric(cell.raw_r.as_ref().copied()),"forecastR":metric(selected.forecast_risk_expectancy),
        "decisionR":metric(selected.risk_expectancy),"atUnix":saved.observation_cutoff,
        "counts":{"total":total,"closed":selected.closed_count,"tp":selected.tp_count,"sl":selected.sl_count,
            "gateFailed":selected.price_change_filtered_count,"unclosed":selected.unclosed_count,"noData":selected.no_data_count}});
    Ok(OriginalSource {
        algorithm_id: saved.artifact.source.provenance.algorithm_id.clone(),
        algorithm_version: saved.artifact.source.provenance.algorithm_version.clone(),
        start_unix: saved.research_period_end as f64,
        execution_started_at: saved.execution_started_at,
        research_period_end_unix: Some(saved.research_period_end),
        direction: setups_analytics::TradeDirection::Short,
        analytics,
        tp_pct: selected.tp_pct,
        sl_pct: selected.sl_pct,
        objective: saved.proof.objective,
        original_endpoint: endpoint,
        source_artifact_id: Some(saved.artifact_id),
        artifact: Some(saved.artifact),
        source_identity: saved.source_identity,
        native_params: Some(params),
        model_unavailable: None,
        native_archive: Some(NativeArchive {
            time_zone: saved.time_zone,
            identity: saved.archive_identity,
            raw_replay_available: saved.raw_replay_available,
            daily: saved.daily,
        }),
    })
}

pub(crate) async fn load(
    pool: &PgPool,
    study: i64,
    owner: &str,
) -> Result<Option<OriginalSource>, &'static str> {
    match reader::load(pool, owner, study, "UTC")
        .await
        .map_err(|e| failure(study, e))?
    {
        Read::NotContinuous => Ok(None),
        Read::Unavailable { reason, .. } => Err(reason.code()),
        Read::Available { source: saved, .. } => source(saved).map(Some),
    }
}

fn envelope(study: i64, actual: Option<&Value>) -> Value {
    let mut value=actual.map(super::super::dto).unwrap_or_else(||json!({"studyId":study,"jobId":null,"revision":0,"status":"not_calculated","stage":null,
        "executionStartedAt":null,"fromUnix":null,"observedThroughUnix":null,"requestedAt":null,"startedAt":null,"completedAt":null,"replayBatchId":null,
        "progress":{},"counts":null,"meanR":null,"lastSetupAt":null,"error":null,"report":null}));
    value["eligibility"] =
        json!({"eligible":false,"reason":"study_actual_native_refresh_unsupported"});
    value
}

/// Existing GET /actual?timeZone=... only. One owner-scoped repeatable-read
/// supplies source, observed projection and optional unchanged actual envelope.
pub(crate) async fn detail(
    pool: &PgPool,
    owner: &str,
    study: i64,
    zone: &str,
) -> Result<Option<Value>, &'static str> {
    use super::super::display::{DisplayAvailability, DisplaySource, StudyDisplay};
    let (saved, actual) = match reader::load(pool, owner, study, zone)
        .await
        .map_err(|e| failure(study, e))?
    {
        Read::NotContinuous => return Ok(None),
        Read::Unavailable { reason, actual_row } => {
            let mut value = envelope(study, actual_row.as_ref());
            value["originalReport"] = Value::Null;
            value["originalReportUnavailableReason"] = json!(reason.code());
            return Ok(Some(value));
        }
        Read::Available { source, actual_row } => (source, actual_row),
    };
    let start_day_unix = saved.start_day_unix;
    let source = source(saved)?;
    let archive = source
        .native_archive
        .as_ref()
        .ok_or("native_original_archive_invalid")?;
    let display = StudyDisplay {
        time_zone: zone.into(),
        start_day_unix,
        daily: archive.daily.clone(),
        historical: DisplaySource {
            availability: DisplayAvailability::Available,
            fidelity: "native_original".into(),
            source_identity: Some(archive.identity.clone()),
            complete: true,
            reason: None,
            raw_replay_available: archive.raw_replay_available,
        },
        actual: DisplaySource {
            availability: DisplayAvailability::Unavailable {
                reason: "post_study_not_included".into(),
            },
            fidelity: "unavailable".into(),
            source_identity: None,
            complete: false,
            reason: Some("post_study_not_included".into()),
            raw_replay_available: false,
        },
    };
    let mut report = super::super::display::original_report(&source, &display);
    report["combinedProjection"] = json!(
        super::super::projection::CombinedProjection::unavailable("post_study_not_included")
    );
    let mut value = envelope(study, actual.as_ref());
    value["originalReport"] = report;
    Ok(Some(value))
}

#[cfg(test)]
#[path = "native_continuous_original_tests.rs"]
mod tests;
