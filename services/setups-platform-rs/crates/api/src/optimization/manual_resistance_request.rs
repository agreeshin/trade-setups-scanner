//! Inactive native manual request admission, not HTTP/global lane admission.
//! Queued requests retain bounded typed domains and normalized JSON, never a
//! Cartesian product, frozen data, execution clock or continuous policy.
use crate::config::OptimizationConfig;
use serde::{Deserialize, Serialize};
use setups_domain::{
    RecommendationDirection,
    resistance::{
        RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION, ResistanceSearchDomains,
        ResistanceShortParams,
    },
};
use setups_optimizer::{self as core, ResistanceBatchPlan, StudyError};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
};

/// Field names/types match buildOptimizationSpec. Other top-level study fields
/// are deliberately outside this projection; unknown algorithm leaves/axes are
/// rejected by the canonical domain deserializers, not silently discarded.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlgorithmRequest {
    algorithm_id: String,
    algorithm_version: String,
    direction: RecommendationDirection,
    algorithm_params: ResistanceShortParams,
    #[serde(default)]
    algorithm_search: ResistanceSearchDomains,
}

impl AlgorithmRequest {
    /// Also used by a future full typed request after bounded body decoding.
    pub fn into_plan(self, max_domain_values: usize) -> Result<ResistanceBatchPlan, StudyError> {
        let invalid = |message: &str| StudyError::InvalidRequest(message.into());
        if self.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID {
            return Err(invalid("unknown native manual algorithm"));
        }
        if self.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION {
            return Err(invalid("algorithm_version_changed"));
        }
        if self.direction != RecommendationDirection::Short {
            return Err(invalid("resistance_short supports SHORT only"));
        }
        let count = self
            .algorithm_search
            .dimensions()
            .map(|(_, values)| values.len())
            .sum();
        if count > max_domain_values {
            return Err(StudyError::ResourceLimit {
                resource: "domain_values".into(),
                limit: max_domain_values,
                requested: count,
            });
        }
        Ok(ResistanceBatchPlan {
            base: self.algorithm_params,
            search: self.algorithm_search,
        })
    }
}

/// Check the request byte budget before decoding any owned request data.
/// A successful result validates only the algorithm projection, not the full
/// study, analytics/frequency policy, source scope or caller authorization.
pub fn decode_algorithm_plan(
    body: &[u8],
    max_request_bytes: usize,
    max_domain_values: usize,
) -> Result<ResistanceBatchPlan, StudyError> {
    if body.len() > max_request_bytes {
        return Err(StudyError::ResourceLimit {
            resource: "request_bytes".into(),
            limit: max_request_bytes,
            requested: body.len(),
        });
    }
    serde_json::from_slice::<AlgorithmRequest>(body)
        .map_err(|error| {
            StudyError::InvalidRequest(format!("invalid native algorithm request: {error}"))
        })?
        .into_plan(max_domain_values)
}

fn default_maturity() -> f64 {
    0.0
}
fn default_horizon() -> i64 {
    10080
}
fn default_levels() -> Vec<f64> {
    vec![4.0, 6.0, 8.0, 10.0, 12.0, 14.0, 16.0, 18.0, 20.0]
}
fn default_min_closed() -> usize {
    1
}
fn default_frequency() -> f64 {
    4.0
}
fn default_trials() -> usize {
    256
}
fn default_seconds() -> u64 {
    3600
}
fn is_zero(v: &f64) -> bool {
    *v == 0.0
}

// Optional search keys may be absent, but an explicitly null array is invalid.
fn present_array<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<Vec<T>>, D::Error> {
    Vec::<T>::deserialize(d).map(Some)
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ManualAnalyticsSearch {
    #[serde(
        default,
        deserialize_with = "present_array",
        skip_serializing_if = "Option::is_none"
    )]
    cluster_enabled: Option<Vec<bool>>,
    #[serde(
        default,
        deserialize_with = "present_array",
        skip_serializing_if = "Option::is_none"
    )]
    cluster_gap_minutes: Option<Vec<i64>>,
    #[serde(
        default,
        deserialize_with = "present_array",
        skip_serializing_if = "Option::is_none"
    )]
    time_shift_minutes: Option<Vec<i64>>,
    #[serde(
        default,
        deserialize_with = "present_array",
        skip_serializing_if = "Option::is_none"
    )]
    price_change_pct: Option<Vec<Option<f64>>>,
}
impl ManualAnalyticsSearch {
    fn native(&self) -> Result<BTreeMap<String, Vec<serde_json::Value>>, StudyError> {
        serde_json::from_value(serde_json::to_value(self).map_err(invalid)?).map_err(invalid)
    }
}
fn complete_analytics<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<core::AnalyticsParams, D::Error> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Complete {
        cluster_enabled: bool,
        cluster_gap_minutes: i64,
        time_shift_minutes: i64,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        price_change_pct: Option<f64>,
    }
    let p = Complete::deserialize(d)?;
    Ok(core::AnalyticsParams {
        cluster_enabled: p.cluster_enabled,
        cluster_gap_minutes: p.cluster_gap_minutes,
        time_shift_minutes: p.time_shift_minutes,
        price_change_pct: p.price_change_pct,
    })
}
fn present_recipe<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<core::ForecastRecipe>, D::Error> {
    core::ForecastRecipe::deserialize(d).map(Some)
}

/// Exactly the flat buildOptimizationSpec request, with canonical native
/// algorithm types and no fields for run identity, cutoff or failure policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ManualResistanceRequest {
    algorithm_id: String,
    algorithm_version: String,
    direction: RecommendationDirection,
    algorithm_params: ResistanceShortParams,
    #[serde(default)]
    algorithm_search: ResistanceSearchDomains,
    #[serde(deserialize_with = "complete_analytics")]
    analytics_params: core::AnalyticsParams,
    #[serde(default)]
    analytics_search: ManualAnalyticsSearch,
    instruments: Vec<core::StudyInstrument>,
    from_unix: i64,
    to_unix: i64,
    #[serde(default = "default_maturity")]
    setup_maturity: f64,
    #[serde(default = "default_horizon")]
    horizon_minutes: i64,
    #[serde(default = "default_levels")]
    tp_levels: Vec<f64>,
    #[serde(default = "default_levels")]
    sl_levels: Vec<f64>,
    #[serde(default = "default_min_closed")]
    min_closed_per_cell: usize,
    #[serde(default = "default_frequency")]
    min_setups_per_day: f64,
    seed: u64,
    #[serde(default = "default_trials")]
    max_trials: usize,
    #[serde(default = "default_seconds")]
    max_seconds: u64,
    #[serde(default, skip_serializing_if = "core::TrendMode::is_mean")]
    trend_mode: core::TrendMode,
    #[serde(default, skip_serializing_if = "core::TrendBendDays::is_linear")]
    trend_bend_days: core::TrendBendDays,
    #[serde(default, skip_serializing_if = "core::TrendBlendLambda::is_default")]
    trend_blend_lambda: core::TrendBlendLambda,
    #[serde(default, skip_serializing_if = "is_zero")]
    min_forecast_expectancy: f64,
    #[serde(
        default,
        deserialize_with = "present_recipe",
        skip_serializing_if = "Option::is_none"
    )]
    forecast: Option<core::ForecastRecipe>,
}

/// Trusted server values fixed at actual first execution, not at queue admission
/// or Play. The active-time manual controller owns subsequent clock accounting.
#[derive(Debug, Clone)]
pub struct ManualResistanceExecution {
    pub run_id: String,
    pub started_at_unix_ms: i64,
    pub observation_cutoff: i64,
}
#[derive(Debug)]
pub struct BoundManualResistanceStudy {
    pub spec: core::ResistanceNativeStudySpec,
    pub instruments: Vec<core::StudyInstrument>,
    pub limits: core::ResistanceStudyLimits,
}
/// Cannot be deserialized directly: only full admission constructs this handle.
/// Dropping it releases both request representations; no process-wide cache.
#[derive(Debug)]
pub struct AdmittedManualResistanceRequest {
    request: ManualResistanceRequest,
    normalized_spec: serde_json::Value,
    profile: core::ResistanceAdmittedFrequencyProfile,
    limits: core::ResistanceStudyLimits,
    packet_size: usize,
}
impl AdmittedManualResistanceRequest {
    pub fn normalized_spec(&self) -> &serde_json::Value {
        &self.normalized_spec
    }
    pub fn into_normalized_spec(self) -> serde_json::Value {
        self.normalized_spec
    }
    pub fn frequency_profile(&self) -> &core::ResistanceAdmittedFrequencyProfile {
        &self.profile
    }
    pub fn instruments(&self) -> &[core::StudyInstrument] {
        &self.request.instruments
    }
    pub fn native_limits(&self) -> core::ResistanceStudyLimits {
        self.limits
    }

    pub fn bind_execution(
        &self,
        execution: ManualResistanceExecution,
    ) -> Result<BoundManualResistanceStudy, StudyError> {
        if execution.started_at_unix_ms < 0
            || execution.observation_cutoff < 0
            || execution.observation_cutoff % 60 != 0
            || execution.observation_cutoff > execution.started_at_unix_ms / 1000
            || execution.observation_cutoff < self.request.to_unix - 60
        {
            return Err(invalid(
                "native manual execution cutoff/start cannot cover the signal period",
            ));
        }
        let spec = self.native_spec(execution)?;
        core::validate_resistance_study_spec(&spec, &self.limits).map_err(native_error)?;
        Ok(BoundManualResistanceStudy {
            spec,
            instruments: self.request.instruments.clone(),
            limits: self.limits,
        })
    }
    fn native_spec(
        &self,
        execution: ManualResistanceExecution,
    ) -> Result<core::ResistanceNativeStudySpec, StudyError> {
        let r = &self.request;
        let deadline_unix_ms = r
            .max_seconds
            .checked_mul(1000)
            .and_then(|n| i64::try_from(n).ok())
            .and_then(|n| execution.started_at_unix_ms.checked_add(n))
            .ok_or_else(|| invalid("native manual deadline overflow"))?;
        Ok(core::ResistanceNativeStudySpec {
            plan: ResistanceBatchPlan {
                base: r.algorithm_params.clone(),
                search: r.algorithm_search.clone(),
            },
            options: core::ResistanceBatchOptions {
                run_id: execution.run_id,
                from_unix: r.from_unix,
                to_unix: r.to_unix,
                // The native DTO exposes this enum's serde ABI, not its name.
                bootstrap: serde_json::from_value(
                    serde_json::json!({"kind":"independent_replay","emission_floor":r.from_unix}),
                )
                .map_err(invalid)?,
            },
            research: core::ResistanceResearchSpec {
                analytics: r.analytics_params.clone(),
                setup_maturity: r.setup_maturity,
                tp_levels: r.tp_levels.clone(),
                sl_levels: r.sl_levels.clone(),
                horizon_minutes: r.horizon_minutes,
                min_closed_per_cell: r.min_closed_per_cell,
                required_setup_count: 0,
            },
            objective: core::ResistanceResearchObjective {
                trend_mode: r.trend_mode,
                forecast: r.forecast,
                trend_bend_days: r.trend_bend_days,
                trend_blend_lambda: r.trend_blend_lambda,
                min_forecast_expectancy: r.min_forecast_expectancy,
                observation_cutoff: Some(execution.observation_cutoff),
                ..Default::default()
            },
            analytics_search: r.analytics_search.native()?,
            profile: self.profile.clone(),
            seed: r.seed,
            max_trials: r.max_trials,
            packet_size: self.packet_size,
            started_at_unix_ms: execution.started_at_unix_ms,
            deadline_unix_ms,
        })
    }
}

fn invalid(message: impl std::fmt::Display) -> StudyError {
    StudyError::InvalidRequest(message.to_string().chars().take(400).collect())
}
fn native_error(error: core::ResistanceStudyError) -> StudyError {
    match error {
        core::ResistanceStudyError::ResourceLimit {
            resource,
            requested,
            limit,
        }
        | core::ResistanceStudyError::Evaluation(
            core::ResistanceEvaluationError::ResourceLimit {
                resource,
                requested,
                limit,
            },
        ) => StudyError::ResourceLimit {
            resource: resource.into(),
            requested: usize::try_from(requested).unwrap_or(usize::MAX),
            limit: usize::try_from(limit).unwrap_or(usize::MAX),
        },
        error => invalid(error),
    }
}
fn budget(resource: &str, requested: usize, limit: usize) -> Result<(), StudyError> {
    if requested > limit {
        return Err(StudyError::ResourceLimit {
            resource: resource.into(),
            requested,
            limit,
        });
    }
    Ok(())
}
struct RequestBytes {
    bytes: Vec<u8>,
    maximum: usize,
}
impl Write for RequestBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.maximum.saturating_sub(self.bytes.len()) {
            return Err(std::io::Error::other("manual normalized request byte cap"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Pure opt-in request mapping. Authentication, native enablement, historical
/// catalog resolution, FIFO/global admission and persistence remain the caller's
/// existing gates. No legacy request or algorithm parameters are constructed.
pub fn decode_admitted_manual_request(
    body: &[u8],
    config: &OptimizationConfig,
    mut limits: core::ResistanceStudyLimits,
) -> Result<AdmittedManualResistanceRequest, StudyError> {
    budget("request_bytes", body.len(), config.max_request_bytes)?;
    let request: ManualResistanceRequest = serde_json::from_slice(body)
        .map_err(|e| invalid(format!("invalid native manual request: {e}")))?;
    AlgorithmRequest {
        algorithm_id: request.algorithm_id.clone(),
        algorithm_version: request.algorithm_version.clone(),
        direction: request.direction,
        algorithm_params: request.algorithm_params.clone(),
        algorithm_search: request.algorithm_search.clone(),
    }
    .into_plan(config.max_domain_values)?;
    if request.from_unix < 0
        || request.to_unix <= request.from_unix
        || request.from_unix % 60 != 0
        || request.to_unix % 60 != 0
    {
        return Err(invalid(
            "manual signal bounds must be increasing minute-aligned Unix seconds",
        ));
    }
    if config.batch_size == 0
        || config.batch_size > 64
        || config.manual.max_spec_bytes <= 0
        || config.manual.max_checkpoint_bytes <= 0
    {
        return Err(invalid("invalid native manual admission limits"));
    }
    budget(
        "instruments",
        request.instruments.len(),
        config.max_instruments.min(1000),
    )?;
    if request.instruments.is_empty() {
        return Err(invalid("native manual scope needs instruments"));
    }
    let mut identities = BTreeSet::new();
    for instrument in &request.instruments {
        if [
            &instrument.exchange,
            &instrument.category,
            &instrument.symbol,
        ]
        .iter()
        .any(|s| s.is_empty() || s.len() > 120 || s.chars().any(char::is_control))
            || !identities.insert(instrument)
        {
            return Err(invalid("invalid or duplicate native manual instrument"));
        }
    }
    limits.max_domain_values = limits.max_domain_values.min(config.max_domain_values);
    limits.max_checkpoint_bytes = limits
        .max_checkpoint_bytes
        .min(usize::try_from(config.manual.max_checkpoint_bytes).unwrap_or(usize::MAX));
    limits.max_retained_bytes = limits.max_retained_bytes.min(config.max_working_bytes);
    limits.research.detector.max_input_bytes = limits
        .research
        .detector
        .max_input_bytes
        .min(config.max_snapshot_bytes);
    limits.research.detector.max_working_bytes = limits
        .research
        .detector
        .max_working_bytes
        .min(config.max_working_bytes);
    limits.research.detector.max_setups = limits
        .research
        .detector
        .max_setups
        .min(config.max_setups_per_candidate);
    let profile = core::ResistanceAdmittedFrequencyProfile::new(
        "manual",
        request.min_setups_per_day,
        request.from_unix,
        request.to_unix,
    )
    .map_err(native_error)?;
    let mut admitted = AdmittedManualResistanceRequest {
        request,
        normalized_spec: serde_json::Value::Null,
        profile,
        limits,
        packet_size: config.batch_size,
    };
    // Structural admission uses a throwaway validation frame, not an execution
    // identity or measured cutoff. It is never returned, hashed or persisted.
    // Real run/start/cutoff are required separately at bind_execution().
    let end = admitted.request.to_unix;
    let validation = admitted.native_spec(ManualResistanceExecution {
        run_id: "manual-request-validation".into(),
        started_at_unix_ms: end
            .checked_mul(1000)
            .ok_or_else(|| invalid("manual date overflow"))?,
        observation_cutoff: end,
    })?;
    core::validate_resistance_study_spec(&validation, &limits).map_err(native_error)?;
    let maximum = config
        .max_request_bytes
        .min(usize::try_from(config.manual.max_spec_bytes).unwrap_or(usize::MAX));
    let mut sink = RequestBytes {
        bytes: Vec::new(),
        maximum,
    };
    serde_json::to_writer(&mut sink, &admitted.request).map_err(|_| StudyError::ResourceLimit {
        resource: "normalized_request_bytes".into(),
        requested: maximum.saturating_add(1),
        limit: maximum,
    })?;
    admitted.normalized_spec = serde_json::from_slice(&sink.bytes).map_err(invalid)?;
    Ok(admitted)
}

#[cfg(test)]
#[path = "manual_resistance_request_tests.rs"]
mod tests;
