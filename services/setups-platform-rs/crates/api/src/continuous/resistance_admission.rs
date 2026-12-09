//! Inactive native continuous admission. No registry, HTTP, persistence, clock
//! read or source acquisition. Each call owns only a bounded request/spec;
//! dropping the returned Admitted releases it through the existing controller.
use super::resistance::Admitted;
use crate::{
    continuous::{ContinuousConfig, ContinuousRuntimeConfig},
    optimization::{JobError, snapshot::resistance::ResistanceSnapshotBounds},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_db::continuous::{recovery, scheduler::ChainJob};
use setups_domain::{
    RecommendationDirection,
    resistance::{
        RESISTANCE_SHORT_ALGORITHM_ID as ID, RESISTANCE_SHORT_ALGORITHM_VERSION as VERSION,
        ResistanceSearchDomains, ResistanceShortParams,
    },
};
use setups_optimizer as core;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
    path::PathBuf,
};

/// Trusted service policy, never deserialized from a request or saved study.
/// The controller owns private child archives and their cleanup; root is not
/// created/inspected here. Resource changes on resume remain subject to the
/// controller's original spec/checkpoint identity checks, never a fresh run.
pub(crate) struct Resources {
    pub limits: core::ResistancePostChainLimits,
    pub archive_root: PathBuf,
    pub archive_limits: core::ResistanceOperationArchiveLimits,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Study {
    algorithm_id: String,
    algorithm_version: String,
    direction: RecommendationDirection,
    algorithm_params: ResistanceShortParams,
    #[serde(default)]
    algorithm_search: ResistanceSearchDomains,
    analytics_params: core::AnalyticsParams,
    #[serde(default)]
    analytics_search: BTreeMap<String, Vec<Value>>,
    instruments: Vec<core::StudyInstrument>,
    #[serde(default = "horizon")]
    horizon_minutes: i64,
    #[serde(default = "levels")]
    tp_levels: Vec<f64>,
    #[serde(default = "levels")]
    sl_levels: Vec<f64>,
    #[serde(default = "minimum")]
    min_closed_per_cell: usize,
    seed: u64,
    #[serde(default = "trials")]
    max_trials: usize,
    #[serde(default = "seconds")]
    max_seconds: u64,
    #[serde(default)]
    trend_mode: core::TrendMode,
    #[serde(default)]
    trend_bend_days: core::TrendBendDays,
    #[serde(default)]
    trend_blend_lambda: core::TrendBlendLambda,
    #[serde(default)]
    min_forecast_expectancy: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    forecast: Option<core::ForecastRecipe>,
}
fn horizon() -> i64 {
    10080
}
fn levels() -> Vec<f64> {
    vec![4.0, 6.0, 8.0, 10.0, 12.0, 14.0, 16.0, 18.0, 20.0]
}
fn minimum() -> usize {
    1
}
fn trials() -> usize {
    256
}
fn seconds() -> u64 {
    3600
}
fn invalid(message: impl std::fmt::Display) -> JobError {
    JobError::new(
        "continuous_native_incompatible",
        message.to_string().chars().take(400).collect::<String>(),
    )
}
fn engine(error: core::ResistanceStudyError) -> JobError {
    let resource = matches!(
        error,
        core::ResistanceStudyError::ResourceLimit { .. }
            | core::ResistanceStudyError::Evaluation(
                core::ResistanceEvaluationError::ResourceLimit { .. }
            )
    );
    JobError::new(
        if resource {
            "resource_limit"
        } else {
            "continuous_native_incompatible"
        },
        error.to_string().chars().take(400).collect::<String>(),
    )
}

// Counting only: reject an oversized Value before cloning/deserializing it.
struct Bytes {
    length: usize,
    maximum: usize,
}
impl Write for Bytes {
    fn write(&mut self, value: &[u8]) -> io::Result<usize> {
        self.length = self
            .length
            .checked_add(value.len())
            .filter(|n| *n <= self.maximum)
            .ok_or_else(|| io::Error::other("native continuous request byte cap"))?;
        Ok(value.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn bounded_json(value: &impl Serialize, maximum: usize) -> Result<(), JobError> {
    serde_json::to_writer(Bytes { length: 0, maximum }, value).map_err(|_| {
        JobError::new(
            "resource_limit",
            "native continuous request exceeds its byte budget",
        )
    })
}

fn window(config: &ContinuousConfig) -> Result<i64, JobError> {
    let duration = config.lookback_days * 86400.0;
    if !duration.is_finite()
        || !(60.0..=3660.0 * 86400.0).contains(&duration)
        || duration.fract() != 0.0
        || !config.min_mean_expectancy.is_finite()
        || config.min_setups_per_day.is_empty()
        || config.min_setups_per_day.len() > 64
        || config
            .min_setups_per_day
            .iter()
            .enumerate()
            .any(|(i, n)| !n.is_finite() || *n < 0.0 || config.min_setups_per_day[..i].contains(n))
    {
        return Err(invalid(
            "invalid continuous window, mean gate or frequency queue",
        ));
    }
    Ok(duration as i64)
}

fn study(value: &Value, config: &ContinuousRuntimeConfig) -> Result<Study, JobError> {
    let object = value
        .as_object()
        .ok_or_else(|| invalid("native study must be an object"))?;
    let params = object
        .get("algorithmParams")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("native algorithmParams must be an object"))?;
    if ["pivot", "imbalance", "divergence"]
        .iter()
        .any(|k| params.get(*k).is_some_and(|v| !v.is_object()))
    {
        return Err(invalid("native nested parameters must be objects"));
    }
    let analytics = object
        .get("analyticsParams")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("native analyticsParams must be an object"))?;
    let keys = [
        "clusterEnabled",
        "clusterGapMinutes",
        "timeShiftMinutes",
        "priceChangePct",
    ];
    if analytics.len() != keys.len()
        || keys.iter().any(|k| !analytics.contains_key(*k))
        || object.get("forecast").is_some_and(Value::is_null)
        || object
            .get("algorithmSearch")
            .is_some_and(|v| !v.is_object())
        || object
            .get("analyticsSearch")
            .is_some_and(|v| !v.is_object())
        || object
            .get("instruments")
            .and_then(Value::as_array)
            .is_some_and(|v| v.iter().any(|i| !i.is_object()))
    {
        return Err(invalid(
            "incomplete native analytics or invalid search/forecast object",
        ));
    }
    let request: Study = serde_json::from_value(value.clone()).map_err(invalid)?;
    if request.algorithm_id != ID
        || request.algorithm_version != VERSION
        || request.direction != RecommendationDirection::Short
    {
        return Err(invalid(
            "native algorithm/version must match and direction must be SHORT",
        ));
    }
    if request.instruments.is_empty()
        || request.instruments.len() > config.optimizer.max_instruments.min(1000)
    {
        return Err(JobError::new(
            "resource_limit",
            "native continuous instrument count exceeds admission",
        ));
    }
    let mut identities = BTreeSet::new();
    for instrument in &request.instruments {
        if [
            &instrument.exchange,
            &instrument.category,
            &instrument.symbol,
        ]
        .iter()
        .any(|s| {
            s.is_empty() || s.len() > 128 || s.contains('/') || s.chars().any(char::is_control)
        }) || !identities.insert(instrument)
        {
            return Err(invalid("invalid or duplicate native instrument identity"));
        }
    }
    // Keep exact JSON wire types. The canonical scheduler validates values,
    // duplicates and effective analytics; numeric strings are not a wire ABI.
    for (key, values) in &request.analytics_search {
        if values.iter().any(|v| match key.as_str() {
            "clusterEnabled" => !v.is_boolean(),
            "clusterGapMinutes" | "timeShiftMinutes" => v.as_i64().is_none(),
            "priceChangePct" => !v.is_null() && !v.is_number(),
            _ => true,
        }) || !matches!(
            key.as_str(),
            "clusterEnabled" | "clusterGapMinutes" | "timeShiftMinutes" | "priceChangePct"
        ) {
            return Err(invalid(
                "unknown or incorrectly typed native analytics search axis",
            ));
        }
    }
    if !(1..=86400).contains(&request.max_seconds) {
        return Err(invalid("native maxSeconds must be in 1..=86400"));
    }
    Ok(request)
}

fn limits(
    config: &ContinuousRuntimeConfig,
    resources: &Resources,
) -> Result<core::ResistancePostChainLimits, JobError> {
    let c = &config.optimizer;
    if !(1..=64).contains(&c.batch_size)
        || c.max_request_bytes == 0
        || c.max_instruments == 0
        || c.max_domain_values == 0
        || c.max_snapshot_bytes == 0
        || c.max_working_bytes == 0
        || c.max_setups_per_candidate == 0
        || config.max_runtime_bytes <= 0
        || config.max_database_bytes <= 0
        || resources.archive_root.as_os_str().is_empty()
    {
        return Err(invalid("invalid trusted native continuous resources"));
    }
    let a = resources.archive_limits;
    if !(1..=64).contains(&a.max_entries)
        || a.max_disk_bytes == 0
        || a.max_metadata_bytes == 0
        || a.codec.max_disk_bytes == 0
        || a.codec.max_disk_bytes > a.max_disk_bytes
        || a.codec.max_seal_metadata_bytes == 0
        || a.codec.max_seal_metadata_bytes > a.max_metadata_bytes
        || a.codec.max_record_bytes == 0
        || a.codec.max_page_bytes == 0
    {
        return Err(invalid("invalid trusted native archive quota"));
    }
    let mut l = resources.limits;
    l.study.max_domain_values = l.study.max_domain_values.min(c.max_domain_values);
    l.study.max_retained_bytes = l.study.max_retained_bytes.min(c.max_working_bytes);
    l.study.max_checkpoint_bytes = l
        .study
        .max_checkpoint_bytes
        .min(recovery::MAX_CHECKPOINT_BYTES);
    l.study.research.detector.max_input_bytes = l
        .study
        .research
        .detector
        .max_input_bytes
        .min(c.max_snapshot_bytes);
    l.study.research.detector.max_working_bytes = l
        .study
        .research
        .detector
        .max_working_bytes
        .min(c.max_working_bytes);
    l.study.research.detector.max_output_bytes = l
        .study
        .research
        .detector
        .max_output_bytes
        .min(c.max_working_bytes);
    l.study.research.detector.max_setups = l
        .study
        .research
        .detector
        .max_setups
        .min(c.max_setups_per_candidate);
    l.max_working_bytes = l.max_working_bytes.min(c.max_working_bytes);
    if l.study.max_checkpoint_bytes == 0
        || l.study.max_retained_bytes == 0
        || l.study.max_domain_values == 0
        || l.study.max_committed_core_steps == 0
        || l.study.research.detector.max_input_bytes == 0
        || l.study.research.detector.max_working_bytes == 0
        || l.study.research.detector.max_output_bytes == 0
        || l.study.research.detector.max_setups == 0
        || l.max_replay_bytes == 0
        || l.max_analysis_bytes == 0
        || l.max_working_bytes == 0
    {
        return Err(invalid("zero native continuous budget"));
    }
    Ok(l)
}

struct Frame {
    run: String,
    profile: String,
    from: i64,
    to: i64,
    start_ms: i64,
    deadline_ms: i64,
    cutoff: i64,
    frequency: f64,
    mean: f64,
}
fn spec(
    request: &Study,
    frame: Frame,
    packet_size: usize,
) -> Result<core::ResistanceNativeStudySpec, JobError> {
    Ok(core::ResistanceNativeStudySpec {
        plan: core::ResistanceBatchPlan {
            base: request.algorithm_params.clone(),
            search: request.algorithm_search.clone(),
        },
        options: core::ResistanceBatchOptions {
            run_id: frame.run,
            from_unix: frame.from,
            to_unix: frame.to,
            bootstrap: serde_json::from_value(
                json!({"kind":"causal_warmup","emission_floor":frame.from}),
            )
            .map_err(invalid)?,
        },
        research: core::ResistanceResearchSpec {
            analytics: request.analytics_params.clone(),
            setup_maturity: 0.0,
            tp_levels: request.tp_levels.clone(),
            sl_levels: request.sl_levels.clone(),
            horizon_minutes: request.horizon_minutes,
            min_closed_per_cell: request.min_closed_per_cell,
            required_setup_count: 0,
        },
        objective: core::ResistanceResearchObjective {
            trend_mode: request.trend_mode,
            forecast: request.forecast,
            trend_bend_days: request.trend_bend_days,
            trend_blend_lambda: request.trend_blend_lambda,
            min_forecast_expectancy: request.min_forecast_expectancy,
            min_mean_expectancy: frame.mean,
            observation_cutoff: Some(frame.cutoff),
        },
        analytics_search: request.analytics_search.clone(),
        profile: core::ResistanceAdmittedFrequencyProfile::new(
            frame.profile,
            frame.frequency,
            frame.from,
            frame.to,
        )
        .map_err(engine)?,
        seed: request.seed,
        max_trials: request.max_trials,
        packet_size,
        started_at_unix_ms: frame.start_ms,
        deadline_unix_ms: frame.deadline_ms,
    })
}
fn validate(
    spec: &core::ResistanceNativeStudySpec,
    limits: &core::ResistancePostChainLimits,
) -> Result<(), JobError> {
    core::validate_resistance_study_spec_with_policy(
        spec,
        &limits.study,
        core::ResistanceStudyFailurePolicy::ContinuousSetupCapInfeasible,
    )
    .map_err(engine)
}

/// Call before configure()/persistence. The logical validation frame below is
/// never returned or persisted: execution time/scope are owned by ChainJob.
pub(crate) fn normalize(
    mut config: ContinuousConfig,
    runtime: &ContinuousRuntimeConfig,
    resources: &Resources,
) -> Result<ContinuousConfig, JobError> {
    bounded_json(&config, runtime.optimizer.max_request_bytes)?;
    let duration = window(&config)?;
    let limits = limits(runtime, resources)?;
    let request = study(&config.study, runtime)?;
    let to = duration + 60;
    let start_ms = to * 1000;
    let validation = spec(
        &request,
        Frame {
            run: "continuous-admission-validation".into(),
            profile: "validation".into(),
            from: 60,
            to,
            start_ms,
            deadline_ms: start_ms + request.max_seconds as i64 * 1000,
            cutoff: to.div_euclid(60) * 60,
            frequency: config.min_setups_per_day[0],
            mean: config.min_mean_expectancy,
        },
        runtime.optimizer.batch_size,
    )?;
    validate(&validation, &limits)?;
    config.study = serde_json::to_value(request).map_err(invalid)?;
    bounded_json(&config, runtime.optimizer.max_request_bytes)?;
    Ok(config)
}

/// The saved job is authoritative, not a new HTTP/config snapshot. Expired
/// deadlines are valid: the controller must finish time_budget/post-chain with
/// the same identity. Unknown/corrupt fields fail before any persistent work.
pub(crate) fn map_job(
    job: &ChainJob,
    runtime: &ContinuousRuntimeConfig,
    resources: &Resources,
) -> Result<Admitted, JobError> {
    bounded_json(&job.config, runtime.optimizer.max_request_bytes)?;
    bounded_json(&job.spec, runtime.optimizer.max_request_bytes)?;
    let config: ContinuousConfig = serde_json::from_value(job.config.clone()).map_err(invalid)?;
    let duration = window(&config)?;
    let limits = limits(runtime, resources)?;
    let request = study(&config.study, runtime)?;
    let start = job.execution_started_at;
    let to = job.spec["toUnix"]
        .as_i64()
        .ok_or_else(|| invalid("original toUnix missing"))?;
    let from = job.spec["fromUnix"]
        .as_i64()
        .ok_or_else(|| invalid("original fromUnix missing"))?;
    let frequency = job.spec["minSetupsPerDay"]
        .as_f64()
        .ok_or_else(|| invalid("original frequency missing"))?;
    let deadline = job
        .research_deadline
        .ok_or_else(|| invalid("original deadline missing"))?;
    if job.algorithm_id != ID
        || job.generation_id <= 0
        || job.study_id <= 0
        || job.slot_id <= 0
        || job.config_revision <= 0
        || job.lease.token <= 0
        || job.lease.owner_id.is_empty()
        || job.lease.worker.is_empty()
        || to != start.timestamp()
        || from < 0
        || to.checked_sub(duration) != Some(from)
        || job.observation_cutoff != to.div_euclid(60) * 60
        || job.spec["setupMaturity"].as_f64() != Some(0.0)
        || !config.min_setups_per_day.contains(&frequency)
        || start.checked_add_signed(chrono::Duration::seconds(request.max_seconds as i64))
            != Some(deadline)
    {
        return Err(invalid(
            "native job differs from original identity/window/cutoff/frequency/deadline",
        ));
    }
    let mut expected = config.study.clone();
    expected["fromUnix"] = json!(from);
    expected["toUnix"] = json!(to);
    expected["minSetupsPerDay"] = job.spec["minSetupsPerDay"].clone();
    expected["setupMaturity"] = job.spec["setupMaturity"].clone();
    if expected != job.spec {
        return Err(invalid(
            "materialized native study differs from admitted saved config",
        ));
    }
    let spec = spec(
        &request,
        Frame {
            run: format!("continuous/{}/{}", job.generation_id, job.study_id),
            profile: job.slot_id.to_string(),
            from,
            to,
            start_ms: start.timestamp_millis(),
            deadline_ms: deadline.timestamp_millis(),
            cutoff: job.observation_cutoff,
            frequency,
            mean: config.min_mean_expectancy,
        },
        runtime.optimizer.batch_size,
    )?;
    validate(&spec, &limits)?;
    Ok(Admitted {
        spec,
        instruments: request.instruments,
        bounds: ResistanceSnapshotBounds {
            through_unix: job.observation_cutoff,
            observation_cutoff: job.observation_cutoff,
            candles_from_unix: from.div_euclid(60) * 60,
            candles_to_unix: job.observation_cutoff,
        },
        limits,
        archive_root: resources.archive_root.clone(),
        archive_limits: resources.archive_limits,
    })
}

#[cfg(test)]
#[path = "resistance_admission_tests.rs"]
mod tests;
