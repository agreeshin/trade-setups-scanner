//! Scalar copies belong to one NEW setup, never to a research result or an old
//! outbox job. Daily series stay in the bounded research artifact, not live RAM.
use super::*;
use setups_domain::expectancy::{
    EXPECTANCY_CALCULATION_VERSION, EXPECTANCY_MODEL_CALCULATION_VERSION, ExpectancyArtifact,
    ExpectancyImageKey, ExpectancyObjective, ExpectancyTimezone, ExpectancyUnavailableReason,
    FrozenExpectancyObjective, MetricAvailability,
};
use setups_domain::forecast::ForecastRecipe;
use sha2::{Digest, Sha256};

pub(super) const MAX_EXPECTANCY_SNAPSHOT_BYTES: usize = 8 * 1024;
const IMAGE_RENDER_VERSION: u32 = 1;

fn calculation_version(recipe: Option<ForecastRecipe>) -> u32 {
    if recipe.is_some() {
        EXPECTANCY_MODEL_CALCULATION_VERSION
    } else {
        EXPECTANCY_CALCULATION_VERSION
    }
}

fn image_render_version(recipe: Option<ForecastRecipe>) -> u32 {
    if recipe.is_some() {
        setups_analytics::expectancy_chart::PROBABILITY_RENDER_VERSION
    } else {
        IMAGE_RENDER_VERSION
    }
}

/// Small delivery identity, not another numerical artifact or PNG cache entry.
/// The base digest binds the original population/hash, q, recipe, C and version;
/// the two scalar fields distinguish each exact signal overlay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExpectancyOverlayKey {
    pub base_image_key_sha256: String,
    pub raw_signal_at: i64,
    pub forecast_r: f64,
}

impl ExpectancyOverlayKey {
    pub(crate) fn for_objective(
        base: &ExpectancyImageKey,
        raw_signal_at: i64,
        value: f64,
        objective: ExpectancyObjective,
        cutoff: i64,
    ) -> Result<Self, WorkerError> {
        objective
            .validate()
            .map_err(|_| invalid("invalid objective overlay settings"))?;
        if !value.is_finite()
            || raw_signal_at < cutoff
            || base.forecast != objective.forecast
            || base.render_version != setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION
        {
            return Err(invalid("invalid objective overlay inputs"));
        }
        let mut digest = Sha256::new();
        digest.update(b"expectancy-objective-overlay-v1\0");
        digest.update(serde_json::to_vec(&(base, objective, cutoff))?);
        Ok(Self {
            base_image_key_sha256: format!("{:x}", digest.finalize()),
            raw_signal_at,
            forecast_r: value,
        })
    }

    pub(crate) fn new(
        base: &ExpectancyImageKey,
        raw_signal_at: i64,
        forecast_r: f64,
    ) -> Result<Self, WorkerError> {
        if !forecast_r.is_finite()
            || base.forecast.is_none()
            || base
                .observation_cutoff
                .is_none_or(|cutoff| raw_signal_at < cutoff)
            || base.render_version != image_render_version(base.forecast)
        {
            return Err(invalid("invalid new-model overlay inputs"));
        }
        let mut digest = Sha256::new();
        digest.update(b"expectancy-signal-overlay-base-v1\0");
        digest.update(serde_json::to_vec(base)?);
        Ok(Self {
            base_image_key_sha256: format!("{:x}", digest.finalize()),
            raw_signal_at,
            forecast_r,
        })
    }
}

/// Actual historical input is separate from the immutable research reference.
/// Publication time, not the old market cutoff, bounds eligible raw signals.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HistoricalExpectancySnapshot {
    pub original_artifact_id: i64,
    pub revision_key: String,
    pub available_from_unix: i64,
    pub provenance: setups_db::expectancy::HistoricalRecalculationProvenance,
}

impl HistoricalExpectancySnapshot {
    fn validate(&self, cutoff: i64) -> Result<(), WorkerError> {
        self.provenance
            .validate()
            .map_err(|_| invalid("invalid historical expectancy provenance"))?;
        if self.original_artifact_id <= 0
            || self.revision_key != self.provenance.input_hash
            || self.available_from_unix < self.provenance.recalculated_at_unix
            || self.provenance.read_to_unix > cutoff
        {
            return Err(invalid(
                "historical expectancy identity or availability mismatch",
            ));
        }
        Ok(())
    }
}

/// Optional `expectancy` field on the saved recommendation. Availability is
/// explicit, unknown counts are null rather than invented zeroes, and imageKey
/// is a study asset identity (never a URL, PNG bytes or daily series).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdaptiveExpectancySnapshot {
    pub calculation_version: u32,
    pub timezone: ExpectancyTimezone,
    pub study_id: i64,
    pub generation_id: i64,
    pub slot_id: i64,
    pub artifact_id: Option<i64>,
    pub derived_snapshot_id: Option<String>,
    pub source_snapshot_hash: String,
    pub source_cutoff: i64,
    pub from_unix: i64,
    pub to_unix: i64,
    pub period_days: f64,
    pub selected_mean_r: MetricAvailability<f64>,
    pub tp_count: Option<u64>,
    pub sl_count: Option<u64>,
    pub closed_count: Option<u64>,
    pub win_rate_pct: MetricAvailability<f64>,
    pub matrix_mean_r: MetricAvailability<f64>,
    pub trend_delta_r: MetricAvailability<f64>,
    pub forecast_r: MetricAvailability<f64>,
    pub forecast_at_unix: i64,
    pub image_key: Option<ExpectancyImageKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub historical_recalculation: Option<HistoricalExpectancySnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forecast: Option<ForecastRecipe>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay_key: Option<ExpectancyOverlayKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective: Option<FrozenExpectancyObjective>,
}

fn unavailable(reason: ExpectancyUnavailableReason) -> MetricAvailability<f64> {
    MetricAvailability::Unavailable { reason }
}

fn period_days(envelope: &RecommendationEnvelope) -> Result<f64, WorkerError> {
    let p = &envelope.snapshot.provenance;
    let seconds = p
        .to_unix
        .checked_sub(p.from_unix)
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| invalid("invalid recommendation research period"))?;
    Ok(seconds as f64 / 86400.0)
}

impl AdaptiveExpectancySnapshot {
    /// Checks the scalar envelope only. Forecast is frozen once; formatting and
    /// retries must not re-evaluate it using a new artifact, clock or winner.
    pub(super) fn validate_for(
        &self,
        envelope: &RecommendationEnvelope,
        raw: i64,
    ) -> Result<(), WorkerError> {
        let p = &envelope.snapshot.provenance;
        if let Some(objective) = &self.objective {
            if objective.settings
                != ExpectancyObjective::from_recommendation(&envelope.snapshot)
                    .map_err(|_| invalid("invalid saved objective settings"))?
                || objective.decision_r
                    != objective
                        .settings
                        .decision(&self.selected_mean_r, &objective.forecast_r)
                        .map_err(|_| invalid("invalid saved objective scalar"))?
            {
                return Err(invalid(
                    "saved objective differs from immutable recommendation",
                ));
            }
        }
        if let Some(recipe) = self.forecast {
            recipe
                .validate()
                .map_err(|_| invalid("invalid saved forecast recipe"))?;
        }
        if self.calculation_version != calculation_version(envelope.snapshot.forecast)
            || self.forecast != envelope.snapshot.forecast
            || self.timezone != ExpectancyTimezone::UTC
            || (self.study_id, self.generation_id, self.slot_id)
                != (envelope.study_id, envelope.generation_id, envelope.slot_id)
            || self.forecast_at_unix != raw
            || self.source_cutoff != p.observation_cutoff
            || self.source_cutoff > raw
            || self.source_snapshot_hash != p.snapshot_hash
            || self.from_unix != p.from_unix
            || self.to_unix != p.to_unix
            || self.period_days != period_days(envelope)?
            || self.selected_mean_r.as_ref().copied() != Some(envelope.snapshot.raw_r)
            || self.matrix_mean_r.as_ref().copied() != Some(envelope.snapshot.mean_r)
            || self
                .artifact_id
                .is_some_and(|id| id <= 0 || self.derived_snapshot_id.is_none())
        {
            return Err(invalid(
                "saved expectancy identity or raw-signal timestamp mismatch",
            ));
        }
        for metric in [
            &self.selected_mean_r,
            &self.matrix_mean_r,
            &self.win_rate_pct,
            &self.trend_delta_r,
            &self.forecast_r,
        ] {
            if metric.as_ref().is_some_and(|value| !value.is_finite()) {
                return Err(invalid("non-finite saved expectancy metric"));
            }
        }
        if self
            .win_rate_pct
            .as_ref()
            .is_some_and(|value| !(0.0..=100.0).contains(value))
        {
            return Err(invalid("saved expectancy win rate outside bounds"));
        }
        match (self.tp_count, self.sl_count, self.closed_count) {
            (Some(tp), Some(sl), Some(closed)) if tp.checked_add(sl) == Some(closed) => {}
            (None, None, None) if self.win_rate_pct.as_ref().is_none() => {}
            _ => return Err(invalid("saved expectancy counts inconsistent")),
        }
        if let Some(historical) = &self.historical_recalculation {
            historical.validate(self.source_cutoff)?;
            if historical.available_from_unix > raw
                || self.artifact_id.is_none()
                || self.artifact_id == Some(historical.original_artifact_id)
                || self.derived_snapshot_id.is_none()
            {
                return Err(invalid(
                    "saved historical expectancy is not eligible for this signal",
                ));
            }
        }
        if let Some(key) = &self.image_key {
            if key.study_id != self.study_id.to_string()
                || Some(&key.derived_snapshot_id) != self.derived_snapshot_id.as_ref()
                || key.input_snapshot_hash != self.source_snapshot_hash
                || key.tp_pct != envelope.snapshot.tp_pct
                || key.sl_pct != envelope.snapshot.sl_pct
                || key.calculation_version != self.calculation_version
                || key.timezone != self.timezone
                || key.render_version
                    != if self.objective.is_some() {
                        setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION
                    } else {
                        image_render_version(self.forecast)
                    }
                || key.forecast != self.forecast
                || key.observation_cutoff != self.forecast.map(|_| self.source_cutoff)
            {
                return Err(invalid("saved expectancy image identity mismatch"));
            }
        }
        if let Some(objective) = &self.objective {
            match (
                &self.image_key,
                objective.decision_r.as_ref(),
                &self.overlay_key,
            ) {
                (Some(base), Some(value), Some(overlay))
                    if *overlay
                        == ExpectancyOverlayKey::for_objective(
                            base,
                            raw,
                            *value,
                            objective.settings,
                            self.source_cutoff,
                        )? => {}
                (None, _, None) => {}
                _ => return Err(invalid("saved objective overlay identity mismatch")),
            }
            return Ok(());
        }
        match (
            &self.image_key,
            self.forecast,
            self.forecast_r.as_ref(),
            &self.overlay_key,
        ) {
            (Some(base), Some(_), Some(value), Some(overlay))
                if *overlay == ExpectancyOverlayKey::new(base, raw, *value)? => {}
            (_, None, _, None) | (None, Some(_), _, None) => {}
            _ => return Err(invalid("saved expectancy signal-overlay identity mismatch")),
        }
        Ok(())
    }
}

/// The shared domain artifact is the sole forecast implementation. A missing
/// artifact is expected legacy data, not an excuse to fabricate outcomes.
pub(super) fn freeze(
    envelope: &RecommendationEnvelope,
    raw_signal_at: i64,
    artifact: Option<&ExpectancyArtifact>,
) -> Result<AdaptiveExpectancySnapshot, WorkerError> {
    freeze_with_forecast(envelope, raw_signal_at, artifact, None, None)
}

fn freeze_with_forecast(
    envelope: &RecommendationEnvelope,
    raw_signal_at: i64,
    artifact: Option<&ExpectancyArtifact>,
    validated_forecast: Option<&MetricAvailability<f64>>,
    manual_source: Option<(i64, i64)>,
) -> Result<AdaptiveExpectancySnapshot, WorkerError> {
    let snapshot = &envelope.snapshot;
    let settings = ExpectancyObjective::from_recommendation(snapshot)
        .map_err(|_| invalid("invalid recommendation objective"))?;
    let p = &snapshot.provenance;
    if p.observation_cutoff > raw_signal_at {
        return Err(invalid("expectancy source cutoff is after raw signal"));
    }
    let mut saved = AdaptiveExpectancySnapshot {
        calculation_version: calculation_version(snapshot.forecast),
        timezone: ExpectancyTimezone::UTC,
        study_id: envelope.study_id,
        generation_id: envelope.generation_id,
        slot_id: envelope.slot_id,
        artifact_id: None,
        derived_snapshot_id: None,
        source_snapshot_hash: p.snapshot_hash.clone(),
        source_cutoff: p.observation_cutoff,
        from_unix: p.from_unix,
        to_unix: p.to_unix,
        period_days: period_days(envelope)?,
        selected_mean_r: MetricAvailability::Available {
            value: snapshot.raw_r,
        },
        tp_count: None,
        sl_count: None,
        closed_count: None,
        win_rate_pct: unavailable(ExpectancyUnavailableReason::MissingSelectedCell),
        matrix_mean_r: MetricAvailability::Available {
            value: snapshot.mean_r,
        },
        trend_delta_r: unavailable(ExpectancyUnavailableReason::MissingFrozenOutcomes),
        forecast_r: unavailable(ExpectancyUnavailableReason::MissingFrozenOutcomes),
        forecast_at_unix: raw_signal_at,
        image_key: None,
        historical_recalculation: None,
        forecast: snapshot.forecast,
        overlay_key: None,
        objective: Some(FrozenExpectancyObjective {
            settings,
            forecast_r: unavailable(ExpectancyUnavailableReason::MissingFrozenOutcomes),
            decision_r: settings
                .decision(
                    &MetricAvailability::Available {
                        value: snapshot.raw_r,
                    },
                    &unavailable(ExpectancyUnavailableReason::MissingFrozenOutcomes),
                )
                .map_err(|_| invalid("invalid objective fallback"))?,
        }),
    };
    if let Some(artifact) = artifact {
        let forecast = match validated_forecast {
            Some(value) if artifact.source.forecast.is_some() => value.clone(),
            _ => artifact
                .forecast_at_raw_signal(raw_signal_at)
                .map_err(|error| invalid(&error.to_string()))?,
        };
        let source = &artifact.source;
        let (generation, slot) = manual_source.unwrap_or((envelope.generation_id, envelope.slot_id));
        if source.study_id != envelope.study_id.to_string()
            || source.generation_id.as_deref() != Some(generation.to_string().as_str())
            || source.profile_id.as_deref() != Some(slot.to_string().as_str())
            || source.provenance != *p
            || source.direction != snapshot.direction
            || source.tp_pct != snapshot.tp_pct
            || source.sl_pct != snapshot.sl_pct
            || source.forecast != snapshot.forecast
            || artifact.calculation_version != saved.calculation_version
            || source.analytics.cluster_enabled != snapshot.cluster_enabled
            || source.analytics.cluster_gap_minutes != snapshot.cluster_gap_minutes
            || source.analytics.time_shift_minutes != snapshot.time_shift_minutes
            || source.analytics.price_change_pct != snapshot.price_change_pct
            || artifact
                .matrix_mean_r
                .as_ref()
                .is_some_and(|mean| *mean != snapshot.mean_r)
        {
            return Err(invalid(
                "expectancy artifact differs from immutable recommendation",
            ));
        }
        saved.derived_snapshot_id = Some(source.derived_snapshot_id.clone());
        if let Some(cell) = artifact.selected_cell.as_ref() {
            if cell
                .raw_r
                .as_ref()
                .is_some_and(|mean| *mean != snapshot.raw_r)
            {
                return Err(invalid("expectancy selected cell differs from saved raw R"));
            }
            saved.tp_count = Some(cell.tp_count);
            saved.sl_count = Some(cell.sl_count);
            saved.closed_count = Some(cell.closed_count);
            saved.win_rate_pct = cell.win_rate_pct.clone();
        } else if let MetricAvailability::Unavailable { reason } = artifact.selected_cell {
            saved.win_rate_pct = unavailable(reason);
        }
        saved.trend_delta_r = artifact.trend_delta_r.clone();
        saved.forecast_r = forecast;
        // Explicit recipes reuse the validated frozen F fast path. Legacy
        // forecast/blend is projected with the shared weighted solver, never
        // the old OLS-at-raw scalar retained above for historical compatibility.
        let objective_forecast = if settings.trend_mode.is_mean() {
            unavailable(ExpectancyUnavailableReason::InsufficientFiniteDays)
        } else if settings.forecast.is_some() {
            saved.forecast_r.clone()
        } else {
            artifact
                .objective_series(settings)
                .map_err(|error| invalid(&error.to_string()))?
                .forecast_r
        };
        let decision_r = settings
            .decision(&saved.selected_mean_r, &objective_forecast)
            .map_err(|_| invalid("invalid objective projection"))?;
        saved.objective = Some(FrozenExpectancyObjective {
            settings,
            forecast_r: objective_forecast,
            decision_r,
        });
        if artifact
            .daily
            .as_ref()
            .is_some_and(|days| days.iter().any(|day| day.mean_r.is_some()))
        {
            if let Some(value) = saved
                .objective
                .as_ref()
                .and_then(|objective| objective.decision_r.as_ref())
            {
                let key = artifact
                    .image_key(setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION);
                saved.overlay_key = Some(ExpectancyOverlayKey::for_objective(
                    &key,
                    raw_signal_at,
                    *value,
                    settings,
                    p.observation_cutoff,
                )?);
                saved.image_key = Some(key);
            }
        }
    }
    saved.validate_for(envelope, raw_signal_at)?;
    if serde_json::to_vec(&saved)?.len() > MAX_EXPECTANCY_SNAPSHOT_BYTES {
        return Err(invalid("expectancy scalar snapshot exceeds byte budget"));
    }
    Ok(saved)
}

/// Only called on speculative NEW setup writes. Existing scalar bytes win on
/// an ambiguous-commit retry, even if a newer derived artifact is now available.
/// `true` reports optional evidence degradation for one bounded commit summary;
/// strict recipe/floor/commit failures still return errors, never success.
pub(super) fn attach(
    slot: &ActiveAdaptiveSlot,
    instrument: &AdaptiveInstrument,
    setup: &mut AdaptiveSetup,
    evidence: Option<&CapturedArtifact>,
    artifact_id: Option<i64>,
) -> Result<bool, WorkerError> {
    let envelope: RecommendationEnvelope = serde_json::from_value(setup.recommendation.clone())?;
    if (
        envelope.study_id,
        envelope.generation_id,
        envelope.slot_id,
        envelope.owner_id.as_str(),
    ) != (
        slot.study_id,
        slot.generation_id,
        slot.slot_id,
        slot.owner_id.as_str(),
    ) || envelope.params != setup.raw.params
        || setup.raw.algorithm_id != slot.algorithm_id
        || setup.recommendation["rawSignalAt"].as_i64() != Some(setup.raw.close_time_unix)
        || envelope.snapshot.provenance.observation_cutoff > setup.raw.close_time_unix
    {
        return Err(invalid(
            "new setup expectancy envelope differs from generation",
        ));
    }
    // Do not introduce a second publication policy: enforce the already saved
    // generation/instrument floors, while the existing DB CAS owns live fences.
    if let Some(init) = &slot.live_initialization {
        if setup.raw.close_time_unix < init.emit_from_close_unix {
            return Err(invalid(
                "new setup expectancy precedes generation publication floor",
            ));
        }
    }
    let key = instrument_key(instrument);
    if let Some(readiness) = slot
        .live_readiness
        .iter()
        .find(|entry| entry.instrument_key == key)
    {
        if setup.raw.close_time_unix <= readiness.publication_floor_close_unix {
            return Err(invalid(
                "new setup expectancy precedes instrument publication floor",
            ));
        }
    }
    if let Some(value) = setup.recommendation.get("expectancy") {
        // Do not rewrite an already materialized intent on retry. A corrupt
        // optional field is isolated by the Telegram formatter as unavailable.
        let valid = serde_json::from_value::<AdaptiveExpectancySnapshot>(value.clone()).is_ok_and(
            |saved| {
                saved
                    .validate_for(&envelope, setup.raw.close_time_unix)
                    .is_ok()
            },
        );
        return Ok(!valid);
    }
    // Establish the strict scientific envelope first. Optional artifact failures
    // cannot change admission/readiness or suppress an otherwise valid setup.
    let fallback = freeze(&envelope, setup.raw.close_time_unix, None)?;
    let preferred = evidence.and_then(|evidence| {
        evidence.preferred.as_ref().filter(|preferred| {
            setup.raw.close_time_unix >= preferred.historical.available_from_unix
        })
    });
    let artifact = preferred
        .map(|preferred| &preferred.artifact)
        .or_else(|| evidence.map(|evidence| &evidence.original));
    let artifact_id = preferred
        .map(|preferred| preferred.artifact_id)
        .or(artifact_id);
    let (mut saved, degraded) = match artifact {
        None => (fallback, false),
        Some(artifact) => {
            let matches_horizon = slot.spec["horizonMinutes"].as_i64()
                == Some(artifact.source.analytics.horizon_minutes);
            match matches_horizon
                .then(|| {
                    freeze_with_forecast(
                        &envelope,
                        setup.raw.close_time_unix,
                        Some(&artifact.artifact),
                        artifact.frozen_forecast.as_ref(),
                        evidence.and_then(|e| e.manual_source),
                    )
                })
                .transpose()
            {
                Ok(Some(saved)) => (saved, false),
                _ => {
                    let mut saved = fallback;
                    saved.win_rate_pct =
                        unavailable(ExpectancyUnavailableReason::UnprovenOutcomeProvenance);
                    saved.trend_delta_r =
                        unavailable(ExpectancyUnavailableReason::UnprovenOutcomeProvenance);
                    saved.forecast_r =
                        unavailable(ExpectancyUnavailableReason::UnprovenOutcomeProvenance);
                    (saved, true)
                }
            }
        }
    };
    if !degraded && artifact.is_some() {
        saved.artifact_id = artifact_id;
        saved.historical_recalculation = preferred.map(|preferred| preferred.historical.clone());
        saved.validate_for(&envelope, setup.raw.close_time_unix)?;
    }
    if serde_json::to_vec(&saved)?.len() > MAX_EXPECTANCY_SNAPSHOT_BYTES {
        return Err(invalid("expectancy scalar snapshot exceeds byte budget"));
    }
    let value = serde_json::to_value(saved)?;
    // Bound the completed recommendation before changing the caller's copy.
    let mut candidate = setup.recommendation.clone();
    candidate["expectancy"] = value;
    if serde_json::to_vec(&candidate)?.len() > MAX_SNAPSHOT_BYTES {
        return Err(invalid(
            "enriched recommendation exceeds snapshot byte budget",
        ));
    }
    setup.recommendation = candidate;
    Ok(degraded)
}

/// Owned by this one commit attempt, never retained on a scientific LiveProfile.
/// Every OPTIONAL lookup failure degrades here. This function never executes or
/// catches the authoritative setup/checkpoint/outbox CAS that follows it.
pub(super) struct CapturedArtifact {
    manual_source: Option<(i64, i64)>,
    original: ValidatedArtifact,
    preferred: Option<PreferredExpectancy>,
}

struct PreferredExpectancy {
    artifact: ValidatedArtifact,
    artifact_id: i64,
    historical: HistoricalExpectancySnapshot,
}

/// One immutable owned artifact per bounded capture/commit. Only this private
/// constructor can authorize the scalar fast path; validation is never skipped
/// for untrusted JSON and no full artifact is cloned for individual signals.
struct ValidatedArtifact {
    artifact: ExpectancyArtifact,
    frozen_forecast: Option<MetricAvailability<f64>>,
}

impl std::ops::Deref for ValidatedArtifact {
    type Target = ExpectancyArtifact;
    fn deref(&self) -> &Self::Target {
        &self.artifact
    }
}

impl ValidatedArtifact {
    fn new(artifact: ExpectancyArtifact) -> Result<Self, WorkerError> {
        Self::validate_with(artifact, |artifact| {
            artifact
                .validate()
                .map_err(|error| invalid(&error.to_string()))
        })
    }

    fn validate_with(
        artifact: ExpectancyArtifact,
        validate: impl FnOnce(&ExpectancyArtifact) -> Result<(), WorkerError>,
    ) -> Result<Self, WorkerError> {
        validate(&artifact)?;
        Ok(Self::from_validated(artifact))
    }

    /// Consumes proof established by our own validator or the DB reader, whose
    /// decode_numerical/from_json boundary already rebuilds and validates core.
    /// This constructor is private: arbitrary JSON must use new/validate_with.
    fn from_validated(artifact: ExpectancyArtifact) -> Self {
        // Copy canonical, already rebuilt model output, not a second formula.
        // Availability mapping mirrors the domain's typed contract; raw/C and
        // complete source identity remain checked separately for every signal.
        let frozen_forecast = artifact.source.forecast.map(|recipe| {
            use setups_domain::forecast::{ForecastUnavailableReason, ProbabilityForecast};
            match (&artifact.forecast, recipe) {
                (_, ForecastRecipe::TrendSumR { .. }) => unreachable!("study artifact validator rejects trend_sum_r"),
                (Some(model), ForecastRecipe::DecayedProbability { .. }) => match model
                    .probability
                    .as_ref()
                    .expect("validated probability method")
                    .estimate
                {
                    ProbabilityForecast::Available { value } => MetricAvailability::Available {
                        value: value.forecast_r,
                    },
                    ProbabilityForecast::Unavailable { reason } => unavailable(match reason {
                        ForecastUnavailableReason::NoClosedOutcomes => {
                            ExpectancyUnavailableReason::NoClosedOutcomes
                        }
                        ForecastUnavailableReason::NoWeightedEvidence => {
                            ExpectancyUnavailableReason::NoWeightedEvidence
                        }
                    }),
                },
                (Some(model), ForecastRecipe::Trend { .. }) => match &model.trend {
                    Some(trend) => MetricAvailability::Available {
                        value: trend.end.value,
                    },
                    None => unavailable(ExpectancyUnavailableReason::InsufficientFiniteDays),
                },
                (None, _) => unavailable(match &artifact.daily {
                    MetricAvailability::Unavailable { reason } => *reason,
                    _ => ExpectancyUnavailableReason::MissingFrozenOutcomes,
                }),
            }
        });
        Self {
            artifact,
            frozen_forecast,
        }
    }
}

pub(super) struct CapturedExpectancy {
    pub artifact: Option<CapturedArtifact>,
    pub artifact_id: Option<i64>,
    pub invalid_evidence: bool,
    pub retryable_failure: bool,
}

pub(super) async fn load(pool: &PgPool, slot: &ActiveAdaptiveSlot) -> CapturedExpectancy {
    if slot.manual {
        let source = match setups_db::continuous::expectancy_source(pool, slot).await {
            Ok(Some(source)) => source,
            Ok(None) => return capture_result(Ok(None), slot),
            Err(error) => return capture_result(Err(error), slot),
        };
        let mut research = slot.clone();
        (research.generation_id, research.slot_id) = source;
        let mut captured = load_source(pool, &research).await;
        if let Some(artifact) = &mut captured.artifact {
            artifact.manual_source = Some(source);
        }
        return captured;
    }
    load_source(pool, slot).await
}

async fn load_source(pool: &PgPool, slot: &ActiveAdaptiveSlot) -> CapturedExpectancy {
    let recipe = match saved_recipe(slot) {
        Ok(recipe) => recipe,
        Err(_) => {
            return CapturedExpectancy {
                artifact: None,
                artifact_id: None,
                invalid_evidence: true,
                retryable_failure: false,
            };
        }
    };
    let version = calculation_version(recipe).to_string();
    // I/O MUST stay an ordinary async await: four borrowed persist futures are
    // joined in one task and may own all three live-data connections. Nesting
    // Handle::block_on here suspends their releases and self-starves the pool.
    let mut captured = {
        let row = match read_artifact_row(pool, slot, recipe, &version).await {
            Err(error) => {
                report_read_failed(slot, &error);
                read_artifact_row(pool, slot, recipe, &version).await
            }
            ok => ok,
        };
        match row {
            // Both DB readers validate numerical JSON before returning it.
            // Carry that private proof through source/identity checks rather
            // than rebuilding the same O(days²) model for a second time.
            Ok(Some(row)) => decode_validated_record(ReadValidatedRecord(row), slot),
            other => capture_result(other, slot),
        }
    };
    // Native post-chain capture stays on the original one-query path. Both
    // copies below belong to this commit only, with no live/profile RAM cache.
    if captured.artifact.as_ref().is_some_and(|artifact| {
        artifact.original.source.forecast.is_none() && artifact.original.daily.as_ref().is_none()
    }) {
        let preferred = setups_db::expectancy::get_published_recalculation(
            pool,
            &slot.owner_id,
            slot.generation_id,
            &version,
        )
        .await;
        capture_preferred(&mut captured, preferred, slot);
    }
    captured
}

async fn read_artifact_row(
    pool: &PgPool,
    slot: &ActiveAdaptiveSlot,
    recipe: Option<ForecastRecipe>,
    version: &str,
) -> Result<Option<setups_db::expectancy::Artifact>, setups_db::DbError> {
    if recipe.is_some() {
        // The chain's immutable committed reference owns the exact
        // outcome hash. Do not guess it from means, choose any v3 row,
        // or fall back to an old generation's version-only lookup.
        let id: Option<Option<i64>> = sqlx::query_scalar("select expectancy_artifact_id from continuous_generations where id=$1 and owner_id=$2 and slot_id=$3 and study_id=$4")
            .bind(slot.generation_id).bind(&slot.owner_id).bind(slot.slot_id).bind(slot.study_id)
            .fetch_optional(pool).await?;
        match id.flatten() {
            Some(id) => setups_db::expectancy::get(pool, &slot.owner_id, id).await,
            None => Ok(None),
        }
    } else {
        setups_db::expectancy::get_for_generation(pool, &slot.owner_id, slot.generation_id, version)
            .await
    }
}

fn report_read_failed(slot: &ActiveAdaptiveSlot, error: &setups_db::DbError) {
    eprintln!(
        "[adaptive-expectancy] read_failed generation={} slot={} error={}",
        slot.generation_id,
        slot.slot_id,
        error.to_string().chars().take(200).collect::<String>()
    );
}

fn saved_recipe(slot: &ActiveAdaptiveSlot) -> Result<Option<ForecastRecipe>, WorkerError> {
    let snapshot: setups_domain::AdaptiveRecommendationSnapshot =
        serde_json::from_value(slot.result["recommendation"].clone())?;
    if let Some(recipe) = snapshot.forecast {
        recipe
            .validate()
            .map_err(|_| invalid("invalid accepted forecast recipe"))?;
    }
    Ok(snapshot.forecast)
}

fn capture_result(
    result: Result<Option<setups_db::expectancy::Artifact>, setups_db::DbError>,
    slot: &ActiveAdaptiveSlot,
) -> CapturedExpectancy {
    let row = match result {
        Ok(row) => row,
        Err(error) => {
            report_read_failed(slot, &error);
            return CapturedExpectancy {
                artifact: None,
                artifact_id: None,
                invalid_evidence: true,
                retryable_failure: setups_db::continuous::recovery::is_transient(&error),
            };
        }
    };
    match row {
        None => CapturedExpectancy {
            artifact: None,
            artifact_id: None,
            invalid_evidence: false,
            retryable_failure: false,
        },
        Some(row) => decode_record(row, slot),
    }
}

fn decode_record(
    row: setups_db::expectancy::Artifact,
    slot: &ActiveAdaptiveSlot,
) -> CapturedExpectancy {
    let id = row.id;
    match decode_artifact(row, slot, None) {
        Some(original) => CapturedExpectancy {
            artifact: Some(CapturedArtifact {
                manual_source: None,
                original,
                preferred: None,
            }),
            artifact_id: Some(id),
            invalid_evidence: false,
            retryable_failure: false,
        },
        None => CapturedExpectancy {
            artifact: None,
            artifact_id: None,
            invalid_evidence: true,
            retryable_failure: false,
        },
    }
}

/// Only created immediately after a successful validating DB get. It is not a
/// public alternate entry point for raw artifacts or test-created records.
struct ReadValidatedRecord(setups_db::expectancy::Artifact);

fn decode_validated_record(
    row: ReadValidatedRecord,
    slot: &ActiveAdaptiveSlot,
) -> CapturedExpectancy {
    let id = row.0.id;
    match decode_artifact_fields(row.0, slot, None) {
        Some(artifact) => CapturedExpectancy {
            artifact: Some(CapturedArtifact {
                manual_source: None,
                original: ValidatedArtifact::from_validated(artifact),
                preferred: None,
            }),
            artifact_id: Some(id),
            invalid_evidence: false,
            retryable_failure: false,
        },
        None => CapturedExpectancy {
            artifact: None,
            artifact_id: None,
            invalid_evidence: true,
            retryable_failure: false,
        },
    }
}

fn decode_artifact(
    row: setups_db::expectancy::Artifact,
    slot: &ActiveAdaptiveSlot,
    historical_input_hash: Option<&str>,
) -> Option<ValidatedArtifact> {
    ValidatedArtifact::new(decode_artifact_fields(row, slot, historical_input_hash)?).ok()
}

fn decode_artifact_fields(
    row: setups_db::expectancy::Artifact,
    slot: &ActiveAdaptiveSlot,
    historical_input_hash: Option<&str>,
) -> Option<ExpectancyArtifact> {
    let recipe = saved_recipe(slot).ok()?;
    let valid = row.id > 0
        && row.identity.owner_id == slot.owner_id
        && row.identity.generation_id == slot.generation_id
        && row.identity.study_id == slot.study_id
        && row.identity.slot_id == slot.slot_id
        && row.identity.calculation_version == calculation_version(recipe).to_string()
        && row.identity.forecast == recipe
        && row.identity.tp_pct == slot.selected_cell["tpPct"].as_f64().unwrap_or(f64::NAN)
        && row.identity.sl_pct == slot.selected_cell["slPct"].as_f64().unwrap_or(f64::NAN)
        && row.identity.effective_analytics == slot.analytics
        && row.identity.historical_input_hash.as_deref() == historical_input_hash
        && setups_db::expectancy::artifact_key(&row.identity).is_ok_and(|key| key == row.key);
    let artifact = valid
        .then(|| serde_json::from_value::<ExpectancyArtifact>(row.numerical_snapshot))
        .transpose();
    match artifact {
        Ok(Some(artifact))
            if artifact.source.derived_snapshot_id == row.key
                && artifact.calculation_version == calculation_version(recipe)
                && artifact.source.forecast == recipe =>
        {
            if let Some(expected) = &row.identity.outcome_hash {
                let daily = artifact
                    .daily
                    .as_ref()?
                    .iter()
                    .map(|p| setups_domain::expectancy::UtcDailyInput {
                        day_start_unix: p.day_start_unix,
                        row_count: p.row_count,
                        tp_count: p.tp_count,
                        sl_count: p.sl_count,
                        mean_r: p.mean_r,
                    })
                    .collect::<Vec<_>>();
                if setups_db::expectancy::captured_outcome_hash(&daily)
                    .ok()
                    .as_ref()
                    != Some(expected)
                {
                    return None;
                }
            }
            Some(artifact)
        }
        _ => None,
    }
}

fn capture_preferred(
    captured: &mut CapturedExpectancy,
    result: Result<Option<setups_db::expectancy::PublishedRecalculation>, setups_db::DbError>,
    slot: &ActiveAdaptiveSlot,
) {
    let preferred = match result {
        Ok(None) => return,
        Ok(Some(preferred)) => preferred,
        Err(_) => {
            captured.invalid_evidence = true;
            return;
        }
    };
    let Some(evidence) = captured.artifact.as_mut() else {
        captured.invalid_evidence = true;
        return;
    };
    let original = &evidence.original;
    let parsed = serde_json::from_value(preferred.provenance)
        .ok()
        .map(|provenance| HistoricalExpectancySnapshot {
            original_artifact_id: preferred.original_artifact_id,
            revision_key: preferred.revision_key,
            available_from_unix: preferred.available_from_unix,
            provenance,
        });
    let Some(historical) = parsed.filter(|historical| {
        Some(historical.original_artifact_id) == captured.artifact_id
            && historical
                .validate(original.source.provenance.observation_cutoff)
                .is_ok()
    }) else {
        captured.invalid_evidence = true;
        return;
    };
    let artifact_id = preferred.artifact.id;
    let Some(artifact) = decode_artifact(
        preferred.artifact,
        slot,
        Some(&historical.provenance.input_hash),
    ) else {
        captured.invalid_evidence = true;
        return;
    };
    let mut expected_source = original.source.clone();
    expected_source.derived_snapshot_id = artifact.source.derived_snapshot_id.clone();
    if artifact_id == historical.original_artifact_id
        || artifact.source != expected_source
        || artifact.selected_cell != original.selected_cell
        || artifact.matrix_mean_r != original.matrix_mean_r
        || artifact.daily.as_ref().is_none()
    {
        captured.invalid_evidence = true;
        return;
    }
    evidence.preferred = Some(PreferredExpectancy {
        artifact,
        artifact_id,
        historical,
    });
}

pub(super) fn report_degraded(slot: &ActiveAdaptiveSlot, affected_setups: usize) {
    // One bounded summary per commit, not per field/trade; no arbitrary owner,
    // external name, source payload or untrusted parse error enters the log.
    eprintln!(
        "[adaptive-expectancy] unavailable generation={} slot={} affected_setups={} code=invalid_optional_enrichment",
        slot.generation_id, slot.slot_id, affected_setups
    );
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use setups_domain::{
        AlgorithmParams,
        expectancy::{ExpectancyInput, build_expectancy_artifact},
    };

    fn original(artifact: &ExpectancyArtifact) -> CapturedArtifact {
        CapturedArtifact {
            manual_source: None,
            original: ValidatedArtifact::new(artifact.clone()).unwrap(),
            preferred: None,
        }
    }

    fn record(
        mut artifact: ExpectancyArtifact,
        slot: &ActiveAdaptiveSlot,
        id: i64,
        historical_input_hash: Option<String>,
    ) -> setups_db::expectancy::Artifact {
        let identity = setups_db::expectancy::ArtifactIdentity {
            owner_id: slot.owner_id.clone(),
            generation_id: slot.generation_id,
            study_id: slot.study_id,
            slot_id: slot.slot_id,
            calculation_version: artifact.calculation_version.to_string(),
            tp_pct: artifact.source.tp_pct,
            sl_pct: artifact.source.sl_pct,
            from_unix: artifact.from_unix,
            to_unix: artifact.to_unix,
            observation_cutoff: artifact.source.provenance.observation_cutoff,
            provenance: serde_json::to_value(&artifact.source.provenance).unwrap(),
            effective_analytics: slot.analytics.clone(),
            historical_input_hash,
            forecast: artifact.source.forecast,
            outcome_hash: artifact.source.forecast.map(|_| {
                setups_db::expectancy::captured_outcome_hash(
                    &artifact
                        .daily
                        .as_ref()
                        .map(|points| {
                            points
                                .iter()
                                .map(|p| setups_domain::expectancy::UtcDailyInput {
                                    day_start_unix: p.day_start_unix,
                                    row_count: p.row_count,
                                    tp_count: p.tp_count,
                                    sl_count: p.sl_count,
                                    mean_r: p.mean_r,
                                })
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default(),
                )
                .unwrap()
            }),
        };
        let key = setups_db::expectancy::artifact_key(&identity).unwrap();
        artifact.source.derived_snapshot_id = key.clone();
        setups_db::expectancy::Artifact {
            id,
            key,
            identity,
            numerical_snapshot: serde_json::to_value(artifact).unwrap(),
        }
    }

    fn historical_fixture(
        artifact: &ExpectancyArtifact,
        slot: &ActiveAdaptiveSlot,
        available_from_unix: i64,
    ) -> (
        CapturedExpectancy,
        setups_db::expectancy::PublishedRecalculation,
    ) {
        use setups_domain::expectancy::SelectedCellInput;
        let cell = artifact.selected_cell.as_ref().unwrap();
        let aggregate = build_expectancy_artifact(ExpectancyInput {
            source: artifact.source.clone(),
            selected_cell: Some(SelectedCellInput {
                raw_r: cell.raw_r.as_ref().copied(),
                tp_count: cell.tp_count,
                sl_count: cell.sl_count,
            }),
            matrix_mean_r: artifact.matrix_mean_r.as_ref().copied(),
            daily: MetricAvailability::Unavailable {
                reason: ExpectancyUnavailableReason::MissingFrozenOutcomes,
            },
        })
        .unwrap();
        let captured = decode_record(record(aggregate, slot, 23, None), slot);
        assert!(!captured.invalid_evidence);
        let provenance = setups_db::expectancy::HistoricalRecalculationProvenance {
            revision: setups_db::expectancy::HISTORICAL_RECALCULATION_REVISION,
            input_hash: "b".repeat(64),
            raw_setups_hash: "c".repeat(64),
            recalculated_at_unix: available_from_unix - 1,
            data_source: "existing_market_data_history".into(),
            read_from_unix: artifact.from_unix,
            read_to_unix: artifact.source.provenance.observation_cutoff,
            candle_count: 120,
            missing_minutes: 0,
        };
        let published = setups_db::expectancy::PublishedRecalculation {
            artifact: record(
                artifact.clone(),
                slot,
                24,
                Some(provenance.input_hash.clone()),
            ),
            original_artifact_id: 23,
            revision_key: provenance.input_hash.clone(),
            provenance: serde_json::to_value(provenance).unwrap(),
            available_from_unix,
        };
        (captured, published)
    }

    pub(in crate::adaptive::runtime) fn fixture() -> (
        RecommendationEnvelope,
        ExpectancyArtifact,
        AdaptiveInstrument,
        AdaptiveSetup,
        ActiveAdaptiveSlot,
    ) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../domain/tests/fixtures/expectancy_utc_v2.json"
        ))
        .unwrap();
        let mut input: ExpectancyInput = serde_json::from_value(fixture["input"].clone()).unwrap();
        input.source.study_id = "42".into();
        input.source.generation_id = Some("3".into());
        input.source.profile_id = Some("7".into());
        let artifact = build_expectancy_artifact(input).unwrap();
        let source = &artifact.source;
        let params = AlgorithmParams::default();
        let envelope = RecommendationEnvelope {
            snapshot: setups_domain::AdaptiveRecommendationSnapshot {
                direction: source.direction,
                tp_pct: source.tp_pct,
                sl_pct: source.sl_pct,
                raw_r: *artifact
                    .selected_cell
                    .as_ref()
                    .unwrap()
                    .raw_r
                    .as_ref()
                    .unwrap(),
                mean_r: *artifact.matrix_mean_r.as_ref().unwrap(),
                robust_score: 0.2,
                time_shift_minutes: source.analytics.time_shift_minutes,
                price_change_pct: source.analytics.price_change_pct,
                cluster_enabled: source.analytics.cluster_enabled,
                cluster_gap_minutes: source.analytics.cluster_gap_minutes,
                provenance: source.provenance.clone(),
                search_forecast: None,
                forecast: source.forecast,
            },
            study_id: 42,
            generation_id: 3,
            slot_id: 7,
            owner_id: "admin".into(),
            external_name: "Saved <b>name</b> 😀".into(),
            params: params.clone(),
        };
        let at = fixture["expected"]["rawSignalAt"].as_i64().unwrap();
        let raw = SpikeSetup {
            algorithm_id: params.algorithm_id().into(),
            algorithm_version: params.algorithm_version().into(),
            open_time_unix: at - 60,
            close_time_unix: at,
            close_price: "100".into(),
            params: params.clone(),
            details: None,
        };
        let mut recommendation = serde_json::to_value(&envelope).unwrap();
        recommendation["rawSignalAt"] = json!(at);
        recommendation["recommendedEntryAt"] = json!(at + 180);
        let setup = AdaptiveSetup {
            identity: "fixture-identity".into(),
            raw,
            recommendation,
        };
        let instrument = AdaptiveInstrument {
            exchange: "bybit".into(),
            category: "linear".into(),
            symbol: "SKYUSDT".into(),
        };
        let slot = ActiveAdaptiveSlot {
            manual: false,
            owner_id: envelope.owner_id.clone(),
            algorithm_id: params.algorithm_id().into(),
            slot_id: 7,
            generation_id: 3,
            study_id: 42,
            config_revision: 1,
            min_setups_per_day: 0.0,
            spec: json!({"horizonMinutes":source.analytics.horizon_minutes}),
            result: json!({"recommendation":envelope.snapshot}),
            params: serde_json::to_value(params).unwrap(),
            analytics: serde_json::to_value(&source.analytics).unwrap(),
            selected_cell: json!({"tpPct":source.tp_pct,"slPct":source.sl_pct,"rawR":envelope.snapshot.raw_r}),
            mean_expectancy: envelope.snapshot.mean_r,
            direction: "short".into(),
            external_name: envelope.external_name.clone(),
            live_initialization: None,
            live_readiness: Vec::new(),
        };
        (envelope, artifact, instrument, setup, slot)
    }

    fn probability_fixture() -> (
        RecommendationEnvelope,
        ExpectancyArtifact,
        AdaptiveInstrument,
        AdaptiveSetup,
        ActiveAdaptiveSlot,
    ) {
        use setups_domain::expectancy::{SelectedCellInput, UtcDailyInput};
        let (mut envelope, legacy, instrument, mut setup, mut slot) = fixture();
        let recipe = ForecastRecipe::engineering_baseline();
        envelope.snapshot.forecast = Some(recipe);
        // A real forecast-objective research declares searchForecast without blend;
        // the probability recipe requires the linear bend in the objective settings.
        envelope.snapshot.search_forecast = Some(setups_domain::SearchForecast {
            bend_days: setups_domain::trend::TrendBendDays::Linear,
            cell_r: envelope.snapshot.raw_r,
            matrix_r: envelope.snapshot.mean_r,
            blend: None,
        });
        let mut source = legacy.source.clone();
        source.forecast = Some(recipe);
        let cell = legacy.selected_cell.as_ref().unwrap();
        let artifact = build_expectancy_artifact(ExpectancyInput {
            source,
            selected_cell: Some(SelectedCellInput {
                raw_r: cell.raw_r.as_ref().copied(),
                tp_count: cell.tp_count,
                sl_count: cell.sl_count,
            }),
            matrix_mean_r: legacy.matrix_mean_r.as_ref().copied(),
            daily: MetricAvailability::Available {
                value: legacy
                    .daily
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(|p| UtcDailyInput {
                        day_start_unix: p.day_start_unix,
                        row_count: p.row_count,
                        tp_count: p.tp_count,
                        sl_count: p.sl_count,
                        mean_r: p.mean_r,
                    })
                    .collect(),
            },
        })
        .unwrap();
        setup.recommendation["forecast"] = serde_json::to_value(recipe).unwrap();
        setup.recommendation["searchForecast"] =
            serde_json::to_value(&envelope.snapshot.search_forecast).unwrap();
        slot.result["recommendation"] = serde_json::to_value(&envelope.snapshot).unwrap();
        slot.spec["forecast"] = serde_json::to_value(recipe).unwrap();
        (envelope, artifact, instrument, setup, slot)
    }

    #[test]
    fn recommended_pair_identity_drives_telegram_and_png_not_forecast_best() {
        // Synthetic parity case, not a recovered production study #58 snapshot.
        let (mut envelope, legacy, instrument, mut setup, mut slot) = fixture();
        envelope.snapshot.tp_pct = 20.0;
        envelope.snapshot.sl_pct = 6.0;
        envelope.snapshot.raw_r = 0.42;
        let mut source = legacy.source.clone();
        source.tp_pct = 20.0;
        source.sl_pct = 6.0;
        let artifact = build_expectancy_artifact(serde_json::from_value(json!({
            "source":source,"selectedCell":{"rawR":0.42,"tpCount":426,"slCount":874},
            "matrixMeanR":envelope.snapshot.mean_r,
            "daily":{"status":"available","value":[
                {"dayStartUnix":legacy.origin_unix,"rowCount":650,"tpCount":213,"slCount":437,"meanR":0.42},
                {"dayStartUnix":legacy.origin_unix+7*86400,"rowCount":650,"tpCount":213,"slCount":437,"meanR":0.42}
            ]}
        })).unwrap()).unwrap();
        setup.recommendation = serde_json::to_value(&envelope).unwrap();
        setup.recommendation["rawSignalAt"] = json!(setup.raw.close_time_unix);
        slot.selected_cell = json!({"tpPct":20,"slPct":6,"rawR":0.42});
        slot.result["recommendation"] = serde_json::to_value(&envelope.snapshot).unwrap();
        slot.result["best"]["matrix"] = json!([{"tpPct":18,"slPct":6,"forecastRiskExpectancy":1.08,"meanRiskExpectancy":0.53}]);
        let original_bytes = artifact.to_json().unwrap();
        attach(&slot, &instrument, &mut setup, Some(&original(&artifact)), Some(23)).unwrap();
        let saved: AdaptiveExpectancySnapshot = serde_json::from_value(setup.recommendation["expectancy"].clone()).unwrap();
        assert_eq!(saved.selected_mean_r.as_ref(), Some(&0.42));
        let key = saved.image_key.as_ref().unwrap();
        assert_eq!((key.tp_pct, key.sl_pct), (20.0, 6.0));
        let caption = super::super::caption::recommendation_telegram_caption(&instrument, &setup.raw, &setup.recommendation).unwrap();
        assert!(caption.text.contains("TP = 20%, SL = 6%"));
        assert!(!caption.text.contains("TP = 18%"));
        let objective = saved.objective.as_ref().unwrap();
        let png = setups_analytics::expectancy_chart::render_png_with_objective(
            &artifact, objective.settings, setup.raw.close_time_unix, *objective.decision_r.as_ref().unwrap()).unwrap();
        setups_relay_protocol::v2::validate_png(&png).unwrap();
        assert_eq!(artifact.to_json().unwrap(), original_bytes);
        let frozen = serde_json::to_vec(&setup.recommendation).unwrap();
        attach(&slot, &instrument, &mut setup, None, None).unwrap();
        assert_eq!(serde_json::to_vec(&setup.recommendation).unwrap(), frozen, "already frozen payload is not reformatted");
        let mut other = artifact.clone();
        other.source.tp_pct = 18.0;
        assert!(freeze(&envelope, setup.raw.close_time_unix, Some(&other)).is_err());
    }

    #[test]
    fn explicit_recipe_freezes_pure_f_and_scalar_overlay_identity_without_legacy_fallback() {
        let (envelope, artifact, instrument, mut setup, slot) = probability_fixture();
        let sealed = artifact.to_json().unwrap();
        let at = setup.raw.close_time_unix;
        let expected = artifact.forecast_at_raw_signal(at).unwrap();
        let pure = *expected.as_ref().unwrap();
        let blend = setups_domain::forecast::decision_r(
            setups_domain::trend::TrendMode::Blend,
            Some(envelope.snapshot.raw_r),
            Some(pure),
            Default::default(),
        )
        .unwrap()
        .unwrap();
        assert_ne!(pure, blend);
        assert!(
            !attach(
                &slot,
                &instrument,
                &mut setup,
                Some(&original(&artifact)),
                Some(23)
            )
            .unwrap()
        );
        let saved: AdaptiveExpectancySnapshot =
            serde_json::from_value(setup.recommendation["expectancy"].clone()).unwrap();
        assert_eq!(
            saved.calculation_version,
            EXPECTANCY_MODEL_CALCULATION_VERSION
        );
        assert_eq!(saved.forecast, envelope.snapshot.forecast);
        assert_eq!(saved.forecast_r, expected);
        assert_eq!(
            saved.selected_mean_r.as_ref(),
            Some(&envelope.snapshot.raw_r)
        );
        assert_eq!(
            saved.matrix_mean_r.as_ref(),
            Some(&envelope.snapshot.mean_r)
        );
        assert_eq!(
            saved.image_key,
            Some(artifact.image_key(setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION))
        );
        let later = freeze(&envelope, at + 30 * 86400, Some(&artifact)).unwrap();
        assert_eq!(later.forecast_r, saved.forecast_r);
        assert_eq!(later.image_key, saved.image_key);
        assert_ne!(later.overlay_key, saved.overlay_key);
        let caption = super::super::caption::recommendation_telegram_caption(
            &instrument,
            &setup.raw,
            &setup.recommendation,
        )
        .unwrap();
        assert!(
            caption
                .text
                .contains(&format!("Матожидание торговли: {pure:+.2} R"))
        );
        let mut tampered = saved.clone();
        tampered.overlay_key.as_mut().unwrap().raw_signal_at += 60;
        assert!(tampered.validate_for(&envelope, at).is_err());
        let fallback = freeze(&envelope, at, None).unwrap();
        assert_eq!(
            fallback.calculation_version,
            EXPECTANCY_MODEL_CALCULATION_VERSION
        );
        assert!(fallback.forecast_r.as_ref().is_none());
        assert!(fallback.image_key.is_none() && fallback.overlay_key.is_none());
        let (_, legacy, _, _, _) = fixture();
        assert!(freeze(&envelope, at, Some(&legacy)).is_err());
        let mut missing = setup.clone();
        missing
            .recommendation
            .as_object_mut()
            .unwrap()
            .remove("expectancy");
        assert!(
            attach(
                &slot,
                &instrument,
                &mut missing,
                Some(&original(&legacy)),
                Some(23)
            )
            .unwrap()
        );
        assert_eq!(
            missing.recommendation["expectancy"]["forecastR"]["status"],
            "unavailable"
        );
        assert!(missing.recommendation["expectancy"]["imageKey"].is_null());
        // An already materialized intent, including explicit unavailable, wins
        // even if compatible evidence appears on an ambiguous retry.
        let first = serde_json::to_vec(&missing.recommendation).unwrap();
        attach(
            &slot,
            &instrument,
            &mut missing,
            Some(&original(&artifact)),
            Some(23),
        )
        .unwrap();
        assert_eq!(serde_json::to_vec(&missing.recommendation).unwrap(), first);
        assert_eq!(artifact.to_json().unwrap(), sealed);
    }

    #[test]
    fn explicit_generation_lookup_checks_saved_recipe_and_version_not_any_available_artifact() {
        let (_, artifact, _, _, slot) = probability_fixture();
        let good = decode_record(record(artifact.clone(), &slot, 23, None), &slot);
        assert!(!good.invalid_evidence && good.artifact.is_some());
        let (_, legacy, _, _, _) = fixture();
        let bad = decode_record(record(legacy, &slot, 24, None), &slot);
        assert!(bad.invalid_evidence && bad.artifact.is_none());
        let mut changed = slot.clone();
        changed.result["recommendation"]["forecast"]["halfLifeDays"] = json!(7);
        let bad = decode_record(record(artifact, &slot, 25, None), &changed);
        assert!(bad.invalid_evidence && bad.artifact.is_none());
    }

    #[test]
    fn one_validated_capture_serves_many_new_signals_without_rebuilding_the_probability_curve() {
        let (_, artifact, instrument, setup, slot) = probability_fixture();
        let checks = std::cell::Cell::new(0);
        let original = ValidatedArtifact::validate_with(artifact, |artifact| {
            checks.set(checks.get() + 1);
            artifact
                .validate()
                .map_err(|error| invalid(&error.to_string()))
        })
        .unwrap();
        let expected = original.frozen_forecast.clone().unwrap();
        let captured = CapturedArtifact {
            manual_source: None,
            original,
            preferred: None,
        };
        for minute in 0..8 {
            let mut next = setup.clone();
            next.raw.close_time_unix += minute * 60;
            next.raw.open_time_unix += minute * 60;
            next.recommendation["rawSignalAt"] = json!(next.raw.close_time_unix);
            next.recommendation["recommendedEntryAt"] = json!(next.raw.close_time_unix + 180);
            assert!(!attach(&slot, &instrument, &mut next, Some(&captured), Some(23)).unwrap());
            let saved: AdaptiveExpectancySnapshot =
                serde_json::from_value(next.recommendation["expectancy"].clone()).unwrap();
            assert_eq!(saved.forecast_r, expected);
        }
        assert_eq!(checks.get(), 1);
        let mut bad_source = setup.clone();
        bad_source.recommendation["provenance"]["snapshotHash"] = json!("wrong-source");
        assert!(
            attach(
                &slot,
                &instrument,
                &mut bad_source,
                Some(&captured),
                Some(23)
            )
            .unwrap()
        );
        assert_eq!(
            bad_source.recommendation["expectancy"]["forecastR"]["status"],
            "unavailable"
        );
        let mut before_cutoff = setup;
        before_cutoff.raw.close_time_unix =
            captured.original.source.provenance.observation_cutoff - 60;
        before_cutoff.recommendation["rawSignalAt"] = json!(before_cutoff.raw.close_time_unix);
        assert!(
            attach(
                &slot,
                &instrument,
                &mut before_cutoff,
                Some(&captured),
                Some(23)
            )
            .is_err()
        );
        assert_eq!(checks.get(), 1);
        let mut corrupt = captured.original.artifact.clone();
        corrupt
            .forecast
            .as_mut()
            .unwrap()
            .probability
            .as_mut()
            .unwrap()
            .curve
            .last_mut()
            .unwrap()
            .forecast_r = Some(99.0);
        assert!(ValidatedArtifact::new(corrupt).is_err());
    }

    #[test]
    fn same_generation_scalars_use_shared_forecast_at_raw_close_and_leave_recipe_and_artifact_unchanged()
     {
        let (envelope, artifact, instrument, mut setup, slot) = fixture();
        let old_result = slot.result.clone();
        let old_artifact = artifact.clone();
        let at = setup.raw.close_time_unix;
        let expected = artifact.forecast_at_raw_signal(at).unwrap();
        attach(
            &slot,
            &instrument,
            &mut setup,
            Some(&original(&artifact)),
            Some(23),
        )
        .unwrap();
        let saved: AdaptiveExpectancySnapshot =
            serde_json::from_value(setup.recommendation["expectancy"].clone()).unwrap();
        assert_eq!(saved.forecast_r, expected);
        assert_eq!(saved.forecast_at_unix, at);
        assert_eq!(saved.artifact_id, Some(23));
        assert_eq!(saved.tp_count, Some(32));
        assert_eq!(saved.sl_count, Some(13));
        assert_eq!(saved.closed_count, Some(45));
        assert_eq!(
            saved.selected_mean_r.as_ref(),
            Some(&envelope.snapshot.raw_r)
        );
        assert_eq!(
            saved.matrix_mean_r.as_ref(),
            Some(&envelope.snapshot.mean_r)
        );
        assert_eq!(
            saved.image_key,
            Some(artifact.image_key(setups_analytics::expectancy_chart::OBJECTIVE_RENDER_VERSION))
        );
        assert_eq!(slot.result, old_result);
        assert_eq!(artifact, old_artifact);
        assert!(serde_json::to_vec(&setup.recommendation).unwrap().len() < MAX_SNAPSHOT_BYTES);
        let later = freeze(&envelope, at + 86400, Some(&artifact)).unwrap();
        assert_ne!(later.forecast_r, saved.forecast_r);
        // The caption reuses the scalar snapshot, never current time or a fit.
        let caption = super::super::caption::recommendation_telegram_caption(
            &instrument,
            &setup.raw,
            &setup.recommendation,
        )
        .unwrap();
        assert!(caption.text.contains("📈 Матожидание торговли: +1.84 R"));
        // A mean objective never borrows the forecast number or label.
        assert!(!caption.text.contains("Прогноз матожидание торговли"));
        assert!(!caption.text.contains("винрейт"));
        assert!(!caption.text.contains("Динамика МО"));
        assert!(!caption.text.contains("Среднее МО"));
    }

    #[test]
    fn missing_artifact_keeps_known_saved_means_and_unknown_counts_unavailable_not_zero() {
        let (envelope, _, instrument, mut setup, slot) = fixture();
        let legacy = setup.recommendation.clone();
        let saved = freeze(&envelope, setup.raw.close_time_unix, None).unwrap();
        assert_eq!(
            (saved.tp_count, saved.sl_count, saved.closed_count),
            (None, None, None)
        );
        assert!(saved.win_rate_pct.as_ref().is_none());
        assert!(saved.forecast_r.as_ref().is_none());
        assert!(saved.trend_delta_r.as_ref().is_none());
        assert!(saved.image_key.is_none());
        assert!(saved.selected_mean_r.as_ref().is_some());
        assert!(saved.matrix_mean_r.as_ref().is_some());
        let before = super::super::caption::recommendation_telegram_caption(
            &instrument,
            &setup.raw,
            &legacy,
        )
        .unwrap();
        assert!(!before.text.contains("винрейт") && !before.text.contains("Прогноз"));
        attach(&slot, &instrument, &mut setup, None, None).unwrap();
        assert_eq!(legacy.get("expectancy"), None); // source value is not mutated
        assert_eq!(setup.recommendation["expectancy"]["tpCount"], Value::Null);
    }

    #[test]
    fn ambiguous_retry_preserves_first_scalar_bytes_even_after_artifact_becomes_available() {
        let (_, artifact, instrument, mut setup, slot) = fixture();
        attach(&slot, &instrument, &mut setup, None, None).unwrap();
        let first = serde_json::to_vec(&setup.recommendation).unwrap();
        attach(
            &slot,
            &instrument,
            &mut setup,
            Some(&original(&artifact)),
            Some(23),
        )
        .unwrap();
        assert_eq!(serde_json::to_vec(&setup.recommendation).unwrap(), first);
        let mut tampered = setup.recommendation.clone();
        tampered["expectancy"]["forecastAtUnix"] = json!(setup.raw.close_time_unix + 60);
        let caption = super::super::caption::recommendation_telegram_caption(
            &instrument,
            &setup.raw,
            &tampered,
        )
        .unwrap();
        assert!(!caption.text.contains("Прогноз"));
        assert_eq!(
            caption.enrichment_unavailable_reason,
            Some("invalid_saved_enrichment")
        );
        assert_eq!(serde_json::to_vec(&setup.recommendation).unwrap(), first);
    }

    #[test]
    fn optional_artifact_mismatch_degrades_but_scientific_cutoff_generation_and_floors_remain_strict()
     {
        let (mut envelope, mut artifact, instrument, setup, mut slot) = fixture();
        let at = setup.raw.close_time_unix;
        envelope.snapshot.provenance.observation_cutoff = at + 1;
        assert!(freeze(&envelope, at, None).is_err());
        artifact.source.generation_id = Some("different".into());
        let mut next = setup.clone();
        assert!(
            attach(
                &slot,
                &instrument,
                &mut next,
                Some(&original(&artifact)),
                Some(23)
            )
            .unwrap()
        );
        assert!(next.recommendation["expectancy"]["tpCount"].is_null());
        assert_eq!(
            next.recommendation["expectancy"]["forecastR"]["status"],
            "unavailable"
        );
        next = setup.clone();
        slot.generation_id += 1;
        assert!(attach(&slot, &instrument, &mut next, None, None).is_err());
        slot.generation_id -= 1;
        slot.live_initialization = Some(live::LiveInitialization {
            version: 1,
            detector_from_open_unix: 0,
            anchor_close_unix: at,
            emit_from_close_unix: at + 60,
        });
        assert!(attach(&slot, &instrument, &mut next, None, None).is_err());
        assert_eq!(next.recommendation, setup.recommendation);
    }

    #[test]
    fn optional_record_corruption_is_isolated_from_recipe_and_setup_creation() {
        let (_, mut artifact, instrument, setup, slot) = fixture();
        let identity = setups_db::expectancy::ArtifactIdentity {
            owner_id: slot.owner_id.clone(),
            generation_id: slot.generation_id,
            study_id: slot.study_id,
            slot_id: slot.slot_id,
            calculation_version: EXPECTANCY_CALCULATION_VERSION.to_string(),
            tp_pct: artifact.source.tp_pct,
            sl_pct: artifact.source.sl_pct,
            from_unix: artifact.from_unix,
            to_unix: artifact.to_unix,
            observation_cutoff: artifact.source.provenance.observation_cutoff,
            provenance: serde_json::to_value(&artifact.source.provenance).unwrap(),
            effective_analytics: slot.analytics.clone(),
            historical_input_hash: None,
            forecast: None,
            outcome_hash: None,
        };
        let key = setups_db::expectancy::artifact_key(&identity).unwrap();
        artifact.source.derived_snapshot_id = key.clone();
        let row = setups_db::expectancy::Artifact {
            id: 23,
            key,
            identity,
            numerical_snapshot: serde_json::to_value(&artifact).unwrap(),
        };
        let good = decode_record(row.clone(), &slot);
        assert!(!good.invalid_evidence);
        assert_eq!(good.artifact_id, Some(23));
        for bad in 0..3 {
            let mut row = row.clone();
            match bad {
                0 => row.identity.generation_id += 1,
                1 => row.numerical_snapshot = json!({"corrupt":true}),
                _ => row.key = "different-key".into(),
            }
            let captured = decode_record(row, &slot);
            assert!(captured.invalid_evidence);
            assert!(captured.artifact.is_none());
            let mut next = setup.clone();
            attach(
                &slot,
                &instrument,
                &mut next,
                captured.artifact.as_ref(),
                captured.artifact_id,
            )
            .unwrap();
            assert_eq!(next.raw, setup.raw);
            assert!(next.recommendation["expectancy"]["tpCount"].is_null());
            assert_eq!(
                next.recommendation["expectancy"]["selectedMeanR"]["value"],
                json!(artifact.selected_cell.as_ref().unwrap().raw_r.as_ref())
            );
        }
    }

    #[test]
    fn optional_json_and_sql_lookup_failures_both_degrade_before_the_authoritative_commit() {
        let (_, _, _, _, slot) = fixture();
        let invalid = capture_result(
            Err(setups_db::DbError::Json("invalid optional record".into())),
            &slot,
        );
        assert!(invalid.invalid_evidence);
        assert!(invalid.artifact.is_none());
        let absent = capture_result(Ok(None), &slot);
        assert!(!absent.invalid_evidence);
        assert!(absent.artifact.is_none());
        let failed = capture_result(
            Err(setups_db::DbError::Sqlx(sqlx::Error::RowNotFound)),
            &slot,
        );
        assert!(failed.invalid_evidence);
        assert!(failed.artifact.is_none());
    }

    #[test]
    fn legacy_aggregate_counts_keep_win_rate_without_inventing_a_daily_trend() {
        use setups_domain::expectancy::SelectedCellInput;
        let (_, artifact, instrument, mut setup, slot) = fixture();
        let cell = artifact.selected_cell.as_ref().unwrap();
        let legacy = build_expectancy_artifact(ExpectancyInput {
            source: artifact.source.clone(),
            selected_cell: Some(SelectedCellInput {
                raw_r: cell.raw_r.as_ref().copied(),
                tp_count: cell.tp_count,
                sl_count: cell.sl_count,
            }),
            matrix_mean_r: artifact.matrix_mean_r.as_ref().copied(),
            daily: MetricAvailability::Unavailable {
                reason: ExpectancyUnavailableReason::MissingFrozenOutcomes,
            },
        })
        .unwrap();
        assert!(
            !attach(
                &slot,
                &instrument,
                &mut setup,
                Some(&original(&legacy)),
                Some(23)
            )
            .unwrap()
        );
        let saved: AdaptiveExpectancySnapshot =
            serde_json::from_value(setup.recommendation["expectancy"].clone()).unwrap();
        assert_eq!(saved.tp_count, Some(32));
        assert_eq!(saved.sl_count, Some(13));
        assert_eq!(saved.win_rate_pct, cell.win_rate_pct);
        assert!(saved.forecast_r.as_ref().is_none());
        assert!(saved.trend_delta_r.as_ref().is_none());
        assert!(saved.image_key.is_none());
        let caption = super::super::caption::recommendation_telegram_caption(
            &instrument,
            &setup.raw,
            &setup.recommendation,
        )
        .unwrap();
        assert!(!caption.text.contains("винрейт") && !caption.text.contains("Прогноз"));
    }

    #[test]
    fn published_revision_freezes_actual_provenance_and_exact_artifact_without_changing_research() {
        let (envelope, artifact, instrument, mut setup, slot) = fixture();
        let before = setup.recommendation.clone();
        let result = slot.result.clone();
        let at = setup.raw.close_time_unix;
        let (mut captured, published) = historical_fixture(&artifact, &slot, at);
        let revision_key = published.artifact.key.clone();
        let published_before = serde_json::to_value(&published).unwrap();
        capture_preferred(&mut captured, Ok(Some(published.clone())), &slot);
        assert!(!captured.invalid_evidence);
        assert!(
            !attach(
                &slot,
                &instrument,
                &mut setup,
                captured.artifact.as_ref(),
                captured.artifact_id
            )
            .unwrap()
        );
        let saved: AdaptiveExpectancySnapshot =
            serde_json::from_value(setup.recommendation["expectancy"].clone()).unwrap();
        assert_eq!(saved.calculation_version, 2);
        assert_eq!(
            saved.artifact_id,
            Some(24),
            "commit must persist captured revision A, not base/pointer"
        );
        assert_eq!(
            saved.derived_snapshot_id.as_deref(),
            Some(revision_key.as_str())
        );
        assert_eq!(
            saved.source_snapshot_hash,
            envelope.snapshot.provenance.snapshot_hash
        );
        assert_eq!(
            saved.source_cutoff,
            envelope.snapshot.provenance.observation_cutoff
        );
        assert_eq!(
            saved.forecast_r,
            artifact.forecast_at_raw_signal(at).unwrap()
        );
        let historical = saved.historical_recalculation.as_ref().unwrap();
        assert_eq!(historical.original_artifact_id, 23);
        assert_eq!(historical.provenance.input_hash, "b".repeat(64));
        assert_ne!(historical.provenance.input_hash, saved.source_snapshot_hash);
        assert_eq!(
            saved.image_key.as_ref().unwrap().derived_snapshot_id,
            revision_key
        );
        let mut unchanged = setup.recommendation.clone();
        unchanged.as_object_mut().unwrap().remove("expectancy");
        assert_eq!(unchanged, before);
        assert_eq!(slot.result, result);
        assert_eq!(serde_json::to_value(&published).unwrap(), published_before);
        let caption = super::super::caption::recommendation_telegram_caption(
            &instrument,
            &setup.raw,
            &setup.recommendation,
        )
        .unwrap();
        assert!(caption.text.contains("📈 Матожидание торговли: +1.84 R"));
        assert!(serde_json::to_vec(&saved).unwrap().len() < MAX_EXPECTANCY_SNAPSHOT_BYTES);
    }

    #[test]
    fn one_captured_revision_applies_availability_per_raw_close_not_old_cutoff_or_commit_clock() {
        let (_, artifact, instrument, setup, slot) = fixture();
        let at = setup.raw.close_time_unix;
        let (mut captured, published) = historical_fixture(&artifact, &slot, at);
        capture_preferred(&mut captured, Ok(Some(published)), &slot);
        for raw in [at - 60, at, at + 60] {
            let mut next = setup.clone();
            next.raw.open_time_unix = raw - 60;
            next.raw.close_time_unix = raw;
            next.recommendation["rawSignalAt"] = json!(raw);
            next.recommendation["recommendedEntryAt"] = json!(raw + 180);
            assert!(
                !attach(
                    &slot,
                    &instrument,
                    &mut next,
                    captured.artifact.as_ref(),
                    captured.artifact_id
                )
                .unwrap()
            );
            let saved: AdaptiveExpectancySnapshot =
                serde_json::from_value(next.recommendation["expectancy"].clone()).unwrap();
            assert!(
                saved.source_cutoff < raw,
                "old cutoff alone does not establish revision availability"
            );
            assert!(saved.win_rate_pct.as_ref().is_some());
            if raw < at {
                assert_eq!(saved.artifact_id, Some(23));
                assert!(saved.historical_recalculation.is_none());
                assert!(saved.forecast_r.as_ref().is_none());
                assert!(saved.image_key.is_none());
            } else {
                assert_eq!(saved.artifact_id, Some(24));
                assert!(saved.historical_recalculation.is_some());
                assert!(saved.forecast_r.as_ref().is_some());
                assert!(saved.image_key.is_some());
            }
        }
    }

    #[test]
    fn preferred_revision_changes_never_rewrite_materialized_missing_base_or_revision_snapshots() {
        let (_, artifact, instrument, setup, slot) = fixture();
        let at = setup.raw.close_time_unix;
        let (mut captured_a, published_a) = historical_fixture(&artifact, &slot, at);
        capture_preferred(&mut captured_a, Ok(Some(published_a)), &slot);
        let (mut captured_b, mut published_b) = historical_fixture(&artifact, &slot, at);
        published_b.provenance["inputHash"] = json!("d".repeat(64));
        published_b.revision_key = "d".repeat(64);
        published_b.artifact = record(artifact.clone(), &slot, 25, Some("d".repeat(64)));
        capture_preferred(&mut captured_b, Ok(Some(published_b)), &slot);
        assert!(!captured_b.invalid_evidence);
        for first in [None, captured_a.artifact.as_ref()] {
            let mut next = setup.clone();
            attach(&slot, &instrument, &mut next, first, first.map(|_| 23)).unwrap();
            let frozen = serde_json::to_vec(&next.recommendation).unwrap();
            attach(
                &slot,
                &instrument,
                &mut next,
                captured_b.artifact.as_ref(),
                captured_b.artifact_id,
            )
            .unwrap();
            assert_eq!(serde_json::to_vec(&next.recommendation).unwrap(), frozen);
        }
        let (captured_base, _) = historical_fixture(&artifact, &slot, at);
        let mut next = setup;
        attach(
            &slot,
            &instrument,
            &mut next,
            captured_base.artifact.as_ref(),
            captured_base.artifact_id,
        )
        .unwrap();
        let frozen = serde_json::to_vec(&next.recommendation).unwrap();
        attach(
            &slot,
            &instrument,
            &mut next,
            captured_b.artifact.as_ref(),
            captured_b.artifact_id,
        )
        .unwrap();
        assert_eq!(serde_json::to_vec(&next.recommendation).unwrap(), frozen);
    }

    #[test]
    fn invalid_or_unreadable_preferred_revision_keeps_original_aggregate_evidence() {
        let (_, artifact, instrument, setup, slot) = fixture();
        let at = setup.raw.close_time_unix;
        for bad in 0..13 {
            let (mut captured, mut published) = historical_fixture(&artifact, &slot, at);
            match bad {
                0 => published.original_artifact_id += 1,
                1 => published.artifact.identity.generation_id += 1,
                2 => published.artifact.identity.owner_id = "another-owner".into(),
                3 => published.artifact.identity.tp_pct += 1.0,
                4 => published.revision_key = "e".repeat(64),
                5 => {
                    published.provenance["readToUnix"] =
                        json!(artifact.source.provenance.observation_cutoff + 60)
                }
                6 => published.provenance["recalculatedAtUnix"] = json!(at + 1),
                7 => {
                    published.artifact.numerical_snapshot["source"]["provenance"]["snapshotHash"] =
                        json!("another-input")
                }
                8 => {
                    published.artifact.numerical_snapshot["selectedCell"]["value"]["tpCount"] =
                        json!(999)
                }
                9 => published.artifact.numerical_snapshot["matrixMeanR"]["value"] = json!(99),
                10 => published.artifact.numerical_snapshot = json!({"corrupt":true}),
                11 => published.artifact.identity.historical_input_hash = Some("f".repeat(64)),
                _ => {
                    published.artifact.numerical_snapshot["daily"]["value"][0]["meanR"] = json!(99)
                }
            }
            capture_preferred(&mut captured, Ok(Some(published)), &slot);
            assert!(
                captured.invalid_evidence,
                "bad preferred evidence case {bad}"
            );
            assert!(captured.artifact.as_ref().unwrap().preferred.is_none());
            let mut next = setup.clone();
            assert!(
                !attach(
                    &slot,
                    &instrument,
                    &mut next,
                    captured.artifact.as_ref(),
                    captured.artifact_id
                )
                .unwrap()
            );
            assert_eq!(next.recommendation["expectancy"]["artifactId"], 23);
            assert_eq!(
                next.recommendation["expectancy"]["winRatePct"]["status"],
                "available"
            );
            assert_eq!(
                next.recommendation["expectancy"]["forecastR"]["status"],
                "unavailable"
            );
        }
        let (mut captured, _) = historical_fixture(&artifact, &slot, at);
        capture_preferred(
            &mut captured,
            Err(setups_db::DbError::Json("optional lookup failure".into())),
            &slot,
        );
        assert!(captured.invalid_evidence);
        assert!(captured.artifact.is_some());
        assert_eq!(captured.artifact_id, Some(23));
    }

    #[test]
    fn historical_snapshot_rejects_future_availability_and_invalid_actual_provenance() {
        let (envelope, artifact, instrument, mut setup, slot) = fixture();
        let at = setup.raw.close_time_unix;
        let (mut captured, published) = historical_fixture(&artifact, &slot, at);
        capture_preferred(&mut captured, Ok(Some(published)), &slot);
        attach(
            &slot,
            &instrument,
            &mut setup,
            captured.artifact.as_ref(),
            captured.artifact_id,
        )
        .unwrap();
        let saved: AdaptiveExpectancySnapshot =
            serde_json::from_value(setup.recommendation["expectancy"].clone()).unwrap();
        for bad in 0..4 {
            let mut tampered = saved.clone();
            match bad {
                0 => {
                    tampered
                        .historical_recalculation
                        .as_mut()
                        .unwrap()
                        .available_from_unix = at + 1
                }
                1 => {
                    tampered
                        .historical_recalculation
                        .as_mut()
                        .unwrap()
                        .provenance
                        .input_hash = "other".into()
                }
                2 => {
                    tampered
                        .historical_recalculation
                        .as_mut()
                        .unwrap()
                        .provenance
                        .read_to_unix = saved.source_cutoff + 60
                }
                _ => tampered.artifact_id = Some(23),
            }
            assert!(tampered.validate_for(&envelope, at).is_err());
        }
        let native = freeze(&envelope, at, Some(&artifact)).unwrap();
        let old_wire = serde_json::to_value(&native).unwrap();
        assert!(old_wire.get("historicalRecalculation").is_none());
        let restored: AdaptiveExpectancySnapshot = serde_json::from_value(old_wire).unwrap();
        assert_eq!(
            serde_json::to_vec(&native).unwrap(),
            serde_json::to_vec(&restored).unwrap()
        );
    }

    #[tokio::test(flavor="multi_thread",worker_threads=2)]
    async fn postgres_lookup_only_failure_still_commits_both_paths_but_real_cas_failure_is_not_adopted()
     {
        use futures::FutureExt;
        use sqlx::Connection;
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        assert!(options.get_database().unwrap_or("").ends_with("_test"));
        let name = format!("adaptive_optional_lookup_{}_test", std::process::id());
        let mut admin = sqlx::PgConnection::connect_with(&options).await.unwrap();
        sqlx::query(&format!("create database {name}"))
            .execute(&mut admin)
            .await
            .unwrap();
        let options = options.database(&name);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(3)
            .connect_with(options.clone())
            .await
            .unwrap();
        let outcome=std::panic::AssertUnwindSafe(async {
            let baseline=include_str!("../../../../db/migrations/0010_baseline.sql").lines()
                .filter(|line|!line.starts_with('\\') && !line.starts_with("SET transaction_timeout")).collect::<Vec<_>>().join("\n");
            let mut connection=pool.acquire().await.unwrap();
            sqlx::raw_sql(&baseline).execute(&mut *connection).await.unwrap();
            sqlx::raw_sql("set search_path=public; create table kysely_migration(name varchar(255) primary key,timestamp varchar(255) not null); insert into kysely_migration values('0010_baseline.sql','fixture');")
                .execute(&mut *connection).await.unwrap();drop(connection);
            setups_db::migrate::ensure_migrations(&pool).await.unwrap();
            continuous::configure(&pool,"admin","price_volume_spike",&json!({"adaptiveEnabled":true}),&[0.0]).await.unwrap();
            continuous::profiles::set_permission(&pool,"admin","price_volume_spike",true).await.unwrap();
            continuous::start(&pool,"admin","price_volume_spike").await.unwrap();
            setups_db::settings_set(&pool,"live",&json!({"enabled":true})).await.unwrap();
            setups_db::settings_set(&pool,"notifications",&json!({"maxAgeSeconds":86400})).await.unwrap();
            let (_,_,instrument,mut base,mut slot)=fixture();
            slot.slot_id=sqlx::query_scalar("select min(id) from continuous_slots").fetch_one(&pool).await.unwrap();
            slot.spec["algorithmVersion"]=json!(base.raw.algorithm_version);
            slot.generation_id=sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,phase,spec,result,accepted,execution_started_at,observation_cutoff) values('admin','price_volume_spike',$1,1,1,'completed','completed',$2,$3,true,now(),$4) returning id")
                .bind(slot.slot_id).bind(&slot.spec).bind(&slot.result).bind(base.recommendation["provenance"]["observationCutoff"].as_i64().unwrap())
                .fetch_one(&pool).await.unwrap();
            slot.study_id=sqlx::query_scalar("insert into optimization_studies(algorithm_id,status,spec,progress,result,owner_id,origin,continuous_generation_id) values('price_volume_spike','completed',$1,'{}',$2,'admin','continuous',$3) returning id")
                .bind(&slot.spec).bind(&slot.result).bind(slot.generation_id).fetch_one(&pool).await.unwrap();
            sqlx::query("update continuous_generations set study_id=$2 where id=$1").bind(slot.generation_id).bind(slot.study_id).execute(&pool).await.unwrap();
            sqlx::query("update continuous_slots set active_generation_id=$2 where id=$1").bind(slot.slot_id).bind(slot.generation_id).execute(&pool).await.unwrap();
            sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,accepted_generation_id) select id,owner_id,algorithm_id,min_setups_per_day,$2 from continuous_slots where id=$1")
                .bind(slot.slot_id).bind(slot.generation_id).execute(&pool).await.unwrap();
            let at=chrono::Utc::now().timestamp().div_euclid(60)*60;
            base.raw.open_time_unix=at-60;base.raw.close_time_unix=at;
            base.recommendation["rawSignalAt"]=json!(at);base.recommendation["recommendedEntryAt"]=json!(at+180);
            base.recommendation["generationId"]=json!(slot.generation_id);base.recommendation["studyId"]=json!(slot.study_id);
            base.recommendation["slotId"]=json!(slot.slot_id);
            let fence=AdaptiveFence {owner_id:slot.owner_id.clone(),algorithm_id:slot.algorithm_id.clone(),slot_id:slot.slot_id,
                generation_id:slot.generation_id,config_revision:slot.config_revision};
            let checkpoint=|next|AdaptiveCheckpoint {generation_id:slot.generation_id,next_open_unix:next,
                last_raw_open_unix:Some(next-60),last_raw_cluster_time:Some(next)};
            // Fault only the OPTIONAL SELECT. All authoritative tables, FKs and
            // the original CAS/outbox transaction remain real and healthy.
            sqlx::query("alter table study_expectancy_artifacts rename to fixture_hidden_expectancy_artifacts").execute(&pool).await.unwrap();
            let pg=super::super::store::PgAdaptiveStore {pool:&pool,slot:&slot};
            let mut first=vec![base.clone()];let first_checkpoint=checkpoint(at);
            assert_eq!(pg.commit_page(&fence,&instrument,None,&first_checkpoint,&mut first).await.unwrap().unwrap().len(),1);
            assert!(first[0].recommendation["expectancy"]["tpCount"].is_null());
            assert_eq!(first[0].recommendation["expectancy"]["forecastR"]["status"],"unavailable");
            // Exercise the batched entry point too, not a separate fake commit.
            let mut stream=crate::adaptive::state::tests::fixture();
            stream.runtime.install(&stream.epoch,std::slice::from_ref(&stream.spec)).unwrap();
            let mut prepared=stream.runtime.prepare(&stream.epoch,&stream.instrument,&[],stream.frontier,true).unwrap().pop().unwrap();
            let mut second=base.clone();second.raw.open_time_unix+=60;second.raw.close_time_unix+=60;
            second.recommendation["rawSignalAt"]=json!(at+60);second.recommendation["recommendedEntryAt"]=json!(at+240);
            let second_checkpoint=checkpoint(at+60);
            prepared.fence=fence.clone();prepared.expected=Some(first_checkpoint);prepared.checkpoint=second_checkpoint.clone();prepared.setups=vec![second];
            let mut scans=vec![super::super::batch::Scan {epoch:stream.epoch.clone(),instrument:instrument.clone(),slot:Arc::new(slot.clone()),prepared}];
            use super::super::batch::BatchStore;
            assert_eq!(super::super::batch::PgBatchStore {pool:&pool}.attempt(&slot,&mut scans,&[0]).await.unwrap(),vec![true]);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&pool).await.unwrap(),2);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_notification_outbox").fetch_one(&pool).await.unwrap(),2);
            let key=instrument_key(&instrument);
            assert_eq!(super::super::store::load_checkpoint(&pool,slot.slot_id,&instrument).await.unwrap(),Some(second_checkpoint.clone()));
            let payload:Value=sqlx::query_scalar("select payload from adaptive_notification_outbox order by id limit 1").fetch_one(&pool).await.unwrap();
            assert_eq!(payload["recommendation"]["expectancy"]["forecastR"]["status"],"unavailable");
            // A real authoritative SQL failure must remain an error after
            // bounded recovery, with no successor/RAM adoption or partial rows.
            sqlx::raw_sql("create function fixture_reject_setup() returns trigger language plpgsql as $$ begin raise exception 'fixture_authoritative_cas_failure'; end $$; create trigger fixture_reject_setup before insert on live_setups for each row execute function fixture_reject_setup();")
                .execute(&pool).await.unwrap();
            let mut failed=base;failed.raw.open_time_unix+=120;failed.raw.close_time_unix+=120;
            failed.recommendation["rawSignalAt"]=json!(at+120);failed.recommendation["recommendedEntryAt"]=json!(at+300);
            let mut prepared=stream.runtime.prepare(&stream.epoch,&stream.instrument,&[],stream.frontier,true).unwrap().pop().unwrap();
            prepared.fence=fence;prepared.expected=Some(second_checkpoint.clone());prepared.checkpoint=checkpoint(at+120);prepared.setups=vec![failed];
            assert!(super::super::store::persist(&pg,&instrument,&mut prepared).await.is_err());
            assert!(stream.runtime.cached_checkpoint(&stream.epoch,&stream.spec.key()).unwrap().is_none());
            let durable:Value=sqlx::query_scalar("select state from adaptive_live_checkpoints where slot_id=$1 and instrument_key=$2")
                .bind(slot.slot_id).bind(key).fetch_one(&pool).await.unwrap();
            assert_eq!(durable,serde_json::to_value(&second_checkpoint).unwrap());
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&pool).await.unwrap(),2);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_notification_outbox").fetch_one(&pool).await.unwrap(),2);
            // Restore optional storage, then exercise the real v3 committed-ID
            // lookup. A missing/wrong pointer must not pick any available v3
            // row or silently substitute the coexisting legacy artifact.
            sqlx::query("alter table fixture_hidden_expectancy_artifacts rename to study_expectancy_artifacts").execute(&pool).await.unwrap();
            let (_, model, _, mut next, mut model_slot) = probability_fixture();
            model_slot.slot_id=slot.slot_id;model_slot.generation_id=slot.generation_id;model_slot.study_id=slot.study_id;
            next.recommendation["generationId"]=json!(slot.generation_id);next.recommendation["studyId"]=json!(slot.study_id);next.recommendation["slotId"]=json!(slot.slot_id);
            let (_,legacy,_,_,_)=fixture();
            let mut ids=Vec::with_capacity(2);
            for mut artifact in [legacy,model] {
                artifact.source.study_id=slot.study_id.to_string();artifact.source.generation_id=Some(slot.generation_id.to_string());artifact.source.profile_id=Some(slot.slot_id.to_string());
                let row=record(artifact,&model_slot,1,None);
                let id:i64=sqlx::query_scalar("insert into study_expectancy_artifacts(artifact_key,owner_id,source_generation_id,source_study_id,source_slot_id,calculation_version,tp_pct,sl_pct,identity,numerical_snapshot) values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) returning id")
                    .bind(&row.key).bind(&row.identity.owner_id).bind(row.identity.generation_id).bind(row.identity.study_id).bind(row.identity.slot_id).bind(&row.identity.calculation_version).bind(row.identity.tp_pct).bind(row.identity.sl_pct)
                    .bind(serde_json::to_value(&row.identity).unwrap()).bind(row.numerical_snapshot).fetch_one(&pool).await.unwrap();
                ids.push(id);
            }
            let missing=load(&pool,&model_slot).await;
            assert!(missing.artifact.is_none() && !missing.invalid_evidence);
            sqlx::query("update continuous_generations set expectancy_artifact_id=$2 where id=$1").bind(slot.generation_id).bind(ids[0]).execute(&pool).await.unwrap();
            let wrong=load(&pool,&model_slot).await;
            assert!(wrong.artifact.is_none() && wrong.invalid_evidence);
            sqlx::query("update continuous_generations set expectancy_artifact_id=$2 where id=$1").bind(slot.generation_id).bind(ids[1]).execute(&pool).await.unwrap();
            let captured=load(&pool,&model_slot).await;
            assert_eq!(captured.artifact_id,Some(ids[1]));assert!(!captured.invalid_evidence);
            assert!(!attach(&model_slot,&instrument,&mut next,captured.artifact.as_ref(),captured.artifact_id).unwrap());
            assert_eq!(next.recommendation["expectancy"]["calculationVersion"],3);
            assert_eq!(next.recommendation["expectancy"]["forecastR"]["status"],"available");
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&pool).await.unwrap(),2);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_notification_outbox").fetch_one(&pool).await.unwrap(),2);

            // Four borrowed futures share ONE task, exactly like commit wave4.
            // Three sibling operations retain the data lane's original three
            // connections; only polling those siblings can release them.
            // Let SQLx open the three connections in the background, outside
            // the deliberately short acquire budget for the starvation probe.
            let probe = sqlx::postgres::PgPoolOptions::new()
                .max_connections(3).min_connections(3)
                .idle_timeout(None).max_lifetime(None)
                .acquire_timeout(std::time::Duration::from_millis(150))
                .connect_lazy_with(options);
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                while probe.num_idle() < 3 {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }).await.expect("pool3/join4 probe connections did not warm up");
            for old_nested_wait in [true,false] {
                let pool = &probe;
                let a=pool.acquire().await.unwrap();let b=pool.acquire().await.unwrap();let c=pool.acquire().await.unwrap();
                let release=|connection:sqlx::pool::PoolConnection<sqlx::Postgres>|async move {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;drop(connection);
                };
                let lookup=async {
                    if old_nested_wait {
                        let captured=tokio::task::block_in_place(||tokio::runtime::Handle::current().block_on(load(pool,&model_slot)));
                        // The deliberately broken OLD branch can consume the
                        // joined task's wake while blocked. Restore a fresh
                        // wake so the diagnostic itself has bounded cleanup.
                        tokio::task::yield_now().await;
                        captured
                    }else{load(pool,&model_slot).await}
                };
                let (_,_,_,joined)=tokio::time::timeout(std::time::Duration::from_secs(2),async {
                    tokio::join!(release(a),release(b),release(c),lookup)
                }).await.expect("bounded pool3/join4 reproduction must release all connections");
                if old_nested_wait {
                    assert!(joined.artifact.is_none() && joined.retryable_failure,"old nested wait reproduces pool starvation, not absent source");
                }else{
                    assert_eq!(joined.artifact_id,Some(ids[1]));assert!(!joined.invalid_evidence && !joined.retryable_failure);
                    let mut setup=next.clone();setup.recommendation.as_object_mut().unwrap().remove("expectancy");
                    assert!(!attach(&model_slot,&instrument,&mut setup,joined.artifact.as_ref(),joined.artifact_id).unwrap());
                    assert!(setup.recommendation["expectancy"]["tpCount"].as_u64().is_some());
                    assert_eq!(setup.recommendation["expectancy"]["forecastR"]["status"],"available");
                }
            }

            probe.close().await;

            // Optional current-PNG corruption must not roll back the actual
            // live CAS/checkpoint. Only this optional field degrades to text.
            sqlx::raw_sql("drop trigger fixture_reject_setup on live_setups; drop function fixture_reject_setup();")
                .execute(&pool).await.unwrap();
            setups_db::telegram::set_config(&pool,0,true,"https://relay.example").await.unwrap();
            setups_db::telegram::routes::sync_channels(&pool, "admin", &json!([{
                "id":"fixture", "name":"Test", "telegramTitle":"Test", "maskedChatId":"***",
                "status":"ready", "isDefault":false
            }])).await.unwrap();
            setups_db::telegram::routes::set_route(&pool, "admin", "price_volume_spike", &["fixture".into()], "immediate", &Default::default()).await.unwrap();
            let identity:String=sqlx::query_scalar("select md5(spec::text||coalesce(result::text,'null')) from optimization_studies where id=$1")
                .bind(slot.study_id).fetch_one(&pool).await.unwrap();
            let recommendation: setups_domain::AdaptiveRecommendationSnapshot=serde_json::from_value(first[0].recommendation.clone()).unwrap();
            let objective=ExpectancyObjective::from_recommendation(&recommendation).unwrap();
            let snapshot=json!({"revision":1,"studyId":slot.study_id,"generationId":slot.generation_id,
                "source":"initial","sourceRevision":null,"observationCutoff":recommendation.provenance.observation_cutoff,
                "tpPct":recommendation.tp_pct,"slPct":recommendation.sl_pct,"objective":objective,"originalSnapshotHash":recommendation.provenance.snapshot_hash});
            sqlx::query("insert into study_current_presentations(study_id,owner_id,source_identity,snapshot,numerical,png,png_sha256) values($1,'admin',$2,$3,'{}',$4,$5)")
                .bind(slot.study_id).bind(identity).bind(snapshot).bind(b"corrupt optional png".as_slice()).bind("0".repeat(64)).execute(&pool).await.unwrap();
            let mut healthy=first[0].clone();healthy.raw.open_time_unix+=180;healthy.raw.close_time_unix+=180;
            healthy.recommendation["rawSignalAt"]=json!(at+180);healthy.recommendation["recommendedEntryAt"]=json!(at+360);
            healthy.recommendation.as_object_mut().unwrap().remove("expectancy");
            let successor=checkpoint(at+180);
            let pg=super::super::store::PgAdaptiveStore {pool:&pool,slot:&slot};
            let mut setups=vec![healthy];
            assert_eq!(pg.commit_page(&AdaptiveFence{owner_id:slot.owner_id.clone(),algorithm_id:slot.algorithm_id.clone(),slot_id:slot.slot_id,generation_id:slot.generation_id,config_revision:slot.config_revision},
                &instrument,Some(&second_checkpoint),&successor,&mut setups).await.unwrap().unwrap().len(),1);
            assert_eq!(super::super::store::load_checkpoint(&pool,slot.slot_id,&instrument).await.unwrap(),Some(successor));
            let pending:Value=sqlx::query_scalar("select payload from telegram_delivery_outbox order by id desc limit 1").fetch_one(&pool).await.unwrap();
            assert_eq!(pending["chartPresentation"],"study_current_v1");
            assert_eq!(pending["studyPresentation"]["status"],"unavailable");
            assert_eq!(pending["studyPresentation"]["reason"],"study_presentation_png_corrupt");
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&pool).await.unwrap(),3);

            // Retire the research slot before assigning its study to a manual copy.
            sqlx::query("update continuous_slots set active_generation_id=null where id=$1").bind(slot.slot_id).execute(&pool).await.unwrap();
            sqlx::query("with replacement as (insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,spec,accepted,execution_started_at,observation_cutoff)
                select owner_id,algorithm_id,slot_id,config_revision,2,'completed',spec,true,now(),observation_cutoff from continuous_generations where id=$1 returning id,slot_id)
                update adaptive_profiles p set accepted_generation_id=r.id from replacement r where p.id=r.slot_id").bind(slot.generation_id).execute(&pool).await.unwrap();
            let mut copy = model_slot.clone();
            copy.spec["algorithmVersion"]=json!(next.raw.algorithm_version);
            copy.manual = true;
            copy.slot_id = sqlx::query_scalar("insert into continuous_slots(owner_id,algorithm_id,min_setups_per_day,kind)
                values('admin','price_volume_spike',1,'manual_profile') returning id").fetch_one(&pool).await.unwrap();
            copy.generation_id = sqlx::query_scalar("insert into continuous_generations(owner_id,algorithm_id,slot_id,config_revision,lease_token,status,spec,result,execution_started_at,observation_cutoff,accepted,kind)
                values('admin','price_volume_spike',$1,1,1,'completed',$2,$3,now(),$4,true,'manual_profile') returning id")
                .bind(copy.slot_id).bind(&copy.spec).bind(&copy.result).bind(next.recommendation["provenance"]["observationCutoff"].as_i64().unwrap()).fetch_one(&pool).await.unwrap();
            sqlx::query("insert into adaptive_profiles(id,owner_id,algorithm_id,min_setups_per_day,accepted_generation_id,kind,source_study_id,desired_running)
                values($1,'admin','price_volume_spike',1,$2,'manual',$3,true)")
                .bind(copy.slot_id).bind(copy.generation_id).bind(copy.study_id).execute(&pool).await.unwrap();
            sqlx::query("update continuous_slots set active_generation_id=$2 where id=$1").bind(copy.slot_id).bind(copy.generation_id).execute(&pool).await.unwrap();
            let mut wrong = copy.clone();
            wrong.study_id += 1;
            assert!(load(&pool,&wrong).await.artifact.is_none());
            let mut signal = next.clone();
            signal.recommendation.as_object_mut().unwrap().remove("expectancy");
            signal.recommendation["slotId"]=json!(copy.slot_id);
            signal.recommendation["generationId"]=json!(copy.generation_id);
            let proof = load(&pool,&copy).await;
            assert_eq!(proof.artifact_id,Some(ids[1]));
            assert!(!attach(&copy,&instrument,&mut signal,proof.artifact.as_ref(),proof.artifact_id).unwrap());
            let saved = &signal.recommendation["expectancy"];
            assert_eq!(saved["forecastR"],next.recommendation["expectancy"]["forecastR"]);
            assert_eq!(saved["generationId"],copy.generation_id);
            assert_eq!(saved["slotId"],copy.slot_id);
            let mut state = checkpoint(signal.raw.close_time_unix);
            state.generation_id = copy.generation_id;
            let pg = super::super::store::PgAdaptiveStore {pool:&pool,slot:&copy};
            let fence = AdaptiveFence {generation_id:copy.generation_id,slot_id:copy.slot_id,config_revision:copy.config_revision,
                owner_id:copy.owner_id.clone(),algorithm_id:copy.algorithm_id.clone()};
            assert_eq!(pg.commit_page(&fence,&instrument,None,&state,&mut [signal]).await.unwrap().unwrap().len(),1);
            let pinned:i64=sqlx::query_scalar("select expectancy_artifact_id from live_setups where adaptive_generation_id=$1")
                .bind(copy.generation_id).fetch_one(&pool).await.unwrap();
            assert_eq!(pinned,ids[1]);
        }).catch_unwind().await;
        pool.close().await;
        sqlx::query(&format!("drop database {name} with (force)"))
            .execute(&mut admin)
            .await
            .unwrap();
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }
}
