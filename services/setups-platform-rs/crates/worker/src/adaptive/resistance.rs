//! Native adaptive preparation seam. No legacy detector params, research
//! state reuse, activation or market-data writer. A request owns one bounded
//! page/full checkpoint and drops it after commit/reconciliation/error.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use setups_analytics::CausalCluster;
use setups_db::continuous::outbox::resistance as carrier;
use setups_db::{
    continuous::{
        self, ActiveAdaptiveSlot,
        live::{self, resistance as store},
    },
    resistance_live as state,
};
use setups_detector::{ResistanceBootstrap, ResistanceDetectorIdentity, ResistanceShortDetector};
use setups_domain::{
    AdaptiveRecommendationSnapshot, RecommendationDirection, RecommendationProvenance, SearchBlend,
    SearchForecast,
    resistance::{
        RESISTANCE_DEPENDENCIES, RESISTANCE_SHORT_ALGORITHM_ID as ALGORITHM,
        RESISTANCE_SHORT_ALGORITHM_VERSION as VERSION,
    },
};
use setups_mdclient::{TailReadGuardQuery, TailReadGuardStatus, TailReadToken};
use setups_optimizer::{ResistanceWinnerAnalysis, StudyInstrument, TrendMode};
use setups_replay::{
    CancelToken, OhlcSource, ResistanceReplayCheckpoint, ResistanceReplayCursor,
    ResistanceReplayLimits, ResistanceReplayOptions, ResistanceReplayStop,
};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use std::{collections::BTreeSet, time::Duration};

mod source;
pub use source::{MarketSource, Observation, VerifiedSource};
pub mod catalog_waiting;
pub mod stopped_resume;
pub mod stopped_source;
pub mod referenced;

#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    Cancelled,
    SourceChanged,
    SourceUnknown,
    SourceTimeout,
    ResourceLimit,
    Database(setups_db::DbError),
    Sqlx(sqlx::Error),
    State(state::Error),
    Detector(setups_detector::ResistanceDetectorError),
    Replay(setups_replay::ResistanceReplayError),
    Market(setups_mdclient::MdClientError),
    Carrier(carrier::Error),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "native adaptive resistance: {self:?}")
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(e) => Some(e),
            Self::Sqlx(e) => Some(e),
            Self::State(e) => Some(e),
            Self::Detector(e) => Some(e),
            Self::Replay(e) => Some(e),
            Self::Market(e) => Some(e),
            Self::Carrier(e) => Some(e),
            _ => None,
        }
    }
}
macro_rules! from {
    ($kind:ty,$variant:ident) => {
        impl From<$kind> for Error {
            fn from(e: $kind) -> Self {
                Self::$variant(e)
            }
        }
    };
}
from!(setups_db::DbError, Database);
from!(sqlx::Error, Sqlx);
from!(state::Error, State);
from!(setups_detector::ResistanceDetectorError, Detector);
from!(setups_replay::ResistanceReplayError, Replay);
from!(setups_mdclient::MdClientError, Market);
from!(carrier::Error, Carrier);
fn cancelled(cancel: Option<&CancelToken>) -> Result<(), Error> {
    if cancel.is_some_and(CancelToken::is_cancelled) {
        Err(Error::Cancelled)
    } else {
        Ok(())
    }
}
fn digest<T: Serialize>(v: &T) -> Result<String, Error> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(v).map_err(|_| Error::Invalid("identity_json"))?)
    ))
}
fn key(v: &StudyInstrument) -> String {
    format!("{}/{}/{}", v.exchange, v.category, v.symbol)
}
fn md_token(v: &store::ReadToken) -> TailReadToken {
    TailReadToken {
        epoch: v.epoch.clone(),
        revision: v.revision.clone(),
    }
}
fn stored_token(v: TailReadToken) -> store::ReadToken {
    store::ReadToken {
        epoch: v.epoch,
        revision: v.revision,
    }
}

/// Concrete handoff DTO. Research stores the immutable result; this reference
/// does not carry a research lease/config fence into the independent live lane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CandidateRef {
    pub format: String,
    pub owner_id: String,
    pub profile_id: i64,
    pub generation_id: i64,
    pub study_id: i64,
    pub study_hash: String,
    pub input_hash: String,
    pub snapshot_hash: String,
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LiveOrigin {
    version: u16,
    captured_at: String,
    seed: u64,
}
pub struct Profile {
    pub candidate: CandidateRef,
    pub slot: ActiveAdaptiveSlot,
    pub params: setups_domain::ResistanceShortParams,
    pub instruments: Vec<StudyInstrument>,
    pub recommendation: Value,
    pub cluster_gap_seconds: Option<i64>,
}
impl Profile {
    pub fn parse(slot: ActiveAdaptiveSlot) -> Result<Self, Error> {
        if slot.algorithm_id != ALGORITHM
            || slot.direction != "short"
            || slot.owner_id.is_empty()
            || slot.slot_id <= 0
            || slot.generation_id <= 0
            || slot.study_id <= 0
            || slot.config_revision <= 0
            || slot.external_name.trim().is_empty()
            || slot.external_name.len() > 480
            || slot.external_name.chars().count() > 120
            || slot.external_name.chars().any(char::is_control)
            || serde_json::to_vec(&slot.result)
                .map_err(|_| Error::Invalid("result_json"))?
                .len()
                > 8 * 1024 * 1024
            || slot.result["format"] != "resistance-continuous-v1"
        {
            return Err(Error::Invalid("accepted_profile"));
        }
        let origin: LiveOrigin = serde_json::from_value(slot.result["liveOrigin"].clone())
            .map_err(|_| Error::Invalid("live_origin_unavailable"))?;
        if origin.version != 1
            || origin.captured_at.len() > 64
            || chrono::DateTime::parse_from_rfc3339(&origin.captured_at).is_err()
            || slot.spec["seed"].as_u64() != Some(origin.seed)
        {
            return Err(Error::Invalid("live_origin_binding"));
        }
        let analysis: ResistanceWinnerAnalysis =
            serde_json::from_value(slot.result["analytics"].clone())
                .map_err(|_| Error::Invalid("native_analysis"))?;
        let historical = &analysis.origin;
        let winner = &analysis.winner;
        let selected = winner
            .recommendation
            .ok_or(Error::Invalid("selected_cell_missing"))?;
        let instruments: Vec<StudyInstrument> =
            serde_json::from_value(slot.spec["instruments"].clone())
                .map_err(|_| Error::Invalid("universe"))?;
        let scope: BTreeSet<_> = instruments.iter().map(key).collect();
        if !analysis.gate_passed
            || historical.version != 1
            || historical.algorithm_id != ALGORITHM
            || historical.algorithm_version != VERSION
            || historical.study_hash.len() != 64
            || historical.input_hash.len() != 64
            || historical.dependency_hash != digest(&RESISTANCE_DEPENDENCIES)?
            || slot.result["studyHash"] != historical.study_hash
            || slot.result["inputHash"] != historical.input_hash
            || historical.params != winner.trial.params
            || historical.research.analytics != winner.trial.analytics
            || historical.candidate_id != winner.trial.candidate_id
            || historical.research_hash != winner.research_hash
            || historical.profile.profile_id != slot.slot_id.to_string()
            || historical.profile.min_setups_per_day != slot.min_setups_per_day
            || slot.spec["algorithmId"] != ALGORITHM
            || slot.spec["algorithmVersion"] != VERSION
            || slot.spec["fromUnix"].as_i64() != Some(historical.options.from_unix)
            || slot.spec["toUnix"].as_i64() != Some(historical.options.to_unix)
            || historical.objective.observation_cutoff.is_none()
            || historical.research.setup_maturity != 0.0
            || instruments.is_empty()
            || instruments.len() > 1000
            || scope.len() != instruments.len()
            || instruments.iter().any(|v| {
                [&v.exchange, &v.category, &v.symbol].iter().any(|v| {
                    v.is_empty()
                        || v.len() > 128
                        || v.contains('/')
                        || v.chars().any(char::is_control)
                })
            })
            || ![
                selected.raw_r,
                selected.mean_r,
                selected.robust_score,
                selected.tp_pct,
                selected.sl_pct,
                winner.objective_score,
            ]
            .iter()
            .all(|n| n.is_finite())
            || !(0.0 < selected.tp_pct
                && selected.tp_pct <= 100.0
                && 0.0 < selected.sl_pct
                && selected.sl_pct <= 100.0)
            || winner.mean_score != Some(selected.mean_r)
        {
            return Err(Error::Invalid("native_scientific_binding"));
        }
        historical
            .params
            .validate()
            .map_err(|_| Error::Invalid("native_params"))?;
        let analytics = &winner.trial.analytics;
        if !(0..=43200).contains(&analytics.time_shift_minutes)
            || analytics
                .price_change_pct
                .is_some_and(|v| !v.is_finite() || !(-100.0..=1000.0).contains(&v))
            || (analytics.cluster_enabled && !(1..=10080).contains(&analytics.cluster_gap_minutes))
        {
            return Err(Error::Invalid("analytics"));
        }
        let forecast = if historical.objective.trend_mode == TrendMode::Mean {
            None
        } else {
            let bend_days = match historical.objective.forecast {
                Some(setups_domain::forecast::ForecastRecipe::DecayedProbability { .. }) => {
                    setups_domain::trend::TrendBendDays::Linear
                }
                Some(setups_domain::forecast::ForecastRecipe::Trend { bend_days, .. }) => bend_days,
                None => historical.objective.trend_bend_days,
                _ => return Err(Error::Invalid("forecast_recipe")),
            };
            let cell_r = selected.forecast_r.ok_or(Error::Invalid("forecast_cell"))?;
            let matrix_r = selected
                .forecast_matrix_r
                .ok_or(Error::Invalid("forecast_matrix"))?;
            let blend = if historical.objective.trend_mode == TrendMode::Blend {
                Some(SearchBlend {
                    lambda: historical.objective.trend_blend_lambda,
                    cell_r: selected.blend_r.ok_or(Error::Invalid("blend_cell"))?,
                    matrix_r: selected
                        .blend_matrix_r
                        .ok_or(Error::Invalid("blend_matrix"))?,
                })
            } else {
                None
            };
            if !cell_r.is_finite()
                || !matrix_r.is_finite()
                || blend.is_some_and(|v| !v.cell_r.is_finite() || !v.matrix_r.is_finite())
            {
                return Err(Error::Invalid("forward_metric"));
            }
            Some(SearchForecast {
                bend_days,
                cell_r,
                matrix_r,
                blend,
            })
        };
        let snapshot = AdaptiveRecommendationSnapshot {
            direction: RecommendationDirection::Short,
            tp_pct: selected.tp_pct,
            sl_pct: selected.sl_pct,
            raw_r: selected.raw_r,
            mean_r: selected.mean_r,
            robust_score: selected.robust_score,
            time_shift_minutes: analytics.time_shift_minutes,
            price_change_pct: analytics.price_change_pct,
            cluster_enabled: analytics.cluster_enabled,
            cluster_gap_minutes: analytics
                .cluster_enabled
                .then_some(analytics.cluster_gap_minutes),
            search_forecast: forecast,
            forecast: historical.objective.forecast,
            provenance: RecommendationProvenance {
                algorithm_id: ALGORITHM.into(),
                algorithm_version: VERSION.into(),
                optimizer_version: "resistance-native-v1".into(),
                seed: origin.seed,
                snapshot_hash: historical.input_hash.clone(),
                captured_at: origin.captured_at,
                from_unix: historical.options.from_unix,
                to_unix: historical.options.to_unix,
                observation_cutoff: historical.objective.observation_cutoff.unwrap(),
            },
        };
        let mut recommendation =
            serde_json::to_value(snapshot).map_err(|_| Error::Invalid("recommendation"))?;
        for (k, v) in [
            ("params", json!(historical.params)),
            ("ownerId", json!(slot.owner_id)),
            ("slotId", json!(slot.slot_id)),
            ("generationId", json!(slot.generation_id)),
            ("studyId", json!(slot.study_id)),
            ("externalName", json!(slot.external_name)),
        ] {
            recommendation[k] = v;
        }
        let candidate = CandidateRef {
            format: "resistance-adaptive-candidate-v1".into(),
            owner_id: slot.owner_id.clone(),
            profile_id: slot.slot_id,
            generation_id: slot.generation_id,
            study_id: slot.study_id,
            study_hash: historical.study_hash.clone(),
            input_hash: historical.input_hash.clone(),
            snapshot_hash: digest(&(&slot.spec, &slot.result))?,
        };
        Ok(Self {
            candidate,
            params: historical.params.clone(),
            instruments,
            recommendation,
            cluster_gap_seconds: analytics
                .cluster_enabled
                .then_some(analytics.cluster_gap_minutes * 60),
            slot,
        })
    }
    fn initialization(&self) -> Result<live::LiveInitialization, Error> {
        let init = self
            .slot
            .live_initialization
            .as_ref()
            .ok_or(Error::Invalid("live_initialization_unavailable"))?;
        if init.version != 1
            || init.anchor_close_unix < 0
            || init.anchor_close_unix % 60 != 0
            || init.detector_from_open_unix < 0
            || init.detector_from_open_unix % 60 != 0
            || init.detector_from_open_unix > init.anchor_close_unix
            || init.anchor_close_unix.checked_add(60) != Some(init.emit_from_close_unix)
        {
            return Err(Error::Invalid("live_initialization"));
        }
        Ok(init.clone())
    }
}

pub struct Run {
    profile: Profile,
    initialization: live::LiveInitialization,
    instrument: carrier::Instrument,
    instrument_id: i64,
    identity: ResistanceDetectorIdentity,
    bootstrap: ResistanceBootstrap,
    checkpoint: Vec<u8>,
    previous: Option<store::Progress>,
    read_token: TailReadToken,
    cursor: i64,
    restored_readiness: Option<setups_replay::ResistanceReplayReadiness>,
}
impl Run {
    pub async fn new<S: VerifiedSource>(
        profile: Profile,
        instrument: carrier::Instrument,
        instrument_id: i64,
        source: &S,
        observation_cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<Self, Error> {
        cancelled(cancel)?;
        let initialization = profile.initialization()?;
        if observation_cutoff < 60
            || observation_cutoff % 60 != 0
            || observation_cutoff < initialization.anchor_close_unix
            || !profile.instruments.iter().any(|v| {
                v.exchange == instrument.exchange
                    && v.category == instrument.category
                    && v.symbol == instrument.symbol
            })
            || !(1..=i64::from(i32::MAX)).contains(&instrument_id)
        {
            return Err(Error::Invalid("admission"));
        }
        let seen = source::observe(
            source,
            &TailReadGuardQuery {
                instrument_id,
                from_unix: 0,
                to_unix: 0,
                previous: None,
            },
            observation_cutoff,
            cancel,
        )
        .await?;
        let origin = seen
            .earliest_open
            .filter(|v| *v >= 0 && *v % 60 == 0 && *v < observation_cutoff)
            .ok_or(Error::Invalid("canonical_origin_unavailable"))?;
        let read_token = seen.guard.token.ok_or(Error::SourceUnknown)?;
        read_token.validate()?;
        let snapshot = format!("{}/{}", read_token.epoch, read_token.revision);
        if snapshot.len() > 128 {
            return Err(Error::Invalid("source_identity_budget"));
        }
        let mut identity = ResistanceDetectorIdentity {
            consumer: "pending".into(),
            source: setups_indicators::Identity {
                venue: instrument.exchange.clone(),
                instrument: instrument.symbol.clone(),
                source: "canonical-1m".into(),
                snapshot,
                timeframe: setups_indicators::Timeframe::MINUTE,
                canonical_start: origin,
            },
        };
        identity.consumer = store::consumer_id(
            &profile.slot.owner_id,
            profile.slot.slot_id,
            profile.slot.generation_id,
            profile.slot.config_revision,
            initialization.anchor_close_unix,
            &identity,
        )?;
        // Expose bounded raw warmup outputs only inside this request so the
        // first-in-cluster selector observes every raw signal. Pending never
        // creates carrier events. Publication floors are a separate DB fence.
        let bootstrap = ResistanceBootstrap::CausalWarmup {
            emission_floor: origin,
        };
        let detector = ResistanceShortDetector::new(
            identity.clone(),
            profile.params.clone(),
            bootstrap,
            Default::default(),
        )?;
        Ok(Self {
            cursor: origin,
            checkpoint: detector.encode_checkpoint()?,
            profile,
            initialization,
            instrument,
            instrument_id,
            identity,
            bootstrap,
            previous: None,
            read_token,
            restored_readiness: None,
        })
    }
    pub fn restore(
        profile: Profile,
        instrument: carrier::Instrument,
        progress: store::Progress,
        saved: state::StoredState,
    ) -> Result<Self, Error> {
        progress.validate()?;
        let initialization = profile.initialization()?;
        if saved.head != progress.head
            || saved.identity.owner_id != profile.slot.owner_id
            || saved.identity.params != profile.params
            || saved.identity.scope
                != (state::Scope::Adaptive {
                    profile_id: profile.slot.slot_id,
                    generation_id: profile.slot.generation_id,
                })
            || saved.identity.instrument_key
                != format!(
                    "{}/{}/{}",
                    instrument.exchange, instrument.category, instrument.symbol
                )
            || saved.identity.detector.consumer
                != store::consumer_id(
                    &profile.slot.owner_id,
                    profile.slot.slot_id,
                    profile.slot.generation_id,
                    profile.slot.config_revision,
                    initialization.anchor_close_unix,
                    &saved.identity.detector,
                )?
        {
            return Err(Error::Invalid("restore_binding"));
        }
        let detector = ResistanceShortDetector::from_checkpoint(
            &saved.payload,
            &saved.identity.detector,
            profile.params.clone(),
            saved.identity.bootstrap,
            Default::default(),
        )?;
        if detector.next_open_at() != saved.head.next_open_unix {
            return Err(Error::Invalid("restore_cursor"));
        }
        let restored_readiness = detector.readiness_summary()?.map(|(score, divergence_gate)| {
            setups_replay::ResistanceReplayReadiness {
                from_open_unix: detector.next_open_at() - 60,
                to_open_unix: detector.next_open_at(),
                score,
                divergence_gate,
            }
        });
        Ok(Self {
            cursor: detector.next_open_at(),
            profile,
            initialization,
            instrument,
            instrument_id: progress.instrument_id,
            identity: saved.identity.detector,
            bootstrap: saved.identity.bootstrap,
            checkpoint: saved.payload,
            read_token: md_token(&progress.read_token),
            previous: Some(progress),
            restored_readiness,
        })
    }
    async fn verify<S: VerifiedSource>(
        &self,
        source: &S,
        through: i64,
        previous: &TailReadToken,
        cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<TailReadToken, Error> {
        let q = TailReadGuardQuery {
            instrument_id: self.instrument_id,
            from_unix: self.identity.source.canonical_start,
            to_unix: through,
            previous: Some(previous.clone()),
        };
        let seen = source::observe(source, &q, cutoff, cancel).await?;
        if seen.earliest_open != Some(self.identity.source.canonical_start) {
            return Err(Error::SourceChanged);
        }
        if seen.guard.status == TailReadGuardStatus::Unknown {
            return Err(Error::SourceUnknown);
        }
        q.validated_token(Some(&seen.guard))
            .ok_or(Error::SourceChanged)
    }
    /// Consumes one fully validated durable restore, without replay or credit.
    /// The scalar summary was captured from that same authoritative decode.
    pub async fn recover_disposition<S: VerifiedSource>(
        self,
        source: &S,
        cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<Disposition, Error> {
        cancelled(cancel)?;
        let previous = self.previous.as_ref().ok_or(Error::Invalid("readiness_requires_durable_restore"))?;
        if cutoff < self.initialization.anchor_close_unix
            || cutoff != self.cursor
            || previous.head.next_open_unix != self.cursor
            || format!("{:x}", Sha256::digest(&self.checkpoint)) != previous.head.checksum
        {
            return Err(Error::Invalid("readiness_durable_head_binding"));
        }
        self.verify(source, self.cursor, &self.read_token, cutoff, cancel).await?;
        cancelled(cancel)?;
        Ok(Disposition::from_page(self.cursor, cutoff, self.restored_readiness.as_ref()))
    }
    pub async fn prepare<S: VerifiedSource>(
        self,
        source: &S,
        cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<Prepared, Error> {
        self.prepare_with_codec(source, cutoff, cancel, false).await
    }
    /// Explicit opt-in; existing live callers continue writing v1 checkpoints.
    pub async fn prepare_compact<S: VerifiedSource>(
        self,
        source: &S,
        cutoff: i64,
        cancel: Option<&CancelToken>,
    ) -> Result<Prepared, Error> {
        self.prepare_with_codec(source, cutoff, cancel, true).await
    }
    async fn prepare_with_codec<S: VerifiedSource>(
        mut self,
        source: &S,
        cutoff: i64,
        cancel: Option<&CancelToken>,
        compact: bool,
    ) -> Result<Prepared, Error> {
        cancelled(cancel)?;
        if cutoff < self.cursor
            || cutoff < self.initialization.anchor_close_unix
            || cutoff % 60 != 0
        {
            return Err(Error::Invalid("cutoff"));
        }
        let cold = self.cursor < self.initialization.anchor_close_unix;
        let target = if cold {
            self.initialization.anchor_close_unix
        } else {
            cutoff
        };
        let token = self
            .verify(
                source,
                if cold { target } else { self.cursor },
                &self.read_token,
                cutoff,
                cancel,
            )
            .await?;
        let detector = ResistanceShortDetector::from_checkpoint(
            &self.checkpoint,
            &self.identity,
            self.profile.params.clone(),
            self.bootstrap,
            Default::default(),
        )?;
        let mut cluster = CausalCluster::new(
            self.profile.cluster_gap_seconds.unwrap_or(60),
            detector.last_signal_at(),
        )
        .map_err(|_| Error::Invalid("cluster_state"))?;
        drop(detector);
        let checkpoint = ResistanceReplayCheckpoint {
            version: 1,
            from_unix: self.identity.source.canonical_start,
            to_unix: target
                .checked_add(1)
                .ok_or(Error::Invalid("cutoff_overflow"))?,
            observation_cutoff: target,
            cursor: ResistanceReplayCursor {
                next_open_unix: self.cursor,
            },
            detector: std::mem::take(&mut self.checkpoint),
        };
        let page = setups_replay::resistance_replay_page_resident(
            ResistanceReplayOptions {
                source,
                identity: &self.identity,
                params: self.profile.params.clone(),
                bootstrap: self.bootstrap,
                from_unix: checkpoint.from_unix,
                to_unix: checkpoint.to_unix,
                observation_cutoff: target,
                detector_limits: Default::default(),
                checkpoint: Some(&checkpoint),
                cancel,
            },
            ResistanceReplayLimits {
                max_minutes: 1000,
                source_page_bars: 1000,
                max_setups: 32,
                max_output_bytes: 128 * 1024,
                source_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await?;
        drop(checkpoint);
        cancelled(cancel)?;
        if page.stop == ResistanceReplayStop::Cancelled {
            return Err(Error::Cancelled);
        }
        let next = page.source_cursor.next_open_unix;
        let after = self
            .verify(
                source,
                if cold { target } else { next },
                if cold { &self.read_token } else { &token },
                cutoff,
                cancel,
            )
            .await?;
        let detector = page.checkpoint.into_detector();
        let publication_floor = self
            .profile
            .slot
            .live_readiness
            .iter()
            .find(|r| {
                r.instrument_key
                    == format!(
                        "{}/{}/{}",
                        self.instrument.exchange, self.instrument.category, self.instrument.symbol
                    )
                    && r.status == "ready"
            })
            .map(|r| r.publication_floor_close_unix);
        let mut selected = 0;
        let mut selected_setups = Vec::new();
        let mut events = Vec::new();
        for setup in &page.setups {
            let first = cluster
                .observe_raw(setup.close_time_unix)
                .map_err(|_| Error::Invalid("raw_cluster_order"))?;
            if self.profile.cluster_gap_seconds.is_none() || first {
                selected += 1;
                if publication_floor.is_some_and(|floor| setup.close_time_unix > floor) {
                    selected_setups.push(setup);
                }
            }
        }
        if cluster.last_raw_close_unix() != detector.last_signal_at() {
            return Err(Error::Invalid("cluster_cooldown_parity"));
        }
        let capture = if compact {
            state::PreparedState::capture_compact
        } else {
            state::PreparedState::capture
        };
        let state = capture(
            self.profile.slot.owner_id.clone(),
            format!(
                "{}/{}/{}",
                self.instrument.exchange, self.instrument.category, self.instrument.symbol
            ),
            state::Scope::Adaptive {
                profile_id: self.profile.slot.slot_id,
                generation_id: self.profile.slot.generation_id,
            },
            &detector,
        )?;
        drop(detector);
        for setup in selected_setups {
            events.push(carrier::PreparedEvent::new(
                &carrier::Transition {
                    state: state.identity(),
                    instrument: &self.instrument,
                    from_open_unix: self.cursor,
                    next_open_unix: next,
                    observation_cutoff: target,
                    config_revision: Some(self.profile.slot.config_revision),
                    fixed_fence: None,
                    external_name: &self.profile.slot.external_name,
                    recommendation: Some(&self.profile.recommendation),
                },
                setup,
            )?);
        }
        let disposition = Disposition::from_page(next, target, page.readiness.last());
        Ok(Prepared {
            run: self,
            state,
            read_token: after,
            to: next,
            cutoff,
            selected,
            disposition,
            stop: page.stop,
            events,
            publication_floor,
        })
    }
}
/// One bounded last-interval disposition, not a second history/checkpoint.
/// Unobserved coverage is not evidence that the instrument has no data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Disposition {
    CatchingUp {
        through_unix: i64,
    },
    Unobserved,
    Waiting {
        score: setups_indicators::ResistanceReadiness,
        divergence_gate: setups_indicators::ResistanceGate,
    },
    Ready,
}
impl Disposition {
    fn from_page(
        next: i64,
        target: i64,
        last: Option<&setups_replay::ResistanceReplayReadiness>,
    ) -> Self {
        if next < target {
            return Self::CatchingUp {
                through_unix: target,
            };
        }
        match last.filter(|last| last.to_open_unix == target) {
            Some(last)
                if last.score == setups_indicators::ResistanceReadiness::Ready
                    && last.divergence_gate != setups_indicators::ResistanceGate::Unavailable =>
            {
                Self::Ready
            }
            Some(last) => Self::Waiting {
                score: last.score.clone(),
                divergence_gate: last.divergence_gate,
            },
            None => Self::Unobserved,
        }
    }
}
/// Borrows the prepared body only until the caller's commit/reconciliation.
/// A pending write alone carries a real, independently renewed warmup lease.
pub struct PendingStage<'a> {
    pub lease: &'a live::WarmupLease,
    pub state: &'a state::PreparedState,
    pub previous: Option<&'a store::Progress>,
    pub instrument_id: i64,
    pub read_token: store::ReadToken,
    pub disposition: &'a Disposition,
}
/// Lease-free handoff to a profile-fenced native DB writer. No DB operation,
/// admission decision, source repair or activation is performed by staging.
pub struct ActiveStage<'a> {
    pub slot: &'a ActiveAdaptiveSlot,
    pub state: &'a state::PreparedState,
    pub previous: &'a store::Progress,
    pub read_token: store::ReadToken,
    pub publication_floor: i64,
    pub events: &'a [carrier::PreparedEvent],
    pub disposition: &'a Disposition,
}
pub struct Prepared {
    run: Run,
    state: state::PreparedState,
    read_token: TailReadToken,
    to: i64,
    cutoff: i64,
    pub selected: usize,
    pub disposition: Disposition,
    pub stop: ResistanceReplayStop,
    events: Vec<carrier::PreparedEvent>,
    publication_floor: Option<i64>,
}
pub struct SourceProof {
    checksum: String,
    read_token: TailReadToken,
}
impl Prepared {
    pub fn ready(&self) -> bool {
        self.disposition == Disposition::Ready
    }
    pub fn cursor(&self) -> i64 {
        self.to
    }
    pub fn identity(&self) -> &state::Identity {
        self.state.identity()
    }
    pub async fn revalidate<S: VerifiedSource>(
        &self,
        source: &S,
        cancel: Option<&CancelToken>,
    ) -> Result<SourceProof, Error> {
        let cold = self.to < self.run.initialization.anchor_close_unix;
        let previous = if cold {
            &self.run.read_token
        } else {
            &self.read_token
        };
        let token = self
            .run
            .verify(
                source,
                if cold {
                    self.run.initialization.anchor_close_unix
                } else {
                    self.to
                },
                previous,
                self.cutoff,
                cancel,
            )
            .await?;
        Ok(SourceProof {
            checksum: format!("{:x}", Sha256::digest(self.state.bytes())),
            read_token: token,
        })
    }
    fn proof_token(
        &self,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<store::ReadToken, Error> {
        cancelled(cancel)?;
        if proof.checksum != format!("{:x}", Sha256::digest(self.state.bytes())) {
            return Err(Error::Invalid("source_proof_binding"));
        }
        Ok(stored_token(proof.read_token.clone()))
    }
    pub fn stage_pending<'a>(
        &'a self,
        lease: &'a live::WarmupLease,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<PendingStage<'a>, Error> {
        let slot = &self.run.profile.slot;
        if lease.algorithm_id != ALGORITHM
            || lease.owner_id != slot.owner_id
            || lease.slot_id != slot.slot_id
            || lease.generation_id != slot.generation_id
            || lease.config_revision != slot.config_revision
            || lease.initialization != self.run.initialization
        {
            return Err(Error::Invalid("pending_lease_binding"));
        }
        Ok(PendingStage {
            lease,
            state: &self.state,
            previous: self.run.previous.as_ref(),
            instrument_id: self.run.instrument_id,
            read_token: self.proof_token(proof, cancel)?,
            disposition: &self.disposition,
        })
    }
    pub fn stage_active(
        &self,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<ActiveStage<'_>, Error> {
        Ok(ActiveStage {
            slot: &self.run.profile.slot,
            state: &self.state,
            previous: self
                .run
                .previous
                .as_ref()
                .ok_or(Error::Invalid("active_predecessor"))?,
            read_token: self.proof_token(proof, cancel)?,
            publication_floor: self
                .publication_floor
                .ok_or(Error::Invalid("active_publication_floor"))?,
            events: &self.events,
            disposition: &self.disposition,
        })
    }
    pub async fn persist_pending_in(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        lease: &live::WarmupLease,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<store::Progress>, Error> {
        let stage = self.stage_pending(lease, proof, cancel)?;
        Ok(store::save_pending_in(
            tx,
            stage.lease,
            stage.state,
            stage.previous.map(|p| &p.head),
            stage.previous,
            stage.instrument_id,
            stage.read_token,
            Default::default(),
        )
        .await?)
    }
    pub async fn reconcile_pending(
        &self,pool:&PgPool,lease:&live::WarmupLease,proof:&SourceProof,
    )->Result<state::Reconciliation,Error> {
        let stage=self.stage_pending(lease,proof,None)?;
        let mut tx=pool.begin().await?;
        let outcome=store::reconcile_pending_in(&mut tx,stage.lease,stage.state,stage.previous,
            stage.instrument_id,&stage.read_token,self.to).await?;
        tx.commit().await?;Ok(outcome)
    }
    pub async fn reconcile(
        &self,
        pool: &PgPool,
        proof: &SourceProof,
    ) -> Result<state::Reconciliation, Error> {
        if self.publication_floor.is_some() {
            return self.reconcile_active(pool, proof).await;
        }
        if proof.checksum != format!("{:x}", Sha256::digest(self.state.bytes())) {
            return Err(Error::Invalid("source_proof_binding"));
        }
        let body = state::reconcile(
            pool,
            &self.state,
            self.run.previous.as_ref().map(|p| &p.head),
        )
        .await?;
        let metadata = store::load_progress(
            pool,
            self.run.profile.slot.generation_id,
            &self.state.identity().instrument_key,
        )
        .await?;
        Ok(match body {
            state::Reconciliation::Successor(head)
                if metadata.as_ref().is_some_and(|p| {
                    p.head == head
                        && p.instrument_id == self.run.instrument_id
                        && p.read_token == stored_token(proof.read_token.clone())
                }) =>
            {
                state::Reconciliation::Successor(head)
            }
            state::Reconciliation::Predecessor if metadata == self.run.previous => {
                state::Reconciliation::Predecessor
            }
            state::Reconciliation::Retired => state::Reconciliation::Retired,
            _ => state::Reconciliation::Changed,
        })
    }
    pub async fn persist_active_in(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        proof: &SourceProof,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<store::Progress>, Error> {
        let stage = self.stage_active(proof, cancel)?;
        Ok(store::save_active_in(
            tx,
            stage.slot,
            stage.state,
            stage.previous,
            stage.read_token,
            stage.publication_floor,
            stage.events,
            Default::default(),
        )
        .await?)
    }
    pub async fn reconcile_active(
        &self,
        pool: &PgPool,
        proof: &SourceProof,
    ) -> Result<state::Reconciliation, Error> {
        let stage = self.stage_active(proof, None)?;
        let mut tx = pool.begin().await?;
        let outcome = store::reconcile_active_in(
            &mut tx,
            stage.slot,
            stage.state,
            stage.previous,
            &stage.read_token,
            stage.publication_floor,
            self.to,
        )
        .await?;
        tx.commit().await?;
        Ok(outcome)
    }
}

#[cfg(test)]
pub(in crate::adaptive) mod tests;
