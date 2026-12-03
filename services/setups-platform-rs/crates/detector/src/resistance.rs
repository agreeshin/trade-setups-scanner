//! Standalone resistance_short v1 consumer, not an AlgorithmParams registration.
//! One run owns one full-prefix core and one causal cooldown timestamp. The
//! caller persists returned setups and checkpoint atomically before delivery;
//! delivery retries reuse the stored setup, never re-push its signal minute.
use serde::{Deserialize, Serialize};
use setups_domain::{
    ResistanceShortParams,
    resistance::{
        ParameterError, RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION,
    },
};
use setups_indicators::{
    Fixed, Identity, MAX_CHECKPOINT_BYTES, ResistanceCore, ResistanceError, ResistanceFrame,
    ResistanceGate, ResistanceHlc, ResistanceLimits, ResistanceReadiness,
};
use sha2::{Digest, Sha256};
use std::fmt;

const CHECKPOINT_FORMAT: u16 = 1;

/// A consumer names the same persisted run/profile across restarts. Different
/// profiles/runs must use different names even when they share frozen inputs.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceDetectorIdentity {
    pub source: Identity,
    pub consumer: String,
}

/// Floors are inclusive SIGNAL CLOSE times. This policy is fixed at creation
/// and retained across pages, stages and restarts; it cannot be toggled per push.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResistanceBootstrap {
    /// Full indicator warmup, but no raw events/cooldown before the floor.
    IndependentReplay { emission_floor: i64 },
    /// Raw events advance cooldown before the floor, without publication.
    CausalWarmup { emission_floor: i64 },
}
impl ResistanceBootstrap {
    pub fn emission_floor(self) -> i64 {
        match self {
            Self::IndependentReplay { emission_floor } | Self::CausalWarmup { emission_floor } => {
                emission_floor
            }
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ResistanceDetectorError {
    Parameters(ParameterError),
    Core(ResistanceError),
    InvalidIdentity,
    InvalidCoreState,
    BarNotClosed {
        close_at: i64,
        observation_cutoff: i64,
    },
    InvalidTimestamp,
    InvalidCheckpoint,
    IncompatibleCheckpoint,
    ChecksumMismatch,
    CheckpointTooLarge,
}
impl From<ParameterError> for ResistanceDetectorError {
    fn from(error: ParameterError) -> Self {
        Self::Parameters(error)
    }
}
impl From<ResistanceError> for ResistanceDetectorError {
    fn from(error: ResistanceError) -> Self {
        Self::Core(error)
    }
}
impl fmt::Display for ResistanceDetectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "resistance detector: {self:?}")
    }
}
impl std::error::Error for ResistanceDetectorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Parameters(error) => Some(error),
            Self::Core(error) => Some(error),
            _ => None,
        }
    }
}

/// Missing/unknown feature state is distinct from a known negative condition.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResistanceDecision {
    Unavailable,
    BelowMinScore,
    DivergenceNotMatched,
    Cooldown,
    BootstrapOnly,
    /// A causal raw event advanced cooldown, but is not publishable. A future
    /// causal cluster adapter can observe this timestamp from features.as_of.
    BootstrapSignal,
    Emitted,
}

/// Not the legacy WATCH recommendation enum: this algorithm emits SHORT only.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResistanceShortDirection {
    Short,
}

/// Exact standalone output until the registry/domain can carry this algorithm.
/// The legacy SpikeSetup requires AlgorithmParams and price/volume details and
/// is intentionally not populated with fabricated values.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceShortSetup {
    pub id: String,
    pub algorithm_id: String,
    pub algorithm_version: String,
    pub identity: ResistanceDetectorIdentity,
    pub direction: ResistanceShortDirection,
    pub open_time_unix: i64,
    pub close_time_unix: i64,
    pub close_price: Fixed,
    pub params: ResistanceShortParams,
    pub score: u32,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResistancePushResult {
    pub features: ResistanceFrame,
    pub decision: ResistanceDecision,
    /// Only publishable setups appear here. BootstrapSignal is never exported.
    pub setup: Option<ResistanceShortSetup>,
}

pub struct ResistanceShortDetector {
    identity: ResistanceDetectorIdentity,
    params: ResistanceShortParams,
    bootstrap: ResistanceBootstrap,
    limits: ResistanceLimits,
    core: ResistanceCore,
    last_signal_at: Option<i64>,
}
impl ResistanceShortDetector {
    pub fn new(
        mut identity: ResistanceDetectorIdentity,
        params: ResistanceShortParams,
        bootstrap: ResistanceBootstrap,
        limits: ResistanceLimits,
    ) -> Result<Self, ResistanceDetectorError> {
        params.validate()?;
        if identity.consumer.is_empty() || identity.consumer.len() > 128 {
            return Err(ResistanceDetectorError::InvalidIdentity);
        }
        let core = ResistanceCore::new(identity.source, params.core_params()?, limits)?;
        identity.source = core.identity().clone();
        identity.consumer = identity.consumer.into_boxed_str().into_string();
        Ok(Self {
            identity,
            params,
            bootstrap,
            limits,
            core,
            last_signal_at: None,
        })
    }

    pub fn identity(&self) -> &ResistanceDetectorIdentity {
        &self.identity
    }
    pub fn params(&self) -> &ResistanceShortParams {
        &self.params
    }
    pub fn bootstrap(&self) -> ResistanceBootstrap {
        self.bootstrap
    }
    pub fn next_open_at(&self) -> i64 {
        self.core.next_open_at()
    }
    /// Includes suppressed raw bootstrap events in CausalWarmup mode.
    pub fn last_signal_at(&self) -> Option<i64> {
        self.last_signal_at
    }
    /// The core accounts variable queues; detector control/config is bounded.
    pub fn retained_capacity_bytes(&self) -> usize {
        self.core.retained_capacity_bytes() + std::mem::size_of::<Self>() + 4096
    }

    /// Exact real closed HLC only. A missing minute is None, never a synthesized
    /// flat candle. The observation cutoff is knowledge time, not signal time.
    /// Core rejects a duplicate/reversed minute; it cannot emit twice on retry.
    pub fn push(
        &mut self,
        open_at: i64,
        input: Option<ResistanceHlc>,
        observation_cutoff: i64,
    ) -> Result<ResistancePushResult, ResistanceDetectorError> {
        let end = open_at
            .checked_add(60)
            .ok_or(ResistanceDetectorError::InvalidTimestamp)?;
        if end > observation_cutoff {
            return Err(ResistanceDetectorError::BarNotClosed {
                close_at: end,
                observation_cutoff,
            });
        }
        let features = self.core.step(open_at, input)?;
        let result = |features, decision, setup| ResistancePushResult {
            features,
            decision,
            setup,
        };
        let score = match (
            features.readiness == ResistanceReadiness::Ready,
            features.score,
        ) {
            (true, Some(score)) => score,
            (false, None) => return Ok(result(features, ResistanceDecision::Unavailable, None)),
            _ => return Err(ResistanceDetectorError::InvalidCoreState),
        };
        if features.divergence_gate == ResistanceGate::Unavailable {
            return Ok(result(features, ResistanceDecision::Unavailable, None));
        }
        if end < self.bootstrap.emission_floor()
            && matches!(
                self.bootstrap,
                ResistanceBootstrap::IndependentReplay { .. }
            )
        {
            return Ok(result(features, ResistanceDecision::BootstrapOnly, None));
        }
        if score < self.params.min_score {
            return Ok(result(features, ResistanceDecision::BelowMinScore, None));
        }
        match features.divergence_gate {
            ResistanceGate::Passed | ResistanceGate::Bypassed => {}
            ResistanceGate::NotMatched => {
                return Ok(result(
                    features,
                    ResistanceDecision::DivergenceNotMatched,
                    None,
                ));
            }
            ResistanceGate::Unavailable => {
                return Ok(result(features, ResistanceDecision::Unavailable, None));
            }
        }
        if self.last_signal_at.is_some_and(|last| {
            i128::from(end) - i128::from(last) < i128::from(self.params.cooldown_minutes) * 60
        }) {
            return Ok(result(features, ResistanceDecision::Cooldown, None));
        }
        // Timestamp/price are from this closed bar, never delivery wall time.
        let setup = if end >= self.bootstrap.emission_floor() {
            let bytes = serde_json::to_vec(&(
                RESISTANCE_SHORT_ALGORITHM_ID,
                RESISTANCE_SHORT_ALGORITHM_VERSION,
                &self.identity,
                &self.params,
                end,
            ))
            .expect("bounded typed setup identity");
            Some(ResistanceShortSetup {
                id: hex(Sha256::digest(bytes).into()),
                algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
                algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
                identity: self.identity.clone(),
                direction: ResistanceShortDirection::Short,
                open_time_unix: open_at,
                close_time_unix: end,
                close_price: input.expect("ready real minute").close,
                params: self.params.clone(),
                score,
            })
        } else {
            None
        };
        self.last_signal_at = Some(end);
        let decision = if setup.is_some() {
            ResistanceDecision::Emitted
        } else {
            ResistanceDecision::BootstrapSignal
        };
        Ok(result(features, decision, setup))
    }

    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, ResistanceDetectorError> {
        let payload = serde_json::to_string(&Stored {
            algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
            algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
            identity: self.identity.clone(),
            params: self.params.clone(),
            bootstrap: self.bootstrap,
            limits: self.limits,
            last_signal_at: self.last_signal_at,
            core: self.core.encode_checkpoint()?,
        })
        .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
        let envelope = Envelope {
            format_version: CHECKPOINT_FORMAT,
            checksum: Sha256::digest(payload.as_bytes()).into(),
            payload,
        };
        let bytes = serde_json::to_vec(&envelope)
            .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
        if bytes.len() > MAX_CHECKPOINT_BYTES {
            return Err(ResistanceDetectorError::CheckpointTooLarge);
        }
        Ok(bytes)
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        identity: &ResistanceDetectorIdentity,
        params: ResistanceShortParams,
        bootstrap: ResistanceBootstrap,
        limits: ResistanceLimits,
    ) -> Result<Self, ResistanceDetectorError> {
        if bytes.len() > MAX_CHECKPOINT_BYTES {
            return Err(ResistanceDetectorError::CheckpointTooLarge);
        }
        let envelope: Envelope = serde_json::from_slice(bytes)
            .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
        if envelope.format_version != CHECKPOINT_FORMAT {
            return Err(ResistanceDetectorError::IncompatibleCheckpoint);
        }
        let checksum: [u8; 32] = Sha256::digest(envelope.payload.as_bytes()).into();
        if checksum != envelope.checksum {
            return Err(ResistanceDetectorError::ChecksumMismatch);
        }
        let stored: Stored = serde_json::from_str(&envelope.payload)
            .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
        if serde_json::to_string(&stored).map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?
            != envelope.payload
        {
            return Err(ResistanceDetectorError::InvalidCheckpoint);
        }
        if stored.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID
            || stored.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
            || stored.identity != *identity
            || stored.params != params
            || stored.bootstrap != bootstrap
            || stored.limits != limits
        {
            return Err(ResistanceDetectorError::IncompatibleCheckpoint);
        }
        params.validate()?;
        if identity.consumer.is_empty() || identity.consumer.len() > 128 {
            return Err(ResistanceDetectorError::InvalidIdentity);
        }
        let core = ResistanceCore::from_checkpoint(
            &stored.core,
            &identity.source,
            params.core_params()?,
            limits,
        )?;
        if let Some(last) = stored.last_signal_at {
            if last % 60 != 0
                || last <= identity.source.canonical_start
                || last > core.next_open_at()
                || (matches!(bootstrap, ResistanceBootstrap::IndependentReplay { .. })
                    && last < bootstrap.emission_floor())
            {
                return Err(ResistanceDetectorError::InvalidCheckpoint);
            }
        }
        Ok(Self {
            identity: ResistanceDetectorIdentity {
                source: core.identity().clone(),
                consumer: identity.consumer.clone().into_boxed_str().into_string(),
            },
            params,
            bootstrap,
            limits,
            core,
            last_signal_at: stored.last_signal_at,
        })
    }
}

fn hex(hash: [u8; 32]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    format_version: u16,
    checksum: [u8; 32],
    payload: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    algorithm_id: String,
    algorithm_version: String,
    identity: ResistanceDetectorIdentity,
    params: ResistanceShortParams,
    bootstrap: ResistanceBootstrap,
    limits: ResistanceLimits,
    last_signal_at: Option<i64>,
    // TODO: use a compact envelope if large valid windows hit the 32 MiB cap;
    // JSON byte arrays amplify temporary serialization, but never truncate state.
    core: Vec<u8>,
}
