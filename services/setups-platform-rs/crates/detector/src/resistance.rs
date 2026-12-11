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
    Fixed, Identity, MAX_CHECKPOINT_BYTES, ResistanceAssessment, ResistanceCore, ResistanceError,
    ResistanceFeatureQuery, ResistanceFrame, ResistanceGate, ResistanceHlc, ResistanceLimits,
    ResistanceParams, ResistanceReadiness, Timeframe,
};
use sha2::{Digest, Sha256};
use std::fmt;

const CHECKPOINT_FORMAT: u16 = 1;
const COMPACT_MAGIC: &[u8; 8] = b"RSDETCHK";
const COMPACT_VERSION: u16 = 2;
const COMPACT_VERSION_V3: u16 = 3;
const ZSTD_MAGIC: &[u8; 8] = b"RSDETZ03";
const COMPACT_HEADER: usize = 26;
const COMPACT_DIGEST: usize = 32;
const CONSUMER_DEFINITION: &str = "resistance_short/consumer-v1";
const MAX_CONSUMER_CHECKPOINT_BYTES: usize = 16 * 1024;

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

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ResistanceEmission {
    pub decision: ResistanceDecision,
    pub setup: Option<ResistanceShortSetup>,
}

/// Candidate-local config, cursor and cooldown only. No core, evidence cache,
/// history or mutable state shared with another consumer.
pub struct ResistanceShortConsumer {
    identity: ResistanceDetectorIdentity,
    params: ResistanceShortParams,
    core_params: ResistanceParams,
    bootstrap: ResistanceBootstrap,
    next_open_at: i64,
    last_signal_at: Option<i64>,
}

impl ResistanceShortConsumer {
    pub fn new(
        mut identity: ResistanceDetectorIdentity,
        params: ResistanceShortParams,
        bootstrap: ResistanceBootstrap,
    ) -> Result<Self, ResistanceDetectorError> {
        params.validate()?;
        if identity.consumer.is_empty()
            || identity.consumer.len() > 128
            || identity.source.timeframe != Timeframe::MINUTE
            || identity.source.canonical_start % 60 != 0
            || [
                &identity.source.venue,
                &identity.source.instrument,
                &identity.source.source,
                &identity.source.snapshot,
            ]
            .iter()
            .any(|name| name.is_empty() || name.len() > 128)
        {
            return Err(ResistanceDetectorError::InvalidIdentity);
        }
        identity.source = identity.source.clone();
        identity.consumer = identity.consumer.into_boxed_str().into_string();
        Ok(Self {
            next_open_at: identity.source.canonical_start,
            core_params: params.core_params()?,
            identity,
            params,
            bootstrap,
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
        self.next_open_at
    }
    pub fn last_signal_at(&self) -> Option<i64> {
        self.last_signal_at
    }
    /// Conservative config/identity capacity bound, independent of input count.
    pub fn retained_capacity_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + 4096
    }

    pub fn push_features(
        &mut self,
        features: &ResistanceAssessment<'_>,
        observation_cutoff: i64,
    ) -> Result<ResistanceEmission, ResistanceDetectorError> {
        let end = features.as_of();
        let open_at = end
            .checked_sub(60)
            .ok_or(ResistanceDetectorError::InvalidTimestamp)?;
        if end > observation_cutoff {
            return Err(ResistanceDetectorError::BarNotClosed {
                close_at: end,
                observation_cutoff,
            });
        }
        features.validate_for(&self.identity.source, &self.core_params)?;
        if open_at < self.next_open_at
            || (open_at > self.next_open_at
                && !matches!(features.readiness(), ResistanceReadiness::HistoricalGap { from_at } if *from_at <= self.next_open_at))
        {
            return Err(
                ResistanceError::Indicator(setups_indicators::Error::NonContiguous {
                    expected: self.next_open_at,
                    actual: open_at,
                })
                .into(),
            );
        }
        let emission = self.decide(features, open_at, end)?;
        // All fallible compatibility/sequence/decision checks precede mutation.
        self.next_open_at = end;
        if matches!(
            emission.decision,
            ResistanceDecision::Emitted | ResistanceDecision::BootstrapSignal
        ) {
            self.last_signal_at = Some(end);
        }
        Ok(emission)
    }

    fn decide(
        &self,
        features: &ResistanceAssessment<'_>,
        open_at: i64,
        end: i64,
    ) -> Result<ResistanceEmission, ResistanceDetectorError> {
        let result = |decision, setup| ResistanceEmission { decision, setup };
        let score = match (
            *features.readiness() == ResistanceReadiness::Ready,
            features.score(),
        ) {
            (true, Some(score)) => score,
            (false, None) => return Ok(result(ResistanceDecision::Unavailable, None)),
            _ => return Err(ResistanceDetectorError::InvalidCoreState),
        };
        if features.divergence_gate() == ResistanceGate::Unavailable {
            return Ok(result(ResistanceDecision::Unavailable, None));
        }
        if end < self.bootstrap.emission_floor()
            && matches!(
                self.bootstrap,
                ResistanceBootstrap::IndependentReplay { .. }
            )
        {
            return Ok(result(ResistanceDecision::BootstrapOnly, None));
        }
        if score < self.params.min_score {
            return Ok(result(ResistanceDecision::BelowMinScore, None));
        }
        match features.divergence_gate() {
            ResistanceGate::Passed | ResistanceGate::Bypassed => {}
            ResistanceGate::NotMatched => {
                return Ok(result(ResistanceDecision::DivergenceNotMatched, None));
            }
            ResistanceGate::Unavailable => {
                return Ok(result(ResistanceDecision::Unavailable, None));
            }
        }
        if self.last_signal_at.is_some_and(|last| {
            i128::from(end) - i128::from(last) < i128::from(self.params.cooldown_minutes) * 60
        }) {
            return Ok(result(ResistanceDecision::Cooldown, None));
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
                close_price: features
                    .close()
                    .ok_or(ResistanceDetectorError::InvalidCoreState)?,
                params: self.params.clone(),
                score,
            })
        } else {
            None
        };
        let decision = if setup.is_some() {
            ResistanceDecision::Emitted
        } else {
            ResistanceDecision::BootstrapSignal
        };
        Ok(result(decision, setup))
    }

    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, ResistanceDetectorError> {
        encode_payload(
            &StoredConsumer {
                definition: CONSUMER_DEFINITION.into(),
                algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
                algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
                identity: self.identity.clone(),
                params: self.params.clone(),
                bootstrap: self.bootstrap,
                next_open_at: self.next_open_at,
                last_signal_at: self.last_signal_at,
            },
            MAX_CONSUMER_CHECKPOINT_BYTES,
        )
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        identity: &ResistanceDetectorIdentity,
        params: ResistanceShortParams,
        bootstrap: ResistanceBootstrap,
    ) -> Result<Self, ResistanceDetectorError> {
        let saved: StoredConsumer = decode_payload(bytes, MAX_CONSUMER_CHECKPOINT_BYTES)?;
        if saved.definition != CONSUMER_DEFINITION
            || saved.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID
            || saved.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
            || saved.identity != *identity
            || saved.params != params
            || saved.bootstrap != bootstrap
        {
            return Err(ResistanceDetectorError::IncompatibleCheckpoint);
        }
        let mut consumer = Self::new(identity.clone(), params, bootstrap)?;
        consumer.restore_progress(saved.next_open_at, saved.last_signal_at)?;
        Ok(consumer)
    }

    fn restore_progress(
        &mut self,
        next: i64,
        last: Option<i64>,
    ) -> Result<(), ResistanceDetectorError> {
        if next < self.identity.source.canonical_start
            || next % 60 != 0
            || last.is_some_and(|last| {
                last % 60 != 0
                    || last <= self.identity.source.canonical_start
                    || last > next
                    || (matches!(
                        self.bootstrap,
                        ResistanceBootstrap::IndependentReplay { .. }
                    ) && last < self.bootstrap.emission_floor())
            })
        {
            return Err(ResistanceDetectorError::InvalidCheckpoint);
        }
        self.next_open_at = next;
        self.last_signal_at = last;
        Ok(())
    }
}

pub struct ResistanceShortDetector {
    consumer: ResistanceShortConsumer,
    limits: ResistanceLimits,
    core: ResistanceCore,
}
impl ResistanceShortDetector {
    pub fn new(
        identity: ResistanceDetectorIdentity,
        params: ResistanceShortParams,
        bootstrap: ResistanceBootstrap,
        limits: ResistanceLimits,
    ) -> Result<Self, ResistanceDetectorError> {
        let consumer = ResistanceShortConsumer::new(identity, params, bootstrap)?;
        let core = ResistanceCore::new(
            consumer.identity.source.clone(),
            consumer.core_params.clone(),
            limits,
        )?;
        Ok(Self {
            consumer,
            limits,
            core,
        })
    }
    pub fn identity(&self) -> &ResistanceDetectorIdentity {
        self.consumer.identity()
    }
    pub fn params(&self) -> &ResistanceShortParams {
        self.consumer.params()
    }
    pub fn bootstrap(&self) -> ResistanceBootstrap {
        self.consumer.bootstrap()
    }
    pub fn limits(&self) -> ResistanceLimits {
        self.limits
    }
    pub fn next_open_at(&self) -> i64 {
        self.core.next_open_at()
    }
    /// Authoritative read-only summary of this already restored native core.
    pub fn readiness_summary(
        &self,
    ) -> Result<Option<(ResistanceReadiness, ResistanceGate)>, ResistanceDetectorError> {
        Ok(self.core.readiness_summary()?)
    }
    pub fn last_signal_at(&self) -> Option<i64> {
        self.consumer.last_signal_at()
    }
    pub fn retained_capacity_bytes(&self) -> usize {
        self.core.retained_capacity_bytes()
            + self.consumer.retained_capacity_bytes()
            + std::mem::size_of::<Self>()
    }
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
        let prepared = self.core.step_shared(open_at, input)?;
        let assessment = prepared.assess(ResistanceFeatureQuery {
            approach_distance_pct: self.consumer.core_params.approach_distance_pct,
            require_divergence: self.consumer.params.require_divergence,
        })?;
        let emission = self
            .consumer
            .push_features(&assessment, observation_cutoff)?;
        Ok(ResistancePushResult {
            features: prepared.into_frame(),
            decision: emission.decision,
            setup: emission.setup,
        })
    }

    /// Original format1 payload field order and values are intentionally stable.
    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, ResistanceDetectorError> {
        encode_payload(
            &Stored {
                algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
                algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
                identity: self.identity().clone(),
                params: self.params().clone(),
                bootstrap: self.bootstrap(),
                limits: self.limits,
                last_signal_at: self.last_signal_at(),
                core: self.core.encode_checkpoint()?,
            },
            MAX_CHECKPOINT_BYTES,
        )
    }

    /// Opt-in format2: original checksummed core/consumer sections, bound by
    /// one digest over magic, version, lengths and both sections. No pruning.
    pub fn encode_compact_checkpoint(&self) -> Result<Vec<u8>, ResistanceDetectorError> {
        self.encode_compact_with(self.core.encode_checkpoint()?, COMPACT_VERSION)
    }

    /// Opt-in v3: less redundant pivot byte representation, unchanged state.
    pub fn encode_compact_checkpoint_v3(&self) -> Result<Vec<u8>, ResistanceDetectorError> {
        self.encode_compact_with(self.core.encode_compact_checkpoint()?, COMPACT_VERSION_V3)
    }

    /// Explicit lossless opt-in. The inner v3 snapshot retains its own digest
    /// and size limit; an incompressible snapshot remains ordinary v3.
    pub fn encode_compressed_checkpoint(&self) -> Result<Vec<u8>, ResistanceDetectorError> {
        let raw = self.encode_compact_checkpoint_v3()?;
        let mut bytes = vec![0; raw.len()];
        let Some(capacity) = raw.len().checked_sub(16 + COMPACT_DIGEST) else { return Ok(raw); };
        if capacity == 0 { return Ok(raw); }
        let Some(n) = setups_indicators::compress_checkpoint(&raw, &mut bytes[16..16+capacity])
            .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)? else { return Ok(raw); };
        bytes.truncate(16+n);
        bytes[..8].copy_from_slice(ZSTD_MAGIC);
        bytes[8..16].copy_from_slice(&(raw.len() as u64).to_le_bytes());
        let digest = Sha256::digest(&bytes);
        bytes.extend_from_slice(&digest);
        bytes.shrink_to_fit();
        Ok(bytes)
    }

    fn encode_compact_with(&self, core: Vec<u8>, version: u16) -> Result<Vec<u8>, ResistanceDetectorError> {
        let consumer = self.consumer.encode_checkpoint()?;
        let size = COMPACT_HEADER.checked_add(core.len())
            .and_then(|n| n.checked_add(consumer.len()))
            .and_then(|n| n.checked_add(COMPACT_DIGEST))
            .filter(|n| *n <= MAX_CHECKPOINT_BYTES)
            .ok_or(ResistanceDetectorError::CheckpointTooLarge)?;
        let mut bytes = Vec::with_capacity(size);
        bytes.extend_from_slice(COMPACT_MAGIC);
        bytes.extend_from_slice(&version.to_le_bytes());
        bytes.extend_from_slice(&(core.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&(consumer.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&core);
        bytes.extend_from_slice(&consumer);
        let digest = Sha256::digest(&bytes);
        bytes.extend_from_slice(&digest);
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
        if bytes.starts_with(ZSTD_MAGIC) {
            if bytes.len() <= 16 + COMPACT_DIGEST {
                return Err(ResistanceDetectorError::InvalidCheckpoint);
            }
            let n = usize::try_from(u64::from_le_bytes(bytes[8..16].try_into().unwrap()))
                .map_err(|_| ResistanceDetectorError::CheckpointTooLarge)?;
            if n > MAX_CHECKPOINT_BYTES { return Err(ResistanceDetectorError::CheckpointTooLarge); }
            if n < COMPACT_HEADER + COMPACT_DIGEST { return Err(ResistanceDetectorError::InvalidCheckpoint); }
            let end = bytes.len() - COMPACT_DIGEST;
            if Sha256::digest(&bytes[..end]).as_slice() != &bytes[end..] {
                return Err(ResistanceDetectorError::ChecksumMismatch);
            }
            let mut raw = vec![0; n];
            setups_indicators::decompress_checkpoint(&bytes[16..end], &mut raw)
                .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
            // Only the exact v3 representation may be wrapped; no recursion
            // through attacker-controlled nested compressed envelopes.
            if !raw.starts_with(COMPACT_MAGIC) || raw[8..10] != COMPACT_VERSION_V3.to_le_bytes() {
                return Err(ResistanceDetectorError::IncompatibleCheckpoint);
            }
            return Self::from_checkpoint(&raw, identity, params, bootstrap, limits);
        }
        if bytes.starts_with(COMPACT_MAGIC) {
            if bytes.len() < COMPACT_HEADER + COMPACT_DIGEST {
                return Err(ResistanceDetectorError::InvalidCheckpoint);
            }
            let version = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
            if !matches!(version, COMPACT_VERSION | COMPACT_VERSION_V3) {
                return Err(ResistanceDetectorError::IncompatibleCheckpoint);
            }
            let core_len = usize::try_from(u64::from_le_bytes(bytes[10..18].try_into().unwrap()))
                .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
            let consumer_len = usize::try_from(u64::from_le_bytes(bytes[18..26].try_into().unwrap()))
                .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
            let core_end = COMPACT_HEADER.checked_add(core_len)
                .ok_or(ResistanceDetectorError::InvalidCheckpoint)?;
            let sections_end = core_end.checked_add(consumer_len)
                .ok_or(ResistanceDetectorError::InvalidCheckpoint)?;
            if sections_end.checked_add(COMPACT_DIGEST) != Some(bytes.len()) {
                return Err(ResistanceDetectorError::InvalidCheckpoint);
            }
            if Sha256::digest(&bytes[..sections_end]).as_slice() != &bytes[sections_end..] {
                return Err(ResistanceDetectorError::ChecksumMismatch);
            }
            let core = if version == COMPACT_VERSION_V3 {
                ResistanceCore::from_compact_checkpoint(&bytes[COMPACT_HEADER..core_end], &identity.source, params.core_params()?, limits)?
            } else {
                ResistanceCore::from_checkpoint(&bytes[COMPACT_HEADER..core_end], &identity.source, params.core_params()?, limits)?
            };
            let consumer = ResistanceShortConsumer::from_checkpoint(
                &bytes[core_end..sections_end], identity, params, bootstrap,
            )?;
            if core.next_open_at() != consumer.next_open_at() {
                return Err(ResistanceDetectorError::IncompatibleCheckpoint);
            }
            return Ok(Self { consumer, limits, core });
        }
        let stored: Stored = decode_payload(bytes, MAX_CHECKPOINT_BYTES)?;
        if stored.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID
            || stored.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION
            || stored.identity != *identity
            || stored.params != params
            || stored.bootstrap != bootstrap
            || stored.limits != limits
        {
            return Err(ResistanceDetectorError::IncompatibleCheckpoint);
        }
        let mut consumer =
            ResistanceShortConsumer::new(identity.clone(), params.clone(), bootstrap)?;
        let core = ResistanceCore::from_checkpoint(
            &stored.core,
            &identity.source,
            params.core_params()?,
            limits,
        )?;
        consumer.restore_progress(core.next_open_at(), stored.last_signal_at)?;
        Ok(Self {
            consumer,
            limits,
            core,
        })
    }
}

fn hex(hash: [u8; 32]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn encode_payload<T: Serialize>(value: &T, max: usize) -> Result<Vec<u8>, ResistanceDetectorError> {
    let payload =
        serde_json::to_string(value).map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
    let envelope = Envelope {
        format_version: CHECKPOINT_FORMAT,
        checksum: Sha256::digest(payload.as_bytes()).into(),
        payload,
    };
    let bytes =
        serde_json::to_vec(&envelope).map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
    if bytes.len() > max {
        return Err(ResistanceDetectorError::CheckpointTooLarge);
    }
    Ok(bytes)
}
fn decode_payload<T: serde::de::DeserializeOwned + Serialize>(
    bytes: &[u8],
    max: usize,
) -> Result<T, ResistanceDetectorError> {
    if bytes.len() > max {
        return Err(ResistanceDetectorError::CheckpointTooLarge);
    }
    let envelope: Envelope =
        serde_json::from_slice(bytes).map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
    if envelope.format_version != CHECKPOINT_FORMAT {
        return Err(ResistanceDetectorError::IncompatibleCheckpoint);
    }
    let checksum: [u8; 32] = Sha256::digest(envelope.payload.as_bytes()).into();
    if checksum != envelope.checksum {
        return Err(ResistanceDetectorError::ChecksumMismatch);
    }
    let stored: T = serde_json::from_str(&envelope.payload)
        .map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?;
    if serde_json::to_string(&stored).map_err(|_| ResistanceDetectorError::InvalidCheckpoint)?
        != envelope.payload
    {
        return Err(ResistanceDetectorError::InvalidCheckpoint);
    }
    Ok(stored)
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
    // Legacy format1 is intentionally byte-stable; format2 uses raw sections.
    core: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredConsumer {
    definition: String,
    algorithm_id: String,
    algorithm_version: String,
    identity: ResistanceDetectorIdentity,
    params: ResistanceShortParams,
    bootstrap: ResistanceBootstrap,
    next_open_at: i64,
    last_signal_at: Option<i64>,
}
