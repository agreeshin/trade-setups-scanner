//! Full-prefix resistance features. No I/O, setups, cooldown or history cache.
//! An adapter attests the frozen identity/origin; a gap permanently withholds
//! the complete score. Repair requires a new preparation, never a hidden reset.
use crate::{
    Bar, Direction, DivergenceParams, DivergenceZone, Error, Fixed, Identity, ImbalanceEngine,
    ImbalanceLimits, PivotLimits, PivotParams, Quality, Ray, RayEvent, ScheduledPivotHighRay,
    Timeframe, VersionedDivergence, WaveDivergence,
};
use chrono::{DateTime, Datelike};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    mem::size_of,
};

const DEFINITION: &str = "resistance_short/features-v1";
const IMBALANCE_TFS: [&str; 7] = ["15m", "30m", "1h", "2h", "4h", "1d", "1w"];

#[path = "resistance_archive.rs"]
mod archive;
pub use archive::{
    compress_checkpoint, decompress_checkpoint,
    ResistanceArchiveBinding, ResistanceArchiveError, ResistanceArchiveLimits,
    ResistanceArchiveReader, ResistanceArchiveResource, ResistanceArchiveSeal,
    ResistanceArchiveWriter,
};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceParams {
    pub approach_distance_pct: Fixed,
    pub pivot: PivotParams,
    pub pivot_confirmation_minutes: u32,
    pub imbalance_timeframes: Vec<String>,
    pub imbalance_min_width_percent: Fixed,
    pub require_divergence: bool,
    pub divergence_timeframes: Vec<Timeframe>,
    pub divergence: DivergenceParams,
}
impl Default for ResistanceParams {
    fn default() -> Self {
        Self {
            approach_distance_pct: "1".parse().expect("constant percent"),
            pivot: PivotParams::default(),
            pivot_confirmation_minutes: 60,
            imbalance_timeframes: ["1h", "4h", "1d", "1w"].map(str::to_owned).to_vec(),
            imbalance_min_width_percent: "1".parse().expect("constant percent"),
            require_divergence: true,
            divergence_timeframes: vec![Timeframe::Fixed {
                seconds: 3600,
                alignment_offset_seconds: 0,
            }],
            divergence: DivergenceParams::default(),
        }
    }
}
impl ResistanceParams {
    pub fn validate(&self) -> Result<(), Error> {
        self.pivot.window()?;
        if !(1..=1440).contains(&self.pivot_confirmation_minutes)
            || self.imbalance_timeframes.is_empty()
            || self.imbalance_timeframes.len() > 7
            || self.imbalance_timeframes.iter().enumerate().any(|(i, tf)| {
                !IMBALANCE_TFS.contains(&tf.as_str()) || self.imbalance_timeframes[..i].contains(tf)
            })
            || !self.divergence.valid()
            || self.divergence_timeframes.is_empty()
            || self.divergence_timeframes.len() > 12
            || self
                .divergence_timeframes
                .iter()
                .enumerate()
                .any(|(i, tf)| {
                    timeframe_index(*tf).is_none() || self.divergence_timeframes[..i].contains(tf)
                })
        {
            return Err(Error::InvalidParams);
        }
        Ok(())
    }
    fn normalize(mut self) -> Self {
        self.imbalance_timeframes
            .sort_by_key(|tf| IMBALANCE_TFS.iter().position(|&s| s == tf));
        self.imbalance_timeframes = self
            .imbalance_timeframes
            .into_iter()
            .map(|s| s.into_boxed_str().into_string())
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .into_vec();
        self.divergence_timeframes
            .sort_by_key(|tf| timeframe_index(*tf));
        self.divergence_timeframes = self.divergence_timeframes.into_boxed_slice().into_vec();
        self
    }
}

/// Hard caps apply to one run, not to a process-global cache. Frame evidence is
/// caller-owned and count-bounded separately from retained engine state.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResistanceLimits {
    pub pivot: PivotLimits,
    pub imbalance: ImbalanceLimits,
    pub max_retained_bytes: usize,
    pub max_evidence_items: usize,
}
impl Default for ResistanceLimits {
    fn default() -> Self {
        Self {
            pivot: PivotLimits::default(),
            imbalance: ImbalanceLimits::default(),
            max_retained_bytes: 32 * 1024 * 1024,
            max_evidence_items: 32_768,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ResistanceError {
    Indicator(Error),
    ResourceLimit { required: usize, allowed: usize },
    InvalidFeatures,
    IncompatibleFeatures,
}
impl From<Error> for ResistanceError {
    fn from(error: Error) -> Self {
        match error {
            Error::ActiveLimit { required, allowed } => Self::ResourceLimit { required, allowed },
            other => Self::Indicator(other),
        }
    }
}
impl std::fmt::Display for ResistanceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ResourceLimit { .. } => write!(f, "resistance resource_limit: {self:?}"),
            Self::Indicator(error) => write!(f, "resistance {error}"),
            other => write!(f, "resistance {other:?}"),
        }
    }
}
impl std::error::Error for ResistanceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Indicator(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResistanceHlc {
    pub high: Fixed,
    pub low: Fixed,
    pub close: Fixed,
}
impl ResistanceHlc {
    fn validate(self) -> Result<(), Error> {
        if self.low == Fixed::ZERO || self.low > self.close || self.close > self.high {
            return Err(Error::InvalidPrice);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ResistanceReadiness {
    Ready,
    Warmup { pivot: Quality, imbalance: Quality },
    HistoricalGap { from_at: i64 },
}
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResistanceGate {
    Bypassed,
    Passed,
    NotMatched,
    Unavailable,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceRayEvidence {
    pub ray: Ray,
    pub minimum_low: Fixed,
    pub minimum_low_at: i64,
    /// Rounded only for evidence; scoring compares exact integer ratios.
    pub drawdown_percent: Fixed,
    pub age_seconds: i64,
    pub drawdown_score: u32,
    pub age_score: u32,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceImbalanceEvidence {
    /// Namespaced by the entire frozen source identity, not a fragment ID.
    pub root_id: String,
    pub timeframe: String,
    pub direction: Direction,
    pub start_at: i64,
    pub original_lower: Fixed,
    pub original_upper: Fixed,
    pub contributing_fragments: usize,
    pub parts: Vec<ResistanceImbalancePart>,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceImbalancePart {
    pub id: String,
    pub lower: Fixed,
    pub upper: Fixed,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceDivergenceEvidence {
    pub timeframe: Timeframe,
    pub quality: Quality,
    pub active: Option<DivergenceZone>,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResistanceFrame {
    pub identity: Identity,
    pub params: ResistanceParams,
    pub version: u16,
    pub pivot_version: u16,
    pub imbalance_version: u16,
    pub divergence_version: Option<u16>,
    pub as_of: i64,
    pub close: Option<Fixed>,
    /// Complete score only. Gate readiness is deliberately independent.
    pub score: Option<u32>,
    pub readiness: ResistanceReadiness,
    pub divergence_gate: ResistanceGate,
    pub rays: Vec<ResistanceRayEvidence>,
    pub imbalances: Vec<ResistanceImbalanceEvidence>,
    pub divergences: Vec<ResistanceDivergenceEvidence>,
}

/// A producer-owned maximum-band envelope. No public constructor, mutable frame
/// access or Deserialize: a display/JSON ResistanceFrame cannot mint provenance.
/// The owner drops it after the minute's consumers; assessments only borrow it.
#[derive(Debug)]
pub struct ResistancePreparedFrame {
    frame: ResistanceFrame,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct ResistanceFeatureQuery {
    pub approach_distance_pct: Fixed,
    pub require_divergence: bool,
}

/// O(1) retained metadata, no per-candidate evidence vectors or core state.
#[derive(Debug)]
pub struct ResistanceAssessment<'f> {
    source: AssessmentSource<'f>,
    query: ResistanceFeatureQuery,
    score: Option<u32>,
    gate: ResistanceGate,
}

#[derive(Debug)]
enum AssessmentSource<'f> {
    Native(&'f ResistanceFrame),
    Compact(&'f ResistanceCompactRecord<'f>),
}

impl ResistancePreparedFrame {
    pub fn frame(&self) -> &ResistanceFrame {
        &self.frame
    }
    pub fn into_frame(self) -> ResistanceFrame {
        self.frame
    }

    pub fn assess(
        &self,
        query: ResistanceFeatureQuery,
    ) -> Result<ResistanceAssessment<'_>, ResistanceError> {
        let frame = &self.frame;
        frame.identity.validate()?;
        frame.params.validate()?;
        if frame.identity.timeframe != Timeframe::MINUTE
            || frame.as_of % 60 != 0
            || frame.as_of <= frame.identity.canonical_start
            || frame.version != 1
            || frame.pivot_version != 2
            || frame.imbalance_version != 1
            || frame.divergence_version != frame.params.require_divergence.then_some(2)
            || frame.close == Some(Fixed::ZERO)
            || (frame.readiness == ResistanceReadiness::Ready) != frame.score.is_some()
            || (frame.score.is_some() && frame.close.is_none())
        {
            return Err(ResistanceError::InvalidFeatures);
        }
        if query.approach_distance_pct > frame.params.approach_distance_pct
            || (query.require_divergence && !frame.params.require_divergence)
        {
            return Err(ResistanceError::IncompatibleFeatures);
        }
        if let ResistanceReadiness::HistoricalGap { from_at } = frame.readiness {
            if from_at < frame.identity.canonical_start
                || from_at >= frame.as_of
                || from_at % 60 != 0
                || !frame.rays.is_empty()
                || !frame.imbalances.is_empty()
                || !frame.divergences.is_empty()
                || frame.divergence_gate
                    != if frame.params.require_divergence {
                        ResistanceGate::Unavailable
                    } else {
                        ResistanceGate::Bypassed
                    }
            {
                return Err(ResistanceError::InvalidFeatures);
            }
        } else {
            if frame.close.is_none()
                || (!frame.params.require_divergence && !frame.divergences.is_empty())
                || (frame.params.require_divergence
                    && (frame.divergences.len() != frame.params.divergence_timeframes.len()
                        || frame
                            .divergences
                            .iter()
                            .zip(&frame.params.divergence_timeframes)
                            .any(|(slot, tf)| slot.timeframe != *tf)))
                || frame.divergence_gate
                    != divergence_gate(frame.params.require_divergence, &frame.divergences)
            {
                return Err(ResistanceError::InvalidFeatures);
            }
        }
        let mut full = 0u32;
        let mut selected = 0u32;
        if let Some(close) = frame.close {
            for ray in &frame.rays {
                let weight = ray
                    .drawdown_score
                    .checked_add(ray.age_score)
                    .ok_or(Error::ArithmeticOverflow)?;
                full = full.checked_add(weight).ok_or(Error::ArithmeticOverflow)?;
                if in_band(ray.ray.price, close, query.approach_distance_pct)? {
                    selected = selected
                        .checked_add(weight)
                        .ok_or(Error::ArithmeticOverflow)?;
                }
            }
            for root in &frame.imbalances {
                full = full.checked_add(1).ok_or(Error::ArithmeticOverflow)?;
                for part in &root.parts {
                    if part_in_band(part.lower, part.upper, close, query.approach_distance_pct)? {
                        selected = selected.checked_add(1).ok_or(Error::ArithmeticOverflow)?;
                        break;
                    }
                }
            }
        }
        if frame.score.is_some_and(|score| score != full) {
            return Err(ResistanceError::InvalidFeatures);
        }
        Ok(ResistanceAssessment {
            source: AssessmentSource::Native(frame),
            query,
            score: frame.score.map(|_| selected),
            gate: if query.require_divergence {
                frame.divergence_gate
            } else {
                ResistanceGate::Bypassed
            },
        })
    }
}

impl ResistanceAssessment<'_> {
    pub fn identity(&self) -> &Identity {
        match self.source {
            AssessmentSource::Native(frame) => &frame.identity,
            AssessmentSource::Compact(record) => &record.binding.identity,
        }
    }
    pub fn as_of(&self) -> i64 {
        match self.source {
            AssessmentSource::Native(frame) => frame.as_of,
            AssessmentSource::Compact(record) => record.as_of,
        }
    }
    pub fn close(&self) -> Option<Fixed> {
        match self.source {
            AssessmentSource::Native(frame) => frame.close,
            AssessmentSource::Compact(record) => record.close,
        }
    }
    pub fn score(&self) -> Option<u32> {
        self.score
    }
    pub fn readiness(&self) -> &ResistanceReadiness {
        match self.source {
            AssessmentSource::Native(frame) => &frame.readiness,
            AssessmentSource::Compact(record) => &record.readiness,
        }
    }
    pub fn divergence_gate(&self) -> ResistanceGate {
        self.gate
    }

    /// Full effective query and causal base config must match. Inactive
    /// divergence settings remain candidate metadata, not a computation key.
    pub fn validate_for(
        &self,
        identity: &Identity,
        params: &ResistanceParams,
    ) -> Result<(), ResistanceError> {
        params.validate()?;
        let prepared = match self.source {
            AssessmentSource::Native(frame) => &frame.params,
            AssessmentSource::Compact(record) => &record.binding.producer,
        };
        if self.identity() != identity
            || params.approach_distance_pct != self.query.approach_distance_pct
            || params.require_divergence != self.query.require_divergence
            || params.pivot != prepared.pivot
            || params.pivot_confirmation_minutes != prepared.pivot_confirmation_minutes
            || params.imbalance_min_width_percent != prepared.imbalance_min_width_percent
            || params.imbalance_timeframes.len() != prepared.imbalance_timeframes.len()
            || params
                .imbalance_timeframes
                .iter()
                .any(|tf| !prepared.imbalance_timeframes.contains(tf))
            || (params.require_divergence
                && (params.divergence != prepared.divergence
                    || params.divergence_timeframes.len() != prepared.divergence_timeframes.len()
                    || params
                        .divergence_timeframes
                        .iter()
                        .any(|tf| !prepared.divergence_timeframes.contains(tf))))
        {
            return Err(ResistanceError::IncompatibleFeatures);
        }
        Ok(())
    }

    /// Explicit caller-owned evidence. At most the producer's evidence budget;
    /// ordinary threshold/cooldown consumers never need this allocation.
    /// Compact assessments deliberately cannot recreate the discarded evidence.
    pub fn materialize(
        &self,
        params: &ResistanceParams,
    ) -> Result<ResistanceFrame, ResistanceError> {
        self.validate_for(self.identity(), params)?;
        let AssessmentSource::Native(frame) = self.source else {
            return Err(ResistanceError::IncompatibleFeatures);
        };
        let mut rays = Vec::new();
        let mut imbalances = Vec::new();
        if let Some(close) = self.close() {
            for ray in &frame.rays {
                if in_band(ray.ray.price, close, self.query.approach_distance_pct)? {
                    rays.push(ray.clone());
                }
            }
            for root in &frame.imbalances {
                let mut parts = Vec::new();
                for part in &root.parts {
                    if part_in_band(
                        part.lower,
                        part.upper,
                        close,
                        self.query.approach_distance_pct,
                    )? {
                        parts.push(part.clone());
                    }
                }
                if !parts.is_empty() {
                    imbalances.push(ResistanceImbalanceEvidence {
                        root_id: root.root_id.clone(),
                        timeframe: root.timeframe.clone(),
                        direction: root.direction,
                        start_at: root.start_at,
                        original_lower: root.original_lower,
                        original_upper: root.original_upper,
                        contributing_fragments: parts.len(),
                        parts,
                    });
                }
            }
        }
        Ok(ResistanceFrame {
            identity: self.identity().clone(),
            params: params.clone().normalize(),
            version: frame.version,
            pivot_version: frame.pivot_version,
            imbalance_version: frame.imbalance_version,
            divergence_version: params.require_divergence.then_some(2),
            as_of: self.as_of(),
            close: self.close(),
            score: self.score(),
            readiness: self.readiness().clone(),
            divergence_gate: self.gate,
            rays,
            imbalances,
            divergences: if params.require_divergence {
                frame.divergences.clone()
            } else {
                Vec::new()
            },
        })
    }
}

const COMPACT_COMMON_BYTES: usize = 36;
const COMPACT_QUERY_BYTES: usize = 6;
const COMPACT_METADATA_BYTES: usize = 16 * 1024;
const COMPACT_MAX_QUERIES: usize = 256;

#[derive(Debug)]
struct CompactBinding {
    context: [u8; 32],
    identity: Identity,
    producer: ResistanceParams,
    limits: ResistanceLimits,
    through: i64,
    queries: Vec<ResistanceFeatureQuery>,
    rows: usize,
    row_bytes: usize,
}
impl CompactBinding {
    fn hash(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"resistance-native-compact-assessments-v1");
        hash.update(self.context);
        // All fields have validated bounded sizes before this temporary encoding.
        hash.update(
            serde_json::to_vec(&(&self.identity, &self.producer, self.limits, self.through))
                .expect("serializable native binding"),
        );
        hash.update((self.queries.len() as u64).to_le_bytes());
        for query in &self.queries {
            hash.update(query.approach_distance_pct.units().to_le_bytes());
            hash.update([u8::from(query.require_divergence)]);
        }
        hash.finalize().into()
    }
    fn hasher(&self) -> Sha256 {
        let mut hash = Sha256::new();
        hash.update(self.hash());
        hash.update(((self.rows * self.row_bytes) as u64).to_le_bytes());
        hash
    }
    fn metadata_bytes(&self) -> usize {
        size_of::<Self>()
            + size_of::<ResistanceCompactRecording>()
            + size_of::<ResistanceCompactSeal>()
            + self.queries.capacity() * size_of::<ResistanceFeatureQuery>()
            + [
                &self.identity.venue,
                &self.identity.instrument,
                &self.identity.source,
                &self.identity.snapshot,
            ]
            .iter()
            .map(|s| s.capacity())
            .sum::<usize>()
            + self.producer.imbalance_timeframes.capacity() * size_of::<String>()
            + self
                .producer
                .imbalance_timeframes
                .iter()
                .map(String::capacity)
                .sum::<usize>()
            + self.producer.divergence_timeframes.capacity() * size_of::<Timeframe>()
    }
}

/// A core-minted, operation-owned recorder, not an arbitrary scalar constructor.
/// The caller owns staging bytes and must discard them on cancellation/error.
/// No frames, evidence or row history are retained here. Any write error poisons
/// the recorder; only complete canonical-origin coverage can produce a seal.
#[derive(Debug)]
pub struct ResistanceCompactRecording {
    binding: CompactBinding,
    hash: Sha256,
    written: usize,
    failed: bool,
}
impl ResistanceCompactRecording {
    pub fn rows(&self) -> usize {
        self.binding.rows
    }
    pub fn row_bytes(&self) -> usize {
        self.binding.row_bytes
    }
    pub fn retained_capacity_bytes(&self) -> usize {
        self.binding.metadata_bytes()
    }

    pub fn write(
        &mut self,
        frame: &ResistancePreparedFrame,
        row: &mut [u8],
    ) -> Result<(), ResistanceError> {
        if self.failed {
            return Err(ResistanceError::InvalidFeatures);
        }
        let result = self.write_inner(frame, row);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn write_inner(
        &mut self,
        frame: &ResistancePreparedFrame,
        row: &mut [u8],
    ) -> Result<(), ResistanceError> {
        let expected = self
            .binding
            .identity
            .canonical_start
            .checked_add(
                ((self.written + 1) as i64)
                    .checked_mul(60)
                    .ok_or(Error::TimestampOverflow)?,
            )
            .ok_or(Error::TimestampOverflow)?;
        let native = frame.frame();
        if self.written >= self.binding.rows
            || row.len() != self.binding.row_bytes
            || native.as_of != expected
            || native.identity != self.binding.identity
            || native.params != self.binding.producer
        {
            return Err(ResistanceError::IncompatibleFeatures);
        }
        row.fill(0);
        if let Some(close) = native.close {
            row[0] = 1;
            row[1..17].copy_from_slice(&close.units().to_le_bytes());
        }
        match native.readiness {
            ResistanceReadiness::Ready => {}
            ResistanceReadiness::Warmup { pivot, imbalance } => {
                row[17] = 1;
                compact_write_quality(pivot, &mut row[18..27]);
                compact_write_quality(imbalance, &mut row[27..36]);
            }
            ResistanceReadiness::HistoricalGap { from_at } => {
                row[17] = 2;
                row[18..26].copy_from_slice(&from_at.to_le_bytes());
            }
        }
        for (index, query) in self.binding.queries.iter().copied().enumerate() {
            let assessment = frame.assess(query)?;
            let at = COMPACT_COMMON_BYTES + index * COMPACT_QUERY_BYTES;
            if let Some(score) = assessment.score() {
                row[at] = 1;
                row[at + 1..at + 5].copy_from_slice(&score.to_le_bytes());
            }
            row[at + 5] = match assessment.divergence_gate() {
                ResistanceGate::Bypassed => 0,
                ResistanceGate::Passed => 1,
                ResistanceGate::NotMatched => 2,
                ResistanceGate::Unavailable => 3,
            };
        }
        self.hash.update(row);
        self.written += 1;
        Ok(())
    }
    pub fn finish(self) -> Result<ResistanceCompactSeal, ResistanceError> {
        if self.failed || self.written != self.binding.rows {
            return Err(ResistanceError::InvalidFeatures);
        }
        Ok(ResistanceCompactSeal {
            binding: self.binding,
            digest: self.hash.finalize().into(),
        })
    }
}

/// Opaque proof of native-produced bytes. Neither this seal nor any assessment
/// implements Deserialize or has a public field/scalar constructor. SHA-256
/// binds every byte and scope field; immutable reader borrows prevent later
/// mutation. As with native assessments, the input adapter attests source HLC.
/// This is not persistence, an authentication protocol or a public import API.
#[derive(Debug)]
pub struct ResistanceCompactSeal {
    binding: CompactBinding,
    digest: [u8; 32],
}
impl ResistanceCompactSeal {
    pub fn retained_capacity_bytes(&self) -> usize {
        self.binding.metadata_bytes()
    }
    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }
    pub fn validate_for(
        &self,
        context: [u8; 32],
        identity: &Identity,
        producer: &ResistanceParams,
        limits: ResistanceLimits,
        through: i64,
        queries: &[ResistanceFeatureQuery],
    ) -> Result<(), ResistanceError> {
        producer.validate()?;
        if context != self.binding.context
            || identity != &self.binding.identity
            || producer.clone().normalize() != self.binding.producer
            || limits != self.binding.limits
            || through != self.binding.through
            || queries.iter().any(|q| !self.binding.queries.contains(q))
        {
            return Err(ResistanceError::IncompatibleFeatures);
        }
        Ok(())
    }
    /// Validate once, then borrow immutable bytes for all row/query views.
    ///
    /// ```compile_fail
    /// use setups_indicators::{Identity, ResistanceCore, ResistanceParams, ResistanceLimits, ResistanceFeatureQuery, Timeframe};
    /// let id = Identity { venue: "v".into(), instrument: "i".into(), source: "s".into(), snapshot: "x".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
    /// let core = ResistanceCore::new(id, ResistanceParams::default(), ResistanceLimits::default()).unwrap();
    /// let q = ResistanceFeatureQuery { approach_distance_pct: "1".parse().unwrap(), require_divergence: true };
    /// let seal = core.compact_recording([0; 32], 60, &[q], 32768).unwrap().finish().unwrap();
    /// fn deserialize<T: serde::de::DeserializeOwned>(_: &T) {}
    /// deserialize(&seal);
    /// ```
    pub fn open<'a>(
        &'a self,
        bytes: &'a [u8],
    ) -> Result<ResistanceCompactReader<'a>, ResistanceError> {
        if bytes.len() != self.binding.rows * self.binding.row_bytes {
            return Err(ResistanceError::InvalidFeatures);
        }
        let mut hash = self.binding.hasher();
        hash.update(bytes);
        if <[u8; 32]>::from(hash.finalize()) != self.digest {
            return Err(ResistanceError::InvalidFeatures);
        }
        let reader = ResistanceCompactReader {
            binding: &self.binding,
            bytes,
        };
        for index in 0..self.binding.rows {
            let record = reader.record(index)?;
            for slot in 0..self.binding.queries.len() {
                record.assessment_at(slot)?;
            }
        }
        Ok(reader)
    }
}

#[derive(Debug)]
pub struct ResistanceCompactReader<'a> {
    binding: &'a CompactBinding,
    bytes: &'a [u8],
}
impl<'a> ResistanceCompactReader<'a> {
    pub fn record(&self, index: usize) -> Result<ResistanceCompactRecord<'a>, ResistanceError> {
        if index >= self.binding.rows {
            return Err(ResistanceError::IncompatibleFeatures);
        }
        let at = index * self.binding.row_bytes;
        let row = &self.bytes[at..at + self.binding.row_bytes];
        let close = match row[0] {
            0 if row[1..17].iter().all(|b| *b == 0) => None,
            1 => Some(Fixed::from_units(i128::from_le_bytes(
                row[1..17].try_into().expect("fixed slice"),
            ))?),
            _ => return Err(ResistanceError::InvalidFeatures),
        };
        let readiness = match row[17] {
            0 if row[18..36].iter().all(|b| *b == 0) => ResistanceReadiness::Ready,
            1 => ResistanceReadiness::Warmup {
                pivot: compact_read_quality(&row[18..27])?,
                imbalance: compact_read_quality(&row[27..36])?,
            },
            2 if row[26..36].iter().all(|b| *b == 0) => ResistanceReadiness::HistoricalGap {
                from_at: i64::from_le_bytes(row[18..26].try_into().expect("fixed slice")),
            },
            _ => return Err(ResistanceError::InvalidFeatures),
        };
        let as_of = self.binding.identity.canonical_start + (index as i64 + 1) * 60;
        if close == Some(Fixed::ZERO) {
            return Err(ResistanceError::InvalidFeatures);
        }
        match readiness {
            ResistanceReadiness::Warmup {
                pivot: Quality::Ready,
                imbalance: Quality::Ready,
            } => return Err(ResistanceError::InvalidFeatures),
            ResistanceReadiness::HistoricalGap { from_at }
                if from_at < self.binding.identity.canonical_start
                    || from_at >= as_of
                    || from_at % 60 != 0 =>
            {
                return Err(ResistanceError::InvalidFeatures);
            }
            ResistanceReadiness::Ready | ResistanceReadiness::Warmup { .. } if close.is_none() => {
                return Err(ResistanceError::InvalidFeatures);
            }
            _ => {}
        }
        Ok(ResistanceCompactRecord {
            binding: self.binding,
            row,
            as_of,
            close,
            readiness,
        })
    }
}

/// One decoded row with borrowed scope/bytes, no evidence allocation or history.
#[derive(Debug)]
pub struct ResistanceCompactRecord<'a> {
    binding: &'a CompactBinding,
    row: &'a [u8],
    as_of: i64,
    close: Option<Fixed>,
    readiness: ResistanceReadiness,
}
impl ResistanceCompactRecord<'_> {
    pub fn assess(
        &self,
        query: ResistanceFeatureQuery,
    ) -> Result<ResistanceAssessment<'_>, ResistanceError> {
        let slot = self
            .binding
            .queries
            .iter()
            .position(|q| *q == query)
            .ok_or(ResistanceError::IncompatibleFeatures)?;
        self.assessment_at(slot)
    }
    fn assessment_at(&self, slot: usize) -> Result<ResistanceAssessment<'_>, ResistanceError> {
        let query = self.binding.queries[slot];
        let at = COMPACT_COMMON_BYTES + slot * COMPACT_QUERY_BYTES;
        let score = match self.row[at] {
            0 if self.row[at + 1..at + 5].iter().all(|b| *b == 0) => None,
            1 => Some(u32::from_le_bytes(
                self.row[at + 1..at + 5].try_into().expect("fixed slice"),
            )),
            _ => return Err(ResistanceError::InvalidFeatures),
        };
        let gate = match self.row[at + 5] {
            0 => ResistanceGate::Bypassed,
            1 => ResistanceGate::Passed,
            2 => ResistanceGate::NotMatched,
            3 => ResistanceGate::Unavailable,
            _ => return Err(ResistanceError::InvalidFeatures),
        };
        if (self.readiness == ResistanceReadiness::Ready) != score.is_some()
            || (!query.require_divergence && gate != ResistanceGate::Bypassed)
            || (query.require_divergence
                && (gate == ResistanceGate::Bypassed
                    || (matches!(self.readiness, ResistanceReadiness::HistoricalGap { .. })
                        && gate != ResistanceGate::Unavailable)))
        {
            return Err(ResistanceError::InvalidFeatures);
        }
        Ok(ResistanceAssessment {
            source: AssessmentSource::Compact(self),
            query,
            score,
            gate,
        })
    }
}

fn compact_write_quality(quality: Quality, out: &mut [u8]) {
    match quality {
        Quality::Ready => {}
        Quality::Warmup { observed, required } => {
            out[0] = 1;
            out[1..5].copy_from_slice(&observed.to_le_bytes());
            out[5..9].copy_from_slice(&required.to_le_bytes());
        }
        Quality::Unavailable(reason) => {
            out[0] = match reason {
                crate::GapReason::Missing => 2,
                crate::GapReason::Incomplete => 3,
                crate::GapReason::SourceUnavailable => 4,
            }
        }
    }
}
fn compact_read_quality(bytes: &[u8]) -> Result<Quality, ResistanceError> {
    Ok(match bytes[0] {
        0 if bytes[1..].iter().all(|b| *b == 0) => Quality::Ready,
        1 => {
            let observed = u32::from_le_bytes(bytes[1..5].try_into().expect("fixed slice"));
            let required = u32::from_le_bytes(bytes[5..9].try_into().expect("fixed slice"));
            if required == 0 || observed >= required {
                return Err(ResistanceError::InvalidFeatures);
            }
            Quality::Warmup { observed, required }
        }
        2..=4 if bytes[1..].iter().all(|b| *b == 0) => Quality::Unavailable(match bytes[0] {
            2 => crate::GapReason::Missing,
            3 => crate::GapReason::Incomplete,
            _ => crate::GapReason::SourceUnavailable,
        }),
        _ => return Err(ResistanceError::InvalidFeatures),
    })
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
struct Low {
    at: i64,
    value: Fixed,
}
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
struct RayLow {
    ray: Ray,
    minimum: Low,
}
struct Running {
    pivot: ScheduledPivotHighRay,
    imbalance: ImbalanceEngine,
    lows: VecDeque<Low>,
    rays: Vec<RayLow>,
    divergences: Vec<DivergenceInput>,
}
/// No clone-on-every-minute transaction: an engine/computation error terminates
/// this preparation and drops its state. Invalid caller input is rejected before
/// mutation. Construct a new run to retry after a terminal computation failure.
pub struct ResistanceCore {
    identity: Identity,
    params: ResistanceParams,
    limits: ResistanceLimits,
    next_open_at: i64,
    historical_gap: Option<i64>,
    failure: Option<ResistanceError>,
    reserved_bytes: usize,
    running: Option<Running>,
}
impl ResistanceCore {
    /// Mint a bounded recorder before this core's first minute. The allowance
    /// covers canonical payload plus conservative 16 KiB metadata, not core
    /// state or extra caller buffer capacity. Publication/cancellation belongs
    /// to the operation owner; partial staging bytes carry no replay authority.
    /// `context` binds the owner's frozen source/options/bootstrap manifest;
    /// its truthfulness remains the input adapter's responsibility.
    ///
    /// ```compile_fail
    /// use setups_indicators::{Identity, ResistanceCore, ResistanceParams, ResistanceLimits, ResistanceFeatureQuery, Timeframe};
    /// let id = Identity { venue: "v".into(), instrument: "i".into(), source: "s".into(), snapshot: "x".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
    /// let core = ResistanceCore::new(id, ResistanceParams::default(), ResistanceLimits::default()).unwrap();
    /// let query = ResistanceFeatureQuery { approach_distance_pct: "1".parse().unwrap(), require_divergence: true };
    /// let recording = core.compact_recording([0; 32], 60, &[query], 32768).unwrap();
    /// fn deserialize<T: serde::de::DeserializeOwned>(_: &T) {}
    /// deserialize(&recording);
    /// ```
    pub fn compact_recording(
        &self,
        context: [u8; 32],
        through: i64,
        queries: &[ResistanceFeatureQuery],
        max_retained_bytes: usize,
    ) -> Result<ResistanceCompactRecording, ResistanceError> {
        let span = through
            .checked_sub(self.identity.canonical_start)
            .ok_or(Error::TimestampOverflow)?;
        if self.next_open_at != self.identity.canonical_start
            || self.failure.is_some()
            || span <= 0
            || span % 60 != 0
            || queries.is_empty()
            || queries.len() > COMPACT_MAX_QUERIES
        {
            return Err(ResistanceError::IncompatibleFeatures);
        }
        for (index, query) in queries.iter().enumerate() {
            if queries[..index].contains(query)
                || query.approach_distance_pct > self.params.approach_distance_pct
                || (query.require_divergence && !self.params.require_divergence)
            {
                return Err(ResistanceError::IncompatibleFeatures);
            }
        }
        let rows = usize::try_from(span / 60).map_err(|_| Error::ArithmeticOverflow)?;
        let row_bytes = COMPACT_COMMON_BYTES + COMPACT_QUERY_BYTES * queries.len();
        let required = rows
            .checked_mul(row_bytes)
            .and_then(|n| n.checked_add(COMPACT_METADATA_BYTES))
            .ok_or(Error::ArithmeticOverflow)?;
        if required > max_retained_bytes {
            return Err(ResistanceError::ResourceLimit {
                required,
                allowed: max_retained_bytes,
            });
        }
        let binding = CompactBinding {
            context,
            identity: self.identity.clone(),
            producer: self.params.clone(),
            limits: self.limits,
            through,
            queries: queries.to_vec(),
            rows,
            row_bytes,
        };
        if binding.metadata_bytes() > COMPACT_METADATA_BYTES {
            return Err(ResistanceError::ResourceLimit {
                required: binding.metadata_bytes(),
                allowed: COMPACT_METADATA_BYTES,
            });
        }
        let hash = binding.hasher();
        Ok(ResistanceCompactRecording {
            binding,
            hash,
            written: 0,
            failed: false,
        })
    }
    pub fn new(
        identity: Identity,
        params: ResistanceParams,
        limits: ResistanceLimits,
    ) -> Result<Self, ResistanceError> {
        identity.validate()?;
        params.validate()?;
        if identity.timeframe != Timeframe::MINUTE
            || limits.max_retained_bytes == 0
            || limits.max_retained_bytes > 128 * 1024 * 1024
            || limits.max_evidence_items == 0
            || limits.max_evidence_items > 131_072
        {
            return Err(Error::InvalidParams.into());
        }
        let params = params.normalize();
        let identity = identity.bound_allocations();
        let capacities = Self::capacities(&params, limits)?;
        Self::new_reserved(identity, params, limits, capacities)
    }

    pub fn required_capacity_bytes(params: &ResistanceParams, limits: ResistanceLimits) -> Result<usize, ResistanceError> {
        params.validate()?;
        Self::capacities(&params.clone().normalize(), limits).map(|c| c.0)
    }

    fn capacities(params: &ResistanceParams, limits: ResistanceLimits) -> Result<(usize, usize, usize), ResistanceError> {
        let low_count = (params.pivot.right_minutes + params.pivot_confirmation_minutes) as usize;
        let ray_cap = limits.pivot.capacity()?;
        let window = params.pivot.window()?;
        let imbalance_cap = limits.imbalance.capacity()?;
        // Includes fixed-size engine slots, bounded identity strings, all three
        // pivot copies, minima, and worst-case VecDeque growth in divergence.
        let mut reserved = size_of::<Self>()
            + size_of::<Running>()
            + 4096
            + 2 * window * size_of::<Bar>()
            + 3 * ray_cap * size_of::<Ray>()
            + ray_cap * size_of::<RayLow>()
            + low_count * size_of::<Low>()
            + size_of::<ImbalanceEngine>()
            + imbalance_cap * 256;
        if params.require_divergence {
            reserved += params.divergence_timeframes.len()
                * (size_of::<DivergenceInput>()
                    + WaveDivergence::capacity_budget_bytes(params.divergence)
                    + 1024);
        }
        if reserved > limits.max_retained_bytes {
            return Err(ResistanceError::ResourceLimit {
                required: reserved,
                allowed: limits.max_retained_bytes,
            });
        }
        Ok((reserved, low_count, ray_cap))
    }

    fn new_reserved(identity: Identity, params: ResistanceParams, limits: ResistanceLimits, (reserved, low_count, ray_cap): (usize, usize, usize)) -> Result<Self, ResistanceError> {
        let divergences = if params.require_divergence {
            params
                .divergence_timeframes
                .iter()
                .map(|&tf| DivergenceInput::new(&identity, tf, params.divergence))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            Vec::new()
        };
        let running = Running {
            pivot: ScheduledPivotHighRay::new(
                identity.clone(),
                params.pivot,
                limits.pivot,
                params.pivot_confirmation_minutes,
            )?,
            imbalance: ImbalanceEngine::with_limits(
                params.imbalance_timeframes.clone(),
                params.imbalance_min_width_percent,
                limits.imbalance,
            )?,
            lows: VecDeque::with_capacity(low_count),
            rays: Vec::with_capacity(ray_cap),
            divergences,
        };
        Ok(Self {
            next_open_at: identity.canonical_start,
            identity,
            params,
            limits,
            historical_gap: None,
            failure: None,
            reserved_bytes: reserved,
            running: Some(running),
        })
    }
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    pub fn params(&self) -> &ResistanceParams {
        &self.params
    }
    pub fn next_open_at(&self) -> i64 {
        self.next_open_at
    }
    /// Last processed interval only. No input has been observed at the origin;
    /// querying or restoring this summary never advances any engine or cursor.
    pub fn readiness_summary(
        &self,
    ) -> Result<Option<(ResistanceReadiness, ResistanceGate)>, ResistanceError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        Ok((self.next_open_at > self.identity.canonical_start).then(|| self.current_readiness()))
    }
    fn current_readiness(&self) -> (ResistanceReadiness, ResistanceGate) {
        if let Some(from_at) = self.historical_gap {
            return (
                ResistanceReadiness::HistoricalGap { from_at },
                if self.params.require_divergence {
                    ResistanceGate::Unavailable
                } else {
                    ResistanceGate::Bypassed
                },
            );
        }
        let run = self.running.as_ref().expect("nonterminated preparation");
        let pivot = run.pivot.quality();
        let imbalance = run.imbalance.quality();
        let readiness = if pivot == Quality::Ready && imbalance == Quality::Ready {
            ResistanceReadiness::Ready
        } else {
            ResistanceReadiness::Warmup { pivot, imbalance }
        };
        (
            readiness,
            divergence_gate_from(
                self.params.require_divergence,
                run.divergences
                    .iter()
                    .map(|slot| (slot.quality, slot.active.as_ref())),
            ),
        )
    }
    /// Capacity-based retained upper bound, not RSS. Fixed metadata is charged
    /// conservatively; variable queues use actual allocation capacities.
    pub fn retained_capacity_bytes(&self) -> usize {
        let Some(run) = &self.running else {
            return size_of::<Self>() + 2048;
        };
        size_of::<Self>()
            + size_of::<Running>()
            + 4096
            + run.pivot.retained_capacity_bytes()
            + run.imbalance.retained_capacity_bytes()
            + run.lows.capacity() * size_of::<Low>()
            + run.rays.capacity() * size_of::<RayLow>()
            + run.divergences.capacity() * size_of::<DivergenceInput>()
            + run
                .divergences
                .iter()
                .map(|slot| match &slot.run {
                    VersionedDivergence::Waves(waves) => waves.retained_capacity_bytes() + 1024,
                    VersionedDivergence::Peaks(_) => unreachable!("pinned v2"),
                })
                .sum::<usize>()
    }

    /// Worst-case reservation checked before constructing the engine group.
    pub fn reserved_capacity_bytes(&self) -> usize {
        self.reserved_bytes
    }

    /// Same causal step, with opaque provenance for borrowed grouped consumers.
    /// Configure the core's band as the maximum admitted search envelope.
    pub fn step_shared(
        &mut self,
        open_at: i64,
        input: Option<ResistanceHlc>,
    ) -> Result<ResistancePreparedFrame, ResistanceError> {
        self.step(open_at, input)
            .map(|frame| ResistancePreparedFrame { frame })
    }

    /// A None is an absent REAL candle, including verified no_trade under v1.
    /// A forward timestamp jump also latches historical_gap at the first missed
    /// minute. Duplicate/out-of-order and invalid prices are caller errors.
    pub fn step(
        &mut self,
        open_at: i64,
        input: Option<ResistanceHlc>,
    ) -> Result<ResistanceFrame, ResistanceError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let close_at = open_at.checked_add(60).ok_or(Error::TimestampOverflow)?;
        crate::validate_interval(open_at, close_at, Timeframe::MINUTE)?;
        if open_at < self.next_open_at {
            return Err(Error::NonContiguous {
                expected: self.next_open_at,
                actual: open_at,
            }
            .into());
        }
        if let Some(hlc) = input {
            hlc.validate()?;
        }
        if open_at > self.next_open_at || input.is_none() {
            self.historical_gap.get_or_insert(self.next_open_at);
            self.running = None;
        }
        if self.historical_gap.is_some() {
            self.next_open_at = close_at;
            let (readiness, divergence_gate) = self.current_readiness();
            return Ok(ResistanceFrame {
                identity: self.identity.clone(),
                params: self.params.clone(),
                version: 1,
                pivot_version: 2,
                imbalance_version: 1,
                divergence_version: self.params.require_divergence.then_some(2),
                as_of: close_at,
                close: input.map(|hlc| hlc.close),
                score: None,
                readiness,
                divergence_gate,
                rays: Vec::new(),
                imbalances: Vec::new(),
                divergences: Vec::new(),
            });
        }
        let result = self.advance(open_at, close_at, input.expect("real contiguous input"));
        match result {
            Ok(frame) => {
                self.next_open_at = close_at;
                Ok(frame)
            }
            Err(error) => {
                self.running = None;
                self.failure = Some(error.clone());
                Err(error)
            }
        }
    }

    fn advance(
        &mut self,
        at: i64,
        end: i64,
        hlc: ResistanceHlc,
    ) -> Result<ResistanceFrame, ResistanceError> {
        let run = self.running.as_mut().expect("nonterminated preparation");
        let capacity =
            (self.params.pivot.right_minutes + self.params.pivot_confirmation_minutes) as usize;
        if run.lows.len() == capacity {
            run.lows.pop_front();
        }
        run.lows.push_back(Low { at, value: hlc.low });
        for tracked in &mut run.rays {
            if hlc.low < tracked.minimum.value {
                tracked.minimum = Low { at, value: hlc.low };
            }
        }
        let pivot = run.pivot.step(Bar {
            open_at: at,
            close_at: end,
            high: hlc.high,
            close: hlc.close,
        })?;
        for event in pivot.events {
            match event {
                RayEvent::Ended { ray, .. } => run.rays.retain(|tracked| tracked.ray.id != ray.id),
                RayEvent::Confirmed(ray) => {
                    let minimum = run
                        .lows
                        .iter()
                        .filter(|low| low.at > ray.anchor_at)
                        .min_by_key(|low| low.value)
                        .copied()
                        .ok_or(Error::InvalidTimestamp)?;
                    run.rays.push(RayLow { ray, minimum });
                }
            }
        }
        // The core applies fills before exposing active pieces to this scorer.
        drop(run.imbalance.step(at, Some((hlc.high, hlc.low)))?);
        for slot in &mut run.divergences {
            slot.step(at, end, hlc)?;
        }
        let mut rays = Vec::new();
        for tracked in &run.rays {
            if in_band(
                tracked.ray.price,
                hlc.close,
                self.params.approach_distance_pct,
            )? {
                check_items(rays.len() + 1, self.limits.max_evidence_items)?;
                rays.push(ray_evidence(*tracked, end)?);
            }
        }
        let mut roots = BTreeMap::<[u8; 32], ResistanceImbalanceEvidence>::new();
        let mut fragment_count = 0;
        let approach_distance_pct = self.params.approach_distance_pct;
        for segment in run.imbalance.active_filtered(|direction, lower, upper| {
            if direction != Direction::Bearish {
                return Ok(false);
            }
            part_in_band(lower, upper, hlc.close, approach_distance_pct)
        }) {
            let segment = segment?;
            let id: [u8; 32] = Sha256::digest(
                serde_json::to_vec(&(
                    &self.identity,
                    &segment.timeframe,
                    segment.direction,
                    segment.start_at,
                    segment.original_lower,
                    segment.original_upper,
                ))
                .expect("typed root identity"),
            )
            .into();
            fragment_count += 1;
            check_items(rays.len() + fragment_count, self.limits.max_evidence_items)?;
            let part = ResistanceImbalancePart {
                id: segment.id,
                lower: segment.lower,
                upper: segment.upper,
            };
            if let Some(root) = roots.get_mut(&id) {
                root.contributing_fragments += 1;
                root.parts.push(part);
            } else {
                check_items(rays.len() + roots.len() + 1, self.limits.max_evidence_items)?;
                roots.insert(
                    id,
                    ResistanceImbalanceEvidence {
                        root_id: hex(id),
                        timeframe: segment.timeframe,
                        direction: segment.direction,
                        start_at: segment.start_at,
                        original_lower: segment.original_lower,
                        original_upper: segment.original_upper,
                        contributing_fragments: 1,
                        parts: vec![part],
                    },
                );
            }
        }
        let divergences: Vec<_> = run
            .divergences
            .iter()
            .map(|slot| ResistanceDivergenceEvidence {
                timeframe: slot.timeframe,
                quality: slot.quality,
                active: slot.active.clone(),
            })
            .collect();
        check_items(
            rays.len() + fragment_count + divergences.len(),
            self.limits.max_evidence_items,
        )?;
        let (readiness, divergence_gate) = self.current_readiness();
        let ready = readiness == ResistanceReadiness::Ready;
        let score = if ready {
            Some(
                rays.iter()
                    .map(|e| e.drawdown_score + e.age_score)
                    .sum::<u32>()
                    + roots.len() as u32,
            )
        } else {
            None
        };
        Ok(ResistanceFrame {
            identity: self.identity.clone(),
            params: self.params.clone(),
            version: 1,
            pivot_version: 2,
            imbalance_version: 1,
            divergence_version: self.params.require_divergence.then_some(2),
            as_of: end,
            close: Some(hlc.close),
            score,
            readiness,
            divergence_gate,
            rays,
            imbalances: roots.into_values().collect(),
            divergences,
        })
    }

    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, ResistanceError> {
        self.encode_checkpoint_with::<false>()
    }

    /// Opt-in v3 core representation, used by detector checkpoint v3 only.
    pub fn encode_compact_checkpoint(&self) -> Result<Vec<u8>, ResistanceError> {
        self.encode_checkpoint_with::<true>()
    }

    fn encode_checkpoint_with<const COMPACT: bool>(&self) -> Result<Vec<u8>, ResistanceError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let running = self
            .running
            .as_ref()
            .map(|run| {
                Ok::<_, Error>(StoredRunning::<COMPACT> {
                    pivot: crate::checkpoint::PivotBytes(run.pivot.encode_checkpoint_with::<COMPACT>()?),
                    imbalance: run.imbalance.encode_checkpoint()?,
                    lows: run.lows.iter().copied().collect(),
                    rays: run.rays.clone(),
                    divergences: run
                        .divergences
                        .iter()
                        .map(|slot| {
                            Ok(StoredDivergence {
                                timeframe: slot.timeframe,
                                start: slot.start,
                                end: slot.end,
                                pending: slot.pending,
                                quality: slot.quality,
                                active: slot.active.clone(),
                                run: slot.run.encode_checkpoint()?,
                            })
                        })
                        .collect::<Result<_, Error>>()?,
                })
            })
            .transpose()?;
        Ok(crate::checkpoint::encode_version(
            DEFINITION,
            StoredCore::<COMPACT> {
                identity: self.identity.clone(),
                params: self.params.clone(),
                limits: self.limits,
                next_open_at: self.next_open_at,
                historical_gap: self.historical_gap,
                running,
            },
            crate::checkpoint::pivot_format::<COMPACT>(),
        )?)
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        identity: &Identity,
        params: ResistanceParams,
        limits: ResistanceLimits,
    ) -> Result<Self, ResistanceError> {
        Self::from_checkpoint_with::<false>(bytes, identity, params, limits)
    }

    pub fn from_compact_checkpoint(
        bytes: &[u8], identity: &Identity, params: ResistanceParams, limits: ResistanceLimits,
    ) -> Result<Self, ResistanceError> {
        Self::from_checkpoint_with::<true>(bytes, identity, params, limits)
    }

    fn from_checkpoint_with<const COMPACT: bool>(
        bytes: &[u8], identity: &Identity, params: ResistanceParams, limits: ResistanceLimits,
    ) -> Result<Self, ResistanceError> {
        let state: StoredCore<COMPACT> = crate::checkpoint::decode_version(bytes, DEFINITION, crate::checkpoint::pivot_format::<COMPACT>())?;
        params.validate()?;
        let params = params.normalize();
        if state.identity != *identity || state.params != params || state.limits != limits {
            return Err(Error::IncompatibleCheckpoint.into());
        }
        let mut core = Self::new(identity.clone(), params, limits)?;
        if state.next_open_at < identity.canonical_start || state.next_open_at % 60 != 0 {
            return Err(Error::InvalidCheckpoint.into());
        }
        core.next_open_at = state.next_open_at;
        if let Some(gap) = state.historical_gap {
            if gap < identity.canonical_start
                || gap >= state.next_open_at
                || gap % 60 != 0
                || state.running.is_some()
            {
                return Err(Error::InvalidCheckpoint.into());
            }
            core.historical_gap = Some(gap);
            core.running = None;
            return Ok(core);
        }
        let saved = state.running.ok_or(Error::InvalidCheckpoint)?;
        let run = core.running.as_mut().expect("new preparation");
        run.pivot = ScheduledPivotHighRay::from_checkpoint_with::<COMPACT>(
            &saved.pivot.0,
            identity,
            core.params.pivot,
            limits.pivot,
            core.params.pivot_confirmation_minutes,
        )?;
        run.imbalance = ImbalanceEngine::from_checkpoint(
            &saved.imbalance,
            core.params.imbalance_timeframes.clone(),
            core.params.imbalance_min_width_percent,
            limits.imbalance,
        )?;
        let inputs = (i128::from(state.next_open_at) - i128::from(identity.canonical_start)) / 60;
        let length = inputs.min(i128::from(
            core.params.pivot.right_minutes + core.params.pivot_confirmation_minutes,
        )) as usize;
        if run.pivot.cursor().next_open_at != state.next_open_at
            || run.imbalance.through_at() != (inputs > 0).then_some(state.next_open_at)
            || run.imbalance.first_open_at() != (inputs > 0).then_some(identity.canonical_start)
            || saved.lows.len() != length
            || saved.rays.len() != run.pivot.active_rays().len()
            || saved.divergences.len() != run.divergences.len()
        {
            return Err(Error::InvalidCheckpoint.into());
        }
        let first = state
            .next_open_at
            .checked_sub(length as i64 * 60)
            .ok_or(Error::InvalidCheckpoint)?;
        for (i, low) in saved.lows.iter().enumerate() {
            if low.at != first + i as i64 * 60 || low.value == Fixed::ZERO {
                return Err(Error::InvalidCheckpoint.into());
            }
        }
        for (tracked, ray) in saved.rays.iter().zip(run.pivot.active_rays()) {
            let min = tracked.minimum;
            if tracked.ray != *ray
                || min.at <= ray.anchor_at
                || min.at >= state.next_open_at
                || min.at % 60 != 0
                || min.value == Fixed::ZERO
                || min.value >= ray.price
            {
                return Err(Error::InvalidCheckpoint.into());
            }
            let suffix = saved
                .lows
                .iter()
                .filter(|low| low.at > ray.anchor_at)
                .min_by_key(|low| low.value);
            if let Some(suffix) = suffix {
                if min.value > suffix.value
                    || (ray.anchor_at >= first && min != *suffix)
                    || (min.at >= first
                        && saved.lows.get(((min.at - first) / 60) as usize) != Some(&min))
                {
                    return Err(Error::InvalidCheckpoint.into());
                }
            }
        }
        run.lows.extend(saved.lows);
        run.rays.extend(saved.rays);
        for (slot, saved) in run.divergences.iter_mut().zip(saved.divergences) {
            if saved.timeframe != slot.timeframe
                || saved.start < slot.start
                || saved.end != slot.timeframe.boundary_after(saved.start, 1)?
                || (state.next_open_at > slot.start
                    && (saved.start > state.next_open_at || saved.end <= state.next_open_at))
                || (state.next_open_at <= slot.start && saved.start != slot.start)
                || saved.pending.is_some() != (state.next_open_at > saved.start)
            {
                return Err(Error::InvalidCheckpoint.into());
            }
            if let Some(pending) = saved.pending {
                pending.validate().map_err(|_| Error::InvalidCheckpoint)?;
            }
            let derived = Identity {
                timeframe: slot.timeframe,
                canonical_start: slot.start,
                ..identity.clone()
            };
            let restored = VersionedDivergence::from_checkpoint(
                2,
                &saved.run,
                &derived,
                core.params.divergence,
            )?;
            let VersionedDivergence::Waves(waves) = &restored else {
                unreachable!("pinned v2")
            };
            if waves.cursor().next_open_at != saved.start
                || waves.quality() != saved.quality
                || waves.active_zone() != saved.active.as_ref()
            {
                return Err(Error::InvalidCheckpoint.into());
            }
            slot.run = restored;
            slot.start = saved.start;
            slot.end = saved.end;
            slot.pending = saved.pending;
            slot.quality = saved.quality;
            slot.active = saved.active;
        }
        Ok(core)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredCore<const COMPACT: bool> {
    identity: Identity,
    params: ResistanceParams,
    limits: ResistanceLimits,
    next_open_at: i64,
    historical_gap: Option<i64>,
    running: Option<StoredRunning<COMPACT>>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRunning<const COMPACT: bool> {
    pivot: crate::checkpoint::PivotBytes<COMPACT>,
    imbalance: Vec<u8>,
    lows: Vec<Low>,
    rays: Vec<RayLow>,
    divergences: Vec<StoredDivergence>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredDivergence {
    timeframe: Timeframe,
    start: i64,
    end: i64,
    pending: Option<ResistanceHlc>,
    quality: Quality,
    active: Option<DivergenceZone>,
    run: Vec<u8>,
}

fn check_items(required: usize, allowed: usize) -> Result<(), ResistanceError> {
    if required > allowed {
        return Err(ResistanceError::ResourceLimit { required, allowed });
    }
    Ok(())
}
fn hex(hash: [u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(64);
    for byte in hash {
        result.push(HEX[(byte >> 4) as usize] as char);
        result.push(HEX[(byte & 15) as usize] as char);
    }
    result
}
fn in_band(price: Fixed, close: Fixed, pct: Fixed) -> Result<bool, Error> {
    if price <= close {
        return Ok(false);
    }
    let left = (price.units() - close.units())
        .checked_mul(100 * Fixed::SCALE)
        .ok_or(Error::ArithmeticOverflow)?;
    let right = close
        .units()
        .checked_mul(pct.units())
        .ok_or(Error::ArithmeticOverflow)?;
    Ok(left <= right)
}
fn part_in_band(lower: Fixed, upper: Fixed, close: Fixed, pct: Fixed) -> Result<bool, Error> {
    if upper <= close || (lower > close && !in_band(lower, close, pct)?) {
        return Ok(false);
    }
    Ok(pct != Fixed::ZERO)
}
fn divergence_gate(required: bool, slots: &[ResistanceDivergenceEvidence]) -> ResistanceGate {
    divergence_gate_from(
        required,
        slots
            .iter()
            .map(|slot| (slot.quality, slot.active.as_ref())),
    )
}
fn divergence_gate_from<'a>(
    required: bool,
    slots: impl Iterator<Item = (Quality, Option<&'a DivergenceZone>)>,
) -> ResistanceGate {
    if !required {
        return ResistanceGate::Bypassed;
    }
    let mut all_ready = true;
    for (quality, active) in slots {
        if active.is_some_and(|zone| zone.direction == Direction::Bearish && zone.end_at.is_none())
        {
            return ResistanceGate::Passed;
        }
        all_ready &= quality == Quality::Ready;
    }
    if all_ready {
        ResistanceGate::NotMatched
    } else {
        ResistanceGate::Unavailable
    }
}
fn ray_evidence(tracked: RayLow, at: i64) -> Result<ResistanceRayEvidence, Error> {
    let h = tracked.ray.price.units();
    let drop = h
        .checked_sub(tracked.minimum.value.units())
        .ok_or(Error::InvalidPrice)?;
    let percent_numerator = drop.checked_mul(100).ok_or(Error::ArithmeticOverflow)?;
    let threshold = |percent| h.checked_mul(percent).ok_or(Error::ArithmeticOverflow);
    let drawdown_score = if percent_numerator >= threshold(70)? {
        3
    } else if percent_numerator >= threshold(50)? {
        2
    } else {
        1
    };
    let age_seconds = at
        .checked_sub(tracked.ray.anchor_at)
        .ok_or(Error::TimestampOverflow)?;
    Ok(ResistanceRayEvidence {
        ray: tracked.ray,
        minimum_low: tracked.minimum.value,
        minimum_low_at: tracked.minimum.at,
        drawdown_percent: Fixed::from_units(crate::fixed::divide_even(
            percent_numerator
                .checked_mul(Fixed::SCALE)
                .ok_or(Error::ArithmeticOverflow)?,
            h,
        )?)?,
        age_seconds,
        drawdown_score,
        age_score: u32::from(age_seconds >= 7 * 86400),
    })
}

struct DivergenceInput {
    timeframe: Timeframe,
    start: i64,
    end: i64,
    pending: Option<ResistanceHlc>,
    quality: Quality,
    active: Option<DivergenceZone>,
    run: VersionedDivergence,
}
impl DivergenceInput {
    fn new(
        source: &Identity,
        timeframe: Timeframe,
        params: DivergenceParams,
    ) -> Result<Self, Error> {
        let (open, end) = bucket(timeframe, source.canonical_start)?;
        let start = if open == source.canonical_start {
            open
        } else {
            end
        };
        let identity = Identity {
            timeframe,
            canonical_start: start,
            ..source.clone()
        };
        Ok(Self {
            timeframe,
            start,
            end: timeframe.boundary_after(start, 1)?,
            pending: None,
            quality: Quality::Warmup {
                observed: 0,
                required: params.length + 1,
            },
            active: None,
            run: VersionedDivergence::new(2, identity, params)?,
        })
    }
    fn step(&mut self, at: i64, end: i64, hlc: ResistanceHlc) -> Result<(), Error> {
        if at < self.start {
            return Ok(());
        }
        self.pending = Some(match self.pending {
            None => hlc,
            Some(old) => ResistanceHlc {
                high: old.high.max(hlc.high),
                low: old.low.min(hlc.low),
                close: hlc.close,
            },
        });
        if end == self.end {
            let bar = self.pending.take().expect("complete real aggregate");
            let frame =
                self.run
                    .step(self.start, self.end, Some((bar.high, bar.low, bar.close)))?;
            self.quality = frame.quality;
            self.active = frame.active;
            self.start = self.end;
            self.end = self.timeframe.boundary_after(self.start, 1)?;
        }
        Ok(())
    }
}

fn timeframe_index(tf: Timeframe) -> Option<usize> {
    match tf {
        Timeframe::UtcCalendarMonth => Some(11),
        Timeframe::MONDAY_WEEK => Some(10),
        Timeframe::Fixed {
            seconds,
            alignment_offset_seconds: 0,
        } => [60, 120, 300, 600, 900, 1800, 3600, 7200, 14400, 86400]
            .iter()
            .position(|&s| s == seconds),
        _ => None,
    }
}
pub(crate) fn bucket(tf: Timeframe, at: i64) -> Result<(i64, i64), Error> {
    let open = match tf {
        Timeframe::Fixed {
            seconds,
            alignment_offset_seconds,
        } => {
            let s = i64::from(seconds);
            let offset = i64::from(alignment_offset_seconds);
            at.checked_sub((at.rem_euclid(s) - offset).rem_euclid(s))
                .ok_or(Error::TimestampOverflow)?
        }
        Timeframe::UtcCalendarMonth => {
            let day = DateTime::from_timestamp(at, 0).ok_or(Error::InvalidTimestamp)?;
            day.date_naive()
                .with_day(1)
                .and_then(|d| d.and_hms_opt(0, 0, 0))
                .ok_or(Error::InvalidTimestamp)?
                .and_utc()
                .timestamp()
        }
    };
    Ok((open, tf.boundary_after(open, 1)?))
}

#[cfg(test)]
mod assessment_metadata_tests {
    use super::*;

    #[test]
    fn ready_scalar_cannot_override_malformed_frame_metadata_or_evidence() {
        let identity = Identity {
            venue: "venue".into(),
            instrument: "TEST".into(),
            source: "canonical".into(),
            snapshot: "frozen".into(),
            timeframe: Timeframe::MINUTE,
            canonical_start: 0,
        };
        let params = ResistanceParams {
            require_divergence: false,
            ..Default::default()
        };
        let mut core =
            ResistanceCore::new(identity, params.clone(), ResistanceLimits::default()).unwrap();
        let frame = core
            .step_shared(
                0,
                Some(ResistanceHlc {
                    high: "100".parse().unwrap(),
                    low: "90".parse().unwrap(),
                    close: "95".parse().unwrap(),
                }),
            )
            .unwrap();
        let query = ResistanceFeatureQuery {
            approach_distance_pct: params.approach_distance_pct,
            require_divergence: false,
        };
        assert!(frame.assess(query).is_ok());
        assert!(std::mem::size_of::<ResistanceAssessment<'_>>() <= 128);
        // Only this private module can fabricate a producer capability. Public
        // callers cannot wrap mutable/decoded ResistanceFrame data this way.
        for field in ["version", "pivot", "time", "gate", "scalar", "divergence"] {
            let mut fabricated = ResistancePreparedFrame {
                frame: frame.frame().clone(),
            };
            match field {
                "version" => fabricated.frame.version = 2,
                "pivot" => fabricated.frame.pivot_version = 1,
                "time" => fabricated.frame.as_of = 61,
                "gate" => fabricated.frame.divergence_gate = ResistanceGate::Passed,
                "scalar" => {
                    fabricated.frame.readiness = ResistanceReadiness::Ready;
                    fabricated.frame.score = Some(99);
                }
                _ => fabricated.frame.divergence_version = Some(2),
            }
            assert!(
                matches!(
                    fabricated.assess(query),
                    Err(ResistanceError::InvalidFeatures)
                ),
                "{field}"
            );
        }
    }
}

#[cfg(test)]
mod compact_assessment_tests {
    use super::*;

    fn core() -> ResistanceCore {
        ResistanceCore::new(
            Identity {
                venue: "v".into(),
                instrument: "i".into(),
                source: "s".into(),
                snapshot: "frozen".into(),
                timeframe: Timeframe::MINUTE,
                canonical_start: 0,
            },
            ResistanceParams {
                approach_distance_pct: "150".parse().unwrap(),
                pivot: PivotParams {
                    left_minutes: 1,
                    right_minutes: 1,
                },
                pivot_confirmation_minutes: 1,
                imbalance_timeframes: vec!["2h".into(), "15m".into()],
                divergence_timeframes: vec![
                    Timeframe::Fixed {
                        seconds: 120,
                        alignment_offset_seconds: 0,
                    },
                    Timeframe::MINUTE,
                ],
                divergence: DivergenceParams {
                    length: 3,
                    left_bars: 1,
                    right_bars: 1,
                    max_lag: 0,
                    max_distance: 20,
                    min_multiplicity: 1,
                },
                ..Default::default()
            },
            ResistanceLimits::default(),
        )
        .unwrap()
    }
    fn queries() -> [ResistanceFeatureQuery; 4] {
        [(100, false), (150, false), (100, true), (150, true)].map(|(band, require_divergence)| {
            ResistanceFeatureQuery {
                approach_distance_pct: band.to_string().parse().unwrap(),
                require_divergence,
            }
        })
    }
    fn hlc(index: usize) -> ResistanceHlc {
        let close = 80 + index % 17;
        ResistanceHlc {
            high: (close + 3).to_string().parse().unwrap(),
            low: (close - 3).to_string().parse().unwrap(),
            close: close.to_string().parse().unwrap(),
        }
    }
    fn single() -> (ResistanceCompactSeal, Vec<u8>) {
        let mut core = core();
        let mut recording = core
            .compact_recording([7; 32], 60, &queries(), 32768)
            .unwrap();
        let mut bytes = vec![0; recording.row_bytes()];
        recording
            .write(&core.step_shared(0, Some(hlc(0))).unwrap(), &mut bytes)
            .unwrap();
        (recording.finish().unwrap(), bytes)
    }
    fn rehash(seal: &mut ResistanceCompactSeal, bytes: &[u8]) {
        let mut hash = seal.binding.hasher();
        hash.update(bytes);
        seal.digest = hash.finalize().into();
    }

    #[test]
    fn compact_native_parity_ready_warmup_gap_all_queries_and_normalization() {
        let mut core = core();
        let params = core.params().clone();
        let identity = core.identity().clone();
        let limits = core.limits;
        let queries = queries();
        let rows = 420;
        let through = rows as i64 * 60;
        let mut recording = core
            .compact_recording([7; 32], through, &queries, 128 * 1024)
            .unwrap();
        assert_eq!(recording.row_bytes(), 60);
        assert_eq!(recording.rows(), rows);
        let metadata = recording.retained_capacity_bytes();
        assert!(metadata <= COMPACT_METADATA_BYTES);
        let mut bytes = vec![0; recording.rows() * recording.row_bytes()];
        let mut expected = Vec::new();
        for index in 0..rows {
            let frame = core
                .step_shared(index as i64 * 60, (index != 400).then(|| hlc(index)))
                .unwrap();
            let values = queries.map(|query| {
                let assessment = frame.assess(query).unwrap();
                (assessment.score(), assessment.divergence_gate())
            });
            expected.push((
                frame.frame().as_of,
                frame.frame().close,
                frame.frame().readiness.clone(),
                values,
            ));
            recording
                .write(&frame, &mut bytes[index * 60..(index + 1) * 60])
                .unwrap();
            assert_eq!(recording.retained_capacity_bytes(), metadata);
        }
        let seal = recording.finish().unwrap();
        drop(core);
        let mut permuted = params.clone();
        permuted.imbalance_timeframes.reverse();
        permuted.divergence_timeframes.reverse();
        seal.validate_for([7; 32], &identity, &permuted, limits, through, &queries)
            .unwrap();
        let reader = seal.open(&bytes).unwrap();
        let mut warmup = false;
        let mut ready = false;
        let mut gap_absent = false;
        let mut gap_present = false;
        let mut gate_unavailable = false;
        let mut gate_known = false;
        for (index, (as_of, close, readiness, values)) in expected.iter().enumerate() {
            let record = reader.record(index).unwrap();
            for (slot, query) in queries.iter().copied().enumerate() {
                let assessment = record.assess(query).unwrap();
                assert_eq!(assessment.identity(), &identity);
                assert_eq!(assessment.as_of(), *as_of);
                assert_eq!(assessment.close(), *close);
                assert_eq!(assessment.readiness(), readiness);
                assert_eq!(
                    (assessment.score(), assessment.divergence_gate()),
                    values[slot]
                );
                let mut candidate = permuted.clone();
                candidate.approach_distance_pct = query.approach_distance_pct;
                candidate.require_divergence = query.require_divergence;
                if !query.require_divergence {
                    candidate.divergence.length = 9;
                    candidate.divergence_timeframes = vec![Timeframe::UtcCalendarMonth];
                }
                assessment.validate_for(&identity, &candidate).unwrap();
                assert!(matches!(
                    assessment.materialize(&candidate),
                    Err(ResistanceError::IncompatibleFeatures)
                ));
                gate_unavailable |= query.require_divergence
                    && assessment.divergence_gate() == ResistanceGate::Unavailable;
                gate_known |= query.require_divergence
                    && assessment.divergence_gate() == ResistanceGate::NotMatched;
                let mut wrong = candidate;
                wrong.pivot_confirmation_minutes += 1;
                assert!(assessment.validate_for(&identity, &wrong).is_err());
            }
            warmup |= matches!(readiness, ResistanceReadiness::Warmup { .. });
            ready |= *readiness == ResistanceReadiness::Ready;
            gap_absent |=
                matches!(readiness, ResistanceReadiness::HistoricalGap { .. }) && close.is_none();
            gap_present |=
                matches!(readiness, ResistanceReadiness::HistoricalGap { .. }) && close.is_some();
        }
        assert!(warmup && ready && gap_absent && gap_present && gate_unavailable && gate_known);
        assert!(reader.record(rows).is_err());
        assert!(
            reader
                .record(0)
                .unwrap()
                .assess(ResistanceFeatureQuery {
                    approach_distance_pct: "75".parse().unwrap(),
                    require_divergence: false
                })
                .is_err()
        );
        assert!(!std::mem::needs_drop::<ResistanceCompactReader<'_>>());
        assert!(!std::mem::needs_drop::<ResistanceCompactRecord<'_>>());
        assert!(size_of::<ResistanceAssessment<'_>>() <= 128);
    }

    #[test]
    fn compact_scope_and_byte_tampering_fail_closed() {
        let core = core();
        let (seal, bytes) = single();
        let queries = queries();
        seal.validate_for(
            [7; 32],
            core.identity(),
            core.params(),
            core.limits,
            60,
            &queries,
        )
        .unwrap();
        let mut identity = core.identity().clone();
        identity.snapshot.push('x');
        assert!(
            seal.validate_for([7; 32], &identity, core.params(), core.limits, 60, &queries)
                .is_err()
        );
        let mut params = core.params().clone();
        params.divergence.length += 1;
        assert!(
            seal.validate_for([7; 32], core.identity(), &params, core.limits, 60, &queries)
                .is_err()
        );
        let mut limits = core.limits;
        limits.max_evidence_items += 1;
        assert!(
            seal.validate_for(
                [7; 32],
                core.identity(),
                core.params(),
                limits,
                60,
                &queries
            )
            .is_err()
        );
        assert!(
            seal.validate_for(
                [7; 32],
                core.identity(),
                core.params(),
                core.limits,
                120,
                &queries
            )
            .is_err()
        );
        assert!(
            seal.validate_for(
                [8; 32],
                core.identity(),
                core.params(),
                core.limits,
                60,
                &queries
            )
            .is_err()
        );
        assert!(
            seal.validate_for(
                [7; 32],
                core.identity(),
                core.params(),
                core.limits,
                60,
                &[ResistanceFeatureQuery {
                    approach_distance_pct: "75".parse().unwrap(),
                    require_divergence: false
                }]
            )
            .is_err()
        );
        for at in 0..bytes.len() {
            let mut altered = bytes.clone();
            altered[at] ^= 1;
            assert!(seal.open(&altered).is_err(), "byte {at}");
        }
        assert!(seal.open(&bytes[..bytes.len() - 1]).is_err());
        let mut longer = bytes.clone();
        longer.push(0);
        assert!(seal.open(&longer).is_err());
        let (mut other, _) = single();
        other.binding.limits.max_evidence_items += 1;
        assert!(other.open(&bytes).is_err());
    }

    #[test]
    fn compact_decoder_rejects_malformed_rows_even_with_private_test_only_rehash() {
        for case in 0..12 {
            let (mut seal, mut bytes) = single();
            match case {
                0 => bytes[0] = 2,
                1 => bytes[1..17].fill(0),
                2 => {
                    bytes[0] = 0;
                    bytes[1..17].fill(0);
                }
                3 => bytes[17] = 9,
                4 => bytes[18] = 8,
                5 => bytes[23..27].fill(0),
                6 => {
                    bytes[17] = 2;
                    bytes[18..36].fill(0);
                    bytes[18..26].copy_from_slice(&60_i64.to_le_bytes());
                }
                7 => bytes[COMPACT_COMMON_BYTES] = 2,
                8 => bytes[COMPACT_COMMON_BYTES + 1] = 1,
                9 => bytes[COMPACT_COMMON_BYTES + 5] = 3,
                10 => bytes[COMPACT_COMMON_BYTES + 2 * COMPACT_QUERY_BYTES + 5] = 0,
                _ => {
                    bytes[COMPACT_COMMON_BYTES] = 1;
                }
            }
            rehash(&mut seal, &bytes);
            assert!(seal.open(&bytes).is_err(), "malformed case {case}");
        }
        for reason in [
            crate::GapReason::Missing,
            crate::GapReason::Incomplete,
            crate::GapReason::SourceUnavailable,
        ] {
            let mut quality = [0; 9];
            compact_write_quality(Quality::Unavailable(reason), &mut quality);
            assert_eq!(
                compact_read_quality(&quality).unwrap(),
                Quality::Unavailable(reason)
            );
        }
    }

    #[test]
    fn compact_budget_contiguity_poison_incomplete_and_drop_are_bounded() {
        let mut core = core();
        let queries = queries();
        assert!(matches!(
            core.compact_recording([7; 32], 60, &queries, COMPACT_METADATA_BYTES + 59),
            Err(ResistanceError::ResourceLimit { .. })
        ));
        assert!(core.compact_recording([7; 32], 0, &queries, 32768).is_err());
        assert!(
            core.compact_recording([7; 32], 61, &queries, 32768)
                .is_err()
        );
        assert!(core.compact_recording([7; 32], 60, &[], 32768).is_err());
        assert!(
            core.compact_recording([7; 32], 60, &[queries[0], queries[0]], 32768)
                .is_err()
        );
        let oversized = ResistanceFeatureQuery {
            approach_distance_pct: "151".parse().unwrap(),
            require_divergence: true,
        };
        assert!(
            core.compact_recording([7; 32], 60, &[oversized], 32768)
                .is_err()
        );
        assert!(
            core.compact_recording(
                [7; 32],
                60,
                &vec![queries[0]; COMPACT_MAX_QUERIES + 1],
                32768
            )
            .is_err()
        );
        let many_queries = (0..COMPACT_MAX_QUERIES)
            .map(|i| ResistanceFeatureQuery {
                approach_distance_pct: Fixed::from_units(i as i128).unwrap(),
                require_divergence: false,
            })
            .collect::<Vec<_>>();
        assert!(
            core.compact_recording([7; 32], i64::MAX - i64::MAX % 60, &many_queries, usize::MAX)
                .is_err()
        );
        let mut recording = core
            .compact_recording([7; 32], 120, &queries, 32768)
            .unwrap();
        let mut row = vec![0; recording.row_bytes()];
        let first = core.step_shared(0, Some(hlc(0))).unwrap();
        recording.write(&first, &mut row).unwrap();
        assert!(recording.finish().is_err());
        assert!(
            core.compact_recording([7; 32], 120, &queries, 32768)
                .is_err()
        );
        let mut fresh = self::core();
        let mut recording = fresh
            .compact_recording([7; 32], 120, &queries, 32768)
            .unwrap();
        let jumped = fresh.step_shared(60, Some(hlc(1))).unwrap();
        assert!(recording.write(&jumped, &mut row).is_err());
        assert!(recording.finish().is_err());
        for _ in 0..32 {
            let (seal, bytes) = single();
            assert!(seal.retained_capacity_bytes() <= COMPACT_METADATA_BYTES);
            assert_eq!(bytes.len(), 60);
            let reader = seal.open(&bytes).unwrap();
            assert!(reader.record(0).is_ok());
        }
    }

    #[test]
    fn compact_write_errors_poison_and_no_partial_capability_is_published() {
        for case in 0..4 {
            let mut producer = core();
            let mut recording = producer
                .compact_recording([7; 32], 60, &queries(), 32768)
                .unwrap();
            let mut frame = producer.step_shared(0, Some(hlc(0))).unwrap();
            let mut row = vec![0; recording.row_bytes()];
            match case {
                0 => {
                    row.pop();
                }
                1 => frame.frame.identity.snapshot.push('x'),
                2 => frame.frame.params.pivot_confirmation_minutes += 1,
                _ => frame.frame.version = 2,
            }
            assert!(recording.write(&frame, &mut row).is_err());
            assert!(recording.finish().is_err());
        }
        let producer = core();
        let recording = producer
            .compact_recording([7; 32], 60, &queries(), 32768)
            .unwrap();
        drop(recording); // Cancellation is dropping staging state, not publishing it.
        assert!(
            producer
                .compact_recording([7; 32], 60, &queries(), 32768)
                .is_ok()
        );
    }

    #[test]
    fn compact_native_validation_inactive_divergence_and_wrong_queries_agree() {
        let mut core = core();
        let query = queries()[0];
        let mut recording = core
            .compact_recording([7; 32], 60, &[query], 32768)
            .unwrap();
        let frame = core.step_shared(0, Some(hlc(0))).unwrap();
        let native = frame.assess(query).unwrap();
        let mut bytes = vec![0; recording.row_bytes()];
        recording.write(&frame, &mut bytes).unwrap();
        let seal = recording.finish().unwrap();
        let reader = seal.open(&bytes).unwrap();
        let record = reader.record(0).unwrap();
        let compact = record.assess(query).unwrap();
        for case in 0..7 {
            let mut params = core.params().clone();
            params.approach_distance_pct = query.approach_distance_pct;
            params.require_divergence = false;
            match case {
                0 => params.imbalance_timeframes.reverse(),
                1 => params.divergence_timeframes = vec![Timeframe::UtcCalendarMonth],
                2 => params.divergence.length += 1,
                3 => params.require_divergence = true,
                4 => params.approach_distance_pct = "99".parse().unwrap(),
                5 => params.pivot.left_minutes += 1,
                _ => params.imbalance_timeframes.push("15m".into()),
            }
            assert_eq!(
                native.validate_for(core.identity(), &params),
                compact.validate_for(core.identity(), &params),
                "case {case}"
            );
        }
        assert!(
            native
                .materialize(&{
                    let mut p = core.params().clone();
                    p.require_divergence = false;
                    p.approach_distance_pct = query.approach_distance_pct;
                    p
                })
                .is_ok()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn f(s: &str) -> Fixed {
        s.parse().unwrap()
    }
    #[test]
    fn root_hex_is_exact_lowercase_fixed_width_for_every_byte() {
        for start in 0..=u8::MAX {
            let bytes = std::array::from_fn(|i| start.wrapping_add(i as u8));
            let expected: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(hex(bytes), expected);
            assert_eq!(hex(bytes).len(), 64);
        }
    }
    #[test]
    fn exact_band_and_scoring_boundaries_do_not_use_display_rounding() {
        assert!(!in_band(f("100"), f("100"), f("1")).unwrap());
        assert!(in_band(f("101"), f("100"), f("1")).unwrap());
        assert!(!in_band(f("101.00000001"), f("100"), f("1")).unwrap());
        let ray = Ray {
            id: crate::RayId([0; 32]),
            anchor_at: 0,
            available_at: 180,
            price: f("100"),
            ended_at: None,
        };
        for (low, score) in [("50.00000001", 1), ("50", 2), ("30.00000001", 2), ("30", 3)] {
            let tracked = RayLow {
                ray,
                minimum: Low {
                    at: 60,
                    value: f(low),
                },
            };
            let before = ray_evidence(tracked, 7 * 86400 - 60).unwrap();
            let at = ray_evidence(tracked, 7 * 86400).unwrap();
            assert_eq!((before.drawdown_score, before.age_score), (score, 0));
            assert_eq!((at.drawdown_score, at.age_score), (score, 1));
        }
    }
}
