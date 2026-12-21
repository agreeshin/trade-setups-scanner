//! Versioned, causal indicator cores. No strategy side effects or global cache.
//! Cores have no I/O; the optional prepared archive owns caller-supplied streams.
//!
//! Each run owns bounded state and releases it on drop. Inputs are projections
//! of a caller's frozen canonical source, not reconstructed from close prices.
//! Times are UTC Unix seconds; intervals are [open_at, close_at). v1 models
//! availability at close. A live adapter must wait for actual receipt as well.

mod checkpoint;
mod atr;
mod triangles;
pub use triangles::{GeometryPivots, GeometrySelection, GeometryStream, GeometryTriangles, TriangleGeometry, TriangleMinute, TriangleStream};
pub use atr::AtrWilder;
pub use triangles::{DirectionalTriangles, Triangle, TriangleBar, TriangleEngine, TriangleParams, TriangleKind, TriangleDirection, TriangleState, TriangleTouch, TrianglePole, TriangleSide, TriangleWarmupFrame};
mod divergence;
mod wave_divergence;
mod fixed;
mod imbalance;
mod pivot;
mod resistance;
mod rsi;
mod timeframe;

pub use checkpoint::MAX_CHECKPOINT_BYTES;
pub use divergence::{Divergence, DivergenceSweep, DivergenceParams, DivergenceZone, Direction, DivergenceEnd, Anchor, DivergenceFrame};
pub use wave_divergence::WaveDivergence;
pub use divergence::VersionedDivergence;
pub use fixed::Fixed;
pub use imbalance::{ImbalanceEngine, ImbalanceLimits, ImbalanceSegment};
pub use pivot::{PivotFrame, PivotHighRay, PivotLimits, PivotParams, Ray, RayEvent, RayId, ScheduledPivotHighRay};
pub use resistance::{ResistanceCore, ResistanceParams, ResistanceLimits, ResistanceHlc,
    ResistanceFrame, ResistanceReadiness, ResistanceGate, ResistanceError,
    ResistanceRayEvidence, ResistanceImbalanceEvidence, ResistanceImbalancePart, ResistanceDivergenceEvidence};
pub use resistance::{ResistancePreparedFrame, ResistanceFeatureQuery, ResistanceAssessment};
pub use resistance::{ResistanceCompactRecording, ResistanceCompactSeal, ResistanceCompactReader, ResistanceCompactRecord};
pub use resistance::{ResistanceArchiveBinding, ResistanceArchiveError, ResistanceArchiveLimits,
    ResistanceArchiveReader, ResistanceArchiveResource, ResistanceArchiveSeal, ResistanceArchiveWriter};
pub use resistance::{compress_checkpoint, decompress_checkpoint};
pub use rsi::{RsiFrame, RsiInput, RsiParams, RsiWilder};
pub use timeframe::Timeframe;

use serde::{Deserialize, Serialize};
use std::fmt;

pub const PIVOT_DEFINITION: &str = "pivot-high-ray";
pub const RSI_DEFINITION: &str = "rsi-wilder";
pub const IMBALANCE_DEFINITION: &str = "imbalance";
pub const COMPUTE_VERSION: u16 = 1;
// v2 replaces the ambiguous duration-only identity with typed UTC boundaries.
// No silent migration: v1 checkpoints must be recomputed from frozen inputs.
pub const CHECKPOINT_VERSION: u16 = 2;
pub const MAX_WINDOW: u32 = 10_080;

/// Full source identity, including its immutable snapshot/provenance version.
/// All four names must be nonempty and at most 128 UTF-8 bytes. Consumers must
/// not reuse an identity for repaired data. Canonical start is NOT a viewport.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub venue: String,
    pub instrument: String,
    pub source: String,
    pub snapshot: String,
    pub timeframe: Timeframe,
    pub canonical_start: i64,
}

impl Identity {
    fn validate(&self) -> Result<(), Error> {
        for name in [&self.venue, &self.instrument, &self.source, &self.snapshot] {
            if name.is_empty() || name.len() > 128 {
                return Err(Error::InvalidIdentity);
            }
        }
        self.timeframe
            .boundary_after(self.canonical_start, 0)
            .map_err(|_| Error::InvalidIdentity)?;
        Ok(())
    }

    fn bound_allocations(mut self) -> Self {
        // A caller can pass a tiny String with a huge spare capacity. Retain
        // only the validated <=128 bytes per name, not that external budget.
        self.venue = self.venue.into_boxed_str().into_string();
        self.instrument = self.instrument.into_boxed_str().into_string();
        self.source = self.source.into_boxed_str().into_string();
        self.snapshot = self.snapshot.into_boxed_str().into_string();
        self
    }
}

/// Exact high/close projection of a complete canonical closed bar. The adapter
/// is responsible for source OHLCV completeness; missing/incomplete RSI buckets
/// must use RsiInput::Gap rather than masquerading as a valid close.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bar {
    pub open_at: i64,
    pub close_at: i64,
    pub high: Fixed,
    pub close: Fixed,
}

impl Bar {
    fn validate(&self, timeframe: Timeframe) -> Result<(), Error> {
        validate_interval(self.open_at, self.close_at, timeframe)?;
        if self.close.units() == 0 || self.close > self.high {
            return Err(Error::InvalidPrice);
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum GapReason {
    Missing,
    Incomplete,
    SourceUnavailable,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum Quality {
    Warmup { observed: u32, required: u32 },
    Unavailable(GapReason),
    Ready,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub next_open_at: i64,
    pub inputs: u64,
}

impl Cursor {
    fn new(identity: &Identity) -> Self {
        Self {
            next_open_at: identity.canonical_start,
            inputs: 0,
        }
    }

    fn advance(self, open_at: i64, close_at: i64, timeframe: Timeframe) -> Result<Self, Error> {
        validate_interval(open_at, close_at, timeframe)?;
        if open_at != self.next_open_at {
            return Err(Error::NonContiguous {
                expected: self.next_open_at,
                actual: open_at,
            });
        }
        Ok(Self {
            next_open_at: close_at,
            inputs: self
                .inputs
                .checked_add(1)
                .ok_or(Error::ArithmeticOverflow)?,
        })
    }

    fn validate(self, identity: &Identity) -> Result<(), Error> {
        // Exact O(1) proof: fixed-duration boundary index or UTC year/month
        // index, never a loop over input count or an approximate month length.
        let expected = identity
            .timeframe
            .boundary_after(identity.canonical_start, self.inputs)
            .map_err(|_| Error::InvalidCheckpoint)?;
        if expected != self.next_open_at {
            return Err(Error::InvalidCheckpoint);
        }
        Ok(())
    }
}

fn validate_interval(open_at: i64, close_at: i64, timeframe: Timeframe) -> Result<(), Error> {
    if timeframe.boundary_after(open_at, 1)? != close_at {
        return Err(Error::InvalidTimestamp);
    }
    Ok(())
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum Error {
    InvalidIdentity,
    InvalidParams,
    InvalidPrice,
    InvalidDecimal,
    InvalidTimestamp,
    TimestampOverflow,
    ArithmeticOverflow,
    NonContiguous { expected: i64, actual: i64 },
    ActiveLimit { required: usize, allowed: usize },
    InvalidCheckpoint,
    ChecksumMismatch,
    IncompatibleCheckpoint,
    CheckpointTooLarge,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "indicator error: {self:?}")
    }
}

impl std::error::Error for Error {}
