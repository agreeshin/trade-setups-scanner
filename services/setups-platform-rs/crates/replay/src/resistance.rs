//! One bounded, resumable resistance page. The caller attests that OhlcSource
//! represents the declared frozen source: ordered pages enumerate ALL real bars
//! in the queried range, and next_cursor=None proves exhaustion of that range.
//! Source failures/unknown coverage must be Err, never a successful empty page.
//! Durable callers persist page outputs and checkpoint together. Non-resumable
//! manual callers may instead move one bounded decoded detector between pages.
//! Neither path retains a detector clone or full input history.
use crate::{CancelToken, OhlcSource, OhlcSourceQuery, PAGE_LIMIT};
use serde::{Deserialize, Serialize};
use setups_detector::{
    ResistanceBootstrap, ResistanceDetectorError, ResistanceDetectorIdentity,
    ResistanceShortDetector, ResistanceShortDirection, ResistanceShortSetup,
};
use setups_domain::{
    ResistanceShortParams,
    resistance::{RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION},
};
use setups_indicators::{
    Fixed, ResistanceGate, ResistanceHlc, ResistanceLimits, ResistanceReadiness,
};
use std::{fmt, time::Duration};

const CHECKPOINT_VERSION: u16 = 1;
const MAX_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

/// Page/source sizes are 1..=PAGE_LIMIT, setups <=PAGE_LIMIT, output <=16 MiB,
/// timeout in (0, 300s]. Zero setup/byte budgets deliberately allow warmup but
/// stop before potentially exportable real bars. Metadata has <=max_minutes
/// entries per vector; detector/checkpoint budgets come from ResistanceLimits.
#[derive(Debug, Copy, Clone)]
pub struct ResistanceReplayLimits {
    pub max_minutes: u32,
    pub source_page_bars: u32,
    pub max_setups: usize,
    /// Serialized setup bytes, excluding page/checkpoint/readiness metadata.
    pub max_output_bytes: usize,
    pub source_timeout: Duration,
}
impl Default for ResistanceReplayLimits {
    fn default() -> Self {
        Self {
            max_minutes: 5000,
            source_page_bars: 1000,
            max_setups: 1000,
            max_output_bytes: 1024 * 1024,
            source_timeout: Duration::from_secs(30),
        }
    }
}

pub struct ResistanceReplayOptions<'a, S> {
    pub source: &'a S,
    pub identity: &'a ResistanceDetectorIdentity,
    pub params: ResistanceShortParams,
    pub bootstrap: ResistanceBootstrap,
    /// Inclusive/exclusive SIGNAL CLOSE bounds, not candle OPEN bounds.
    pub from_unix: i64,
    pub to_unix: i64,
    pub observation_cutoff: i64,
    pub detector_limits: ResistanceLimits,
    pub checkpoint: Option<&'a ResistanceReplayCheckpoint>,
    pub cancel: Option<&'a CancelToken>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceReplayCheckpoint {
    pub version: u16,
    pub from_unix: i64,
    pub to_unix: i64,
    pub observation_cutoff: i64,
    pub cursor: ResistanceReplayCursor,
    /// Complete checksummed detector/core/cooldown state, not last-output data.
    pub detector: Vec<u8>,
}
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceReplayCursor {
    pub next_open_unix: i64,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResistanceReplayGap {
    /// Proven absent REAL minutes on the half-open OPEN-time axis.
    pub from_open_unix: i64,
    pub to_open_unix: i64,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResistanceReplayReadiness {
    /// Each included minute's closed decision has this readiness/gate. The
    /// interval is OPEN-axis [from,to), including warmup before export bounds.
    pub from_open_unix: i64,
    pub to_open_unix: i64,
    pub score: ResistanceReadiness,
    pub divergence_gate: ResistanceGate,
}
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResistanceReplayStop {
    Complete,
    PageLimit,
    OutputLimit,
    Cancelled,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResistanceReplayPage<C = ResistanceReplayCheckpoint> {
    pub stop: ResistanceReplayStop,
    pub setups: Vec<ResistanceShortSetup>,
    pub setup_bytes: usize,
    /// Conservative per-setup reservation. Increase the byte cap to at least
    /// this value if an OutputLimit page makes no progress in the export range.
    pub setup_size_bound: usize,
    pub readiness: Vec<ResistanceReplayReadiness>,
    pub gaps: Vec<ResistanceReplayGap>,
    pub processed_minutes: u32,
    pub evaluated_export_minutes: u32,
    pub unavailable_export_minutes: u32,
    pub source_cursor: ResistanceReplayCursor,
    pub checkpoint: C,
}

/// Exclusive in-process continuation for a non-resumable manual run. Not a
/// durable checkpoint: dropping it releases the detector and all retained data.
pub struct ResistanceReplayResident {
    detector: ResistanceShortDetector,
    from_unix: i64,
    to_unix: i64,
    observation_cutoff: i64,
    detector_limits: ResistanceLimits,
}
impl ResistanceReplayResident {
    pub fn into_detector(self) -> ResistanceShortDetector {
        self.detector
    }
    pub fn retained_capacity_bytes(&self) -> usize {
        self.detector.retained_capacity_bytes()
    }
    /// Explicit durable export still enforces the original checkpoint budget.
    pub fn encode_checkpoint(&self) -> Result<ResistanceReplayCheckpoint, ResistanceReplayError> {
        Ok(ResistanceReplayCheckpoint {
            version: CHECKPOINT_VERSION, from_unix: self.from_unix, to_unix: self.to_unix,
            observation_cutoff: self.observation_cutoff,
            cursor: ResistanceReplayCursor { next_open_unix: self.detector.next_open_at() },
            detector: self.detector.encode_checkpoint()?,
        })
    }
}

#[derive(Debug)]
pub enum ResistanceReplayError {
    InvalidOptions(&'static str),
    InvalidSource(&'static str),
    IncompatibleCheckpoint,
    Source(String),
    SourceTimeout,
    Detector(ResistanceDetectorError),
    Serialization(serde_json::Error),
}
impl fmt::Display for ResistanceReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "resistance replay: {self:?}")
    }
}
impl std::error::Error for ResistanceReplayError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Detector(error) => Some(error),
            Self::Serialization(error) => Some(error),
            _ => None,
        }
    }
}
impl From<ResistanceDetectorError> for ResistanceReplayError {
    fn from(error: ResistanceDetectorError) -> Self {
        Self::Detector(error)
    }
}
impl From<serde_json::Error> for ResistanceReplayError {
    fn from(error: serde_json::Error) -> Self {
        Self::Serialization(error)
    }
}

/// A successful source EOF is authoritative only within this bounded query.
/// Each call creates/restores one detector and serializes ONE final checkpoint.
/// Output capacity is reserved before advancing any potentially exported bar,
/// so OutputLimit never discards an emitted setup behind the returned cursor.
pub async fn resistance_replay_page<S: OhlcSource>(
    options: ResistanceReplayOptions<'_, S>,
    limits: ResistanceReplayLimits,
) -> Result<ResistanceReplayPage, ResistanceReplayError> {
    let (from_unix, to_unix, observation_cutoff) = (options.from_unix, options.to_unix, options.observation_cutoff);
    replay_page(options, limits, None, None, |detector| Ok(ResistanceReplayCheckpoint {
        version: CHECKPOINT_VERSION, from_unix, to_unix, observation_cutoff,
        cursor: ResistanceReplayCursor { next_open_unix: detector.next_open_at() },
        detector: detector.encode_checkpoint()?,
    })).await
}

/// Same bounded page/guards as the durable API, without a serialize/restore
/// roundtrip. Ownership moves into this call; errors release it automatically.
pub async fn resistance_replay_page_resident<S: OhlcSource>(
    options: ResistanceReplayOptions<'_, S>,
    limits: ResistanceReplayLimits,
    resident: Option<ResistanceReplayResident>,
) -> Result<ResistanceReplayPage<ResistanceReplayResident>, ResistanceReplayError> {
    resistance_replay_page_admitted(options, limits, resident, None).await
}

pub type ReplayAdmission = fn(usize) -> std::pin::Pin<Box<dyn Future<Output = Box<dyn Send>> + Send>>;

pub async fn resistance_replay_page_admitted<S: OhlcSource>(
    options: ResistanceReplayOptions<'_, S>,
    limits: ResistanceReplayLimits,
    resident: Option<ResistanceReplayResident>,
    admission: Option<ReplayAdmission>,
) -> Result<ResistanceReplayPage<ResistanceReplayResident>, ResistanceReplayError> {
    let (from_unix, to_unix, observation_cutoff, detector_limits) =
        (options.from_unix, options.to_unix, options.observation_cutoff, options.detector_limits);
    replay_page(options, limits, resident, admission, |detector| Ok(ResistanceReplayResident {
        detector, from_unix, to_unix, observation_cutoff, detector_limits,
    })).await
}

/// Owned live continuation under a newly supplied closed export target. The
/// caller owns durable head/fence validation; all native bindings are checked
/// here before source I/O. This does not relax manual resident range binding.
pub async fn resistance_replay_page_owned<S: OhlcSource>(
    options: ResistanceReplayOptions<'_, S>,
    limits: ResistanceReplayLimits,
    detector: ResistanceShortDetector,
    expected_cursor: ResistanceReplayCursor,
) -> Result<ResistanceReplayPage<ResistanceReplayResident>, ResistanceReplayError> {
    if options.checkpoint.is_some()
        || detector.identity() != options.identity
        || detector.params() != &options.params
        || detector.bootstrap() != options.bootstrap
        || detector.limits() != options.detector_limits
        || detector.next_open_at() != expected_cursor.next_open_unix
    {
        return Err(ResistanceReplayError::IncompatibleCheckpoint);
    }
    let resident = ResistanceReplayResident {
        detector, from_unix: options.from_unix, to_unix: options.to_unix,
        observation_cutoff: options.observation_cutoff, detector_limits: options.detector_limits,
    };
    resistance_replay_page_resident(options, limits, Some(resident)).await
}

async fn replay_page<S: OhlcSource, C>(
    options: ResistanceReplayOptions<'_, S>,
    limits: ResistanceReplayLimits,
    resident: Option<ResistanceReplayResident>,
    admission: Option<ReplayAdmission>,
    finish: impl FnOnce(ResistanceShortDetector) -> Result<C, ResistanceReplayError>,
) -> Result<ResistanceReplayPage<C>, ResistanceReplayError> {
    if options.from_unix >= options.to_unix {
        return Err(ResistanceReplayError::InvalidOptions(
            "empty/reversed close-time export range",
        ));
    }
    if limits.max_minutes == 0
        || limits.max_minutes as usize > PAGE_LIMIT
        || limits.source_page_bars == 0
        || limits.source_page_bars as usize > PAGE_LIMIT
        || limits.max_setups > PAGE_LIMIT
        || limits.max_output_bytes > MAX_OUTPUT_BYTES
        || limits.source_timeout.is_zero()
        || limits.source_timeout > Duration::from_secs(300)
    {
        return Err(ResistanceReplayError::InvalidOptions(
            "page/output/timeout limits out of bounds",
        ));
    }
    // Last closed minute strictly BEFORE the exclusive export end. i128 avoids
    // subtraction overflow and handles pre-epoch/unaligned export bounds.
    let target = i64::try_from((i128::from(options.to_unix) - 1).div_euclid(60) * 60)
        .map_err(|_| ResistanceReplayError::InvalidOptions("export end underflows minute grid"))?;
    if target > options.observation_cutoff {
        return Err(ResistanceReplayError::InvalidOptions(
            "export range includes unclosed minutes",
        ));
    }
    let mut detector = if let Some(saved) = resident {
        if options.checkpoint.is_some()
            || saved.from_unix != options.from_unix || saved.to_unix != options.to_unix
            || saved.observation_cutoff != options.observation_cutoff
            || saved.detector_limits != options.detector_limits
            || saved.detector.identity() != options.identity
            || saved.detector.params() != &options.params
            || saved.detector.bootstrap() != options.bootstrap {
            return Err(ResistanceReplayError::IncompatibleCheckpoint);
        }
        saved.detector
    } else if let Some(saved) = options.checkpoint {
        if saved.version != CHECKPOINT_VERSION
            || saved.from_unix != options.from_unix
            || saved.to_unix != options.to_unix
            || saved.observation_cutoff != options.observation_cutoff
        {
            return Err(ResistanceReplayError::IncompatibleCheckpoint);
        }
        let run = ResistanceShortDetector::from_checkpoint(
            &saved.detector,
            options.identity,
            options.params,
            options.bootstrap,
            options.detector_limits,
        )?;
        if saved.cursor.next_open_unix != run.next_open_at() {
            return Err(ResistanceReplayError::IncompatibleCheckpoint);
        }
        run
    } else {
        ResistanceShortDetector::new(
            options.identity.clone(),
            options.params,
            options.bootstrap,
            options.detector_limits,
        )?
    };
    let start = detector.next_open_at();
    if start > target && start != detector.identity().source.canonical_start {
        return Err(ResistanceReplayError::IncompatibleCheckpoint);
    }
    // All variable strings/params are fixed for the run; only integer/price
    // widths vary. This sizing-only template uses maximum serialized widths.
    let template = ResistanceShortSetup {
        id: "f".repeat(64),
        algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID.into(),
        algorithm_version: RESISTANCE_SHORT_ALGORITHM_VERSION.into(),
        identity: detector.identity().clone(),
        direction: ResistanceShortDirection::Short,
        open_time_unix: i64::MIN,
        close_time_unix: i64::MIN,
        close_price: Fixed::from_units(i128::MAX).expect("nonnegative maximum"),
        params: detector.params().clone(),
        score: u32::MAX,
    };
    let setup_size_bound = serde_json::to_vec(&template)?.len();
    let capacity = limits
        .max_setups
        .min(limits.max_minutes as usize)
        .min(limits.max_output_bytes / setup_size_bound);
    let mut setups = Vec::with_capacity(capacity);
    let mut readiness = Vec::<ResistanceReplayReadiness>::new();
    let mut gaps = Vec::<ResistanceReplayGap>::new();
    let mut setup_bytes = 0usize;
    let mut processed_minutes = 0u32;
    let mut evaluated_export_minutes = 0u32;
    let mut unavailable_export_minutes = 0u32;
    let cancelled = || options.cancel.is_some_and(CancelToken::is_cancelled);
    let mut stop = ResistanceReplayStop::Complete;
    if cancelled() {
        stop = ResistanceReplayStop::Cancelled;
    } else if start < target {
        let query_to = i64::try_from(
            (i128::from(start) + i128::from(limits.max_minutes) * 60).min(i128::from(target)),
        )
        .expect("bounded by representable target");
        let query = OhlcSourceQuery {
            from_unix: start,
            to_unix: query_to,
            after_unix: None,
            limit: Some(limits.source_page_bars.min(limits.max_minutes)),
        };
        let source_page = tokio::select! {
            biased;
            _ = wait_for_cancel(options.cancel) => None,
            response = tokio::time::timeout(limits.source_timeout, options.source.read(&query)) => {
                if cancelled() { None } else { Some(response.map_err(|_| ResistanceReplayError::SourceTimeout)?
                    .map_err(ResistanceReplayError::Source)?) }
            }
        };
        if let Some(page) = source_page {
            if page.bars.len() > query.limit.expect("bounded query") as usize
                || (page.bars.is_empty() && page.next_cursor_unix.is_some())
                || page.next_cursor_unix.is_some_and(|next| {
                    page.bars
                        .last()
                        .is_none_or(|bar| bar.open_time_unix != next)
                })
            {
                return Err(ResistanceReplayError::InvalidSource(
                    "invalid page size/cursor",
                ));
            }
            let mut previous = None;
            for bar in &page.bars {
                if bar.open_time_unix % 60 != 0
                    || bar.open_time_unix < start
                    || bar.open_time_unix >= query_to
                    || bar.open_time_unix.checked_add(60) != Some(bar.close_time_unix)
                    || previous.is_some_and(|old| bar.open_time_unix <= old)
                    || bar.low == Fixed::ZERO
                    || bar.low > bar.close
                    || bar.close > bar.high
                {
                    return Err(ResistanceReplayError::InvalidSource(
                        "unordered/out-of-range/non-minute/invalid HLC",
                    ));
                }
                previous = Some(bar.open_time_unix);
            }
            let through = if page.next_cursor_unix.is_some() {
                page.bars.last().expect("validated cursor").close_time_unix
            } else {
                query_to
            };
            // Missing minutes also advance the detector. Never hold a slot across source I/O.
            let _lease = if let Some(acquire) = admission {
                tokio::select! {
                    biased;
                    _ = wait_for_cancel(options.cancel) => None,
                    lease = acquire(((through - start) / 60) as usize) => Some(lease),
                }
            } else { None };
            let mut row = 0;
            stop = ResistanceReplayStop::PageLimit;
            while detector.next_open_at() < through {
                if processed_minutes > 0 && processed_minutes.is_multiple_of(64) {
                    tokio::task::yield_now().await;
                }
                if cancelled() {
                    stop = ResistanceReplayStop::Cancelled;
                    break;
                }
                let at = detector.next_open_at();
                let close = at
                    .checked_add(60)
                    .ok_or(ResistanceReplayError::InvalidSource("minute overflows"))?;
                let bar = page.bars.get(row).filter(|bar| bar.open_time_unix == at);
                let exporting = close >= options.from_unix && close < options.to_unix;
                if bar.is_some()
                    && exporting
                    && close >= options.bootstrap.emission_floor()
                    && (setups.len() == limits.max_setups
                        || setup_bytes.saturating_add(setup_size_bound) > limits.max_output_bytes)
                {
                    stop = ResistanceReplayStop::OutputLimit;
                    break;
                }
                let input = bar.map(|bar| ResistanceHlc {
                    high: bar.high,
                    low: bar.low,
                    close: bar.close,
                });
                let output = detector.push(at, input, options.observation_cutoff)?;
                processed_minutes += 1;
                if exporting {
                    if output.features.readiness == ResistanceReadiness::Ready
                        && output.features.divergence_gate != ResistanceGate::Unavailable
                    {
                        evaluated_export_minutes += 1;
                    } else {
                        unavailable_export_minutes += 1;
                    }
                }
                if input.is_none() {
                    if let Some(gap) = gaps.last_mut().filter(|gap| gap.to_open_unix == at) {
                        gap.to_open_unix = close;
                    } else {
                        gaps.push(ResistanceReplayGap {
                            from_open_unix: at,
                            to_open_unix: close,
                        });
                    }
                } else {
                    row += 1;
                }
                if let Some(interval) = readiness.last_mut().filter(|interval| {
                    interval.to_open_unix == at
                        && interval.score == output.features.readiness
                        && interval.divergence_gate == output.features.divergence_gate
                }) {
                    interval.to_open_unix = close;
                } else {
                    readiness.push(ResistanceReplayReadiness {
                        from_open_unix: at,
                        to_open_unix: close,
                        score: output.features.readiness,
                        divergence_gate: output.features.divergence_gate,
                    });
                }
                if let Some(setup) = output.setup.filter(|_| exporting) {
                    let bytes = serde_json::to_vec(&setup)?.len();
                    if bytes > setup_size_bound {
                        return Err(ResistanceReplayError::InvalidSource(
                            "setup size reservation invariant failed",
                        ));
                    }
                    setup_bytes += bytes;
                    setups.push(setup);
                }
            }
            if detector.next_open_at() == target {
                stop = ResistanceReplayStop::Complete;
            }
        } else {
            stop = ResistanceReplayStop::Cancelled;
        }
    }
    let source_cursor = ResistanceReplayCursor {
        next_open_unix: detector.next_open_at(),
    };
    let checkpoint = finish(detector)?;
    Ok(ResistanceReplayPage {
        stop,
        setups,
        setup_bytes,
        setup_size_bound,
        readiness,
        gaps,
        processed_minutes,
        evaluated_export_minutes,
        unavailable_export_minutes,
        source_cursor,
        checkpoint,
    })
}

async fn wait_for_cancel(token: Option<&CancelToken>) {
    let Some(token) = token else {
        return std::future::pending().await;
    };
    // CancelToken's legacy API has no notifier. Poll only while this one source
    // read is in flight; dropping select cancels/releases this timer and read.
    while !token.is_cancelled() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
