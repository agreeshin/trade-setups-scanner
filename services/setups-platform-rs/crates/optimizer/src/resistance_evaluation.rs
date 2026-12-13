//! Standalone admitted-batch research, not a legacy search/checkpoint adapter.
//! One instrument/group owns one core, one minute owns its borrowed assessments,
//! and each candidate owns its consumer. Only bounded setups/summary survive.
use crate::{
    CancelToken, ResistanceSourceDescriptor, ResistanceStudyInput, StudyError,
    resistance_snapshot_bytes,
};
use serde::{Deserialize, Serialize};
use setups_analytics::AnalyticsSetup;
use setups_detector::{
    ResistanceBootstrap, ResistanceDecision, ResistanceDetectorError, ResistanceDetectorIdentity,
    ResistanceShortConsumer, ResistanceShortSetup,
};
use setups_domain::resistance::{
    RESISTANCE_DEPENDENCIES, RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION,
    ResistanceCoordinate, ResistanceSearchDomains, ResistanceShortParams, ResistanceTimeframe,
};
use setups_indicators::{
    Fixed, Identity, ResistanceCore, ResistanceError, ResistanceFeatureQuery, ResistanceHlc,
    ResistanceLimits, ResistanceParams, ResistanceReadiness, Timeframe,
};
use sha2::{Digest, Sha256};
use std::{fmt, mem::size_of};

#[path = "resistance_research.rs"]
pub mod research;
pub use research::*;

#[path = "resistance_study.rs"]
pub mod study;
pub use study::*;

#[path = "resistance_operation_archive.rs"]
pub mod archive;
pub use archive::{
    ResistanceOperationArchiveLimits, ResistanceOperationArchiveStats, ResistanceOperationArchives,
};

#[path = "resistance_compact.rs"]
mod compact;
pub use compact::{
    ResistanceCompactStoreLimits, ResistanceCompactStoreStats, ResistanceCompactStudyStore,
};

enum ResistanceBatchStorage<'a> {
    ColdParallel(usize),
    Archived(&'a mut ResistanceOperationArchives),
    Compact(&'a mut ResistanceCompactStudyStore, compact::Scope<'a>),
}
impl Drop for ResistanceBatchStorage<'_> {
    fn drop(&mut self) {
        if let Self::Compact(store, _) = self {
            store.discard_staging();
        }
    }
}

// Standalone batches may run cold; studies reuse operation-owned sealed frames.

#[derive(Debug, Clone, Serialize)]
pub struct ResistanceBatchPlan {
    pub base: ResistanceShortParams,
    pub search: ResistanceSearchDomains,
}

/// Full caller ID is retained, never truncated or replaced by a trial index.
/// The baseline and effective combinations of declared coordinates are admitted.
#[derive(Debug, Clone)]
pub struct ResistanceBatchCandidate {
    pub id: String,
    pub params: ResistanceShortParams,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResistanceBatchOptions {
    pub run_id: String,
    /// Inclusive/exclusive SIGNAL CLOSE bounds, not candle OPEN bounds.
    pub from_unix: i64,
    pub to_unix: i64,
    pub bootstrap: ResistanceBootstrap,
}

#[derive(Debug, Clone, Copy)]
pub struct ResistanceBatchLimits {
    pub max_candidates: usize,
    pub max_groups: usize,
    pub max_core_steps: u64,
    pub max_input_bytes: usize,
    pub max_working_bytes: usize,
    pub max_output_bytes: usize,
    pub max_setups: usize,
    pub core: ResistanceLimits,
}
impl Default for ResistanceBatchLimits {
    fn default() -> Self {
        Self {
            max_candidates: 64,
            max_groups: 16,
            max_core_steps: 5_000_000,
            max_input_bytes: 256 * 1024 * 1024,
            max_working_bytes: 128 * 1024 * 1024,
            max_output_bytes: 16 * 1024 * 1024,
            max_setups: 100_000,
            core: ResistanceLimits::default(),
        }
    }
}

#[derive(Debug)]
pub enum ResistanceEvaluationError {
    InvalidRequest(String),
    InvalidInput(String),
    FrozenInput(StudyError),
    ResourceLimit {
        resource: &'static str,
        requested: u128,
        limit: u128,
    },
    Cancelled {
        core_steps: u64,
    },
    Core(ResistanceError),
    Detector(ResistanceDetectorError),
    Allocation(std::collections::TryReserveError),
    Archive(setups_indicators::ResistanceArchiveError),
    Io(std::io::Error),
}
impl fmt::Display for ResistanceEvaluationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "resistance research: {self:?}")
    }
}
impl std::error::Error for ResistanceEvaluationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::FrozenInput(e) => Some(e),
            Self::Core(e) => Some(e),
            Self::Detector(e) => Some(e),
            Self::Allocation(e) => Some(e),
            Self::Archive(e) => Some(e),
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}
type Result<T> = std::result::Result<T, ResistanceEvaluationError>;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResistanceBatchProgress {
    /// Actual successful step_shared calls, including proven missing minutes.
    pub core_steps: u64,
    /// Actual assessments by query slot, including compact recording queries,
    /// not one assessment per candidate sharing that slot.
    pub assessments: u64,
    pub setups: usize,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResistanceDecisionCounts {
    pub unavailable: u64,
    pub below_min_score: u64,
    pub divergence_not_matched: u64,
    pub cooldown: u64,
    pub bootstrap_only: u64,
    pub bootstrap_signal: u64,
    pub emitted: u64,
}
impl ResistanceDecisionCounts {
    fn record(&mut self, decision: ResistanceDecision) {
        *match decision {
            ResistanceDecision::Unavailable => &mut self.unavailable,
            ResistanceDecision::BelowMinScore => &mut self.below_min_score,
            ResistanceDecision::DivergenceNotMatched => &mut self.divergence_not_matched,
            ResistanceDecision::Cooldown => &mut self.cooldown,
            ResistanceDecision::BootstrapOnly => &mut self.bootstrap_only,
            ResistanceDecision::BootstrapSignal => &mut self.bootstrap_signal,
            ResistanceDecision::Emitted => &mut self.emitted,
        } += 1;
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResistanceInstrumentResult {
    pub source: ResistanceSourceDescriptor,
    pub identity: ResistanceDetectorIdentity,
    pub decisions: ResistanceDecisionCounts,
    pub export_minutes: u64,
    pub unavailable_export_minutes: u64,
    pub historical_gap_from: Option<i64>,
    /// Last causal raw event before the export floor, including unpublished
    /// bootstrap signals. Seeds analytics clustering, never another consumer.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub previous_raw_close_unix: Option<i64>,
    pub next_open_at: i64,
    pub last_signal_at: Option<i64>,
    pub setups: Vec<ResistanceShortSetup>,
}
impl ResistanceInstrumentResult {
    /// Caller-owned analytics inputs, with exact canonical close text. No
    /// fabricated SpikeSetup/AlgorithmParams, detector rerun or f64 HLC rebuild.
    pub fn analytics_setups(&self) -> impl Iterator<Item = AnalyticsSetup> + '_ {
        self.setups.iter().map(|setup| AnalyticsSetup {
            exchange_code: self.source.instrument.exchange.clone(),
            category: self.source.instrument.category.clone(),
            symbol: self.source.instrument.symbol.clone(),
            open_time_unix: setup.open_time_unix,
            close_time_unix: setup.close_time_unix,
            close_price: setup.close_price.to_string(),
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResistanceCandidateResult {
    pub id: String,
    pub params: ResistanceShortParams,
    pub instruments: Vec<ResistanceInstrumentResult>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResistanceBatchResult {
    pub plan_hash: String,
    pub group_count: usize,
    pub progress: ResistanceBatchProgress,
    /// Conservative reservations including one bounded evidence frame. Not RSS.
    pub peak_working_bytes: usize,
    pub reserved_output_bytes: usize,
    pub candidates: Vec<ResistanceCandidateResult>,
}

fn request(message: impl Into<String>) -> ResistanceEvaluationError {
    ResistanceEvaluationError::InvalidRequest(message.into())
}
fn cap(resource: &'static str, requested: u128, limit: u128) -> Result<()> {
    if requested > limit {
        Err(ResistanceEvaluationError::ResourceLimit {
            resource,
            requested,
            limit,
        })
    } else {
        Ok(())
    }
}
fn cancelled(cancel: &CancelToken, core_steps: u64) -> Result<()> {
    if cancel.is_cancelled() {
        Err(ResistanceEvaluationError::Cancelled { core_steps })
    } else {
        Ok(())
    }
}
fn digest<T: Serialize>(value: &T) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|e| request(e.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

/// Strip only insignificant fractional zeros; reject unsupported precision,
/// overflow and malformed lexemes. Never round/truncate a nonzero price digit.
fn fixed(raw: &str) -> Result<Fixed> {
    let text = match raw.split_once('.') {
        Some((_, "")) => {
            return Err(ResistanceEvaluationError::InvalidInput(
                "empty price fraction".into(),
            ));
        }
        Some(_) => raw.trim_end_matches('0').trim_end_matches('.'),
        None => raw,
    };
    text.parse().map_err(|_| {
        ResistanceEvaluationError::InvalidInput(
            "price is not exactly representable by indicator Fixed".into(),
        )
    })
}
fn hlc(bar: &crate::ResistanceInputBar) -> Result<ResistanceHlc> {
    Ok(ResistanceHlc {
        high: fixed(&bar.high)?,
        low: fixed(&bar.low)?,
        close: fixed(&bar.close)?,
    })
}

/// One full-prefix hash binds the original HLC lexemes and every guarded source
/// descriptor field, not just symbol, close/turnover, or a caller-supplied seed.
fn validate_sources(
    input: &ResistanceStudyInput,
    limits: &ResistanceBatchLimits,
    cancel: &CancelToken,
) -> Result<Vec<Identity>> {
    validate_sources_with_threads(input, limits, cancel, 1)
}

fn validate_sources_with_threads(
    input: &ResistanceStudyInput,
    limits: &ResistanceBatchLimits,
    cancel: &CancelToken,
    threads: usize,
) -> Result<Vec<Identity>> {
    cap(
        "snapshot_bytes",
        resistance_snapshot_bytes(input) as u128,
        limits.max_input_bytes as u128,
    )?;
    crate::types::resistance_input::header_valid(&input.snapshot_hash, &input.captured_at)
        .map_err(ResistanceEvaluationError::FrozenInput)?;
    cap("instruments", input.instruments.len() as u128, 1000)?;
    let validate = |index: usize| -> Result<Identity> {
        let data = &input.instruments[index];
        cancelled(cancel, 0)?;
        data.source
            .validate()
            .map_err(ResistanceEvaluationError::FrozenInput)?;
        data.prefix_valid()
            .map_err(ResistanceEvaluationError::FrozenInput)?;
        if input.instruments[..index].iter().any(|old| {
            old.source.instrument == data.source.instrument
                || old.source.instrument_id == data.source.instrument_id
        }) {
            return Err(ResistanceEvaluationError::InvalidInput(
                "duplicate instrument identity".into(),
            ));
        }
        let mut hash = Sha256::new();
        hash.update(
            serde_json::to_vec(&(&input.snapshot_hash, &input.captured_at, &data.source))
                .map_err(|e| ResistanceEvaluationError::InvalidInput(e.to_string()))?,
        );
        let mut previous = None;
        for bar in &data.bars {
            cancelled(cancel, 0)?;
            hlc(bar)?;
            bar.validate(&data.source)
                .map_err(ResistanceEvaluationError::FrozenInput)?;
            if previous.is_some_and(|at| at >= bar.open_time_unix) {
                return Err(ResistanceEvaluationError::InvalidInput(
                    "unordered HLC prefix".into(),
                ));
            }
            previous = Some(bar.open_time_unix);
            hash.update(bar.open_time_unix.to_le_bytes());
            for value in [&bar.high, &bar.low, &bar.close] {
                hash.update((value.len() as u64).to_le_bytes());
                hash.update(value.as_bytes());
            }
        }
        previous = None;
        for candle in &data.candles {
            cancelled(cancel, 0)?;
            crate::types::resistance_input::candle_valid(candle, &data.source)
                .map_err(ResistanceEvaluationError::FrozenInput)?;
            if previous.is_some_and(|at| at >= candle.open_time_unix) {
                return Err(ResistanceEvaluationError::InvalidInput(
                    "unordered analytics prefix".into(),
                ));
            }
            previous = Some(candle.open_time_unix);
        }
        Ok(Identity {
            venue: data.source.instrument.exchange.clone(),
            instrument: data.source.instrument.symbol.clone(),
            source: data.source.source.clone(),
            snapshot: format!("{:x}", hash.finalize()),
            timeframe: Timeframe::MINUTE,
            canonical_start: data.source.canonical_start_unix,
        })
    };
    let count = input.instruments.len();
    let threads = threads.min(count);
    if threads <= 1 {
        return (0..count).map(validate).collect();
    }
    use rayon::prelude::*;
    let pool = rayon::ThreadPoolBuilder::new().num_threads(threads).build()
        .map_err(|error| ResistanceEvaluationError::InvalidInput(error.to_string()))?;
    // Indexed collection preserves source order, including the first error.
    let ordered = pool.install(|| (0..count).into_par_iter().map(validate).collect::<Vec<_>>());
    ordered.into_iter().collect()
}

struct QueryMembers {
    query: ResistanceFeatureQuery,
    members: Vec<usize>,
}
struct Group {
    params: ResistanceParams,
    queries: Vec<QueryMembers>,
}
fn same_base(a: &ResistanceParams, b: &ResistanceParams) -> bool {
    a.pivot == b.pivot
        && a.pivot_confirmation_minutes == b.pivot_confirmation_minutes
        && a.imbalance_timeframes == b.imbalance_timeframes
        && a.imbalance_min_width_percent == b.imbalance_min_width_percent
}
fn groups(
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    limits: &ResistanceBatchLimits,
) -> Result<Vec<Group>> {
    plan.base.validate().map_err(|e| request(e.to_string()))?;
    let mut maximum = plan.base.approach_distance_pct;
    let mut gate_capability = plan.base.require_divergence;
    for (coordinate, values) in plan.search.dimensions() {
        match coordinate {
            ResistanceCoordinate::ApproachDistancePct => {
                for value in values {
                    maximum = maximum.max(
                        serde_json::from_value(value.clone())
                            .map_err(|e| request(e.to_string()))?,
                    );
                }
            }
            ResistanceCoordinate::RequireDivergence => {
                gate_capability |= values.iter().any(|v| v.as_bool() == Some(true))
            }
            _ => {}
        }
    }
    let base_value = serde_json::to_value(&plan.base).map_err(|e| request(e.to_string()))?;
    let mut cores = Vec::with_capacity(candidates.len());
    for (index, candidate) in candidates.iter().enumerate() {
        if candidate.id.is_empty()
            || candidate.id.len() > 256
            || candidate.id.chars().any(char::is_control)
            || candidates[..index].iter().any(|old| old.id == candidate.id)
        {
            return Err(request("invalid or duplicate candidate ID"));
        }
        candidate
            .params
            .validate()
            .map_err(|e| request(e.to_string()))?;
        if candidate.params != plan.base {
            let value =
                serde_json::to_value(&candidate.params).map_err(|e| request(e.to_string()))?;
            for coordinate in ResistanceCoordinate::ALL {
                let effective = value
                    .pointer(coordinate.pointer())
                    .expect("typed declared coordinate");
                let allowed = match plan.search.dimensions().find(|(key, _)| *key == coordinate) {
                    Some((_, values)) => values.contains(effective),
                    None => base_value.pointer(coordinate.pointer()) == Some(effective),
                };
                if !allowed {
                    return Err(request(format!(
                        "candidate outside declared coordinate {}",
                        coordinate.key()
                    )));
                }
            }
        }
        let mut core = candidate
            .params
            .core_params()
            .map_err(|e| request(e.to_string()))?;
        core.approach_distance_pct =
            Fixed::from_units(i128::from(maximum.units())).map_err(|e| request(e.to_string()))?;
        core.require_divergence = gate_capability;
        cores.push(core);
    }
    let base_core = plan
        .base
        .core_params()
        .map_err(|e| request(e.to_string()))?;
    let mut groups = Vec::<Group>::new();
    // Prepare active divergence groups first. False-gate consumers can share
    // any compatible causal base, ignoring their inactive divergence metadata.
    for require_gate in [true, false] {
        for (index, candidate) in candidates
            .iter()
            .enumerate()
            .filter(|(_, c)| c.params.require_divergence == require_gate)
        {
            let mut core = cores[index].clone();
            let existing = groups.iter().position(|g| {
                if require_gate {
                    g.params == core
                } else {
                    same_base(&g.params, &core)
                }
            });
            let group = match existing {
                Some(i) => i,
                None => {
                    cap(
                        "groups",
                        (groups.len() + 1) as u128,
                        limits.max_groups as u128,
                    )?;
                    if !require_gate {
                        core.divergence = base_core.divergence;
                        core.divergence_timeframes = base_core.divergence_timeframes.clone();
                    }
                    groups.push(Group {
                        params: core,
                        queries: Vec::new(),
                    });
                    groups.len() - 1
                }
            };
            let query = ResistanceFeatureQuery {
                approach_distance_pct: Fixed::from_units(i128::from(
                    candidate.params.approach_distance_pct.units(),
                ))
                .map_err(|e| request(e.to_string()))?,
                require_divergence: require_gate,
            };
            let queries = &mut groups[group].queries;
            if let Some(slot) = queries.iter_mut().find(|slot| slot.query == query) {
                slot.members.push(index);
            } else {
                queries.push(QueryMembers {
                    query,
                    members: vec![index],
                });
            }
        }
    }
    Ok(groups)
}

fn end_open(source: &ResistanceSourceDescriptor, options: &ResistanceBatchOptions) -> i64 {
    source.through_unix.min((options.to_unix - 1) / 60 * 60)
}

fn wait_for_archive_worker(
    done: std::sync::mpsc::Receiver<()>,
    cancel: &CancelToken,
    mut check_control: impl FnMut(),
) {
    // Only the caller can poll the study clock and forward external cancellation.
    while !cancel.is_cancelled()
        && matches!(done.recv_timeout(std::time::Duration::from_millis(25)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout))
    {
        check_control();
    }
}

fn archive_pair(pair: &[crate::ResistanceInstrumentInput], options: &ResistanceBatchOptions) -> bool {
    pair.iter().all(|data| end_open(&data.source, options) > data.source.canonical_start_unix)
}

fn initial_output_bytes(instruments: usize, candidates: usize) -> usize {
    size_of::<ResistanceBatchResult>() + 64 // hex SHA-256
        + candidates.saturating_mul(size_of::<ResistanceCandidateResult>() + 1024)
        + instruments.saturating_mul(candidates).saturating_mul(size_of::<ResistanceInstrumentResult>() + 4096)
}

fn stream_output_bound(options: &ResistanceBatchOptions, cooldown: usize) -> (usize, usize) {
    let minutes = ((options.to_unix - options.from_unix) / 60 + 1) as usize;
    let slots = minutes.div_ceil(cooldown.max(1));
    let bytes = slots.saturating_mul(4096 + size_of::<ResistanceShortSetup>())
        .saturating_add(64 * size_of::<ResistanceShortSetup>());
    (slots, bytes)
}

impl ResistanceOperationArchives {
    pub fn reader_demand(&self, input: &ResistanceStudyInput, options: &ResistanceBatchOptions,
        limits: &ResistanceBatchLimits) -> usize {
        let remaining = limits.max_output_bytes.saturating_sub(initial_output_bytes(input.instruments.len(), 1));
        if limits.max_setups > 0 && remaining >= size_of::<ResistanceShortSetup>()
            && input.instruments.windows(2).any(|p| archive_pair(p, options)) {
            let frame = limits.core.max_evidence_items.saturating_mul(1024).saturating_add(64 * 1024);
            if frame.saturating_mul(8) < limits.max_working_bytes
                && input.instruments.windows(8).any(|p| archive_pair(p, options)) { 8 }
            else if frame.saturating_mul(4) < limits.max_working_bytes
                && input.instruments.windows(4).any(|p| archive_pair(p, options)) { 4 } else { 2 }
        } else {
            1
        }
    }
}
fn timeframe_bytes(params: &ResistanceShortParams) -> usize {
    (params.imbalance.timeframes.as_slice().len() + params.divergence_timeframes.as_slice().len())
        * size_of::<ResistanceTimeframe>()
}

fn setup_heap(setup: &ResistanceShortSetup) -> usize {
    let source = &setup.identity.source;
    setup.id.capacity()
        + setup.algorithm_id.capacity()
        + setup.algorithm_version.capacity()
        + setup.identity.consumer.capacity()
        + source.venue.capacity()
        + source.instrument.capacity()
        + source.source.capacity()
        + source.snapshot.capacity()
        + timeframe_bytes(&setup.params)
}

#[derive(Clone, Copy)]
enum SetupReservation<'a> {
    Standard,
    Manual,
    Bitmap(&'a ManualSignals),
}

// One candidate, one writer per instrument. Readers start only after all lanes join.
struct ManualSignals {
    offsets: Vec<(usize, usize)>,
    words: Vec<std::sync::atomic::AtomicU64>,
}

impl ManualSignals {
    fn new(input: &ResistanceStudyInput, options: &ResistanceBatchOptions, limit: usize,
        accounting: &mut OutputBudgetAccounting) -> Result<Self> {
        let span = |data: &crate::ResistanceInstrumentInput| {
            let first = data.bars.partition_point(|b| b.open_time_unix < options.from_unix.saturating_sub(60));
            let end = data.bars.partition_point(|b| b.open_time_unix < options.to_unix.saturating_sub(60));
            (first, end.saturating_sub(first).div_ceil(64))
        };
        let count = input.instruments.len();
        let words = input.instruments.iter().map(|d| span(d).1).sum::<usize>();
        let bytes = initial_output_bytes(count, 1).saturating_add(size_of::<Self>())
            .saturating_add(count.saturating_mul(size_of::<(usize, usize)>()))
            .saturating_add(words.saturating_mul(size_of::<std::sync::atomic::AtomicU64>()));
        accounting.check("output_bytes", "output_bytes_initial", bytes, limit);
        cap("output_bytes", bytes as u128, limit as u128)?;
        let mut offsets = Vec::with_capacity(count);
        let mut offset = 0;
        for data in &input.instruments {
            let (first, len) = span(data);
            offsets.push((first, offset));
            offset += len;
        }
        Ok(Self { offsets, words: (0..words).map(|_| 0.into()).collect() })
    }

    fn bytes(&self) -> usize {
        size_of::<Self>() + self.offsets.capacity() * size_of::<(usize, usize)>()
            + self.words.capacity() * size_of::<std::sync::atomic::AtomicU64>()
    }

    fn words(&self, index: usize) -> &[std::sync::atomic::AtomicU64] {
        let end = self.offsets.get(index + 1).map_or(self.words.len(), |p| p.1);
        &self.words[self.offsets[index].1..end]
    }

    fn indices(&self, index: usize) -> impl Iterator<Item = usize> + '_ {
        let first = self.offsets[index].0;
        self.words(index).iter().enumerate().flat_map(move |(word, value)| {
            let mut mask = value.load(std::sync::atomic::Ordering::Relaxed);
            std::iter::from_fn(move || {
                if mask == 0 { return None; }
                let bit = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                Some(first + word * 64 + bit)
            })
        })
    }
}

// Stack-owned by one Manual evaluation. No payloads, per-vector collection,
// logger or references survive the call; other adapters pass None.
#[derive(Default)]
struct OutputBudgetAccounting {
    visits: ResistanceManualVisitFailure,
    visit_failed: bool,
    emitted_setups: usize,
    nonempty_vectors: usize,
    fixed_overhead_bytes: usize,
    reserved_setup_slots: usize,
    accepted_setup_heap_bytes: usize,
    failure: Option<ResistanceManualOutputBudgetFailure>,
}
impl OutputBudgetAccounting {
    fn check(
        &mut self,
        resource: &'static str,
        stage: &'static str,
        requested: usize,
        limit: usize,
    ) {
        if requested > limit {
            let accepted = self
                .fixed_overhead_bytes
                .saturating_add(
                    self.reserved_setup_slots
                        .saturating_mul(size_of::<ResistanceShortSetup>()),
                )
                .saturating_add(self.accepted_setup_heap_bytes);
            self.failure = Some(ResistanceManualOutputBudgetFailure {
                resource,
                stage,
                requested: requested as u128,
                limit: limit as u128,
                emitted_setups: self.emitted_setups,
                nonempty_vectors: self.nonempty_vectors,
                fixed_overhead_bytes: self.fixed_overhead_bytes,
                used_setup_slots: self.emitted_setups,
                reserved_setup_slots: self.reserved_setup_slots,
                setup_slot_bytes: size_of::<ResistanceShortSetup>(),
                accepted_setup_heap_bytes: self.accepted_setup_heap_bytes,
                accepted_prefix_budget_bytes: accepted,
                pending_failed_charge_bytes: requested.saturating_sub(accepted),
            });
        }
    }
}

/// Evaluate only this admitted batch. No product expansion, cache, late-trial
/// spool, optimizer routing or private checkpoint/persisted-format changes.
/// Error/cancel returns no partial result; all local cores/frames/outputs drop.
pub fn evaluate_resistance_batch(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    limits: &ResistanceBatchLimits,
    cancel: &CancelToken,
    mut progress: impl FnMut(ResistanceBatchProgress),
) -> Result<ResistanceBatchResult> {
    evaluate_resistance_batch_impl(
        input,
        plan,
        candidates,
        options,
        limits,
        cancel,
        None,
        &mut progress,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_resistance_batch_parallel(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    limits: &ResistanceBatchLimits,
    cancel: &CancelToken,
    threads: usize,
    mut progress: impl FnMut(ResistanceBatchProgress),
) -> Result<ResistanceBatchResult> {
    evaluate_resistance_batch_impl(
        input, plan, candidates, options, limits, cancel,
        Some(ResistanceBatchStorage::ColdParallel(threads)), &mut progress,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_resistance_batch_with_archives(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    limits: &ResistanceBatchLimits,
    cancel: &CancelToken,
    archives: &mut ResistanceOperationArchives,
    mut progress: impl FnMut(ResistanceBatchProgress),
) -> Result<ResistanceBatchResult> {
    evaluate_resistance_batch_impl(
        input,
        plan,
        candidates,
        options,
        limits,
        cancel,
        Some(ResistanceBatchStorage::Archived(archives)),
        &mut progress,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_resistance_batch_impl(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    limits: &ResistanceBatchLimits,
    cancel: &CancelToken,
    storage: Option<ResistanceBatchStorage<'_>>,
    progress: &mut dyn FnMut(ResistanceBatchProgress),
) -> Result<ResistanceBatchResult> {
    evaluate_resistance_batch_with_output_budget_impl(
        input,
        plan,
        candidates,
        options,
        limits,
        cancel,
        storage,
        SetupReservation::Standard,
        None,
        progress,
    )
}

#[allow(clippy::too_many_arguments)]
fn evaluate_resistance_batch_with_output_budget_impl(
    input: &ResistanceStudyInput,
    plan: &ResistanceBatchPlan,
    candidates: &[ResistanceBatchCandidate],
    options: &ResistanceBatchOptions,
    limits: &ResistanceBatchLimits,
    cancel: &CancelToken,
    mut storage: Option<ResistanceBatchStorage<'_>>,
    reservation: SetupReservation,
    mut accounting: Option<&mut OutputBudgetAccounting>,
    progress: &mut dyn FnMut(ResistanceBatchProgress),
) -> Result<ResistanceBatchResult> {
    cancelled(cancel, 0)?;
    if options.run_id.is_empty()
        || options.run_id.len() > 256
        || options.run_id.chars().any(char::is_control)
        || options.from_unix < 0
        || options.to_unix <= options.from_unix
        || options.to_unix > 253_402_300_800
        || options.bootstrap.emission_floor() < 0
        || options.bootstrap.emission_floor() > options.from_unix
        || candidates.is_empty()
        || limits.max_candidates == 0
        || limits.max_groups == 0
        || limits.max_working_bytes == 0
    {
        return Err(request("invalid run/bounds/bootstrap/batch limits"));
    }
    cap(
        "candidates",
        candidates.len() as u128,
        limits.max_candidates as u128,
    )?;
    // Reserve all bounded config/group metadata and source identities before
    // allocation. Scratch never contains a history-wide frame collection.
    let metadata = candidates
        .len()
        .saturating_mul(32 * 1024)
        .saturating_add(input.instruments.len().saturating_mul(4096))
        .saturating_add(64 * 1024);
    let frame_budget = limits
        .core
        .max_evidence_items
        .saturating_mul(1024)
        .saturating_add(64 * 1024);
    let mut working =
        metadata
            .saturating_add(frame_budget)
            .saturating_add(storage.as_ref().map_or(0, |storage| match storage {
                ResistanceBatchStorage::Archived(store) => store.working_reservation(),
                ResistanceBatchStorage::Compact(..) | ResistanceBatchStorage::ColdParallel(_) => 0,
            }));
    cap(
        "working_bytes",
        working.saturating_add(2 * size_of::<ResistanceCore>()) as u128,
        limits.max_working_bytes as u128,
    )?;
    let groups = groups(plan, candidates, limits)?;
    let (identities, compact_queries) = match storage.as_mut() {
        Some(ResistanceBatchStorage::Compact(store, scope)) => {
            let queries = compact::queries(plan, store.query_limit())?;
            store.sources(input, *scope, limits, cancel)?;
            (store.identities(), queries)
        }
        Some(ResistanceBatchStorage::Archived(store)) => {
            let ids = match store.verified.as_mut().filter(|proof| proof.matches(input))
                .and_then(|proof| Some((proof.research.as_ref()?.0, &mut proof.identities))) {
                Some((bytes, cached)) => {
                    cancelled(cancel, 0)?;
                    cap("snapshot_bytes", bytes as u128, limits.max_input_bytes as u128)?;
                    if let Some(ids) = cached {
                        ids.clone()
                    } else {
                        let ids = validate_sources(input, limits, cancel)?;
                        working = working.saturating_add(archive::identity_bytes(&ids));
                        cap("working_bytes", working.saturating_add(2 * size_of::<ResistanceCore>()) as u128,
                            limits.max_working_bytes as u128)?;
                        *cached = Some(ids.clone());
                        ids
                    }
                }
                _ => validate_sources(input, limits, cancel)?,
            };
            (ids, Vec::new())
        }
        None | Some(ResistanceBatchStorage::ColdParallel(_)) => (validate_sources(input, limits, cancel)?, Vec::new()),
    };
    if let Some(ResistanceBatchStorage::Compact(store, _)) = storage.as_mut() {
        working = working.saturating_add(store.reserve_groups(
            &groups,
            &compact_queries,
            limits,
            working,
            cancel,
        )?);
        cap(
            "working_bytes",
            working.saturating_add(2 * size_of::<ResistanceCore>()) as u128,
            limits.max_working_bytes as u128,
        )?;
    }
    let planned_steps = input.instruments.iter().try_fold(0_u64, |sum, data| {
        let last_close = (options.to_unix - 1) / 60 * 60;
        // A declared canonical origin after the requested close window proves
        // there are no eligible real minutes. Otherwise a short frozen prefix
        // is not proof of absent tail: fail before claiming successful coverage.
        if last_close >= options.from_unix
            && data.source.canonical_start_unix < last_close
            && (data.source.through_unix < last_close
                || data.source.observation_cutoff < last_close)
        {
            return Err(ResistanceEvaluationError::InvalidInput(
                "frozen source does not cover requested last signal close".into(),
            ));
        }
        let minutes = end_open(&data.source, options)
            .saturating_sub(data.source.canonical_start_unix)
            .max(0) as u64
            / 60;
        sum.checked_add(
            minutes
                .checked_mul(groups.len() as u64)
                .ok_or_else(|| request("step count overflow"))?,
        )
        .ok_or_else(|| request("step count overflow"))
    })?;
    let threads = match &storage {
        Some(ResistanceBatchStorage::ColdParallel(n)) => (*n).min(input.instruments.len()),
        _ => 1,
    };
    if storage.is_none() || matches!(storage, Some(ResistanceBatchStorage::ColdParallel(_))) {
        cap(
            "core_steps",
            u128::from(planned_steps),
            u128::from(limits.max_core_steps),
        )?;
    }
    let plan_hash = digest(&(
        RESISTANCE_SHORT_ALGORITHM_ID,
        RESISTANCE_SHORT_ALGORITHM_VERSION,
        RESISTANCE_DEPENDENCIES,
        plan,
        options,
    ))?;
    let consumers = candidates
        .iter()
        .map(|c| digest(&(&plan_hash, &c.id, &c.params)))
        .collect::<Result<Vec<_>>>()?;
    let mut output_bytes = initial_output_bytes(input.instruments.len(), candidates.len());
    if let SetupReservation::Bitmap(signals) = reservation {
        assert_eq!(candidates.len(), 1);
        output_bytes = output_bytes.saturating_add(signals.bytes());
    }
    if let Some(accounting) = accounting.as_deref_mut() {
        accounting.check(
            "output_bytes",
            "output_bytes_initial",
            output_bytes,
            limits.max_output_bytes,
        );
    }
    cap(
        "output_bytes",
        output_bytes as u128,
        limits.max_output_bytes as u128,
    )?;
    if let Some(accounting) = accounting.as_deref_mut() {
        accounting.fixed_overhead_bytes = output_bytes;
    }
    let mut outputs = candidates
        .iter()
        .map(|candidate| ResistanceCandidateResult {
            id: candidate.id.clone(),
            params: candidate.params.clone(),
            instruments: Vec::with_capacity(input.instruments.len()),
        })
        .collect::<Vec<_>>();
    let mut counters = ResistanceBatchProgress::default();
    let mut peak = working;
    let compact_order = matches!(storage, Some(ResistanceBatchStorage::Compact(..)));
    // A visit owns its minute stream and consumers, never the output order.
    let evaluate_visit = |source_index: usize,
                          group_index: usize,
                          limits: &ResistanceBatchLimits,
                          storage: &mut Option<ResistanceBatchStorage<'_>>,
                          reader: Option<archive::FrameStream<'_>>,
                          mut counters: ResistanceBatchProgress,
                          mut output_bytes: usize,
                          mut prefix: Option<std::sync::mpsc::Receiver<(usize, usize)>>,
                          mut accounting: Option<&mut OutputBudgetAccounting>,
                          progress: &mut dyn FnMut(ResistanceBatchProgress)| -> Result<_> {
        let mut prior = (0, 0);
        let data = &input.instruments[source_index];
        let identity = &identities[source_index];
        let group = &groups[group_index];
        cancelled(cancel, counters.core_steps)?;
        let mut core_limits = limits.core;
        // A prepared frame can clone variable-sized divergence evidence
        // from retained state. Reserve a second core-sized upper bound in
        // addition to the item-bounded frame metadata, not one KiB/zone.
        core_limits.max_retained_bytes = core_limits
            .max_retained_bytes
            .min((limits.max_working_bytes - working) / 2);
        let end = end_open(&data.source, options);
        let (mut stream, mut compact_stream) = if let Some(reader) = reader {
            (Some(reader), None)
        } else if end > identity.canonical_start {
            match storage.as_mut() {
                Some(ResistanceBatchStorage::Archived(store)) => (
                    Some(store.frames(identity.clone(), group.params.clone(), end, core_limits)?),
                    None,
                ),
                Some(ResistanceBatchStorage::Compact(store, _)) => (
                    None,
                    Some(store.frames(
                        identity,
                        &group.params,
                        end,
                        core_limits,
                        &compact_queries,
                        cancel,
                    )?),
                ),
                _ => (None, None),
            }
        } else {
            (None, None)
        };
        let mut core = if stream.is_none() && compact_stream.is_none() {
            Some(
                ResistanceCore::new(identity.clone(), group.params.clone(), core_limits)
                    .map_err(ResistanceEvaluationError::Core)?,
            )
        } else {
            None
        };
        let core_bytes = if let Some(feed) = &compact_stream {
            feed.core_bytes()
        } else if let Some(feed) = &stream {
            feed.core_bytes()
        } else {
            core.as_ref().expect("cold core").reserved_capacity_bytes()
        };
        cap(
            "working_bytes",
            working.saturating_add(2 * core_bytes) as u128,
            limits.max_working_bytes as u128,
        )?;
        let visit_peak = working.saturating_add(2 * core_bytes);
        let mut members = Vec::new();
        for slot in &group.queries {
            for &index in &slot.members {
                let consumer = ResistanceShortConsumer::new(
                    ResistanceDetectorIdentity {
                        source: identity.clone(),
                        consumer: consumers[index].clone(),
                    },
                    candidates[index].params.clone(),
                    options.bootstrap,
                )
                .map_err(ResistanceEvaluationError::Detector)?;
                let result = ResistanceInstrumentResult {
                    source: data.source.clone(),
                    identity: consumer.identity().clone(),
                    decisions: Default::default(),
                    export_minutes: 0,
                    unavailable_export_minutes: 0,
                    historical_gap_from: None,
                    previous_raw_close_unix: None,
                    next_open_at: identity.canonical_start,
                    last_signal_at: None,
                    setups: Vec::new(),
                };
                members.push((index, consumer, result));
            }
        }
        let mut row = 0;
        let mut at = identity.canonical_start;
        while at < end {
            cancelled(cancel, counters.core_steps)?;
            let uses_core = compact_stream.as_ref().map_or_else(
                || stream.as_ref().is_none_or(|feed| feed.uses_core()),
                |feed| feed.uses_core(),
            );
            let value = if compact_stream.is_some() && !uses_core {
                None
            } else if data
                .bars
                .get(row)
                .is_some_and(|bar| bar.open_time_unix == at)
            {
                let value = hlc(&data.bars[row])?;
                row += 1;
                Some(value)
            } else {
                None
            };
            if uses_core {
                cap(
                    "core_steps",
                    u128::from(counters.core_steps) + 1,
                    u128::from(limits.max_core_steps),
                )?;
            }
            let prepared = if let Some(feed) = &mut compact_stream {
                feed.next(at, value)?
            } else {
                compact::Prepared::Native(match &mut stream {
                    Some(feed) => feed.next(at, value)?,
                    None => core
                        .as_mut()
                        .expect("cold core")
                        .step_shared(at, value)
                        .map_err(ResistanceEvaluationError::Core)?,
                })
            };
            counters.core_steps += u64::from(uses_core);
            if let Some(feed) = &mut compact_stream {
                feed.capture(&prepared)
                    .inspect_err(|_| progress(counters))?;
                if uses_core {
                    counters.assessments += compact_queries.len() as u64;
                }
            }
            let close = at + 60;
            let export = close >= options.from_unix && close < options.to_unix;
            let mut offset = 0;
            for slot in &group.queries {
                let assessment = prepared
                    .assess(slot.query)
                    .map_err(ResistanceEvaluationError::Core)?;
                counters.assessments += 1;
                // Members were built in this exact query-slot order. Each
                // consumer is visited once, without an O(N^2) ID lookup.
                for (_, consumer, result) in &mut members[offset..offset + slot.members.len()] {
                    cancelled(cancel, counters.core_steps)?;
                    let emission = consumer
                        .push_features(&assessment, data.source.observation_cutoff)
                        .map_err(ResistanceEvaluationError::Detector)?;
                    if close < options.from_unix {
                        result.previous_raw_close_unix = consumer.last_signal_at();
                    }
                    result.decisions.record(emission.decision);
                    if let ResistanceReadiness::HistoricalGap { from_at } = assessment.readiness() {
                        result.historical_gap_from = Some(*from_at);
                    }
                    if export {
                        result.export_minutes += 1;
                        result.unavailable_export_minutes +=
                            u64::from(emission.decision == ResistanceDecision::Unavailable);
                    }
                    if let Some(setup) = emission.setup.filter(|_| export) {
                        // Only the first allocation needs the preceding stream's
                        // exact prefix. Indicator work can overlap until then.
                        if let Some(rx) = prefix.take() {
                            prior = rx.recv().map_err(|_| ResistanceEvaluationError::Cancelled {
                                core_steps: counters.core_steps,
                            })?;
                            (output_bytes, counters.setups) = prior;
                            cancelled(cancel, counters.core_steps)?;
                        }
                        if counters.setups >= limits.max_setups {
                            progress(counters);
                        }
                        cap(
                            "setups",
                            (counters.setups as u128) + 1,
                            limits.max_setups as u128,
                        )?;
                        if let SetupReservation::Bitmap(signals) = reservation {
                            let index = row.checked_sub(1).ok_or_else(|| request("missing signal bar"))?;
                            if data.bars[index].open_time_unix != setup.open_time_unix || setup.close_time_unix != close {
                                return Err(request("signal bar mismatch"));
                            }
                            let bit = index.checked_sub(signals.offsets[source_index].0)
                                .ok_or_else(|| request("signal before export"))?;
                            let word = signals.words(source_index).get(bit / 64)
                                .ok_or_else(|| request("signal past export"))?;
                            let mask = 1u64 << (bit % 64);
                            if word.fetch_or(mask, std::sync::atomic::Ordering::Relaxed) & mask != 0 {
                                return Err(request("duplicate manual signal"));
                            }
                            counters.setups += 1;
                            if let Some(accounting) = accounting.as_deref_mut() {
                                accounting.emitted_setups += 1;
                            }
                            continue;
                        }
                        let heap_bytes = setup_heap(&setup);
                        if result.setups.len() == result.setups.capacity() {
                            let extra = match reservation {
                                SetupReservation::Standard => {
                                    (limits.max_setups - counters.setups).min(64)
                                }
                                SetupReservation::Bitmap(_) => unreachable!(),
                                SetupReservation::Manual => {
                                    // Leave room for this setup's heap, and allow a
                                    // smaller final block without relaxing the cap.
                                    let available = limits
                                        .max_output_bytes
                                        .saturating_sub(output_bytes)
                                        .saturating_sub(heap_bytes)
                                        / size_of::<ResistanceShortSetup>();
                                    (limits.max_setups - counters.setups)
                                        .min(4)
                                        .min(available.max(1))
                                }
                            };
                            let requested = output_bytes
                                .saturating_add(extra * size_of::<ResistanceShortSetup>());
                            if let Some(accounting) = accounting.as_deref_mut() {
                                accounting.check(
                                    "output_bytes",
                                    "output_bytes_slots",
                                    requested,
                                    limits.max_output_bytes,
                                );
                            }
                            cap(
                                "output_bytes",
                                requested as u128,
                                limits.max_output_bytes as u128,
                            )?;
                            let old = result.setups.capacity();
                            result
                                .setups
                                .try_reserve_exact(extra)
                                .map_err(ResistanceEvaluationError::Allocation)?;
                            if let Some(accounting) = accounting.as_deref_mut() {
                                accounting.reserved_setup_slots += result.setups.capacity() - old;
                            }
                            output_bytes = output_bytes.saturating_add(
                                (result.setups.capacity() - old)
                                    * size_of::<ResistanceShortSetup>(),
                            );
                        }
                        output_bytes = output_bytes.saturating_add(heap_bytes);
                        if let Some(accounting) = accounting.as_deref_mut() {
                            accounting.check(
                                "output_bytes",
                                "output_bytes_heap",
                                output_bytes,
                                limits.max_output_bytes,
                            );
                        }
                        cap(
                            "output_bytes",
                            output_bytes as u128,
                            limits.max_output_bytes as u128,
                        )?;
                        if let Some(accounting) = accounting.as_deref_mut() {
                            accounting.accepted_setup_heap_bytes += heap_bytes;
                            accounting.emitted_setups += 1;
                            accounting.nonempty_vectors += usize::from(result.setups.is_empty());
                        }
                        result.setups.push(setup);
                        counters.setups += 1;
                    }
                }
                offset += slot.members.len();
            }
            at = close;
            progress(counters);
            cancelled(cancel, counters.core_steps)?;
        }
        if let Some(feed) = compact_stream {
            feed.finish(cancel)?;
        }
        let sealed = stream.map(archive::FrameStream::finish).transpose()?.flatten();
        counters.setups -= prior.1;
        Ok((members, counters, output_bytes - prior.0, visit_peak, sealed))
    };
    let visits = input.instruments.len() * groups.len();
    let per_worker = working.saturating_add(limits.core.max_retained_bytes.saturating_mul(2));
    let threads = threads.min(limits.max_working_bytes / per_worker);
    let pool = if threads > 1 {
        Some(rayon::ThreadPoolBuilder::new().num_threads(threads).build()
            .map_err(|error| ResistanceEvaluationError::InvalidInput(error.to_string()))?)
    } else { None };
    // Warmup cannot export setups. A consumer emits at most once per cooldown.
    let (slots, bytes) = candidates.iter().fold((0usize, 0usize), |(slots, bytes), candidate| {
        let (n, b) = stream_output_bound(options, candidate.params.cooldown_minutes as usize);
        (slots.saturating_add(n), bytes.saturating_add(b))
    });
    let mut visit = 0;
    'visits: while visit < visits {
        let width = threads.min(visits - visit);
        if let Some(pool) = &pool
            && width > 1
            && slots.saturating_mul(width).saturating_add(64) <= limits.max_setups - counters.setups
            && bytes.saturating_mul(width) <= limits.max_output_bytes - output_bytes
        {
            use rayon::prelude::*;
            let mut lane = *limits;
            lane.max_working_bytes /= width;
            lane.max_output_bytes = (limits.max_output_bytes - output_bytes) / width;
            let results = pool.install(|| (visit..visit + width).into_par_iter().map(|i| {
                evaluate_visit(i / groups.len(), i % groups.len(), &lane, &mut None, None,
                    ResistanceBatchProgress::default(), 0, None, None, &mut |_| {})
            }).collect::<Vec<_>>());
            let mut wave_peak = 0;
            for result in results {
                let (members, delta, used, visit_peak, sealed) = result?;
                debug_assert!(sealed.is_none());
                counters.core_steps += delta.core_steps;
                counters.assessments += delta.assessments;
                counters.setups += delta.setups;
                output_bytes += used;
                wave_peak += visit_peak;
                for (index, consumer, mut result) in members {
                    result.next_open_at = consumer.next_open_at();
                    result.last_signal_at = consumer.last_signal_at();
                    outputs[index].instruments.push(result);
                }
                progress(counters);
            }
            peak = peak.max(wave_peak);
            visit += width;
            continue;
        }
        // Keep the first stream on the caller for deadline/progress checks.
        if let Some(ResistanceBatchStorage::Archived(store)) = storage.as_mut()
            && store.reader_threads >= 2 && groups.len() == 1 && candidates.len() == 1
            && visit + 1 < visits
            && (matches!(reservation, SetupReservation::Manual | SetupReservation::Bitmap(_))
                || (slots.saturating_mul(2).saturating_add(64) <= limits.max_setups - counters.setups
                    && bytes.saturating_mul(2) <= limits.max_output_bytes - output_bytes))
            && archive_pair(&input.instruments[visit..visit + 2], options)
        {
            let binding = |i: usize| setups_indicators::ResistanceArchiveBinding::new(
                identities[i].clone(), groups[0].params.clone(), end_open(&input.instruments[i].source, options),
            ).map_err(ResistanceEvaluationError::Archive);
            let mut core_limits = limits.core;
            core_limits.max_retained_bytes = core_limits.max_retained_bytes.min((limits.max_working_bytes - working) / 2);
            for width in [8, 4, 2] {
                if (width > store.reader_threads && store.extra_readers.as_ref().is_none_or(|(max, _, _)| width > *max))
                    || (width == 8 && !matches!(reservation, SetupReservation::Bitmap(_)))
                    || visit + width > visits
                    || !archive_pair(&input.instruments[visit..visit + width], options)
                    || (width > 2 && matches!(reservation, SetupReservation::Standard))
                {
                    continue;
                }
                // Prefer an independent pair over four streams waiting on the first signal.
                // If neither fits, retain the exact ordered prefix for the widest wave.
                let shares = |n: usize| {
                    let share = (limits.max_output_bytes - output_bytes) / n;
                    let setup_share = (limits.max_setups - counters.setups) / n;
                    // All bitmap words were charged before starting any lane.
                    if matches!(reservation, SetupReservation::Bitmap(_)) {
                        return (slots <= setup_share).then_some((share, setup_share));
                    }
                    let fits = !matches!(reservation, SetupReservation::Standard)
                        && slots.saturating_add(3) <= setup_share
                        && identities[visit..visit + n].iter().all(|id| {
                            // Detector clones the identity and emits a hex SHA-256 ID.
                            let heap = 64 + RESISTANCE_SHORT_ALGORITHM_ID.len()
                                + RESISTANCE_SHORT_ALGORITHM_VERSION.len() + consumers[0].len()
                                + id.venue.len() + id.instrument.len() + id.source.len() + id.snapshot.len()
                                + timeframe_bytes(&candidates[0].params);
                            slots.saturating_mul(heap + size_of::<ResistanceShortSetup>())
                                .saturating_add(3 * size_of::<ResistanceShortSetup>()) <= share
                        });
                    fits.then_some((share, setup_share))
                };
                let budget = shares(width);
                if width > 2 && budget.is_none() && shares(2).is_some() {
                    continue;
                }
                let extra = metadata
                    .saturating_add(frame_budget)
                    .saturating_add(store.extra_stream_bytes());
                let wave_working = working.saturating_add(extra.saturating_mul(width - 1));
                // Only concurrent scratch may use the wider lease. Per-stream,
                // analytics and Original limits remain the study's own limits.
                let base_limit = limits.max_working_bytes.max(store.wave_bytes);
                let mut wave_limit = base_limit;
                if width > store.reader_threads && let Some((_, ceiling, _)) = &store.extra_readers {
                    wave_limit = (*ceiling).min(limits.max_working_bytes.saturating_mul(width));
                }
                if wave_working >= wave_limit {
                    continue;
                }
                let remaining = limits.max_core_steps.saturating_sub(counters.core_steps);
                let steps_before = store.stats().core_steps;
                let mut latest = counters;
                let (left_result, others, wave_peak) = {
                    let _extra_readers = if width > store.reader_threads {
                        let (_, _, acquire) = store.extra_readers.as_ref().expect("checked reader grant");
                        let threads = width - store.reader_threads;
                        match acquire(threads, wave_limit.saturating_sub(base_limit)) {
                            Some(guard) => Some(guard),
                            None if width == 4 && wave_limit > base_limit && wave_working < base_limit => {
                                let Some(guard) = acquire(threads, 0) else { continue };
                                wave_limit = base_limit;
                                Some(guard)
                            }
                            None => continue,
                        }
                    } else {
                        None
                    };
                    let available = (wave_limit - wave_working) / 2;
                    let streams = if width == 8 {
                        store.open_wave(
                            [binding(visit)?, binding(visit + 1)?, binding(visit + 2)?, binding(visit + 3)?,
                             binding(visit + 4)?, binding(visit + 5)?, binding(visit + 6)?, binding(visit + 7)?],
                            core_limits, available, remaining,
                        )?
                    } else if width == 4 {
                        store.open_wave(
                            [
                                binding(visit)?,
                                binding(visit + 1)?,
                                binding(visit + 2)?,
                                binding(visit + 3)?,
                            ],
                            core_limits,
                            available,
                            remaining,
                        )?
                    } else {
                        store.open_wave(
                            [binding(visit)?, binding(visit + 1)?],
                            core_limits,
                            available,
                            remaining,
                        )?
                    };
                    let Some(streams) = streams else { continue };
                    let wave_peak = wave_working + streams.iter().map(|s| 2 * s.core_bytes()).sum::<usize>();
                    debug_assert!(wave_peak <= wave_limit);
                    let mut streams = streams.into_iter();
                    let first = streams.next().unwrap();
                    let mut lane = *limits;
                    let mut lead = *limits;
                    if let Some((share, setup_share)) = budget {
                        lane.max_output_bytes = share;
                        lane.max_setups = setup_share;
                        lead.max_output_bytes = output_bytes + share;
                        lead.max_setups = counters.setups + setup_share;
                    }
                    let (left_result, others) = std::thread::scope(|scope| {
                        let mut workers = Vec::with_capacity(width - 1);
                        for (offset, stream) in streams.enumerate() {
                            let (send, receive) = std::sync::mpsc::sync_channel(1);
                            let (finished, done) = std::sync::mpsc::sync_channel::<()>(0);
                            let evaluate = &evaluate_visit;
                            let worker = scope.spawn(move || {
                                let _finished = finished;
                                let mut account = OutputBudgetAccounting::default();
                                let mut last = ResistanceBatchProgress::default();
                                let result = evaluate(
                                    visit + offset + 1,
                                    0,
                                    &lane,
                                    &mut None,
                                    Some(stream),
                                    Default::default(),
                                    0,
                                    budget.is_none().then_some(receive),
                                    Some(&mut account),
                                    &mut |p| last = p,
                                );
                                (result, account, last)
                            });
                            workers.push((send, done, worker));
                        }
                        let result = evaluate_visit(
                            visit,
                            0,
                            &lead,
                            &mut None,
                            Some(first),
                            counters,
                            output_bytes,
                            None,
                            accounting.as_deref_mut(),
                            &mut |p| {
                                latest = p;
                                progress(p);
                            },
                        );
                        let mut prefix = result.as_ref().ok().map(|(_, p, used, _, _)| (*used, p.setups));
                        let mut others = Vec::with_capacity(width - 1);
                        for (send, done, worker) in workers {
                            // A signal-free worker may already have dropped its receiver.
                            if let Some(value) = prefix {
                                let _ = send.send(value);
                            }
                            drop(send);
                            wait_for_archive_worker(done, cancel, || progress(latest));
                            let item = worker.join().expect("archive worker panicked");
                            prefix = prefix.and_then(|(bytes, setups)| {
                                item.0
                                    .as_ref()
                                    .ok()
                                    .map(|(_, p, used, _, _)| (bytes + used, setups + p.setups))
                            });
                            others.push(item);
                        }
                        (result, others)
                    });
                    (left_result, others, wave_peak)
                };
                // Join flushes actual steps even on interrupted streams.
                let actual = counters.core_steps + (store.stats().core_steps - steps_before);
                if left_result.is_err() || others.iter().any(|item| item.0.is_err()) || cancel.is_cancelled() {
                    latest.core_steps = actual;
                    for (_, _, last) in &others {
                        latest.assessments += last.assessments;
                        if budget.is_some() {
                            latest.setups += last.setups;
                        } else {
                            latest.setups = latest.setups.max(last.setups);
                        }
                    }
                    progress(latest);
                }
                let reconcile = |error| match error {
                    ResistanceEvaluationError::Cancelled { .. } => {
                        ResistanceEvaluationError::Cancelled { core_steps: actual }
                    }
                    other => other,
                };
                let (mut members, mut next, mut used, _, left_entry) = left_result.map_err(reconcile)?;
                let mut entries = Vec::with_capacity(width);
                entries.extend(left_entry);
                for (right_result, right_account, _) in others {
                    if let Some(total) = accounting.as_deref_mut() {
                        total.reserved_setup_slots += right_account.reserved_setup_slots;
                        total.accepted_setup_heap_bytes += right_account.accepted_setup_heap_bytes;
                        total.emitted_setups += right_account.emitted_setups;
                        total.nonempty_vectors += right_account.nonempty_vectors;
                        if let Some(failure) = right_account.failure {
                            total.check(
                                failure.resource,
                                failure.stage,
                                failure.requested as usize,
                                limits.max_output_bytes,
                            );
                        }
                    }
                    let (right_members, delta, right_bytes, _, right_entry) = right_result.map_err(reconcile)?;
                    next.core_steps += delta.core_steps;
                    next.assessments += delta.assessments;
                    next.setups += delta.setups;
                    used += right_bytes;
                    members.extend(right_members);
                    entries.extend(right_entry);
                }
                debug_assert_eq!(next.core_steps, actual);
                cancelled(cancel, next.core_steps)?;
                counters = next;
                output_bytes = used;
                store.record_wave(width);
                peak = peak.max(wave_peak);
                for (index, consumer, mut result) in members {
                    result.next_open_at = consumer.next_open_at();
                    result.last_signal_at = consumer.last_signal_at();
                    outputs[index].instruments.push(result);
                }
                for entry in entries {
                    store.publish(entry)?;
                }
                progress(counters);
                cancelled(cancel, counters.core_steps)?;
                visit += width;
                continue 'visits;
            }
        }
        let (source_index, group_index) = if compact_order {
            (
                visit % input.instruments.len(),
                visit / input.instruments.len(),
            )
        } else {
            (visit / groups.len(), visit % groups.len())
        };
        let (members, next, bytes, visit_peak, sealed) = evaluate_visit(
            source_index,
            group_index,
            limits,
            &mut storage,
            None,
            counters,
            output_bytes,
            None,
            accounting.as_deref_mut(),
            progress,
        )?;
        if let Some(entry) = sealed {
            let Some(ResistanceBatchStorage::Archived(store)) = storage.as_mut() else {
                unreachable!("archive writer without owner");
            };
            store.publish(entry)?;
        }
        counters = next;
        visit += 1;
        output_bytes = bytes;
        peak = peak.max(visit_peak);
        for (index, consumer, mut result) in members {
            result.next_open_at = consumer.next_open_at();
            result.last_signal_at = consumer.last_signal_at();
            outputs[index].instruments.push(result);
        }
    }
    cancelled(cancel, counters.core_steps)?;
    Ok(ResistanceBatchResult {
        plan_hash,
        group_count: groups.len(),
        progress: counters,
        peak_working_bytes: peak,
        reserved_output_bytes: output_bytes,
        candidates: outputs,
    })
}

#[cfg(test)]
#[path = "resistance_evaluation_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "resistance_feature_experiment_tests.rs"]
mod feature_experiment_tests;
