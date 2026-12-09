//! One operation owns one bounded RAM tape. Only the native core records,
//! seals, validates and opens assessments; optimizer owns bytes and lifecycle.
use super::*;
use setups_indicators::{
    ResistanceAssessment, ResistanceCompactReader, ResistanceCompactRecord,
    ResistanceCompactRecording, ResistanceCompactSeal, ResistancePreparedFrame,
};

const STORE_OVERHEAD: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResistanceCompactStoreLimits {
    pub max_retained_bytes: usize,
    pub max_queries: usize,
}
impl Default for ResistanceCompactStoreLimits {
    fn default() -> Self {
        Self {
            max_retained_bytes: 8 * 1024 * 1024,
            max_queries: 256,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResistanceCompactStoreStats {
    pub builds: u64,
    pub hits: u64,
    pub evictions: u64,
    pub recorded_rows: u64,
    pub replayed_rows: u64,
    pub core_steps: u64,
    pub source_validations: u64,
    pub retained_bytes: usize,
}

/// Created only by the study controller after authenticating the frozen input
/// and original study/checkpoint scope. Never accepted from public DTOs.
#[derive(Clone, Copy)]
pub(super) struct Scope<'a> {
    pub input: &'a ResistanceStudyInput,
    pub hash: &'a str,
    pub options: &'a ResistanceBatchOptions,
}

struct Sources {
    context: [u8; 32],
    identities: Vec<Identity>,
    ends: Vec<i64>,
    input_bytes: usize,
    candle_hash: String,
    retained: usize,
}
struct Entry {
    // Routing only. Native seal.validate_for/open remain the trust boundary.
    group: String,
    segments: Vec<Segment>,
    bytes: Vec<u8>,
}
struct Layout {
    start: usize,
    end: usize,
    prior: usize,
    count: usize,
    payload: usize,
    reserved: usize,
}
fn layout(
    sources: &Sources,
    recording: &ResistanceCompactRecording,
    source: usize,
) -> Result<Layout> {
    let mut start = 0_usize;
    let mut payload = 0_usize;
    let mut prior = 0;
    let mut count = 0_usize;
    for (index, (id, &end)) in sources.identities.iter().zip(&sources.ends).enumerate() {
        if end <= id.canonical_start {
            continue;
        }
        let rows = usize::try_from((end - id.canonical_start) / 60)
            .map_err(|_| request("compact row overflow"))?;
        let bytes = rows
            .checked_mul(recording.row_bytes())
            .ok_or_else(|| request("compact payload overflow"))?;
        if index < source {
            start = start
                .checked_add(bytes)
                .ok_or_else(|| request("compact offset overflow"))?;
            prior += 1;
        }
        payload = payload
            .checked_add(bytes)
            .ok_or_else(|| request("compact payload overflow"))?;
        count += 1;
    }
    let end = start
        .checked_add(
            recording
                .rows()
                .checked_mul(recording.row_bytes())
                .ok_or_else(|| request("compact payload overflow"))?,
        )
        .ok_or_else(|| request("compact offset overflow"))?;
    // Native metadata plus at most four additional 128-byte identity strings.
    let metadata = count
        .saturating_mul(
            recording
                .retained_capacity_bytes()
                .saturating_add(512)
                .saturating_add(size_of::<Segment>()),
        )
        .saturating_add(sources.retained);
    Ok(Layout {
        start,
        end,
        prior,
        count,
        payload,
        reserved: payload.saturating_add(metadata),
    })
}
struct Segment {
    source: usize,
    start: usize,
    end: usize,
    seal: ResistanceCompactSeal,
}
impl Entry {
    fn retained(&self) -> usize {
        self.bytes.capacity()
            + self.segments.capacity() * size_of::<Segment>()
            + self
                .segments
                .iter()
                .map(|s| s.seal.retained_capacity_bytes())
                .sum::<usize>()
    }
}

/// Send + 'static operation state, initially empty. No files, global cache,
/// detached work, checkpoint representation or references to frozen candles.
pub struct ResistanceCompactStudyStore {
    limits: ResistanceCompactStoreLimits,
    sources: Option<Sources>,
    entry: Option<Entry>,
    staging: Option<Entry>,
    reservation: Option<(String, usize)>,
    stats: ResistanceCompactStoreStats,
    closed: bool,
}
impl ResistanceCompactStudyStore {
    pub fn new(limits: ResistanceCompactStoreLimits) -> Result<Self> {
        if limits.max_retained_bytes < STORE_OVERHEAD || !(1..=256).contains(&limits.max_queries) {
            return Err(request("invalid compact store limits"));
        }
        Ok(Self {
            limits,
            sources: None,
            entry: None,
            staging: None,
            reservation: None,
            stats: Default::default(),
            closed: false,
        })
    }
    pub fn stats(&self) -> ResistanceCompactStoreStats {
        let mut stats = self.stats;
        stats.retained_bytes = self.sources.as_ref().map_or(0, |s| s.retained)
            + self.entry.as_ref().map_or(0, Entry::retained)
            + self.staging.as_ref().map_or(0, Entry::retained);
        stats
    }
    pub fn close(&mut self) {
        self.entry = None;
        self.staging = None;
        self.reservation = None;
        self.sources = None;
        self.closed = true;
    }
    pub(super) fn reserve_groups(
        &mut self,
        groups: &[Group],
        queries: &[ResistanceFeatureQuery],
        limits: &ResistanceBatchLimits,
        base: usize,
        cancel: &CancelToken,
    ) -> Result<usize> {
        let sources = self.sources.as_ref().expect("validated compact sources");
        let Some(source) = sources
            .identities
            .iter()
            .zip(&sources.ends)
            .position(|(id, end)| *end > id.canonical_start)
        else {
            return Ok(sources.retained);
        };
        let mut maximum = sources.retained;
        for group in groups {
            cancelled(cancel, 0)?;
            let key = digest(&group.params)?;
            let reserved = if let Some((_, reserved)) =
                self.reservation.as_ref().filter(|(old, _)| old == &key)
            {
                *reserved
            } else {
                if self.entry.take().is_some() {
                    self.stats.evictions += 1;
                }
                let mut core_limits = limits.core;
                core_limits.max_retained_bytes = core_limits
                    .max_retained_bytes
                    .min((limits.max_working_bytes - base) / 2);
                let core = ResistanceCore::new(
                    sources.identities[source].clone(),
                    group.params.clone(),
                    core_limits,
                )
                .map_err(ResistanceEvaluationError::Core)?;
                let recording = core
                    .compact_recording(
                        sources.context,
                        sources.ends[source],
                        queries,
                        self.limits
                            .max_retained_bytes
                            .saturating_sub(sources.retained),
                    )
                    .map_err(ResistanceEvaluationError::Core)?;
                let reserved = layout(sources, &recording, source)?.reserved;
                cap(
                    "compact_retained_bytes",
                    reserved as u128,
                    self.limits.max_retained_bytes as u128,
                )?;
                self.reservation = Some((key, reserved));
                reserved
            };
            maximum = maximum.max(reserved);
        }
        Ok(maximum)
    }
    pub(super) fn query_limit(&self) -> usize {
        self.limits.max_queries
    }
    pub(super) fn discard_staging(&mut self) {
        self.staging = None;
    }

    pub(super) fn sources(
        &mut self,
        input: &ResistanceStudyInput,
        scope: Scope<'_>,
        limits: &ResistanceBatchLimits,
        cancel: &CancelToken,
    ) -> Result<()> {
        cancelled(cancel, 0)?;
        if self.closed || !std::ptr::eq(input, scope.input) {
            return Err(request(
                "closed compact store or mismatched controller input",
            ));
        }
        let context: [u8; 32] = Sha256::digest(
            serde_json::to_vec(&(
                "resistance-compact-operation-context-v1",
                scope.hash,
                scope.options,
                limits.core,
                limits.max_candidates,
                limits.max_groups,
                limits.max_core_steps,
                limits.max_input_bytes,
                limits.max_working_bytes,
                limits.max_output_bytes,
                limits.max_setups,
            ))
            .map_err(|e| request(e.to_string()))?,
        )
        .into();
        if let Some(sources) = &self.sources {
            if sources.context != context {
                return Err(request(
                    "compact store belongs to a different frozen study/limits",
                ));
            }
            return Ok(());
        }
        cap(
            "compact_source_metadata_bytes",
            input
                .instruments
                .len()
                .saturating_mul(4096)
                .saturating_add(STORE_OVERHEAD) as u128,
            self.limits.max_retained_bytes as u128,
        )?;
        let identities = validate_sources(input, limits, cancel)?;
        let candle_hash = research::candle_hash(input, cancel)?;
        let ends = input
            .instruments
            .iter()
            .map(|data| end_open(&data.source, scope.options))
            .collect::<Vec<_>>();
        let retained = STORE_OVERHEAD
            + identities.capacity() * size_of::<Identity>()
            + identities
                .iter()
                .map(|id| {
                    id.venue.capacity()
                        + id.instrument.capacity()
                        + id.source.capacity()
                        + id.snapshot.capacity()
                })
                .sum::<usize>()
            + candle_hash.capacity();
        let retained = retained + ends.capacity() * size_of::<i64>();
        cap(
            "compact_source_metadata_bytes",
            retained as u128,
            self.limits.max_retained_bytes as u128,
        )?;
        cancelled(cancel, 0)?;
        self.sources = Some(Sources {
            context,
            identities,
            ends,
            input_bytes: resistance_snapshot_bytes(input),
            candle_hash,
            retained,
        });
        self.stats.source_validations += 1;
        Ok(())
    }
    pub(super) fn identities(&self) -> Vec<Identity> {
        self.sources
            .as_ref()
            .expect("validated compact sources")
            .identities
            .clone()
    }
    pub(super) fn research_binding(&self) -> (usize, String) {
        let sources = self.sources.as_ref().expect("validated compact sources");
        (sources.input_bytes, sources.candle_hash.clone())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn frames(
        &mut self,
        identity: &Identity,
        params: &ResistanceParams,
        through: i64,
        limits: ResistanceLimits,
        queries: &[ResistanceFeatureQuery],
        cancel: &CancelToken,
    ) -> Result<Frames<'_>> {
        cancelled(cancel, 0)?;
        if self.closed {
            return Err(request("compact store is closed"));
        }
        cap(
            "compact_queries",
            queries.len() as u128,
            self.limits.max_queries as u128,
        )?;
        let sources = self
            .sources
            .as_ref()
            .ok_or_else(|| request("compact sources not validated"))?;
        let params = params.clone();
        let query_keys = queries
            .iter()
            .map(|q| (q.approach_distance_pct, q.require_divergence))
            .collect::<Vec<_>>();
        let source = sources
            .identities
            .iter()
            .position(|id| id == identity)
            .ok_or_else(|| request("compact instrument outside frozen source scope"))?;
        if through != sources.ends[source] {
            return Err(request("compact through differs from frozen tail"));
        }
        let group = digest(&(&params, limits, query_keys))?;
        if self
            .entry
            .as_ref()
            .is_some_and(|entry| entry.group == group)
        {
            let entry = self.entry.as_ref().expect("matching compact entry");
            let segment = entry
                .segments
                .iter()
                .find(|s| s.source == source)
                .ok_or_else(|| request("published compact group lacks a source"))?;
            segment
                .seal
                .validate_for(sources.context, identity, &params, limits, through, queries)
                .map_err(ResistanceEvaluationError::Core)?;
            let reader = segment
                .seal
                .open(&entry.bytes[segment.start..segment.end])
                .map_err(ResistanceEvaluationError::Core)?;
            cancelled(cancel, 0)?;
            self.stats.hits += 1;
            return Ok(Frames::Read {
                reader,
                position: 0,
                stats: &mut self.stats,
            });
        }
        if self.entry.take().is_some() {
            self.stats.evictions += 1;
        }
        let core = ResistanceCore::new(identity.clone(), params, limits)
            .map_err(ResistanceEvaluationError::Core)?;
        let allowance = self
            .limits
            .max_retained_bytes
            .saturating_sub(sources.retained);
        let recording = core
            .compact_recording(sources.context, through, queries, allowance)
            .map_err(ResistanceEvaluationError::Core)?;
        let Layout {
            start,
            end,
            prior,
            count,
            payload,
            reserved,
        } = layout(sources, &recording, source)?;
        if !self
            .staging
            .as_ref()
            .is_some_and(|entry| entry.group == group)
        {
            self.staging = None;
            cap(
                "compact_retained_bytes",
                reserved as u128,
                self.limits.max_retained_bytes as u128,
            )?;
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(payload)
                .map_err(ResistanceEvaluationError::Allocation)?;
            let mut segments = Vec::new();
            segments
                .try_reserve_exact(count)
                .map_err(ResistanceEvaluationError::Allocation)?;
            cap(
                "compact_retained_bytes",
                bytes
                    .capacity()
                    .saturating_add(reserved - payload)
                    .saturating_add(
                        segments.capacity().saturating_sub(count) * size_of::<Segment>(),
                    ) as u128,
                self.limits.max_retained_bytes as u128,
            )?;
            bytes.resize(payload, 0);
            self.staging = Some(Entry {
                group,
                segments,
                bytes,
            });
        }
        if self
            .staging
            .as_ref()
            .expect("compact staging")
            .segments
            .len()
            != prior
        {
            self.staging = None;
            return Err(request(
                "compact sources must be recorded once in canonical order",
            ));
        }
        Ok(Frames::Write {
            core,
            recording: Some(recording),
            position: 0,
            source,
            start,
            end,
            finished: false,
            store: self,
        })
    }
}
impl Drop for ResistanceCompactStudyStore {
    fn drop(&mut self) {
        self.close();
    }
}

/// Cover declared band/gate projections, not just this trial. Other effective
/// producer groups stay lazy; one sequential group evicts the preceding tape.
pub(super) fn queries(
    plan: &ResistanceBatchPlan,
    maximum: usize,
) -> Result<Vec<ResistanceFeatureQuery>> {
    let mut bands = vec![plan.base.approach_distance_pct];
    let mut gates = vec![plan.base.require_divergence];
    for (coordinate, values) in plan.search.dimensions() {
        match coordinate {
            ResistanceCoordinate::ApproachDistancePct => {
                for value in values {
                    let band = serde_json::from_value(value.clone())
                        .map_err(|e| request(e.to_string()))?;
                    if !bands.contains(&band) {
                        cap(
                            "compact_queries",
                            (bands.len() + 1) as u128,
                            maximum as u128,
                        )?;
                        bands.push(band);
                    }
                }
            }
            ResistanceCoordinate::RequireDivergence => {
                for value in values {
                    let gate = value
                        .as_bool()
                        .ok_or_else(|| request("invalid compact gate"))?;
                    if !gates.contains(&gate) {
                        gates.push(gate);
                    }
                }
            }
            _ => {}
        }
    }
    cap(
        "compact_queries",
        bands.len().saturating_mul(gates.len()) as u128,
        maximum as u128,
    )?;
    bands.sort();
    gates.sort();
    bands
        .into_iter()
        .flat_map(|band| gates.iter().map(move |&gate| (band, gate)))
        .map(|(band, gate)| {
            Ok(ResistanceFeatureQuery {
                approach_distance_pct: Fixed::from_units(i128::from(band.units()))
                    .map_err(|e| request(e.to_string()))?,
                require_divergence: gate,
            })
        })
        .collect()
}

pub(super) enum Prepared<'a> {
    Native(ResistancePreparedFrame),
    Compact(ResistanceCompactRecord<'a>),
}
impl Prepared<'_> {
    pub(super) fn assess(
        &self,
        query: ResistanceFeatureQuery,
    ) -> std::result::Result<ResistanceAssessment<'_>, ResistanceError> {
        match self {
            Self::Native(frame) => frame.assess(query),
            Self::Compact(record) => record.assess(query),
        }
    }
}
pub(super) enum Frames<'a> {
    Read {
        reader: ResistanceCompactReader<'a>,
        position: usize,
        stats: &'a mut ResistanceCompactStoreStats,
    },
    Write {
        core: ResistanceCore,
        recording: Option<ResistanceCompactRecording>,
        position: usize,
        source: usize,
        start: usize,
        end: usize,
        finished: bool,
        store: &'a mut ResistanceCompactStudyStore,
    },
}
impl<'a> Frames<'a> {
    pub(super) fn uses_core(&self) -> bool {
        matches!(self, Self::Write { .. })
    }
    pub(super) fn core_bytes(&self) -> usize {
        match self {
            Self::Write { core, .. } => core.reserved_capacity_bytes(),
            Self::Read { .. } => 0,
        }
    }
    pub(super) fn next(&mut self, at: i64, input: Option<ResistanceHlc>) -> Result<Prepared<'a>> {
        match self {
            Self::Read {
                reader,
                position,
                stats,
            } => {
                let record = reader
                    .record(*position)
                    .map_err(ResistanceEvaluationError::Core)?;
                *position += 1;
                stats.replayed_rows += 1;
                Ok(Prepared::Compact(record))
            }
            Self::Write { core, store, .. } => {
                let frame = core
                    .step_shared(at, input)
                    .map_err(ResistanceEvaluationError::Core)?;
                store.stats.core_steps += 1;
                Ok(Prepared::Native(frame))
            }
        }
    }
    pub(super) fn capture(&mut self, prepared: &Prepared<'_>) -> Result<()> {
        if let Self::Write {
            recording,
            position,
            start,
            store,
            ..
        } = self
        {
            let Prepared::Native(frame) = prepared else {
                return Err(request("non-native compact recording input"));
            };
            let recording = recording.as_mut().expect("active native compact recorder");
            let offset = *start + *position * recording.row_bytes();
            let row = store
                .staging
                .as_mut()
                .expect("compact staging")
                .bytes
                .get_mut(offset..offset + recording.row_bytes())
                .ok_or_else(|| request("compact recording overflow"))?;
            recording
                .write(frame, row)
                .map_err(ResistanceEvaluationError::Core)?;
            *position += 1;
            store.stats.recorded_rows += 1;
        }
        Ok(())
    }
    pub(super) fn finish(mut self, cancel: &CancelToken) -> Result<()> {
        cancelled(cancel, 0)?;
        if let Self::Write {
            recording,
            source,
            start,
            end,
            finished,
            store,
            ..
        } = &mut self
        {
            let seal = recording
                .take()
                .expect("active native compact recorder")
                .finish()
                .map_err(ResistanceEvaluationError::Core)?;
            seal.open(&store.staging.as_ref().expect("compact staging").bytes[*start..*end])
                .map_err(ResistanceEvaluationError::Core)?;
            cancelled(cancel, 0)?;
            let staging = store.staging.as_mut().expect("compact staging");
            staging.segments.push(Segment {
                source: *source,
                start: *start,
                end: *end,
                seal,
            });
            *finished = true;
            let sources = store.sources.as_ref().expect("compact sources");
            let count = sources
                .identities
                .iter()
                .zip(&sources.ends)
                .filter(|(id, end)| **end > id.canonical_start)
                .count();
            if staging.segments.len() == count {
                store.entry = store.staging.take();
                store.stats.builds += 1;
            }
        }
        Ok(())
    }
}
impl Drop for Frames<'_> {
    fn drop(&mut self) {
        if let Self::Write {
            store,
            finished: false,
            ..
        } = self
        {
            store.staging = None;
        }
    }
}

#[cfg(test)]
#[path = "resistance_compact_tests.rs"]
mod tests;
