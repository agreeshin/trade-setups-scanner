//! Frozen inputs with bounded, guard-validated raw prefix reuse.
use super::{
    super::{ChartError, ChartState, bounds},
    contract::*,
};
use setups_indicators::{Bar, Fixed, Identity};
use setups_mdclient::{
    CatalogInstrument, MarketDataClient, TailBatchQuery, TailReadGuardQuery, TailReadToken,
};
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[path = "chart_indicator_aggregate.rs"]
mod aggregate;
#[path = "chart_indicator_raw.rs"]
mod raw;

type Chunk = Arc<(Vec<Option<SourceBar>>, String)>;

pub struct Prepared {
    pub manifest: Manifest,
    aggregate_ranges: Vec<(i64, i64, TailReadToken)>,
    inputs: Vec<Chunk>,
    skip: usize,
}

#[derive(Clone, Copy, PartialEq)]
pub struct SourceBar {
    pub bar: Bar,
    pub open_price: Option<Fixed>,
    pub low: Fixed,
    pub volume: Option<Fixed>,
}

// One instrument's complete fixed-size chunks, at most 32 chunks (524288 rows).
// Triangles may additionally retain one contiguous partial chunk, shared with Prepared.
const RAW_CHUNK: i64 = 16_384 * 60;
const CHUNK_ROWS: usize = (RAW_CHUNK / 60) as usize;
const MAX_CACHED_CHUNKS: usize = 32;
#[derive(Default)]
pub struct RawPrefix {
    instrument_id: i64,
    from: i64,
    token: Option<TailReadToken>,
    chunks: Vec<Chunk>,
    tail: Option<raw::Tail>,
}

// For an already guarded Prepared: a growing last chunk cannot be compared
// by digest, so retain just its computational inputs, including missing rows.
pub(super) struct MinutePrefix {
    hashes: Vec<String>,
    tail: Option<Chunk>,
}

impl Prepared {
    pub(super) fn minute_prefix(&self) -> MinutePrefix {
        let full = self.manifest.input_count / CHUNK_ROWS;
        MinutePrefix {
            hashes: self.inputs[..full].iter().map(|chunk| chunk.1.clone()).collect(),
            tail: self.inputs.get(full).cloned(),
        }
    }

    pub(super) fn extends_minutes(&self, old: &Manifest, proof: &MinutePrefix) -> bool {
        let m = &self.manifest;
        self.skip == 0 && m.timeframe == "1m" && old.timeframe == m.timeframe
            && old.instrument_id == m.instrument_id && old.venue == m.venue
            && old.category == m.category && old.symbol == m.symbol && old.source == m.source
            && old.canonical_start == m.canonical_start && old.canonical_end < m.canonical_end
            && old.input_count < m.input_count
            && proof.hashes.iter().eq(self.inputs.iter().take(proof.hashes.len()).map(|c| &c.1))
            && proof.tail.as_ref().is_none_or(|tail| {
                self.inputs.get(proof.hashes.len()).is_some_and(|chunk| chunk.0.starts_with(&tail.0))
            })
    }

    pub(super) fn minutes_from(&self, offset: usize) -> impl Iterator<Item = &Option<SourceBar>> {
        self.inputs[offset / CHUNK_ROWS..].iter().flat_map(|chunk| chunk.0.iter()).skip(offset % CHUNK_ROWS)
    }

    pub fn inputs(&self) -> impl Iterator<Item = &Option<SourceBar>> {
        self.inputs.iter().flat_map(|chunk| chunk.0.iter()).skip(self.skip)
    }
    pub fn identity(&self) -> Identity {
        Identity {
            venue: self.manifest.venue.clone(),
            instrument: format!("{}:{}", self.manifest.category, self.manifest.symbol),
            source: self.manifest.source.into(),
            snapshot: self.manifest.id.clone(),
            timeframe: core_timeframe(&self.manifest.timeframe),
            canonical_start: self
                .manifest
                .canonical_start
                .expect("prepared compatible first input"),
        }
    }
}

#[derive(Default)]
pub struct Budget {
    inputs: usize,
    bytes: usize,
    pages: usize,
}
impl Budget {
    pub fn reserve(&mut self, inputs: usize) -> Result<(), ChartError> {
        self.inputs = self.inputs.checked_add(inputs).ok_or_else(limit)?;
        if self.inputs > MAX_INPUTS {
            return Err(limit());
        }
        Ok(())
    }
    pub fn page(&mut self) -> Result<(), ChartError> {
        self.pages += 1;
        if self.pages > MAX_PAGES {
            return Err(limit());
        }
        Ok(())
    }
    pub fn digest<T: serde::Serialize>(
        &mut self,
        digest: &mut Sha256,
        row: &T,
    ) -> Result<(), ChartError> {
        let bytes = serde_json::to_vec(row).map_err(|_| ChartError::source())?;
        self.bytes = self.bytes.checked_add(bytes.len()).ok_or_else(limit)?;
        if self.bytes > MAX_INPUT_BYTES {
            return Err(limit());
        }
        digest.update((bytes.len() as u64).to_be_bytes());
        digest.update(bytes);
        Ok(())
    }
}

pub fn intervals(timeframe: &str, from: i64, end: i64) -> Result<Vec<(i64, i64)>, ChartError> {
    let mut buckets = Vec::new();
    let mut at = from;
    while at < end {
        if buckets.len() == MAX_INPUTS {
            return Err(limit());
        }
        let bucket = bounds(timeframe, at)?;
        if bucket.0 != at || bucket.1 > end {
            return Err(ChartError::source());
        }
        buckets.push(bucket);
        at = bucket.1;
    }
    Ok(buckets)
}

pub fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

pub async fn guard(
    market: &MarketDataClient,
    scope: &Scope,
    previous: Option<TailReadToken>,
) -> Result<(TailReadToken, i64), ChartError> {
    let response = market
        .tail_batch_guarded(
            &TailBatchQuery {
                instrument_ids: vec![scope.instrument_id],
                from_unix: 0,
                to_unix: 60,
            },
            &[TailReadGuardQuery {
                instrument_id: scope.instrument_id,
                from_unix: 0,
                to_unix: scope.as_of,
                previous: previous.clone(),
            }],
        )
        .await?;
    let item = &response.instruments[0];
    if item.status == "not_found" {
        return Err(ChartError(
            axum::http::StatusCode::NOT_FOUND,
            "instrument_not_found",
        ));
    }
    let guard = item.read_guard.as_ref().ok_or_else(ChartError::source)?;
    if previous
        .as_ref()
        .is_some_and(|token| !guard.validates(token))
    {
        return Err(ChartError::changed());
    }
    let token = guard.token.clone().ok_or_else(ChartError::changed)?;
    token.validate()?;
    let earliest = item
        .earliest_stored_open_time_unix
        .ok_or_else(unavailable)?;
    if earliest < 0 || earliest % 60 != 0 || earliest >= scope.as_of {
        return Err(unavailable());
    }
    Ok((token, earliest))
}

pub async fn instrument(state: &ChartState, id: i64) -> Result<CatalogInstrument, ChartError> {
    let instruments = state.market.chart_instruments().await?;
    let mut found = instruments.into_iter().filter(|i| i.id == id);
    let item = found.next().ok_or(ChartError(
        axum::http::StatusCode::NOT_FOUND,
        "instrument_not_found",
    ))?;
    if found.next().is_some()
        || [&item.exchange, &item.category, &item.symbol]
            .iter()
            .any(|s| {
                s.is_empty()
                    || s.len() > 60
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            })
    {
        return Err(ChartError::source());
    }
    Ok(item)
}

pub async fn prepare(
    state: &ChartState,
    scope: &Scope,
    instrument: &CatalogInstrument,
    earliest: i64,
    timeframe: &str,
    token: &TailReadToken,
    budget: &mut Budget,
    reuse_tail: bool,
) -> Result<Prepared, ChartError> {
    let end = bounds(timeframe, scope.as_of)?.0;
    let from = bounds(timeframe, earliest)?.0;
    source_range(from, end)?;
    // Raw histories are read in independently bounded chunks. Unlike a viewport,
    // canonical history can already exceed the original per-chunk budget.
    let raw_count = ((end - from) / 60) as usize;
    if timeframe == "1m" && raw_count > 2_000_000 { return Err(limit()); }
    let mut aggregate_ranges = Vec::new();
    let (chunks, source_token, digest) = if timeframe == "1m" {
        if raw_count <= 16_384 {
            budget.reserve(raw_count)?;
            let chunk = raw::read(state, scope, from, end, budget, None).await?.chunk;
            let hash = chunk.1.clone();
            (vec![chunk], token.clone(), hash)
        } else {
            let (old_token, mut chunks, mut tail) = {
                let cached = state.indicator_raw_prefix.lock().await;
                if cached.instrument_id == scope.instrument_id && cached.from == from {
                    let tail = cached.tail.as_ref().filter(|t| reuse_tail
                        && cached.chunks.len() * CHUNK_ROWS + t.chunk.0.len() <= raw_count);
                    (cached.token.clone(), cached.chunks.clone(), tail.cloned())
                } else { (None, Vec::new(), None) }
            };
            chunks.truncate(raw_count / CHUNK_ROWS);
            let cached_end = from + chunks.len() as i64 * RAW_CHUNK
                + tail.as_ref().map_or(0, |t| t.chunk.0.len() as i64 * 60);
            if !chunks.is_empty() {
                let prefix_scope = Scope { as_of: cached_end, ..scope.clone() };
                if !matches!(guard(&state.market, &prefix_scope, old_token).await, Ok((_, start)) if start == earliest) {
                    chunks.clear();
                    tail = None;
                }
            }
            let mut inputs = Vec::new();
            let mut digest = Sha256::new();
            let mut start = from;
            let mut retained = Vec::new();
            let mut retained_tail = None;
            while start < end {
                let stop = end.min(start + RAW_CHUNK);
                let index = ((start - from) / RAW_CHUNK) as usize;
                let chunk = if stop - start == RAW_CHUNK && index < chunks.len() {
                    chunks[index].clone()
                } else {
                    let read = raw::read(state, scope, start, stop, &mut Budget::default(), tail.take()).await?;
                    let chunk = read.chunk.clone();
                    if reuse_tail && index == retained.len() && stop - start < RAW_CHUNK {
                        retained_tail = Some(read);
                    }
                    chunk
                };
                digest.update(chunk.1.as_bytes());
                if stop - start == RAW_CHUNK && retained.len() < MAX_CACHED_CHUNKS { retained.push(chunk.clone()); }
                inputs.push(chunk);
                start = stop;
            }
            // Publish only after proving that every reused/new chunk belongs to
            // this request's causal source snapshot.
            let (_, verified_start) = guard(&state.market, scope, Some(token.clone())).await?;
            if verified_start != earliest { return Err(ChartError::changed()); }
            *state.indicator_raw_prefix.lock().await = RawPrefix { instrument_id: scope.instrument_id, from, token: Some(token.clone()), chunks: retained, tail: retained_tail };
            (inputs, token.clone(), hex(digest.finalize()))
        }
    } else {
        // Revision is max(revision) over exactly [start, stop). Months fit in one
        // chunk under MAX_RANGE; all other periods have constant duration.
        let span = (bounds(timeframe, from)?.1 - from) * (RAW_CHUNK / 60);
        let mut start = from;
        let token_epoch = token.epoch.clone();
        let mut max_revision = 0_i64;
        let mut chunks = Vec::new();
        let mut digest = Sha256::new();
        while start < end {
            let stop = end.min(start + span);
            let mut chunk_budget = Budget::default();
            let limits = if start == from { &mut *budget } else { &mut chunk_budget };
            let (rows, token, hash) = aggregate::read(state, scope, timeframe, start, stop, limits).await?;
            if token.epoch != token_epoch {
                return Err(ChartError::changed());
            }
            // The manifest covers the union; retain every local fence for revalidation.
            max_revision = max_revision.max(token.revision.parse().map_err(|_| ChartError::source())?);
            aggregate_ranges.push((start, stop, token));
            digest.update(hash.as_bytes());
            chunks.push(Arc::new((rows, hash)));
            start = stop;
        }
        let hash = if chunks.len() == 1 { chunks[0].1.clone() } else { hex(digest.finalize()) };
        (chunks, TailReadToken { epoch: token_epoch, revision: max_revision.to_string() }, hash)
    };
    let start = chunks.iter().flat_map(|chunk| chunk.0.iter())
        .position(Option::is_some)
        .ok_or_else(unavailable)?;
    // Raw canonical start is never moved over a missing first minute.
    if timeframe == "1m" && start != 0 {
        return Err(ChartError::changed());
    }
    let input_count = chunks.iter().map(|chunk| chunk.0.len()).sum::<usize>() - start;
    let missing_buckets = chunks.iter().flat_map(|chunk| chunk.0.iter()).skip(start).filter(|row| row.is_none()).count();
    let canonical_start = chunks.iter().flat_map(|chunk| chunk.0.iter()).nth(start)
        .and_then(Option::as_ref).ok_or_else(unavailable)?.bar.open_at;
    let mut manifest = Manifest {
        id: String::new(),
        instrument_id: scope.instrument_id,
        venue: instrument.exchange.clone(),
        category: instrument.category.clone(),
        symbol: instrument.symbol.clone(),
        source: if timeframe == "1m" {
            "saved-canonical-1m-v1"
        } else {
            "saved-aggregate-v1"
        },
        timeframe: timeframe.into(),
        raw_earliest_open_at: earliest,
        canonical_start: Some(canonical_start),
        canonical_end: end,
        read_from: from,
        read_to: end,
        token: source_token,
        ordered_input_digest: digest,
        input_count,
        missing_buckets,
    };
    manifest.id = hex(Sha256::digest(
        serde_json::to_vec(&manifest).map_err(|_| ChartError::source())?,
    ));
    Ok(Prepared { manifest, aggregate_ranges, inputs: chunks, skip: start })
}

pub async fn validate_aggregate(
    state: &ChartState,
    scope: &Scope,
    prepared: &Prepared,
) -> Result<(), ChartError> {
    aggregate::validate(state, scope, prepared).await
}

pub fn bar(
    open: i64,
    end: i64,
    high: &str,
    low: &str,
    close: &str,
) -> Result<SourceBar, ChartError> {
    if !super::super::valid_decimal(high)
        || !super::super::valid_decimal(low)
        || !super::super::valid_decimal(close)
    {
        return Err(ChartError::source());
    }
    let high = high.parse().map_err(|_| {
        ChartError(
            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            "indicator_input_precision_unsupported",
        )
    })?;
    let low = low.parse().map_err(|_| {
        ChartError(
            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            "indicator_input_precision_unsupported",
        )
    })?;
    let close = close.parse().map_err(|_| {
        ChartError(
            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            "indicator_input_precision_unsupported",
        )
    })?;
    if low == setups_indicators::Fixed::ZERO || close < low || close > high {
        return Err(ChartError::source());
    }
    Ok(SourceBar {
        bar: Bar {
            open_at: open,
            close_at: end,
            high,
            close,
        },
        low,
        open_price: None,
        volume: None,
    })
}

pub fn cursor(
    next: Option<i64>,
    last: Option<i64>,
    after: Option<i64>,
    end: i64,
) -> Result<Option<i64>, ChartError> {
    if let Some(next) = next
        && (Some(next) != last || after.is_some_and(|previous| next <= previous) || next >= end)
    {
        return Err(ChartError::source());
    }
    Ok(next)
}
