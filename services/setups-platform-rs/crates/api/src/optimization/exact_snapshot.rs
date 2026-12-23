use super::{CONTROL_BYTES, JobError, Reader, SnapshotBudget, TailReadToken, invalid};
use setups_domain::triangles::{DirectionalTrianglesParams, GeometryTrianglesParams, TRIANGLES_IDENTITY, TrianglesParams, VersionedTrianglesParams};
use setups_mdclient::{InstrumentsResponse, MarketDataClient};
use setups_optimizer::{ExactOhlcv, TrianglePrefix, exact_minutes};
use setups_worker::triangle_frames;
use serde_json::{Value, json};
use std::mem::size_of;
use tokio_util::sync::CancellationToken;

#[path = "exact_snapshot_codec.rs"]
mod codec;

/// A guarded prefix for one resolved instrument. Only real minutes are retained.
pub(crate) struct ExactSnapshot {
    pub(crate) captured_at: String,
    pub instrument_id: i64,
    pub canonical_start: i64,
    pub cutoff: i64,
    pub token: TailReadToken,
    rows: Vec<(i64, ExactOhlcv)>,
}

#[derive(serde::Serialize)]
#[serde(untagged)]
pub(crate) enum TriangleReplay {
    Legacy(TrianglesParams),
    Long(DirectionalTrianglesParams<true>),
    Short(DirectionalTrianglesParams<false>),
    Bull(GeometryTrianglesParams<true>),
    Bear(GeometryTrianglesParams<false>),
}

impl TriangleReplay {
    fn indicator(&self) -> &setups_indicators::TriangleParams {
        match self {
            Self::Legacy(p) => &p.indicator,
            Self::Long(p) => p.indicator.params(),
            Self::Short(p) => p.indicator.params(),
            Self::Bull(p) => p.indicator.params(),
            Self::Bear(p) => p.indicator.params(),
        }
    }

    pub(crate) fn scratch_bytes(&self, output: usize, intervals: u64) -> u64 {
        let tracking = if matches!(self, Self::Bull(_) | Self::Bear(_)) {
            self.indicator().timeframes.len() * setups_optimizer::GEOMETRY_TRACKING_BYTES_PER_FRAME
        } else { 0 };
        (output as u64).saturating_mul(16)
            .saturating_add(tracking as u64)
            .saturating_add(intervals * 128)
            .saturating_add((self.indicator().timeframes.len() as u64 + 1) << 21)
    }
}

enum ReplaySource<'a> {
    Ready(ExactSnapshot, &'a InstrumentsResponse),
    Market(&'a str, &'a str, usize),
}

pub(crate) enum DirectionalPreflight {
    Cached(setups_db::runs::PreflightCacheEntry),
    NoUsableData,
    Ready {
        canonical_start: i64,
        warmup_minutes: i64,
        work_minutes: i64,
        coverage: Value,
    },
}

const DIRECTIONAL_SOURCE_ATTEMPTS: usize = 3;

fn directional_source_error(error: setups_worker::WorkerError) -> JobError {
    let message = error.to_string();
    let snapshot_changed = message.contains("triangle aggregate snapshot changed")
        || (message.contains("market data api 409")
            && message.contains("aggregate_snapshot_changed"));
    let code = if snapshot_changed
    {
        "replay_source_snapshot_changed"
    } else {
        "market_data_unavailable"
    };
    JobError::new(code, message)
}

async fn load_directional_snapshot(
    client: &MarketDataClient,
    instrument_id: i64,
    replay: &TriangleReplay,
    from: i64,
    to: i64,
) -> Result<triangle_frames::TriangleFrameSnapshot, setups_worker::WorkerError> {
    match replay {
        TriangleReplay::Long(value) => {
            triangle_frames::load_versioned_frames(
                client,
                instrument_id,
                &VersionedTrianglesParams::V1(value.clone()),
                from,
                to,
                true,
            )
            .await
        }
        TriangleReplay::Short(value) => {
            triangle_frames::load_versioned_frames(
                client,
                instrument_id,
                &VersionedTrianglesParams::V1(value.clone()),
                from,
                to,
                true,
            )
            .await
        }
        TriangleReplay::Bull(value) => {
            triangle_frames::load_versioned_frames(
                client,
                instrument_id,
                &VersionedTrianglesParams::V2(value.clone()),
                from,
                to,
                true,
            )
            .await
        }
        TriangleReplay::Bear(value) => {
            triangle_frames::load_versioned_frames(
                client,
                instrument_id,
                &VersionedTrianglesParams::V2(value.clone()),
                from,
                to,
                true,
            )
            .await
        }
        TriangleReplay::Legacy(_) => Err(setups_worker::WorkerError::Source(
            "legacy triangles use minute preflight".into(),
        )),
    }
}

fn merge_intervals(mut intervals: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    intervals.sort_unstable();
    let mut merged = Vec::<(i64, i64)>::new();
    for (from, to) in intervals {
        if to <= from {
            continue;
        }
        if let Some(last) = merged.last_mut()
            && from <= last.1
        {
            last.1 = last.1.max(to);
        } else {
            merged.push((from, to));
        }
    }
    merged
}

fn frame_coverage(snapshot: &triangle_frames::TriangleFrameSnapshot, from: i64, to: i64) -> Value {
    let start = snapshot
        .warmup
        .iter()
        .map(|frame| frame.start_unix)
        .min()
        .unwrap_or(from);
    let warmup_gaps = triangle_frames::missing_signal_intervals(snapshot, start, from);
    let signal_gaps = triangle_frames::missing_signal_intervals(snapshot, from, to);
    let all_gaps = merge_intervals(warmup_gaps.iter().chain(&signal_gaps).copied().collect());
    let missing: i64 = all_gaps.iter().map(|(from, to)| (to - from) / 60).sum();
    let warmup_expected = (from - start).max(0) / 60;
    let signal_expected = (to - from) / 60;
    let warmup_missing: i64 = warmup_gaps.iter().map(|(from, to)| (to - from) / 60).sum();
    let signal_missing: i64 = signal_gaps.iter().map(|(from, to)| (to - from) / 60).sum();
    json!({
        "instrumentId": snapshot.instrument_id,
        "fromUnix": start, "toUnix": to, "splitUnix": from, "canonicalStart": start,
        "expectedMinutes": warmup_expected + signal_expected,
        "presentMinutes": warmup_expected + signal_expected - missing,
        "missingMinutes": missing, "verifiedMinutes": warmup_expected + signal_expected - missing,
        "warmupExpectedMinutes": warmup_expected, "warmupPresentMinutes": warmup_expected - warmup_missing,
        "signalExpectedMinutes": signal_expected, "signalPresentMinutes": signal_expected - signal_missing,
        "gaps": all_gaps.iter().take(50).map(|(from, to)| json!({"fromUnix": from, "toUnix": to})).collect::<Vec<_>>(),
        "gapCount": all_gaps.len(), "offset": 0, "limit": 50,
        "checkedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        "frames": snapshot.readiness.iter().map(|frame| json!({
            "timeframe": frame.timeframe, "requiredBars": frame.required_bars,
            "completeBars": frame.complete_bars,
            "latestComplete": frame.latest_complete,
            "startUnix": snapshot.warmup.iter().find(|item| item.timeframe == frame.timeframe)
                .map(|item| item.start_unix),
        })).collect::<Vec<_>>(),
    })
}

impl ExactSnapshot {
    /// Advisory only: neither a queue reservation nor a reusable source snapshot.
    #[cfg(test)]
    pub(crate) async fn directional_preflight(
        pool: &sqlx::PgPool, identity: (&str, &str, setups_analytics::TradeDirection),
        params: &serde_json::Value, instrument: &setups_optimizer::StudyInstrument,
        opens: std::ops::Range<i64>, url: &str, key: &str, cancel: &CancellationToken,
    ) -> Result<DirectionalPreflight, JobError> {
        Self::directional_preflights(pool, identity, params, std::slice::from_ref(instrument), opens, url, key, cancel)
            .await?.pop().expect("one preflight result")
    }

    pub(crate) async fn directional_preflights(
        pool: &sqlx::PgPool, identity: (&str, &str, setups_analytics::TradeDirection), params: &serde_json::Value,
        instruments: &[setups_optimizer::StudyInstrument], opens: std::ops::Range<i64>, url: &str, key: &str,
        cancel: &CancellationToken,
    ) -> Result<Vec<Result<DirectionalPreflight, JobError>>, JobError> {
        use futures::{stream, StreamExt};
        let (from, to) = (opens.start, opens.end);
        if from < 0 || from >= to || from % 60 != 0 || to % 60 != 0
            || to > chrono::Utc::now().timestamp() || (to-from)/60 > i32::MAX as i64
            || instruments.is_empty() || instruments.iter().any(|i| [&i.exchange, &i.category, &i.symbol].iter().any(|v| v.trim().is_empty()))
        { return Err(JobError::new("invalid_request", "Invalid replay range or instrument")); }
        let replay = Self::directional_params(identity, params)
            .map_err(|_| JobError::new("invalid_request", "Invalid directional replay parameters"))?;
        if cancel.is_cancelled() { return Err(JobError::new("cancelled", "Replay preflight cancelled")); }
        let keys: Vec<_> = instruments.iter().map(|i| setups_db::module_replay_cache_key((identity.0, identity.1),
            (&i.exchange, &i.category, &i.symbol), (from, to), params.clone())).collect();
        let mut hits: std::collections::HashMap<_,_> = setups_db::runs::preflight_cache_metadata(pool, &keys).await
            .map_err(|_| JobError::new("cache_unavailable", "Cannot read replay metadata"))?
            .into_iter().map(|hit| (hit.cache_key.clone(), hit)).collect();
        let cached: Vec<_> = keys.into_iter().map(|key| hits.remove(&key)).collect();
        if cached.iter().all(Option::is_some) {
            return Ok(cached.into_iter().flatten().map(|hit| Ok(DirectionalPreflight::Cached(hit))).collect());
        }
        let client = MarketDataClient::new(url, key);
        let catalog = client.instruments().await
            .map_err(|_| JobError::new("market_data_unavailable", "Cannot resolve market catalog"))?;
        let check = async move |index: usize, hit: Option<setups_db::runs::PreflightCacheEntry>| {
            if let Some(hit) = hit {
                return Ok(DirectionalPreflight::Cached(hit));
            }
            let instrument = catalog
                .iter()
                .find(|item| {
                    item.exchange == instruments[index].exchange
                        && item.category == instruments[index].category
                        && item.symbol == instruments[index].symbol
                })
                .ok_or_else(|| JobError::new("instrument_not_found", "Missing triangle instrument"))?;
            let id = instrument.id;
            if cancel.is_cancelled() {
                return Err(JobError::new("cancelled", "Replay preflight cancelled"));
            }
            for attempt in 1..=DIRECTIONAL_SOURCE_ATTEMPTS {
                let snapshot = load_directional_snapshot(&client, id, &replay, from, to)
                    .await
                    .map_err(directional_source_error)?;
                if cancel.is_cancelled() {
                    return Err(JobError::new("cancelled", "Replay preflight cancelled"));
                }
                if let Err(error) =
                    triangle_frames::validate_indicator_frames(&client, id, replay.indicator(), &snapshot).await
                {
                    let error = directional_source_error(error);
                    if attempt < DIRECTIONAL_SOURCE_ATTEMPTS
                        && error.code == "replay_source_snapshot_changed"
                    {
                        continue;
                    }
                    return Err(error);
                }
                if cancel.is_cancelled() {
                    return Err(JobError::new("cancelled", "Replay preflight cancelled"));
                }
                let usable = snapshot.events.iter().any(|event| {
                    event.bar.is_some() && event.close_at > from && event.close_at <= to
                });
                if !usable {
                    return Ok(DirectionalPreflight::NoUsableData);
                }
                let start = snapshot
                    .warmup
                    .iter()
                    .map(|frame| frame.start_unix)
                    .min()
                    .unwrap_or(from);
                let warmup = (from - start).max(0) / 60;
                let work = ((to - start).max(0) / 60).min(i32::MAX as i64);
                return Ok(DirectionalPreflight::Ready {
                    canonical_start: start,
                    warmup_minutes: warmup,
                    work_minutes: work,
                    coverage: frame_coverage(&snapshot, from, to),
                });
            }
            unreachable!("directional source attempts are nonzero")
        };
        let checks: Vec<_> = cached
            .into_iter()
            .enumerate()
            .map(|(i, hit)| check(i, hit))
            .collect();
        Ok(stream::iter(checks).buffered(4).collect().await)
    }

    /// One claimed manual miss. Capture the cache generation before any source I/O.
    pub(crate) async fn acquire_and_execute_triangle_replay(
        pool: &sqlx::PgPool, owner: &str, run: &setups_db::ReplayRun, url: &str, key: &str,
        budget: &std::sync::Arc<crate::resources::ComputeBudget>, max_snapshot_bytes: usize,
        max_setups: usize, max_bytes: usize, limits: setups_db::admission::ReplayAdmissionLimits, cancel: &CancellationToken,
    ) -> Result<setups_worker::RunOutcome, setups_worker::WorkerError> {
        let claim = if run.algorithm_id == TRIANGLES_IDENTITY.algorithm_id {
            setups_worker::TriangleRun::begin(pool, run, owner).await?
        } else {
            match setups_worker::TriangleRun::route_directional(pool, run, owner, &limits, || cancel.is_cancelled()).await? {
                setups_worker::TriangleRoute::Finished(outcome) => return Ok(outcome),
                setups_worker::TriangleRoute::Miss(claim) => claim,
            }
        };
        Self::run_triangle_miss(pool, claim, ReplaySource::Market(url, key, max_snapshot_bytes), budget, max_setups, max_bytes, cancel).await
    }

    /// Begin the directional claim before capturing the prefix (cache generation fence).
    pub(crate) async fn execute_directional_triangle_replay(
        self, pool: &sqlx::PgPool, claim: setups_worker::TriangleRun<'_>, catalog: &InstrumentsResponse,
        budget: &std::sync::Arc<crate::resources::ComputeBudget>, max_setups: usize, max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<setups_worker::RunOutcome, setups_worker::WorkerError> {
        Self::run_triangle_miss(pool, claim, ReplaySource::Ready(self, catalog), budget, max_setups, max_bytes, cancel).await
    }

    async fn run_triangle_miss(
        pool: &sqlx::PgPool, claim: setups_worker::TriangleRun<'_>,
        source: ReplaySource<'_>,
        budget: &std::sync::Arc<crate::resources::ComputeBudget>, max_setups: usize, max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<setups_worker::RunOutcome, setups_worker::WorkerError> {
        use setups_worker::WorkerError;
        use setups_analytics::TradeDirection::{Long, Short};
        let run = claim.binding();
        let stopped = || cancel.is_cancelled();
        let (cancelled, reserved_start) = claim.reservation_state(pool).await?;
        if cancelled || stopped() {
            return claim.finish(pool, Ok(None), stopped).await;
        }
        let from = run.from_ts.timestamp();
        let to = run.to_ts.timestamp();
        let max_snapshot_bytes = match &source {
            ReplaySource::Ready(snapshot, catalog) => {
                let mut instruments = Self::catalog_rows(catalog).filter(|(_, exchange, category, symbol)|
                    *exchange == run.exchange_code && *category == run.category && *symbol == run.symbol);
                if snapshot.cutoff != to || snapshot.canonical_start < reserved_start || snapshot.canonical_start % 60 != 0
                    || snapshot.canonical_start >= to || instruments.next().map(|i| i.0) != Some(snapshot.instrument_id)
                    || instruments.next().is_some() || snapshot.rows.last().is_some_and(|r| r.0 >= to)
                {
                    return claim.finish(pool, Err(WorkerError::Source("triangle snapshot binding mismatch".into())), stopped).await;
                }
                snapshot.retained_bytes()
            }
            ReplaySource::Market(_, _, limit) => *limit,
        };
        let params = if run.algorithm_id == TRIANGLES_IDENTITY.algorithm_id && matches!(source, ReplaySource::Market(..)) {
            serde_json::from_value::<TrianglesParams>(run.params.clone()).ok()
                .filter(|p| serde_json::to_value(p).is_ok_and(|value| value == run.params)).map(TriangleReplay::Legacy)
        } else {
            let side = if run.algorithm_id == DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id { Long } else { Short };
            Self::directional_params((&run.algorithm_id, &run.algorithm_version, side), &run.params).ok()
        };
        let Some(params) = params.filter(|_| !(from < 0 || from >= to || from % 60 != 0 || to % 60 != 0
            || to > chrono::Utc::now().timestamp().div_euclid(60) * 60
            || run.from_ts.timestamp_subsec_nanos() != 0 || run.to_ts.timestamp_subsec_nanos() != 0
            || (to - from) / 60 > i32::MAX as i64)) else {
            return claim.finish(pool, Err(WorkerError::Source("invalid triangle replay binding".into())), stopped).await;
        };
        if let ReplaySource::Market(url, key, _) = &source
            && !matches!(params, TriangleReplay::Legacy(_))
        {
            return Self::run_directional_triangle_frame_miss(
                pool, claim, &params, from, to, url, key, budget, max_setups, max_bytes, cancel,
            ).await;
        }
        let scope = [setups_optimizer::StudyInstrument {
            exchange: run.exchange_code.clone(), category: run.category.clone(), symbol: run.symbol.clone(),
        }];
        // Reserve both phases before I/O. Intervals cannot outnumber the requested
        // minutes or twice the number of retained rows plus one.
        let intervals = |rows: usize| ((to - from) as u64 / 60).min(2 * rows as u64 + 1);
        let indicator = params.indicator();
        let frames = indicator.timeframes.len();
        let mut resident = max_snapshot_bytes;
        let mut io_limit = max_snapshot_bytes;
        let mut max_bytes = max_bytes;
        if matches!(source, ReplaySource::Market(..)) && !matches!(params, TriangleReplay::Legacy(_)) {
            // A guarded prefix has at most one row per minute, including warmup. Vec growth
            // can retain twice that many slots. The HTTP/catalog phase ends before compute.
            let rows = ((to - reserved_start) / 60) as usize;
            resident = resident.min(rows.saturating_mul(2 * size_of::<(i64, ExactOhlcv)>()).saturating_add(CONTROL_BYTES));
            io_limit = io_limit.min(resident.saturating_mul(2).saturating_add(8 << 20));
        }
        // Nested v2 figures can share touches; the exclusion bound only applies to v1.
        if matches!(source, ReplaySource::Market(..)) && !matches!(params, TriangleReplay::Legacy(_)) {
            let rows = ((to - reserved_start) / 60) as usize;
            // step_index fences new figures across all TFs at reserved_to. Each consumes
            // min_touches distinct minutes. Allow one pre-window tracking slot per TF.
            let touches = indicator.min_touches;
            let figures = max_setups.min(rows / touches).min(frames + ((to - from) / 60) as usize / touches);
            // Fixed schema (IDs, prices, timestamps, pole) plus detect's bounded pivot suffix.
            // The collector enforces this serialized ceiling before retaining each setup.
            let per_setup = serde_json::to_vec(&run.params).expect("JSON parameters").len()
                + 2048 + 128 * (touches + 12).min(512);
            max_bytes = max_bytes.min(2usize.saturating_add(figures.saturating_mul(per_setup)));
        }
        let scratch = |rows| params.scratch_bytes(max_bytes, intervals(rows));
        let peak = (resident as u64).checked_add(scratch(resident / size_of::<(i64, ExactOhlcv)>()))
            .map(|compute| compute.max(io_limit as u64));
        let Some(peak) = peak.filter(|n| *n < u64::MAX) else {
            return claim.finish(pool, Err(WorkerError::Source("triangle replay reservation overflow".into())), stopped).await;
        };
        let grant = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            result = budget.reserve_replay(peak) => Some(result),
            result = async {
                loop {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    if claim.cancellation_requested(pool).await? { break Ok::<_, WorkerError>(()); }
                }
            } => { result?; None },
        };
        let mut memory = match grant {
            None => return claim.finish(pool, Ok(None), stopped).await,
            Some(Err(limit)) => {
                let error = WorkerError::Source(format!("triangle replay requires {peak} bytes, limit {limit}"));
                return claim.finish(pool, Err(error), stopped).await;
            }
            Some(Ok(lease)) => lease,
        };
        if claim.cancellation_requested(pool).await? || stopped() {
            return claim.finish(pool, Ok(None), stopped).await;
        }
        let snapshot = match source {
            ReplaySource::Ready(snapshot, _) => snapshot,
            ReplaySource::Market(url, key, _) => {
                let acquired = tokio::select! {
                    result = acquire_instruments(&scope, to, url, key, io_limit, cancel, reserved_start) => Some(result),
                    _ = cancel.cancelled() => None,
                    result = async {
                        loop {
                            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                            if claim.cancellation_requested(pool).await? { break Ok::<_, WorkerError>(()); }
                        }
                    } => { result?; None },
                };
                match acquired {
                    None => return claim.finish(pool, Ok(None), stopped).await,
                    Some(Err(error)) => {
                        // Only expose the static error code, never request URLs or response text.
                        return claim.finish(pool, Err(WorkerError::Source(error.code.into())), stopped).await;
                    }
                    Some(Ok((mut snapshots, _))) => snapshots.pop().expect("one resolved instrument"),
                }
            }
        };
        if (to - snapshot.canonical_start) / 60 > i32::MAX as i64 {
            return claim.finish(pool, Err(WorkerError::Source("triangle replay history overflow".into())), stopped).await;
        }
        if snapshot.retained_bytes() > resident {
            return claim.finish(pool, Err(WorkerError::Source("triangle replay snapshot exceeds reservation".into())), stopped).await;
        }
        memory.trim_replay(snapshot.retained_bytes() as u64, scratch(snapshot.rows.len()));
        snapshot.execute_triangle_replay(pool, claim, params, from, memory, max_setups, max_bytes, cancel,
            #[cfg(test)] None).await
    }

    async fn run_directional_triangle_frame_miss(
        pool: &sqlx::PgPool, claim: setups_worker::TriangleRun<'_>, params: &TriangleReplay,
        from: i64, to: i64, url: &str, key: &str,
        budget: &std::sync::Arc<crate::resources::ComputeBudget>, max_setups: usize, max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<setups_worker::RunOutcome, setups_worker::WorkerError> {
        use setups_worker::WorkerError;
        let stopped = || cancel.is_cancelled();
        if claim.cancellation_requested(pool).await? || stopped() {
            return claim.finish(pool, Ok(None), stopped).await;
        }
        let result = async {
        let run = claim.binding();
        let market = MarketDataClient::new(url, key);
        let catalog = market.instruments().await.map_err(|error| WorkerError::Source(error.to_string()))?;
        let mut matches = catalog.iter().filter(|item|
            item.exchange == run.exchange_code && item.category == run.category && item.symbol == run.symbol);
        let instrument_id = matches.next().map(|item| item.id).filter(|_| matches.next().is_none())
            .ok_or_else(|| WorkerError::Source("triangle frame instrument not found".into()))?;
        let snapshot = match params {
            TriangleReplay::Long(value) => triangle_frames::load_versioned_frames(&market, instrument_id,
                &VersionedTrianglesParams::V1(value.clone()), from, to, true).await?,
            TriangleReplay::Short(value) => triangle_frames::load_versioned_frames(&market, instrument_id,
                &VersionedTrianglesParams::V1(value.clone()), from, to, true).await?,
            TriangleReplay::Bull(value) => triangle_frames::load_versioned_frames(&market, instrument_id,
                &VersionedTrianglesParams::V2(value.clone()), from, to, true).await?,
            TriangleReplay::Bear(value) => triangle_frames::load_versioned_frames(&market, instrument_id,
                &VersionedTrianglesParams::V2(value.clone()), from, to, true).await?,
            TriangleReplay::Legacy(_) => return Err(WorkerError::Source("legacy triangles use minute exact replay".into())),
        };
        match params {
            TriangleReplay::Long(value) => triangle_frames::validate_versioned_frames(&market, instrument_id,
                &VersionedTrianglesParams::V1(value.clone()), &snapshot).await?,
            TriangleReplay::Short(value) => triangle_frames::validate_versioned_frames(&market, instrument_id,
                &VersionedTrianglesParams::V1(value.clone()), &snapshot).await?,
            TriangleReplay::Bull(value) => triangle_frames::validate_versioned_frames(&market, instrument_id,
                &VersionedTrianglesParams::V2(value.clone()), &snapshot).await?,
            TriangleReplay::Bear(value) => triangle_frames::validate_versioned_frames(&market, instrument_id,
                &VersionedTrianglesParams::V2(value.clone()), &snapshot).await?,
            TriangleReplay::Legacy(_) => return Err(WorkerError::Source("legacy triangles use minute exact replay".into())),
        }
        let peak = (snapshot.retained_bytes as u64).checked_add(max_bytes as u64)
            .and_then(|bytes| bytes.checked_add(1 << 20));
        let Some(peak) = peak else {
            return Err(WorkerError::Source("triangle frame replay reservation overflow".into()));
        };
        let memory = match tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            result = budget.reserve_replay(peak) => Some(result),
        } {
            None => return Ok(None),
            Some(Err(limit)) => return Err(WorkerError::Source(format!(
                "triangle frame replay requires {peak} bytes, limit {limit}"))),
            Some(Ok(memory)) => memory,
        };
        let cpu = tokio::select! {
            biased;
            lease = memory.acquire_reserved_cpu() => Some(lease),
            _ = cancel.cancelled() => None,
        };
        let Some(cpu) = cpu else {
            return Ok(None);
        };
        let mut tracker = setups_detector::quality::ReplayQualityTracker::new(
            from,
            to,
            triangle_frames::bounded_required_minutes(&snapshot) as u64,
        );
        let missing = triangle_frames::missing_signal_intervals(&snapshot, from, to);
        triangle_frames::observe_frame_quality(&mut tracker, &missing);
        let setups = Self::frame_setups(&snapshot, params, &run.params, from, to, max_setups, max_bytes, cancel);
        if cancel.is_cancelled() { return Ok(None); }
        drop(cpu);
        drop(memory);
        Ok(Some((setups?, tracker)))
        }.await;
        claim.finish(pool, result, stopped).await
    }

    pub(crate) fn frame_setups(snapshot: &triangle_frames::TriangleFrameSnapshot, params: &TriangleReplay,
        fields: &Value, from: i64, to: i64, max_setups: usize, max_bytes: usize, cancel: &CancellationToken,
    ) -> Result<Vec<Value>, setups_worker::WorkerError> {
        use setups_worker::WorkerError;
        let replayed = match params {
            TriangleReplay::Long(value) => triangle_frames::replay_versioned_frames(&snapshot,
                &VersionedTrianglesParams::V1(value.clone()), from, to, max_setups, || cancel.is_cancelled()),
            TriangleReplay::Short(value) => triangle_frames::replay_versioned_frames(&snapshot,
                &VersionedTrianglesParams::V1(value.clone()), from, to, max_setups, || cancel.is_cancelled()),
            TriangleReplay::Bull(value) => triangle_frames::replay_versioned_frames(&snapshot,
                &VersionedTrianglesParams::V2(value.clone()), from, to, max_setups, || cancel.is_cancelled()),
            TriangleReplay::Bear(value) => triangle_frames::replay_versioned_frames(&snapshot,
                &VersionedTrianglesParams::V2(value.clone()), from, to, max_setups, || cancel.is_cancelled()),
            TriangleReplay::Legacy(_) => return Err(WorkerError::Source("legacy triangles use minute exact replay".into())),
        };
        let raw_setups = replayed?;
        let identity = match params {
            TriangleReplay::Legacy(_) => TRIANGLES_IDENTITY,
            TriangleReplay::Long(_) => DirectionalTrianglesParams::<true>::IDENTITY,
            TriangleReplay::Short(_) => DirectionalTrianglesParams::<false>::IDENTITY,
            TriangleReplay::Bull(_) => GeometryTrianglesParams::<true>::IDENTITY,
            TriangleReplay::Bear(_) => GeometryTrianglesParams::<false>::IDENTITY,
        };
        let mut setups = Vec::with_capacity(raw_setups.len());
        let mut bytes = 2usize;
        for signal in raw_setups {
            let mut setup = serde_json::json!({
                "algorithmId": identity.algorithm_id,
                "algorithmVersion": identity.version,
                "params": fields,
                "openTimeUnix": signal.open_time_unix,
                "closeTimeUnix": signal.close_time_unix,
                "closePrice": signal.close_price.to_string(),
                "details": {
                    "direction": signal.direction,
                    "signalMode": signal.signal_mode,
                    "figure": signal.figure,
                },
            });
            if let Some(quality) = signal.quality { setup["details"]["quality"] = json!(quality); }
            let len = serde_json::to_vec(&setup).map_err(|error| WorkerError::Source(error.to_string()))?.len();
            bytes = bytes.saturating_add(usize::from(!setups.is_empty())).saturating_add(len);
            if bytes > max_bytes { return Err(WorkerError::Source(
                "triangle frame replay byte limit exceeded".into())); }
            setups.push(setup);
        }
        Ok(setups)
    }

    async fn execute_triangle_replay(
        self, pool: &sqlx::PgPool, claim: setups_worker::TriangleRun<'_>,
        params: TriangleReplay, from: i64, memory: crate::resources::ComputeLease,
        max_setups: usize, max_bytes: usize, cancel: &CancellationToken,
        #[cfg(test)] on_minute: Option<Box<dyn Fn(i64, &CancellationToken) + Send>>,
    ) -> Result<setups_worker::RunOutcome, setups_worker::WorkerError> {
        use setups_worker::{ReplayQualityTracker, WorkerError};
        use std::time::Duration;
        let to = self.cutoff;
        let stopped = || cancel.is_cancelled();
        if claim.cancellation_requested(pool).await? || stopped() {
            return claim.finish(pool, Ok(None), stopped).await;
        }
        let mut poll = tokio::time::interval(Duration::from_millis(250));
        poll.tick().await;
        // Drop the admission future (including its FIFO turn) before settling cancellation.
        let grant = tokio::select! {
            lease = memory.acquire_reserved_cpu() => Some(lease),
            _ = cancel.cancelled() => None,
            result = async {
                loop {
                    poll.tick().await;
                    if claim.cancellation_requested(pool).await? { break Ok::<_, WorkerError>(()); }
                }
            } => { result?; None },
        };
        let Some(cpu) = grant else {
            return claim.finish(pool, Ok(None), stopped).await;
        };
        let token = cancel.child_token();
        let worker_token = token.clone();
        let _guard = token.clone().drop_guard();
        let mut task = tokio::task::spawn_blocking(move || {
            let warmup = (from - self.canonical_start).max(0) as u64 / 60;
            let mut tracker = ReplayQualityTracker::new(from, to, warmup);
            let legacy = matches!(params, TriangleReplay::Legacy(_));
            let mut result = self.replay_setups(params, from..to, max_setups, max_bytes,
                || worker_token.is_cancelled(), |at, present| {
                    if present { tracker.observe_status(at, setups_domain::PushStatus::Evaluated, None, None); }
                    else { tracker.observe_missing(at); }
                    #[cfg(test)]
                    if let Some(hook) = &on_minute { hook(at, &worker_token); }
                }).map_err(|e| WorkerError::Source(e.to_string()));
            if legacy && matches!(result, Ok(Some(_))) {
                for &(at, _) in &self.rows[self.rows.partition_point(|(at, _)| *at < from)..] {
                    if at >= to { break; }
                    if worker_token.is_cancelled() { result = Ok(None); break; }
                    tracker.observe_status(at, setups_domain::PushStatus::Evaluated, None, None);
                }
            }
            if matches!(result, Ok(Some(_))) { tracker.finish(); }
            drop(self);
            drop(cpu);
            (result, tracker, memory)
        });
        let joined = loop {
            tokio::select! {
                joined = &mut task => break joined,
                _ = poll.tick() => if claim.cancellation_requested(pool).await? {
                    token.cancel();
                    break task.await;
                },
            }
        };
        let (result, progress, _lease) = match joined {
            Ok((result, tracker, lease)) => (result, Some(tracker), Some(lease)),
            Err(error) => (Err(WorkerError::Source(error.to_string())), None, None),
        };
        claim.finish_observed(pool, result, progress, stopped).await
    }

    /// Build replay_runs.setups without publishing. The byte limit covers the compact JSON array.
    pub(crate) fn triangle_replay_setups(
        &self,
        params: &TrianglesParams,
        opens: std::ops::Range<i64>,
        max_setups: usize,
        max_bytes: usize,
        stopped: impl FnMut() -> bool,
    ) -> Result<Option<Vec<serde_json::Value>>, setups_optimizer::StudyError> {
        self.replay_setups(TriangleReplay::Legacy(params.clone()), opens, max_setups, max_bytes, stopped, |_, _| {})
    }

    pub(crate) fn directional_triangle_replay_setups(
        &self,
        identity: (&str, &str, setups_analytics::TradeDirection),
        params: &serde_json::Value,
        opens: std::ops::Range<i64>,
        max_setups: usize,
        max_bytes: usize,
        stopped: impl FnMut() -> bool,
    ) -> Result<Option<Vec<serde_json::Value>>, setups_optimizer::StudyError> {
        self.replay_setups(Self::directional_params(identity, params)?, opens, max_setups, max_bytes, stopped, |_, _| {})
    }

    pub(crate) fn directional_params(identity: (&str, &str, setups_analytics::TradeDirection), params: &serde_json::Value)
        -> Result<TriangleReplay, setups_optimizer::StudyError> {
        use setups_analytics::TradeDirection::{Long, Short};
        let (id, version, side) = identity;
        let invalid = || setups_optimizer::StudyError::InvalidInput("invalid directional triangle replay binding".into());
        use VersionedTrianglesParams::{V1, V2};
        let replay = match side {
            Long => match VersionedTrianglesParams::<true>::decode(id, version, params.clone()).map_err(|_| invalid())? {
                V1(p) => TriangleReplay::Long(p), V2(p) => TriangleReplay::Bull(p),
            },
            Short => match VersionedTrianglesParams::<false>::decode(id, version, params.clone()).map_err(|_| invalid())? {
                V1(p) => TriangleReplay::Short(p), V2(p) => TriangleReplay::Bear(p),
            },
        };
        if serde_json::json!(replay) != *params { return Err(invalid()); }
        Ok(replay)
    }

    pub(crate) fn replay_setups(
        &self, replay: TriangleReplay, opens: std::ops::Range<i64>,
        max_setups: usize, max_bytes: usize, stopped: impl FnMut() -> bool,
        assessed: impl FnMut(i64, bool),
    ) -> Result<Option<Vec<serde_json::Value>>, setups_optimizer::StudyError> {
        use setups_optimizer::{GeometryReplay, StudyError, replay_triangle_prefix, replay_directional_observed, replay_geometry_observed};
        let identity = match replay {
            TriangleReplay::Legacy(_) => TRIANGLES_IDENTITY,
            TriangleReplay::Long(_) => DirectionalTrianglesParams::<true>::IDENTITY,
            TriangleReplay::Short(_) => DirectionalTrianglesParams::<false>::IDENTITY,
            TriangleReplay::Bull(_) => GeometryTrianglesParams::<true>::IDENTITY,
            TriangleReplay::Bear(_) => GeometryTrianglesParams::<false>::IDENTITY,
        };

        // Replay runs select minute opens, whereas the detector selects signal closes.
        let close = |at: i64| at.checked_add(60).filter(|_| at >= 0)
            .ok_or_else(|| StudyError::InvalidInput("invalid triangle replay open".into()));
        let closes = close(opens.start)?..close(opens.end)?;
        let prefix = Self::prefixes(std::slice::from_ref(self)).next().unwrap();
        let check_bytes = |requested| {
            if requested > max_bytes {
                return Err(StudyError::ResourceLimit {
                    resource: "triangle_replay_bytes".into(), limit: max_bytes, requested,
                });
            }
            Ok(())
        };
        let mut bytes = 2usize; // []
        check_bytes(bytes)?;
        let mut setups = Vec::new();
        // Let each optimizer entry point infer its detector callback type.
        macro_rules! collect {
            ($run:ident, $params:expr $(, $observer:expr)?) => {
                $run(&prefix, $params, closes, stopped, |signal| {
                    if setups.len() >= max_setups {
                        return Err(StudyError::ResourceLimit {
                            resource: "triangle_replay_setups".into(), limit: max_setups, requested: setups.len() + 1,
                        });
                    }
                    let mut setup = serde_json::json!({
                        "algorithmId": identity.algorithm_id,
                        "algorithmVersion": identity.version,
                        "params": replay,
                        "openTimeUnix": signal.open_time_unix,
                        "closeTimeUnix": signal.close_time_unix,
                        "closePrice": signal.close_price.to_string(),
                        "details": {
                            "direction": signal.direction,
                            "signalMode": signal.signal_mode,
                            "figure": signal.figure,
                        },
                    });
                    if let Some(quality) = signal.quality {
                        setup["details"]["quality"] = serde_json::json!(quality);
                    }
                    let len = serde_json::to_vec(&setup).map_err(|e| StudyError::Execution(e.to_string()))?.len();
                    bytes = bytes.saturating_add(usize::from(!setups.is_empty())).saturating_add(len);
                    check_bytes(bytes)?;
                    setups.push(setup);
                    Ok(())
                } $(, $observer)?)
            };
        }
        let complete = match &replay {
            TriangleReplay::Legacy(p) => collect!(replay_triangle_prefix, p),
            TriangleReplay::Long(p) => collect!(replay_directional_observed, p, assessed),
            TriangleReplay::Short(p) => collect!(replay_directional_observed, p, assessed),
            TriangleReplay::Bull(p) => collect!(replay_geometry_observed, GeometryReplay::Long(p), assessed),
            TriangleReplay::Bear(p) => collect!(replay_geometry_observed, GeometryReplay::Short(p), assessed),
        }?;
        Ok(complete.map(|_| setups))
    }

    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.captured_at.capacity()
            + self.token.epoch.capacity()
            + self.token.revision.capacity()
            + self.rows.capacity() * size_of::<(i64, ExactOhlcv)>()
    }

    pub fn evaluate_triangle_candidate(
        snapshots: &[Self],
        catalog: &InstrumentsResponse,
        spec: &setups_optimizer::StudyRequest,
        limits: &setups_optimizer::StudyLimits,
        cancel: &setups_optimizer::CancelToken,
    ) -> Result<Option<setups_optimizer::CandidateEvaluation>, setups_optimizer::StudyError> {
        setups_optimizer::evaluate_triangle_candidate(
            spec,
            Self::catalog_rows(catalog),
            Self::prefixes(snapshots),
            limits,
            cancel,
        )
    }

    pub fn search_triangles(
        snapshots: &[Self],
        catalog: &InstrumentsResponse,
        spec: &setups_optimizer::StudyRequest,
        limits: &setups_optimizer::StudyLimits,
        cancel: &setups_optimizer::CancelToken,
        progress: impl FnMut(setups_optimizer::StudyUpdate),
    ) -> Result<Option<setups_optimizer::StudyOutcome>, setups_optimizer::StudyError> {
        setups_optimizer::search_triangles(
            spec,
            Self::catalog_rows(catalog),
            Self::prefixes(snapshots),
            limits,
            cancel,
            progress,
        )
    }

    pub fn search_triangles_resumable(
        snapshots: &[Self], catalog: &InstrumentsResponse, spec: &setups_optimizer::StudyRequest,
        limits: &setups_optimizer::StudyLimits, control: setups_optimizer::ManualSearchControl<'_>,
        progress: impl FnMut(setups_optimizer::StudyUpdate),
        checkpoint: impl FnMut(&setups_optimizer::ManualCheckpointInfo, &[u8]) -> Result<setups_optimizer::CheckpointAction, setups_optimizer::StudyError>,
    ) -> Result<Option<setups_optimizer::ManualSearchExit>, setups_optimizer::StudyError> {
        setups_optimizer::search_triangles_resumable(spec, Self::catalog_rows(catalog), Self::prefixes(snapshots), limits, control, progress, checkpoint)
    }

    pub(crate) fn catalog_rows(
        catalog: &InstrumentsResponse,
    ) -> impl Iterator<Item = (i64, &str, &str, &str)> {
        catalog.instruments.iter().map(|i| {
            (
                i.id,
                i.exchange.as_str(),
                i.category.as_str(),
                i.symbol.as_str(),
            )
        })
    }

    pub(crate) fn prefixes(
        snapshots: &[Self],
    ) -> impl ExactSizeIterator<
        Item = TrianglePrefix<impl Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + Sync + '_>,
    > {
        snapshots.iter().map(|s| TrianglePrefix {
            captured_at: s.captured_at.clone(),
            epoch: s.token.epoch.clone(),
            revision: s.token.revision.clone(),
            instrument_id: s.instrument_id,
            canonical_start: s.canonical_start,
            cutoff: s.cutoff,
            retained_bytes: s.retained_bytes(),
            minutes: s.minutes(),
        })
    }

    pub(crate) fn retained_rows(&self) -> &[(i64, ExactOhlcv)] { &self.rows }

    pub fn minutes(&self) -> impl Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone + '_ {
        let mut rows = self.rows.iter().peekable();
        (self.canonical_start..self.cutoff)
            .step_by(60)
            .map(move |at| (at, rows.next_if(|row| row.0 == at).map(|row| row.1)))
    }
}

fn study_frame_plan(spec: &setups_optimizer::StudyRequest) -> Result<setups_indicators::TriangleParams, JobError> {
    let fields = serde_json::json!(spec.algorithm_params);
    let mut plan = match spec.direction {
        setups_analytics::TradeDirection::Long => VersionedTrianglesParams::<true>::decode(&spec.algorithm_id,&spec.algorithm_version,fields)
            .map(|p|p.indicator_params().clone()),
        setups_analytics::TradeDirection::Short => VersionedTrianglesParams::<false>::decode(&spec.algorithm_id,&spec.algorithm_version,fields)
            .map(|p|p.indicator_params().clone()),
    }.map_err(|e|JobError::new("invalid_params",e.to_string()))?;
    for (name, values) in &spec.algorithm_search {
        for value in values {
            let number = || value.as_u64().ok_or_else(invalid);
            match name.as_str() {
                "timeframes" => for tf in value.as_array().ok_or_else(invalid)? {
                    let tf = tf.as_str().ok_or_else(invalid)?;
                    if !plan.timeframes.iter().any(|t| t == tf) { plan.timeframes.push(tf.to_owned()); }
                },
                "maxBars" => plan.max_bars = plan.max_bars.max(number()?.try_into().map_err(|_| invalid())?),
                "maxPoleBars" => plan.max_pole_bars = plan.max_pole_bars.max(number()?.try_into().map_err(|_| invalid())?),
                "atrPeriod" => plan.atr_period = plan.atr_period.max(number()?.try_into().map_err(|_| invalid())?),
                "gapLeftMinutes" => plan.gap_left_minutes = plan.gap_left_minutes.max(number()?.try_into().map_err(|_| invalid())?),
                "gapRightMinutes" => plan.gap_right_minutes = plan.gap_right_minutes.max(number()?.try_into().map_err(|_| invalid())?),
                _ => {}
            }
        }
    }
    plan.validate().map_err(|_| invalid())?;
    Ok(plan)
}

fn study_frame_bytes(plan:&setups_indicators::TriangleParams,anchor:i64,target:i64)->Result<usize,JobError> {
    let mut count=0usize;
    for frame in plan.warmup_frames(anchor).map_err(|_|invalid())? {
        count=count.saturating_add(frame.boundary_count_until(target).map_err(|_|invalid())?);
    }
    Ok(count.saturating_mul(4*size_of::<triangle_frames::TriangleFrameEvent>()))
}

pub(crate) fn study_group_budget(spec:&setups_optimizer::StudyRequest,cutoff:i64)->Result<usize,JobError> {
    let plan=study_frame_plan(spec)?;
    Ok(study_frame_bytes(&plan,spec.from_unix.div_euclid(60)*60,cutoff)?.saturating_mul(spec.instruments.len()))
}

pub(crate) async fn acquire_actual_frames(params: &TriangleReplay, minute: &ExactSnapshot, from: i64,
    url: &str, key: &str, limit: usize, cancel: &CancellationToken,
) -> Result<Option<triangle_frames::TriangleFrameSnapshot>, JobError> {
    let plan = params.indicator();
    if plan.timeframes.iter().all(|tf| tf == "1m") { return Ok(None); }
    let geometry = matches!(params, TriangleReplay::Bull(_) | TriangleReplay::Bear(_));
    let mut frames = acquire_frame_plan(plan, geometry, std::slice::from_ref(minute), from, minute.cutoff,
        minute.cutoff, url, key, limit, cancel).await?;
    Ok(Some(frames.pop().expect("one instrument")))
}

pub(crate) async fn acquire_study_frames(
    spec: &setups_optimizer::StudyRequest, minutes: &[ExactSnapshot], cutoff: i64,
    url: &str, key: &str, limit: usize, cancel: &CancellationToken,
) -> Result<Vec<triangle_frames::TriangleFrameSnapshot>, JobError> {
    let plan = study_frame_plan(spec)?;
    let anchor = spec.from_unix.div_euclid(60)*60;
    // Continuous freezes through its observation cutoff, even at an exact minute.
    // Replay still excludes signals at to_unix. Manual outcomes extend past it.
    let target = if cutoff == spec.to_unix { cutoff } else { (spec.to_unix-1).div_euclid(60)*60 };
    if target > cutoff || minutes.len()!=spec.instruments.len() { return Err(invalid()); }
    acquire_frame_plan(&plan, spec.algorithm_version == "2", minutes, anchor, target, cutoff, url, key, limit, cancel).await
}

async fn acquire_frame_plan(plan: &setups_indicators::TriangleParams, geometry: bool, minutes: &[ExactSnapshot],
    anchor: i64, target: i64, cutoff: i64, url: &str, key: &str, limit: usize, cancel: &CancellationToken,
) -> Result<Vec<triangle_frames::TriangleFrameSnapshot>, JobError> {
    let budget = || JobError::new("resource_limit", "Triangle study frames exceed snapshot budget");
    let mut remaining = minutes.iter().fold(limit, |n,s| n.saturating_sub(s.retained_bytes()));
    let peak = study_frame_bytes(plan,anchor,target)?.saturating_add(CONTROL_BYTES);
    let market = MarketDataClient::new(url,key);
    let reader=Reader {client:reqwest::Client::new(),url:url.trim_end_matches('/'),key,
        budget:SnapshotBudget {limit,setting:"triangle_snapshot_bytes"},cancel};
    let mut result = Vec::new();
    for s in minutes {
        reader.check()?;
        if s.cutoff != cutoff { return Err(invalid()); }
        if remaining < peak { return Err(budget()); }
        let frame = triangle_frames::load_indicator_frames(&market,s.instrument_id,plan,geometry,
            anchor,target,true,&mut || Ok(())).await.map_err(|e|JobError::new("market_data_unavailable",e.to_string()))?;
        remaining=remaining.checked_sub(frame.retained_bytes).ok_or_else(budget)?;
        result.push(frame);
    }
    for (s,frame) in minutes.iter().zip(&result) {
        reader.check()?;
        triangle_frames::validate_indicator_frames(&market,s.instrument_id,plan,frame).await
            .map_err(|e|JobError::new("source_changed_or_unproven",e.to_string()))?;
        let (origin,_)=reader.guard(s.instrument_id,cutoff,Some(s.token.clone()),limit-remaining).await?;
        if origin.min(cutoff)!=s.canonical_start {return Err(JobError::new("source_changed_or_unproven","Triangle minute origin changed"));}
    }
    Ok(result)
}

pub(crate) async fn acquire_scope(
    spec: &setups_optimizer::StudyRequest, cutoff: i64, url: &str, key: &str,
    limit: usize, cancel: &CancellationToken,
) -> Result<(Vec<ExactSnapshot>, InstrumentsResponse), JobError> {
    let (snapshots, catalog, _) = acquire_catalog(&spec.instruments, cutoff, url, key, limit, cancel, 0, true).await?;
    Ok((snapshots, catalog))
}

/// Admission reads identity and prefix bounds only. The worker captures a fresh guarded snapshot.
pub(crate) async fn actual_prefixes(instruments: &[setups_optimizer::StudyInstrument], cutoff: i64, url: &str, key: &str)
    -> Result<Vec<(i64,i64)>, JobError> {
    guarded_prefixes(instruments, cutoff, url, key, 32 << 20, &CancellationToken::new()).await
}

async fn guarded_prefixes(instruments: &[setups_optimizer::StudyInstrument], cutoff: i64, url: &str, key: &str,
    limit: usize, cancel: &CancellationToken) -> Result<Vec<(i64,i64)>, JobError> {
    use futures::{stream, StreamExt, TryStreamExt};
    let reader=Reader {client:reqwest::Client::new(),url:url.trim_end_matches('/'),key,
        budget:SnapshotBudget {limit,setting:"preflight_metadata_bytes"},cancel};
    let (catalog, retained)=resolved_catalog(&reader,instruments).await?;
    // The catalog and collected bounds stay live while up to four guards decode.
    let parallel = instruments.len().clamp(1, 4);
    let available = limit.saturating_sub(retained + instruments.len() * size_of::<(i64, i64)>());
    let guard_retained = limit - (available / parallel).saturating_sub(CONTROL_BYTES);
    let check=async |index:usize| {
        let id=catalog_id(&catalog,&instruments[index])?;
        let (start,_)=reader.guard(id,cutoff,None,guard_retained).await?;
        if start>=cutoff || !(1..=i32::MAX as i64).contains(&id) {return Err(invalid());}
        Ok((id,start))
    };
    stream::iter((0..instruments.len()).map(|i|check(i))).buffered(parallel).try_collect().await
}

pub(crate) async fn continuous_prefix_budget(
    instruments: &[setups_optimizer::StudyInstrument], cutoff: i64, url: &str, key: &str,
    ceiling: usize, budget: &std::sync::Arc<crate::resources::ComputeBudget>, cancel: &CancellationToken,
) -> Result<usize, JobError> {
    // Drop the metadata reservation before waiting for the whole scope, never hold two grants.
    let metadata = ceiling.min(32 << 20);
    let _lease = budget.reserve_replay(metadata as u64).await
        .map_err(|_| JobError::new("resource_limit", "Continuous catalog exceeds shared memory budget"))?;
    let prefixes = guarded_prefixes(instruments, cutoff, url, key, metadata, cancel).await?;
    // Sequential pages share one catalog / HTTP allowance. Count canonical warmup, spare
    // vector capacity and both allocations during growth; never shorten the read range.
    let peak = prefixes.into_iter().fold(metadata, |bytes, (_, origin)| {
        let minutes = ((cutoff - origin) / 60) as usize;
        bytes.saturating_add(CONTROL_BYTES).saturating_add(minutes.saturating_mul(4 * size_of::<(i64, ExactOhlcv)>()))
    });
    Ok(peak.min(ceiling))
}

pub(crate) async fn acquire_instruments(
    instruments: &[setups_optimizer::StudyInstrument], cutoff: i64, url: &str, key: &str,
    limit: usize, cancel: &CancellationToken, reserved_start: i64,
) -> Result<(Vec<ExactSnapshot>, InstrumentsResponse), JobError> {
    let (snapshots, catalog, _) = acquire_accounted(instruments, cutoff, url, key, limit, cancel, reserved_start).await?;
    Ok((snapshots, catalog))
}

pub(crate) async fn acquire_accounted(
    instruments: &[setups_optimizer::StudyInstrument], cutoff: i64, url: &str, key: &str,
    limit: usize, cancel: &CancellationToken, reserved_start: i64,
) -> Result<(Vec<ExactSnapshot>, InstrumentsResponse, usize), JobError> {
    acquire_catalog(instruments, cutoff, url, key, limit, cancel, reserved_start, false).await
}

async fn acquire_catalog(
    instruments: &[setups_optimizer::StudyInstrument], cutoff: i64, url: &str, key: &str,
    limit: usize, cancel: &CancellationToken, reserved_start: i64, manual: bool,
) -> Result<(Vec<ExactSnapshot>, InstrumentsResponse, usize), JobError> {
    let reader = Reader {
        client: reqwest::Client::new(), url: url.trim_end_matches('/'), key,
        budget: SnapshotBudget { limit, setting: "max_snapshot_bytes" }, cancel,
    };
    let (catalog, mut retained) = resolved_catalog(&reader, instruments).await?;
    let mut snapshots=Vec::with_capacity(instruments.len());
    retained+=snapshots.capacity()*size_of::<ExactSnapshot>();
    for row in &catalog.instruments {
        let snapshot=acquire_reserved(row.id,cutoff,url,key,limit.saturating_sub(retained),cancel,reserved_start,manual).await?;
        retained+=snapshot.retained_bytes()-size_of::<ExactSnapshot>();
        snapshots.push(snapshot);
    }
    Ok((snapshots, catalog, retained))
}

pub(crate) fn catalog_id(catalog: &InstrumentsResponse, instrument: &setups_optimizer::StudyInstrument) -> Result<i64, JobError> {
    let mut matches=catalog.instruments.iter().filter(|row| row.exchange==instrument.exchange
        && row.category==instrument.category && row.symbol==instrument.symbol);
    let row=matches.next().ok_or_else(|| JobError::new("instrument_not_found","Missing triangle instrument"))?;
    if matches.next().is_some() || catalog.instruments.iter().filter(|other|other.id==row.id).count()!=1 {
        return Err(invalid());
    }
    Ok(row.id)
}

async fn resolved_catalog(reader: &Reader<'_>, instruments: &[setups_optimizer::StudyInstrument])
    -> Result<(InstrumentsResponse, usize), JobError> {
    let mut catalog: InstrumentsResponse = reader.fetch(
        reader.client.get(format!("{}/v1/instruments", reader.url)).header("x-api-key", reader.key),
        CONTROL_BYTES,
    ).await?;
    let mut retained = catalog.instruments.capacity() * size_of::<setups_mdclient::CatalogInstrument>();
    for row in &catalog.instruments {
        retained += row.exchange.capacity()+row.category.capacity()+row.symbol.capacity()+row.status.capacity();
    }
    if retained + CONTROL_BYTES + instruments.len()*size_of::<ExactSnapshot>() > reader.budget.limit {
        return Err(reader.budget.error());
    }
    // Keep only requested identities, including delisted rows. Reject ID aliases
    // before discarding unrelated catalog entries.
    for instrument in instruments {
        catalog_id(&catalog, instrument)?;
    }
    catalog.instruments.retain(|row| {
        if instruments.iter().any(|i|i.exchange==row.exchange && i.category==row.category && i.symbol==row.symbol) {return true;}
        retained-=row.exchange.capacity()+row.category.capacity()+row.symbol.capacity()+row.status.capacity();
        false
    });
    Ok((catalog, retained))
}

/// Caller supplies the instrument's share of the available snapshot budget.
pub(crate) async fn acquire(
    instrument_id: i64,
    cutoff: i64,
    url: &str,
    key: &str,
    max_snapshot_bytes: usize,
    cancel: &CancellationToken,
) -> Result<ExactSnapshot, JobError> {
    acquire_reserved(instrument_id, cutoff, url, key, max_snapshot_bytes, cancel, 0, false).await
}

async fn acquire_reserved(
    instrument_id: i64, cutoff: i64, url: &str, key: &str, max_snapshot_bytes: usize,
    cancel: &CancellationToken, reserved_start: i64, manual: bool,
) -> Result<ExactSnapshot, JobError> {
    if !(1..=i64::from(i32::MAX)).contains(&instrument_id) || cutoff <= 0 || cutoff % 60 != 0 {
        return Err(JobError::new(
            "invalid_request",
            "Invalid exact minute instrument or cutoff",
        ));
    }
    let reader = Reader {
        client: reqwest::Client::new(),
        url: url.trim_end_matches('/'),
        key,
        budget: SnapshotBudget {
            limit: max_snapshot_bytes,
            setting: "max_snapshot_bytes",
        },
        cancel,
    };
    let (origin, capture) = reader
        .guard(instrument_id, cutoff, None, CONTROL_BYTES)
        .await?;
    if origin < reserved_start {
        return Err(JobError::new("replay_reservation_exceeded", "Earlier history requires fresh admission"));
    }
    if origin >= cutoff && !manual {
        return Err(JobError::new(
            "canonical_origin_unavailable",
            "No real minute before cutoff",
        ));
    }
    let mut snapshot = ExactSnapshot {
        captured_at: chrono::Utc::now().to_rfc3339(),
        instrument_id,
        // A manual empty prefix still needs the closing guard below. Never freeze a future origin.
        canonical_start: origin.min(cutoff),
        cutoff,
        token: capture,
        rows: Vec::new(),
    };
    let mut cursor = None;
    let mut from = origin;
    while origin < cutoff {
        let retained = snapshot.retained_bytes() + CONTROL_BYTES;
        let (page, bytes) = reader
            .page(instrument_id, origin, cutoff, cursor, retained)
            .await?;
        if cursor.is_none() && page.candles.first().map(|c| c.open_time_unix) != Some(origin) {
            return Err(invalid());
        }
        let Some(last) = page.candles.last().map(|c| c.open_time_unix) else {
            if manual { return Err(invalid()); }
            break;
        };
        if last < from
            || last >= cutoff
            || last % 60 != 0
            || page.next_cursor_unix.is_some_and(|next| next != last)
        {
            return Err(invalid());
        }
        let count = page.candles.len();
        let available = max_snapshot_bytes.saturating_sub(retained + bytes);
        let rows = &mut snapshot.rows;
        if rows.capacity() - rows.len() < count {
            // Budget both old and new storage during growth, including the decoded page.
            let capacity = (available / size_of::<(i64, ExactOhlcv)>())
                .min((rows.len() + count).max(rows.capacity().saturating_mul(2)));
            if capacity < rows.len() + count {
                return Err(reader.budget.error());
            }
            rows.try_reserve_exact(capacity - rows.len())
                .map_err(|_| reader.budget.error())?;
            if rows.capacity() > available / size_of::<(i64, ExactOhlcv)>() {
                return Err(reader.budget.error());
            }
        }
        // A nonterminal page proves nothing beyond its last actual row.
        let end = last + 60;
        let input =
            exact_minutes(instrument_id, from, end, &page.candles).map_err(|_| invalid())?;
        for (i, minute) in input.enumerate() {
            if i % 512 == 0 {
                tokio::task::yield_now().await;
                reader.check()?;
            }
            let (at, row) = minute.map_err(|_| invalid())?;
            if let Some(row) = row {
                rows.push((at, row));
            }
        }
        from = end;
        cursor = page.next_cursor_unix;
        if cursor.is_none() {
            break;
        }
    }
    let retained = snapshot.retained_bytes() + CONTROL_BYTES;
    let (confirmed, token) = reader
        .guard(instrument_id, cutoff, Some(snapshot.token), retained)
        .await?;
    if confirmed != origin {
        return Err(JobError::new(
            "source_changed_or_unproven",
            "Canonical origin changed during acquisition",
        ));
    }
    snapshot.token = token;
    reader.check()?;
    Ok(snapshot)
}

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../../db/tests/resistance_manifest_support/mod.rs"]
mod isolated_pg;

#[cfg(test)]
pub(crate) mod evaluation_tests {
    use super::*;
    use serde_json::json;
    use setups_detector::triangles::TriangleDetector;
    use setups_indicators::Fixed;
    use setups_optimizer::{AnalyticsParams, CancelToken, StudyError, StudyLimits, StudyRequest};

    fn catalog() -> InstrumentsResponse {
        serde_json::from_value(json!({"instruments":[
            {"id":42,"exchange":"test","category":"linear","symbol":"ABC","status":"active"},
            {"id":43,"exchange":"test","category":"linear","symbol":"DEF","status":"delisted"}
        ]}))
        .unwrap()
    }

    #[test]
    fn directional_source_error_distinguishes_snapshot_conflict_from_outage() {
        let conflict = directional_source_error(setups_worker::WorkerError::Source(
            "market data api 409: {\"error\":\"aggregate_snapshot_changed\"}".into(),
        ));
        assert_eq!(conflict.code, "replay_source_snapshot_changed");
        let internal_conflict = directional_source_error(setups_worker::WorkerError::Source(
            "triangle aggregate snapshot changed".into(),
        ));
        assert_eq!(internal_conflict.code, "replay_source_snapshot_changed");
        let outage = directional_source_error(setups_worker::WorkerError::Source(
            "market data api 503: unavailable".into(),
        ));
        assert_eq!(outage.code, "market_data_unavailable");
    }

    fn single(
        snapshot: &ExactSnapshot,
        spec: &StudyRequest,
        limits: &StudyLimits,
        token: &CancelToken,
    ) -> Result<Option<setups_optimizer::CandidateEvaluation>, StudyError> {
        ExactSnapshot::evaluate_triangle_candidate(
            std::slice::from_ref(snapshot),
            &catalog(),
            spec,
            limits,
            token,
        )
    }

    pub(crate) fn flat_minutes(cutoff: i64) -> ExactSnapshot {
        let (mut snapshot, _) = fixture();
        let bar = snapshot.rows[1].1;
        snapshot.instrument_id = 7;
        snapshot.cutoff = cutoff;
        snapshot.rows = (0..cutoff).step_by(60).map(|at| (at, bar)).collect();
        snapshot
    }

    fn fixture() -> (ExactSnapshot, StudyRequest) {
        let spec = serde_json::from_value(json!({
            "algorithmId":"triangles","algorithmVersion":"1","algorithmParams":{
                "timeframes":["2m","1m"],"signalMode":"recognition","atrPeriod":2,
                "leftBars":1,"rightBars":1,"minHeightAtr":1,"minWaveAtr":0.2,
                "breakoutAtr":0,"minCompressionPct":20},
            "analyticsParams":AnalyticsParams::default(),"fromUnix":720,"toUnix":780,
            "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
            "direction":"long","horizonMinutes":2,"tpLevels":[5,10],"slLevels":[5,10],
            "minClosedPerCell":1,"minSetupsPerDay":0,"seed":1
        }))
        .unwrap();
        let f = |n| Fixed::from_units(n * Fixed::SCALE).unwrap();
        let rows = (0..16)
            .map(|i| {
                let (h, l, c) = match i {
                    0 => (72, 68, 70),
                    2 | 6 | 10 => (120, 98, 100),
                    4 => (102, 80, 100),
                    8 => (102, 88, 100),
                    12 => (145, 98, 100),
                    13 => (145, 98, 140),
                    14 => (160, 139, 140),
                    15 => (145, 90, 135),
                    _ => (102, 98, 100),
                };
                (
                    i * 60,
                    ExactOhlcv {
                        open: f(c),
                        high: f(h),
                        low: f(l),
                        close: f(c),
                        volume: f(1),
                    },
                )
            })
            .collect();
        (
            ExactSnapshot {
                captured_at: "2026-12-15T00:00:00Z".into(),
                instrument_id: 42,
                canonical_start: 0,
                cutoff: 960,
                token: TailReadToken {
                    epoch: "fixture".into(),
                    revision: "1".into(),
                },
                rows,
            },
            spec,
        )
    }

    fn replay_fixture() -> (ExactSnapshot, TrianglesParams) {
        let (mut snapshot, spec) = fixture();
        snapshot.rows[11].1.close = Fixed::from_units(100 * Fixed::SCALE + 1).unwrap();
        // A second independent figure after a gap, beyond the cross-TF exclusion window.
        let second = snapshot.rows.clone();
        snapshot.rows.extend(second.into_iter().map(|(at, row)| (at + 12000, row)));
        snapshot.cutoff += 12000;
        (snapshot, serde_json::from_value(json!(spec.algorithm_params)).unwrap())
    }

    fn directional_replay_fixture() -> (ExactSnapshot, StudyRequest) {
        let ([mut snapshot, bear], spec) = mixed_market();
        snapshot.rows.extend(bear.rows.into_iter().map(|(at,row)| (at+12000,row)));
        snapshot.cutoff += 12000;
        for (index,units) in [(11,1),(27,-1)] {
            snapshot.rows[index].1.close = Fixed::from_units(100*Fixed::SCALE+units).unwrap();
        }
        (snapshot, spec)
    }

    #[test]
    fn triangle_replay_geometry_matches_direct_detector_and_enforces_binding() {
        use setups_analytics::TradeDirection::{Long, Short};
        fn check<const B: bool>(snapshot: &ExactSnapshot) {
            let (side, other) = if B { (Long, Short) } else { (Short, Long) };
            let id = GeometryTrianglesParams::<B>::IDENTITY.algorithm_id;
            for mode in ["recognition", "breakout", "retest"] {
                let params: GeometryTrianglesParams<B> = serde_json::from_value(json!({
                    "signalMode":mode,"timeframes":["1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                    "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20,
                    "multiScale":true,"useWicks":true,"minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0
                })).unwrap();
                let mut detector = setups_detector::triangles::GeometryDetector::new(&params, snapshot.canonical_start).unwrap();
                let direct: Vec<_> = snapshot.minutes().flat_map(|(at,row)| detector.step(at,row.map(Into::into)).unwrap()).collect();
                assert_eq!(direct.len(), 1, "{id} {mode}");
                let signal = &direct[0];
                let open = signal.open_time_unix;
                let value = json!(params);
                let run = |opens, bytes| snapshot.directional_triangle_replay_setups((id,"2",side), &value, opens, 1, bytes, ||false);
                let all = run(0..snapshot.cutoff, 65536).unwrap().unwrap();
                assert_eq!(all, vec![json!({"algorithmId":id,"algorithmVersion":"2","params":params,
                    "openTimeUnix":open,"closeTimeUnix":open+60,"closePrice":signal.close_price.to_string(),
                    "details":{"direction":side,"signalMode":mode,"quality":signal.quality.unwrap(),"figure":signal.figure}})]);
                let bytes = serde_json::to_vec(&all).unwrap().len();
                assert_eq!(run(open..open+60, bytes).unwrap().unwrap(), all);
                assert!(run(open-60..open, bytes).unwrap().unwrap().is_empty());
                assert!(matches!(run(open..open+60, bytes-1), Err(StudyError::ResourceLimit{..})));
                for binding in [(id,"1",side),(id,"2",other),(id,"3",side)] {
                    assert!(ExactSnapshot::directional_params(binding, &value).is_err());
                }
            }
        }
        let (snapshot, _) = directional_replay_fixture();
        check::<true>(&snapshot);
        check::<false>(&snapshot);
    }

    #[test]
    fn triangle_replay_directional_same_minutes_match_direct_detectors() {
        use setups_analytics::TradeDirection::{Long, Short};
        let (snapshot, spec) = directional_replay_fixture();
        fn check<const B: bool>(snapshot: &ExactSnapshot, spec: &StudyRequest, open: i64) {
            let params: DirectionalTrianglesParams<B> = serde_json::from_value(json!(spec.algorithm_params)).unwrap();
            let id = DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
            let (side,other) = if B { (Long,Short) } else { (Short,Long) };
            let binding = (id,"1",side);
            let mut detector = TriangleDetector::new_directional(params.clone(),snapshot.canonical_start).unwrap();
            let direct: Vec<_> = snapshot.minutes().flat_map(|(at,row)| detector.step(at,row.map(Into::into)).unwrap()).collect();
            assert_eq!(direct.len(),1);
            let signal = &direct[0];
            assert_eq!((signal.open_time_unix,signal.close_time_unix),(open,open+60));
            assert_eq!(json!(signal.direction),json!(side));
            let value = json!(params);
            let run = |opens,count,bytes| snapshot.directional_triangle_replay_setups(binding,&value,opens,count,bytes,||false);
            let all = run(660..12720,1,65536).unwrap().unwrap();
            assert_eq!(all,vec![json!({"algorithmId":id,"algorithmVersion":"1","params":params,
                "openTimeUnix":open,"closeTimeUnix":open+60,"closePrice":signal.close_price.to_string(),
                "details":{"direction":signal.direction,"signalMode":signal.signal_mode,"figure":signal.figure}})]);
            eprintln!("{id} {open}..{} close={}",open+60,signal.close_price);
            let bytes = serde_json::to_vec(&all).unwrap().len();
            assert_eq!(run(open..open+60,1,bytes).unwrap().unwrap(),all);
            assert!(run(open-60..open,1,bytes).unwrap().unwrap().is_empty());
            assert!(run(open+60..open+120,1,bytes).unwrap().unwrap().is_empty());
            assert!(matches!(run(open..open+60,0,bytes),Err(StudyError::ResourceLimit{..})));
            assert!(matches!(run(open..open+60,1,bytes-1),Err(StudyError::ResourceLimit{..})));
            assert!(run(660..snapshot.cutoff+60,1,bytes).is_err());
            let mut checks = 0;
            assert!(snapshot.directional_triangle_replay_setups(binding,&value,660..12720,1,bytes,|| {
                checks += 1; checks > 100
            }).unwrap().is_none());
            let mut foreign = value.clone();
            foreign[if B {"bearishAscending"} else {"bullishAscending"}] = json!(true);
            for (key,bad) in [((id,"1",other),&value),((id,"2",side),&value),(("triangles","1",side),&value),
                (binding,&foreign),(binding,&json!({})),(binding,&json!(TrianglesParams::default()))] {
                assert!(matches!(snapshot.directional_triangle_replay_setups(key,bad,660..12720,1,bytes,||panic!()),Err(StudyError::InvalidInput(_))));
            }
        }
        check::<true>(&snapshot,&spec,660);
        check::<false>(&snapshot,&spec,12660);
    }

    fn directional_expected<const B: bool>() -> (&'static str, serde_json::Value, serde_json::Value) {
        let (snapshot, spec) = directional_replay_fixture();
        let params: DirectionalTrianglesParams<B> = serde_json::from_value(json!(spec.algorithm_params)).unwrap();
        let id = DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
        let mut detector = TriangleDetector::new_directional(params.clone(), snapshot.canonical_start).unwrap();
        let signals: Vec<_> = snapshot.minutes().flat_map(|(at,row)| detector.step(at,row.map(Into::into)).unwrap()).collect();
        assert_eq!(signals.len(), 1);
        let s = &signals[0];
        (id, json!(params), json!([{"algorithmId":id,"algorithmVersion":"1","params":params,
            "openTimeUnix":s.open_time_unix,"closeTimeUnix":s.close_time_unix,"closePrice":s.close_price.to_string(),
            "details":{"direction":s.direction,"signalMode":s.signal_mode,"figure":s.figure}}]))
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_htf_test on private native-http-admission Unix socket"]
    async fn triangle_directional_pg_htf_preflight() {
        use axum::{Json, Router, extract::Query, routing::get};
        use std::{collections::HashMap, sync::{Arc, atomic::{AtomicUsize, Ordering::SeqCst}}};
        let pool = crate::optimization::native_http_admission_tests::isolated_pool("triangle_htf_test").await;
        let mode = Arc::new(AtomicUsize::new(0));
        let source = mode.clone();
        let market = Router::new()
            .route("/v1/instruments", get(|| async { Json(catalog()) }))
            .route("/v1/aggregates/candles", get(move |Query(q): Query<HashMap<String,String>>| async move {
                let scenario = source.load(SeqCst);
                let id = q["instrumentId"].parse::<i64>().unwrap();
                assert_eq!(q["timeframe"], "2m");
                let proof = q.contains_key("snapshotRevision");
                let rows = (0..600).step_by(120).take(if proof { 1 } else { 5 }).map(|at| json!({
                    "instrumentId":id,"timeframe":"2m","openTimeUnix":at,"endTimeUnix":at+120,
                    "highTimeUnix":at,"lowTimeUnix":(scenario != 1).then_some(at+60),"timeClosed":true,
                    "realComplete":true,"current":false,"quality":{},"candle":{"open":"2","high":"3",
                    "low":"1","close":"2","volume":"2","quoteTurnover":"4"}
                })).collect::<Vec<_>>();
                Json(json!({"candles":rows,"heads":[],"snapshot":{"epoch":"fixture",
                    "revision":if proof && scenario == 2 {"43"} else {"42"}},"checkedAt":"fixture"}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, market).await.unwrap() });
        let instrument = &fixture().1.instruments[0];
        for (version, mut params) in [("1", json!(DirectionalTrianglesParams::<true>::default())),
                                      ("2", json!(GeometryTrianglesParams::<true>::default()))] {
            params["timeframes"] = json!(["2m"]);
            let identity = (DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id, version, setups_analytics::TradeDirection::Long);
            let check = async |scenario| {
                mode.store(scenario, SeqCst);
                ExactSnapshot::directional_preflight(&pool,identity,&params,instrument,240..600,&url,"fixture",&CancellationToken::new()).await
            };
            assert!(matches!(check(0).await.unwrap(), DirectionalPreflight::Ready { .. }));
            assert!(matches!((version, check(1).await.unwrap()), ("1", DirectionalPreflight::Ready { .. }) | ("2", DirectionalPreflight::NoUsableData)));
            let error = check(2).await.err().unwrap();
            assert_eq!(error.code,"market_data_unavailable");
            assert!(error.message.contains("triangle aggregate snapshot changed"));
        }
        server.abort();
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_revision_test on private native-http-admission Unix socket"]
    async fn triangle_directional_pg_revision() {
        use axum::{Json, Router, routing::{get, post}};
        use std::sync::{Arc, atomic::{AtomicBool, Ordering::SeqCst}};
        let pool = crate::optimization::native_http_admission_tests::isolated_pool("triangle_revision_test").await;
        let (id, mut params, setups) = directional_expected::<true>();
        params["timeframes"] = json!(["1m"]);
        let instrument = &fixture().1.instruments[0];
        let changed = Arc::new(AtomicBool::new(false));
        let flag = changed.clone();
        let market = Router::new()
            .route("/v1/instruments", get(|| async { Json(catalog()) }))
            .route("/v1/candles", get(|| async {
                let rows: Vec<_> = (0..600).step_by(60).map(|at| json!({"openTimeUnix":at,
                    "open":"1","high":"1","low":"1","close":"1","volume":"1","quoteTurnover":"1"})).collect();
                Json(json!({"candles":rows,"nextCursorUnix":null}))
            }))
            .route("/v1/candles/tail-batch", post(move |Json(body): Json<serde_json::Value>| async move {
                let guard = &body["readGuards"][0];
                let revision = if guard["previous"].is_null() { "1" } else { "2" };
                let status = if flag.load(SeqCst) && revision == "2" { "invalid" } else { "valid" };
                Json(json!({"checkedAt":"2026-12-15T00:00:00Z","instruments":[{
                    "instrumentId":guard["instrumentId"],"status":"known","earliestStoredOpenTimeUnix":0,
                    "candles":[],"missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":status,"token":{"epoch":"fixture","revision":revision}}}]}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, market).await.unwrap() });
        let cancel = CancellationToken::new();
        let check = async || ExactSnapshot::directional_preflight(&pool,
            (id,"1",setups_analytics::TradeDirection::Long),&params,instrument,300..600,&url,"fixture",&cancel).await;
        assert!(matches!(check().await.unwrap(), DirectionalPreflight::Ready { .. }));
        changed.store(true,SeqCst);
        let error = check().await.err().unwrap();
        assert_eq!(error.code,"market_data_unavailable");
        assert!(error.message.contains("triangle minute source changed or unknown"));
        server.abort();
        let _ = server.await;
        let key = setups_db::module_replay_cache_key((id,"1"),("test","linear","ABC"),(300,600),params.clone());
        sqlx::query("insert into replay_cache(cache_key,exchange_code,category,symbol,algorithm_id,algorithm_version,
            params,from_ts,to_ts,setups,warmup_minutes,processed_minutes,quality,computed_at)
            values ($1,'test','linear','ABC',$2,'1',$3,to_timestamp(300),to_timestamp(600),$4,5,5,$5,to_timestamp(600))")
            .bind(&key).bind(id).bind(&params).bind(&setups).bind(json!({"evaluatedMinutes":5})).execute(&pool).await.unwrap();
        let DirectionalPreflight::Cached(hit) = check().await.unwrap() else { panic!() };
        assert_eq!(hit.computed_at.timestamp(),600);
        assert_eq!(hit.setup_count,1);
        assert_eq!(sqlx::query_scalar::<_,serde_json::Value>("select setups from replay_cache where cache_key=$1")
            .bind(key).fetch_one(&pool).await.unwrap(),setups);
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_preflight_test on private native-http-admission Unix socket"]
    async fn triangle_directional_pg_preflight() {
        use crate::optimization::native_http_admission_tests::isolated_pool;
        use crate::replay::{ReplayState, replay_router};
        use axum::{body::{Body, to_bytes}, http::Request};
        use tower::ServiceExt;
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use setups_analytics::TradeDirection::{Long, Short};
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering::SeqCst}};
        let pool = isolated_pool("triangle_preflight_test").await;
        let sides = [(Long, directional_expected::<true>()), (Short, directional_expected::<false>())];
        // Only LONG has saved settings. The SHORT form must use its own defaults.
        setups_db::settings_set(&pool, &format!("algorithm:{}", sides[0].1.0),
            &json!({"params":sides[0].1.1})).await.unwrap();
        for (index, (_, (id, params, setups))) in sides.iter().enumerate() {
            for (symbol,offset) in [("ABC",0),("OFFLINE",60)] {
                let key = setups_db::module_replay_cache_key((id,"1"),("test","linear",symbol),(300,600),params.clone());
                sqlx::query("insert into replay_cache(cache_key,exchange_code,category,symbol,algorithm_id,algorithm_version,
                    params,from_ts,to_ts,setups,warmup_minutes,processed_minutes,quality,computed_at)
                    values ($1,'test','linear',$7,$2,'1',$3,to_timestamp(300),to_timestamp(600),$4,3,5,$5,to_timestamp($6))")
                    .bind(key).bind(id).bind(params).bind(setups).bind(json!({"evaluatedMinutes":index+3}))
                    .bind(600_f64+index as f64+offset as f64).bind(symbol).execute(&pool).await.unwrap();
            }
        }
        let writer = pool;
        let pool = sqlx::postgres::PgPoolOptions::new().after_connect(|conn,_| Box::pin(async move {
            sqlx::query("set default_transaction_read_only=on").execute(conn).await?;
            Ok(())
        })).connect(&std::env::var("TEST_DATABASE_URL").unwrap()).await.unwrap();
        let counts = Arc::new([const { AtomicUsize::new(0) }; 4]);
        let [catalogs, guards, ranges, pages] = std::array::from_fn(|_| counts.clone());
        let first = Arc::new(AtomicUsize::new(120));
        let guard_start = first.clone();
        let range_start = first.clone();
        let probe = writer.clone();
        let market = Router::new()
            .route("/v1/instruments", get(move || async move {
                let mut tx = probe.begin().await.unwrap();
                // Allow a concurrent queue poll, but not a lock held across this HTTP request.
                sqlx::query("set local lock_timeout='1s'").execute(&mut *tx).await.unwrap();
                for lock in [72423412_i64,72423411] {
                    sqlx::query("select pg_advisory_xact_lock($1)").bind(lock).execute(&mut *tx).await.unwrap();
                }
                tx.rollback().await.unwrap();
                catalogs[0].fetch_add(1,SeqCst);
                let mut rows = catalog();
                for (id,symbol) in [(44,"EMPTY"),(45,"ERROR"),(46,"XYZ")] {
                    rows.instruments.push(serde_json::from_value(json!({"id":id,"exchange":"test","category":"linear",
                        "symbol":symbol,"status":"active"})).unwrap());
                }
                Json(rows)
            }))
            .route("/v1/candles", get(move |Query(q): Query<std::collections::HashMap<String,i64>>| async move {
                pages[3].fetch_add(1,SeqCst);
                assert_eq!((q["fromUnix"],q["toUnix"]),(60,600));
                let candles: Vec<_> = (60..600).step_by(60).filter(|at| *at != 360).map(|at| json!({
                    "instrumentId":q["instrumentId"],"openTimeUnix":at,"open":"1","high":"1","low":"1","close":"1",
                    "volume":"1","quoteTurnover":"1"})).collect();
                Json(json!({"candles":candles,"nextCursorUnix":null}))
            }))
            .route("/v1/candles/tail-batch", post(move |Json(body): Json<serde_json::Value>| async move {
                guards[1].fetch_add(1,SeqCst);
                let guard = &body["readGuards"][0];
                let id = guard["instrumentId"].as_i64().unwrap();
                assert_eq!(guard["fromUnix"],0);
                let origin = match guard["toUnix"].as_i64().unwrap() {
                    _ if id == 44 => 600,
                    _ if id == 46 => 180,
                    780 if !guard["previous"].is_null() => 180,
                    840 => 121,
                    _ => guard_start.load(SeqCst),
                };
                Json(json!({"checkedAt":"2026-12-15T00:00:00Z","instruments":[{
                    "instrumentId":id,"status":"known","earliestStoredOpenTimeUnix":origin,
                    "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
            }))
            .route("/v1/instruments/{id}/coverage-range", get(move |axum::extract::Path(id): axum::extract::Path<i64>, Query(q): Query<std::collections::HashMap<String,i64>>| async move {
                ranges[2].fetch_add(1,SeqCst);
                if id == 45 { return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE); }
                let (from,to,split) = (q["fromUnix"],q["toUnix"],q["splitUnix"]);
                let expected = if id == 46 { 180 } else { range_start.load(SeqCst) as i64 };
                assert_eq!((from,q["offset"],q["limit"]),(expected.min(split),0,50));
                let gap = if split < 120 { (split,120) } else if to == 900 { (split,to) } else { (360,420) };
                let missing = (gap.1-gap.0)/60;
                Ok(Json(json!({"instrumentId":id,"fromUnix":from,"toUnix":to,"splitUnix":split,
                    "expectedMinutes":(to-from)/60,"presentMinutes":(to-from)/60-missing,
                    "missingMinutes":if to == 720 { 999 } else { missing },"verifiedMinutes":0,
                    "warmupExpectedMinutes":(split-from)/60,"warmupPresentMinutes":(split-from)/60,
                    "signalExpectedMinutes":(to-split)/60,"signalPresentMinutes":(to-split)/60-missing,
                    "gaps":[{"fromUnix":gap.0,"toUnix":gap.1}],"gapCount":1,"offset":0,"limit":50,
                    "checkedAt":"2026-12-15T00:00:00Z"})))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, market).await.unwrap() });
        let instrument = &fixture().1.instruments[0];
        let cancel = CancellationToken::new();
        let calls = || std::array::from_fn::<_,4,_>(|i| counts[i].load(SeqCst));
        let router = replay_router(Arc::new(ReplayState {
            pool: pool.clone(), auth: Arc::new(crate::SessionAuth::new(&["fixture".into()])),
            market_url: url.clone(), market_key: "fixture".into(), limits: Default::default(),
        }));
        let post_json = async |path: &str, body: &serde_json::Value, auth: bool, expected: u16| {
            let mut req = Request::post(path).header("content-type", "application/json");
            if auth { req = req.header("x-api-key", "fixture"); }
            let response = router.clone().oneshot(req.body(Body::from(body.to_string())).unwrap()).await.unwrap();
            let status = response.status();
            let value: serde_json::Value = serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(status, expected, "{value}");
            value
        };
        let path = "/v1/replay-preflight";
        for (index,(side,(id,params,_))) in sides.iter().enumerate() {
            let form = json!({"algorithmId":id,"instruments":[instrument],"fromUnix":300,"toUnix":600});
            let mut request = form.clone();
            request["params"] = params.clone();
            request["algorithmVersion"] = json!("1");
            request["async"] = json!(true);
            let initial = calls();
            assert_eq!(post_json(path,&form,false,401).await["error"],"unauthorized");
            let mut batch = form.clone();
            batch["instruments"] = json!([instrument,instrument]);
            assert_eq!(post_json(path,&batch,true,400).await["error"],"invalid_body");
            batch["instruments"] = json!([]);
            post_json(path,&batch,true,400).await;
            for (field, invalid) in [("algorithmVersion",json!("3")),("params",sides[1-index].1.1.clone()),
                ("params",json!({"direction":"long"})),("fromUnix",json!(301))] {
                let mut bad = form.clone();
                bad[field] = invalid;
                post_json(path,&bad,true,400).await;
            }
            let cached = post_json(path,&request,true,200).await;
            assert_eq!(cached["canRun"],true);
            assert_eq!(cached["request"],request);
            assert_eq!(cached["params"],*params);
            let hit = &cached["results"][0];
            assert_eq!(hit["status"],"cached");
            assert_eq!(hit["cacheHit"],true);
            assert_eq!(hit["computedAt"],format!("1970-01-01T00:10:0{index}.000Z"));
            assert_eq!(hit["quality"],json!({"evaluatedMinutes":index+3}));
            assert_eq!(hit["setupCount"],1);
            assert_eq!(post_json("/v1/replay-runs",&cached["request"],false,401).await["error"],"unauthorized");
            for (field, invalid) in [("instruments",json!([instrument,instrument])), ("params",json!({})),
                ("params",sides[1-index].1.1.clone()), ("algorithmVersion",json!("2")), ("async",json!(false))] {
                let mut bad = request.clone();
                bad[field] = invalid;
                post_json("/v1/replay-runs",&bad,true,400).await;
            }
            assert_eq!(calls(),initial);
            let preview = post_json(path,&form,true,200).await;
            assert_eq!(preview["canRun"],true);
            assert_eq!(preview["request"]["algorithmVersion"],"1");
            if index == 0 {
                assert_eq!(preview["request"],request);
                assert_eq!(calls(),initial);
            } else {
                assert_eq!(preview["request"]["params"],json!(DirectionalTrianglesParams::<false>::default()));
            }
            request["params"]["timeframes"].as_array_mut().unwrap().reverse();
            let start = calls();
            let ready = post_json(path,&request,true,200).await;
            assert_eq!(ready["canRun"],true);
            assert_eq!(ready["request"],request);
            assert_eq!(ready["requiredHistory"],"canonical_saved_prefix");
            assert!(ready["requiredHistoryMinutes"].is_null());
            let item = &ready["results"][0];
            assert_eq!(item["status"],"ready");
            assert_eq!(item["cacheHit"],false);
            assert_eq!(item["warmupMinutes"],3);
            assert_eq!(item["workMinutes"],8);
            assert_eq!(item["coverage"]["canonicalStart"],120);
            assert_eq!(item["coverage"]["signalPresentMinutes"],4);
            assert_eq!(item["coverage"]["gapCount"],1);
            assert_eq!(calls(),[start[0]+1,start[1]+2,start[2]+1,0]);
            let mut long_range = form.clone();
            long_range["toUnix"] = json!(300 + 367 * 86400);
            long_range["instruments"][0]["symbol"] = json!("UNKNOWN");
            let missing = post_json(path,&long_range,true,200).await;
            assert_eq!(missing["results"][0]["status"],"not_found");
            assert_eq!(missing["canRun"],false);
            for (end,status) in [(720,"unavailable"),(900,"no_usable_data")] {
                request["toUnix"] = json!(end);
                let response = post_json(path,&request,true,200).await;
                assert_eq!(response["canRun"],false);
                assert_eq!(response["results"][0]["status"],status);
            }
            let check = async |opens, p: &serde_json::Value| ExactSnapshot::directional_preflight(
                &pool,(id,"1",*side),p,instrument,opens,&url,"fixture",&cancel).await;
            let before = calls();
            let DirectionalPreflight::Cached(hit) = check(300..600,params).await.unwrap() else { panic!() };
            assert_eq!(hit.computed_at.timestamp(),600+index as i64);
            assert_eq!(hit.quality,Some(json!({"evaluatedMinutes":index+3})));
            assert_eq!(hit.setup_count,1);
            for opens in [301..600,300..601,600..600,-60..600,300..i64::MAX] {
                assert!(check(opens,params).await.is_err());
            }
            assert!(check(300..600,&sides[1-index].1.1).await.is_err());
            assert!(ExactSnapshot::directional_preflight(&pool,(id,"2",*side),params,instrument,300..600,&url,"fixture",&cancel).await.is_err());
            assert_eq!(calls(),before);
            let mut reversed = params.clone();
            reversed["timeframes"].as_array_mut().unwrap().reverse();
            let DirectionalPreflight::Ready {canonical_start,warmup_minutes,work_minutes,coverage} =
                check(300..600,&reversed).await.unwrap() else { panic!() };
            assert_eq!((canonical_start,warmup_minutes,work_minutes),(120,3,8));
            assert_eq!((coverage["signalPresentMinutes"].as_i64(),coverage["gapCount"].as_i64()),(Some(4),Some(1)));
            assert_eq!(calls(),[before[0]+1,before[1]+2,before[2]+1,0]);
            let DirectionalPreflight::Ready {warmup_minutes,work_minutes,coverage,..} =
                check(60..600,params).await.unwrap() else { panic!() };
            assert_eq!((warmup_minutes,work_minutes,coverage["signalExpectedMinutes"].as_i64()),(0,8,Some(9)));
            assert!(matches!(check(60..120,params).await.unwrap(),DirectionalPreflight::NoUsableData));
            assert!(matches!(check(300..900,params).await.unwrap(),DirectionalPreflight::NoUsableData));
            assert_eq!(check(300..720,params).await.err().unwrap().code,"invalid_coverage_response");
            assert_eq!(check(300..780,params).await.err().unwrap().code,"source_changed_or_unproven");
            assert!(check(300..840,params).await.is_err());
            let mut unknown = instrument.clone();
            unknown.symbol = "UNKNOWN".into();
            assert_eq!(ExactSnapshot::directional_preflight(&pool,(id,"1",*side),params,&unknown,300..600,&url,"fixture",&cancel)
                .await.err().unwrap().code,"instrument_not_found");
            for (symbols,statuses,delta) in [
                (vec!["OFFLINE","ABC"],vec!["cached","cached"],[0,0,0,0]),
                (vec!["ERROR","ABC","UNKNOWN","DEF","EMPTY","OFFLINE","XYZ"],
                 vec!["unavailable","cached","not_found","ready","no_usable_data","cached","ready"],[1,7,3,0]),
                (vec!["XYZ","DEF"],vec!["ready","ready"],[1,4,2,0]),
            ] {
                let mut frozen = json!({"algorithmId":id,"algorithmVersion":"1","async":true,"params":params,
                    "fromUnix":300,"toUnix":600});
                frozen["instruments"] = json!(symbols.iter().map(|symbol| json!({"exchange":"test","category":"linear",
                    "symbol":symbol})).collect::<Vec<_>>());
                let start = calls();
                let response = post_json(path,&frozen,true,200).await;
                assert_eq!(response["request"],frozen);
                assert_eq!(response["canRun"],statuses.iter().all(|s| matches!(*s,"ready"|"cached")));
                let results = response["results"].as_array().unwrap();
                assert_eq!(results.len(),symbols.len());
                for ((item,symbol),status) in results.iter().zip(&symbols).zip(statuses) {
                    assert_eq!(item["symbol"],*symbol);
                    assert_eq!(item["status"],status,"{item}");
                    assert_eq!(item["cacheHit"],status=="cached");
                    if status=="cached" {
                        let minute = if *symbol=="ABC" {10} else {11};
                        assert_eq!(item["computedAt"],format!("1970-01-01T00:{minute}:0{index}.000Z"));
                    }
                    if status=="ready" { assert_eq!(item["coverage"]["instrumentId"],if *symbol=="DEF" {43} else {46}); }
                }
                post_json("/v1/replay-runs",&response["request"],false,401).await;
                assert_eq!(calls(),std::array::from_fn(|i| start[i]+delta[i]));
                eprintln!("{id} {symbols:?} market={delta:?}");
            }
        }
        assert_eq!(calls()[3],0);
        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from replay_runs),(select count(*) from replay_cache)")
            .fetch_one(&pool).await.unwrap(),(0,4));
        eprintln!("preflight catalog/guards/coverage/pages={:?}",calls());
        use setups_db::admission::ReplayAdmissionLimits;
        use serde_json::Value;
        let submit = async |limits: ReplayAdmissionLimits, frozen: &Value, expected: u16| {
            let app = replay_router(Arc::new(ReplayState { pool: writer.clone(), auth: Arc::new(crate::SessionAuth::new(&["fixture".into()])),
                market_url: url.clone(), market_key: "fixture".into(), limits }));
            let req = Request::post("/v1/replay-runs").header("content-type","application/json").header("x-api-key","fixture")
                .body(Body::from(frozen.to_string())).unwrap();
            let response = app.oneshot(req).await.unwrap();
            let status = response.status();
            let value: Value = serde_json::from_slice(&to_bytes(response.into_body(),65536).await.unwrap()).unwrap();
            assert_eq!(status,expected,"{value}");
            if expected == 429 { return value; }
            assert_eq!(value["runs"].as_array().unwrap().len(),1);
            let run = &value["runs"][0];
            assert_eq!(run["status"],"queued");
            for field in ["params","algorithmId","algorithmVersion","fromUnix","toUnix"] {
                assert_eq!(run[field],frozen[field]);
            }
            run.clone()
        };
        let result = async |id: i64, frozen: &Value, hit: bool| {
            let req = Request::get(format!("/v1/replay-runs/{id}")).header("x-api-key","fixture").body(Body::empty()).unwrap();
            let response = router.clone().oneshot(req).await.unwrap();
            assert_eq!(response.status(),200);
            let value: Value = serde_json::from_slice(&to_bytes(response.into_body(),65536).await.unwrap()).unwrap();
            let run = &value["run"];
            assert_eq!(run["id"],id);
            assert_eq!(run["status"],"done");
            assert_eq!(run["cacheHit"],hit);
            assert_eq!(run["params"],frozen["params"]);
            assert_eq!(run["algorithmId"],frozen["algorithmId"]);
            value
        };
        let budget = crate::resources::ComputeBudget::new(0,0,12 << 20);
        // Nested geometry has no v1 exclusion bound on the result buffer.
        let geometry_budget = crate::resources::ComputeBudget::new(0,0,320 << 20);
        let config = crate::config::OptimizationConfig::default();
        let execute = async |run: &setups_db::ReplayRun| ExactSnapshot::acquire_and_execute_triangle_replay(
            &writer,"admin",run,&url,"fixture",if run.algorithm_version == "2" { &geometry_budget } else { &budget },config.max_snapshot_bytes.min(config.max_working_bytes),
            config.max_setups_per_candidate,config.max_working_bytes/16,Default::default(),&cancel).await;
        let count = async || sqlx::query_scalar::<_,i64>("select count(*) from replay_runs").fetch_one(&writer).await.unwrap();
        for (_, (id,params,setups)) in &sides {
            first.store(60,SeqCst);
            let geometry = json!({"algorithmId":id,"algorithmVersion":"2","instruments":[instrument],
                "fromUnix":300,"toUnix":600,"params":{"minQuality":57}});
            let preview = post_json(path,&geometry,true,200).await;
            let frozen = &preview["request"];
            let mut defaults = setups_domain::parameter_metadata::algorithm_description(id,"2").unwrap().defaults();
            defaults["minQuality"] = json!(57);
            assert_eq!(frozen["params"],defaults);
            assert_eq!(frozen["algorithmVersion"],"2");
            assert_eq!(preview["results"][0]["status"],"ready");
            let mut mixed = frozen.clone();
            mixed["algorithmVersion"] = json!("1");
            post_json("/v1/replay-runs",&mixed,true,400).await;
            for hit in [false,true] {
                let accepted = submit(Default::default(),frozen,202).await;
                assert_eq!(accepted["cacheHit"],hit);
                let run = setups_db::claim_next_queued_run(&writer).await.unwrap().unwrap();
                assert_eq!(accepted["id"],run.id);
                assert!(matches!(execute(&run).await.unwrap(),setups_worker::RunOutcome::Completed));
                assert_eq!(result(run.id,frozen,hit).await["run"]["algorithmVersion"],"2");
                geometry_budget.assert_compute_released();
            }
            first.store(120,SeqCst);
            let mut body = json!({"algorithmId":id,"instruments":[instrument],"fromUnix":300,"toUnix":600,"params":params});
            let cached = post_json(path,&body,true,200).await;
            let before = calls();
            let mut limits = ReplayAdmissionLimits { max_work_minutes: 0, ..Default::default() };
            let hit = submit(limits,&cached["request"],202).await;
            assert_eq!(hit["cacheHit"],true);
            let run = setups_db::claim_next_queued_run(&writer).await.unwrap().unwrap();
            assert_eq!(hit["id"],run.id);
            assert!(matches!(execute(&run).await.unwrap(),setups_worker::RunOutcome::Completed));
            let page = result(run.id,&cached["request"],true).await;
            assert_eq!(page["total"],1);
            assert_eq!(page["setups"][0]["details"],setups[0]["details"]);
            assert_eq!(calls(),before);

            body["params"]["timeframes"].as_array_mut().unwrap().reverse();
            let ready = post_json(path,&body,true,200).await;
            assert_eq!(ready["results"][0]["workMinutes"],8);
            let mut frozen = ready["request"].clone();
            frozen["canonicalStart"] = json!(540);
            setups_db::settings_set(&writer,&format!("algorithm:{id}"),&json!({"params":{"signalMode":"retest"}})).await.unwrap();
            first.store(60,SeqCst);
            let n = count().await;
            limits.max_work_minutes = 8;
            assert_eq!(submit(limits,&frozen,429).await,json!({"error":"resource_limit_exceeded:work_minutes:9:8",
                "resource":"work_minutes","requested":9,"limit":8}));
            limits.max_work_minutes = 9;
            assert_eq!(submit(ReplayAdmissionLimits { max_database_bytes: 1, ..limits },&frozen,429).await["resource"],"database_bytes");
            assert_eq!(submit(ReplayAdmissionLimits { max_pending_runs: 0, ..limits },&frozen,429).await["resource"],"queue_jobs");
            assert_eq!(count().await,n);
            let queued = submit(limits,&frozen,202).await;
            assert_eq!(queued["cacheHit"],false);
            let queued = queued["id"].as_i64().unwrap() as i32;
            assert_eq!(sqlx::query_scalar::<_,String>("select quality #>> '{source,canonicalStart}' from replay_runs where id=$1")
                .bind(queued).fetch_one(&writer).await.unwrap(),"60");
            let run = setups_db::claim_next_queued_run(&writer).await.unwrap().unwrap();
            assert!(run.batch_id.is_none());
            first.store(0,SeqCst);
            let pages = calls()[3];
            assert!(execute(&run).await.unwrap_err().to_string().contains("replay_reservation_exceeded"));
            assert_eq!(calls()[3],pages);
            assert_eq!(sqlx::query_scalar::<_,String>("select status from replay_runs where id=$1").bind(queued)
                .fetch_one(&writer).await.unwrap(),"failed");
            first.store(60,SeqCst);
            let accepted = submit(limits,&ready["request"],202).await;
            let run = setups_db::claim_next_queued_run(&writer).await.unwrap().unwrap();
            assert_eq!(accepted["id"],run.id);
            assert!(matches!(execute(&run).await.unwrap(),setups_worker::RunOutcome::Completed));
            let page = result(run.id,&ready["request"],false).await;
            assert_eq!(page["run"]["warmupMinutes"],4);
            assert_eq!(page["run"]["processedMinutes"],4);
            assert_eq!(page["setups"],json!([]));
            assert_eq!(calls()[3],pages+1);
            let before = calls();
            let latest = submit(limits,&frozen,202).await;
            assert_eq!(latest["cacheHit"],true);
            assert_eq!(calls(),before);
            setups_db::admission::cancel_replay_run(&writer,latest["id"].as_i64().unwrap()).await.unwrap();
            eprintln!("{id} hit={} rejected=9/8 expanded={queued} completed={} new_hit={}",hit["id"],accepted["id"],latest["id"]);
        }
        let public = replay_router(Arc::new(ReplayState { pool:writer.clone(),auth:Arc::new(crate::SessionAuth::new(&["fixture".into()])),
            market_url:url.clone(),market_key:"fixture".into(),limits:Default::default() }));
        let create = async |body: &Value, status: u16| {
            let req = Request::post("/v1/replay-runs").header("content-type","application/json").header("x-api-key","fixture")
                .body(Body::from(body.to_string())).unwrap();
            let res = public.clone().oneshot(req).await.unwrap();
            let code = res.status();
            let value: Value = serde_json::from_slice(&to_bytes(res.into_body(),65536).await.unwrap()).unwrap();
            assert_eq!(code,status,"{value}");
            value
        };
        for (_, (id,params,_)) in &sides {
            first.store(60,SeqCst);
            let mut body = json!({"algorithmId":id,"algorithmVersion":"1","async":true,"params":params,
                "fromUnix":300,"toUnix":600,"instruments":[instrument,instrument]});
            let before = count().await;
            let parents = async || sqlx::query_scalar::<_,i64>("select count(*) from replay_batches").fetch_one(&writer).await.unwrap();
            let n = parents().await;
            create(&body,400).await;
            body["instruments"][1]["symbol"] = json!("DEF");
            for field in ["exchange","category"] {
                let mut bad = body.clone();
                bad["instruments"][1][field] = json!("other");
                assert_eq!(post_json(path,&bad,true,200).await["canRun"],false);
                create(&bad,400).await;
            }
            let mut bad = body.clone();
            bad["instruments"][1]["symbol"] = json!("UNKNOWN");
            create(&bad,409).await;
            let mut empty = body.clone();
            empty["instruments"] = json!([{"exchange":"test","category":"linear","symbol":"EMPTY"}]);
            create(&empty,409).await;
            body["instruments"].as_array_mut().unwrap().push(empty["instruments"][0].clone());
            let preview = post_json(path,&body,true,200).await;
            assert_eq!(preview["results"][2]["status"],"no_usable_data");
            assert_eq!(preview["canRun"],true);
            assert_eq!(preview["request"],body);
            assert_eq!(preview["results"][0]["status"],"cached");
            assert_eq!(preview["results"][1]["status"],"ready");
            post_json("/v1/replay-runs",&preview["request"],false,401).await;
            assert_eq!(submit(ReplayAdmissionLimits {max_work_minutes:8,..Default::default()},&body,429).await["requested"],9);
            assert_eq!(count().await,before);
            assert_eq!(parents().await,n);
            // Startup recovery retires queued work from a previous process.
            let jobs = setups_worker::start_replay_jobs_with_routes(writer.clone(),url.clone(),"fixture".into(),1,
                std::time::Duration::from_millis(250),None,Some(crate::replay::directional_replay_executor(&config,Default::default())))
                .await.unwrap();
            let pages = calls()[3];
            let accepted = create(&preview["request"],202).await;
            let runs = accepted["runs"].as_array().unwrap();
            assert_eq!(runs.len(),3);
            assert_eq!(runs[2]["status"],"done");
            assert_eq!(runs[2]["quality"]["status"],"no_usable_data");
            assert_eq!(parents().await,n+1);
            tokio::time::timeout(std::time::Duration::from_secs(10),async {
                for (i,run) in runs.iter().enumerate() {
                    assert_eq!(run["symbol"],body["instruments"][i]["symbol"]);
                    assert_eq!(run["params"],*params);
                    assert_eq!(run["cacheHit"],i==0);
                    let child = run["id"].as_i64().unwrap();
                    while sqlx::query_scalar::<_,bool>("select status in ('queued','running') from replay_runs where id=$1")
                        .bind(child as i32).fetch_one(&writer).await.unwrap() {
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    }
                    let page = result(child,&body,i==0).await;
                    assert_eq!(page["total"],if i==0 {1} else {0});
                    assert_eq!(page["run"]["symbol"],run["symbol"]);
                }
            }).await.unwrap();
            jobs.stop().await;
            assert_eq!(calls()[3],pages+1);
            eprintln!("{id} HTTP 202 mixed ABC/DEF done pages=1 rejected inserts=0");
            sqlx::query("delete from replay_cache where quality_source_run_id=$1")
                .bind(runs[1]["id"].as_i64().unwrap() as i32).execute(&writer).await.unwrap();
        }
        let confirm = async |limits: ReplayAdmissionLimits, frozen: &Value| {
            let state = ReplayState { pool: writer.clone(), auth: Arc::new(crate::SessionAuth::new(&["fixture".into()])),
                market_url: url.clone(), market_key: "fixture".into(), limits };
            crate::replay::confirm_directional_replay(&state,serde_json::from_value(frozen.clone()).unwrap()).await
        };
        let totals = async || sqlx::query_as::<_,(i64,i64)>("select (select count(*) from replay_batches),
            (select count(*) from replay_runs)").fetch_one(&writer).await.unwrap();
        first.store(120,SeqCst);
        for (_, (id,params,_)) in &sides {
            let request = |symbols: &[&str]| json!({"algorithmId":id,"algorithmVersion":"1","async":true,
                "fromUnix":300,"toUnix":600,"params":params,"instruments":symbols.iter().map(|symbol|
                    json!({"exchange":"test","category":"linear","symbol":symbol})).collect::<Vec<_>>()});
            let mixed = request(&["DEF","ABC","XYZ"]);
            let limits = ReplayAdmissionLimits { max_work_minutes:15, ..Default::default() };
            let before = totals().await;
            let initial = calls();
            let mut incomplete = mixed.clone();
            incomplete["params"].as_object_mut().unwrap().remove("signalMode").unwrap();
            assert!(matches!(confirm(limits, &incomplete).await,
                Err(setups_db::admission::QueueError::Json(code)) if code == "invalid_request"));
            let mut stale = mixed.clone();
            stale["algorithmVersion"] = json!("unknown");
            assert!(matches!(confirm(limits, &stale).await,
                Err(setups_db::admission::QueueError::Json(code)) if code == "invalid_directional_confirmation"));
            assert_eq!(totals().await, before);
            for field in ["exchange","category","symbol"] {
                let mut bad = mixed.clone();
                bad["instruments"][1][field] = json!(if field=="symbol" {"DEF"} else {"other"});
                assert!(confirm(limits,&bad).await.unwrap_err().to_string().contains("invalid_directional_confirmation"));
            }
            assert_eq!(calls(),initial);
            let pending = sqlx::query_scalar::<_,i64>("select count(*) from replay_runs where status='queued'")
                .fetch_one(&writer).await.unwrap();
            for (cap,resource) in [
                (ReplayAdmissionLimits {max_work_minutes:14,..limits},"work_minutes"),
                (ReplayAdmissionLimits {max_pending_runs:pending+2,..limits},"queue_jobs"),
                (ReplayAdmissionLimits {max_database_bytes:1,..limits},"database_bytes"),
            ] {
                let Err(setups_db::admission::QueueError::Admission(error)) = confirm(cap,&mixed).await else { panic!("expected {resource}") };
                assert_eq!(error.resource.as_str(),resource);
                if resource=="work_minutes" { assert_eq!(error.requested,15); }
                if resource=="queue_jobs" { assert_eq!(error.requested,pending+3); }
                assert_eq!(totals().await,before);
            }
            sqlx::query("alter table replay_runs add constraint reject_last_child check(symbol <> 'XYZ') not valid")
                .execute(&writer).await.unwrap();
            let failure = confirm(limits,&mixed).await.unwrap_err();
            assert!(failure.to_string().contains("reject_last_child"),"{failure}");
            assert_eq!(totals().await,before);
            sqlx::query("alter table replay_runs drop constraint reject_last_child").execute(&writer).await.unwrap();
            let start = calls();
            let runs = confirm(limits,&mixed).await.unwrap();
            assert_eq!(calls(),[start[0]+1,start[1]+4,start[2]+2,start[3]]);
            let parent = runs[0].batch_id.unwrap();
            assert_eq!(runs.len(),3);
            for (run,(symbol,origin)) in runs.iter().zip([("DEF",Some(120)),("ABC",None),("XYZ",Some(180))]) {
                assert_eq!(run.batch_id,Some(parent));
                assert_eq!(run.symbol,symbol);
                assert_eq!(run.params,*params);
                assert_eq!(run.cache_hit,origin.is_none());
                assert_eq!(sqlx::query_scalar::<_,Option<i64>>("select (quality #>> '{source,canonicalStart}')::bigint
                    from replay_runs where id=$1").bind(run.id as i32).fetch_one(&writer).await.unwrap(),origin);
            }
            assert!(sqlx::query_scalar::<_,bool>("select instrument_count=3 and params=$2 and algorithm_id=$3
                and exchange_code='test' and category='linear' from replay_batches where id=$1")
                .bind(parent as i32).bind(params).bind(id).fetch_one(&writer).await.unwrap());
            let start = calls();
            let cached = confirm(ReplayAdmissionLimits {max_work_minutes:0,..limits},&request(&["OFFLINE","ABC"])).await.unwrap();
            assert_eq!(calls(),start);
            assert_eq!(cached.len(),2);
            assert!(cached.iter().all(|r| r.cache_hit && r.batch_id==cached[0].batch_id));
            assert_ne!(cached[0].batch_id.unwrap(),parent);
            assert_eq!(totals().await,(before.0+2,before.1+5));
            eprintln!("{id} mixed={parent} origins=120/hit/180 work=8+0+7 rollback=ok cached={:?} market=0",cached[0].batch_id);
        }
        writer.close().await;
        server.abort();
        let _ = server.await;
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_market_test on private native-http-admission Unix socket"]
    async fn triangle_directional_pg_market_miss() {
        use crate::optimization::native_http_admission_tests::isolated_pool;
        use axum::{body::{Body, to_bytes}, http::Request};
        use tower::ServiceExt;
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use serde_json::Value;
        use setups_worker::RunOutcome;
        use std::time::Duration;
        let pool = isolated_pool("triangle_market_test").await;
        let budget = crate::resources::ComputeBudget::new(0, 0, 12 << 20);
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering::SeqCst}};
        let requests = Arc::new(AtomicUsize::new(0));
        let catalogs = requests.clone();
        let (pages, mut reading) = tokio::sync::mpsc::channel(1);
        let market = Router::new()
            .route("/v1/instruments", get(move || {
                catalogs.fetch_add(1, SeqCst);
                async { Json(catalog()) }
            }))
            .route("/v1/candles/tail-batch", post(|Json(body): Json<Value>| async move {
                let guard = &body["readGuards"][0];
                assert!(matches!(guard["instrumentId"].as_i64(),Some(42 | 43)));
                assert_eq!(guard["fromUnix"], 0);
                assert_eq!(guard["toUnix"], 12960);
                Json(json!({"checkedAt":"2026-12-15T00:00:00Z","instruments":[{
                    "instrumentId":guard["instrumentId"],"status":"known","earliestStoredOpenTimeUnix":0,
                    "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
            }))
            .route("/v1/candles", get(move |Query(q): Query<std::collections::HashMap<String,i64>>| async move {
                assert!(matches!(q["instrumentId"],42 | 43));
                assert_eq!((q["fromUnix"], q["toUnix"]), (0, 12960));
                let (resume, wait) = tokio::sync::oneshot::channel();
                pages.send(resume).await.unwrap();
                let _ = wait.await;
                let candles: Vec<_> = directional_replay_fixture().0.rows.into_iter()
                    .map(|(at,r)| json!({"instrumentId":q["instrumentId"],"openTimeUnix":at,"open":r.open,"high":r.high,
                        "low":r.low,"close":r.close,"volume":r.volume,"quoteTurnover":"2.00"})).collect();
                Json(json!({"candles":candles,"nextCursorUnix":null}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, market).await.unwrap() });
        let claim = async |id: &str, params: &Value| {
            sqlx::query("insert into replay_runs
                (name,exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status)
                values ('fixture','test','linear','ABC',to_timestamp(660),to_timestamp(12960),$1,'1',$2,'queued')")
                .bind(id).bind(params).execute(&pool).await.unwrap();
            setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap()
        };
        let config = crate::config::OptimizationConfig::default();
        let snapshot_limit = config.max_snapshot_bytes.min(config.max_working_bytes);
        let output_limit = config.max_working_bytes / 16;
        let old_peak = snapshot_limit + output_limit * 16 + (6 << 20) + 205 * 128;
        let mut peaks = std::collections::HashMap::new();
        for (case, (id, params, expected)) in [
            ("cancel", directional_expected::<false>()), ("long", directional_expected::<true>()),
            ("clear", directional_expected::<false>()), ("short", directional_expected::<false>()),
        ] {
            let run = claim(id, &params).await;
            let cancel = CancellationToken::new();
            let work = ExactSnapshot::acquire_and_execute_triangle_replay(&pool, "admin", &run, &url,
                "fixture", &budget, snapshot_limit, config.max_setups_per_candidate, output_limit, Default::default(), &cancel);
            tokio::pin!(work);
            let resume = tokio::select! {
                page = reading.recv() => page.unwrap(),
                result = &mut work => panic!("expected pending market read: {result:?}"),
                _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("market read timed out"),
            };
            let peak = budget.io_reservation();
            assert!((8 << 20..=12 << 20).contains(&peak));
            eprintln!("{id} default replay reservation before={old_peak} after={peak}");
            peaks.insert(id,peak);
            match case {
                "cancel" => { setups_db::admission::cancel_replay_run(&pool, run.id).await.unwrap(); }
                "clear" => { assert_eq!(setups_db::runs::cache_clear_all(&pool).await.unwrap(), 1); }
                _ => ()
            }
            if case != "cancel" { resume.send(()).unwrap(); }
            let outcome = tokio::time::timeout(Duration::from_secs(5), work).await.unwrap().unwrap();
            budget.assert_compute_released();
            let key = setups_db::module_replay_cache_key((id,"1"),("test","linear","ABC"),(660,12960),params);
            let (status, history, cached): (String,Option<Value>,Option<Value>) = sqlx::query_as(
                "select r.status,r.setups,c.setups from replay_runs r left join replay_cache c on c.cache_key=$2 where r.id=$1")
                .bind(run.id as i32).bind(key).fetch_one(&pool).await.unwrap();
            if case == "cancel" {
                assert_eq!(outcome, RunOutcome::Cancelled);
                assert_eq!((status,history,cached), ("cancelled".into(),None,None));
            } else {
                assert_eq!(outcome, RunOutcome::Completed);
                assert_eq!(status,"done");
                assert_eq!(history.as_ref(),Some(&expected));
                assert_eq!(cached.as_ref(), (case != "clear").then_some(&expected));
            }
        }
        let long = directional_expected::<true>();
        let short = directional_expected::<false>();
        let one = peaks[long.0];
        let other = peaks[short.0];
        for (mib, cancel_active, cancel_waiter) in [(32, false, false), (12, false, true), (12, true, false)] {
            tokio::time::timeout(Duration::from_secs(10), async {
                setups_db::runs::cache_clear_all(&pool).await.unwrap();
                let shared = crate::resources::ComputeBudget::new(0, 0, mib << 20);
                let a = claim(long.0, &long.1).await;
                let b = claim(short.0, &short.1).await;
                let baseline = requests.load(SeqCst);
                let start = async |run: &setups_db::ReplayRun| {
                    ExactSnapshot::acquire_and_execute_triangle_replay(&pool, "admin", run, &url,
                        "fixture", &shared, snapshot_limit, config.max_setups_per_candidate, output_limit,
                        Default::default(), &CancellationToken::new()).await.unwrap()
                };
                let first = start(&a);
                let second = start(&b);
                tokio::pin!(first, second);
                let release_a = tokio::select! {
                    page = reading.recv() => page.unwrap(),
                    result = &mut first => panic!("LONG ended before market read: {result:?}"),
                };
                assert_eq!(shared.io_reservation(), one);
                if mib == 32 {
                    let release_b = tokio::select! {
                        page = reading.recv() => page.unwrap(),
                        result = &mut first => panic!("LONG ended while blocked: {result:?}"),
                        result = &mut second => panic!("SHORT ended before market read: {result:?}"),
                    };
                    assert_eq!(shared.io_reservation(), one + other);
                    release_a.send(()).unwrap();
                    release_b.send(()).unwrap();
                    assert_eq!(tokio::join!(first, second), (RunOutcome::Completed, RunOutcome::Completed));
                } else {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(350)) => (),
                        _ = reading.recv() => panic!("SHORT bypassed the shared memory limit"),
                        result = &mut first => panic!("LONG ended while blocked: {result:?}"),
                        result = &mut second => panic!("SHORT did not wait: {result:?}"),
                    }
                    assert_eq!(requests.load(SeqCst), baseline + 1);
                    assert_eq!(shared.io_reservation(), one);
                    let cancelled = if cancel_active { a.id } else { b.id };
                    setups_db::admission::cancel_replay_run(&pool, cancelled).await.unwrap();
                    if cancel_active {
                        let (outcome, release_b) = tokio::join!(first, async {
                            tokio::select! {
                                page = reading.recv() => page.unwrap(),
                                result = &mut second => panic!("SHORT ended before handoff: {result:?}"),
                            }
                        });
                        assert_eq!(outcome, RunOutcome::Cancelled);
                        assert_eq!(shared.io_reservation(), other);
                        release_b.send(()).unwrap();
                        assert_eq!(second.await, RunOutcome::Completed);
                    } else {
                        tokio::select! {
                            result = &mut first => panic!("waiter cancellation interrupted LONG: {result:?}"),
                            result = &mut second => assert_eq!(result, RunOutcome::Cancelled),
                        }
                        assert_eq!(shared.io_reservation(), one);
                        release_a.send(()).unwrap();
                        assert_eq!(first.await, RunOutcome::Completed);
                    }
                }
                shared.assert_compute_released();
                assert_eq!(requests.load(SeqCst), baseline + 2 - usize::from(cancel_waiter));
                for (run, expected, cancelled) in [(&a, &long.2, cancel_active), (&b, &short.2, cancel_waiter)] {
                    let key = setups_db::module_replay_cache_key((&run.algorithm_id,"1"),("test","linear","ABC"),
                        (660,12960),run.params.clone());
                    let valid: bool = sqlx::query_scalar("select case when $3 then r.status='cancelled' and r.setups is null
                        and r.quality->>'unassessedMinutes'='205' and r.quality_source_run_id=r.id and c.cache_key is null
                        and not exists(select 1 from replay_quality_intervals where run_id=r.id)
                        and not exists(select 1 from replay_cache where quality_source_run_id=r.id)
                        else r.status='done' and not r.cache_hit and r.error is null and r.setups=$4 and c.setups=r.setups
                        and c.quality=r.quality and c.quality_source_run_id=r.id and r.quality_source_run_id=r.id end
                        from replay_runs r left join replay_cache c on c.cache_key=$2 where r.id=$1")
                        .bind(run.id as i32).bind(key).bind(cancelled).bind(expected).fetch_one(&pool).await.unwrap();
                    assert!(valid, "{mib} MiB {} cancelled={cancelled}",run.algorithm_id);
                }
            }).await.expect("concurrent directional market replay timed out");
        }
        setups_db::runs::cache_clear_all(&pool).await.unwrap();
        let limits = setups_db::admission::ReplayAdmissionLimits { max_work_minutes: 216, ..Default::default() };
        let state = Arc::new(crate::replay::ReplayState {
            pool: pool.clone(), auth: Arc::new(crate::SessionAuth::new(&["fixture".into()])),
            market_url: url.clone(), market_key: "fixture".into(), limits,
        });
        let history = crate::replay::replay_router(state.clone()).merge(crate::batches::batches_router(state));
        let http = async |path: &str, auth: bool| {
            let mut req = if path.ends_with("/cancel") { Request::post(path) } else { Request::get(path) };
            if auth { req = req.header("x-api-key", "fixture"); }
            let response = history.clone().oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(), if auth { 200 } else { 401 }, "{path}");
            serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap()
        };
        let aggregate = async |parent: i64, active: usize, done: usize, cancelled: usize| {
            let list = http("/v1/replay-runs",true).await;
            let mut rows = list["runs"].as_array().unwrap().iter()
                .filter(|r| r["isBatch"] == true && r["id"] == parent);
            let summary = rows.next().unwrap();
            assert!(rows.next().is_none());
            let page = http(&format!("/v1/replay-batches/{parent}"),true).await;
            assert_eq!(&page["run"],summary);
            let status = if active > 0 { "running" } else if cancelled > 0 { "partial" } else { "done" };
            assert_eq!(summary["status"],status);
            eprintln!("history batch={parent} list/detail={status} done={done} active={active} cancelled={cancelled} total={}",page["total"]);
            assert_eq!(summary["instrumentCount"],active+done+cancelled);
            assert_eq!(summary["activeInstruments"],active);
            assert_eq!(summary["doneInstruments"],done);
            assert_eq!(summary["cancelledInstruments"],cancelled);
            assert_eq!(summary["failedInstruments"],0);
            assert_eq!(summary["setupCount"],done);
            assert_eq!(page["total"],done);
            assert_eq!(page["setups"].as_array().unwrap().len(),done);
            page
        };
        let executor = crate::replay::directional_replay_executor(&config, limits);
        let jobs = setups_worker::start_replay_jobs_with_routes(pool.clone(), url.clone(), "fixture".into(),
            1, Duration::from_millis(20), None, Some(executor.clone())).await.unwrap();
        let enqueue = async |id: &str, version: &str, params: &Value, hit: bool, batch: Option<i32>| {
            sqlx::query_scalar::<_,i32>("insert into replay_runs
                (exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status,cache_hit,batch_id)
                values ('test','linear','ABC',to_timestamp(660),to_timestamp(12960),$1,$2,$3,'queued',$4,$5) returning id")
                .bind(id).bind(version).bind(params).bind(hit).bind(batch).fetch_one(&pool).await.unwrap()
        };
        let terminal = async |id: i32| {
            loop {
                let status: String = sqlx::query_scalar("select status from replay_runs where id=$1")
                    .bind(id).fetch_one(&pool).await.unwrap();
                if matches!(status.as_str(), "done" | "cancelled" | "failed") { break status; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), async {
            let before = requests.load(SeqCst);
            let batch: i32 = sqlx::query_scalar("insert into replay_batches(exchange_code,category,algorithm_id,
                algorithm_version,params,from_ts,to_ts,instrument_count) values('test','linear',$1,'1',$2,
                to_timestamp(660),to_timestamp(12960),1) returning id")
                .bind(long.0).bind(&long.1).fetch_one(&pool).await.unwrap();
            let unsupported = enqueue(long.0,"1",&long.1,false,Some(batch)).await;
            let version = enqueue(short.0,"2",&short.1,false,None).await;
            assert_eq!(terminal(unsupported).await,"failed");
            assert_eq!(terminal(version).await,"failed");
            assert_eq!(requests.load(SeqCst), before);
            for (id, params, expected) in [&long, &short] {
                let miss = enqueue(id,"1",params,false,None).await;
                reading.recv().await.unwrap().send(()).unwrap();
                assert_eq!(terminal(miss).await,"done");
                let after = requests.load(SeqCst);
                for hint in [true,false] {
                    let hit = enqueue(id,"1",params,hint,None).await;
                    assert_eq!(terminal(hit).await,"done");
                    let row: (Value,i32) = sqlx::query_as("select h.setups,h.quality_source_run_id from replay_runs h
                        join replay_runs m on h.quality_source_run_id=m.id where h.id=$1 and h.cache_hit and not m.cache_hit
                        and h.quality=m.quality and h.setups=m.setups and h.quality_computed_at is not null
                        and h.warmup_minutes=m.warmup_minutes and h.processed_minutes=m.processed_minutes")
                        .bind(hit).fetch_one(&pool).await.unwrap();
                    assert_eq!(row,(expected.clone(),miss));
                    assert_eq!(requests.load(SeqCst),after);
                }
            }
            assert_eq!(requests.load(SeqCst),before+2);
        }).await.expect("directional worker queue timed out");
        tokio::time::timeout(Duration::from_secs(30), async {
            for (identity,(id,params,expected)) in [(DirectionalTrianglesParams::<true>::IDENTITY,&long),
                (DirectionalTrianglesParams::<false>::IDENTITY,&short)] {
                let before = requests.load(SeqCst);
                for change in ["owner_id='other'", "origin='continuous'", "params='{}'", "from_ts=to_timestamp(720)",
                    "algorithm_id='triangles'", "algorithm_version='2'", "category='other'", "exchange_code='other'"] {
                    let parent: i32 = sqlx::query_scalar("insert into replay_batches(exchange_code,category,algorithm_id,
                        algorithm_version,params,from_ts,to_ts,instrument_count) values('test','linear',$1,'1',$2,
                        to_timestamp(660),to_timestamp(12960),2) returning id")
                        .bind(id).bind(params).fetch_one(&pool).await.unwrap();
                    sqlx::query(&format!("update replay_batches set {change} where id=$1"))
                        .bind(parent).execute(&pool).await.unwrap();
                    let rejected = enqueue(id,"1",params,true,Some(parent)).await;
                    assert_eq!(terminal(rejected).await,"failed","{change}");
                    assert!(sqlx::query_scalar::<_,bool>("select setups is null and error like '%invalid directional replay parent%'
                        from replay_runs where id=$1").bind(rejected).fetch_one(&pool).await.unwrap());
                }
                assert_eq!(requests.load(SeqCst),before);
                for cancel in [true,false] {
                    let mut instruments = vec!["ABC","DEF"];
                    if cancel { instruments.push("WAIT"); }
                    let targets: Vec<_> = instruments.iter().map(|symbol| setups_db::admission::AdmissionInstrument {
                        exchange:"test".into(),category:"linear".into(),symbol:symbol.to_string(),
                    }).collect();
                    use setups_db::admission::DirectionalInput::{Cached, Ready};
                    let starts = [Cached,Ready(0),Ready(0)];
                    let runs = setups_db::admission::reserve_directional_replay(&pool,identity,&targets,(660,12960),params,
                        &starts[..targets.len()],&Default::default()).await.unwrap().unwrap();
                    let parent = runs[0].batch_id.unwrap();
                    let hit = runs[0].id as i32;
                    let miss = runs[1].id as i32;
                    assert_eq!(terminal(hit).await,"done");
                    let resume = reading.recv().await.unwrap();
                    let cancel_path = format!("/v1/replay-batches/{parent}/cancel");
                    http("/v1/replay-runs",false).await;
                    http(&format!("/v1/replay-batches/{parent}"),false).await;
                    http(&cancel_path,false).await;
                    let pending = aggregate(parent,runs.len()-1,1,0).await;
                    assert_eq!(pending["run"]["algorithmId"],*id);
                    assert_eq!(pending["run"]["params"],*params);
                    assert_eq!(pending["setups"][0]["symbol"],"ABC");
                    assert_eq!(pending["setups"][0]["details"],expected[0]["details"]);
                    let hit_path = format!("/v1/replay-runs/{hit}");
                    let completed = http(&hit_path,true).await;
                    assert_eq!(completed["setups"],pending["setups"]);
                    assert_eq!(completed["run"]["quality"]["evaluatedMinutes"],21);
                    assert_eq!(completed["run"]["quality"]["skippedMinutes"],184);
                    assert_eq!(completed["run"]["quality"]["unassessedMinutes"],0);
                    if cancel {
                        assert_eq!(http(&cancel_path,true).await,json!({"cancelled":1,"cancelRequested":1}));
                        drop(resume);
                        assert_eq!(terminal(miss).await,"cancelled");
                        let page = aggregate(parent,0,1,2).await;
                        assert_eq!(setups_db::runs::get_replay_batch(&pool,parent).await.unwrap().unwrap().status,"done");
                        assert_eq!(page["setups"],pending["setups"]);
                        for child in &runs[1..] {
                            let detail = http(&format!("/v1/replay-runs/{}",child.id),true).await;
                            assert_eq!(detail["total"],0);
                            assert_eq!(detail["setups"],json!([]));
                            let run = &detail["run"];
                            assert_eq!(run["status"],"cancelled");
                            assert_eq!(run["qualitySourceRunId"],child.id);
                            let q = &run["quality"];
                            assert_eq!(q["assessedThroughUnix"],660);
                            assert_eq!(q["requestedMinutes"],205);
                            assert_eq!(q["unassessedMinutes"],205);
                            assert_eq!(q["evaluatedMinutes"],0);
                            assert_eq!(q["skippedMinutes"],0);
                            assert_eq!(q["reasonCounts"]["missing_candle"],0);
                        }
                        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from replay_runs r where batch_id=$1
                            and status='cancelled' and setups is null and quality_source_run_id=id and processed_minutes=0
                            and quality->>'assessedThroughUnix'='660' and quality->>'unassessedMinutes'='205'
                            and not exists(select 1 from replay_cache c where c.quality_source_run_id=r.id)")
                            .bind(parent as i32).fetch_one(&pool).await.unwrap(),2);
                    } else {
                        resume.send(()).unwrap();
                        assert_eq!(terminal(miss).await,"done");
                        let page = aggregate(parent,0,2,0).await;
                        assert_eq!(page["setups"][0],pending["setups"][0]);
                        let calculated = http(&format!("/v1/replay-runs/{miss}"),true).await;
                        assert_eq!(calculated["run"]["quality"],completed["run"]["quality"]);
                        assert_eq!(page["setups"][1],calculated["setups"][0]);
                        assert_eq!(page["setups"][1]["symbol"],"DEF");
                        assert!(sqlx::query_scalar::<_,bool>("select r.setups=$2 and not r.cache_hit and r.quality=c.quality
                            and r.setups=c.setups and r.symbol=c.symbol and c.symbol='DEF' and r.quality->>'unassessedMinutes'='0'
                            from replay_runs r join replay_cache c on c.quality_source_run_id=r.id where r.id=$1")
                            .bind(miss).bind(expected).fetch_one(&pool).await.unwrap());
                        sqlx::query("delete from replay_cache where quality_source_run_id=$1").bind(miss).execute(&pool).await.unwrap();
                    }
                    assert_eq!(http(&hit_path,true).await,completed);
                    assert!(sqlx::query_scalar::<_,bool>("select status='done' and cache_hit and setups=$2
                        and quality->>'unassessedMinutes'='0' from replay_runs where id=$1")
                        .bind(hit).bind(expected).fetch_one(&pool).await.unwrap());
                    eprintln!("{id} batch={parent} hit={hit} miss={miss} cancel={cancel} completed hit preserved");
                }
                assert_eq!(requests.load(SeqCst),before+2);
            }
        }).await.expect("directional batch queue timed out");
        jobs.stop().await;
        for allowed in [true, false] {
            let policy = setups_db::admission::ReplayAdmissionLimits {
                max_work_minutes: if allowed { 216 } else { 215 }, ..limits
            };
            let jobs = setups_worker::start_replay_jobs_with_routes(pool.clone(), url.clone(), "fixture".into(),
                1, Duration::from_millis(20), None, Some(crate::replay::directional_replay_executor(&config, policy))).await.unwrap();
            tokio::time::timeout(Duration::from_secs(15), async {
                // Keep the worker behind the queue lock until both promised entries have vanished.
                let gate = setups_db::admission::begin_replay_readmission(&pool).await.unwrap();
                let mut retries = Vec::new();
                for (id, params, expected) in [&long, &short] {
                    let key = setups_db::module_replay_cache_key((id,"1"),("test","linear","ABC"),(660,12960),params.clone());
                    assert_eq!(setups_db::runs::preflight_cache_metadata(&pool,&[key.clone()]).await.unwrap().len(),1);
                    let retry = enqueue(id,"1",params,true,None).await;
                    retries.push((retry,key,expected));
                }
                let before = requests.load(SeqCst);
                assert_eq!(setups_db::runs::cache_clear_all(&pool).await.unwrap(),2);
                gate.commit().await.unwrap();
                for (retry,key,expected) in retries {
                    if allowed {
                        let resume = reading.recv().await.unwrap();
                        assert!(sqlx::query_scalar::<_,bool>("select status='running' and not cache_hit from replay_runs where id=$1")
                            .bind(retry).fetch_one(&pool).await.unwrap());
                        resume.send(()).unwrap();
                        assert_eq!(terminal(retry).await,"done");
                        let saved: Value = sqlx::query_scalar("select r.setups from replay_runs r join replay_cache c
                            on c.cache_key=$2 and c.quality_source_run_id=r.id where r.id=$1 and not r.cache_hit
                            and r.quality_source_run_id=r.id and r.quality=c.quality and r.setups=c.setups")
                            .bind(retry).bind(&key).fetch_one(&pool).await.unwrap();
                        assert_eq!(&saved,expected);
                    } else {
                        assert_eq!(terminal(retry).await,"failed");
                        let error: String = sqlx::query_scalar("select error from replay_runs where id=$1 and cache_hit
                            and setups is null and quality->>'unassessedMinutes'='205' and not exists(select 1 from replay_cache where cache_key=$2)")
                            .bind(retry).bind(&key).fetch_one(&pool).await.unwrap();
                        assert!(error.contains("requested 216, limit 215"),"{error}");
                    }
                }
                assert_eq!(requests.load(SeqCst),before+if allowed { 2 } else { 0 });
            }).await.expect("directional readmission timed out");
            jobs.stop().await;
        }
        let before = requests.load(SeqCst);
        enqueue(long.0,"1",&long.1,true,None).await;
        let run = setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap();
        let cancel = CancellationToken::new();
        let route = async |run: &setups_db::ReplayRun, owner: &str| ExactSnapshot::acquire_and_execute_triangle_replay(
            &pool, owner, run, &url, "fixture", &budget, 1 << 20, 1, 65536, limits, &cancel).await;
        assert!(route(&run,"other").await.is_err());
        let mut stale = run.clone();
        stale.from_ts += chrono::Duration::minutes(1);
        assert!(route(&stale,"admin").await.is_err());
        setups_db::admission::cancel_replay_run(&pool,run.id).await.unwrap();
        assert_eq!(route(&run,"admin").await.unwrap(),RunOutcome::Cancelled);
        assert!(sqlx::query_scalar::<_,bool>("select status='cancelled' and setups is null and quality->>'unassessedMinutes'='205'
            from replay_runs where id=$1").bind(run.id as i32).fetch_one(&pool).await.unwrap());
        assert_eq!(requests.load(SeqCst),before);
        setups_db::runs::cache_clear_all(&pool).await.unwrap();
        for (id, params, _) in [&long,&short] {
            let tiny = crate::resources::ComputeBudget::new(0,0,peaks[id]-1);
            let rejected = claim(id,params).await;
            let err = ExactSnapshot::acquire_and_execute_triangle_replay(&pool,"admin",&rejected,&url,"fixture",
                &tiny,snapshot_limit,config.max_setups_per_candidate,output_limit,limits,&cancel).await.unwrap_err();
            assert!(err.to_string().contains(&format!("requires {} bytes",peaks[id])));
            tiny.assert_compute_released();
            assert_eq!(requests.load(SeqCst),before);
        }
        server.abort();
        let _ = server.await;
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_directional_test on private native-http-admission Unix socket"]
    async fn triangle_directional_pg_claimed_snapshot() {
        use crate::optimization::native_http_admission_tests::isolated_pool;
        use setups_worker::{TriangleRun, RunOutcome, ReplayQualityTracker};
        use serde_json::Value;
        let pool = isolated_pool("triangle_directional_test").await;
        let budget = crate::resources::ComputeBudget::new(0, 0, 32 << 20);
        let catalog = catalog();
        let cancel = CancellationToken::new();
        let claim = async |id: &str, params: &Value| {
            sqlx::query("insert into replay_runs
                (name,exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status)
                values ('fixture','test','linear','ABC',to_timestamp(660),to_timestamp(12960),$1,'1',$2,'queued')")
                .bind(id).bind(params).execute(&pool).await.unwrap();
            setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap()
        };
        let long = directional_expected::<true>();
        let short = directional_expected::<false>();
        let execute = async |run: &setups_db::ReplayRun, snapshot: ExactSnapshot, count: usize| {
            let bound = TriangleRun::begin_directional(&pool, run, "admin").await.unwrap();
            let result = snapshot.execute_directional_triangle_replay(&pool, bound, &catalog, &budget, count, 65536, &cancel).await;
            budget.assert_compute_released();
            result
        };
        for case in ["cutoff", "instrument", "limit", "opposite", "legacy", "cancel"] {
            let run = claim(long.0, &long.1).await;
            let mut snapshot = directional_replay_fixture().0;
            match case {
                "cutoff" => snapshot.cutoff += 60,
                "instrument" => snapshot.instrument_id += 1,
                "cancel" => { setups_db::admission::cancel_replay_run(&pool, run.id).await.unwrap(); }
                _ => ()
            }
            let result = if matches!(case, "opposite" | "legacy") {
                let bound = TriangleRun::begin_directional(&pool, &run, "admin").await.unwrap();
                let mut tracker = ReplayQualityTracker::new(660, 12960, 11);
                tracker.finish();
                let mut forged = long.2[0].clone();
                if case == "opposite" { forged["details"]["direction"] = json!("short"); }
                else { forged["algorithmId"] = json!("triangles"); }
                bound.finish(&pool, Ok(Some((vec![forged],tracker))), || false).await
            } else { execute(&run, snapshot, usize::from(case != "limit")).await };
            let status = if case == "cancel" {
                assert_eq!(result.unwrap(), RunOutcome::Cancelled); "cancelled"
            } else { assert!(result.is_err(), "{case}"); "failed" };
            let actual: String = sqlx::query_scalar("select status from replay_runs where id=$1 and setups is null
                and quality_source_run_id=id and not exists(select 1 from replay_cache)")
                .bind(run.id as i32).fetch_one(&pool).await.unwrap();
            assert_eq!(actual, status);
        }
        use axum::{body::{Body,to_bytes},http::Request};
        use tower::ServiceExt;
        let app = crate::replay::replay_router(std::sync::Arc::new(crate::replay::ReplayState {
            pool:pool.clone(),auth:std::sync::Arc::new(crate::SessionAuth::new(&["fixture".into()])),
            market_url:String::new(),market_key:String::new(),limits:Default::default(),
        }));
        let http = async |id:i64, suffix:&str| {
            let request = Request::builder().method(if suffix=="/cancel" {"POST"} else {"GET"})
                .uri(format!("/v1/replay-runs/{id}{suffix}")).header("x-api-key","fixture").body(Body::empty()).unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(),200);
            serde_json::from_slice::<Value>(&to_bytes(response.into_body(),65536).await.unwrap()).unwrap()
        };
        for (id,params,_) in [&long,&short] {
            for case in ["queued","running","mid","failure"] {
                let run = if case=="queued" {
                    let identity = if *id==long.0 { DirectionalTrianglesParams::<true>::IDENTITY }
                        else { DirectionalTrianglesParams::<false>::IDENTITY };
                    setups_db::admission::reserve_directional_replay(&pool,identity,&[setups_db::admission::AdmissionInstrument {
                        exchange:"test".into(),category:"linear".into(),symbol:"ABC".into(),
                    }],(660,12960),params,&[setups_db::admission::DirectionalInput::Ready(0)],&Default::default()).await.unwrap().unwrap().pop().unwrap()
                } else { claim(id,params).await };
                if case=="queued" {
                    http(run.id,"/cancel").await;
                } else if case=="running" {
                    http(run.id,"/cancel").await;
                    assert_eq!(execute(&run,directional_replay_fixture().0,1).await.unwrap(),RunOutcome::Cancelled);
                } else if case=="failure" {
                    assert!(execute(&run,directional_replay_fixture().0,0).await.is_err());
                } else {
                    let bound = TriangleRun::begin_directional(&pool,&run,"admin").await.unwrap();
                    let snapshot = directional_replay_fixture().0;
                    let mut memory = budget.reserve_replay(12<<20).await.unwrap();
                    memory.trim_replay(snapshot.retained_bytes() as u64,8<<20);
                    let side = if *id==long.0 { setups_analytics::TradeDirection::Long } else { setups_analytics::TradeDirection::Short };
                    let parsed = ExactSnapshot::directional_params((id,"1",side),params).unwrap();
                    let (tx,mut rx) = tokio::sync::mpsc::channel(1);
                    let task = snapshot.execute_triangle_replay(&pool,bound,parsed,660,memory,1,65536,&cancel,
                        Some(Box::new(move |at,token| if at==1020 {
                            tx.blocking_send(()).unwrap();
                            tokio::runtime::Handle::current().block_on(tokio::time::timeout(std::time::Duration::from_secs(5),token.cancelled())).unwrap();
                        })));
                    let (out,_) = tokio::join!(task,async { rx.recv().await.unwrap(); http(run.id,"/cancel").await });
                    assert_eq!(out.unwrap(),RunOutcome::Cancelled);
                }
                budget.assert_compute_released();
                let page = http(run.id,"").await;
                let q = &page["run"]["quality"];
                let intervals = http(run.id,"/quality-intervals").await;
                assert_eq!(page["run"]["status"],if case=="failure" {"failed"} else {"cancelled"});
                assert_eq!(q["state"],"in_progress");
                assert_eq!(q["requestedMinutes"],205);
                assert_eq!(intervals["available"],true);
                let (through,evaluated,missing) = match case {
                    "mid" => (1080,5,2),
                    "failure" if *id==long.0 => (720,1,0),
                    "failure" => (12720,17,184),
                    _ => (660,0,0),
                };
                assert_eq!(q["assessedThroughUnix"],through,"{case}: {q}");
                assert_eq!(q["evaluatedMinutes"],evaluated);
                assert_eq!(q["reasonCounts"]["missing_candle"],missing);
                assert_eq!(q["unassessedMinutes"],205-evaluated-missing);
                let ranges = intervals["intervals"].as_array().unwrap();
                assert_eq!(ranges.last().map(|r| r["toUnix"].as_i64().unwrap()).unwrap_or(660),through);
                if case=="mid" {
                    assert_eq!(ranges,&vec![json!({"fromUnix":660,"toUnix":960,"reason":"evaluated"}),
                        json!({"fromUnix":960,"toUnix":1080,"reason":"missing_candle"})]);
                }
                assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from replay_cache").fetch_one(&pool).await.unwrap(),0);
                eprintln!("{id} {case} through={through} evaluated={evaluated} missing={missing}");
            }
        }
        let mut results = Vec::new();
        for (id, params, setups) in [long, short] {
            let run = claim(id, &params).await;
            assert!(TriangleRun::begin(&pool, &run, "admin").await.is_err());
            let foreign = TriangleRun::begin_directional(&pool, &run, "other").await.unwrap();
            assert!(foreign.cancellation_requested(&pool).await.is_err());
            let mut wrong = run.clone();
            wrong.algorithm_version = "2".into();
            assert!(TriangleRun::begin_directional(&pool, &wrong, "admin").await.is_err());
            wrong = run.clone();
            wrong.params["timeframes"] = json!(["1m","2m"]);
            assert!(execute(&wrong, directional_replay_fixture().0, 1).await.is_err());
            wrong = run.clone();
            wrong.from_ts += chrono::Duration::minutes(1);
            assert!(execute(&wrong, directional_replay_fixture().0, 1).await.is_err());
            assert_eq!(execute(&run, directional_replay_fixture().0, 1).await.unwrap(), RunOutcome::Completed);
            results.push((run, setups));
        }
        for (run, expected) in results {
            let key = setups_db::module_replay_cache_key((&run.algorithm_id,"1"),("test","linear","ABC"),(660,12960),run.params.clone());
            let (history,cached,quality): (Value,Value,Value) = sqlx::query_as("select r.setups,c.setups,r.quality
                from replay_runs r join replay_cache c on c.quality_source_run_id=r.id where r.id=$1 and c.cache_key=$2
                and r.status='done' and not r.cache_hit and r.error is null and r.quality_source_run_id=r.id
                and r.quality=c.quality and r.algorithm_id=c.algorithm_id and r.algorithm_version=c.algorithm_version
                and r.params=c.params and r.from_ts=c.from_ts and r.to_ts=c.to_ts and r.warmup_minutes=11
                and r.processed_minutes=21 and c.warmup_minutes=11 and c.processed_minutes=21")
                .bind(run.id as i32).bind(key).fetch_one(&pool).await.unwrap();
            assert_eq!(history, expected);
            assert_eq!(cached, expected);
            assert_eq!(quality["requestedMinutes"], 205);
            eprintln!("{} run={} open={} price={} quality={quality}",run.algorithm_id,run.id,history[0]["openTimeUnix"],history[0]["closePrice"]);
        }
        budget.assert_compute_released();
        pool.close().await;
    }

    fn geometry_expected<const B: bool>() -> (&'static str, serde_json::Value, serde_json::Value) {
            let snapshot = directional_replay_fixture().0;
            let id = GeometryTrianglesParams::<B>::IDENTITY.algorithm_id;
            let params: GeometryTrianglesParams<B> = serde_json::from_value(json!({
                "signalMode":"recognition","timeframes":["1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20,
                "multiScale":true,"useWicks":true,"minAmplitudePct":60,"minWaveTransitions":2,"minQuality":1
            })).unwrap();
            let mut detector = setups_detector::triangles::GeometryDetector::new(&params,snapshot.canonical_start).unwrap();
            let signals: Vec<_> = snapshot.minutes().flat_map(|(at,row)| detector.step(at,row.map(Into::into)).unwrap()).collect();
            assert_eq!(signals.len(),1);
            let s = &signals[0];
            (id,json!(params),json!([{"algorithmId":id,"algorithmVersion":"2","params":params,
                "openTimeUnix":s.open_time_unix,"closeTimeUnix":s.close_time_unix,"closePrice":s.close_price.to_string(),
                "details":{"direction":s.direction,"signalMode":s.signal_mode,"figure":s.figure,"quality":s.quality.unwrap()}}]))
        }

    #[tokio::test]
    #[ignore = "requires fresh triangle_cache_test on private native-http-admission Unix socket"]
    async fn triangle_directional_pg_cache_parity() {
        use setups_worker::{RunOutcome, TriangleRoute, TriangleRun};
        let pool = crate::optimization::native_http_admission_tests::isolated_pool("triangle_cache_test").await;
        let budget = crate::resources::ComputeBudget::new(0,0,32 << 20);
        let sides = [directional_expected::<true>(),directional_expected::<false>(),geometry_expected::<true>(),geometry_expected::<false>()];
        let mut baseline = [None,None,None,None];
        let mut sources = [0;4];
        let running = async |index:usize| {
                let (id,params,_) = &sides[index];
                let version = if index < 2 { "1" } else { "2" };
                // Bind only our own fixture row. No queue consumer, market service or cache hint.
                let row: i32 = sqlx::query_scalar("insert into replay_runs
                    (exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status,cache_hit)
                    values ('test','linear','ABC',to_timestamp(660),to_timestamp(12960),$1,$3,$2,'running',false) returning id")
                    .bind(id).bind(params).bind(version).fetch_one(&pool).await.unwrap();
                setups_db::ReplayRun {
                    id: row.into(), batch_id: None, exchange_code: "test".into(), category: "linear".into(), symbol: "ABC".into(),
                    from_ts: chrono::DateTime::from_timestamp(660,0).unwrap(), to_ts: chrono::DateTime::from_timestamp(12960,0).unwrap(),
                    algorithm_id: (*id).into(), algorithm_version: version.into(), params: params.clone(), status: "running".into(), cache_hit: false,
                }
        };
        for order in [[0,1,2,3],[3,2,1,0]] {
            // A concurrent miss must not overwrite a later publication when cancelled.
            let pending = running(order[0]).await;
            let TriangleRoute::Miss(claim) = TriangleRun::route_directional(&pool,&pending,"admin",&Default::default(),||false)
                .await.unwrap() else { panic!("expected cold cache") };
            let mut claim = Some(claim);
            for (index,hit) in order.map(|i|(i,false)).into_iter().chain((0..4).cycle().take(8).map(|i|(i,true))) {
                if hit && let Some(claim) = claim.take() {
                    cancel_directional_miss(&pool,&budget,claim).await;
                }
                let (id,_,expected) = &sides[index];
                let run = running(index).await;
                let row = run.id as i32;
                match TriangleRun::route_directional(&pool,&run,"admin",&Default::default(),||false).await.unwrap() {
                    TriangleRoute::Miss(claim) => {
                        assert!(!hit,"unexpected miss: {id}");
                        let result = directional_replay_fixture().0.execute_directional_triangle_replay(
                            &pool,claim,&catalog(),&budget,1,65536,&CancellationToken::new()).await.unwrap();
                        assert_eq!(result,RunOutcome::Completed);
                        sources[index] = row;
                    }
                    TriangleRoute::Finished(outcome) => {
                        assert!(hit,"unexpected hit: {id}");
                        assert_eq!(outcome,RunOutcome::Completed);
                    }
                }
                budget.assert_compute_released();
                let (actual,source,setups,quality): (bool,i32,serde_json::Value,serde_json::Value) = sqlx::query_as(
                    "select r.cache_hit,r.quality_source_run_id,r.setups,r.quality from replay_runs r
                     join replay_cache c on c.quality_source_run_id=r.quality_source_run_id
                     where r.id=$1 and r.status='done' and r.error is null and r.algorithm_id=c.algorithm_id
                     and r.algorithm_version=c.algorithm_version and r.params=c.params and r.setups=c.setups
                     and r.quality=c.quality and r.warmup_minutes=11 and r.processed_minutes=21")
                    .bind(row).fetch_one(&pool).await.unwrap();
                assert_eq!((actual,source),(hit,sources[index]));
                assert_eq!(&setups,expected); // Independent uncached detector over the same minutes.
                assert_eq!(baseline[index].get_or_insert_with(||quality.clone()),&quality);
                eprintln!("{id} run={row} hit={actual} source={source} open={}",setups[0]["openTimeUnix"]);
            }
            assert_eq!(setups_db::runs::cache_clear_all(&pool).await.unwrap(),4);
        }
        pool.close().await;
    }

    async fn cancel_directional_miss(pool:&sqlx::PgPool,budget:&std::sync::Arc<crate::resources::ComputeBudget>,
        claim:setups_worker::TriangleRun<'_>) {
        use axum::{body::Body,http::Request};
        use tower::ServiceExt;
        use std::{sync::Arc,time::Duration};
        let published = async || sqlx::query_scalar::<_,serde_json::Value>("select jsonb_build_array(to_jsonb(c),to_jsonb(r))
            from replay_cache c join replay_runs r on r.id=c.quality_source_run_id where r.status='done' order by c.algorithm_id,c.algorithm_version")
            .fetch_all(pool).await.unwrap();
        let before = published().await;
        assert_eq!(before.len(),4);
        let run = claim.binding();
        let id = run.id as i32;
        let side = if run.algorithm_id == DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id {
            setups_analytics::TradeDirection::Long
        } else { setups_analytics::TradeDirection::Short };
        let params = ExactSnapshot::directional_params((&run.algorithm_id,&run.algorithm_version,side),&run.params).unwrap();
        let snapshot = directional_replay_fixture().0;
        let mut memory = budget.reserve_replay(12<<20).await.unwrap();
        memory.trim_replay(snapshot.retained_bytes() as u64,8<<20);
        let app = crate::replay::replay_router(Arc::new(crate::replay::ReplayState {
            pool:pool.clone(),auth:Arc::new(crate::SessionAuth::new(&["fixture".into()])),
            market_url:String::new(),market_key:String::new(),limits:Default::default(),
        }));
        let (tx,mut rx) = tokio::sync::mpsc::channel(1);
        let cancel = CancellationToken::new();
        let work = snapshot.execute_triangle_replay(pool,claim,params,660,memory,1,65536,&cancel,
            Some(Box::new(move |at,token| if at==1020 {
                tx.blocking_send(()).unwrap();
                tokio::runtime::Handle::current().block_on(tokio::time::timeout(Duration::from_secs(5),token.cancelled())).unwrap();
            })));
        let (result,()) = tokio::join!(work,async {
            rx.recv().await.unwrap();
            let request = Request::post(format!("/v1/replay-runs/{id}/cancel")).header("x-api-key","fixture").body(Body::empty()).unwrap();
            assert_eq!(app.oneshot(request).await.unwrap().status(),200);
        });
        assert_eq!(result.unwrap(),setups_worker::RunOutcome::Cancelled);
        assert!(!cancel.is_cancelled());
        budget.assert_compute_released();
        let quality = sqlx::query_scalar::<_,serde_json::Value>("select quality from replay_runs where id=$1 and status='cancelled'
            and not cache_hit and quality_source_run_id=id and not exists(select 1 from replay_cache where quality_source_run_id=$1)")
            .bind(id).fetch_one(pool).await.unwrap();
        assert_eq!(quality["state"],"in_progress");
        assert_eq!(quality["assessedThroughUnix"],1080);
        assert_eq!(quality["evaluatedMinutes"],5);
        assert_eq!(quality["reasonCounts"]["missing_candle"],2);
        assert_eq!(quality["unassessedMinutes"],198);
        assert_eq!(published().await,before);
        eprintln!("{side:?} cancelled={id} evaluated=5 missing=2 unassessed=198 unchanged_sources=4");
    }

    #[test]
    fn triangle_replay_setups_open_bounds_limits_and_cancel() {
        let (snapshot, params) = replay_fixture();
        let run = |opens, count, bytes| snapshot.triangle_replay_setups(&params, opens, count, bytes, || false);
        let all = run(660..12720, 2, 65536).unwrap().unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0]["openTimeUnix"], 660);
        assert_eq!(all[1]["openTimeUnix"], 12660);
        assert_eq!(run(720..12660, 2, 65536).unwrap().unwrap(), vec![] as Vec<serde_json::Value>);
        let bytes = serde_json::to_vec(&all).unwrap().len();
        assert_eq!(run(660..12720, 2, bytes).unwrap().unwrap(), all);
        assert!(matches!(run(660..12720, 1, bytes), Err(StudyError::ResourceLimit { requested: 2, .. })));
        assert!(matches!(run(660..12720, 2, bytes - 1), Err(StudyError::ResourceLimit { requested, .. }) if requested == bytes));
        let mut checks = 0;
        let cancelled = snapshot.triangle_replay_setups(&params, 660..12720, 2, bytes, || {
            checks += 1;
            checks > 100
        });
        assert!(cancelled.unwrap().is_none());
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_replay_test on private native-http-admission Unix socket"]
    async fn triangle_replay_pg_http_history() {
        use crate::optimization::native_http_admission_tests::isolated_pool;
        use crate::replay::{ReplayState, replay_router};
        use axum::{body::{Body, to_bytes}, http::Request};
        use std::sync::Arc;
        use tower::ServiceExt;

        let (snapshot, params) = replay_fixture();
        let snapshot = Arc::new(snapshot);
        let mut detector = TriangleDetector::new(params.clone(), snapshot.canonical_start).unwrap();
        let expected: Vec<_> = snapshot.minutes().take_while(|(at, _)| *at < 12720)
            .flat_map(|(at, row)| detector.step(at, row.map(Into::into)).unwrap()).collect();
        assert_eq!(expected.len(), 2);
        let pool = isolated_pool("triangle_replay_test").await;
        let budget = crate::resources::ComputeBudget::new(0, 0, 32 << 20);
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let requests = Arc::new(AtomicUsize::new(0));
        let catalogs = requests.clone();
        let guards = Arc::new(AtomicUsize::new(0));
        let proofs = guards.clone();
        let mode = Arc::new(AtomicUsize::new(0));
        let proof_mode = mode.clone();
        let page_mode = mode.clone();
        let reading = Arc::new(tokio::sync::Notify::new());
        let notify = reading.clone();
        let resume = Arc::new(tokio::sync::Notify::new());
        let wait = resume.clone();
        let market = Router::new()
            .route("/v1/instruments", get(move || {
                catalogs.fetch_add(1, SeqCst);
                async { Json(catalog()) }
            }))
            .route("/v1/candles/tail-batch", post(move |Json(body): Json<serde_json::Value>| {
                let guard = &body["readGuards"][0];
                assert_eq!(guard["instrumentId"], 42);
                assert_eq!(guard["fromUnix"], 0);
                assert_eq!(guard["toUnix"], 12720);
                proofs.fetch_add(1, SeqCst);
                let verify = !guard["previous"].is_null();
                if verify { assert_eq!(guard["previous"]["revision"], "1"); }
                let epoch = if verify && proof_mode.load(SeqCst) == 1 { "changed" } else { "fixture" };
                async move { Json(json!({"checkedAt":"2026-12-15T00:00:00Z","instruments":[{
                    "instrumentId":42,"status":"known","earliestStoredOpenTimeUnix":0,
                    "readGuard":{"status":"valid","token":{"epoch":epoch,"revision":"1"}}}]})) }
            }))
            .route("/v1/candles", get(move |Query(q): Query<std::collections::HashMap<String,i64>>| async move {
                assert_eq!((q["instrumentId"], q["fromUnix"], q["toUnix"]), (42, 0, 12720));
                match page_mode.load(SeqCst) {
                    2 => return Err((axum::http::StatusCode::BAD_GATEWAY, "private upstream text")),
                    3 => { notify.notify_one(); wait.notified().await; }
                    _ => (),
                }
                let candles: Vec<_> = replay_fixture().0.rows.into_iter().filter(|(at,_)| *at < 12720)
                    .map(|(at,r)| json!({"instrumentId":42,"openTimeUnix":at,"open":r.open,"high":r.high,
                        "low":r.low,"close":r.close,"volume":r.volume,"quoteTurnover":"2.00"})).collect();
                Ok(Json(json!({"candles":candles,"nextCursorUnix":null})))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, market).await.unwrap() });
        let cancel = CancellationToken::new();
        let claim = || async {
            sqlx::query("insert into replay_runs
                (name,exchange_code,category,symbol,from_ts,to_ts,algorithm_id,algorithm_version,params,status)
                values ('fixture','test','linear','ABC',to_timestamp(660),to_timestamp(12720),'triangles','1',$1,'queued')")
                .bind(json!(params)).execute(&pool).await.unwrap();
            setups_db::claim_next_queued_run(&pool).await.unwrap().unwrap()
        };
        let execute = async |run: &setups_db::ReplayRun, owner: &str, count| ExactSnapshot::acquire_and_execute_triangle_replay(
            &pool, owner, run, &url, "fixture-secret", &budget, 1 << 20, count, 65536, Default::default(), &cancel).await;
        let mut rejected = claim().await;
        assert!(execute(&rejected, "other", 2).await.is_err());
        let mut wrong = rejected.clone();
        wrong.params["timeframes"] = json!(["1m", "2m"]);
        assert!(execute(&wrong, "admin", 2).await.is_err());
        rejected.symbol = "DEF".into();
        assert!(execute(&rejected, "admin", 2).await.is_err());
        rejected.symbol = "ABC".into();
        assert_eq!(requests.load(SeqCst), 0);
        for scenario in [1, 2, 3, 4] {
            let run = claim().await;
            mode.store(scenario.min(3), SeqCst);
            let token = CancellationToken::new();
            let work = ExactSnapshot::acquire_and_execute_triangle_replay(
                &pool, "admin", &run, &url, "fixture-secret", &budget, 1 << 20, 2, 65536, Default::default(), &token);
            tokio::pin!(work);
            if scenario >= 3 {
                tokio::select! {
                    _ = reading.notified() => (),
                    result = &mut work => panic!("expected pending acquisition, got {result:?}"),
                }
                assert!(budget.io_reservation() > 0);
                if scenario == 3 { token.cancel(); } else {
                    setups_db::admission::cancel_replay_run(&pool, run.id).await.unwrap();
                }
            }
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), work).await.unwrap();
            let status = if scenario >= 3 {
                resume.notify_waiters();
                assert_eq!(outcome.unwrap(), setups_worker::RunOutcome::Cancelled);
                "cancelled"
            } else {
                let error = outcome.unwrap_err().to_string();
                if scenario == 1 { assert!(error.contains("source_changed_or_unproven"), "{error}"); }
                assert!(!error.contains(&url) && !error.contains("fixture-secret") && !error.contains("private upstream"));
                "failed"
            };
            let actual: String = sqlx::query_scalar("select status from replay_runs where id=$1 and setups is null
                and quality is null and not exists(select 1 from replay_cache)")
                .bind(run.id as i32).fetch_one(&pool).await.unwrap();
            assert_eq!(actual, status);
            budget.assert_compute_released();
        }
        let fenced = claim().await;
        let pending = execute(&fenced, "admin", 2);
        tokio::pin!(pending);
        tokio::select! {
            _ = reading.notified() => (),
            result = &mut pending => panic!("expected pending acquisition, got {result:?}"),
        }
        setups_db::runs::cache_clear_all(&pool).await.unwrap();
        resume.notify_waiters();
        assert_eq!(pending.await.unwrap(), setups_worker::RunOutcome::Completed);
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from replay_cache").fetch_one(&pool).await.unwrap(), 0);
        mode.store(0, SeqCst);
        let held = budget.acquire_packet(1, 32 << 20, 0).await;
        let pending = execute(&rejected, "admin", 2);
        tokio::pin!(pending);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(50), &mut pending).await.is_err());
        setups_db::admission::cancel_replay_run(&pool, rejected.id).await.unwrap();
        assert_eq!(pending.await.unwrap(), setups_worker::RunOutcome::Cancelled);
        drop(held);
        budget.assert_compute_released();
        let oversized = claim().await;
        let impossible = ExactSnapshot::acquire_and_execute_triangle_replay(
            &pool, "admin", &oversized, &url, "fixture-secret", &budget, 1 << 20, 2, 32 << 20, Default::default(), &cancel);
        let error = tokio::time::timeout(std::time::Duration::from_secs(2), impossible).await.unwrap().unwrap_err();
        assert!(error.to_string().contains("limit 33554432"));
        budget.assert_compute_released();
        let limited = claim().await;
        assert!(execute(&limited, "admin", 1).await.is_err());
        budget.assert_compute_released();
        // Force cancellation at the last pre-commit check, after the cache upsert.
        let late = claim().await;
        let publication = setups_worker::TriangleRun::begin(&pool, &late, "admin").await.unwrap();
        let mut tracker = setups_detector::quality::ReplayQualityTracker::new(660, 12720, 11);
        tracker.finish();
        let checked = std::cell::Cell::new(false);
        let result = snapshot.triangle_replay_setups(&params, 660..12720, 2, 65536, || false).unwrap().unwrap();
        assert_eq!(publication.finish(&pool, Ok(Some((result, tracker))), || checked.replace(true)).await.unwrap(),
            setups_worker::RunOutcome::Cancelled);
        for (run, status) in [(&rejected, "cancelled"), (&late, "cancelled"), (&limited, "failed"), (&oversized, "failed")] {
            let actual: String = sqlx::query_scalar("select status from replay_runs where id=$1 and setups is null
                and quality is null and not exists(select 1 from replay_quality_intervals where run_id=$1)
                and not exists(select 1 from replay_cache)")
                .bind(run.id as i32).fetch_one(&pool).await.unwrap();
            assert_eq!(actual, status);
        }
        let run = claim().await;
        let id = run.id;
        let before = guards.load(SeqCst);
        let held = budget.acquire_packet(1, 32 << 20, 0).await;
        let waiting = execute(&run, "admin", 2);
        tokio::pin!(waiting);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(2250), &mut waiting).await.is_err());
        drop(held);
        assert_eq!(tokio::time::timeout(std::time::Duration::from_secs(5), waiting).await.unwrap().unwrap(),
            setups_worker::RunOutcome::Completed);
        budget.assert_compute_released();
        assert_eq!(guards.load(SeqCst), before + 2);
        let before = requests.load(SeqCst);
        assert!(execute(&run, "admin", 2).await.is_err());
        assert_eq!(requests.load(SeqCst), before);
        let cached: i64 = sqlx::query_scalar("select count(*) from replay_cache c join replay_runs r
            on c.quality_source_run_id=r.id where r.id=$1 and c.setups=r.setups and c.quality=r.quality")
            .bind(id as i32).fetch_one(&pool).await.unwrap();
        assert_eq!(cached, 1);
        // Keep both futures live against the same blocked market and the same budget.
        for parallel in [false, true] {
            mode.store(3, SeqCst);
            let shared = crate::resources::ComputeBudget::new(0, 0, if parallel { 32 << 20 } else { 12 << 20 });
            let a = claim().await;
            let b = claim().await;
            let first_cancel = CancellationToken::new();
            let start = async |r: &setups_db::ReplayRun, token: &CancellationToken| {
                ExactSnapshot::acquire_and_execute_triangle_replay(&pool, "admin", r, &url,
                    "fixture-secret", &shared, 1 << 20, 2, 65536, Default::default(), token).await
            };
            let first = start(&a, &first_cancel);
            let second = start(&b, &cancel);
            tokio::pin!(first, second);
            let baseline = requests.load(SeqCst);
            tokio::select! {
                _ = reading.notified() => (),
                result = &mut first => panic!("first acquisition returned {result:?}"),
            }
            let one = shared.io_reservation();
            assert!(one > 6 << 20);
            if !parallel {
                assert!(tokio::time::timeout(std::time::Duration::from_millis(350), &mut second).await.is_err());
                assert_eq!(requests.load(SeqCst), baseline + 1);
                assert_eq!(shared.io_reservation(), one);
                first_cancel.cancel();
                assert_eq!((&mut first).await.unwrap(), setups_worker::RunOutcome::Cancelled);
                shared.assert_compute_released();
            }
            tokio::select! {
                _ = reading.notified() => (),
                result = &mut second => panic!("second acquisition returned {result:?}"),
                _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("second acquisition stalled"),
            }
            assert_eq!(requests.load(SeqCst), baseline + 2);
            assert_eq!(shared.io_reservation(), if parallel { 2 * one } else { one });
            resume.notify_waiters();
            if parallel {
                let (left, right) = tokio::join!(first, second);
                assert_eq!(left.unwrap(), setups_worker::RunOutcome::Completed);
                assert_eq!(right.unwrap(), setups_worker::RunOutcome::Completed);
            } else {
                assert_eq!(second.await.unwrap(), setups_worker::RunOutcome::Completed);
            }
            shared.assert_compute_released();
        }
        server.abort();
        let _ = server.await;
        let router = replay_router(Arc::new(ReplayState {
            pool: pool.clone(), auth: Arc::new(crate::SessionAuth::new(&["fixture".into()])),
            market_url: String::new(), market_key: String::new(), limits: Default::default(),
        }));
        for (offset, signal) in expected.iter().enumerate() {
            let request = Request::builder().uri(format!("/v1/replay-runs/{id}?offset={offset}&limit=1"))
                .header("x-api-key", "fixture").body(Body::empty()).unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), 200);
            let page: serde_json::Value = serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(page["total"], 2);
            assert_eq!(page["run"]["id"], id);
            assert_eq!(page["run"]["status"], "done");
            assert_eq!(page["run"]["warmupMinutes"], 11);
            assert_eq!(page["run"]["processedMinutes"], 17);
            assert_eq!(page["run"]["quality"]["state"], "partial");
            assert_eq!(page["run"]["quality"]["reasonCounts"]["missing_candle"], 184);
            assert_eq!(page["run"]["quality"]["assessedThroughUnix"], 12720);
            assert_eq!(page["run"]["fromUnix"], 660);
            assert_eq!(page["run"]["toUnix"], 12720);
            assert_eq!(page["setups"].as_array().unwrap().len(), 1);
            let setup = &page["setups"][0];
            for item in [&page["run"], setup] {
                assert_eq!(item["algorithmId"], "triangles");
                assert_eq!(item["algorithmVersion"], "1");
                assert_eq!(item["symbol"], "ABC");
                assert_eq!(item["params"], json!(params));
            }
            assert_eq!(setup["openTimeUnix"], signal.open_time_unix);
            assert_eq!(setup["closeTimeUnix"], signal.close_time_unix);
            assert_eq!(setup["closePrice"], signal.close_price.to_string());
            assert_eq!(setup["details"], json!({
                "direction": signal.direction, "signalMode": signal.signal_mode, "figure": signal.figure,
            }));
        }
        pool.close().await;
    }

    fn mixed_market() -> ([ExactSnapshot; 2], StudyRequest) {
        let (bull, mut spec) = fixture();
        let (mut bear, _) = fixture();
        bear.instrument_id = 43;
        let mirror = |v: Fixed| Fixed::from_units(200 * Fixed::SCALE - v.units()).unwrap();
        for (_, row) in &mut bear.rows {
            (row.open, row.high, row.low, row.close) =
                (mirror(row.open), mirror(row.low), mirror(row.high), mirror(row.close));
        }
        // Distinct outcomes expose a swapped binding even when both sides find one setup.
        bear.rows[12].1.low = "99".parse().unwrap();
        bear.rows[12].1.high = "120".parse().unwrap();
        let mut second = spec.instruments[0].clone();
        second.symbol = "DEF".into();
        spec.instruments.push(second);
        ([bull, bear], spec)
    }

    #[tokio::test]
    async fn triangle_manual_empty_requires_two_guards() {
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use serde_json::Value;
        use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
        let (_, mut spec) = mixed_market();
        spec.algorithm_id = "triangles_bullish".into();
        for case in ["at", "future", "changed", "invalid", "unknown", "null", "unaligned", "truncated"] {
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let app = Router::new()
                .route("/v1/instruments", get(|| async { Json(catalog()) }))
                .route("/v1/candles/tail-batch", post(move |Json(body): Json<Value>| {
                    let seen = seen.clone();
                    async move {
                        let guard = &body["readGuards"][0];
                        let late = guard["instrumentId"] == 43;
                        let second = !guard["previous"].is_null();
                        if late { seen.fetch_add(1, Ordering::SeqCst); }
                        let origin = if !late { json!(0) } else { match case {
                            "at" => json!(960), "null" => Value::Null, "unaligned" => json!(961),
                            "changed" if second => json!(900), _ => json!(1200),
                        }};
                        let status = if late && second && matches!(case, "invalid" | "unknown") { case } else { "valid" };
                        Json(json!({"checkedAt":"now","instruments":[{"instrumentId":guard["instrumentId"],
                            "status":"known","earliestStoredOpenTimeUnix":origin,"readGuard":{"status":status,
                            "token":{"epoch":"fixture","revision":if second {"2"} else {"1"}}}}]}))
                    }
                }))
                .route("/v1/candles", get(move |Query(q): Query<std::collections::HashMap<String,i64>>| async move {
                    assert_eq!(q["instrumentId"], 42);
                    if q.contains_key("afterUnix") { return Json(json!({"candles":[],"nextCursorUnix":null})); }
                    Json(json!({"candles":[{"instrumentId":42,"openTimeUnix":0,"open":"1","close":"1",
                        "high":"1","low":"1","volume":"1","quoteTurnover":"1"}],
                        "nextCursorUnix":(case=="truncated").then_some(0)}))
                }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let stop = CancellationToken::new();
            let result = acquire_scope(&spec, 960, &url, "fixture", 8<<20, &stop).await;
            if matches!(case, "at" | "future") {
                let (data, _) = result.unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                assert_eq!((data.len(), data[0].rows.len(), data[1].instrument_id), (2,1,43));
                assert_eq!((data[1].canonical_start, data[1].rows.len(), data[1].token.revision.as_str()), (960,0,"2"));
                assert!(acquire(43,960,&url,"fixture",8<<20,&stop).await.is_err());
            } else { assert!(result.is_err(), "{case}"); }
            server.abort();
            assert!(acquire_scope(&spec,960,&url,"fixture",8<<20,&stop).await.is_err());
        }
    }

    #[test]
    fn triangle_manual_empty_codec_preserves_nonempty_v2() {
        let (mut data, spec) = mixed_market();
        let request = setups_optimizer::triangle_input_codec::request_hash(&spec).unwrap();
        let limits = setups_optimizer::FrozenInputCodecLimits {
            max_encoded_bytes: 65536, max_decoded_bytes: 131072, max_records: 64, max_record_bytes: 1024,
        };
        let mut strict = Vec::new();
        let digest = ExactSnapshot::write_bound(&data,&catalog(),&spec,request,&mut strict,&limits).unwrap();
        let write = |rows: &[ExactSnapshot], out: &mut Vec<u8>| ExactSnapshot::write_frozen(rows,&catalog(),&spec,out,&limits);
        let mut manual = Vec::new();
        assert_eq!(write(&data,&mut manual).unwrap(),digest);
        assert_eq!(strict,manual);
        ExactSnapshot::read_frozen(&mut strict.as_slice(),&spec,&digest,&limits).unwrap();
        data[1].canonical_start = 960;
        assert!(write(&data,&mut Vec::new()).is_err());
        data[1].rows.clear();
        let mut empty = Vec::new();
        let digest = write(&data,&mut empty).unwrap();
        assert!(ExactSnapshot::read_bound(&mut empty.as_slice(),&spec,request,&digest,&limits).is_err());
        assert!(ExactSnapshot::write_bound(&data,&catalog(),&spec,request,&mut Vec::new(),&limits).is_err());
        for start in [0,900,1020] {
            data[1].canonical_start = start;
            assert!(write(&data,&mut Vec::new()).is_err());
        }
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_manual_empty_pg_mixed() {
        use crate::optimization::manual_frozen::triangles as storage;
        use setups_analytics::TradeDirection::{Long, Short};
        use setups_db::optimization::manual as db;
        for (empty, id, direction) in [(1,"triangles_bullish",Long),(0,"triangles_bearish",Short)] {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(isolated_pg::isolated(move |pool| async move {
                let (mut data, mut spec) = mixed_market();
                spec.algorithm_id = id.into();
                spec.direction = direction;
                spec.max_trials = 1;
                data[empty].canonical_start = 960;
                data[empty].rows.clear();
                let limits = db::Limits::default();
                db::create(&pool,"admin",id,&json!(spec),&json!({}),None,&limits).await.unwrap();
                let job = db::claim(&pool,None).await.unwrap().unwrap();
                let stop = CancellationToken::new();
                let input = std::sync::Arc::new((Vec::from(data),catalog()));
                let run = |input: &storage::Input| ExactSnapshot::search_triangles(&input.0,&input.1,&spec,&StudyLimits::default(),&CancelToken::new(),|_|{}).unwrap().unwrap();
                let before = run(&input);
                let manifest = storage::persist(&pool,&job,input.clone(),&spec,8<<20,&limits,&stop).await.unwrap();
                let restored = storage::load(&pool,&job,&spec,960,8<<20,&limits,&stop).await.unwrap();
                let s = &restored.0[empty];
                assert_eq!((s.instrument_id,s.canonical_start,s.cutoff,s.rows.len()),(42+empty as i64,960,960,0));
                let candidate = ExactSnapshot::evaluate_triangle_candidate(&restored.0,&restored.1,&spec,&StudyLimits::default(),&CancelToken::new()).unwrap().unwrap();
                assert_eq!((candidate.summary.setup_count,candidate.summary.evaluated_minutes),(1,1));
                let mut after = run(&restored);
                assert_eq!(manifest.snapshot_hash,after.best.as_ref().unwrap().provenance.snapshot_hash);
                after.progress.elapsed_seconds = before.progress.elapsed_seconds;
                assert_eq!(before,after);
            }));
        }
    }

    #[tokio::test]
    async fn manual_triangle_frame_union_http() {
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use std::{collections::HashMap, sync::{Arc, atomic::{AtomicBool, Ordering::SeqCst}}};
        let (mut minute, mut spec) = fixture();
        let base = 1_800_000_000;
        spec.algorithm_id = "triangles_bullish".into();
        spec.algorithm_params.insert("timeframes".into(), json!(["1m"]));
        spec.from_unix += base;
        spec.to_unix += base;
        minute.canonical_start = base;
        minute.cutoff += base;
        for (t, _) in &mut minute.rows { *t += base; }
        let single = study_frame_plan(&spec).unwrap().warmup_frames(spec.from_unix).unwrap();
        spec.algorithm_search = serde_json::from_value(json!({"timeframes":[["2m"]]})).unwrap();
        let rows = minute.rows.iter().take(12).map(|(at,r)| json!({
            "openTimeUnix":at,"open":r.open.to_string(),"high":r.high.to_string(),"low":r.low.to_string(),
            "close":r.close.to_string(),"volume":"1","quoteTurnover":"100"})).collect::<Vec<_>>();
        let changed = Arc::new(AtomicBool::new(false));
        let flag = changed.clone();
        let app = Router::new()
            .route("/v1/candles",get(move || async move { Json(json!({"candles":rows})) }))
            .route("/v1/aggregates/candles",get(|Query(q):Query<HashMap<String,String>>| async move {
                assert_eq!(q["timeframe"],"2m");
                Json(json!({"candles":[],"heads":[],"snapshot":{"epoch":"fixture","revision":"2"},"checkedAt":"now"}))
            }))
            .route("/v1/candles/tail-batch",post(move |Json(body):Json<serde_json::Value>| async move {
                let guard = &body["readGuards"][0];
                let original = guard["previous"]["revision"] == "1";
                if original { assert_eq!(guard["toUnix"],base+960); }
                let status = if original && flag.load(SeqCst) {"invalid"} else {"valid"};
                Json(json!({"checkedAt":"now","instruments":[{"instrumentId":42,"status":"known",
                    "earliestStoredOpenTimeUnix":base,"candles":[],"missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":status,"token":{"epoch":"fixture","revision":"2"}}}]}))
            }));
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}",socket.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(socket,app).await.unwrap() });
        let load = async || acquire_study_frames(&spec,std::slice::from_ref(&minute),minute.cutoff,&url,"fixture",32<<20,&CancellationToken::new()).await;
        let frames = load().await.unwrap();
        let input = &frames[0];
        assert_eq!(input.warmup[0],single[0]);
        assert!(single[0].start_unix > 0);
        assert_eq!(input.target_unix,spec.from_unix);
        let actual: Vec<_> = input.events.iter().filter(|e|e.timeframe=="1m").filter_map(|e|e.bar).collect();
        assert_eq!(actual.len(),12);
        for (b,(at,r)) in actual.iter().zip(&minute.rows) {
            assert_eq!((b.open_at,b.open,b.high,b.low,b.close,b.volume),(*at,r.open,r.high,r.low,r.close,r.volume));
        }
        changed.store(true,SeqCst);
        assert_eq!(load().await.unwrap_err().code,"source_changed_or_unproven");
        server.abort();
    }

    #[tokio::test]
    async fn manual_triangle_frame_union_budget() {
        let (data,mut spec)=mixed_market();
        spec.algorithm_id="triangles_bullish".into();
        spec.direction=setups_analytics::TradeDirection::Long;
        spec.algorithm_params.insert("timeframes".into(),json!(["2m"]));
        spec.algorithm_search=serde_json::from_value(json!({"timeframes":[["1m","2m"],["5m"]],
            "maxBars":[1024,512],"maxPoleBars":[512,256],"atrPeriod":[20,30]})).unwrap();
        let plan=study_frame_plan(&spec).unwrap();
        assert_eq!(plan.timeframes,["2m","1m","5m"]);
        assert!(plan.warmup_frames(1_800_000_000).unwrap().iter().all(|f| f.bars>=1536));
        let error=acquire_study_frames(&spec,&data,960,"invalid","fixture",1,&CancellationToken::new()).await.unwrap_err();
        assert_eq!(error.code,"resource_limit");
        spec.from_unix=1_800_000_000;
        let cutoff=spec.from_unix+60*100_003;
        let count:usize=plan.warmup_frames(spec.from_unix).unwrap().iter()
            .map(|f| f.boundaries_until(cutoff).unwrap().len()).sum();
        assert_eq!(study_group_budget(&spec,cutoff).unwrap(),
            count*4*size_of::<triangle_frames::TriangleFrameEvent>()*spec.instruments.len());
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_bundle_resume on private native-http-admission Unix socket"]
    async fn manual_triangle_bundle_pg_offline() {
        use crate::optimization::manual_frozen::triangles as storage;
        use setups_db::optimization::manual as db;
        let pool=crate::optimization::native_http_admission_tests::isolated_pool("triangle_bundle_resume").await;
        let (data,mut spec)=mixed_market();
        spec.algorithm_id="triangles_bullish".into();
        spec.direction=setups_analytics::TradeDirection::Long;
        spec.max_trials=3;
        spec.algorithm_params.insert("timeframes".into(),json!(["2m"]));
        spec.algorithm_search=serde_json::from_value(json!({"signalMode":["recognition","breakout","retest"]})).unwrap();
        let config=crate::config::OptimizationConfig{batch_size:1,max_snapshot_bytes:8<<20,..Default::default()};
        let compute=config.study_limits();
        let limits=db::Limits::default();
        db::create(&pool,"admin",&spec.algorithm_id,&json!(spec),&json!({}),None,&limits).await.unwrap();
        let job=db::claim(&pool,Some(&json!(config))).await.unwrap().unwrap();
        let stop=CancellationToken::new();
        let frames=bundle_frames(&data);
        let manifest=storage::persist_bundle(&pool,&job,(data.into(),catalog()),frames,&spec,8<<20,&limits,&stop).await.unwrap();
        let (input,frames,pin)=storage::load_bundle(&pool,&job,&spec,960,8<<20,&limits,&stop).await.unwrap();
        assert_eq!(manifest,pin.manifest);
        assert_eq!(frames.len(),2);
        for (s,f) in input.0.iter().zip(frames) {assert_eq!((s.instrument_id,8),(f.instrument_id,f.events.len()));}
        assert!(storage::load(&pool,&job,&spec,960,8<<20,&limits,&stop).await.is_err());
        let interrupt=stop.clone();
        let first=storage::search_claimed(&pool,&job,960,&compute,&limits,&stop,move |u| {
            if u.progress.evaluated_candidates==1 {interrupt.cancel();}
        }).await.unwrap().unwrap();
        let setups_optimizer::ManualSearchExit::Suspended(info)=first else {panic!("missing checkpoint")};
        assert_eq!(info.progress.evaluated_candidates,1);
        let resumed=storage::search_claimed(&pool,&job,960,&compute,&limits,&CancellationToken::new(),|_|{}).await.unwrap().unwrap();
        let setups_optimizer::ManualSearchExit::Completed{outcome,..}=resumed else {panic!("not resumed")};
        assert_eq!(outcome.progress.evaluated_candidates,3);
    }

    fn bundle_frames(data:&[ExactSnapshot])->Vec<triangle_frames::TriangleFrameSnapshot> {
        data.iter().map(|s| setups_worker::triangle_frames::TriangleFrameSnapshot {
            instrument_id:s.instrument_id,target_unix:960,warmup_target_unix:0,
            warmup:vec![setups_indicators::TriangleWarmupFrame{timeframe:"2m".into(),bars:2,start_unix:0}],
            readiness:vec![],retained_bytes:0,ranges:vec![(0,0,960)],
            snapshot_tokens:vec![setups_mdclient::TailReadToken{epoch:"fixture".into(),revision:"1".into()}],
            events:(0..960).step_by(120).map(|at|setups_worker::triangle_frames::TriangleFrameEvent{
                frame_index:0,timeframe:"2m".into(),open_at:at,close_at:at+120,
                bar:Some(setups_indicators::TriangleBar{open_at:at,open:"2".parse().unwrap(),high:"3".parse().unwrap(),
                    low:"1".parse().unwrap(),close:"2".parse().unwrap(),volume:"2".parse().unwrap()}),extrema:Some((at,at+60))}).collect(),
        }).collect()
    }

    #[test]
    fn triangle_continuous_bundle_roundtrip() {
        let (data,mut spec)=mixed_market();
        spec.instruments.reverse();
        spec.algorithm_id="triangles_bullish".into();
        let frames=bundle_frames(&data);
        let input=(data.into(),catalog());
        let limits=setups_optimizer::FrozenInputCodecLimits{max_encoded_bytes:65536,max_decoded_bytes:131072,max_records:64,max_record_bytes:1024};
        let mut bytes=Vec::new();
        let digest=ExactSnapshot::write_continuous_bundle(&input,&frames,&spec,[1;32],&mut bytes,&limits).unwrap();
        let read=|mut b:&[u8],key|ExactSnapshot::read_continuous_bundle(&mut b,&spec,key,&digest,&limits);
        let (restored,groups)=read(&bytes,[1;32]).unwrap();
        assert_eq!(restored.0.len(),2);
        assert_eq!(groups.len(),2);
        for (actual,expected) in groups.iter().zip(frames.iter().rev()) {
            assert_eq!(actual.study_digest(&[0;32]).unwrap(),expected.study_digest(&[0;32]).unwrap());
        }
        assert!(read(&bytes,[2;32]).is_err());
        assert!(read(&bytes[..bytes.len()-1],[1;32]).is_err());
        bytes[7]=b'2';
        assert!(read(&bytes,[1;32]).is_err());
    }

    #[test]
    fn triangle_directional_candidate_selects_own_snapshot_in_mixed_market() {
        use setups_analytics::TradeDirection::{Long, Short};
        let (mut snapshots, mut spec) = mixed_market();
        let limits = StudyLimits::default();
        let token = CancelToken::new();
        for (index, id, direction, counts) in [
            (0, "triangles_bullish", Long, (1, 0)),
            (1, "triangles_bearish", Short, (0, 1)),
        ] {
            spec.algorithm_id = id.into();
            spec.direction = direction;
            let mut solo = spec.clone();
            solo.instruments = vec![spec.instruments[index].clone()];
            let one = single(&snapshots[index], &solo, &limits, &token).unwrap().unwrap();
            assert_eq!(one.summary.setup_count, 1);
            assert_eq!(one.matrix.len(), 4);
            assert!(one.matrix.iter().all(|cell| (cell.tp_count, cell.sl_count) == counts));
            for _ in 0..2 {
                snapshots.reverse();
                let both = ExactSnapshot::evaluate_triangle_candidate(
                    &snapshots, &catalog(), &spec, &limits, &token,
                ).unwrap().unwrap();
                assert_eq!(both.summary.setup_count, 1);
                assert_eq!(both.summary.evaluated_minutes, 2);
                assert_eq!(both.matrix, one.matrix);
                assert_eq!(both.summary.score, one.summary.score);
            }
        }
    }

    #[test]
    fn triangle_candidate_snapshot_matches_detector_and_matrix_boundaries() {
        let (snapshot, mut spec) = fixture();
        let evaluate = |s: &StudyRequest| {
            single(&snapshot, s, &StudyLimits::default(), &CancelToken::new())
                .unwrap()
                .unwrap()
        };
        for (mode, at) in [("recognition", 720), ("breakout", 840)] {
            spec.algorithm_params
                .insert("signalMode".into(), json!(mode));
            let mut detector = TriangleDetector::new(
                serde_json::from_value(json!(spec.algorithm_params)).unwrap(),
                0,
            )
            .unwrap();
            let signals: Vec<_> = snapshot
                .minutes()
                .flat_map(|(t, row)| detector.step(t, row.map(Into::into)).unwrap())
                .collect();
            assert_eq!(
                signals
                    .iter()
                    .map(|s| s.close_time_unix)
                    .collect::<Vec<_>>(),
                [at]
            );
            spec.from_unix = at;
            spec.to_unix = at + 60;
            let result = evaluate(&spec);
            assert_eq!(result.summary.setup_count, signals.len());
            assert_eq!(result.summary.evaluated_minutes, 1);
            assert_eq!(result.summary.warmup_minutes, (at / 60 - 1) as u64);
            assert_eq!(result.matrix.len(), 4);
            assert!(
                result
                    .matrix
                    .iter()
                    .all(|cell| cell.tp_count == 1 && cell.sl_count == 0)
            );
            assert!(result.summary.score.unwrap() > 0.);
            spec.from_unix = at - 60;
            spec.to_unix = at;
            assert_eq!(evaluate(&spec).summary.setup_count, 0);
            spec.from_unix = at + 60;
            spec.to_unix = at + 120;
            assert_eq!(evaluate(&spec).summary.setup_count, 0);
        }
        spec.direction = setups_analytics::TradeDirection::Short;
        spec.from_unix = 840;
        spec.to_unix = 900;
        assert_eq!(evaluate(&spec).summary.setup_count, 0);
        let (mut mirrored, _) = fixture();
        let mirror = |price: Fixed| Fixed::from_units(200 * Fixed::SCALE - price.units()).unwrap();
        for (_, row) in &mut mirrored.rows {
            (row.open, row.high, row.low, row.close) = (
                mirror(row.open),
                mirror(row.low),
                mirror(row.high),
                mirror(row.close),
            );
        }
        let short = single(
            &mirrored,
            &spec,
            &StudyLimits::default(),
            &CancelToken::new(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(short.summary.setup_count, 1);
        assert!(
            short
                .matrix
                .iter()
                .all(|cell| cell.tp_count == 1 && cell.sl_count == 0)
        );
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_acquire_then_offline_play() {
        acquire_then_play(Acquisition::Fresh);
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_missing_play_input() {
        acquire_then_play(Acquisition::Missing);
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_preseal_reclaim() { acquire_then_play(Acquisition::Interrupted); }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_preseal_mismatch() { acquire_then_play(Acquisition::Mismatch); }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_http_manual() { acquire_then_play(Acquisition::Http); }

    #[derive(Clone,Copy)]
    enum Acquisition { Fresh, Missing, Interrupted, Mismatch, Http }

    async fn http_admit(pool:&sqlx::PgPool, config:&crate::config::OptimizationConfig, spec:&mut StudyRequest) {
        use crate::optimization::{OptimizationState,optimization_router};
        use std::sync::{Arc,atomic::AtomicBool};
        use serde_json::Value;
        use setups_domain::{SPIKE_ALGORITHM_ID,SPIKE_DROP_ALGORITHM_ID,SpikeParams,SpikeDropParams,ResistanceShortParams};
        let mut limits=config.clone();
        limits.max_domain_values=6;
        let app=optimization_router(Arc::new(OptimizationState {
            pool:pool.clone(), auth:Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),
            config:limits,notify:Default::default(),available:Arc::new(AtomicBool::new(true)),
        }));
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url=format!("http://{}/v1/optimization-studies",listener.local_addr().unwrap());
        let server=tokio::spawn(async move {axum::serve(listener,app).await.unwrap()});
        let client=reqwest::Client::builder().no_proxy().timeout(std::time::Duration::from_secs(5)).build().unwrap();
        let post=|body:Value| {
            let request=client.post(&url).header("x-api-key","fixture").header("idempotency-key","triangle-http").json(&body);
            async move {
                let response=request.send().await.unwrap();
                (response.status().as_u16(),response.json::<Value>().await.unwrap())
            }
        };
        let mut body=json!(spec);
        body["algorithmSearch"]=json!({"signalMode":["recognition","breakout"],"timeframes":[["2m","1m"],["1m","2m"]]});
        for (field,value,status) in [
            ("algorithmVersion",json!("2"),409),
            ("algorithmParams",json!({"signalMode":"late"}),400),
            ("algorithmParams",json!({"atrPeriod":0}),400),
            ("algorithmSearch",json!({"signalMode":["invalid"]}),400),
            ("algorithmSearch",json!({"timeframes":[["1m","1m"]]}),400),
            ("algorithmSearch",json!({"timeframes":["1m"]}),400),
            ("algorithmSearch",json!({"unknown":[1]}),400),
            ("analyticsSearch",json!({"timeShiftMinutes":[-1]}),400),
            ("analyticsSearch",json!({"timeShiftMinutes":[0,1,2]}),429),
        ] {
            let mut bad=body.clone(); bad[field]=value;
            let (actual,error)=post(bad).await;
            assert_eq!(actual,status,"{field}: {error}");
        }
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from optimization_studies").fetch_one(pool).await.unwrap(),0);
        let (status,record)=post(body.clone()).await;
        assert_eq!(status,202,"{record}");
        assert_eq!(record["status"],"queued");
        assert_eq!(record["spec"]["algorithmParams"]["timeframes"],json!(["2m","1m"]));
        assert_eq!(record["spec"]["algorithmSearch"],body["algorithmSearch"]);
        *spec=serde_json::from_value(record["spec"].clone()).unwrap();
        let (status,repeat)=post(body.clone()).await;
        assert_eq!(status,202); assert_eq!(repeat["id"],record["id"]);
        body["algorithmParams"]["timeframes"]=json!(["1m","2m"]);
        assert_eq!(post(body).await.1["error"],"idempotency_key_conflict");
        assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from optimization_studies").fetch_one(pool).await.unwrap(),1);
        for (id,params) in [
            (SPIKE_ALGORITHM_ID,json!(SpikeParams::default())),
            (SPIKE_DROP_ALGORITHM_ID,json!(SpikeDropParams::default())),
            ("resistance_short",json!(ResistanceShortParams::default())),
        ] {
            let mut legacy=json!(spec);
            legacy["algorithmId"]=json!(id);
            legacy["algorithmVersion"]=json!(crate::controls::algorithm_version(id).unwrap());
            legacy["algorithmParams"]=params;
            legacy["algorithmSearch"]=json!({});
            legacy["direction"]=json!("short");
            legacy["fromUnix"]=json!(1790812800_i64);
            legacy["toUnix"]=json!(1790899200_i64);
            let response=client.post(&url).header("x-api-key","fixture").json(&legacy).send().await.unwrap();
            let status=response.status();
            let queued=response.json::<Value>().await.unwrap();
            assert_eq!(status.as_u16(),202,"{id}: {queued}");
            let triangle_id = record["id"].as_i64().unwrap();
            let legacy_id = queued["id"].as_i64().unwrap();
            for (filter, mut expected) in [
                (Some("triangles"), vec![triangle_id]),
                (Some(id), vec![legacy_id]),
                (None, vec![triangle_id, legacy_id]),
            ] {
                let mut request = client.get(&url).header("x-api-key", "fixture");
                if let Some(name) = filter { request = request.query(&[("algorithmId", name)]); }
                let response = request.send().await.unwrap();
                assert_eq!(response.status(), 200, "{filter:?}");
                let page = response.json::<Value>().await.unwrap();
                assert_eq!(page["total"], expected.len(), "{filter:?}");
                let mut ids: Vec<_> = page["studies"].as_array().unwrap().iter().map(|row| row["id"].as_i64().unwrap()).collect();
                ids.sort_unstable();
                expected.sort_unstable();
                assert_eq!(ids, expected, "{filter:?}");
            }
            sqlx::query("delete from optimization_studies where id=$1 and status='queued'").bind(queued["id"].as_i64().unwrap()).execute(pool).await.unwrap();
        }
        let unknown = client.get(&url).header("x-api-key", "fixture").query(&[("algorithmId", "unknown")]).send().await.unwrap();
        assert_eq!(unknown.status(), 400);
        assert_eq!(unknown.json::<Value>().await.unwrap()["error"], "invalid_query");
        server.abort(); assert!(server.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_runtime_test on native-http-admission Unix socket"]
    async fn triangle_runtime_pg_http_auto_runtime() {
        run_triangle_http(false, false).await;
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_browser_test on native-http-admission Unix socket and Chromium"]
    async fn triangle_browser_pg_http_manual() {
        run_triangle_http(true, false).await;
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_geometry_browser_test on native-http-admission Unix socket and Chromium"]
    async fn triangle_geometry_browser_pg_http_manual() {
        run_triangle_http(true, true).await;
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_browser_test on native-http-admission Unix socket and Chromium"]
    async fn triangle_browser_pg_replay() {
        browser_replay(false).await;
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_geometry_browser_test on native-http-admission Unix socket and Chromium"]
    async fn triangle_geometry_browser_pg_replay() {
        browser_replay(true).await;
    }

    async fn browser_replay(geometry: bool) {
        use crate::optimization::native_http_admission_tests::isolated_pool;
        use axum::{Json, Router, extract::{Path, Query}, routing::{get, post}};
        use futures::FutureExt;
        use serde_json::Value;
        use std::{collections::HashMap, sync::Arc, time::Duration};

        let pool = isolated_pool(if geometry { "triangle_geometry_browser_test" } else { "triangle_browser_test" }).await;
        assert!(!setups_db::continuous::profiles::permission(&pool,"admin","triangles_bullish").await.unwrap());
        let sides = if geometry { [("long", "ABC", geometry_expected::<true>()), ("short", "DEF", geometry_expected::<false>())] }
            else { [("long", "ABC", directional_expected::<true>()), ("short", "DEF", directional_expected::<false>())] };
        let mut cases = Vec::new();
        for (direction, symbol, (id, params, _)) in &sides {
            if !geometry { setups_db::settings_set(&pool, &format!("algorithm:{id}"), &json!({"params":params})).await.unwrap(); }
            cases.push(json!({"id":id,"direction":direction,"symbol":symbol,"fromUnix":660,"toUnix":12960,"geometry":geometry.then_some(params)}));
        }
        let live_state = async || sqlx::query_scalar::<_,Value>("select jsonb_build_array(
            (select jsonb_object_agg(key,value) from settings where key like 'algorithm:%' or key='live'),
            (select jsonb_agg(to_jsonb(p) order by algorithm_id) from adaptive_live_permissions p),
            (select count(*) from live_setups))").fetch_one(&pool).await.unwrap();
        let before = live_state().await;
        let market = Router::new()
            .route("/v1/instruments", get(|| async {
                let mut rows = catalog();
                for item in &mut rows.instruments {
                    item.exchange = "bybit".into();
                    item.status = "active".into();
                }
                Json(rows)
            }))
            .route("/v1/candles/tail-batch", post(|Json(body): Json<Value>| async move {
                let guard = &body["readGuards"][0];
                assert_eq!(guard["toUnix"], 12960);
                Json(json!({"checkedAt":"2026-12-15T00:00:00Z","instruments":[{
                    "instrumentId":guard["instrumentId"],"status":"known","earliestStoredOpenTimeUnix":0,
                    "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
            }))
            .route("/v1/instruments/{id}/coverage-range", get(|Path(id): Path<i64>, Query(q): Query<HashMap<String,i64>>| async move {
                assert_eq!((q["fromUnix"], q["splitUnix"], q["toUnix"]), (0, 660, 12960));
                // Two 16-minute figures separated by the gap in directional_replay_fixture.
                Json(json!({"instrumentId":id,"fromUnix":0,"toUnix":12960,"splitUnix":660,
                    "expectedMinutes":216,"presentMinutes":32,"missingMinutes":184,"verifiedMinutes":0,
                    "warmupExpectedMinutes":11,"warmupPresentMinutes":11,"signalExpectedMinutes":205,"signalPresentMinutes":21,
                    "gaps":[{"fromUnix":960,"toUnix":12000}],"gapCount":1,"offset":0,"limit":50,
                    "checkedAt":"2026-12-15T00:00:00Z"}))
            }))
            .route("/v1/candles", get(|Query(q): Query<HashMap<String,i64>>| async move {
                assert_eq!((q["fromUnix"], q["toUnix"]), (0, 12960));
                let candles: Vec<_> = directional_replay_fixture().0.rows.into_iter()
                    .map(|(at,r)| json!({"instrumentId":q["instrumentId"],"openTimeUnix":at,"open":r.open,"high":r.high,
                        "low":r.low,"close":r.close,"volume":r.volume,"quoteTurnover":"2.00"})).collect();
                Json(json!({"candles":candles,"nextCursorUnix":null}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market_url = format!("http://{}", listener.local_addr().unwrap());
        let market_server = tokio::spawn(async move { axum::serve(listener, market).await.unwrap() });
        let auth = Arc::new(crate::SessionAuth::new(&["fixture".into()]));
        let state = Arc::new(crate::replay::ReplayState { pool: pool.clone(), auth: auth.clone(),
            market_url: market_url.clone(), market_key: "fixture".into(), limits: Default::default() });
        let app = crate::replay::replay_router(state.clone()).merge(crate::batches::batches_router(state))
            .merge(crate::controls::controls_router(Arc::new(crate::controls::ControlsState {
                pool: pool.clone(), auth, market_url: market_url.clone(), market_key: "fixture".into(),
            })));
        let jobs = setups_worker::start_replay_jobs_with_routes(pool.clone(), market_url, "fixture".into(), 1,
            Duration::from_millis(250), None, Some(crate::replay::directional_replay_executor(
                &crate::config::OptimizationConfig::default(), Default::default()))).await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let outcome = std::panic::AssertUnwindSafe(async {
            let mut child = tokio::process::Command::new("node")
                .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../apps/web"))
                .args(["test/triangle-browser.mjs", &base, "replay"]).arg(json!(cases).to_string())
                .env_remove("TEST_DATABASE_URL").env("TZ", "UTC").kill_on_drop(true).spawn().unwrap();
            let status = match tokio::time::timeout(Duration::from_secs(110), child.wait()).await {
                Ok(status) => status.unwrap(),
                Err(_) => { child.kill().await.unwrap(); panic!("triangle-browser.mjs replay timed out"); }
            };
            assert!(status.success(), "triangle-browser.mjs replay: {status}");
            if geometry { assert_eq!(live_state().await,before); }
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from replay_runs").fetch_one(&pool).await.unwrap(), 2);
            for (_, symbol, (id, params, expected)) in sides {
                let saved: Value = sqlx::query_scalar("select setups from replay_runs where algorithm_id=$1 and algorithm_version=$4
                    and exchange_code='bybit' and category='linear' and symbol=$2 and params=$3 and origin='manual'
                    and from_ts=to_timestamp(660) and to_ts=to_timestamp(12960) and status='done' and not cache_hit")
                    .bind(id).bind(symbol).bind(params).bind(if geometry {"2"} else {"1"}).fetch_one(&pool).await.unwrap();
                assert_eq!(saved, expected, "{id} {symbol}: persisted replay differs from detector");
            }
        }).catch_unwind().await;
        server.abort(); let _ = server.await;
        jobs.stop().await;
        market_server.abort(); let _ = market_server.await;
        pool.close().await;
        if let Err(panic) = outcome { std::panic::resume_unwind(panic); }
    }

    async fn run_triangle_http(browser: bool, geometry: bool) {
        use crate::optimization::{OptimizationState, native_http_admission_tests::isolated_pool, optimization_router, start_optimization_runtime};
        use futures::FutureExt;
        use serde_json::Value;
        use std::{sync::Arc, time::Duration};
        use tokio::time::timeout;
        let pool=isolated_pool(if geometry { "triangle_geometry_browser_test" } else if browser { "triangle_browser_test" } else { "triangle_runtime_test" }).await;
        let config=crate::config::OptimizationConfig{batch_size:2,max_snapshot_bytes:8<<20,..Default::default()};
        let (market_url,market)=market_fixture(None, browser, None, false, !browser).await;
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base=format!("http://{}",listener.local_addr().unwrap());
        let url=format!("{base}/v1/optimization-studies");
        let bound=Duration::from_secs(10);
        let runtime=timeout(bound,start_optimization_runtime(pool.clone(),market_url.clone(),"fixture".into(),config.clone())).await.unwrap().unwrap();
        let auth=Arc::new(crate::auth::SessionAuth::new(&["fixture".into()]));
        let mut app=optimization_router(Arc::new(OptimizationState {
            pool:pool.clone(), auth:auth.clone(), config,
            notify:runtime.notify.clone(),available:runtime.available.clone(),
        }));
        if browser {
            app=app.merge(crate::controls::controls_router(Arc::new(crate::controls::ControlsState {
                pool:pool.clone(), auth:auth.clone(), market_url:market_url.clone(), market_key:"fixture".into(),
            }))).merge(crate::continuous::continuous_router(Arc::new(crate::continuous::ContinuousState {
                pool:pool.clone(), auth:auth.clone(), config:Default::default(), notify:Arc::new(tokio::sync::Notify::new()),
                available:Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }))).merge(crate::study_actual::study_actual_router(Arc::new(crate::replay::ReplayState {
                pool:pool.clone(), auth, market_url:market_url.clone(), market_key:"fixture".into(), limits:Default::default(),
            })));
        } else {
            let actual=|minutes,at| crate::study_actual::study_actual_router(Arc::new(crate::replay::ReplayState {
                pool:pool.clone(), auth:auth.clone(), market_url:market_url.clone(), market_key:"fixture".into(),
                limits:setups_db::admission::ReplayAdmissionLimits{max_work_minutes:minutes,..Default::default()},
            })).layer(axum::Extension(chrono::DateTime::<chrono::Utc>::from_timestamp(at,0).unwrap()));
            app=app.merge(actual(1630,48959)).nest("/limited",actual(1629,48959))
                .nest("/expired",actual(1630,60*210000));
        }
        let server=tokio::spawn(async move {axum::serve(listener,app).await.unwrap()});
        let deadline=Duration::from_secs(120);
        let outcome=std::panic::AssertUnwindSafe(timeout(deadline,async {
            assert!(setups_db::optimization::runtime_owned(&pool).await.unwrap());
            let ids = if browser {
                let mut child = tokio::process::Command::new("node")
                    .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../apps/web"))
                    .args(["test/triangle-browser.mjs", &base, if geometry { "geometry" } else { "manual" }])
                    .env_remove("TEST_DATABASE_URL")
                    .kill_on_drop(true).spawn().expect("spawn triangle-browser.mjs");
                let status = match timeout(Duration::from_secs(110), child.wait()).await {
                    Ok(status) => status.unwrap(),
                    Err(_) => {
                        child.kill().await.unwrap();
                        panic!("triangle-browser.mjs timed out");
                    }
                };
                assert!(status.success(), "triangle-browser.mjs: {status}");
                let ids=sqlx::query_scalar::<_,i64>("select id from optimization_studies order by id").fetch_all(&pool).await.unwrap();
                assert_eq!(ids.len(),2);
                let mut studies=Vec::new();
                for &study_id in &ids {
                    studies.push(setups_db::optimization::get(&pool,study_id).await.unwrap().unwrap());
                }
                let mut results=Vec::new();
                for (algorithm,side,symbol,own,foreign) in [
                    ("triangles_bullish","long","ABC","bullishAscending","bearishAscending"),
                    ("triangles_bearish","short","DEF","bearishAscending","bullishAscending"),
                ] {
                    let index=studies.iter().position(|study|study.spec["algorithmId"]==algorithm)
                        .expect("directional browser study");
                    let study=studies.remove(index);
                    assert_eq!(study.spec["algorithmVersion"], if geometry { "2" } else { "1" });
                    assert_eq!(study.status,"completed","{algorithm}: {:?}",study.error);
                    assert_eq!(study.spec["algorithmId"],algorithm);
                    assert_eq!(study.spec["direction"],side);
                    assert_eq!(study.spec["instruments"],json!([{"exchange":"bybit","category":"linear","symbol":symbol}]));
                    let result=study.result.unwrap();
                    assert!(result["best"].is_object(),"{algorithm}: {result}");
                    assert_eq!(result["progress"]["evaluatedCandidates"],2);
                    assert!(result["best"]["params"][own].is_boolean());
                    assert!(result["best"]["params"].get(foreign).is_none());
                    results.push(result["best"].clone());
                }
                assert_ne!(results[0],results[1]);
                ids
            } else {
            let mut body=json!(fixture().1);
            body["maxTrials"]=json!(2);
            body["analyticsSearch"]=json!({"timeShiftMinutes":[0,1]});
            let client=reqwest::Client::builder().no_proxy().build().unwrap();
            let response=client.post(&url).header("x-api-key","fixture").json(&body).send().await.unwrap();
            assert_eq!(response.status().as_u16(),202);
            let queued=response.json::<Value>().await.unwrap();
            assert_eq!(queued["status"],"queued");
            let id=queued["id"].as_i64().unwrap();
            loop {
                let detail=client.get(format!("{url}/{id}")).header("x-api-key","fixture").send().await.unwrap()
                    .error_for_status().unwrap().json::<Value>().await.unwrap();
                assert_eq!(detail["id"],id);
                match detail["status"].as_str() {
                    Some("queued"|"running")=>tokio::time::sleep(Duration::from_millis(25)).await,
                    Some("completed")=>{
                        assert!(detail["result"]["best"].is_object());
                        assert_eq!(detail["result"]["progress"]["evaluatedCandidates"],2);
                        let presentation = &detail["currentPresentation"];
                        if presentation["reason"] == "study_presentation_not_initialized" {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            continue;
                        }
                        assert_eq!(presentation["status"], "available", "{presentation}");
                        let snapshot = &presentation["snapshot"];
                        let original: Value = sqlx::query_scalar("select source from study_manual_original_outcomes where study_id=$1 and owner_id='admin'")
                            .bind(id).fetch_one(&pool).await.unwrap();
                        assert_eq!(snapshot["source"], "initial");
                        assert_eq!(snapshot["revision"], 1);
                        for key in ["tpPct", "slPct", "observationCutoff"] {
                            assert_eq!(snapshot[key], original[key], "{key}");
                        }
                        let best = &detail["result"]["best"];
                        assert_eq!(snapshot["originalSnapshotHash"], best["provenance"]["snapshotHash"]);
                        let cell = best["matrix"].as_array().unwrap().iter().find(|cell|
                            cell["tpPct"] == original["tpPct"] && cell["slPct"] == original["slPct"]).unwrap();
                        for key in ["tpCount", "slCount", "closedCount"] {
                            assert_eq!(snapshot[key], cell[key], "{key}");
                        }
                        assert_eq!(snapshot["meanR"].as_f64().unwrap(), cell["riskExpectancy"].as_f64().unwrap());
                        assert_eq!(snapshot["decisionR"], snapshot["meanR"]);
                        let response = client.get(format!("{url}/{id}/presentation.png?revision=1"))
                            .header("x-api-key", "fixture").send().await.unwrap().error_for_status().unwrap();
                        assert_eq!(response.headers()["content-type"], "image/png");
                        let png = response.bytes().await.unwrap();
                        assert!(png.starts_with(b"\x89PNG\r\n\x1a\n"));
                        assert_eq!(&png[16..24], &[0,0,3,132,0,0,1,64]);
                        assert!(png.ends_with(b"IEND\xaeB`\x82"));
                        use crate::study_actual::model;
                        assert!(crate::controls::replay_adapter("triangles").is_none());
                        assert!(crate::controls::actual_refresh_supported("triangles").is_none());
                        assert_eq!(model::original_source(&pool, id, "admin").await.err(), Some("winning_parameters_unavailable"));
                        assert_eq!(model::source(&pool, id, "admin", 960).await.err(), Some("winning_parameters_unavailable"));
                        break;
                    }
                    _=>panic!("unexpected status: {}, {}",detail["status"],detail["error"]),
                }
            }
            vec![id]
            };
            for &id in &ids {
                assert!(setups_db::study_display::original_observed(&pool,"admin",id,None,"UTC").await.unwrap().is_some());
            }
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from optimization_studies").fetch_one(&pool).await.unwrap(),ids.len() as i64);
            if !browser {
                let id=ids[0];
                use sha2::{Digest, Sha256};
                let legacy_hash:String=sqlx::query_scalar("select png_sha256 from study_current_presentations where study_id=$1 and owner_id='admin'")
                    .bind(id).fetch_one(&pool).await.unwrap();
                let mut png_hashes=std::collections::BTreeSet::from([legacy_hash]);
                let client=reqwest::Client::builder().no_proxy().build().unwrap();
                let history=async |query:&str,study:i64| {
                    let page=client.get(format!("{url}{query}")).header("x-api-key","fixture")
                        .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
                    page["studies"].as_array().unwrap().iter().find(|row|row["id"]==study).unwrap()["actual"].clone()
                };
                assert_eq!(history("",id).await["eligibility"]["eligible"],false);
                for (algorithm,side,other,symbol,frames,own,foreign,baseline,shift) in [
                    ("triangles_bullish","long","short","ABC",["2m","1m"],"bullishAscending","bearishAscending",1.125,0),
                    ("triangles_bearish","short","long","DEF",["1m","2m"],"bearishAscending","bullishAscending",-1.0,1),
                ] {
                    let mut body=json!(fixture().1);
                    body["algorithmId"]=json!(algorithm);
                    body["direction"]=json!(side);
                    body["instruments"][0]["symbol"]=json!(symbol);
                    // Distinguish all three PNGs while retaining the LONG baseline mean TP of 7.5.
                    body["tpLevels"]=if side=="short" {json!([4,8])} else {json!([6,9])};
                    body["algorithmParams"]["timeframes"]=json!(frames);
                    body["fromUnix"]=json!(6720);
                    body["toUnix"]=json!(6780);
                    body["algorithmParams"]["maxBars"]=json!(32);
                    body["algorithmParams"]["maxPoleBars"]=json!(16);
                    body["maxTrials"]=json!(2);
                    body["analyticsSearch"]=json!({"timeShiftMinutes":[0,1]});
                    assert_eq!(client.post(&url).json(&body).send().await.unwrap().status().as_u16(),401);
                    let post=async |request:&Value| client.post(&url).header("x-api-key","fixture").json(request).send().await.unwrap();
                    let mut geometry=body.clone();
                    geometry["algorithmVersion"]=json!("2");
                    geometry["algorithmParams"]=setups_domain::parameter_metadata::algorithm_description(algorithm,"2").unwrap().defaults();
                    geometry["algorithmParams"]["timeframes"]=json!(frames);
                    geometry["algorithmParams"]["maxBars"]=json!(32);
                    geometry["algorithmParams"]["maxPoleBars"]=json!(16);
                    geometry["algorithmSearch"]=json!({"minQuality":[0,60]});
                    let accepted=post(&geometry).await;
                    assert_eq!(accepted.status().as_u16(),202,"{}",accepted.text().await.unwrap());
                    let study=accepted.json::<Value>().await.unwrap()["id"].as_i64().unwrap();
                    loop {
                        let row=setups_db::optimization::get(&pool,study).await.unwrap().unwrap();
                        if matches!(row.status.as_str(),"queued"|"running") {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            continue;
                        }
                        assert_eq!(row.status,"completed","{algorithm} v2: {:?}",row.error);
                        assert_eq!(row.spec["algorithmVersion"],"2");
                        assert_eq!(row.spec["direction"],side);
                        assert_eq!(row.result.unwrap()["progress"]["evaluatedCandidates"],2);
                        break;
                    }
                    let response=post(&body).await;
                    let status=response.status();
                    let queued=response.json::<Value>().await.unwrap();
                    assert_eq!(status.as_u16(),202,"{queued}");
                    assert_eq!(queued["status"],"queued");
                    let id=queued["id"].as_i64().unwrap();
                    let mut invalid=body.clone();
                    invalid["direction"]=json!(other);
                    assert_eq!(post(&invalid).await.status().as_u16(),400);
                    let detail=loop {
                        let detail=client.get(format!("{url}/{id}")).header("x-api-key","fixture").send().await.unwrap()
                            .error_for_status().unwrap().json::<Value>().await.unwrap();
                        match detail["status"].as_str() {
                            Some("queued"|"running")=>tokio::time::sleep(Duration::from_millis(25)).await,
                            Some("completed") if detail["currentPresentation"]["reason"]=="study_presentation_not_initialized"=> {
                                let row=setups_db::optimization::get(&pool,id).await.unwrap().unwrap();
                                assert!(row.result.unwrap()["best"].is_object(),"{algorithm}: no winner");
                                tokio::time::sleep(Duration::from_millis(25)).await;
                            }
                            Some("completed")=>break detail,
                            _=>panic!("{algorithm}: {} {}",detail["status"],detail["error"]),
                        }
                    };
                    let saved=setups_db::optimization::get(&pool,id).await.unwrap().unwrap();
                    assert_eq!(detail["spec"],saved.spec);
                    assert_eq!(saved.spec["algorithmId"],algorithm);
                    assert_eq!(saved.spec["direction"],side);
                    assert_eq!(saved.spec["algorithmParams"]["timeframes"],json!(frames));
                    let query=format!("?algorithmId={algorithm}");
                    let idle=history(&query,id).await;
                    assert_eq!(idle["status"],"not_calculated");
                    assert_eq!(idle["eligibility"],json!({"eligible":true,"reason":null}),"{algorithm}");
                    sqlx::query("update optimization_studies set result=jsonb_set(result,'{best,partial}','true') where id=$1")
                        .bind(id).execute(&pool).await.unwrap();
                    assert_eq!(history(&query,id).await["eligibility"]["eligible"],false);
                    sqlx::query("update optimization_studies set result=jsonb_set(result,'{best,partial}','false') where id=$1")
                        .bind(id).execute(&pool).await.unwrap();
                    let best=&detail["result"]["best"];
                    assert_eq!(best,&saved.result.unwrap()["best"]);
                    assert_eq!(best["params"]["timeframes"],json!(frames),"{algorithm}: {best}");
                    assert!(best["params"][own].is_boolean() && best["params"].get(foreign).is_none());
                    assert_eq!(best["support"]["setupCount"],1);
                    let matrix=best["matrix"].as_array().unwrap();
                    assert_eq!(matrix.len(),4);
                    assert_eq!(detail["result"]["progress"]["evaluatedCandidates"],2);
                    assert_eq!(detail["result"]["baseline"]["score"],baseline);
                    assert_eq!(best["analytics"]["timeShiftMinutes"],shift);
                    assert!(matrix.iter().all(|cell|cell["tpCount"]==1 && cell["slCount"]==0),"{matrix:?}");
                    assert_eq!(detail["id"],id);
                    let presentation=&detail["currentPresentation"];
                    assert_eq!(presentation["status"],"available","{algorithm}: {presentation}");
                    let snapshot=&presentation["snapshot"];
                    assert_eq!(snapshot["studyId"],id);
                    assert_eq!(snapshot["source"],"initial");
                    assert_eq!(snapshot["revision"],1);
                    let original:Value=sqlx::query_scalar("select source from study_manual_original_outcomes where study_id=$1 and owner_id='admin'")
                        .bind(id).fetch_one(&pool).await.unwrap();
                    assert_eq!(original["studyId"],id);
                    assert_eq!(original["provenance"],best["provenance"]);
                    assert_eq!(original["analytics"],best["analytics"]);
                    assert_eq!(snapshot["sourceIdentity"],original["studyIdentity"]);
                    assert_eq!(snapshot["originalSnapshotHash"],best["provenance"]["snapshotHash"]);
                    for key in ["tpPct","slPct","observationCutoff"] {assert_eq!(snapshot[key],original[key]);}
                    let cell=matrix.iter().find(|c|c["tpPct"]==original["tpPct"] && c["slPct"]==original["slPct"]).unwrap();
                    let data=client.get(format!("{url}/{id}/actual?timeZone=UTC")).header("x-api-key","fixture")
                        .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
                    assert_eq!(data["studyId"],id);
                    let source=crate::study_actual::model::original_source(&pool,id,"admin").await.unwrap();
                    assert_eq!(source.algorithm_id,algorithm);
                    assert_eq!(source.algorithm_version,"1");
                    assert_eq!(json!(source.direction),side);
                    assert_eq!(source.params,best["params"]);
                    assert_eq!(source.params["timeframes"],json!(frames));
                    assert_eq!(json!(source.instruments),saved.spec["instruments"]);
                    assert_eq!(json!(source.research_period_end_unix),saved.spec["toUnix"]);
                    assert_eq!(json!(source.analytics.time_shift_minutes),shift);
                    assert_eq!(json!(source.tp_pct),cell["tpPct"]);
                    assert_eq!(json!(source.sl_pct),cell["slPct"]);
                    assert_eq!(source.source_identity,snapshot["sourceIdentity"]);
                    let source=Arc::new(source);
                    let cancel=CancellationToken::new();
                    // The pre-S signal seeds a 480-minute cluster. The next close is
                    // excluded (+200 min); the third starts a new cluster (+500 min).
                    assert_eq!(source.analytics.cluster_gap_minutes,Some(480));
                    assert_eq!(source.analytics.horizon_minutes,2);
                    assert_eq!(source.analytics.price_change_pct,None);
                    let oracle = async |from, cutoff| {
                        let params=ExactSnapshot::directional_params((algorithm,"1",source.direction),&source.params).unwrap();
                        let market=MarketDataClient::new(&market_url,"fixture");
                        let input=triangle_frames::load_indicator_frames(&market,if side=="long" {42} else {43},params.indicator(),false,from,cutoff,true,&mut ||Ok(())).await.unwrap();
                        ExactSnapshot::frame_setups(&input,&params,&source.params,from,cutoff,50_000,8<<20,&cancel).unwrap()
                    };
                    for cutoff in [18720,48660,48720,48780,48840] {
                        let actual=source.clone().directional_setups(0,cutoff,&market_url,"fixture",&cancel,&mut Default::default()).await.unwrap().unwrap();
                        assert_eq!((actual.snapshot.canonical_start,actual.snapshot.cutoff),(0,cutoff));
                        let ordinary=oracle(0,cutoff).await;
                        let closes:Vec<_>=ordinary.iter().map(|s|s["closeTimeUnix"].as_i64().unwrap()).collect();
                        assert_eq!(closes,if cutoff<48720 {vec![6720,18720]} else {vec![6720,18720,48720]});
                        assert_eq!(json!(actual.events),json!(&ordinary[2..]));
                        assert_eq!((actual.raw_count,actual.excluded),((ordinary.len()-1) as u64,1));
                        assert_eq!(actual.outcomes.len(),actual.events.len());
                        let summary=source.directional_aggregate(cutoff).add(&actual).unwrap();
                        let totals=summary.totals();
                        let selected=cutoff>=48720;
                        let closed=cutoff>=48780+shift*60;
                        assert_eq!(totals["rawDetectedCount"],actual.raw_count);
                        assert_eq!(totals["clusterExcludedCount"],1);
                        assert_eq!(totals["total"],u64::from(selected));
                        assert_eq!(totals["closed"],u64::from(closed));
                        assert_eq!(totals["noData"],u64::from(selected && !closed));
                        assert_eq!(totals["tp"],u64::from(closed && side=="long"));
                        assert_eq!(totals["sl"],u64::from(closed && side=="short"));
                        assert_eq!(totals["meanR"],if !closed {Value::Null} else if side=="long" {json!(1.8)} else {json!(-1.0)});
                        let days:Vec<_>=summary.daily().collect();
                        assert_eq!(days.len(),usize::from(selected));
                        if selected {
                            assert_eq!(days[0].0,0);
                            for key in ["total","closed","tp","sl","gateFailed","unclosed","noData","meanR"] {
                                assert_eq!(days[0].1[key],totals[key]);
                            }
                        }
                        assert!(summary.add(&actual).is_err());
                        assert!(source.directional_aggregate(cutoff+60).add(&actual).is_err());
                        if let Some(out)=actual.outcomes.first() {
                            let entry=48720+shift*60;
                            assert_eq!(out.observed_through_unix,cutoff);
                            assert_eq!(out.is_final,cutoff>=entry+60);
                            if cutoff<entry+60 {
                                assert_eq!(out.status,"no_data");
                                assert_eq!((out.entry_time_unix,out.close_time_unix,out.risk_return),(None,None,None));
                            } else {
                                assert_eq!((out.entry_time_unix,out.close_time_unix),(Some(entry),Some(entry)));
                                if side=="long" {
                                    assert_eq!((out.status.as_str(),out.entry_price,out.risk_return),("tp",Some(100.0),Some(1.8)));
                                } else {
                                    // The shifted open is 60; both 55.2 and 63 are touched. SL wins.
                                    assert_eq!((out.status.as_str(),out.entry_price,out.risk_return),("sl",Some(60.0),Some(-1.0)));
                                }
                            }
                            eprintln!("{algorithm} cutoff={cutoff} outcome={out:?}");
                        }
                        eprintln!("{algorithm} cutoff={cutoff} replay={closes:?} actual={} excluded={}",actual.raw_count,actual.excluded);
                    }
                    let mut both=(*source).clone();
                    both.instruments=mixed_market().1.instruments;
                    let both=Arc::new(both);
                    let budget=crate::resources::ComputeBudget::process();
                    for cutoff in [6720,6900,48660,48720,48840] {
                        let result=both.directional_result(cutoff,&market_url,"fixture",&cancel).await.unwrap();
                        budget.assert_compute_released();
                        let selected=cutoff>=48720;
                        let closed=cutoff==48840;
                        let totals=&result["totals"];
                        assert_eq!(totals["total"],u64::from(selected));
                        assert_eq!(totals["closed"],u64::from(closed));
                        assert_eq!(totals["noData"],u64::from(selected&&!closed));
                        assert_eq!(totals["meanR"],if !closed {Value::Null} else if side=="long" {json!(1.8)} else {json!(-1.0)});
                        assert_eq!(result["lastSetupAt"],if selected {json!("1970-01-01T13:32:00Z")} else {Value::Null});
                        assert_eq!(result["daily"].as_array().unwrap().len(),usize::from(selected));
                        if selected {
                            assert_eq!(result["daily"][0]["dayUnix"],0);
                            assert_eq!(result["daily"][0]["meanR"],totals["meanR"]);
                        }
                        let expected=(cutoff-6720)/60;
                        let present=expected-i64::from(cutoff>24000);
                        let coverage=&result["coverage"];
                        assert_eq!(coverage["instrumentsRead"],2);
                        assert_eq!(coverage["instrumentsExpected"],2);
                        assert_eq!(coverage["expectedMinutes"],2*expected);
                        assert_eq!(coverage["presentMinutes"],2*present);
                        assert_eq!(coverage["missingMinutes"],2*(expected-present));
                        assert_eq!(coverage["status"],if cutoff==6720 {"empty"} else if cutoff==6900 {"complete"} else {"partial"});
                        let proof=&result["provenance"];
                        assert_eq!(proof["artifactSetupCount"],totals["total"]);
                        assert_eq!(proof["rawDetectedCount"],totals["rawDetectedCount"]);
                        assert_eq!(proof["clusterExcludedCount"],totals["clusterExcludedCount"]);
                        let manifest=proof["manifest"].as_array().unwrap();
                        assert_eq!(manifest.len(),2);
                        for (i,item) in manifest.iter().enumerate() {
                            assert_eq!(item["instrumentId"],42+i);
                            assert_eq!(item["observedThroughUnix"],cutoff);
                            assert_eq!(item["quality"]["evaluatedMinutes"],present);
                            assert_eq!(item["quality"]["unassessedMinutes"],0);
                            assert_eq!(item["inputSha256"].as_str().unwrap().len(),64);
                            assert_eq!(item["artifactSetupCount"],u64::from(selected && item["symbol"]==symbol));
                        }
                        eprintln!("{algorithm} study cutoff={cutoff} coverage={coverage} totals={totals}");
                    }
                    let mut incomplete=(*both).clone();
                    incomplete.instruments[1].symbol="MISSING".into();
                    assert_eq!(Arc::new(incomplete).directional_result(48840,&market_url,"fixture",&cancel).await.unwrap_err(),"instrument_not_found");
                    budget.assert_compute_released();
                    // Interrupt the second acquisition. Only its pending reservation may remain.
                    let (tx,mut rx)=tokio::sync::mpsc::channel(1);
                    let (gated,server)=market_fixture(None,false,Some(tx),false,true).await;
                    let stop=CancellationToken::new();
                    let run=both.directional_result(48840,&gated,"fixture",&stop);
                    let interrupt=async {
                        let first=rx.recv().await.unwrap();
                        let bytes=budget.io_reservation();
                        assert!(bytes>0);
                        first.send(()).unwrap();
                        let second=rx.recv().await.unwrap();
                        assert_eq!(budget.io_reservation(),bytes);
                        stop.cancel();
                        let _=second.send(());
                    };
                    let (failed,())=timeout(bound,async {tokio::join!(run,interrupt)}).await.unwrap();
                    server.abort();
                    let _=server.await;
                    assert_eq!(failed.unwrap_err(),"study_actual_cancelled");
                    budget.assert_compute_released();
                    // With no selection context the one-minute window still needs the entire detector prefix.
                    let mut edge=(*source).clone();
                    edge.research_period_end_unix=Some(18720);
                    edge.start_unix=18720.0;
                    edge.selection_from_open_unix=18660;
                    edge.analytics.cluster_enabled=false;
                    let edge=Arc::new(edge);
                    assert!(edge.clone().directional_setups(0,18660,&market_url,"fixture",&cancel,&mut Default::default()).await.unwrap().is_none());
                    let actual=edge.directional_setups(0,18720,&market_url,"fixture",&cancel,&mut Default::default()).await.unwrap().unwrap();
                    assert_eq!((actual.snapshot.canonical_start,actual.raw_count,actual.excluded),(0,1,0));
                    let ordinary=oracle(18660,18720).await;
                    assert_eq!(json!(actual.events),json!(ordinary));
                    drop(actual);
                    cancel.cancel();
                    assert_eq!(source.clone().directional_setups(0,12720,&market_url,"fixture",&cancel,&mut Default::default()).await.err(),Some("study_actual_cancelled"));
                    assert_eq!(data["eligibility"]["eligible"],false);
                    crate::study_actual::model::source(&pool,id,"admin",48900).await.unwrap();
                    let configure=async |enabled:bool,revision:i64| client.put(format!("{url}/actual/continuous?algorithmId={algorithm}")).header("x-api-key","fixture")
                        .json(&json!({"enabled":enabled,"fromDate":"1970-01-01","timeZone":"UTC","revision":revision})).send().await.unwrap();
                    let report=&data["originalReport"];
                    assert_eq!(report["researchPeriodEndUnix"],saved.spec["toUnix"],"{algorithm}: {}",data["originalReportUnavailableReason"]);
                    let days=report["display"]["daily"].as_array().unwrap();
                    assert_eq!(days.len(),1);
                    for key in ["closedCount","tpCount","slCount"] {
                        assert_eq!(days[0][key],cell[key]);
                        assert_eq!(snapshot[key],cell[key]);
                    }
                    let mean=&cell["riskExpectancy"];
                    assert_eq!(&days[0]["meanR"],mean);
                    assert_eq!(&report["originalEndpoint"]["decisionR"]["value"],mean);
                    for key in ["meanR","decisionR","selectedObjectiveR"] {assert_eq!(&snapshot[key],mean);}
                    let response=client.get(format!("{url}/{id}/presentation.png?revision=1")).header("x-api-key","fixture")
                        .send().await.unwrap().error_for_status().unwrap();
                    assert_eq!(response.headers()["content-type"],"image/png");
                    let png=response.bytes().await.unwrap();
                    assert!(png.starts_with(b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR"));
                    assert_eq!(&png[16..24],&[0,0,3,132,0,0,1,64]);
                    assert!(png.ends_with(b"IEND\xaeB`\x82"));
                    let digest=format!("{:x}",Sha256::digest(&png));
                    assert_eq!(snapshot["pngSha256"],digest);
                    eprintln!("{algorithm} study={id} queued -> completed {side} {frames:?} baseline={baseline} winning shift={shift} TP/SL={}/{} mean={mean} cutoff={} png={} sha256={digest}",
                        cell["tpPct"],cell["slPct"],snapshot["observationCutoff"],png.len());
                    assert!(png_hashes.insert(digest));
                    // Private staging only: real claimed jobs, no refresh endpoint or publication.
                    use setups_db::study_actual as actual_db;
                    use crate::study_actual::model::Source;
                    let stop=CancellationToken::new();
                    for cutoff in [6900,48720,48840] {
                        let name=format!("stage-{id}-{cutoff}");
                        let admission=actual_db::admit(&pool,actual_db::Request {
                            owner:"admin",study:id,job:&name,start:source.execution_started_at,cutoff,
                            source:&json!(&*source),identity:&source.source_identity,work:cutoff/60,limits:&Default::default(),
                        }).await.unwrap();
                        assert!(matches!(admission,actual_db::Admission::Created(_)),"{admission:?}");
                        let job=actual_db::claim(&pool,1).await.unwrap().unwrap();
                        let stage=async |j:&actual_db::Job| Source::stage_directional(&pool,j,&market_url,"fixture",&stop,&mut Default::default()).await;
                        let mut wrong=job.clone();
                        wrong.source["tpPct"]=json!(99);
                        assert_eq!(stage(&wrong).await.unwrap_err(),"study_actual_source_invalid");
                        for mut stale in [job.clone(),job.clone(),job.clone(),job.clone()].into_iter().enumerate() {
                            match stale.0 {0=>stale.1.token+=1,1=>stale.1.revision+=1,2=>stale.1.cutoff+=60,_=>stale.1.job_id.push('x')}
                            assert_eq!(stage(&stale.1).await.unwrap_err(),"study_actual_fence_lost");
                        }
                        let staged=stage(&job).await.unwrap();
                        let result=staged.result();
                        budget.assert_compute_released();
                        assert_eq!(stage(&job).await.unwrap_err(),"study_actual_fence_lost");
                        let (batch,run,events,rows):(i32,i32,Value,Value)=sqlx::query_as("select r.batch_id,r.id,r.setups,
                            coalesce((select jsonb_agg(s.row_data) from study_actual_setups s where s.run_id=r.id and s.revision=$2),'[]'::jsonb)
                            from replay_runs r where actual_study_id=$1 and actual_revision=$2 and actual_job_id=$3 and symbol=$4 and origin='study_actual'")
                            .bind(id).bind(job.revision).bind(&name).bind(symbol).fetch_one(&pool).await.unwrap();
                        let n=usize::from(cutoff>=48720);
                        assert_eq!(events.as_array().unwrap().len(),n);
                        assert_eq!(rows.as_array().unwrap().len(),n);
                        assert_eq!(result["totals"]["total"],n);
                        assert!(!actual_db::directional_stage_matches(&pool,&job,batch,1,n as i64+1).await.unwrap());
                        if n>0 {
                            assert_eq!(events[0]["algorithmId"],algorithm);
                            assert_eq!(events[0]["closeTimeUnix"],48720);
                            assert_eq!(rows[0]["setupTimeUnix"],48720);
                            assert_eq!(rows[0]["direction"],side);
                            assert_eq!(rows[0]["observedThroughUnix"],cutoff);
                            assert_eq!(rows[0]["status"],if cutoff==48720 {"no_data"} else if side=="long" {"tp"} else {"sl"});
                            assert_eq!(rows[0]["riskReturn"],result["totals"]["meanR"]);
                        }
                        assert!(actual_db::page(&pool,"admin",id,job.revision,0,20).await.unwrap().is_none());
                        assert!(setups_db::runs::get_replay_batch(&pool,batch.into()).await.unwrap().is_none());
                        assert!(setups_db::runs::get_run_full(&pool,run.into()).await.unwrap().is_none());
                        let head=actual_db::get(&pool,"admin",id).await.unwrap().unwrap();
                        assert_eq!(head["status"],"running");
                        assert!(head["totals"].is_null() && head["report"].is_null() && head["last_setup_close_unix"].is_null());
                        eprintln!("{algorithm} staged revision={} cutoff={cutoff} hidden rows={n} totals={}",job.revision,result["totals"]);
                        actual_db::fail(&pool,&job,"fixture_cleanup").await.unwrap();
                    }
                    assert_eq!(sqlx::query("delete from study_actualizations where study_id=$1 and status='failed' and batch_id is null")
                        .bind(id).execute(&pool).await.unwrap().rows_affected(),1);
                    {
                        let settings=configure(true,1).await.error_for_status().unwrap().json::<Value>().await.unwrap();
                        assert_eq!(settings["enabled"],true);
                        sqlx::query("update study_actual_continuous set next_due_at=to_timestamp(0) where algorithm_id=$1")
                            .bind(algorithm).execute(&pool).await.unwrap();
                        let mut ticket=actual_db::continuous::next(&pool).await.unwrap().unwrap();
                        assert_eq!(ticket.candidates[0].study,id);
                        // The historical market fixture ends at this closed minute.
                        ticket.cutoff=48900;
                        let state=crate::replay::ReplayState {pool:pool.clone(),market_url:market_url.clone(),market_key:"fixture".into(),
                            auth:Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),limits:Default::default()};
                        crate::study_actual::schedule_ticket(&state,ticket).await.unwrap();
                        let job=actual_db::claim(&pool,1).await.unwrap().expect("automatic job");
                        assert_eq!(job.study,id);
                        let stage=Source::stage_directional(&pool,&job,&market_url,"fixture",&stop,&mut Default::default()).await.unwrap();
                        stage.publish(&pool,&stop).await.unwrap();
                        let result=client.get(format!("{url}/{id}/actual")).header("x-api-key","fixture").send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
                        assert_eq!(result["status"],"completed");
                        assert_eq!(result["meanR"],if side=="long" {json!(1.8)} else {json!(-1.0)});
                        assert!(sqlx::query_scalar::<_,bool>("select exists(select from study_actualizations a join study_actual_continuous c on c.owner_id=a.owner_id and c.cursor_study_id=a.study_id where a.study_id=$1 and a.request_origin='automatic' and c.algorithm_id=$2 and a.reserved_bytes=0)")
                            .bind(id).bind(algorithm).fetch_one(&pool).await.unwrap());
                        configure(false,settings["revision"].as_i64().unwrap()).await.error_for_status().unwrap();
                    }
                    let mut pair=body.clone();
                    let mut second=pair["instruments"][0].clone();
                    second["symbol"]=json!(if side=="long" {"DEF"} else {"ABC"});
                    pair["instruments"].as_array_mut().unwrap().push(second);
                    let queued=post(&pair).await.error_for_status().unwrap().json::<Value>().await.unwrap();
                    let pair_id=queued["id"].as_i64().unwrap();
                    loop {
                        let detail=client.get(format!("{url}/{pair_id}")).header("x-api-key","fixture").send().await.unwrap()
                            .error_for_status().unwrap().json::<Value>().await.unwrap();
                        match detail["status"].as_str() {
                            Some("completed") if detail["currentPresentation"]["status"]=="available" => break,
                            Some("queued"|"running"|"completed") => tokio::time::sleep(Duration::from_millis(25)).await,
                            _=>panic!("pair {algorithm}: {}",detail["error"]),
                        }
                    }
                    interrupted_directional_stage(&pool,pair_id,symbol,side).await;
                    publish_directional_stage(&pool,pair_id,side,&url,&market_url).await;
                }
                assert_eq!(sqlx::query_as::<_,(i64,i64)>("select count(*), count(*) filter (where spec->>'algorithmVersion'='2' and status='completed') from optimization_studies").fetch_one(&pool).await.unwrap(),(7,2));
                assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from study_actualizations").fetch_one(&pool).await.unwrap(),2);
                // Unrelated default schedules can become due during the HTTP scenarios.
                sqlx::query("update study_actual_continuous set next_due_at=now()+interval '1 hour' where algorithm_id in ('price_volume_spike','price_drop_volume_spike')")
                    .execute(&pool).await.unwrap();
                assert!(setups_db::study_actual::continuous::next(&pool).await.unwrap().is_none());
            }
        })).catch_unwind().await;
        server.abort();
        let shutdown=timeout(bound,async {
            runtime.stop().await;
            while setups_db::optimization::runtime_owned(&pool).await.unwrap() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await;
        market.abort();
        let _=tokio::join!(server,market);
        timeout(bound,pool.close()).await.unwrap();
        shutdown.expect("runtime did not release its advisory lock");
        outcome.unwrap_or_else(|e|std::panic::resume_unwind(e)).expect("automatic triangle execution timed out");
    }

    async fn publish_directional_stage(pool: &sqlx::PgPool, id: i64, side: &str, url: &str, market: &str) {
        use crate::study_actual::model::{original_source,Source};
        use setups_db::{runs,study_actual as db};
        use serde_json::Value;
        use sha2::{Digest,Sha256};
        let client=reqwest::Client::new();
        let get=async |suffix:&str| client.get(format!("{url}/{id}{suffix}")).header("x-api-key","fixture").send().await.unwrap();
        let read=async |suffix:&str| get(suffix).await.error_for_status().unwrap().json::<Value>().await.unwrap();
        let original=async || sqlx::query_scalar::<_,String>("select jsonb_build_array(s.spec,s.result,to_jsonb(o))::text
            from optimization_studies s join study_manual_original_outcomes o on s.id=o.study_id where s.id=$1")
            .bind(id).fetch_one(pool).await.unwrap();
        let saved=original().await;
        let source=original_source(pool,id,"admin").await.unwrap();
        let stop=CancellationToken::new();
        let initial=read("").await["currentPresentation"]["snapshot"].clone();
        let mut previous=initial.clone();
        for (case,cutoff) in [("commit",48840),("rollback",48900),("mismatch",48900),("fence",48900)] {
            let name=format!("publish-{id}-{case}");
            assert!(matches!(db::admit(pool,db::Request {owner:"admin",study:id,job:&name,start:source.execution_started_at,
                cutoff,source:&json!(source),identity:&source.source_identity,work:1628,limits:&Default::default()}).await.unwrap(),db::Admission::Created(_)));
            let job=db::claim(pool,1).await.unwrap().unwrap();
            let stage=Source::stage_directional(pool,&job,market,"fixture",&stop,&mut Default::default()).await.unwrap();
            let expected=stage.result().clone();
            let batch=sqlx::query_scalar::<_,i32>("select batch_id from study_actualizations where study_id=$1").bind(id).fetch_one(pool).await.unwrap();
            let ids=sqlx::query_scalar::<_,i32>("select id from replay_runs where batch_id=$1 order by id").bind(batch).fetch_all(pool).await.unwrap();
            assert_eq!(ids.len(),2);
            let page=format!("/actual/setups?revision={}&hideGateFailed=false",job.revision);
            let hidden=async || {
                let detail=read("/actual").await;
                for key in ["report","counts","lastSetupAt","replayBatchId"] {assert!(detail[key].is_null(),"{key}");}
                assert_eq!(get(&page).await.status(),409);
                assert!(runs::get_replay_batch(pool,batch.into()).await.unwrap().is_none());
                for &run in &ids {assert!(runs::get_run_full(pool,run.into()).await.unwrap().is_none());}
            };
            hidden().await;
            assert_eq!(read("").await["currentPresentation"]["snapshot"],previous);
            if case=="rollback" {
                sqlx::raw_sql("create function reject_actual_commit() returns trigger language plpgsql as $$begin
                    if new.status='completed' and exists(select 1 from study_current_presentations where study_id=new.study_id and (snapshot->>'sourceRevision')::bigint=new.revision) then
                    raise exception 'rollback after presentation'; end if; return new; end$$;
                    create trigger reject_actual_commit before update on study_actualizations for each row execute function reject_actual_commit()")
                    .execute(pool).await.unwrap();
            } else if case=="mismatch" {
                assert_eq!(sqlx::query("update study_actual_setups set row_data=jsonb_set(row_data,'{riskReturn}','99') where study_id=$1 and revision=$2")
                    .bind(id).bind(job.revision).execute(pool).await.unwrap().rows_affected(),1);
            } else if case=="fence" {db::fail(pool,&job,"fixture_fence").await.unwrap();}
            let outcome=stage.publish(pool,&stop).await;
            crate::resources::ComputeBudget::process().assert_compute_released();
            if case=="commit" {
                outcome.unwrap();
                let detail=read("/actual?timeZone=UTC").await;
                assert_eq!(detail["status"],"completed");
                assert_eq!(detail["counts"],expected["totals"]);
                assert_eq!(detail["lastSetupAt"],expected["lastSetupAt"]);
                assert_eq!(detail["replayBatchId"],batch);
                assert_eq!(detail["report"]["actual"]["daily"],expected["daily"]);
                assert_eq!(detail["report"]["observedThroughUnix"],cutoff);
                assert_eq!(detail["report"]["coverage"],expected["coverage"]);
                assert_eq!(detail["report"]["provenance"]["manifest"],expected["provenance"]["manifest"]);
                let rows=read(&page).await;
                assert_eq!(rows["total"],1);
                assert_eq!(rows["setups"][0]["riskReturn"],detail["meanR"]);
                assert_eq!(rows["setups"][0]["setupTimeUnix"],48720);
                assert_eq!(runs::get_replay_batch(pool,batch.into()).await.unwrap().unwrap().setup_count,1);
                for (i,&run) in ids.iter().enumerate() {
                    let r=runs::get_run_full(pool,run.into()).await.unwrap().unwrap();
                    assert_eq!(r.setup_count,i64::from(i==0));
                    assert_eq!(r.params,source.params);
                    assert_eq!(r.to_ts.timestamp(),cutoff);
                    assert_eq!(r.actual_revision,Some(job.revision));
                }
                previous=read("").await["currentPresentation"]["snapshot"].clone();
                assert_eq!(previous["sourceRevision"],job.revision);
                assert_eq!(previous["revision"],2);
                assert_eq!(previous["observationCutoff"],cutoff);
                for key in ["sourceIdentity","originalSnapshotHash","tpPct","slPct"] {assert_eq!(previous[key],initial[key]);}
                assert_eq!(previous["closedCount"],2);
                assert!((previous["meanR"].as_f64().unwrap()-if side=="long" {1.8} else {0.3}).abs()<1e-12);
                assert_eq!(previous["tpCount"],if side=="long" {2} else {1});
                assert_eq!(previous["slCount"],if side=="long" {0} else {1});
            } else {
                if case=="rollback" {
                    sqlx::raw_sql("drop trigger reject_actual_commit on study_actualizations; drop function reject_actual_commit()")
                        .execute(pool).await.unwrap();
                    assert_eq!(outcome.unwrap_err(),"study_actual_storage_unavailable");
                    assert_eq!(read("/actual").await["status"],"running");
                    hidden().await;
                    db::fail(pool,&job,"fixture_cleanup").await.unwrap();
                } else {
                    assert_eq!(outcome.unwrap_err(),"study_actual_fence_lost");
                    if case=="mismatch" {
                        hidden().await;
                        db::fail(pool,&job,"fixture_mismatch").await.unwrap();
                    }
                }
                hidden().await;
                assert_eq!(read("").await["currentPresentation"]["snapshot"],previous);
            }
            let png=get("/presentation.png?revision=2").await.error_for_status().unwrap().bytes().await.unwrap();
            assert!(png.starts_with(b"\x89PNG\r\n\x1a\n"));
            assert_eq!(format!("{:x}",Sha256::digest(&png)),previous["pngSha256"]);
            assert!(original().await==saved);
            eprintln!("{side} {case} rev={} actual={} combined={} png={}",job.revision,expected["totals"]["meanR"],previous["meanR"],previous["pngSha256"]);
        }
        use crate::study_actual::{start_actual_runtime,start_lost_ack_fixture};
        use std::sync::Arc;
        let (tx,mut requests)=tokio::sync::mpsc::channel(1);
        let (market_url,server)=market_fixture(None,false,Some(tx),false,true).await;
        let state=Arc::new(crate::replay::ReplayState {pool:pool.clone(),market_url,market_key:"fixture".into(),
            auth:Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),limits:Default::default()});
        for (case,revision) in [("normal",5),("lost_ack",6),("drop",7)] {
            let refresh=async |prefix:&str,body:Value,status:u16| {
                let base=url.strip_suffix("/v1/optimization-studies").unwrap();
                let response=client.post(format!("{base}{prefix}/v1/optimization-studies/{id}/actual/refresh"))
                    .header("x-api-key","fixture").json(&body).send().await.unwrap();
                let code=response.status();
                let dto=response.json::<Value>().await.unwrap();
                assert_eq!(code,status,"{dto}");
                dto
            };
            if case=="lost_ack" {
                let prior=read("/actual").await;
                let rows=read("/actual/setups?revision=5").await;
                assert_eq!(refresh("/limited",json!({}),429).await["error"],"resource_limit");
                assert_eq!(refresh("/expired",json!({}),422).await["reason"],"study_actual_period_budget_exceeded");
                assert_eq!(refresh("",json!({"direction":"long"}),400).await["error"],"invalid_body");
                let winner=sqlx::query_scalar::<_,String>("select result::text from optimization_studies where id=$1").bind(id).fetch_one(pool).await.unwrap();
                sqlx::query("update optimization_studies set result=result #- '{best,params,timeframes}' where id=$1").bind(id).execute(pool).await.unwrap();
                assert_eq!(refresh("",json!({}),422).await["reason"],"winning_parameters_unavailable");
                sqlx::query("update optimization_studies set result=$2::text::jsonb where id=$1").bind(id).bind(winner).execute(pool).await.unwrap();
                assert_eq!(read("/actual").await,prior);
                assert_eq!(read("/actual/setups?revision=5").await,rows);
                assert_eq!(read("").await["currentPresentation"]["snapshot"],previous);
            }
            let accepted=refresh("",json!({}),202).await;
            assert_eq!(accepted["revision"],revision);
            assert_eq!(accepted["status"],"queued");
            assert_eq!(accepted["observedThroughUnix"],48900);
            let name=accepted["jobId"].as_str().unwrap().to_owned();
            let (work,inputs,origin):(i64,Value,String)=sqlx::query_as("select work_minutes,source->'canonicalInputs',request_origin from study_actualizations where study_id=$1").bind(id).fetch_one(pool).await.unwrap();
            assert_eq!(work,1630);
            assert_eq!(origin,"manual");
            assert_eq!(inputs,if side=="long" {json!([[42,0],[43,0]])} else {json!([[43,0],[42,0]])});
            assert_eq!(refresh("",json!({}),409).await["actual"]["jobId"],name);
            let (confirmed,mut ack)=tokio::sync::mpsc::channel(1);
            let runtime=if case=="lost_ack" {start_lost_ack_fixture(state.clone(),name.clone(),confirmed).await.unwrap()}
                else {start_actual_runtime(state.clone(),1).await.unwrap()};
            requests.recv().await.unwrap().send(()).unwrap();
            let second=requests.recv().await.unwrap();
            let running=read("/actual").await;
            let busy=refresh("",json!({}),409).await;
            assert_eq!(busy["error"],"study_actual_busy");
            assert_eq!(busy["actual"]["jobId"],name);
            assert_eq!(busy["actual"]["revision"],revision);
            assert_eq!(running["jobId"],name);
            assert_eq!(running["revision"],revision);
            assert_eq!(running["status"],"running");
            assert_eq!(running["stage"],"acquiring");
            assert_eq!(running["progress"]["instrumentsDone"],1);
            assert_eq!(running["progress"]["evaluatedSetups"],1);
            assert!(running["report"].is_null());
            assert_eq!(read("").await["currentPresentation"]["snapshot"],previous);
            if case=="drop" {
                assert!(crate::resources::ComputeBudget::process().io_reservation()>0);
                drop(runtime);
            } else {
                second.send(()).unwrap();
                if case=="lost_ack" {
                    let job=ack.recv().await.unwrap();
                    assert_eq!((job.study,job.revision,job.cutoff),(id,revision,48900));
                    assert_eq!(job.identity,source.source_identity);
                    assert_eq!(job.job_id,name);
                    let mut wrong=job.clone();
                    wrong.identity.push('x');
                    assert!(!db::settle_directional(pool,&wrong,"stale").await.unwrap());
                }
                loop {
                    let head=read("/actual").await;
                    if head["status"]!="running" {
                        assert_eq!(head["status"],"completed","{}",head["error"]);
                        assert_eq!(head["progress"]["instrumentsDone"],2);
                        assert_eq!(head["meanR"],if side=="long" {json!(1.8)} else {json!(-1.0)});
                        assert_eq!(head["observedThroughUnix"],48900);
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                runtime.stop().await;
            }
            while sqlx::query_scalar::<_,bool>("select exists(select 1 from pg_locks where locktype='advisory' and objid=$1::bigint::oid and granted)")
                .bind(db::RUNTIME_LOCK).fetch_one(pool).await.unwrap() {tokio::task::yield_now().await;}
            crate::resources::ComputeBudget::process().assert_compute_released();
            assert!(requests.try_recv().is_err());
            let head=db::get(pool,"admin",id).await.unwrap().unwrap();
            assert_eq!(head["reserved_bytes"],0);
            assert_eq!(head["revision"],revision);
            assert_eq!(head["source_identity"],source.source_identity);
            let current=read("").await["currentPresentation"]["snapshot"].clone();
            if case=="drop" {
                assert_eq!(head["error"]["code"],"study_actual_interrupted_by_shutdown");
                assert_eq!(current,previous);
                assert_eq!(sqlx::query_as::<_,(i64,i64,i64)>("select (select count(*) from replay_batches where actual_study_id=$1),
                    (select count(*) from replay_runs where actual_study_id=$1),(select count(*) from study_actual_setups where study_id=$1)")
                    .bind(id).fetch_one(pool).await.unwrap(),(0,0,0));
            } else {
                assert_eq!(current["sourceRevision"],revision);
                assert_eq!(current["revision"],revision-2);
                assert_eq!(current["observationCutoff"],48900);
                assert_eq!(current["sourceIdentity"],source.source_identity);
                previous=current;
            }
            assert!(original().await==saved);
            eprintln!("dispatcher {side} {case} revision={revision} status={} progress={} presentation={}",head["status"],head["progress"],previous["revision"]);
        }
        server.abort();
        let _=server.await;
        assert_eq!(sqlx::query("delete from study_actualizations where study_id=$1 and status='failed' and batch_id is null")
            .bind(id).execute(pool).await.unwrap().rows_affected(),1);
    }

    async fn interrupted_directional_stage(pool: &sqlx::PgPool, id: i64, symbol: &str, side: &str) {
        use crate::study_actual::{fixture_actual_owner, model, start_actual_runtime};
        use setups_db::{runs, study_actual as db};
        use sqlx::Connection;
        use std::sync::Arc;
        let source=model::original_source(pool,id,"admin").await.unwrap();
        assert_eq!(source.instruments.len(),2);
        assert_eq!(source.instruments[0].symbol,symbol);
        let original=async || sqlx::query_scalar::<_,String>("select jsonb_build_array(s.spec,s.result,to_jsonb(o),to_jsonb(p))::text
            from optimization_studies s join study_manual_original_outcomes o on o.study_id=s.id
            join study_current_presentations p on p.study_id=s.id where s.id=$1 and s.owner_id='admin'")
            .bind(id).fetch_one(pool).await.unwrap();
        let before=original().await;
        let (tx,mut rx)=tokio::sync::mpsc::channel(1);
        let (url,server)=market_fixture(None,false,Some(tx),false,true).await;
        let state=Arc::new(crate::replay::ReplayState {pool:pool.clone(),market_url:url.clone(),market_key:"fixture".into(),
            auth:Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),limits:Default::default()});
        let mut owner=fixture_actual_owner(&state).await;
        let pid=async || sqlx::query_scalar::<_,i32>("select pid from pg_locks where locktype='advisory' and classid=0
            and objid=$1::bigint::oid and objsubid=1 and granted and database=(select oid from pg_database where datname=current_database())")
            .bind(db::RUNTIME_LOCK).fetch_optional(pool).await.unwrap();
        let old=pid().await.unwrap();
        let name=format!("interrupted-{id}");
        assert!(matches!(db::admit(pool,db::Request {owner:"admin",study:id,job:&name,start:source.execution_started_at,
            cutoff:48840,source:&json!(source),identity:&source.source_identity,work:1628,limits:&Default::default()}).await.unwrap(),db::Admission::Created(_)));
        let job=db::claim_owned(&mut owner,1).await.unwrap().unwrap();
        assert_eq!(job.study,id);
        let cancel=CancellationToken::new();
        let budget=crate::resources::ComputeBudget::process();
        let mut tasks=Default::default();
        let writer=model::Source::stage_directional(pool,&job,&url,"fixture",&cancel,&mut tasks);
        let restart=async {
            let first=rx.recv().await.unwrap();
            let bytes=budget.io_reservation();
            assert!(bytes>0);
            first.send(()).unwrap();
            let second=rx.recv().await.unwrap();
            assert_eq!(budget.io_reservation(),bytes);
            // Independent pool read while the original writer is blocked in instrument two.
            let (batch,run,status):(i32,i32,String)=sqlx::query_as("select b.id,r.id,s.row_data->>'status'
                from replay_batches b join replay_runs r on r.batch_id=b.id join study_actual_setups s on s.run_id=r.id
                where b.actual_study_id=$1 and b.actual_revision=$2 and b.actual_job_id=$3 and b.instrument_count=2
                and r.symbol=$4 and jsonb_array_length(r.setups)=1 and s.signal_close_unix=48720 and s.row_data->>'direction'=$5")
                .bind(id).bind(job.revision).bind(&name).bind(symbol).bind(side).fetch_one(pool).await.unwrap();
            assert_eq!(status,if side=="long" {"tp"} else {"sl"});
            let hidden=async || {
                assert!(db::page(pool,"admin",id,job.revision,0,20).await.unwrap().is_none());
                assert!(runs::get_replay_batch(pool,batch.into()).await.unwrap().is_none());
                assert!(runs::get_run_full(pool,run.into()).await.unwrap().is_none());
                let head=db::get(pool,"admin",id).await.unwrap().unwrap();
                assert!(head["report"].is_null() && head["totals"].is_null() && head["last_setup_close_unix"].is_null());
                head
            };
            let running=hidden().await;
            assert_eq!(running["status"],"running");
            assert_eq!(running["reserved_bytes"],db::RESERVED_BYTES);
            assert!(db::directional_stage_matches(pool,&job,batch,1,1).await.unwrap());
            owner.close().await.unwrap();
            while pid().await.is_some() { tokio::task::yield_now().await; }
            let next=start_actual_runtime(state,1).await.unwrap();
            let new=pid().await.unwrap();
            assert_ne!(old,new);
            let failed=hidden().await;
            assert_eq!(failed["status"],"failed");
            assert_eq!(failed["error"]["code"],"study_actual_interrupted_by_restart");
            assert_eq!(failed["revision"],job.revision);
            assert_eq!(failed["job_id"],name);
            assert_eq!(failed["token"],job.token+1);
            assert_eq!(failed["reserved_bytes"],0);
            assert!(failed["batch_id"].is_null());
            assert!(!db::directional_stage_matches(pool,&job,batch,0,0).await.unwrap());
            eprintln!("{side} study={id} owner={old}->{new} token={}->{} first={symbol}/{status} pending={bytes} reserved={}->0",job.token,job.token+1,db::RESERVED_BYTES);
            second.send(()).unwrap();
            (next,failed)
        };
        let (result,(next,failed))=tokio::join!(writer,restart);
        assert_eq!(result.unwrap_err(),"study_actual_fence_lost");
        budget.assert_compute_released();
        assert_eq!(db::get(pool,"admin",id).await.unwrap().unwrap(),failed);
        assert_eq!(sqlx::query_as::<_,(i64,i64,i64)>("select (select count(*) from replay_batches where actual_study_id=$1),
            (select count(*) from replay_runs where actual_study_id=$1),(select count(*) from study_actual_setups where study_id=$1)")
            .bind(id).fetch_one(pool).await.unwrap(),(0,0,0));
        assert!(original().await==before,"Original or presentation changed");
        next.stop().await;
        while pid().await.is_some() { tokio::task::yield_now().await; }
        server.abort();
        let _=server.await;
        assert_eq!(sqlx::query("delete from study_actualizations where study_id=$1 and status='failed' and batch_id is null")
            .bind(id).execute(pool).await.unwrap().rows_affected(),1);
    }

    #[tokio::test]
    #[ignore = "requires fresh triangle_pause_test on native-http-admission Unix socket"]
    async fn triangle_directional_pg_pause_restart_play() {
        use crate::optimization::{OptimizationHandle, OptimizationState, native_http_admission_tests::isolated_pool, optimization_router, start_optimization_runtime};
        use axum::{body::{Body, to_bytes}, http::Request};
        use serde_json::Value;
        use setups_db::optimization::{get, runtime_owned};
        use std::{sync::Arc, time::Duration};
        use tower::ServiceExt;

        let pool = isolated_pool("triangle_pause_test").await;
        let config = crate::config::OptimizationConfig { batch_size: 2, max_snapshot_bytes: 8 << 20, ..Default::default() };
        let (gate, mut reads) = tokio::sync::mpsc::channel(1);
        let (url, market) = mock_market(None, false, Some(gate)).await;
        let start = async || start_optimization_runtime(pool.clone(), url.clone(), "fixture".into(), config.clone()).await.unwrap();
        let post = async |runtime: &OptimizationHandle, path: &str, body: Value| {
            let app = optimization_router(Arc::new(OptimizationState {
                pool: pool.clone(), auth: Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),
                config: config.clone(), notify: runtime.notify.clone(), available: runtime.available.clone(),
            }));
            let req = Request::post(format!("/v1/optimization-studies{path}"))
                .header("x-api-key", "fixture").header("content-type", "application/json")
                .body(Body::from(body.to_string())).unwrap();
            let response = app.oneshot(req).await.unwrap();
            let status = response.status();
            let record: Value = serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap();
            assert_eq!(status, 202, "{record}");
            record
        };
        let wait = async |id: i64, target: &str| loop {
            let record = get(&pool, id).await.unwrap().unwrap();
            if record.status == target { break record; }
            assert!(matches!(record.status.as_str(), "queued" | "running" | "pausing"), "{id}: {} {:?}", record.status, record.error);
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let checkpoint = async |id: i64| sqlx::query_as::<_, (i64, i64, Value, Vec<u8>)>(
            "select manual_execution_epoch, manual_spent_ms, snapshot_manifest, checkpoint from optimization_studies s
             join manual_runtime_artifacts a on a.study_id=s.id where s.id=$1 and status='paused' and not manual_execution_reserved
             and checkpoint_sequence=0 and checkpoint_hash=encode(sha256(checkpoint),'hex')")
            .bind(id).fetch_one(&pool).await.unwrap();

        tokio::time::timeout(Duration::from_secs(20), async {
            let first = start().await;
            let mut paused = Vec::new();
            for (algorithm, side, symbol, frames) in [
                ("triangles_bullish", "long", "ABC", ["2m", "1m"]),
                ("triangles_bearish", "short", "DEF", ["1m", "2m"]),
            ] {
                let mut body = json!(fixture().1);
                body["algorithmId"] = json!(algorithm);
                body["direction"] = json!(side);
                body["instruments"][0]["symbol"] = json!(symbol);
                body["algorithmParams"]["timeframes"] = json!(frames);
                body["fromUnix"] = json!(48720);
                body["toUnix"] = json!(48780);
                body["maxTrials"] = json!(2);
                body["analyticsSearch"] = json!({"timeShiftMinutes":[0,1]});
                let queued = post(&first, "", body).await;
                assert_eq!(queued["status"], "queued");
                let id = queued["id"].as_i64().unwrap();
                // Hold acquisition until Pause commits, before the first evaluation batch.
                let release = reads.recv().await.unwrap();
                let running = get(&pool, id).await.unwrap().unwrap();
                assert_eq!(running.status, "running");
                let rev = running.manual_control.unwrap().revision;
                let ack = post(&first, &format!("/{id}/pause"), json!({"expectedControlRevision":rev})).await;
                assert_eq!(ack["status"], "pausing");
                release.send(()).unwrap();
                let record = wait(id, "paused").await;
                assert_eq!(record.spec, running.spec);
                assert_eq!(record.spec["algorithmId"], algorithm);
                assert_eq!(record.spec["direction"], side);
                assert_eq!(record.spec["algorithmParams"]["timeframes"], json!(frames));
                let saved = checkpoint(id).await;
                assert_eq!(saved.2["version"],3);
                assert_eq!(setups_optimizer::triangle_checkpoint_sequence(&saved.3).unwrap(), 0);
                paused.push((id, record.spec, rev + 1, saved));
            }
            first.stop().await;
            while runtime_owned(&pool).await.unwrap() { tokio::time::sleep(Duration::from_millis(20)).await; }
            market.abort();
            assert!(market.await.unwrap_err().is_cancelled());
            let second = start().await;
            for (id, spec, rev, saved) in paused {
                assert_eq!(checkpoint(id).await, saved);
                let ack = post(&second, &format!("/{id}/play"), json!({"expectedControlRevision":rev})).await;
                assert_eq!(ack["id"], id);
                assert_eq!(ack["status"], "queued");
                let done = wait(id, "completed").await;
                assert_eq!(done.spec, spec);
                let result = done.result.unwrap();
                assert_eq!(result["progress"]["evaluatedCandidates"], 2);
                assert_eq!(result["best"]["params"]["timeframes"], spec["algorithmParams"]["timeframes"]);
                let (epoch, spent): (i64, i64) = sqlx::query_as("select manual_execution_epoch, manual_spent_ms from optimization_studies where id=$1")
                    .bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(epoch, saved.0 + 1);
                assert!(spent >= saved.1);
                eprintln!("{} study={id} paused -> restart -> queued -> completed epoch={epoch} market offline", spec["algorithmId"]);
            }
            assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from optimization_studies").fetch_one(&pool).await.unwrap(), 2);
            second.stop().await;
        }).await.expect("directional pause/restart/play timed out");
        pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires fresh triangle_frozen_continuous_test on native-http-admission socket"]
    async fn directional_continuous_frozen_pg_offline() {
        run_frozen_fixture(false);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires fresh triangle_actual_chain_test"]
    async fn directional_continuous_actual_pg() {
        run_frozen_fixture(true);
    }

    fn run_frozen_fixture(automatic_actual: bool) {
        // The combined debug fixture's poll frame alone uses ~1.8 MiB even when pinned.
        // Enlarge only its driver stack; runtime workers keep their normal stacks.
        let runtime = tokio::runtime::Handle::current();
        std::thread::Builder::new().stack_size(4 << 20).spawn(move || {
            runtime.block_on(Box::pin(directional_frozen_scenarios(automatic_actual)))
        }).unwrap().join().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires fresh triangle_browser_continuous_test and Chromium"]
    async fn triangle_browser_continuous_pg() {
        run_continuous_browser(ContinuousBrowser::Original).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires fresh triangle_geometry_config_test and Chromium"]
    async fn triangle_geometry_config_pg() {
        run_continuous_browser(ContinuousBrowser::ConfigureGeometry).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires fresh triangle_geometry_history_test and Chromium"]
    async fn triangle_geometry_history_pg() {
        run_continuous_browser(ContinuousBrowser::GeometryHistory).await;
    }

    enum ContinuousBrowser { Original, ConfigureGeometry, GeometryHistory }

    async fn run_continuous_browser(scenario: ContinuousBrowser) {
        use crate::continuous::{ContinuousRuntimeConfig,normalize_config};
        use crate::optimization::{OptimizationState,native_http_admission_tests::isolated_pool,optimization_router};
        use futures::FutureExt;
        use setups_db::continuous as db;
        use std::sync::{Arc,atomic::AtomicBool};
        use tokio::time::{Duration,timeout};
        let pool=isolated_pool(match scenario {
            ContinuousBrowser::Original => "triangle_browser_continuous_test",
            ContinuousBrowser::ConfigureGeometry => "triangle_geometry_config_test",
            ContinuousBrowser::GeometryHistory => "triangle_geometry_history_test",
        }).await;
        let history = matches!(scenario, ContinuousBrowser::GeometryHistory);
        let mut runtime=ContinuousRuntimeConfig::default();
        runtime.optimizer.max_working_bytes=32<<20;
        runtime.optimizer.max_snapshot_bytes=8<<30;
        let mut market=mixed_market().1;
        for instrument in &mut market.instruments { instrument.exchange="bybit".into(); }
        for (id,side,frequency,seconds) in [("triangles_bullish","long",0.6,120),("triangles_bearish","short",0.8,180)] {
            let mut params = json!(market.algorithm_params);
            if history {
                params.as_object_mut().unwrap().extend(json!({"multiScale":true,"useWicks":true,
                    "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":if side=="long" {1} else {2}}).as_object().unwrap().clone());
            }
            let config=serde_json::from_value(json!({"minMeanExpectancy":1.125,"lookbackDays":1.0/64.0,
                "minSetupsPerDay":[frequency],"adaptiveEnabled":false,"study":{"algorithmId":id,"algorithmVersion":if history {"2"} else {"1"},
                "direction":side,"seed":42,"maxSeconds":seconds,"maxTrials":2,"analyticsSearch":{"timeShiftMinutes":[0,1]},
                "tpLevels":[5,10],"slLevels":[5,10],"minClosedPerCell":1,"horizonMinutes":2,
                "instruments":market.instruments,"algorithmParams":params,"analyticsParams":market.analytics_params}})).unwrap();
            let config=normalize_config(config,id,&runtime.optimizer).unwrap();
            assert!(db::configure(&pool,db::ADMIN_OWNER,id,&json!(config),&[frequency]).await.unwrap());
        }
        let (market_url,market_server)=market_server(None,true,None,true).await;
        let auth=Arc::new(crate::auth::SessionAuth::new(&["fixture".into()]));
        let available=Arc::new(AtomicBool::new(true));
        let app=axum::Router::new()
            .merge(crate::controls::controls_router(Arc::new(crate::controls::ControlsState {pool:pool.clone(),auth:auth.clone(),
                market_url:market_url.clone(),market_key:"fixture".into()})))
            .merge(crate::continuous::continuous_router(Arc::new(crate::continuous::ContinuousState {pool:pool.clone(),auth:auth.clone(),
                config:runtime.clone(),notify:Arc::new(tokio::sync::Notify::new()),available:available.clone()})))
            .merge(optimization_router(Arc::new(OptimizationState {pool:pool.clone(),auth:auth.clone(),config:runtime.optimizer.clone(),
                notify:Arc::new(tokio::sync::Notify::new()),available})))
            .merge(crate::study_actual::study_actual_router(Arc::new(crate::replay::ReplayState {pool:pool.clone(),auth,
                market_url:market_url.clone(),market_key:"fixture".into(),limits:Default::default()})));
        let lifecycle_app=app.clone();
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base=format!("http://{}",listener.local_addr().unwrap());
        let server=tokio::spawn(async move {axum::serve(listener,app).await.unwrap()});
        let node=async |mode:&str| {
            let mut child=tokio::process::Command::new("node")
                .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../apps/web"))
                .args(["test/triangle-browser.mjs",&base,mode,if history {"2"} else {"1"}]).env_remove("TEST_DATABASE_URL")
                .kill_on_drop(true).spawn().expect("spawn triangle-browser.mjs");
            let status=match timeout(Duration::from_secs(110),child.wait()).await {
                Ok(status)=>status.unwrap(),Err(_)=>{child.kill().await.unwrap();panic!("triangle-browser.mjs {mode} timed out");}
            };
            assert!(status.success(),"triangle-browser.mjs {mode}: {status}");
        };
        let outcome=std::panic::AssertUnwindSafe(async {
            if matches!(scenario, ContinuousBrowser::ConfigureGeometry) {
                node("configure-geometry").await;
                assert!(sqlx::query_scalar::<_,bool>("select (select count(*) from continuous_processes
                    where status='stopped' and not desired_running and config#>>'{study,algorithmVersion}'='2'
                    and config#>>'{study,algorithmParams,minQuality}'=case algorithm_id when 'triangles_bullish' then '67' when 'triangles_bearish' then '73' end)=2
                    and not exists(select from adaptive_live_permissions where enabled)
                    and not exists(select from optimization_studies) and not exists(select from live_setups)")
                    .fetch_one(&pool).await.unwrap());
                return;
            }
            node("configure").await;
            let rows=sqlx::query_as::<_,(String,f64,i64,bool)>("select algorithm_id,(config->'minSetupsPerDay'->>0)::double precision,
                (config->'study'->>'maxSeconds')::bigint,desired_running from continuous_processes where owner_id='admin' order by algorithm_id")
                .fetch_all(&pool).await.unwrap();
            assert_eq!(rows,vec![("triangles_bearish".into(),0.9,180,true),("triangles_bullish".into(),0.7,120,true)]);
            let configured=sqlx::query_as::<_,(String,serde_json::Value)>("select algorithm_id,config from continuous_processes
                where owner_id='admin' order by algorithm_id").fetch_all(&pool).await.unwrap().into_iter().collect();
            background_queued_studies_started(&pool,&runtime,lifecycle_app,"fixture",configured,true).await;
            // Maintenance blocks new studies but the scheduler must still finish user Stops.
            let handle = crate::continuous::runtime::start_continuous_runtime(
                pool.clone(), market_url, "fixture".into(), runtime.clone(),
            ).await.unwrap();
            let result = std::panic::AssertUnwindSafe(node("profiles")).catch_unwind().await;
            timeout(Duration::from_secs(15),handle.stop()).await.expect("stop cleanup did not join");
            if let Err(panic) = result { std::panic::resume_unwind(panic); }
            assert_eq!(db::maintenance::status(&pool,db::ADMIN_OWNER).await.unwrap().state,"drained");
            assert_eq!(sqlx::query_as::<_,(i64,i64,i64)>("select
                (select count(*) from continuous_processes where status='stopped' and not desired_running and not pause_requested),
                (select count(*) from continuous_generations),
                (select count(*) from adaptive_profiles p join continuous_generations g on g.id=p.accepted_generation_id
                    join optimization_studies s on s.id=g.study_id where s.status='completed' and g.accepted)")
                .fetch_one(&pool).await.unwrap(),(2,2,2));
            assert_eq!(sqlx::query_as::<_,(i64,i64,i64)>("select (select count(*) from live_setups),
                (select count(*) from adaptive_notification_outbox),(select count(*) from telegram_delivery_outbox)")
                .fetch_one(&pool).await.unwrap(),(0,0,0));
        }).catch_unwind().await;
        server.abort();let _=server.await;
        market_server.abort();let _=market_server.await;
        pool.close().await;
        if let Err(panic)=outcome {std::panic::resume_unwind(panic);}
    }

    async fn directional_frozen_scenarios(automatic_actual: bool) {
        use crate::continuous::{ContinuousRuntimeConfig, frozen::{directional, identity}, normalize_config, runtime::acquire_directional_snapshot};
        use crate::resources::ComputeBudget;
        use setups_db::continuous::{self as db, scheduler, recovery};
        use std::sync::Arc;
        let pool = crate::optimization::native_http_admission_tests::isolated_pool(if automatic_actual {
            "triangle_actual_chain_test"
        } else { "triangle_frozen_continuous_test" }).await;
        let mut runtime = ContinuousRuntimeConfig::default();
        runtime.optimizer.max_working_bytes = 32 << 20;
        runtime.optimizer.max_snapshot_bytes = 8 << 30;
        let budget = ComputeBudget::new(0, 0, 64 << 20);
        let cancel = CancellationToken::new();
        let mut previous_gate = None;
        let mut previous_batch = None;
        let mut automatic_actualized = Vec::new();
        for ((id, side, losses, threshold, min_closed, expired, integrated), interrupt_search, unified, via_owner, acquisition, manual_retry) in [("triangles_bullish", "long"), ("triangles_bearish", "short")]
            .into_iter().flat_map(|(id, side)| [(0,1.125), (0,1.5), (1,1.125), (3,1.125), (1,1.5), (3,1.5)]
                .map(|(losses,threshold)| (id, side, losses, threshold, 1, false, false)).into_iter()
                .chain([(id, side, 0, 1.125, 2, false, false), (id, side, 0, 1.125, 1, true, false)])
                .chain([(1.125,1),(1.5,1),(1.125,2)].map(|(t,m)| (id,side,0,t,m,false,true)))
                .flat_map(|case| std::iter::once((case,false,false,false)).chain(case.6.then_some((case,false,true,false))))
                .chain([(false,false),(true,false),(true,true)].map(|(unified,owner)| ((id,side,0,1.125,1,false,true),true,unified,owner)))
                .map(|(case,interrupt,unified,owner)| (case,interrupt,unified,owner,None))
                .chain([false,true].map(|partial| ((id,side,0,1.125,1,false,false),false,false,false,Some(partial))))
                .chain([((id,side,0,1.125,1,false,false),false,true,false,None)])
                .chain([((id,side,0,1.125,1,false,false),false,false,true,None)])
                .map(|(case,interrupt,unified,owner,acquisition)| (case,interrupt,unified,owner,acquisition,false))
                .chain([((id,side,0,1.125,1,false,true),true,true,true,None,true)])) {
            if automatic_actual && !(integrated && !interrupt_search && !unified && threshold == 1.125 && min_closed == 1) {
                continue;
            }
            let owner = if automatic_actual { "admin" } else { id };
            let market = mixed_market().1;
            let config = serde_json::from_value(json!({
                "minMeanExpectancy":threshold,
                "lookbackDays":1.0/64.0,"minSetupsPerDay":[0.6],"adaptiveEnabled":false,
                "study":{"algorithmId":id,"algorithmVersion":"1","direction":side,"seed":42,"maxSeconds":120,
                    "maxTrials":2,"analyticsSearch":{"timeShiftMinutes":[0,1]},
                    "tpLevels":[5,10],"slLevels":[5,10],"minClosedPerCell":min_closed,"horizonMinutes":2,
                    "instruments":market.instruments,"algorithmParams":market.algorithm_params,"analyticsParams":market.analytics_params}
            })).unwrap();
            let config = normalize_config(config, id, &runtime.optimizer).unwrap();
            assert!(db::configure(&pool,owner,id,&json!(config),&[0.6]).await.unwrap());
            assert!(db::start(&pool,owner,id).await.unwrap());
            let lease = scheduler::claim_owner(&pool,"first").await.unwrap().unwrap();
            if via_owner && !interrupt_search {
                assert_eq!(lease.owner_id,id);
                assert_eq!(Box::pin(first_queued_study(&pool,&lease,&runtime)).await.algorithm_id,id);
                assert!(db::stop(&pool,owner,id).await.unwrap());
                scheduler::drain_stops(&pool,&lease).await.unwrap();
                scheduler::release(&pool,&lease).await.unwrap();
                continue;
            }
            let mut job = scheduler::prepare_next(&pool,&lease).await.unwrap().unwrap();
            assert_eq!(job.algorithm_id,id);
            // Pin only the disposable generation to the fixture's second-precision window.
            let start = chrono::DateTime::from_timestamp(48_937, 123_456_000).unwrap();
            job.spec["fromUnix"] = json!(47_587);
            job.spec["toUnix"] = json!(48_937);
            sqlx::query("update continuous_generations set spec=$2,execution_started_at=$3,observation_cutoff=48900,research_deadline=$4 where id=$1")
                .bind(job.generation_id).bind(&job.spec).bind(start).bind(start+chrono::Duration::seconds(120)).execute(&pool).await.unwrap();
            sqlx::query("update optimization_studies set spec=$2 where id=$1").bind(job.study_id).bind(&job.spec).execute(&pool).await.unwrap();
            let job = recovery::active_job(&pool,&lease).await.unwrap().unwrap();
            let offline = async |j: &scheduler::ChainJob, at, cancel: &CancellationToken, shutdown: &CancellationToken|
                crate::continuous::runtime::run_chain_fixture(&pool,j,"http://127.0.0.1:0",&runtime,cancel,shutdown,at).await;
            if interrupt_search && unified {
                assert_eq!(offline(&job,job.research_deadline.unwrap(),&cancel,&CancellationToken::new()).await.unwrap_err().code,"acquisition_timeout");
                ComputeBudget::process().assert_compute_released();
            }
            let (url, server) = mock_market(None,false,None).await;
            if let Some(partial) = acquisition {
                let shutdown = CancellationToken::new();
                let deadline = job.research_deadline.unwrap();
                if partial {
                    let binding = identity(&job);
                    let cap = 8 << 20;
                    assert!(db::frozen::reserve(&pool,&job,&binding,cap,runtime.max_runtime_bytes,runtime.max_database_bytes,
                        &runtime.replay_admission).await.unwrap().is_none());
                    db::frozen::write_chunk(&pool,&job,&binding,0,b"partial",cap).await.unwrap();
                }
                let mut stale = job.clone();
                stale.lease.token += 1;
                assert_eq!(offline(&stale,start,&cancel,&shutdown).await.unwrap_err().code,"frozen_input_storage");
                Box::pin(crate::continuous::runtime::ensure_directional_input(&pool,&job,&url,"fixture",&runtime,&cancel,&shutdown,start)).await.unwrap();
                server.abort(); let _ = server.await;
                let format:String=sqlx::query_scalar("select identity->>'inputFormat' from continuous_runtime_artifacts where generation_id=$1 and snapshot_manifest is not null")
                    .bind(job.generation_id).fetch_one(&pool).await.unwrap();
                assert_eq!(format,if partial {"directional-exact-1m-v2"} else {"directional-saved-frames-v3"});
                offline(&job,start,&cancel,&shutdown).await.unwrap();
                ComputeBudget::process().assert_compute_released();
                let read = async || sqlx::query_as::<_,(String,String,String,i64)>("select g.xmin::text,s.xmin::text,h.xmin::text,g.expectancy_artifact_id
                    from continuous_generations g join optimization_studies s on s.id=g.study_id
                    join adaptive_profile_handoffs h on h.generation_id=g.id and h.status='pending'
                    where g.id=$1 and s.id=$2 and g.research_deadline=$3 and g.status='completed' and g.accepted
                    and g.result->'recommendation'->>'direction'=$4 and g.result->'best'=s.result->'best'
                    and s.result->>'detectorPasses'='4' and s.result->'best'->>'trialIndex'=$5
                    and not exists(select 1 from continuous_runtime_artifacts where generation_id=g.id)")
                    .bind(job.generation_id).bind(job.study_id).bind(deadline).bind(side).bind(if side=="long" {"0"} else {"1"})
                    .fetch_one(&pool).await.unwrap();
                let saved = read().await;
                offline(&job,deadline+chrono::Duration::hours(1),&cancel,&shutdown).await.unwrap();
                assert_eq!(read().await,saved);
                ComputeBudget::process().assert_compute_released();
                assert!(db::stop(&pool,owner,id).await.unwrap());
                scheduler::drain_stops(&pool,&lease).await.unwrap();
                scheduler::release(&pool,&lease).await.unwrap();
                continue;
            }
            let input = Arc::new(acquire_directional_snapshot(&job,&runtime,&url,"fixture",&budget,&cancel).await.unwrap());
            server.abort(); let _ = server.await;
            let weak = Arc::downgrade(&input);
            let digest = |input: &crate::continuous::runtime::DirectionalSnapshot| ExactSnapshot::write_bound(
                &input.snapshots,&input.catalog,&input.spec,[0;32],&mut std::io::sink(),
                &setups_optimizer::FrozenInputCodecLimits { max_encoded_bytes: 8<<20, max_decoded_bytes: 8<<20, max_record_bytes:4096, max_records:10000 }).unwrap();
            let expected = digest(&input);
            if unified && !integrated {
                let mut frames=bundle_frames(&input.snapshots);
                let samples=mixed_market().0;
                for frame in &mut frames {
                    frame.target_unix=job.observation_cutoff;
                    frame.warmup_target_unix=job.observation_cutoff-720;
                    let end=job.observation_cutoff.div_euclid(120)*120;
                    let shift=end-960;
                    frame.warmup[0].start_unix=shift;
                    frame.ranges[0]=(0,shift,end);
                    for e in &mut frame.events {
                        e.open_at+=shift; e.close_at+=shift;
                        e.bar.as_mut().unwrap().open_at+=shift;
                        e.extrema=Some((e.open_at,e.open_at+60));
                    }
                    let sample=samples.iter().find(|s|s.instrument_id==frame.instrument_id).unwrap();
                    frame.warmup.push(setups_indicators::TriangleWarmupFrame{timeframe:"1m".into(),bars:400,start_unix:24000});
                    frame.ranges.push((1,24000,job.observation_cutoff));
                    frame.snapshot_tokens.push(frame.snapshot_tokens[0].clone());
                    for at in (24000..job.observation_cutoff).step_by(60) {
                        let r=&sample.rows[if at<48000 {1} else {((at-48000)/60) as usize}].1;
                        frame.events.push(triangle_frames::TriangleFrameEvent{frame_index:1,timeframe:"1m".into(),open_at:at,close_at:at+60,
                            bar:Some(setups_indicators::TriangleBar{open_at:at,open:r.open,high:r.high,low:r.low,close:r.close,volume:r.volume}),extrema:Some((at,at))});
                    }
                    frame.events.sort_by_key(|e|(e.close_at,e.frame_index));
                }
                directional::persist_versioned(&pool,&job,input,&runtime,&budget,&cancel,std::time::Duration::from_secs(5),Some(frames)).await.unwrap();
                scheduler::release(&pool,&lease).await.unwrap();
                let next=scheduler::claim_owner(&pool,"second").await.unwrap().unwrap();
                scheduler::recover_owner(&pool,&next).await.unwrap();
                let resumed=recovery::active_job(&pool,&next).await.unwrap().unwrap();
                assert!(directional::load(&pool,&resumed,&runtime,&budget,&cancel).await.is_err());
                let (restored,groups,hash)=directional::load_versioned(&pool,&resumed,&runtime,&budget,&cancel,true).await.unwrap();
                assert_eq!(digest(&restored),expected);
                assert_eq!(groups.len(),restored.snapshots.len());
                assert!(groups.iter().all(|f|f.events.len()==423));
                assert_eq!(hash.len(),64);
                drop((groups,restored));
                budget.assert_compute_released();
                let shutdown=CancellationToken::new();
                let exit=Box::pin(crate::continuous::runtime::directional_search_result(&pool,&resumed,&runtime,&budget,&cancel,&shutdown,start,None)).await.unwrap();
                let setups_optimizer::ContinuousSearchExit::Completed(out)=exit else {panic!("expected completed search")};
                let best=out.best.unwrap();
                assert_eq!(best.provenance.snapshot_hash,hash);
                let replay=Box::pin(crate::continuous::runtime::replay_directional_winner(&pool,&resumed,&runtime,&budget,&cancel,&shutdown)).await.unwrap();
                assert_eq!(replay.raw.provenance.snapshot_hash,hash);
                drop(replay);
                Box::pin(crate::continuous::runtime::run_and_finalize_directional_chain(&pool,&resumed,&runtime,&budget,&cancel,&shutdown,start)).await.unwrap();
                let completed:bool=sqlx::query_scalar("select status='completed' and accepted is not null from continuous_generations where id=$1")
                    .bind(resumed.generation_id).fetch_one(&pool).await.unwrap();
                assert!(completed);
                budget.assert_compute_released();
                assert!(db::stop(&pool,owner,id).await.unwrap());
                scheduler::drain_stops(&pool,&next).await.unwrap();
                scheduler::release(&pool,&next).await.unwrap();
                continue;
            }
            directional::persist(&pool,&job,input,&runtime,&budget,&cancel,std::time::Duration::from_secs(5)).await.unwrap();
            if interrupt_search && via_owner {
                sqlx::query("update continuous_frozen_chunks set checksum=repeat('0',64) where generation_id=$1")
                    .bind(job.generation_id).execute(&pool).await.unwrap();
                let versions = async || sqlx::query_as::<_,(String,String,String)>("select a.xmin::text,c.xmin::text,c.checksum
                    from continuous_runtime_artifacts a join continuous_frozen_chunks c using(generation_id) where generation_id=$1 order by c.xmin::text")
                    .bind(job.generation_id).fetch_all(&pool).await.unwrap();
                let before = versions().await;
                assert!(!before.is_empty());
                assert_eq!(offline(&job,start,&cancel,&CancellationToken::new()).await.unwrap_err().code,"frozen_input_storage");
                assert_eq!(versions().await,before);
                ComputeBudget::process().assert_compute_released();
                sqlx::query("update continuous_frozen_chunks set checksum=encode(sha256(payload),'hex') where generation_id=$1")
                    .bind(job.generation_id).execute(&pool).await.unwrap();
            }
            assert!(weak.upgrade().is_none());
            budget.assert_compute_released();
            scheduler::release(&pool,&lease).await.unwrap();
            let next = scheduler::claim_owner(&pool,"second").await.unwrap().unwrap();
            scheduler::recover_owner(&pool,&next).await.unwrap();
            let resumed = recovery::active_job(&pool,&next).await.unwrap().unwrap();
            assert!(next.token > lease.token);
            assert_eq!(identity(&resumed),identity(&job));
            let restore = async |j: &scheduler::ChainJob| directional::load(&pool,j,&runtime,&budget,&cancel).await;
            assert!(restore(&job).await.is_err());
            let mut wrong = resumed.clone(); wrong.slot_id += 1;
            assert!(restore(&wrong).await.is_err());
            sqlx::query("update continuous_slots set min_setups_per_day=0.7 where id=$1")
                .bind(job.slot_id).execute(&pool).await.unwrap();
            assert_eq!(restore(&resumed).await.err().unwrap().code,"frozen_input_slot_mismatch");
            budget.assert_compute_released();
            sqlx::query("update continuous_slots set min_setups_per_day=0.6 where id=$1")
                .bind(job.slot_id).execute(&pool).await.unwrap();
            let restored = restore(&resumed).await.unwrap();
            assert_eq!(digest(&restored),expected);
            assert_eq!((restored.spec.from_unix,restored.spec.to_unix,restored.context.observation_cutoff),(47587,48937,48900));
            assert_eq!(restored.spec.min_setups_per_day,0.6);
            assert_eq!(restored.snapshots.iter().map(|s| (s.instrument_id,s.rows.len())).collect::<Vec<_>>(),[(42,47),(43,47)]);
            use crate::continuous::runtime::search_directional_snapshot;
            use setups_optimizer::{self as core, TerminationReason, ContinuousSearchExit::{Completed, Suspended}};
            let restored = Arc::new(restored);
            let deadline = resumed.research_deadline.unwrap();
            assert_eq!(deadline, start + chrono::Duration::seconds(120));
            let shutdown = CancellationToken::new();
            let finish = async |j: &scheduler::ChainJob, now| crate::continuous::runtime::directional_search_result(
                &pool,j,&runtime,&budget,&cancel,&shutdown,now,None).await;
            let outcome = async |j: &scheduler::ChainJob| crate::continuous::runtime::directional_outcome(
                &pool,j,&runtime,&budget,&cancel,&shutdown).await;
            let chain = async |j: &scheduler::ChainJob, now, cancel: &CancellationToken, shutdown: &CancellationToken|
                crate::continuous::runtime::run_directional_chain(&pool,j,&runtime,&budget,cancel,shutdown,now,None).await;
            if integrated && !interrupt_search {
                drop(restored);
                let finalize = async |j: &scheduler::ChainJob| crate::continuous::runtime::finalize_directional_no_winner(
                    &pool,j,&runtime,&budget,&cancel).await;
                let reject = async |j: &scheduler::ChainJob| crate::continuous::runtime::finalize_directional_rejected(
                    &pool,j,&runtime,&budget,&cancel).await;
                let accept = async |j: &scheduler::ChainJob| crate::continuous::runtime::finalize_directional_accepted(
                    &pool,j,&runtime,&budget,&cancel).await;
                let handoffs = async || sqlx::query_as::<_,(String,bool)>("select xmin::text,
                    owner_id=$2 and slot_id=$3 and status='pending' and version=1 and error is null
                    from adaptive_profile_handoffs where generation_id=$1")
                    .bind(job.generation_id).bind(owner).bind(job.slot_id).fetch_all(&pool).await.unwrap();
                let now = deadline - chrono::Duration::seconds(5);
                let stopped = CancellationToken::new();
                stopped.cancel();
                if unified {
                    let run = async |j: &scheduler::ChainJob, at, cancel: &CancellationToken, shutdown: &CancellationToken|
                        crate::continuous::runtime::run_and_finalize_directional_chain(&pool,j,&runtime,&budget,cancel,shutdown,at).await;
                    assert_eq!(run(&resumed,now,&stopped,&shutdown).await.unwrap_err().code,"chain_interrupted");
                    assert_eq!(run(&resumed,now,&cancel,&stopped).await.unwrap_err().code,"chain_suspended");
                    assert!(run(&job,now,&cancel,&shutdown).await.is_err());
                    let initial = recovery::load(&pool,&resumed,&identity(&resumed)).await.unwrap();
                    assert!(initial.snapshot_committed && initial.search_result.is_none() && initial.checkpoint.is_none()
                        && !initial.replay_committed && initial.gate.is_none());
                    let winner = min_closed == 1;
                    let accepted = winner && threshold == 1.125;
                    let committed = async || sqlx::query_as::<_,(String,String,String,i32,Option<i64>,Option<String>,Option<String>,serde_json::Value)>(
                        "select g.xmin::text,s.xmin::text,p.xmin::text,p.next_slot,e.id,e.xmin::text,o.xmin::text,g.result
                         from continuous_generations g join optimization_studies s on s.id=g.study_id
                         join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
                         left join study_expectancy_artifacts e on e.id=g.expectancy_artifact_id and e.source_study_id=s.id
                         left join study_original_outcomes o on o.artifact_id=e.id and o.source_key=e.artifact_key
                         where g.id=$1 and g.status='completed' and g.phase='completed' and g.accepted=$2 and s.status='completed'
                         and g.result->'best'=s.result->'best' and (g.expectancy_artifact_id is not null)=$3
                         and (g.replay_batch_id is not null)=$3 and p.active_generation_id is null and p.active_study_id is null
                         and not exists(select 1 from continuous_runtime_artifacts where generation_id=g.id)
                         and not exists(select 1 from continuous_frozen_chunks where generation_id=g.id)")
                        .bind(job.generation_id).bind(accepted).bind(winner).fetch_one(&pool).await.unwrap();
                    run(&resumed,now,&cancel,&shutdown).await.unwrap();
                    let saved = committed().await;
                    let pending = handoffs().await;
                    assert_eq!(pending.len(),usize::from(accepted));
                    assert!(pending.iter().all(|(xmin,valid)| *valid && xmin == &saved.0));
                    assert_eq!(saved.7["recommendation"].is_object(),accepted);
                    if accepted { assert_eq!(saved.7["recommendation"]["direction"],side); }
                    if winner {
                        assert_eq!(saved.7["meanExpectancy"],1.125);
                        assert!(saved.6.is_some());
                        let original = setups_db::study_display::original_observed(&pool,owner,job.study_id,saved.4,"UTC").await.unwrap().unwrap();
                        assert_eq!(original.daily[0].mean_r,Some(2.));
                    } else { assert_eq!(saved.7,json!({"best":null,"reason":"no_winner"})); }
                    assert!(run(&job,now,&cancel,&shutdown).await.is_err());
                    run(&resumed,deadline+chrono::Duration::hours(1),&cancel,&shutdown).await.unwrap();
                    assert_eq!(committed().await,saved);
                    assert_eq!(handoffs().await,pending);
                    budget.assert_compute_released();
                    assert!(db::stop(&pool,owner,id).await.unwrap());
                    scheduler::drain_stops(&pool,&next).await.unwrap();
                    scheduler::release(&pool,&next).await.unwrap();
                    continue;
                }
                assert_eq!(finalize(&resumed).await.unwrap_err().code,"search_result_missing");
                assert_eq!(chain(&resumed,now,&stopped,&shutdown).await.err().unwrap().code,"chain_interrupted");
                assert_eq!(chain(&resumed,now,&cancel,&stopped).await.err().unwrap().code,"chain_suspended");
                let initial = recovery::load(&pool,&resumed,&identity(&resumed)).await.unwrap();
                assert!(initial.snapshot_committed && initial.search_result.is_none() && initial.checkpoint.is_none()
                    && !initial.replay_committed && initial.gate.is_none());
                let first = chain(&resumed,now,&cancel,&shutdown).await.unwrap();
                budget.assert_compute_released();
                let winner = min_closed == 1;
                assert_eq!(first.accepted,winner && threshold == 1.125);
                assert_eq!(first.mean,winner.then_some(1.125));
                assert_eq!(first.selected.is_some(),winner);
                assert_eq!(first.result["recommendation"].is_object(),first.accepted);
                if winner {
                    assert_eq!(first.result["best"]["trialIndex"],if side == "long" { 0 } else { 1 });
                    assert_eq!(first.result["analytics"]["evaluation"]["matrix"],first.result["best"]["matrix"]);
                } else {
                    assert_eq!(first.result,json!({"best":null,"reason":"no_winner"}));
                }
                let rows = async || sqlx::query_as::<_,(Option<i32>,i64,i64,bool,String,String)>("select g.replay_batch_id,
                    (select count(*) from replay_batches where continuous_generation_id=g.id),
                    (select count(*) from replay_runs where continuous_generation_id=g.id),
                    a.gate_result is not null,a.xmin::text,s.xmin::text from continuous_generations g
                    join continuous_runtime_artifacts a on a.generation_id=g.id join optimization_studies s on s.id=g.study_id
                    where g.id=$1 and g.status='running' and g.accepted is null and g.result is null
                    and s.status='completed' and g.research_deadline=$2")
                    .bind(job.generation_id).bind(deadline).fetch_one(&pool).await.unwrap();
                let saved = rows().await;
                assert_eq!((saved.0.is_some(),saved.1,saved.2,saved.3),if winner {(true,1,2,true)} else {(false,0,0,false)});
                if let Some(batch) = saved.0 {
                    assert_eq!(first.result["setupSetId"],format!("batch-{batch}"));
                    assert_eq!(sqlx::query("update replay_runs set setups='[]' where batch_id=$1 and jsonb_array_length(setups)>0")
                        .bind(batch).execute(&pool).await.unwrap().rows_affected(),1);
                }
                sqlx::query("update continuous_frozen_chunks set checksum=repeat('0',64) where generation_id=$1")
                    .bind(job.generation_id).execute(&pool).await.unwrap();
                scheduler::release(&pool,&next).await.unwrap();
                let next = scheduler::claim_owner(&pool,"integrated").await.unwrap().unwrap();
                scheduler::recover_owner(&pool,&next).await.unwrap();
                assert!(chain(&resumed,now,&cancel,&shutdown).await.is_err());
                let stale = resumed.clone();
                assert!(finalize(&stale).await.is_err());
                assert!(reject(&stale).await.is_err());
                assert!(accept(&stale).await.is_err());
                let resumed = recovery::active_job(&pool,&next).await.unwrap().unwrap();
                assert_eq!(identity(&resumed),identity(&job));
                let again = chain(&resumed,deadline+chrono::Duration::hours(1),&cancel,&shutdown).await.unwrap();
                assert_eq!((&again.result,again.accepted,again.mean,again.selected),(&first.result,first.accepted,first.mean,first.selected));
                assert_eq!(rows().await,saved);
                if !winner || first.accepted {
                    assert_eq!(reject(&resumed).await.unwrap_err().code,"directional_not_rejected");
                    assert_eq!(rows().await,saved);
                }
                if !first.accepted {
                    assert_eq!(accept(&resumed).await.unwrap_err().code,"directional_not_accepted");
                    assert_eq!(rows().await,saved);
                }
                assert!(handoffs().await.is_empty());
                if winner {
                    assert_eq!(finalize(&resumed).await.unwrap_err().code,"directional_winner_present");
                    assert_eq!(rows().await,saved);
                    let finish_winner = async |j: &scheduler::ChainJob| {
                        if first.accepted { accept(j).await } else { reject(j).await }
                    };
                    let archive = async || sqlx::query_as::<_,(i64,String,String,String)>("select e.id,e.xmin::text,o.xmin::text,o.payload_sha256
                        from continuous_generations g join study_expectancy_artifacts e on e.id=g.expectancy_artifact_id
                        join study_original_outcomes o on o.artifact_id=e.id join replay_batches b on b.id=g.replay_batch_id
                        where g.id=$1 and e.source_study_id=g.study_id and b.expectancy_artifact_id=e.id")
                        .bind(job.generation_id).fetch_one(&pool).await.unwrap();
                    let before = archive().await;
                    if automatic_actual {
                        assert_eq!(crate::study_actual::model::original_source(&pool,job.study_id,owner).await.err(),
                            Some("study_actual_generation_pending"));
                    }
                    let read = async || setups_db::study_display::original_observed(&pool,owner,job.study_id,Some(before.0),"UTC").await.unwrap().unwrap();
                    let original = read().await;
                    let link = async |artifact: Option<i64>| sqlx::query("update replay_batches set expectancy_artifact_id=$2 where id=$1")
                        .bind(saved.0.unwrap()).bind(artifact).execute(&pool).await.unwrap();
                    link(None).await;
                    assert!(finish_winner(&resumed).await.is_err());
                    assert!(handoffs().await.is_empty());
                    assert_eq!(rows().await,saved);
                    link(Some(before.0)).await;
                    let completed = async || sqlx::query_as::<_,(String,String,String,i32)>("select g.xmin::text,s.xmin::text,p.xmin::text,p.next_slot
                        from continuous_generations g join optimization_studies s on s.id=g.study_id
                        join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
                        where g.id=$1 and g.status='completed' and g.phase='completed' and g.accepted=$3 and g.result=$2
                        and p.active_generation_id is null and p.active_study_id is null and p.phase='queued'
                        and not exists(select 1 from continuous_runtime_artifacts where generation_id=g.id)
                         and not exists(select 1 from continuous_frozen_chunks where generation_id=g.id)")
                        .bind(job.generation_id).bind(&first.result).bind(first.accepted).fetch_one(&pool).await.unwrap();
                    finish_winner(&resumed).await.unwrap();
                    let committed = completed().await;
                    let pending = handoffs().await;
                    assert_eq!(pending.len(),usize::from(first.accepted));
                    assert!(pending.iter().all(|(xmin,valid)| *valid && xmin == &committed.0));
                    assert_eq!(committed.1,saved.5);
                    assert!(finish_winner(&stale).await.is_err());
                    assert!(finalize(&resumed).await.is_err());
                    finish_winner(&resumed).await.unwrap();
                    assert_eq!(handoffs().await,pending);
                    assert_eq!(completed().await,committed);
                    assert_eq!(archive().await,before);
                    let after = read().await;
                    assert_eq!(after.source_identity,original.source_identity);
                    assert_eq!(json!(after.daily),json!(original.daily));
                    assert_eq!(after.daily[0].mean_r,Some(2.));
                    if automatic_actual {
                        use crate::study_actual::model::Source;
                        use setups_db::study_actual as actual_db;
                        use tower::ServiceExt;
                        assert!(sqlx::query_scalar::<_,bool>("select s.origin='continuous' and g.expectancy_artifact_id is not null
                            and e.source_study_id=s.id and o.artifact_id=e.id from optimization_studies s
                            join continuous_generations g on g.id=s.continuous_generation_id
                            join study_expectancy_artifacts e on e.id=g.expectancy_artifact_id
                            join study_original_outcomes o on o.artifact_id=e.id where s.id=$1 and s.owner_id='admin'")
                            .bind(job.study_id).fetch_one(&pool).await.unwrap());
                        let actual_db::continuous::Configure::Saved(settings)=actual_db::continuous::configure(
                            &pool,"admin",id,1,true,"1970-01-01","UTC").await.unwrap() else { panic!("directional automatic actual configure") };
                        sqlx::query("update study_actual_continuous set next_due_at=to_timestamp(0) where owner_id='admin' and algorithm_id=$1")
                            .bind(id).execute(&pool).await.unwrap();
                        let mut ticket=actual_db::continuous::next(&pool).await.unwrap().expect("directional automatic actual ticket");
                        assert_eq!(ticket.settings.algorithm_id,id);
                        assert_eq!(ticket.candidates.len(),1);
                        assert_eq!(ticket.candidates[0].study,job.study_id);
                        let cursor_start=ticket.candidates[0].start;
                        // Leave more than the 480-minute cluster gap after the original signal.
                        ticket.cutoff=84_900;
                        let (market_url,market_server)=mock_market(None,false,None).await;
                        let state=Arc::new(crate::replay::ReplayState {pool:pool.clone(),market_url:market_url.clone(),market_key:"fixture".into(),
                            auth:Arc::new(crate::auth::SessionAuth::new(&["fixture".into()])),limits:Default::default()});
                        crate::study_actual::schedule_ticket(&state,ticket).await.unwrap();
                        let actual_job=if let Some(claimed)=actual_db::claim(&pool,1).await.unwrap() {
                            claimed
                        } else {
                            let (reason,unchanged,delay_ms):(Option<String>,bool,i64)=sqlx::query_as(
                                "select last_skip_reason,cursor_study_id is null and scan_study_id is null,
                                 ceil(extract(epoch from next_due_at-clock_timestamp())*1000)::bigint
                                 from study_actual_continuous where owner_id='admin' and algorithm_id=$1")
                                .bind(id).fetch_one(&pool).await.unwrap();
                            assert_eq!(reason.as_deref(),Some("resource_limit"),"{id} study {}: no automatic actual job, last_skip_reason={reason:?}",job.study_id);
                            assert!(unchanged && (1..=30_000).contains(&delay_ms),"{id}: invalid resource backoff {delay_ms}ms");
                            // Respect the scheduler's due time; never replay a consumed ticket or reset the cursor.
                            eprintln!("{id} study {}: resource_limit, retry after {delay_ms}ms",job.study_id);
                            tokio::time::sleep(std::time::Duration::from_millis(delay_ms as u64)).await;
                            let mut retry=actual_db::continuous::next(&pool).await.unwrap().expect("automatic actual retry ticket");
                            assert_eq!(retry.settings.algorithm_id,id);
                            assert_eq!(retry.settings.revision,settings.revision);
                            assert_eq!(retry.candidates.len(),1);
                            assert_eq!((retry.candidates[0].study,retry.candidates[0].start),(job.study_id,cursor_start));
                            retry.cutoff=84_900;
                            crate::study_actual::schedule_ticket(&state,retry).await.unwrap();
                            actual_db::claim(&pool,1).await.unwrap().expect("automatic actual job after resource backoff")
                        };
                        assert_eq!(actual_job.study,job.study_id);
                        assert_eq!(actual_job.source["algorithmId"],id);
                        assert_eq!(actual_job.source["sourceArtifactId"],before.0);
                        let actual_stop=CancellationToken::new();
                        let stage=Source::stage_directional(&pool,&actual_job,&market_url,"fixture",&actual_stop,&mut Default::default()).await.unwrap();
                        let expected=stage.result().clone();
                        stage.publish(&pool,&actual_stop).await.unwrap();
                        let response=crate::study_actual::study_actual_router(state).oneshot(axum::http::Request::builder()
                            .uri(format!("/v1/optimization-studies/{}/actual",job.study_id)).header("x-api-key","fixture")
                            .body(axum::body::Body::empty()).unwrap()).await.unwrap();
                        assert_eq!(response.status(),axum::http::StatusCode::OK);
                        let actual:serde_json::Value=serde_json::from_slice(&axum::body::to_bytes(response.into_body(),1<<20).await.unwrap()).unwrap();
                        assert_eq!(actual["status"],"completed");
                        assert_eq!(actual["source"]["algorithmId"],id);
                        assert_eq!(actual["counts"],expected["totals"]);
                        assert_eq!(actual["meanR"],expected["totals"]["meanR"]);
                        assert_eq!(actual["observedThroughUnix"],84_900);
                        assert_eq!(actual["counts"]["closed"],1,"{id}: {}",actual["counts"]);
                        assert_eq!(actual["meanR"],if side=="long" {json!(2.0)} else {json!(-1.0)});
                        let cursor:(Option<i64>,Option<chrono::DateTime<chrono::Utc>>,i64)=sqlx::query_as(
                            "select cursor_study_id,cursor_execution_started_at,cursor_generation from study_actual_continuous where owner_id='admin' and algorithm_id=$1")
                            .bind(id).fetch_one(&pool).await.unwrap();
                        assert_eq!(cursor,(Some(job.study_id),Some(cursor_start),settings.cursor_generation));
                        assert!(sqlx::query_scalar::<_,bool>("select request_origin='automatic' and status='completed' and reserved_bytes=0
                            from study_actualizations where owner_id='admin' and study_id=$1")
                            .bind(job.study_id).fetch_one(&pool).await.unwrap());
                        let actual_db::continuous::Configure::Saved(disabled)=actual_db::continuous::configure(
                            &pool,"admin",id,settings.revision,false,"1970-01-01","UTC").await.unwrap() else { panic!("directional automatic actual disable") };
                        assert!(!disabled.enabled);
                        market_server.abort();
                        let _=market_server.await;
                        automatic_actualized.push((id,job.study_id));
                    }
                } else {
                    let completed = async || sqlx::query_as::<_,(String,String,String,i32)>(r#"select g.xmin::text,s.xmin::text,p.xmin::text,p.next_slot
                        from continuous_generations g join optimization_studies s on s.id=g.study_id
                        join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
                        where g.id=$1 and g.status='completed' and g.phase='completed' and g.accepted=false
                        and g.result='{"best":null,"reason":"no_winner"}'::jsonb and s.status='completed'
                        and s.result->'best'='null'::jsonb and g.replay_batch_id is null and g.replay_manifest is null
                        and p.active_generation_id is null and p.active_study_id is null and p.phase='queued'
                        and not exists(select 1 from adaptive_profile_handoffs where generation_id=g.id)
                        and g.expectancy_artifact_id is null and not exists(select 1 from study_expectancy_artifacts where source_study_id=s.id)
                        and not exists(select 1 from continuous_runtime_artifacts where generation_id=g.id)
                        and not exists(select 1 from continuous_frozen_chunks where generation_id=g.id)
                        and not exists(select 1 from replay_batches where continuous_generation_id=g.id)
                        and not exists(select 1 from replay_runs where continuous_generation_id=g.id)"#)
                        .bind(job.generation_id).fetch_one(&pool).await.unwrap();
                    finalize(&resumed).await.unwrap();
                    let committed = completed().await;
                    assert_eq!(committed.1,saved.5);
                    assert!(finalize(&stale).await.is_err());
                    finalize(&resumed).await.unwrap();
                    assert_eq!(completed().await,committed);
                }
                budget.assert_compute_released();
                assert!(db::stop(&pool,owner,id).await.unwrap());
                scheduler::drain_stops(&pool,&next).await.unwrap();
                scheduler::release(&pool,&next).await.unwrap();
                continue;
            }
            if min_closed == 2 || expired {
                drop(restored);
                assert_eq!(outcome(&resumed).await.err().unwrap().code,"search_result_missing");
                let now = if expired { deadline + chrono::Duration::microseconds(1) } else { deadline - chrono::Duration::seconds(5) };
                let Completed(empty) = finish(&resumed,now).await.unwrap() else { panic!() };
                assert_eq!((empty.reason,empty.progress.evaluated_candidates,empty.progress.scorable_candidates,empty.detector_passes),
                    if expired { (TerminationReason::TimeBudget,0,0,0) } else { (TerminationReason::TrialBudget,2,0,4) });
                if expired { assert!(empty.baseline.is_none() && empty.progress.best_score.is_none()); }
                assert!(empty.best.is_none());
                let verify = async |j: &scheduler::ChainJob| {
                    let row = async || sqlx::query_as::<_,(String,String,String)>("select g.xmin::text,s.xmin::text,a.xmin::text
                        from continuous_generations g join optimization_studies s on s.id=g.study_id
                        join continuous_runtime_artifacts a on a.generation_id=g.id where g.id=$1 and g.status='running'
                        and g.result is null and g.accepted is null and g.replay_batch_id is null and g.replay_manifest is null
                        and a.gate_result is null and a.gate_accepted is null and s.status='completed' and s.result=$2 and g.research_deadline=$3
                        and g.expectancy_artifact_id is null and not exists(select 1 from study_expectancy_artifacts where source_study_id=s.id)
                        and not exists(select 1 from replay_batches where continuous_generation_id=g.id)
                        and not exists(select 1 from replay_runs where continuous_generation_id=g.id)")
                        .bind(j.generation_id).bind(json!(empty)).bind(deadline).fetch_one(&pool).await.unwrap();
                    let before = row().await;
                    assert_eq!(j.research_deadline,Some(deadline));
                    assert_eq!(finish(j,deadline+chrono::Duration::hours(1)).await.unwrap(),Completed(empty.clone()));
                    assert!(crate::continuous::runtime::directional_recommendation(&pool,j,&runtime,&budget,&cancel).await.unwrap().is_none());
                    let result = outcome(j).await.unwrap();
                    assert_eq!(result.result,json!({"best":null,"reason":"no_winner"}));
                    assert_eq!((result.accepted,result.mean,result.selected),(false,None,None));
                    assert_eq!(row().await,before);
                    budget.assert_compute_released();
                };
                verify(&resumed).await;
                sqlx::query("update continuous_frozen_chunks set checksum=repeat('0',64) where generation_id=$1")
                    .bind(job.generation_id).execute(&pool).await.unwrap();
                assert!(restore(&resumed).await.is_err());
                verify(&resumed).await;
                scheduler::release(&pool,&next).await.unwrap();
                let next = scheduler::claim_owner(&pool,"empty").await.unwrap().unwrap();
                scheduler::recover_owner(&pool,&next).await.unwrap();
                assert!(next.token > resumed.lease.token);
                assert!(finish(&resumed,now).await.is_err());
                assert!(outcome(&resumed).await.is_err());
                let resumed = recovery::active_job(&pool,&next).await.unwrap().unwrap();
                assert_eq!(identity(&resumed),identity(&job));
                assert!(restore(&resumed).await.is_err());
                verify(&resumed).await;
                let replace = async |value: serde_json::Value| sqlx::query("update optimization_studies set result=$2 where id=$1")
                    .bind(job.study_id).bind(value).execute(&pool).await.unwrap();
                let [mut cancelled,mut corrupt,mut scored,mut missing] = std::array::from_fn(|_| json!(empty));
                cancelled["reason"] = json!("cancelled");
                corrupt["progress"] = json!(null);
                scored["progress"]["scorableCandidates"] = json!(1);
                missing.as_object_mut().unwrap().remove("best");
                for value in [cancelled, corrupt, scored, missing] {
                    replace(value).await;
                    assert_eq!(outcome(&resumed).await.err().unwrap().code,"resume_search_result_invalid");
                }
                replace(json!(empty)).await;
                sqlx::query("update continuous_generations set replay_batch_id=$2 where id=$1")
                    .bind(job.generation_id).bind(previous_batch.unwrap()).execute(&pool).await.unwrap();
                assert_eq!(outcome(&resumed).await.err().unwrap().code,"invalid_search_stage");
                sqlx::query("update continuous_generations set replay_batch_id=null,replay_manifest='{}' where id=$1")
                    .bind(job.generation_id).execute(&pool).await.unwrap();
                assert_eq!(outcome(&resumed).await.err().unwrap().code,"invalid_search_stage");
                sqlx::query("update continuous_generations set replay_manifest=null where id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
                sqlx::query("update continuous_runtime_artifacts set gate_result='{}',gate_accepted=false where generation_id=$1")
                    .bind(job.generation_id).execute(&pool).await.unwrap();
                assert_eq!(outcome(&resumed).await.err().unwrap().code,"invalid_search_stage");
                budget.assert_compute_released();
                assert!(db::stop(&pool,owner,id).await.unwrap());
                scheduler::drain_stops(&pool,&next).await.unwrap();
                scheduler::release(&pool,&next).await.unwrap();
                continue;
            }
            let reference = {
                let limits = runtime.optimizer.study_limits();
                let _grant = budget.try_acquire(1, limits.max_working_bytes as u64, 0).unwrap();
                let token = core::CancelToken::new();
                let duration = std::time::Duration::from_secs(10);
                let result = core::search_directional_continuous(&restored.spec, restored.context,
                    ExactSnapshot::catalog_rows(&restored.catalog), ExactSnapshot::prefixes(&restored.snapshots),
                    &limits, core::ContinuousSearchControl { cancel: &token, pause: &token, remaining_budget: duration,
                        resume_checkpoint: None, max_checkpoint_bytes: recovery::MAX_CHECKPOINT_BYTES },
                    std::time::Instant::now() + duration, |_,_| Ok(core::CheckpointAction::Continue),
                    &|_,_,_| Some((1, Box::new(())))).unwrap().unwrap();
                let Completed(value) = result else { panic!("reference suspended") };
                value
            };
            let search = async |j: &scheduler::ChainJob, input, now, suspend, fault| search_directional_snapshot(
                &pool,j,input,&runtime,&budget,&cancel,&shutdown,now,suspend,fault).await;
            let late = deadline + chrono::Duration::microseconds(1);
            if interrupt_search {
                use crate::continuous::runtime::run_directional_chain;
                drop(restored);
                let paused = if via_owner {
                    // Same owner, independent research settings and admission intent.
                    let (other, direction) = if side == "long" { ("triangles_bearish", "short") }
                        else { ("triangles_bullish", "long") };
                    let mut peer = config.clone();
                    peer.study["algorithmId"] = json!(other);
                    peer.study["direction"] = json!(direction);
                    peer.study["algorithmParams"] = json!({"timeframes":["5m"]});
                    peer.min_setups_per_day = vec![0.3];
                    let peer = normalize_config(peer,other,&runtime.optimizer).unwrap();
                    assert!(db::configure(&pool,owner,other,&json!(peer),&peer.min_setups_per_day).await.unwrap());
                    assert!(db::start(&pool,owner,other).await.unwrap());
                    assert!(db::pause(&pool,owner,other).await.unwrap());
                    let state = db::get(&pool,owner,other).await.unwrap().unwrap();
                    assert!(state.desired_running && state.pause_requested && state.active_study_id.is_none());
                    assert_eq!(state.config,json!(peer));
                    Some((other,json!(state)))
                } else { None };
                let stop = CancellationToken::new();
                let signal = stop.clone();
                let hook = Arc::new(move |stage: &'static str| {
                    if stage == "checkpoint" { signal.cancel(); }
                    Ok(())
                });
                let suspended = run_directional_chain(&pool,&resumed,&runtime,&budget,&cancel,&stop,
                    deadline-chrono::Duration::seconds(10),Some(hook)).await;
                assert_eq!(suspended.err().unwrap().code,"chain_suspended");
                assert!(stop.is_cancelled() && !cancel.is_cancelled());
                budget.assert_compute_released();
                let state = recovery::load(&pool,&resumed,&identity(&resumed)).await.unwrap();
                assert!(state.snapshot_committed && state.search_result.is_none() && !state.replay_committed && state.gate.is_none());
                let bytes = state.checkpoint.unwrap();
                assert_eq!((state.checkpoint_sequence,core::directional_checkpoint_sequence(&bytes).unwrap()),(2,1));
                assert!(sqlx::query_scalar::<_,bool>("select g.status='running' and g.result is null and g.accepted is null
                    and s.status='running' and s.result is null and g.replay_batch_id is null
                    and not exists(select 1 from replay_batches where continuous_generation_id=g.id)
                    and not exists(select 1 from replay_runs where continuous_generation_id=g.id)
                    from continuous_generations g join optimization_studies s on s.id=g.study_id where g.id=$1")
                    .bind(job.generation_id).fetch_one(&pool).await.unwrap());
                // Expired readback exposes the committed incumbent without evaluating or saving another trial.
                let Completed(prefix) = search(&resumed,Arc::new(restore(&resumed).await.unwrap()),late,None,None).await.unwrap() else { panic!() };
                assert_eq!((prefix.reason,prefix.progress.evaluated_candidates,prefix.detector_passes),(TerminationReason::TimeBudget,1,2));
                assert_eq!(prefix.baseline,reference.baseline);
                assert_eq!(prefix.best.unwrap().trial_index,0);
                budget.assert_compute_released();
                let ids = async || sqlx::query_as::<_,(Vec<i64>,Vec<i64>)>("select
                    array(select id from continuous_generations order by id),
                    array(select id from optimization_studies order by id)").fetch_one(&pool).await.unwrap();
                let before = if via_owner { Some(ids().await) } else { None };
                if manual_retry {
                    // Fail before another durable boundary. Only skip the backoff, never set the retry count.
                    let mut current = resumed.clone();
                    for attempt in 1..=3 {
                        assert!(recovery::defer(&pool,&current,&json!({"code":"persistence_unconfirmed"})).await.unwrap());
                        scheduler::release(&pool,&current.lease).await.unwrap();
                        sqlx::query("update continuous_processes set next_attempt_at=now() where active_generation_id=$1")
                            .bind(job.generation_id).execute(&pool).await.unwrap();
                        let lease = scheduler::claim_owner(&pool,"automatic-retry").await.unwrap().unwrap();
                        scheduler::recover_owner(&pool,&lease).await.unwrap();
                        current = recovery::active_job(&pool,&lease).await.unwrap().unwrap();
                        assert_eq!(identity(&current),identity(&job));
                        assert_eq!(sqlx::query_scalar::<_,i32>("select retry_count from continuous_processes where active_generation_id=$1")
                            .bind(job.generation_id).fetch_one(&pool).await.unwrap(),attempt);
                    }
                    assert!(recovery::defer(&pool,&current,&json!({"code":"persistence_unconfirmed"})).await.unwrap());
                    scheduler::release(&pool,&current.lease).await.unwrap();
                    assert_eq!(db::get(&pool,owner,id).await.unwrap().unwrap().error.unwrap()["code"],"durable_resume_retry_exhausted");
                    assert!(db::retry_recovery(&pool,id,id).await.unwrap());
                } else {
                    scheduler::release(&pool,&next).await.unwrap();
                }
                let worker = if manual_retry {"manual-retry"} else if via_owner {"resume-owner"} else {"resume-chain"};
                let next = scheduler::claim_owner(&pool,worker).await.unwrap().unwrap();
                assert!(next.token > resumed.lease.token);
                let now = deadline-chrono::Duration::seconds(5);
                let resumed = if let Some(before) = before {
                    if manual_retry {
                        scheduler::recover_owner(&pool,&next).await.unwrap();
                        let same = recovery::active_job(&pool,&next).await.unwrap().unwrap();
                        assert_eq!(identity(&same),identity(&job));
                        assert_eq!((same.generation_id,same.study_id,same.research_deadline),(job.generation_id,job.study_id,Some(deadline)));
                        let retained = recovery::load(&pool,&same,&identity(&same)).await.unwrap();
                        assert!(retained.snapshot_committed && retained.search_result.is_none());
                        assert_eq!(retained.checkpoint_sequence,state.checkpoint_sequence);
                        assert_eq!(retained.checkpoint.unwrap(),bytes);
                        assert_eq!(digest(&restore(&same).await.unwrap()),expected);
                    }
                    // Pass only the lease, never the inspected checkpoint or snapshot.
                    crate::continuous::runtime::run_owner_offline(&pool,&next,&runtime,&shutdown,now).await.unwrap();
                    assert_eq!(ids().await,before);
                    let (other, prior) = paused.unwrap();
                    assert_eq!(json!(db::get(&pool,owner,other).await.unwrap().unwrap()),prior);
                    ComputeBudget::process().assert_compute_released();
                    None
                } else {
                    scheduler::recover_owner(&pool,&next).await.unwrap();
                    assert!(chain(&resumed,now,&cancel,&shutdown).await.is_err());
                    let resumed = recovery::active_job(&pool,&next).await.unwrap().unwrap();
                    assert_eq!(identity(&resumed),identity(&job));
                    assert_eq!(resumed.research_deadline,Some(deadline));
                    assert_eq!(recovery::load(&pool,&resumed,&identity(&resumed)).await.unwrap().checkpoint.unwrap(),bytes);
                    Some(resumed)
                };
                if unified && let Some(resumed) = &resumed {
                    let process = ComputeBudget::process();
                    assert!(offline(&job,now,&cancel,&shutdown).await.is_err());
                    assert_eq!(offline(&resumed,now,&stop,&shutdown).await.unwrap_err().code,"chain_interrupted");
                    assert_eq!(offline(&resumed,now,&cancel,&stop).await.unwrap_err().code,"chain_suspended");
                    let busy = process.try_acquire(usize::MAX,0,0).unwrap();
                    assert_eq!(offline(&resumed,now,&cancel,&shutdown).await.unwrap_err().code,"resource_limit");
                    drop(busy);
                    assert_eq!(recovery::load(&pool,&resumed,&identity(&resumed)).await.unwrap().checkpoint.unwrap(),bytes);
                    offline(&resumed,now,&cancel,&shutdown).await.unwrap();
                    process.assert_compute_released();
                }
                if unified {
                    let saved = async || sqlx::query_as::<_,(serde_json::Value,String,String,String)>("select s.result,g.xmin::text,s.xmin::text,h.xmin::text
                        from continuous_generations g join optimization_studies s on s.id=g.study_id
                        join adaptive_profile_handoffs h on h.generation_id=g.id and h.status='pending' and h.owner_id=g.owner_id
                        and h.slot_id=g.slot_id and h.version=1 and h.error is null
                        where g.id=$1 and s.id=$2 and g.research_deadline=$3 and g.lease_token=$4 and g.status='completed' and g.accepted
                        and g.result->'best'=s.result->'best' and g.result->'recommendation'->>'direction'=$5
                        and g.expectancy_artifact_id is not null and not exists(select 1 from continuous_runtime_artifacts where generation_id=g.id)")
                        .bind(job.generation_id).bind(job.study_id).bind(deadline).bind(next.token).bind(side).fetch_one(&pool).await.unwrap();
                    let committed = saved().await;
                    let result: core::StudyOutcome = serde_json::from_value(committed.0.clone()).unwrap();
                    assert_eq!((result.progress.evaluated_candidates,result.detector_passes),(2,4));
                    assert!(result.progress.elapsed_seconds >= 115.0);
                    let mut reference = reference;
                    reference.progress.elapsed_seconds = result.progress.elapsed_seconds;
                    assert_eq!(result,reference);
                    if let Some(resumed) = resumed {
                        offline(&resumed,late,&cancel,&shutdown).await.unwrap();
                        assert_eq!(saved().await,committed);
                    }
                    ComputeBudget::process().assert_compute_released();
                    budget.assert_compute_released();
                    assert!(db::stop(&pool,owner,id).await.unwrap());
                    scheduler::drain_stops(&pool,&next).await.unwrap();
                    scheduler::release(&pool,&next).await.unwrap();
                    continue;
                }
                let resumed = resumed.unwrap();
                let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let count = saves.clone();
                let hook = Arc::new(move |stage: &'static str| {
                    assert_eq!(stage,"checkpoint");
                    count.fetch_add(1,std::sync::atomic::Ordering::Relaxed);
                    Ok(())
                });
                let gate = run_directional_chain(&pool,&resumed,&runtime,&budget,&cancel,&shutdown,now,Some(hook)).await.unwrap();
                assert_eq!(saves.load(std::sync::atomic::Ordering::Relaxed),1);
                assert!(gate.accepted);
                assert_eq!(gate.result["best"],json!(reference.best));
                let state = recovery::load(&pool,&resumed,&identity(&resumed)).await.unwrap();
                assert!(state.replay_committed && state.gate.is_some());
                assert_eq!((state.checkpoint_sequence,core::directional_checkpoint_sequence(&state.checkpoint.unwrap()).unwrap()),(3,2));
                let result: core::StudyOutcome = serde_json::from_value(state.search_result.unwrap()).unwrap();
                assert_eq!((result.progress.evaluated_candidates,result.detector_passes),(2,4));
                assert!(result.progress.elapsed_seconds >= 115.0);
                let mut reference = reference;
                reference.progress.elapsed_seconds = result.progress.elapsed_seconds;
                assert_eq!(result,reference);
                assert_eq!(identity(&recovery::active_job(&pool,&next).await.unwrap().unwrap()),identity(&job));
                budget.assert_compute_released();
                assert!(db::stop(&pool,owner,id).await.unwrap());
                scheduler::drain_stops(&pool,&next).await.unwrap();
                scheduler::release(&pool,&next).await.unwrap();
                continue;
            }
            let Completed(empty) = search(&resumed, restored.clone(), late, None, None).await.unwrap() else { panic!() };
            assert_eq!((empty.reason,empty.progress.evaluated_candidates,empty.detector_passes),(TerminationReason::TimeBudget,0,0));
            let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
            let fault = {
                let (pool, owner, observed) = (pool.clone(), resumed.clone(), observed.clone());
                let handle = tokio::runtime::Handle::current();
                Arc::new(move |stage: &'static str| {
                    if stage != "checkpoint" { return Ok(()); }
                    // Read back the committed row independently before discarding its ACK.
                    let state = std::thread::scope(|scope| scope.spawn(||
                        handle.block_on(recovery::load(&pool, &owner, &identity(&owner)))
                    ).join().unwrap())?;
                    let mut attempts = observed.lock().unwrap();
                    attempts.push((state.checkpoint_sequence, state.checkpoint.unwrap()));
                    if attempts.len() <= losses { return Err(sqlx::Error::PoolTimedOut.into()); }
                    Ok(())
                }) as crate::continuous::runtime::PersistenceFault
            };
            let result = search(&resumed, restored, deadline-chrono::Duration::seconds(10), Some(1), Some(fault)).await;
            let score = reference.baseline.as_ref().unwrap().score;
            assert!(score.is_some(), "{id}: {reference:?}");
            if losses == 3 {
                assert_eq!(result.unwrap_err().code, "persistence_unconfirmed");
            } else {
                let Suspended(first) = result.unwrap() else { panic!() };
                assert_eq!((first.sequence, first.progress.evaluated_candidates),(1,1));
                assert_eq!(first.progress.best_score, score);
            }
            let attempts = Arc::try_unwrap(observed).unwrap().into_inner().unwrap();
            assert_eq!(attempts.len(), (losses + 1).min(3));
            assert!(attempts.iter().all(|row| row == &attempts[0] && row.0 == 2));
            budget.assert_compute_released();
            let cursor = async |j: &scheduler::ChainJob| {
                let state = recovery::load(&pool,j,&identity(j)).await.unwrap();
                let bytes = state.checkpoint.unwrap();
                (state.checkpoint_sequence,core::directional_checkpoint_sequence(&bytes).unwrap(),db::frozen::checksum(&bytes))
            };
            let saved = cursor(&resumed).await;
            assert_eq!((saved.0,saved.1),(2,1));
            assert_eq!(saved.2, db::frozen::checksum(&attempts[0].1));
            scheduler::release(&pool,&next).await.unwrap();
            let next = scheduler::claim_owner(&pool,"third").await.unwrap().unwrap();
            scheduler::recover_owner(&pool,&next).await.unwrap();
            assert!(recovery::load(&pool,&resumed,&identity(&resumed)).await.is_err());
            assert!(recovery::save_checkpoint(&pool,&resumed,&identity(&resumed),&attempts[0].1,runtime.max_runtime_bytes).await.is_err());
            let resumed = recovery::active_job(&pool,&next).await.unwrap().unwrap();
            assert_eq!(identity(&resumed),identity(&job));
            assert_eq!(cursor(&resumed).await,saved);
            let replay = async |j: &scheduler::ChainJob| crate::continuous::runtime::replay_directional_winner(
                &pool,j,&runtime,&budget,&cancel,&shutdown).await;
            assert_eq!(replay(&resumed).await.err().unwrap().code,"search_result_missing");
            assert_eq!(cursor(&resumed).await,saved);
            let restored = Arc::new(restore(&resumed).await.unwrap());
            assert_eq!(digest(&restored),expected);
            let Completed(expired) = search(&resumed, restored.clone(), late, None, None).await.unwrap() else { panic!() };
            assert_eq!(expired.reason, TerminationReason::TimeBudget);
            assert_eq!((expired.progress.evaluated_candidates, expired.detector_passes), (1,2));
            assert_eq!(expired.baseline, reference.baseline);
            let winner = expired.best.unwrap();
            assert_eq!(winner.trial_index,0);
            assert_eq!(Some(winner.score),score);
            assert_eq!(cursor(&resumed).await,saved);
            drop(restored);
            budget.assert_compute_released();
            let Completed(active) = finish(&resumed, deadline-chrono::Duration::seconds(5)).await.unwrap() else { panic!() };
            assert_eq!(active.reason, TerminationReason::TrialBudget);
            assert_eq!(active.progress.evaluated_candidates, 2);
            assert!(active.progress.elapsed_seconds >= 115.0);
            assert_eq!(active.detector_passes, 4);
            assert_eq!(active.baseline.as_ref().unwrap().evaluated_minutes, 30);
            let end = cursor(&resumed).await;
            assert_eq!((end.0,end.1),(3,2));
            let mut reference = reference;
            reference.progress.elapsed_seconds = active.progress.elapsed_seconds;
            assert_eq!(active,reference);
            assert_eq!(active.best.as_ref().unwrap().matrix.len(),4);
            budget.assert_compute_released();
            scheduler::release(&pool,&next).await.unwrap();
            let next = scheduler::claim_owner(&pool,"fourth").await.unwrap().unwrap();
            scheduler::recover_owner(&pool,&next).await.unwrap();
            assert!(next.token > resumed.lease.token);
            assert!(finish(&resumed,late).await.is_err());
            assert!(replay(&resumed).await.is_err());
            assert!(scheduler::finish_search(&pool,&resumed,&json!(active),true).await.is_err());
            let resumed = recovery::active_job(&pool,&next).await.unwrap().unwrap();
            assert_eq!(identity(&resumed),identity(&job));
            assert_eq!((resumed.study_id,resumed.generation_id,resumed.observation_cutoff,resumed.research_deadline),
                (job.study_id,job.generation_id,48900,Some(deadline)));
            let state = recovery::load(&pool,&resumed,&identity(&resumed)).await.unwrap();
            assert!(state.search_result.is_some() && state.gate.is_none() && !state.replay_committed);
            assert_eq!(finish(&resumed,late).await.unwrap(),Completed(active.clone()));
            let best = active.best.as_ref().unwrap();
            let analyze = async |j: &scheduler::ChainJob| crate::continuous::runtime::directional_gate(
                &pool,j,&runtime,&budget,&cancel,&shutdown,None).await;
            assert_eq!(analyze(&resumed).await.err().unwrap().code,"replay_missing");
            assert!(!recovery::load(&pool,&resumed,&identity(&resumed)).await.unwrap().replay_committed);
            let output = replay(&resumed).await.unwrap();
            assert_eq!((output.raw.from_unix,output.raw.to_unix,output.raw.context.observation_cutoff),(47587,48937,48900));
            assert_eq!(output.raw.params,best.params);
            assert_eq!(output.raw.provenance,best.provenance);
            assert_eq!(output.evaluation.summary,best.support);
            assert_eq!(output.evaluation.summary.score,Some(best.score));
            assert_eq!(output.evaluation.matrix,best.matrix);
            assert_eq!(output.raw.instruments.len(),2);
            for (row,symbol) in output.raw.instruments.iter().zip(["ABC","DEF"]) {
                assert_eq!(row.instrument.symbol,symbol);
                if (side == "long") == (symbol == "ABC") {
                    assert_eq!(row.setups.len(),1);
                    let setup = &row.setups[0];
                    assert_eq!((setup.open_time_unix,setup.close_time_unix),(48660,48720));
                    assert_eq!(setup.direction, if side == "long" { setups_domain::RecommendationDirection::Long }
                        else { setups_domain::RecommendationDirection::Short });
                    assert_eq!(setup.figure.available_at,setup.close_time_unix);
                } else { assert!(row.setups.is_empty()); }
            }
            let original = output.raw.clone();
            drop(output);
            budget.assert_compute_released();
            let batch = async || sqlx::query_as::<_,(i32,i64,i64)>("select replay_batch_id,
                (select count(*) from replay_batches where continuous_generation_id=$1),
                (select count(*) from replay_runs where continuous_generation_id=$1)
                from continuous_generations where id=$1").bind(job.generation_id).fetch_one(&pool).await.unwrap();
            let saved_batch = batch().await;
            assert_eq!((saved_batch.1,saved_batch.2),(1,2));
            scheduler::release(&pool,&next).await.unwrap();
            let next = scheduler::claim_owner(&pool,"fifth").await.unwrap().unwrap();
            scheduler::recover_owner(&pool,&next).await.unwrap();
            assert!(next.token > resumed.lease.token);
            assert!(replay(&resumed).await.is_err());
            assert!(analyze(&resumed).await.is_err());
            let resumed = recovery::active_job(&pool,&next).await.unwrap().unwrap();
            assert_eq!(identity(&resumed),identity(&job));
            let recovered = replay(&resumed).await.unwrap();
            assert_eq!(recovered.raw, original);
            assert_eq!(recovered.evaluation.summary,best.support);
            assert_eq!(recovered.evaluation.matrix,best.matrix);
            drop(recovered);
            assert_eq!(resumed.config["minMeanExpectancy"].as_f64(),Some(threshold));
            // Observe the actual committed tuple before losing each ACK. xmin catches identical rewrites.
            let generation = job.generation_id;
            let gate_row = async move |pool: &sqlx::PgPool| sqlx::query_as::<_,(String,String)>(
                "select a.xmin::text, jsonb_build_array(gate_result,gate_mean,gate_selected,gate_accepted,
                 gate_expectancy_required,checkpoint_sequence,checkpoint_hash,e.id,e.xmin::text,o.xmin::text,o.payload_sha256)::text
                 from continuous_runtime_artifacts a join continuous_generations g on g.id=a.generation_id
                 join study_expectancy_artifacts e on e.id=g.expectancy_artifact_id and e.source_generation_id=g.id
                 join study_original_outcomes o on o.artifact_id=e.id and o.source_key=e.artifact_key
                 where a.generation_id=$1 and gate_result is not null and gate_expectancy_required")
                .bind(generation).fetch_all(pool).await;
            let recommend = async |j: &scheduler::ChainJob| crate::continuous::runtime::directional_recommendation(
                &pool,j,&runtime,&budget,&cancel).await;
            assert_eq!(outcome(&resumed).await.err().unwrap().code,"gate_missing");
            assert_eq!(recommend(&resumed).await.unwrap_err().code,"gate_missing");
            assert!(gate_row(&pool).await.unwrap().is_empty());
            let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
            let fault = {
                let (pool, observed) = (pool.clone(), observed.clone());
                let handle = tokio::runtime::Handle::current();
                Arc::new(move |stage: &'static str| {
                    if stage != "gate" { return Ok(()); }
                    let rows = tokio::task::block_in_place(|| handle.block_on(gate_row(&pool)))?;
                    assert_eq!(rows.len(),1);
                    let mut attempts = observed.lock().unwrap();
                    attempts.push(rows);
                    if attempts.len() <= losses { return Err(sqlx::Error::PoolTimedOut.into()); }
                    Ok(())
                }) as crate::continuous::runtime::PersistenceFault
            };
            let first = crate::continuous::runtime::directional_gate(&pool,&resumed,&runtime,&budget,&cancel,&shutdown,Some(fault)).await;
            let attempts = Arc::try_unwrap(observed).unwrap().into_inner().unwrap();
            assert_eq!(attempts.len(),(losses+1).min(3));
            assert!(attempts.iter().all(|row| row == &attempts[0]));
            budget.assert_compute_released();
            let decision = analyze(&resumed).await.unwrap();
            if losses == 3 {
                assert_eq!(first.err().unwrap().code,"persistence_unconfirmed");
            } else {
                let first = first.unwrap();
                assert_eq!((first.result,first.selected,first.mean,first.accepted),
                    (decision.result.clone(),decision.selected.clone(),decision.mean,decision.accepted));
            }
            assert_eq!(gate_row(&pool).await.unwrap(),attempts[0]);
            assert_eq!(cursor(&resumed).await,end);
            assert_eq!(batch().await,saved_batch);
            let analysis: core::ContinuousEvaluation = serde_json::from_value(decision.result["analysis"].clone()).unwrap();
            let selected: core::RobustCell = serde_json::from_value(decision.selected.clone().unwrap()).unwrap();
            let accepted = decision.accepted;
            assert_eq!(decision.mean,Some(1.125));
            assert_eq!(analysis.evaluation.matrix,best.matrix);
            assert_eq!(analysis.evaluation.summary,best.support);
            let expected_pair = core::select_robust_cell(&best.matrix,&[5.,10.],&[5.,10.],1).unwrap().unwrap();
            assert_eq!(selected,expected_pair);
            assert_eq!((best.trial_index,best.analytics.time_shift_minutes),if side == "long" { (0,0) } else { (1,1) });
            assert_eq!(analysis.evaluation.matrix.iter().map(|cell| cell.risk_expectancy.unwrap()).collect::<Vec<_>>(),[1.,0.5,2.,1.]);
            assert_eq!((selected.tp_pct,selected.sl_pct,selected.raw_r,selected.mean_r),(10.,5.,2.,1.125));
            assert_eq!(accepted,threshold == 1.125, "{id} threshold={threshold}");
            let (artifact,minutes) = sqlx::query_as::<_,(i64,serde_json::Value)>("select e.id,o.minutes
                from study_expectancy_artifacts e join study_original_outcomes o on o.artifact_id=e.id
                join replay_batches b on b.expectancy_artifact_id=e.id where e.source_study_id=$1
                and e.revision_key='original' and b.id=$2 and o.kernel='original-historical-close-1'")
                .bind(job.study_id).bind(saved_batch.0).fetch_one(&pool).await.unwrap();
            assert_eq!(minutes,json!([{"signalCloseUnix":48720,"tpCount":1,"slCount":0,"closedCount":1,"sumR":2.0}]));
            let saved = setups_db::expectancy::get(&pool,&job.lease.owner_id,artifact).await.unwrap().unwrap();
            let source = &saved.identity;
            assert_eq!(source.owner_id,job.lease.owner_id);
            assert_eq!((source.generation_id,source.study_id,source.slot_id),(generation,job.study_id,job.slot_id));
            assert_eq!((source.from_unix,source.to_unix,source.observation_cutoff),(47587,48937,48900));
            assert_eq!((source.tp_pct,source.sl_pct),(10.,5.));
            assert_eq!(source.provenance,json!(best.provenance));
            assert_eq!(source.effective_analytics,json!(best.analytics));
            assert_eq!(saved.key,setups_db::expectancy::artifact_key(source).unwrap());
            let numeric: setups_domain::expectancy::ExpectancyArtifact = serde_json::from_value(saved.numerical_snapshot).unwrap();
            assert_eq!(numeric.source.provenance.algorithm_id,id);
            assert_eq!(json!(numeric.source.direction),json!(side));
            assert_eq!(numeric.selected_cell.as_ref().unwrap().raw_r.as_ref().copied(),Some(2.));
            assert_eq!(numeric.matrix_mean_r.as_ref().copied(),Some(1.125));
            let read_original = async |owner: &str, study| setups_db::study_display::original_observed(
                &pool,owner,study,Some(artifact),"UTC").await.unwrap();
            assert!(read_original("other",job.study_id).await.is_none());
            assert!(read_original(&job.lease.owner_id,job.study_id+1).await.is_none());
            let original_day = read_original(&job.lease.owner_id,job.study_id).await.unwrap();
            assert_eq!(original_day.fidelity,"native_original");
            assert_eq!(original_day.daily.len(),1);
            let day = &original_day.daily[0];
            assert_eq!((day.day_unix,day.tp_count,day.sl_count,day.closed_count,day.sum_r,day.mean_r),(0,1,0,1,2.,Some(2.)));
            let recommendation = recommend(&resumed).await.unwrap();
            assert_eq!(recommendation.is_some(),accepted);
            let expected_result = json!({"best":best,"analytics":analysis,"selectedCell":selected,
                "meanExpectancy":1.125,"recommendation":recommendation,"setupSetId":format!("batch-{}",saved_batch.0)});
            let verify_outcome = async |j: &scheduler::ChainJob| {
                let result = outcome(j).await.unwrap();
                assert_eq!(result.result,expected_result);
                assert_eq!((result.accepted,result.mean,result.selected),(accepted,Some(1.125),decision.selected.clone()));
                assert!(sqlx::query_scalar::<_,bool>("select status='running' and result is null and accepted is null
                    from continuous_generations where id=$1").bind(j.generation_id).fetch_one(&pool).await.unwrap());
            };
            verify_outcome(&resumed).await;
            if let Some(rec) = &recommendation {
                use setups_domain::{RecommendationDirection, RecommendationProvenance};
                assert_eq!(rec.direction, if side == "long" { RecommendationDirection::Long } else { RecommendationDirection::Short });
                assert_eq!((rec.tp_pct,rec.sl_pct,rec.raw_r,rec.mean_r,rec.robust_score),(10.,5.,2.,1.125,selected.robust_score));
                assert_eq!((rec.time_shift_minutes,rec.price_change_pct,rec.cluster_enabled,rec.cluster_gap_minutes),
                    (best.analytics.time_shift_minutes,best.analytics.price_change_pct,best.analytics.cluster_enabled,best.analytics.cluster_gap_minutes));
                assert_eq!(rec.provenance, RecommendationProvenance {
                    algorithm_id: id.into(), algorithm_version: "1".into(), optimizer_version: best.provenance.optimizer_version.clone(),
                    seed: 42, snapshot_hash: best.provenance.snapshot_hash.clone(), captured_at: best.provenance.captured_at.clone(),
                    from_unix: 47587, to_unix: 48937, observation_cutoff: 48900,
                });
            }
            let head = recovery::active_job(&pool,&next).await.unwrap().unwrap();
            assert_eq!(identity(&head),identity(&job));
            let state = recovery::load(&pool,&head,&identity(&head)).await.unwrap();
            assert!(state.replay_committed && state.gate.is_some());
            scheduler::release(&pool,&next).await.unwrap();
            let next = scheduler::claim_owner(&pool,"sixth").await.unwrap().unwrap();
            scheduler::recover_owner(&pool,&next).await.unwrap();
            assert!(next.token > resumed.lease.token);
            assert!(analyze(&resumed).await.is_err());
            assert!(recommend(&resumed).await.is_err());
            assert!(outcome(&resumed).await.is_err());
            assert!(!recovery::save_gate(&pool,&resumed,&identity(&resumed),&decision).await.unwrap());
            let resumed = recovery::active_job(&pool,&next).await.unwrap().unwrap();
            assert_eq!(identity(&resumed),identity(&job));
            let verify_gate = async || {
                assert_eq!(read_original(&job.lease.owner_id,job.study_id).await.unwrap().source_identity,original_day.source_identity);
                assert_eq!(recommend(&resumed).await.unwrap(),recommendation);
                verify_outcome(&resumed).await;
                let saved = analyze(&resumed).await.unwrap();
                assert_eq!((saved.accepted,saved.mean,saved.selected),(accepted,Some(1.125),decision.selected.clone()));
                assert_eq!(saved.result["sha256"],decision.result["sha256"]);
                assert_eq!(serde_json::from_value::<core::ContinuousEvaluation>(saved.result["analysis"].clone()).unwrap(),analysis);
            };
            verify_gate().await;
            if losses == 0 && threshold == 1.125 {
                previous_batch = Some(saved_batch.0);
            } else {
                let other = previous_batch.unwrap();
                assert_ne!(other,saved_batch.0);
                let replace_batch = async |batch_id: i32| {
                    assert_eq!(sqlx::query("update continuous_generations set replay_batch_id=$2 where id=$1")
                        .bind(generation).bind(batch_id).execute(&pool).await.unwrap().rows_affected(),1);
                };
                replace_batch(other).await;
                assert_eq!(outcome(&resumed).await.err().unwrap().code,"database_error");
                assert_eq!(recommend(&resumed).await.unwrap(),recommendation);
                replace_batch(saved_batch.0).await;
                verify_outcome(&resumed).await;
            }
            assert_eq!(gate_row(&pool).await.unwrap(),attempts[0]);
            assert_eq!(cursor(&resumed).await,end);
            budget.assert_compute_released();
            assert_eq!(batch().await,saved_batch);
            sqlx::query("update optimization_studies set result=jsonb_set(result,'{best,provenance,snapshotHash}',to_jsonb('wrong'::text)) where id=$1")
                .bind(job.study_id).execute(&pool).await.unwrap();
            assert_eq!(replay(&resumed).await.err().unwrap().code,"invalid_persisted_replay");
            assert_eq!(analyze(&resumed).await.err().unwrap().code,"invalid_directional_gate");
            assert_eq!(recommend(&resumed).await.unwrap_err().code,"invalid_directional_gate");
            sqlx::query("update optimization_studies set result=$2 where id=$1").bind(job.study_id).bind(json!(active)).execute(&pool).await.unwrap();
            assert_eq!(cursor(&resumed).await,end);
            budget.assert_compute_released();
            sqlx::query("update continuous_frozen_chunks set checksum=repeat('0',64) where generation_id=$1").bind(job.generation_id).execute(&pool).await.unwrap();
            assert_eq!(restore(&resumed).await.err().unwrap().code,"frozen_input_storage");
            verify_gate().await;
            assert_eq!(replay(&resumed).await.unwrap().raw,original);
            // Even when the input cannot be decoded, reading the completed study never reruns it.
            assert_eq!(finish(&resumed,late).await.unwrap(),Completed(active.clone()));
            assert_eq!(sqlx::query("update replay_runs set setups=jsonb_set(setups,'{0,figure,id}',to_jsonb('wrong'::text))
                where continuous_generation_id=$1 and jsonb_array_length(setups)>0")
                .bind(job.generation_id).execute(&pool).await.unwrap().rows_affected(),1);
            assert_eq!(replay(&resumed).await.err().unwrap().code,"invalid_persisted_replay");
            verify_gate().await;
            verify_gate().await;
            if threshold == 1.125 && losses == 0 {
                previous_gate = Some((job.generation_id, decision.result.clone()));
            } else if threshold == 1.125 && losses == 1 {
                let (generation, other) = previous_gate.take().unwrap();
                assert_ne!(generation, job.generation_id);
                assert_eq!(other["analysis"], decision.result["analysis"]);
                sqlx::query("update continuous_runtime_artifacts set gate_result=$2 where generation_id=$1")
                    .bind(job.generation_id).bind(other).execute(&pool).await.unwrap();
                assert_eq!(analyze(&resumed).await.err().unwrap().code,"invalid_directional_gate");
                assert_eq!(recommend(&resumed).await.unwrap_err().code,"invalid_directional_gate");
                sqlx::query("update continuous_runtime_artifacts set gate_result=$2 where generation_id=$1")
                    .bind(job.generation_id).bind(&decision.result).execute(&pool).await.unwrap();
                verify_gate().await;
            }
            sqlx::query("update continuous_runtime_artifacts set gate_accepted=not gate_accepted where generation_id=$1")
                .bind(job.generation_id).execute(&pool).await.unwrap();
            assert_eq!(analyze(&resumed).await.err().unwrap().code,"invalid_directional_gate");
            assert_eq!(recommend(&resumed).await.unwrap_err().code,"invalid_directional_gate");
            // Even a matching checksum cannot override the original job threshold.
            use sha2::{Digest, Sha256};
            let checksum = |flag: bool| format!("{:x}",Sha256::digest(serde_json::to_vec(
                &("directional-gate-v1",identity(&resumed),best,&analysis,selected,flag)).unwrap()));
            assert_eq!(decision.result["sha256"],checksum(accepted));
            sqlx::query("update continuous_runtime_artifacts set gate_result=jsonb_set(gate_result,'{sha256}',to_jsonb($2::text)) where generation_id=$1")
                .bind(job.generation_id).bind(checksum(!accepted)).execute(&pool).await.unwrap();
            assert_eq!(recommend(&resumed).await.unwrap_err().code,"invalid_directional_gate");
            assert_eq!(outcome(&resumed).await.err().unwrap().code,"invalid_directional_gate");
            assert_eq!(chain(&resumed,late,&cancel,&shutdown).await.err().unwrap().code,"invalid_directional_gate");
            assert_eq!(identity(&recovery::active_job(&pool,&next).await.unwrap().unwrap()),identity(&job));
            assert_eq!(batch().await,saved_batch);
            assert_eq!(cursor(&resumed).await,end);
            budget.assert_compute_released();
            assert!(db::stop(&pool,owner,id).await.unwrap());
            scheduler::drain_stops(&pool,&next).await.unwrap();
            scheduler::release(&pool,&next).await.unwrap();
            assert!(sqlx::query_scalar::<_,bool>("select not exists(select 1 from continuous_generations where status='running')
                and not exists(select 1 from continuous_processes where active_generation_id is not null or active_study_id is not null)
                and not exists(select 1 from continuous_owner_lanes where lease_owner is not null)
                and not exists(select 1 from continuous_runtime_artifacts) and not exists(select 1 from continuous_frozen_chunks)")
                .fetch_one(&pool).await.unwrap());
        }
        if automatic_actual {
            assert_eq!(automatic_actualized.iter().map(|(id,_)|*id).collect::<Vec<_>>(),
                vec!["triangles_bullish","triangles_bearish"]);
            pool.close().await;
            return;
        }
        Box::pin(alternating_queued_studies(&pool,&runtime,"triangle-queue",[&[0.6],&[0.8]],1.125,4)).await;
        Box::pin(alternating_queued_studies(&pool,&runtime,"triangle-mixed",[&[0.6,0.9],&[0.8,1.0,1.2]],1.5,8)).await;
        Box::pin(background_queued_studies(&pool,&runtime)).await;
        for id in ["triangles_bullish","triangles_bearish"] {
            let config = sqlx::query_scalar::<_,serde_json::Value>("select config from continuous_processes
                where owner_id='triangle-queue' and algorithm_id=$1").bind(id).fetch_one(&pool).await.unwrap();
            Box::pin(restart_after_checkpoint(&pool,&runtime,id,&config)).await;
        }
        Box::pin(competing_studies(&pool,&runtime)).await;
        pool.close().await;
    }

    #[tokio::test]
    async fn directional_continuous_snapshot_freezes_prefix_and_releases_budget() {
        use crate::continuous::{ContinuousRuntimeConfig, normalize_config, runtime::acquire_directional_snapshot};
        use crate::resources::ComputeBudget;
        use setups_db::continuous::scheduler::{ChainJob, OwnerLease};
        let mut runtime = ContinuousRuntimeConfig::default();
        runtime.optimizer.max_snapshot_bytes = 8 << 30;
        let budget = ComputeBudget::new(0, 0, 64 << 20);
        let (url, server) = mock_market(None, false, None).await;
        let start = chrono::DateTime::from_timestamp(48_757, 123_456_000).unwrap();
        for (id, side) in [("triangles_bullish", "long"), ("triangles_bearish", "short")] {
            let (sources, market) = mixed_market();
            let config = serde_json::from_value(json!({
                "lookbackDays":1.0/64.0,"minSetupsPerDay":[0,0.6],"adaptiveEnabled":false,
                "study":{"algorithmId":id,"algorithmVersion":"1","direction":side,"seed":42,"maxSeconds":120,
                    "instruments":market.instruments,"algorithmParams":market.algorithm_params,"analyticsParams":market.analytics_params}
            })).unwrap();
            let config = normalize_config(config, id, &runtime.optimizer).unwrap();
            let mut spec = config.study.clone();
            spec["fromUnix"] = json!(47_407);
            spec["toUnix"] = json!(48_757);
            spec["setupMaturity"] = json!(0);
            spec["minSetupsPerDay"] = json!(0.6);
            let job = ChainJob {
                lease: OwnerLease { owner_id: "owner".into(), worker: "worker".into(), token: 1 },
                algorithm_id: id.into(), generation_id: 2, slot_id: 3, study_id: 4, config_revision: 5,
                execution_started_at: start, research_deadline: Some(start + chrono::Duration::seconds(120)),
                observation_cutoff: 48_720, config: json!(config), spec,
            };
            let cancel = CancellationToken::new();
            let acquire = async |job: &ChainJob, url: &str| acquire_directional_snapshot(job, &runtime, url, "fixture", &budget, &cancel).await;
            let frozen = acquire(&job, &url).await.unwrap();
            assert_eq!(frozen.spec.algorithm_id, id);
            assert_eq!(json!(frozen.spec.direction), side);
            assert_eq!((frozen.spec.from_unix, frozen.spec.to_unix, frozen.spec.min_setups_per_day), (47_407, 48_757, 0.6));
            assert_eq!(frozen.context.observation_cutoff, 48_720);
            assert_eq!(frozen.snapshots.len(), 2);
            for (snapshot, source) in frozen.snapshots.iter().zip(sources) {
                assert_eq!((snapshot.instrument_id, snapshot.canonical_start, snapshot.cutoff), (source.instrument_id, 0, 48_720));
                assert_eq!(snapshot.rows.len(), 16 * 2 + 12);
                assert_eq!(snapshot.rows[0], source.rows[0]);
                assert_eq!(snapshot.rows.last(), Some(&(48_660, source.rows[11].1)));
                assert!(snapshot.rows.iter().all(|(open, _)| open + 60 <= snapshot.cutoff));
            }
            assert_eq!(catalog_id(&frozen.catalog, &frozen.spec.instruments[1]).unwrap(), 43);
            assert!(budget.try_acquire(1, 64 << 20, 0).is_none());
            assert!(budget.try_acquire(1, 1 << 20, 0).is_some());
            let per_instrument = (CONTROL_BYTES + 812 * 4 * size_of::<(i64, ExactOhlcv)>()) as u64;
            let (tx, mut pages) = tokio::sync::mpsc::channel(1);
            let (paused, task) = mock_market(None, false, Some(tx)).await;
            for count in 1..=2 {
                let mut scope = job.clone();
                let instruments = json!(&job.spec["instruments"].as_array().unwrap()[..count]);
                scope.spec["instruments"] = instruments.clone();
                scope.config["study"]["instruments"] = instruments;
                let peak = (32 << 20) + count as u64 * per_instrument;
                for (ceiling, reservation) in [(8 << 30, peak), (1 << 20, 1 << 20)] {
                    let mut limits = runtime.clone();
                    limits.optimizer.max_snapshot_bytes = ceiling;
                    let exact = ComputeBudget::new(0,0,reservation);
                    let read = acquire_directional_snapshot(&scope,&limits,&paused,"fixture",&exact,&cancel);
                    let observe = async {
                        for _ in 0..count {
                            let release = pages.recv().await.unwrap();
                            assert_eq!(exact.io_reservation(),reservation);
                            release.send(()).unwrap();
                        }
                    };
                    let (result,()) = tokio::time::timeout(std::time::Duration::from_secs(5),async {
                        tokio::join!(read,observe)
                    }).await.unwrap();
                    let snapshot = result.unwrap();
                    assert_eq!(snapshot.snapshots.len(),count);
                    for (actual,reference) in snapshot.snapshots.iter().zip(&frozen.snapshots) {
                        assert_eq!(actual.instrument_id,reference.instrument_id);
                        assert_eq!(actual.rows,reference.rows);
                    }
                    let usage = exact.compute_usage();
                    assert_eq!((usage.0,usage.2),(0,0));
                    assert!(usage.1>0 && usage.1<reservation);
                    eprintln!("{side} instruments={count} ceiling={ceiling} reserved={reservation} retained={}",usage.1);
                    drop(snapshot);
                    exact.assert_compute_released();
                }
                let short = ComputeBudget::new(0,0,peak-1);
                let refused = acquire_directional_snapshot(&scope,&runtime,&url,"fixture",&short,&cancel).await;
                assert_eq!(refused.err().unwrap().code,"resource_limit");
                short.assert_compute_released();
            }
            let mut tiny = runtime.clone();
            tiny.optimizer.max_snapshot_bytes = CONTROL_BYTES;
            let refused = acquire_directional_snapshot(&job,&tiny,&url,"fixture",&budget,&cancel).await;
            assert_eq!(refused.err().unwrap().code,"resource_limit");
            drop(frozen);
            budget.assert_compute_released();
            let too_small = ComputeBudget::new(0, 0, 32 << 20);
            let refused = acquire_directional_snapshot(&job, &runtime, &url, "fixture", &too_small, &cancel).await;
            assert_eq!(refused.err().unwrap().code, "resource_limit");
            too_small.assert_compute_released();
            let mut missing = job.clone();
            missing.spec["instruments"][1]["symbol"] = json!("MISSING");
            missing.config["study"]["instruments"][1]["symbol"] = json!("MISSING");
            assert_eq!(acquire(&missing, &url).await.err().unwrap().code, "instrument_not_found");
            budget.assert_compute_released();
            let interrupt = async {
                pages.recv().await.unwrap().send(()).unwrap();
                let _second = pages.recv().await.unwrap();
                assert_eq!(budget.io_reservation(), (32 << 20) + 2 * per_instrument);
                cancel.cancel();
            };
            let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(acquire(&job, &paused), interrupt)
            }).await.unwrap();
            assert_eq!(result.err().unwrap().code, "cancelled");
            budget.assert_compute_released();
            task.abort();
            let _ = task.await;
        }
        server.abort();
        let _ = server.await;
    }

    async fn competing_studies(pool:&sqlx::PgPool,runtime:&crate::continuous::ContinuousRuntimeConfig) {
        use setups_db::continuous::{self as db,maintenance};
        use tokio::time::{Duration,timeout};
        let sides = [("parallel-long","triangles_bullish","long",0),("parallel-short","triangles_bearish","short",1)];
        for (owner,id,_,_) in sides {
            let config = sqlx::query_scalar::<_,serde_json::Value>("select config from continuous_processes
                where owner_id='triangle-queue' and algorithm_id=$1").bind(id).fetch_one(pool).await.unwrap();
            let frequency = config["minSetupsPerDay"][0].as_f64().unwrap();
            assert!(db::configure(pool,owner,id,&config,&[frequency]).await.unwrap());
            assert!(db::start(pool,owner,id).await.unwrap());
        }
        let budget = crate::resources::ComputeBudget::process();
        budget.assert_compute_released();
        let (tx,mut checkpoints) = tokio::sync::mpsc::channel(2);
        let mut runtime = runtime.clone();
        runtime.workers = 2;
        runtime.max_concurrent_chains = 2;
        runtime.checkpoint_barrier = Some(tx);
        let working = runtime.optimizer.max_working_bytes as u64;
        let (tx,mut reads) = tokio::sync::mpsc::channel(2);
        let (url,server) = market_server(None,false,Some(tx),true).await;
        let handle = crate::continuous::runtime::start_continuous_runtime(pool.clone(),url,"fixture".into(),runtime).await.unwrap();
        let limit = Duration::from_secs(30);
        let observed = timeout(limit,async {
            // Each chain fetches its instruments serially, so two blocked requests imply distinct chains.
            let first = reads.recv().await.unwrap();
            let second = reads.recv().await.unwrap();
            let io = budget.io_reservation();
            assert!(io>=2*(32<<20));
            for (owner,_,_,_) in sides {
                assert_eq!(maintenance::set_paused(pool,owner,true).await.unwrap().active_chains,1);
            }
            let advance = async |reads:&mut tokio::sync::mpsc::Receiver<tokio::sync::oneshot::Sender<()>>,
                checkpoints:&mut tokio::sync::mpsc::Receiver<(u64,tokio::sync::oneshot::Sender<()>)>| {
                reads.recv().await.unwrap().send(()).unwrap();
                let (seq,release) = checkpoints.recv().await.unwrap();
                assert_eq!(seq,1);
                release
            };
            first.send(()).unwrap();
            let a = advance(&mut reads,&mut checkpoints).await;
            let one = budget.compute_usage();
            assert_eq!(one.0,1);
            assert!(one.1>one.2 && one.2>=working+(32<<20));
            let parallel = budget.try_acquire(1,0,0).is_some();
            let finish = async |checkpoints:&mut tokio::sync::mpsc::Receiver<(u64,tokio::sync::oneshot::Sender<()>)>| {
                let (seq,release) = checkpoints.recv().await.unwrap();
                assert_eq!(seq,2);
                release.send(()).unwrap();
            };
            second.send(()).unwrap();
            reads.recv().await.unwrap().send(()).unwrap();
            let mut held = Some(a);
            if !parallel {
                // Both HTTP streams are free. The first worker still holds the sole CPU.
                while !budget.admission_busy() || budget.compute_usage().2!=working {
                    let failures = sqlx::query_as::<_,(String,String)>("select owner_id,error->>'code' from continuous_processes
                        where owner_id in ('parallel-long','parallel-short') and error is not null").fetch_all(pool).await.unwrap();
                    assert!(failures.is_empty(),"expected a CPU waiter, got {failures:?}");
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                assert_eq!(budget.compute_usage().0,1);
                assert!(budget.compute_usage().1>one.1-one.2+working);
                assert!(checkpoints.try_recv().is_err());
                eprintln!("competing directional single CPU occupied with queued admission: {:?}",budget.compute_usage());
                held.take().unwrap().send(()).unwrap();
                finish(&mut checkpoints).await;
            }
            let (seq,b) = checkpoints.recv().await.unwrap();
            assert_eq!(seq,1);
            let both = budget.compute_usage();
            let active = if parallel {2} else {1};
            assert_eq!(both.0,active);
            if parallel { assert_eq!(both.2,working*2); } else { assert!(both.2>=working); }
            assert!(both.1>both.2);
            let heads = sqlx::query_as::<_,(String,i64,i64,Vec<u8>)>("select g.owner_id,g.id,g.study_id,a.checkpoint
                from continuous_generations g join continuous_runtime_artifacts a on a.generation_id=g.id
                join continuous_owner_lanes l on l.owner_id=g.owner_id and l.lease_token=g.lease_token
                where g.owner_id in ('parallel-long','parallel-short') and l.lease_owner is not null and g.status='running'
                and a.snapshot_manifest is not null and a.checkpoint_sequence=2 order by g.owner_id").fetch_all(pool).await.unwrap();
            assert_eq!(heads.len(),active);
            for (_,_,_,bytes) in &heads { assert_eq!(setups_optimizer::directional_checkpoint_sequence(bytes).unwrap(),1); }
            eprintln!("competing directional io={io} first={one:?} checkpoint={both:?} heads={active}");
            if let Some(a) = held { a.send(()).unwrap(); }
            b.send(()).unwrap();
            for _ in 0..active { finish(&mut checkpoints).await; }
            for (owner,_,_,_) in sides {
                while maintenance::status(pool,owner).await.unwrap().state!="drained" { tokio::time::sleep(Duration::from_millis(25)).await; }
            }
        }).await;
        timeout(limit,handle.stop()).await.unwrap();
        server.abort(); let _ = server.await;
        observed.unwrap();
        budget.assert_compute_released();
        for (owner,id,side,trial) in sides {
            let rows = sqlx::query_as::<_,(i64,i64,i64,serde_json::Value)>("select
                (select count(*) from continuous_generations where owner_id=$1),(select count(*) from optimization_studies where owner_id=$1),
                (select count(*) from adaptive_profile_handoffs where owner_id=$1),s.result->'best'->'trialIndex'
                from continuous_generations g join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id
                join continuous_owner_lanes l on l.owner_id=g.owner_id and l.lease_owner is null
                join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
                join adaptive_profile_handoffs h on h.generation_id=g.id and h.owner_id=g.owner_id and h.slot_id=g.slot_id
                where g.owner_id=$1 and g.algorithm_id=$2 and s.owner_id=g.owner_id and s.algorithm_id=g.algorithm_id
                and s.continuous_slot_id=g.slot_id and s.spec=g.spec and g.spec->>'direction'=$3 and g.status='completed'
                and s.status='completed' and g.accepted and h.status='pending' and p.retry_count=0 and p.active_generation_id is null
                and g.result->'recommendation'->>'direction'=$3 and g.result->'best'=s.result->'best'
                and s.result->>'detectorPasses'='4' and s.result->'progress'->>'evaluatedCandidates'='2'")
                .bind(owner).bind(id).bind(side).fetch_all(pool).await.unwrap();
            assert_eq!(rows,vec![(1,1,1,json!(trial))]);
            let accept = || setups_db::continuous::profiles::accept_handoffs(pool,owner);
            assert_eq!(accept().await.unwrap(),1);
            assert_eq!(accept().await.unwrap(),0);
            assert!(db::live::pending_adaptive_slots(pool,owner).await.unwrap().is_empty());
            db::profiles::set_permission(pool,owner,id,true).await.unwrap();
            let pending=setups_db::continuous::live::pending_adaptive_slots(pool,owner).await.unwrap();
            assert_eq!(pending.len(),1);
            let profile=&pending[0].profile;
            assert_eq!(profile.algorithm_id,id);
            assert_eq!(profile.spec["direction"],side);
            assert_eq!(profile.params["timeframes"],json!(["2m","1m"]));
            assert!(sqlx::query_scalar::<_,bool>("select exists(select 1 from adaptive_profile_handoffs h
                join continuous_generations g on g.id=h.generation_id where h.owner_id=$1 and h.status='accepted'
                and g.id=$2 and g.spec=$3 and g.result#>'{best,params}'=$4 and g.result#>'{best,analytics}'=$5)")
                .bind(owner).bind(profile.generation_id).bind(&profile.spec).bind(&profile.params).bind(&profile.analytics)
                .fetch_one(pool).await.unwrap());
        }
    }

    async fn restart_after_checkpoint(pool:&sqlx::PgPool,runtime:&crate::continuous::ContinuousRuntimeConfig,id:&str,
        config:&serde_json::Value) {
        use crate::continuous::runtime::start_continuous_runtime;
        use setups_db::continuous::{self as db,maintenance};
        use tokio::time::{Duration,timeout};
        let owner = format!("restart-{id}");
        let frequency = config["minSetupsPerDay"][0].as_f64().unwrap();
        assert!(db::configure(pool,&owner,id,config,&[frequency]).await.unwrap());
        assert!(db::start(pool,&owner,id).await.unwrap());
        let (tx,mut rx) = tokio::sync::mpsc::channel(1);
        let mut runtime = runtime.clone();
        runtime.checkpoint_barrier = Some(tx);
        let limit = Duration::from_secs(30);
        let budget = crate::resources::ComputeBudget::process();
        let (url,server) = market_server(None,false,None,true).await;
        let first = start_continuous_runtime(pool.clone(),url.clone(),"fixture".into(),runtime.clone()).await.unwrap();
        let (sequence,hold) = timeout(limit,rx.recv()).await.unwrap().unwrap();
        assert_eq!(sequence,1);
        let status = maintenance::set_paused(pool,&owner,true).await.unwrap();
        assert_eq!((status.active_chains,status.resumable_chains),(1,1));
        let head = async || sqlx::query_as::<_,(serde_json::Value,i64,bool,i64,Vec<u8>)>("select
            jsonb_build_array(g.id,s.id,g.slot_id,g.spec,g.execution_started_at,g.observation_cutoff,g.research_deadline,a.identity,a.snapshot_manifest),
            g.lease_token,l.lease_owner is not null,a.checkpoint_sequence,a.checkpoint
            from continuous_generations g join continuous_owner_lanes l on l.owner_id=g.owner_id and l.lease_token=g.lease_token
            join continuous_processes p on p.active_generation_id=g.id and p.active_study_id=g.study_id
            join optimization_studies s on s.id=g.study_id join continuous_runtime_artifacts a on a.generation_id=g.id
            where g.owner_id=$1 and g.algorithm_id=$2 and g.status='running' and s.status='running' and s.result is null
            and p.retry_count=0 and p.error is null and not g.recovery_pending and a.snapshot_manifest is not null
            and not exists(select 1 from adaptive_profile_handoffs where owner_id=$1)")
            .bind(&owner).bind(id).fetch_one(pool).await.unwrap();
        let mut saved = head().await;
        assert!(saved.2);
        assert_eq!(saved.0[3]["algorithmVersion"],config["study"]["algorithmVersion"]);
        assert_eq!(saved.0[3]["algorithmParams"],config["study"]["algorithmParams"]);
        assert_eq!((saved.3,setups_optimizer::directional_checkpoint_sequence(&saved.4).unwrap()),(2,1));
        // Keep the barrier closed: only the real runtime shutdown can release the first worker.
        timeout(limit,first.stop()).await.unwrap();
        drop(hold);
        budget.assert_compute_released();
        saved.2 = false;
        assert_eq!(head().await,saved);
        server.abort(); let _ = server.await;
        let second = start_continuous_runtime(pool.clone(),url,"fixture".into(),runtime).await.unwrap();
        let (sequence,release) = timeout(limit,rx.recv()).await.unwrap().unwrap();
        assert_eq!(sequence,2);
        let resumed = head().await;
        assert_eq!(resumed.0,saved.0);
        assert!(resumed.2 && resumed.1==saved.1+1);
        assert_eq!((resumed.3,setups_optimizer::directional_checkpoint_sequence(&resumed.4).unwrap()),(3,2));
        release.send(()).unwrap();
        timeout(limit,async {
            while maintenance::status(pool,&owner).await.unwrap().state!="drained" {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        timeout(limit,second.stop()).await.unwrap();
        budget.assert_compute_released();
        let rows = sqlx::query_as::<_,(String,i64,i64,i64)>("select g.result->'recommendation'->>'direction',
            (select count(*) from continuous_generations where owner_id=$1),(select count(*) from optimization_studies where owner_id=$1),
            (select count(*) from adaptive_profile_handoffs where owner_id=$1)
            from continuous_generations g join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id
            join continuous_owner_lanes l on l.owner_id=g.owner_id and l.lease_owner is null and l.lease_token=g.lease_token
            join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
            join adaptive_profile_handoffs h on h.owner_id=g.owner_id and h.generation_id=g.id and h.slot_id=g.slot_id
            where g.owner_id=$1 and g.lease_token=$2 and g.status='completed' and s.status='completed' and g.accepted
            and p.retry_count=0 and p.active_generation_id is null and p.active_study_id is null and h.status='pending'
            and s.result->>'detectorPasses'='4' and s.result->'progress'->>'evaluatedCandidates'='2'
            and jsonb_build_array(g.id,s.id,g.slot_id,g.spec,g.execution_started_at,g.observation_cutoff,g.research_deadline)=$3")
            .bind(&owner).bind(resumed.1).bind(json!(&saved.0.as_array().unwrap()[..7])).fetch_all(pool).await.unwrap();
        assert_eq!(rows,vec![(config["study"]["direction"].as_str().unwrap().to_owned(),1,1,1)]);
    }

    async fn background_queued_studies(pool:&sqlx::PgPool,runtime:&crate::continuous::ContinuousRuntimeConfig) {
        use axum::{body::{Body,to_bytes},http::{Request,StatusCode}};
        use tower::ServiceExt;
        async fn call(app:&axum::Router,method:&str,path:&str,body:Option<&serde_json::Value>,status:StatusCode)->serde_json::Value {
            let request=Request::builder().method(method).uri(path).header("x-api-key","fixture-key");
            let request=if let Some(body)=body {request.header("content-type","application/json").body(Body::from(body.to_string())).unwrap()}
                else {request.body(Body::empty()).unwrap()};
            let response=app.clone().oneshot(request).await.unwrap();
            let code=response.status();
            let value=serde_json::from_slice::<serde_json::Value>(&to_bytes(response.into_body(),1024*1024).await.unwrap()).unwrap();
            assert_eq!(code,status,"{method} {path}: {value}");
            value
        }
        let app=crate::continuous::tests::router_with_pool(pool.clone());
        let mut configured=std::collections::BTreeMap::new();
        for id in ["triangles_bullish","triangles_bearish"] {
            let config = sqlx::query_scalar::<_,serde_json::Value>("select config from continuous_processes
                where owner_id='triangle-queue' and algorithm_id=$1").bind(id).fetch_one(pool).await.unwrap();
            let path=format!("/v1/continuous-studies/{id}");
            let saved=call(&app,"PUT",&path,Some(&config),StatusCode::OK).await;
            assert_eq!(saved["algorithmId"],id);
            assert_eq!(saved["desiredRunning"],false);
            let started=call(&app,"POST",&format!("{path}/start"),None,StatusCode::ACCEPTED).await;
            assert_eq!(started["algorithmId"],id);
            assert_eq!(started["desiredRunning"],true);
            assert_eq!(started["config"],saved["config"]);
            configured.insert(id.to_owned(),saved["config"].clone());
        }
        background_queued_studies_started(pool,runtime,app,"fixture-key",configured,false).await;
    }

    async fn background_queued_studies_started(pool:&sqlx::PgPool,runtime:&crate::continuous::ContinuousRuntimeConfig,
        app:axum::Router,key:&str,configured:std::collections::BTreeMap<String,serde_json::Value>,browser:bool) {
        use setups_db::continuous::{self as db,maintenance};
        use axum::{body::{Body,to_bytes},http::{Request,StatusCode}};
        use tower::ServiceExt;
        use tokio::time::{Duration,timeout};
        let owner = db::ADMIN_OWNER;
        let counts = async || sqlx::query_as::<_,(i64,i64,i64)>("select
            (select count(*) from continuous_generations where owner_id=$1),
            (select count(*) from optimization_studies where owner_id=$1),
            (select count(*) from adaptive_profile_handoffs where owner_id=$1)")
            .bind(owner).fetch_one(pool).await.unwrap();
        assert_eq!(counts().await,(0,0,0));
        let (tx,mut rx) = tokio::sync::mpsc::channel(1);
        let (url,server) = market_server(None,browser,Some(tx),true).await;
        let handle = crate::continuous::runtime::start_continuous_runtime(pool.clone(),url,"fixture".into(),runtime.clone()).await.unwrap();
        let observed = timeout(Duration::from_secs(30),async {
            let mut jobs = Vec::new();
            loop {
                tokio::select! {
                    release = rx.recv() => {
                        let release = release.unwrap();
                        let job = sqlx::query_as::<_,(i64,i64,String)>("select g.id,g.study_id,g.algorithm_id
                            from continuous_generations g join continuous_owner_lanes l using(owner_id)
                            where g.owner_id=$1 and g.status='running' and l.lease_owner is not null")
                            .bind(owner).fetch_one(pool).await.unwrap();
                        // Multiple instrument reads belong to one generation. Drain only on the next generation.
                        if jobs.last()!=Some(&job) {
                            jobs.push(job);
                            if jobs.len()==2 {
                                let status = maintenance::set_paused(pool,owner,true).await.unwrap();
                                assert_eq!((status.state,status.active_chains),("draining",1));
                                assert_eq!(counts().await,(2,2,1));
                            }
                        }
                        release.send(()).unwrap();
                    },
                    _ = tokio::time::sleep(Duration::from_millis(50)), if jobs.len()>=2 => {
                        if maintenance::status(pool,owner).await.unwrap().state=="drained" { break jobs; }
                    }
                }
            }
        }).await;
        let joined = timeout(Duration::from_secs(15),handle.stop()).await;
        server.abort(); let _ = server.await;
        joined.expect("continuous runtime did not join");
        crate::resources::ComputeBudget::process().assert_compute_released();
        let jobs = observed.expect("scheduler did not complete both sides");
        assert_eq!(counts().await,(2,2,2));
        assert!(sqlx::query_scalar::<_,bool>("select lease_owner is null from continuous_owner_lanes where owner_id=$1")
            .bind(owner).fetch_one(pool).await.unwrap());
        let completed = sqlx::query_as::<_,(i64,i64,String)>("select g.id,s.id,g.algorithm_id from continuous_generations g
            join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id and s.owner_id=g.owner_id
            join adaptive_profile_handoffs h on h.generation_id=g.id and h.owner_id=g.owner_id and h.slot_id=g.slot_id
            join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
            where g.owner_id=$1 and g.status='completed' and s.status='completed' and g.accepted and h.status='pending'
            and p.active_generation_id is null and p.active_study_id is null and p.retry_count=0
            and g.result->'recommendation'->>'direction'=case g.algorithm_id when 'triangles_bullish' then 'long'
                when 'triangles_bearish' then 'short' end order by g.id")
            .bind(owner).fetch_all(pool).await.unwrap();
        assert_eq!(completed,jobs);
        assert_eq!(jobs.len(),2);
        assert_ne!(jobs[0].2,jobs[1].2);

        // A pending warmup belongs to its own winner; it is not permission to go live.
        let profiles = async || sqlx::query_as::<_,(i64,i64,String)>("select g.id,s.study_id,p.algorithm_id
            from adaptive_profiles p join continuous_slots s on s.id=p.id and s.owner_id=p.owner_id
                and s.algorithm_id=p.algorithm_id and s.min_setups_per_day=p.min_setups_per_day
            join continuous_generations g on g.id=p.accepted_generation_id and g.slot_id=p.id
                and g.owner_id=p.owner_id and g.algorithm_id=p.algorithm_id and g.study_id=s.study_id
            join adaptive_profile_handoffs h on h.generation_id=g.id and h.owner_id=p.owner_id and h.slot_id=p.id
            join adaptive_live_permissions a on a.owner_id=p.owner_id and a.algorithm_id=p.algorithm_id
            where p.owner_id=$1 and h.status='accepted' and h.error is null and p.desired_running
                and s.pending_generation_id=g.id and s.pending_status='warming' and s.active_generation_id is null
                and not a.enabled and g.live_init_attempts=0
                and g.spec->>'direction'=g.result->'recommendation'->>'direction' order by g.id")
            .bind(owner).fetch_all(pool).await.unwrap();
        for expected in [2,0] {
            assert_eq!(db::profiles::accept_handoffs(pool,owner).await.unwrap(),expected);
            assert_eq!(profiles().await,jobs);
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from adaptive_profiles where owner_id=$1")
                .bind(owner).fetch_one(pool).await.unwrap(),2);
            assert_eq!(counts().await,(2,2,2));
        }

        let get_profile = async |url:String| {
            let request = || Request::get(&url);
            let denied = app.clone().oneshot(request().body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(denied.status(),StatusCode::UNAUTHORIZED);
            let response = app.clone().oneshot(request().header("x-api-key",key).body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(),StatusCode::OK,"{url}");
            serde_json::from_slice::<serde_json::Value>(&to_bytes(response.into_body(),1024*1024).await.unwrap()).unwrap()
        };
        let mut winners = Vec::new();
        for (generation,study,algorithm) in &jobs {
            let (slot,spec,result) = sqlx::query_as::<_,(i64,serde_json::Value,serde_json::Value)>(
                "select slot_id,spec,result from continuous_generations where owner_id=$1 and id=$2 and accepted")
                .bind(owner).bind(generation).fetch_one(pool).await.unwrap();
            let list = get_profile(format!("/v1/adaptive-profiles?algorithmId={algorithm}")).await;
            assert_eq!(list["total"],1);
            assert_eq!(list["profiles"].as_array().unwrap().len(),1);
            let summary = &list["profiles"][0];
            assert_eq!(summary["studyId"],*study);
            assert_eq!(summary["direction"],result["recommendation"]["direction"]);
            assert!(summary.get("spec").is_none() && summary.get("result").is_none());
            let detail = get_profile(format!("/v1/adaptive-profiles/{slot}")).await;
            for profile in [summary,&detail] {
                assert_eq!(profile["id"],slot);
                assert_eq!(profile["algorithmId"],algorithm.as_str());
                assert_eq!(profile["acceptedGenerationId"],*generation);
                assert_eq!(profile["pendingGenerationId"],*generation);
            }
            assert_eq!(detail["ownerId"],owner);
            assert_eq!(detail["spec"],spec);
            assert_eq!(detail["result"],result);
            let configured=configured.get(algorithm).unwrap();
            assert_eq!(detail["minSetupsPerDay"],configured["minSetupsPerDay"][0]);
            assert_eq!(detail["spec"]["minSetupsPerDay"],configured["minSetupsPerDay"][0]);
            for (key,value) in configured["study"].as_object().unwrap() {
                assert_eq!(detail["spec"].get(key).unwrap(),value,"{algorithm}: {key}");
            }
            winners.push((slot,detail));
        }
        assert_eq!(profiles().await,jobs);

        // Exercise the worker's pending projection only; never claim a warmup lease.
        assert!(db::live::pending_adaptive_slots(pool,owner).await.unwrap().is_empty());
        // Let Chromium inspect the original profiles before the offline fault injections.
        if browser { return; }
        for (index,enabled,visible) in [(0,true,0..1),(1,true,0..2),(0,false,1..2),(1,false,0..0)] {
            assert!(matches!(db::profiles::set_permission(pool,owner,&jobs[index].2,enabled).await.unwrap(),
                db::profiles::PermissionOutcome::Saved));
            let pending = db::live::pending_adaptive_slots(pool,owner).await.unwrap();
            assert_eq!(pending.len(),visible.len());
            for i in visible {
                let (generation,study,algorithm) = &jobs[i];
                let (slot,winner) = &winners[i];
                let candidate = pending.iter().find(|p|p.profile.slot_id==*slot).unwrap();
                assert_eq!(candidate.expected_active_generation_id,None);
                assert_eq!(candidate.warmup_status,"warming");
                let profile = &candidate.profile;
                assert_eq!(profile.owner_id,owner);
                assert_eq!(&profile.algorithm_id,algorithm);
                assert_eq!(profile.generation_id,*generation);
                assert_eq!(profile.study_id,*study);
                assert_eq!(profile.direction,if algorithm=="triangles_bullish" {"long"} else {"short"});
                assert_eq!(profile.spec,winner["spec"]);
                assert_eq!(profile.result,winner["result"]);
                assert!(profile.params.is_object() && profile.analytics.is_object());
                assert_eq!(profile.params,winner["result"]["best"]["params"]);
                assert_eq!(profile.analytics,winner["result"]["best"]["analytics"]);
                assert_eq!(profile.selected_cell,winner["result"]["selectedCell"]);
            }
        }
        assert_eq!(profiles().await,jobs);

        let post_profile = async |path:&str,action:&str,body:&serde_json::Value| {
            let request = Request::post(format!("{path}/{action}"))
                .header("x-api-key",key).header("content-type","application/json")
                .body(Body::from(body.to_string())).unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(),StatusCode::OK,"{path}/{action}");
            serde_json::from_slice::<serde_json::Value>(&to_bytes(response.into_body(),8192).await.unwrap()).unwrap()
        };
        for (index,(slot,winner)) in winners.iter().enumerate() {
            let path = format!("/v1/adaptive-profiles/{slot}");
            let peer = format!("/v1/adaptive-profiles/{}",winners[1-index].0);
            let unchanged = get_profile(peer.clone()).await;
            let mut revision = winner["controlRevision"].as_i64().unwrap();
            for (action,play,status) in [("stop",false,"stopping"),("play",true,"warming")] {
                let body = json!({"requestId":format!("triangle-profile-{slot}-{action}"),
                    "expectedRevision":revision,"expectedGenerationId":winner["acceptedGenerationId"]});
                let post = || post_profile(&path,action,&body);
                let receipt = post().await;
                assert_eq!(receipt["profileId"],*slot);
                assert_eq!(receipt["action"],action);
                assert_eq!(receipt["acceptedGenerationId"],winner["acceptedGenerationId"]);
                assert_eq!(receipt["controlRevision"],revision+1);
                assert_eq!(receipt["desiredRunning"],play);
                assert_eq!(receipt["status"],status);
                assert_eq!(receipt["grantedAttempts"],0);
                assert_eq!(get_profile(peer.clone()).await,unchanged);
                if !play {
                    assert_eq!(get_profile(path.clone()).await["status"],"stopping");
                    db::profiles::acknowledge_stops(pool,owner).await.unwrap();
                }
                let current = get_profile(path.clone()).await;
                assert_eq!(current["status"],if play {"warming"} else {"stopped"});
                assert_eq!(current["desiredRunning"],play);
                assert_eq!(current["controlRevision"],revision+1);
                for key in ["id","algorithmId","acceptedGenerationId","spec","result"] {
                    assert_eq!(current[key],winner[key],"{action}: {key}");
                }
                assert_eq!(current["pendingGenerationId"],if play {winner["acceptedGenerationId"].clone()} else {json!(null)});
                assert_eq!(post().await,receipt);
                assert_eq!(get_profile(path.clone()).await,current);
                assert_eq!(get_profile(peer.clone()).await,unchanged);
                assert!(sqlx::query_scalar::<_,bool>("select count(*)=2 and bool_and(not a.enabled and s.active_generation_id is null and g.live_init_attempts=0)
                    from adaptive_profiles p join adaptive_live_permissions a using(owner_id,algorithm_id)
                    join continuous_slots s on s.id=p.id join continuous_generations g on g.id=p.accepted_generation_id where p.owner_id=$1")
                    .bind(owner).fetch_one(pool).await.unwrap());
                revision += 1;
            }
            assert_eq!(profiles().await,jobs);
            assert_eq!(counts().await,(2,2,2));
        }

        // Model the exhausted generation and released pending pointer without claiming a live lane.
        for (index,(slot,winner)) in winners.iter().enumerate() {
            let path = format!("/v1/adaptive-profiles/{slot}");
            let peer = format!("/v1/adaptive-profiles/{}",winners[1-index].0);
            let unchanged = get_profile(peer.clone()).await;
            let generation = winner["acceptedGenerationId"].as_i64().unwrap();
            let exhaust = async |limit:i32| {
                let error = json!({"code":"fixture_timeout","attempt":limit});
                let next:serde_json::Value = sqlx::query_scalar("with exhausted as (
                    update continuous_generations set live_init_attempts=live_init_attempt_limit,live_init_status='exhausted',
                        live_init_error=$4,live_init_deadline=null,live_init_next_attempt_at=clock_timestamp()+interval '30 seconds'
                    where id=$1 and slot_id=$2 and live_init_attempt_limit=$3 and live_init_attempts=$3-3 and accepted
                    returning id,live_init_next_attempt_at)
                    update continuous_slots s set pending_generation_id=null,pending_status='error',pending_error=$4,
                        readiness_frontier=null,status='error',updated_at=now() from exhausted e
                    where s.id=$2 and s.pending_generation_id=e.id and s.active_generation_id is null returning to_jsonb(e.live_init_next_attempt_at)")
                    .bind(generation).bind(slot).bind(limit).bind(&error).fetch_one(pool).await.unwrap();
                (error,next)
            };
            let (error,next) = exhaust(3).await;
            let before = get_profile(path.clone()).await;
            assert_eq!(before["initializationStatus"],"exhausted");
            let revision = before["controlRevision"].as_i64().unwrap();
            let body = json!({"requestId":format!("triangle-exhausted-{slot}"),"expectedRevision":revision,"expectedGenerationId":generation});
            let play = || post_profile(&path,"play",&body);
            let receipt = play().await;
            assert_eq!(receipt["requestId"],body["requestId"]);
            assert_eq!(receipt["profileId"],*slot);
            assert_eq!(receipt["acceptedGenerationId"],generation);
            assert_eq!(receipt["attemptsBefore"],3);
            assert_eq!(receipt["limitBefore"],3);
            assert_eq!(receipt["before"]["status"],"exhausted");
            assert_eq!(receipt["before"]["error"],error);
            assert_eq!(receipt["before"]["nextAttemptAt"],next);
            assert_eq!(receipt["grantedAttempts"],3);
            assert_eq!(receipt["attemptLimit"],6);
            assert_eq!(receipt["controlRevision"],revision+1);
            for spent in [3,6] {
                if spent==6 { exhaust(6).await; }
                let current = get_profile(path.clone()).await;
                assert_eq!(current["controlRevision"],revision+1);
                assert_eq!(current["attempts"],spent);
                assert_eq!(current["attemptLimit"],6);
                assert_eq!(current["initializationStatus"],if spent==3 {"retry"} else {"exhausted"});
                assert_eq!(current["pendingGenerationId"],if spent==3 {json!(generation)} else {json!(null)});
                for key in ["id","algorithmId","acceptedGenerationId","spec","result"] {
                    assert_eq!(current[key],winner[key],"Q4: {key}");
                }
                assert_eq!(get_profile(peer.clone()).await,unchanged);
                assert_eq!(play().await,receipt);
                assert_eq!(get_profile(path.clone()).await,current);
                assert_eq!(get_profile(peer.clone()).await,unchanged);
                assert!(sqlx::query_scalar::<_,bool>("select count(*)=2 and bool_and(not a.enabled and s.active_generation_id is null)
                    from adaptive_profiles p join adaptive_live_permissions a using(owner_id,algorithm_id)
                    join continuous_slots s on s.id=p.id where p.owner_id=$1").bind(owner).fetch_one(pool).await.unwrap());
            }
            assert_eq!(counts().await,(2,2,2));
        }
    }

    async fn alternating_queued_studies(pool:&sqlx::PgPool,runtime:&crate::continuous::ContinuousRuntimeConfig,
        owner:&str, frequencies:[&[f64];2], short_gate:f64, turns:usize) {
        use setups_db::continuous::{self as db,scheduler};
        let algorithms = [("triangles_bullish",frequencies[0],120,1.125),("triangles_bearish",frequencies[1],180,short_gate)];
        for (id,list,seconds,gate) in algorithms {
            // Reuse the normalized single-side fixture, not a previously prepared job.
            let mut config = sqlx::query_scalar::<_,serde_json::Value>("select config from continuous_processes
                where owner_id=$1 and algorithm_id=$1").bind(id).fetch_one(pool).await.unwrap();
            config["minSetupsPerDay"] = json!(list);
            config["minMeanExpectancy"] = json!(gate);
            config["study"]["maxSeconds"] = json!(seconds);
            let config = crate::continuous::normalize_config(serde_json::from_value(config).unwrap(),id,&runtime.optimizer).unwrap();
            assert!(db::configure(pool,owner,id,&json!(config),list).await.unwrap());
            assert!(db::start(pool,owner,id).await.unwrap());
        }
        let mut positions = [0usize;2];
        let mut previous = None;
        for turn in 0..turns {
            // Both sides must be eligible, not just the one outside its post-finalize cooldown.
            if turn != 0 { tokio::time::sleep(std::time::Duration::from_millis(1050)).await; }
            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from continuous_processes p where owner_id=$1
                and desired_running and not pause_requested and retry_count=0 and next_attempt_at<=now()
                and exists(select 1 from continuous_slots s where s.owner_id=p.owner_id and s.algorithm_id=p.algorithm_id and s.enabled)")
                .bind(owner).fetch_one(pool).await.unwrap(),2);
            let lease = scheduler::claim_owner(pool,"alternating").await.unwrap().unwrap();
            assert_eq!(lease.owner_id,owner);
            let job = first_queued_study(pool,&lease,runtime).await;
            let index = algorithms.iter().position(|a| a.0==job.algorithm_id).unwrap();
            assert_ne!(previous,Some(index));
            previous = Some(index);
            let (_,list,seconds,gate) = algorithms[index];
            assert_eq!(job.config["minMeanExpectancy"],gate);
            assert_eq!(job.spec["maxSeconds"],seconds);
            assert_eq!(job.spec["minSetupsPerDay"],list[positions[index]]);
            positions[index] = (positions[index]+1)%list.len();
            // The unselected process must retain its cursor even when its peer failed the quality gate.
            for (i,(id,_,_,_)) in algorithms.iter().enumerate() {
                let cursor = sqlx::query_scalar::<_,i32>("select next_slot from continuous_processes where owner_id=$1
                    and algorithm_id=$2 and retry_count=0 and error is null and desired_running")
                    .bind(owner).bind(id).fetch_one(pool).await.unwrap();
                assert_eq!(cursor,positions[i] as i32);
            }
            if turn+1 == turns {
                for (id,_,_,_) in algorithms { assert!(db::stop(pool,owner,id).await.unwrap()); }
                scheduler::drain_stops(pool,&lease).await.unwrap();
            }
            scheduler::release(pool,&lease).await.unwrap();
        }
        for (id,list,seconds,gate) in algorithms {
            let counts = sqlx::query_as::<_,(i64,i64,i64,i64)>("select count(distinct g.id),count(distinct s.id),
                count(distinct g.slot_id),count(distinct h.generation_id) from continuous_generations g
                join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id and s.spec=g.spec
                left join adaptive_profile_handoffs h on h.generation_id=g.id
                where g.owner_id=$1 and g.algorithm_id=$2 and g.accepted=$3
                and (h.generation_id is null or (h.status='pending' and h.owner_id=g.owner_id and h.slot_id=g.slot_id))
                and g.spec->'maxSeconds'=$4 and g.result->'best'=s.result->'best'
                and (not g.accepted or g.result->'recommendation'->>'direction'=g.spec->>'direction')")
                .bind(owner).bind(id).bind(gate==1.125).bind(json!(seconds)).fetch_one(pool).await.unwrap();
            let n = (turns/2) as i64;
            assert_eq!(counts,(n,n,list.len() as i64,if gate==1.125 {n} else {0}));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires fresh triangle_geometry_winner_test on native-http-admission socket"]
    async fn directional_geometry_winner_pg() {
        use setups_db::continuous::{self as db, scheduler};
        let pool = crate::optimization::native_http_admission_tests::isolated_pool("triangle_geometry_winner_test").await;
        let mut runtime = crate::continuous::ContinuousRuntimeConfig::default();
        runtime.optimizer.max_working_bytes = 32 << 20;
        runtime.optimizer.max_snapshot_bytes = 8 << 30;
        for (id,side,quality,shift) in [("triangles_bullish","long",1,0),("triangles_bearish","short",2,1)] {
            let market = mixed_market().1;
            let mut params = json!(market.algorithm_params);
            params.as_object_mut().unwrap().extend(json!({"multiScale":true,"useWicks":true,
                "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":quality}).as_object().unwrap().clone());
            let config = serde_json::from_value(json!({"minMeanExpectancy":1.125,"lookbackDays":1.0/64.0,
                "minSetupsPerDay":[0.6],"adaptiveEnabled":false,"study":{"algorithmId":id,"algorithmVersion":"2",
                "direction":side,"seed":42,"maxSeconds":120,"maxTrials":2,"analyticsSearch":{"timeShiftMinutes":[0,1]},
                "tpLevels":[5,10],"slLevels":[5,10],"minClosedPerCell":1,"horizonMinutes":2,
                "instruments":market.instruments,"algorithmParams":params,"analyticsParams":market.analytics_params}})).unwrap();
            let config = crate::continuous::normalize_config(config,id,&runtime.optimizer).unwrap();
            assert!(db::configure(&pool,id,id,&json!(config),&[0.6]).await.unwrap());
            assert!(db::start(&pool,id,id).await.unwrap());
            let lease = scheduler::claim_owner(&pool,"geometry").await.unwrap().unwrap();
            let job = tokio::time::timeout(std::time::Duration::from_secs(30),
                Box::pin(first_queued_study(&pool,&lease,&runtime))).await.unwrap();
            let best = sqlx::query_scalar::<_,serde_json::Value>("select s.result->'best' from optimization_studies s
                join replay_batches b on b.continuous_generation_id=s.continuous_generation_id
                where s.id=$1 and s.algorithm_id=$2 and s.spec->>'algorithmVersion'='2'
                and b.algorithm_id=s.algorithm_id and b.algorithm_version=s.spec->>'algorithmVersion'
                and b.params=s.result#>'{best,params}'")
                .bind(job.study_id).bind(id).fetch_one(&pool).await.unwrap();
            assert_eq!(best["params"],config.study["algorithmParams"]);
            assert_eq!(best["params"]["minQuality"],quality);
            assert_eq!(best["analytics"]["timeShiftMinutes"],shift);
            assert!(!db::profiles::permission(&pool,id,id).await.unwrap());
            assert!(db::stop(&pool,id,id).await.unwrap());
            scheduler::drain_stops(&pool,&lease).await.unwrap();
            scheduler::release(&pool,&lease).await.unwrap();
            Box::pin(restart_after_checkpoint(&pool,&runtime,id,&json!(config))).await;
            let owner = format!("restart-{id}");
            let recovered = sqlx::query_scalar::<_,serde_json::Value>("select s.result->'best' from optimization_studies s
                join replay_batches b on b.continuous_generation_id=s.continuous_generation_id
                where s.owner_id=$1 and s.algorithm_id=$2 and s.spec->>'algorithmVersion'='2'
                and b.algorithm_id=s.algorithm_id and b.algorithm_version='2' and b.params=s.result#>'{best,params}'")
                .bind(&owner).bind(id).fetch_one(&pool).await.unwrap();
            assert_eq!(recovered["params"],best["params"]);
            assert_eq!(recovered["analytics"],best["analytics"]);
            assert!(!db::profiles::permission(&pool,&owner,id).await.unwrap());
            eprintln!("{id} v2 checkpoint 1 -> 2 offline, winner shift={shift}, quality={quality}");
        }
        pool.close().await;
    }

    async fn first_queued_study(pool:&sqlx::PgPool, lease:&setups_db::continuous::scheduler::OwnerLease,
        runtime:&crate::continuous::ContinuousRuntimeConfig) -> setups_db::continuous::scheduler::ChainJob {
        use setups_db::continuous::recovery;
        let counts = async || sqlx::query_as::<_,(i64,i64,i64)>("select (select count(*) from continuous_generations),
            (select count(*) from optimization_studies),(select count(*) from adaptive_profile_handoffs)")
            .fetch_one(pool).await.unwrap();
        let (generations,studies,handoffs) = counts().await;
        assert!(recovery::active_job(pool,lease).await.unwrap().is_none());
        assert!(sqlx::query_scalar::<_,bool>("select bool_and(active_generation_id is null and active_study_id is null)
            from continuous_processes where owner_id=$1").bind(&lease.owner_id).fetch_one(pool).await.unwrap());
        // Pause the first candle response to observe the scheduler's actual job without modifying it.
        let (tx,mut rx) = tokio::sync::mpsc::channel(1);
        let (url,server) = market_server(None,false,Some(tx),true).await;
        let owner = crate::continuous::runtime::run_queued_owner(pool,lease,&url,runtime);
        tokio::pin!(owner);
        let release = tokio::select! {
            result = &mut owner => panic!("owner returned before reading candles: {result:?}"),
            release = rx.recv() => release.unwrap(),
        };
        let job = recovery::active_job(pool,lease).await.unwrap().unwrap();
        let side = match job.algorithm_id.as_str() {
            "triangles_bullish" => "long", "triangles_bearish" => "short", other => panic!("unexpected algorithm {other}"),
        };
        assert_eq!(job.spec["algorithmId"],job.algorithm_id);
        assert_eq!(counts().await,(generations+1,studies+1,handoffs));
        let start = job.execution_started_at;
        let seconds = job.spec["maxSeconds"].as_i64().unwrap();
        if lease.owner_id==job.algorithm_id { assert_eq!(seconds,120); }
        assert_eq!(job.research_deadline,Some(start+chrono::Duration::seconds(seconds)));
        assert_eq!(job.observation_cutoff,start.timestamp().div_euclid(60)*60);
        assert_eq!(job.spec["fromUnix"],start.timestamp()-1350);
        assert_eq!(job.spec["toUnix"],start.timestamp());
        assert_eq!(job.spec["direction"],side);
        release.send(()).unwrap();
        loop {
            tokio::select! {
                result = &mut owner => { result.unwrap(); break; },
                Some(release) = rx.recv() => release.send(()).unwrap(),
            }
        }
        server.abort(); let _ = server.await;
        crate::resources::ComputeBudget::process().assert_compute_released();
        assert!(recovery::active_job(pool,lease).await.unwrap().is_none());
        let accepted = job.config["minMeanExpectancy"]==1.125;
        if lease.owner_id==job.algorithm_id { assert!(accepted); }
        assert_eq!(counts().await,(generations+1,studies+1,handoffs+i64::from(accepted)));
        let (result,artifact) = sqlx::query_as::<_,(serde_json::Value,i64)>("select s.result,g.expectancy_artifact_id from continuous_generations g
            join optimization_studies s on s.id=g.study_id and s.continuous_generation_id=g.id
            join continuous_slots slot on slot.id=g.slot_id and slot.owner_id=g.owner_id and slot.algorithm_id=g.algorithm_id
            left join adaptive_profile_handoffs h on h.generation_id=g.id
            join continuous_processes p on p.owner_id=g.owner_id and p.algorithm_id=g.algorithm_id
            where g.id=$1 and s.id=$2 and g.execution_started_at=$3 and g.research_deadline=$4 and g.observation_cutoff=$5
            and g.owner_id=$8 and g.slot_id=$9 and g.algorithm_id=$10 and s.owner_id=g.owner_id
            and s.algorithm_id=g.algorithm_id and s.continuous_slot_id=g.slot_id and slot.min_setups_per_day=(g.spec->>'minSetupsPerDay')::numeric
            and g.spec=$6 and s.spec=g.spec and g.status='completed' and s.status='completed' and g.accepted=$11
            and g.result->'best'=s.result->'best' and g.result->>'meanExpectancy'='1.125'
            and case when g.accepted then h.status='pending' and h.owner_id=g.owner_id and h.slot_id=g.slot_id
                and g.result->'recommendation'->>'direction'=$7
                else h.generation_id is null and g.result->>'recommendation' is null end
            and p.active_generation_id is null and p.active_study_id is null")
            .bind(job.generation_id).bind(job.study_id).bind(start).bind(job.research_deadline).bind(job.observation_cutoff)
            .bind(&job.spec).bind(side).bind(&lease.owner_id).bind(job.slot_id).bind(&job.algorithm_id).bind(accepted).fetch_one(pool).await.unwrap();
        if !accepted {
            let original = setups_db::study_display::original_observed(pool,&lease.owner_id,job.study_id,Some(artifact),"UTC").await.unwrap().unwrap();
            assert!(original.daily.iter().any(|day| day.mean_r==Some(2.0)));
        }
        assert_eq!(result["best"]["trialIndex"],if side=="long" {0} else {1});
        assert_eq!(result["detectorPasses"],4);
        job
    }

    async fn mock_market(pause:Option<(sqlx::PgPool,i64,i64,std::sync::Arc<std::sync::atomic::AtomicBool>)>, bybit: bool,
        gate: Option<tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<()>>>) -> (String,tokio::task::JoinHandle<()>) {
        market_server(pause,bybit,gate,false).await
    }

    async fn market_server(pause:Option<(sqlx::PgPool,i64,i64,std::sync::Arc<std::sync::atomic::AtomicBool>)>, bybit: bool,
        gate: Option<tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<()>>>, relative:bool) -> (String,tokio::task::JoinHandle<()>) {
        market_fixture(pause,bybit,gate,relative,false).await
    }

    async fn market_fixture(pause:Option<(sqlx::PgPool,i64,i64,std::sync::Arc<std::sync::atomic::AtomicBool>)>, bybit: bool,
        gate: Option<tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<()>>>, relative:bool, actual:bool) -> (String,tokio::task::JoinHandle<()>) {
        use axum::{Json,Router,extract::Query,routing::{get,post}};
        use setups_db::optimization::manual as db;
        use serde_json::Value;
        let app=Router::new()
            .route("/ready",get(||async {"ok"}))
            .route("/v1/aggregates/candles",get(move |Query(q):Query<std::collections::HashMap<String,String>>|async move {
                let id=q["instrumentId"].parse::<i64>().unwrap();
                let from=q["fromUnix"].parse::<i64>().unwrap();
                let to=q["toUnix"].parse::<i64>().unwrap();
                let limit=if actual {q["limit"].parse().unwrap()} else if q.contains_key("snapshotRevision") {1} else {406};
                let rows=(from..to).step_by(120).take_while(|at|at+120<=to).take(limit).map(|at|json!({
                    "instrumentId":id,"timeframe":"2m","openTimeUnix":at,"endTimeUnix":at+120,
                    "highTimeUnix":at,"lowTimeUnix":at+60,"timeClosed":true,"realComplete":true,"current":false,
                    "quality":{},"candle":{"open":"2","high":"3","low":"1","close":"2","volume":"2","quoteTurnover":"4"}
                })).collect::<Vec<_>>();
                Json(json!({"candles":rows,"heads":[],"snapshot":{"epoch":"fixture","revision":"2"},"checkedAt":"now"}))
            }))
            .route("/v1/instruments",get(move ||async move {
                let mut data = catalog();
                if bybit { for instrument in &mut data.instruments {instrument.exchange="bybit".into();} }
                Json(data)
            }))
            .route("/v1/candles/tail-batch",post(move |Json(body):Json<Value>|async move {
                let guard=&body["readGuards"][0];
                let to=guard["toUnix"].as_i64().unwrap();
                if !relative && !actual { assert!(matches!(to,720|900|12720|48660|48720|48780|48840|48900|84900)); }
                let origin=if relative {to-48900} else {0};
                Json(json!({"checkedAt":"2026-12-04T00:00:00Z","instruments":[{
                    "instrumentId":guard["instrumentId"],"status":"known","earliestStoredOpenTimeUnix":origin,
                    "candles":[],"missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
            }))
            .route("/v1/candles",get(move|Query(query):Query<std::collections::HashMap<String,i64>>| {
                let pause=pause.clone();
                let gate=gate.clone();
                async move {
                    let pause_is_gated=gate.is_some();
                    let origin=if relative {query["toUnix"]-48900} else {0};
                    let warm=(pause_is_gated && query["toUnix"]==48720) || query["fromUnix"]>origin;
                    if let Some(gate) = gate.filter(|_| !warm && (!actual || query.get("limit") != Some(&1000))) {
                        let (release, wait) = tokio::sync::oneshot::channel();
                        gate.send(release).await.unwrap();
                        if wait.await.is_err() {return Json(json!({"cancelled":true}));}
                    }
                    let source=query["instrumentId"];
                    let to=query["toUnix"];
                    if !relative && !actual { assert!(matches!(to,720|900|12720|48660|48720|48780|48840|48900|84900)); }
                    if !warm {assert_eq!(query["fromUnix"],origin);}
                    let directional_short=source==43 && pause.is_none();
                    if let Some((connection,id,rev,reading))=pause {
                        if source==42 && !reading.load(std::sync::atomic::Ordering::SeqCst) {
                            assert!(matches!(db::control(&connection,"admin",id,rev,false).await.unwrap(),db::Control::Changed(_)));
                        }
                    }
                    let snapshot=if directional_short { mixed_market().0.into_iter().nth(1).unwrap() } else { fixture().0 };
                    let rows:Vec<_>=if actual && to>900 {
                        (query["fromUnix"]..to).step_by(60).filter(|&at|at!=24000).map(|at| {
                            let index=[6000,18000,48000].into_iter().find(|start| (*start..*start+960).contains(&at))
                                .map_or(1,|start| ((at-start)/60) as usize);
                            let r=&snapshot.rows[index].1;
                            json!({"instrumentId":source,"openTimeUnix":at,"open":r.open.to_string(),"high":r.high.to_string(),
                                "low":r.low.to_string(),"close":r.close.to_string(),"volume":"1","quoteTurnover":"2.00"})
                        }).collect()
                    } else if warm || (to==48900 && pause_is_gated) {
                        (query["fromUnix"]..to).step_by(60).map(|at| {
                            let r=&snapshot.rows[if at<origin+48000 {1} else {((at-origin-48000)/60) as usize}].1;
                            json!({"instrumentId":source,"openTimeUnix":at,"open":r.open.to_string(),"high":r.high.to_string(),
                                "low":r.low.to_string(),"close":r.close.to_string(),"volume":r.volume.to_string(),"quoteTurnover":"2.00"})
                        }).collect()
                    } else {[0,12000,48000,84000].into_iter().flat_map(|offset|snapshot.rows.iter().map(move |(at,r)|(at+offset+origin,r)))
                        .filter(|(at,_)|*at<to).map(|(at,r)|json!({
                        "instrumentId":source,"openTimeUnix":at,"open":r.open.to_string(),"high":r.high.to_string(),
                        "low":r.low.to_string(),"close":r.close.to_string(),"volume":r.volume.to_string(),"quoteTurnover":"2.00"
                    })).collect()};
                    Json(json!({"candles":rows,"nextCursorUnix":null}))
                }
            }));
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url=format!("http://{}",listener.local_addr().unwrap());
        (url,tokio::spawn(async move {axum::serve(listener,app).await.unwrap()}))
    }

    fn acquire_then_play(mode:Acquisition) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(isolated_pg::isolated(move |pool|async move {
            use crate::optimization::{manual_runtime,manual_frozen::triangles as storage};
            use setups_db::optimization::manual as db;
            use serde_json::Value;
            let (sample,mut spec)=fixture();
            let mut second=spec.instruments[0].clone();
            second.symbol="DEF".into();
            spec.instruments.push(second);
            spec.max_trials=2;
            spec.max_seconds=60;
            spec.min_closed_per_cell=2;
            spec.analytics_search=serde_json::from_value(json!({"timeShiftMinutes":[0,1]})).unwrap();
            if matches!(mode,Acquisition::Interrupted|Acquisition::Mismatch) {spec.horizon_minutes=3;}
            let config=crate::config::OptimizationConfig{batch_size:2,max_snapshot_bytes:8<<20,..Default::default()};
            let fallback=crate::config::OptimizationConfig{max_snapshot_bytes:1,..Default::default()};
            if matches!(mode,Acquisition::Http) {
                http_admit(&pool,&config,&mut spec).await;
            } else {
                db::create(&pool,"admin","triangles",&json!(spec),&json!({}),None,&config.manual).await.unwrap();
            }
            let job=db::claim(&pool,Some(&json!(config))).await.unwrap().unwrap();
            let id=job.study.id;
            let rev=job.study.manual_control.as_ref().unwrap().revision;
            assert!(db::artifact(&pool,&job,&config.manual).await.unwrap().is_none());
            let interrupted=matches!(mode,Acquisition::Interrupted|Acquisition::Mismatch);
            let first_read=std::sync::Arc::new(std::sync::atomic::AtomicBool::new(interrupted));
            let (url,server)=mock_market(Some((pool.clone(),id,rev,first_read.clone())),false,None).await;
            let stop=CancellationToken::new();
            let available=std::sync::atomic::AtomicBool::new(true);
            let job=if interrupted {
                sqlx::query("update optimization_studies set execution_started_at=to_timestamp(939), manual_spent_ms=1200 where id=$1").bind(id).execute(&pool).await.unwrap();
                let input=acquire_scope(&spec,900,&url,"fixture",config.max_snapshot_bytes,&stop).await.unwrap();
                sqlx::raw_sql("create function interrupt_seal() returns trigger language plpgsql as $$begin raise exception 'test preseal interruption'; end$$; create trigger before_seal before update of snapshot_manifest on manual_runtime_artifacts for each row execute function interrupt_seal()")
                    .execute(&pool).await.unwrap();
                let err=storage::persist(&pool,&job,std::sync::Arc::new(input),&spec,config.max_snapshot_bytes,&config.manual,&stop).await.unwrap_err();
                assert!(err.message.contains("test preseal interruption"),"{}",err.message);
                sqlx::query("drop trigger before_seal on manual_runtime_artifacts").execute(&pool).await.unwrap();
                let identity:Value=sqlx::query_scalar("select identity from manual_runtime_artifacts where study_id=$1 and snapshot_bytes>0 and snapshot_manifest is null and checkpoint is null").bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(db::recover(&pool).await.unwrap(),1);
                let next=db::claim(&pool,Some(&json!(fallback))).await.unwrap().unwrap();
                assert!(next.study.id==id && next.epoch>job.epoch && next.spent_ms>=1200);
                let stale=db::triangles::write(&pool,&job,&identity,1,b"stale",&config.manual).await.unwrap_err();
                assert!(stale.to_string().contains("epoch lost"));
                if matches!(mode,Acquisition::Mismatch) {
                    sqlx::query("update manual_frozen_chunks set checksum=repeat('0',64) where study_id=$1").bind(id).execute(&pool).await.unwrap();
                    let bad=db::reserve(&pool,&next,&identity,config.max_snapshot_bytes*3,&config.manual).await.unwrap_err();
                    assert!(bad.to_string().contains("invalid triangle staging prefix"),"{bad}");
                    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from manual_frozen_chunks where study_id=$1").bind(id).fetch_one(&pool).await.unwrap(),1);
                    sqlx::query("update manual_frozen_chunks set checksum=encode(sha256(payload),'hex') where study_id=$1").bind(id).execute(&pool).await.unwrap();
                    sqlx::query("update manual_runtime_artifacts set identity=jsonb_set(identity,'{cutoff}','960') where study_id=$1").bind(id).execute(&pool).await.unwrap();
                }
                first_read.store(false,std::sync::atomic::Ordering::SeqCst);
                next
            } else {job};
            manual_runtime::execute(&pool,job.clone(),&url,"fixture",&fallback,&stop,&available).await;
            server.abort();
            assert!(server.await.unwrap_err().is_cancelled());
            let (status,error):(String,Option<Value>)=sqlx::query_as("select status,error from optimization_studies where id=$1 and not manual_execution_reserved").bind(id).fetch_one(&pool).await.unwrap();
            if matches!(mode,Acquisition::Mismatch) {
                assert_eq!(status,"failed");
                assert_eq!(error.unwrap()["code"],"manual_frozen_input");
                return;
            }
            assert_eq!(status,"paused","{error:?}");
            let artifact=db::artifact(&pool,&job,&config.manual).await.unwrap().unwrap();
            assert_eq!(artifact.identity["cutoff"],900);
            assert_eq!(setups_optimizer::triangle_checkpoint_sequence(&artifact.checkpoint.unwrap()).unwrap(),0);
            assert!(matches!(db::control(&pool,"admin",id,rev+1,true).await.unwrap(),db::Control::Changed(_)));
            let next=db::claim(&pool,Some(&json!(fallback))).await.unwrap().unwrap();
            assert_eq!(next.study.id,id);
            assert!(next.epoch>job.epoch && next.spent_ms>0);
            let (rows,_)=storage::load(&pool,&next,&spec,900,config.max_snapshot_bytes,&config.manual,&stop).await.unwrap();
            assert_eq!(rows.len(),2);
            for row in rows {assert_eq!(row.rows,sample.rows[..15]);}
            if matches!(mode,Acquisition::Missing) {
                sqlx::query("delete from manual_runtime_artifacts where study_id=$1").bind(id).execute(&pool).await.unwrap();
                manual_runtime::execute(&pool,next,"","",&fallback,&stop,&available).await;
                let code:String=sqlx::query_scalar("select error->>'code' from optimization_studies where id=$1 and status='failed'").bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(code,"manual_frozen_input");
                return;
            }
            manual_runtime::execute(&pool,next,"","",&fallback,&stop,&available).await;
            let (status,result,error,private):(String,Option<Value>,Option<Value>,bool)=sqlx::query_as("select status,result,error,exists(select 1 from manual_runtime_artifacts where study_id=$1) from optimization_studies where id=$1 and not manual_execution_reserved").bind(id).fetch_one(&pool).await.unwrap();
            assert_eq!(status,"completed","{error:?}");
            let result=result.unwrap();
            assert_eq!(result["progress"]["evaluatedCandidates"],2);
            assert!(result["best"].is_object() && !private);
            assert!(setups_db::study_display::original_observed(&pool,"admin",id,None,"UTC").await.unwrap().is_some());
        }));
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_handoff() {
        checkpoint_handoff(Handoff::PauseAck);
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_restart() {
        checkpoint_handoff(Handoff::Restart);
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_restart_bad_manifest() {
        checkpoint_handoff(Handoff::BadManifest);
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_restart_bad_identity() {
        checkpoint_handoff(Handoff::BadIdentity);
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_runtime() { checkpoint_handoff(Handoff::Runtime); }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_runtime_stop() { checkpoint_handoff(Handoff::Stop); }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_checkpoint_pg_runtime_stop_exhausted() { checkpoint_handoff(Handoff::StopExhausted); }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_directional_pg_checkpoint_handoff() {
        checkpoint_handoff(Handoff::Directional(setups_analytics::TradeDirection::Long));
        checkpoint_handoff(Handoff::Directional(setups_analytics::TradeDirection::Short));
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_directional_pg_checkpoint_stop() {
        use setups_analytics::TradeDirection::{Long, Short};
        checkpoint_handoff(Handoff::DirectionalStop(Long));
        checkpoint_handoff(Handoff::DirectionalStop(Short));
    }

    enum Handoff { PauseAck, Restart, Directional(setups_analytics::TradeDirection), DirectionalStop(setups_analytics::TradeDirection), BadManifest, BadIdentity, Runtime, Stop, StopExhausted }

    fn checkpoint_handoff(mode:Handoff) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(isolated_pg::isolated(move |pool|async move {
            use crate::optimization::manual_frozen::triangles as storage;
            use setups_db::optimization::manual as db;
            use setups_optimizer::{ManualSearchControl,ManualSearchExit,CheckpointAction};
            let ([a,mut b],mut spec)=mixed_market();
            if let Handoff::Directional(side)|Handoff::DirectionalStop(side)=mode {
                use setups_analytics::TradeDirection::{Long, Short};
                spec.direction=side;
                spec.algorithm_id=match side {Long=>"triangles_bullish",Short=>"triangles_bearish"}.into();
            } else {
                b.rows=a.rows.clone();
                spec.min_closed_per_cell=2;
            }
            spec.max_trials=12;
            spec.max_seconds=60;
            spec.algorithm_search=serde_json::from_value(json!({"signalMode":["recognition","breakout","retest"],"timeframes":[["2m","1m"],["1m","2m"]]})).unwrap();
            spec.analytics_search=serde_json::from_value(json!({"timeShiftMinutes":[0,1]})).unwrap();
            let input=std::sync::Arc::new((vec![b,a],catalog()));
            let config=crate::config::OptimizationConfig{batch_size:2,max_snapshot_bytes:8<<20,..Default::default()};
            let compute=config.study_limits();
            let limits=db::Limits::default();
            let stop=CancellationToken::new();
            db::create(&pool,"admin",&spec.algorithm_id,&json!(spec),&json!({}),None,&limits).await.unwrap();
            let job=db::claim(&pool,Some(&json!(config))).await.unwrap().unwrap();
            let id=job.study.id;
            let manifest=storage::persist(&pool,&job,input.clone(),&spec,compute.max_snapshot_bytes,&limits,&stop).await.unwrap();
            let runtime=tokio::runtime::Handle::current();
            let connection=pool.clone();
            let rev=job.study.manual_control.as_ref().unwrap().revision;
            let first=storage::search_claimed(&pool,&job,960,&compute,&limits,&stop,move|update| {
                if update.progress.evaluated_candidates==1 {
                    assert!(matches!(runtime.block_on(db::control(&connection,"admin",id,rev,false)).unwrap(),db::Control::Changed(_)));
                }
            }).await.unwrap().unwrap();
            let ManualSearchExit::Suspended(info)=first else {panic!("missing pause")};
            assert_eq!((info.sequence,info.progress.evaluated_candidates),(1,2));
            assert!(info.progress.best_score.is_some());
            let artifact=db::artifact(&pool,&job,&limits).await.unwrap().unwrap();
            let pin=db::triangles::Pin{identity:artifact.identity,manifest,observed:artifact.observation_cutoff.unwrap()};
            let (seq,bytes)=pin.restore(&pool,&job,&limits).await.unwrap().unwrap();
            assert_eq!(seq,1);
            assert_eq!(pin.save(&pool,&job,seq,&bytes,&limits).await.unwrap(),"pausing");
            assert!(pin.save(&pool,&job,seq+2,&bytes,&limits).await.is_err());
            assert!(pin.save(&pool,&job,seq,b"conflict",&limits).await.is_err());
            let stopping=matches!(mode,Handoff::Stop|Handoff::StopExhausted|Handoff::DirectionalStop(_));
            if stopping || matches!(mode,Handoff::Runtime) {
                use crate::optimization::manual_runtime;
                let fallback=crate::config::OptimizationConfig{batch_size:1,max_snapshot_bytes:1,..Default::default()};
                let available=std::sync::atomic::AtomicBool::new(true);
                let shutdown=CancellationToken::new();
                shutdown.cancel();
                manual_runtime::execute(&pool,job.clone(),"","",&fallback,&shutdown,&available).await;
                assert_eq!(db::status(&pool,&job).await.unwrap(),"pausing");
                manual_runtime::execute(&pool,job.clone(),"","",&fallback,&stop,&available).await;
                let (status,progress,error):(String,serde_json::Value,Option<serde_json::Value>)=sqlx::query_as("select status,progress,error from optimization_studies where id=$1 and not manual_execution_reserved").bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(status,"paused","{error:?}");
                assert_eq!(progress["evaluatedCandidates"],2);
                let spent=spec.max_seconds as i64*1000+125;
                if matches!(mode,Handoff::StopExhausted) {
                    sqlx::query("update optimization_studies set manual_spent_ms=$2 where id=$1 and status='paused'").bind(id).bind(spent).execute(&pool).await.unwrap();
                }
                let (expected,trials)=if stopping {
                    assert!(sqlx::query_scalar::<_,bool>("select exists(select 1 from manual_frozen_chunks where study_id=$1)").bind(id).fetch_one(&pool).await.unwrap());
                    let (requested,changed)=db::cancel(&pool,id).await.unwrap().unwrap();
                    assert!(changed && requested.status=="cancel_requested");
                    manual_runtime::settle_one_stop(&pool,&fallback,&stop,&available).await;
                    ("cancelled",2)
                } else {
                    assert!(matches!(db::control(&pool,"admin",id,rev+1,true).await.unwrap(),db::Control::Changed(_)));
                    let next=db::claim(&pool,Some(&json!(fallback))).await.unwrap().unwrap();
                    assert_eq!(next.study.id,id);
                    assert!(next.epoch>job.epoch && next.spent_ms>0);
                    assert_eq!(pin.restore(&pool,&next,&limits).await.unwrap().unwrap().1,bytes);
                    manual_runtime::execute(&pool,next,"","",&fallback,&stop,&available).await;
                    ("completed",12)
                };
                let (status,result,error,private):(String,Option<serde_json::Value>,Option<serde_json::Value>,bool)=sqlx::query_as("select status,result,error,exists(select 1 from manual_runtime_artifacts where study_id=$1) from optimization_studies where id=$1 and not manual_execution_reserved").bind(id).fetch_one(&pool).await.unwrap();
                assert_eq!(status,expected,"{error:?}");
                let result=result.unwrap();
                if matches!(mode,Handoff::StopExhausted) {
                    assert_eq!(result["progress"]["elapsedSeconds"],spent as f64/1000.);
                    assert_eq!(sqlx::query_scalar::<_,i64>("select manual_spent_ms from optimization_studies where id=$1").bind(id).fetch_one(&pool).await.unwrap(),spent);
                }
                if stopping {
                    assert_eq!(result["best"]["score"],progress["bestScore"]);
                    assert_eq!(result["best"]["partial"],true);
                    let ManualSearchExit::Completed{outcome,original_archive:Some(original)}=
                        setups_optimizer::export_triangle_partial(&spec,ExactSnapshot::catalog_rows(&input.1),
                            ExactSnapshot::prefixes(&input.0),&compute,&bytes,limits.max_checkpoint_bytes as usize,||false)
                            .unwrap().unwrap() else {panic!("checkpoint winner missing")};
                    assert_eq!(result["progress"]["evaluatedCandidates"],outcome.progress.evaluated_candidates);
                    assert_eq!(result["detectorPasses"],outcome.detector_passes);
                    let same:bool=sqlx::query_scalar("select s.result->'best'=$2 and o.minutes=$3 and o.source->'modelDaily'=$4 and o.source->'observationCutoff'=$5 and o.source @> $6 from optimization_studies s join study_manual_original_outcomes o on o.study_id=s.id where s.id=$1")
                        .bind(id).bind(json!(outcome.best)).bind(json!(original.minutes.points)).bind(json!(original.minutes.model_daily)).bind(json!(original.observation_cutoff))
                        .bind(json!({"tpPct":original.minutes.tp_pct,"slPct":original.minutes.sl_pct,"kernel":original.minutes.evaluator})).fetch_one(&pool).await.unwrap();
                    assert!(same);
                    assert!(!sqlx::query_scalar::<_,bool>("select exists(select 1 from manual_frozen_chunks where study_id=$1)").bind(id).fetch_one(&pool).await.unwrap());
                    assert!(db::pending_stop(&pool).await.unwrap().is_none());
                    assert!(db::claim(&pool,Some(&json!(config))).await.unwrap().is_none());
                    eprintln!("{} study={id} seq={seq} {status} evaluated={} passes={} winner={} score={} shift={} original_minutes={}",
                        spec.algorithm_id,outcome.progress.evaluated_candidates,outcome.detector_passes,result["best"]["trialIndex"],
                        result["best"]["score"],result["best"]["analytics"]["timeShiftMinutes"],original.minutes.points.len());
                }
                assert_eq!(result["progress"]["evaluatedCandidates"],trials);
                assert!(result["best"].is_object() && !private);
                assert!(setups_db::study_display::original_observed(&pool,"admin",id,None,"UTC").await.unwrap().is_some());
                return;
            }
            if !matches!(mode,Handoff::PauseAck) {
                if matches!(mode,Handoff::BadManifest) {
                    sqlx::query("update manual_runtime_artifacts set snapshot_manifest=jsonb_set(snapshot_manifest,'{version}','1') where study_id=$1").bind(id).execute(&pool).await.unwrap();
                } else if matches!(mode,Handoff::BadIdentity) {
                    sqlx::query("update manual_runtime_artifacts set identity=jsonb_set(identity,'{studyId}','-1') where study_id=$1").bind(id).execute(&pool).await.unwrap();
                }
                assert_eq!(db::recover(&pool).await.unwrap(),1);
                let (status,code):(String,Option<String>)=sqlx::query_as("select status,error->>'code' from optimization_studies where id=$1").bind(id).fetch_one(&pool).await.unwrap();
                if !matches!(mode,Handoff::Restart|Handoff::Directional(_)) {
                    assert_eq!((status.as_str(),code.as_deref()),("failed",Some("manual_pause_checkpoint_incomplete")));
                    return;
                }
                assert_eq!(status,"paused");
            } else {
                assert!(db::pause_ack(&pool,&job,&json!(info.progress),&json!([])).await.unwrap());
            }
            assert!(matches!(db::control(&pool,"admin",id,rev+1,true).await.unwrap(),db::Control::Changed(_)));
            let next=db::claim(&pool,None).await.unwrap().unwrap();
            assert_eq!(next.study.id,id);
            assert!(next.epoch>job.epoch && next.spent_ms>0);
            let restored=pin.restore(&pool,&next,&limits).await.unwrap().unwrap();
            assert_eq!(restored.0,seq);
            assert_eq!(restored.1,bytes);
            assert!(pin.restore(&pool,&job,&limits).await.is_err());
            assert!(pin.save(&pool,&job,seq,&bytes,&limits).await.is_err());
            let bad=StudyLimits{batch_size:1,..compute.clone()};
            assert!(storage::search_claimed(&pool,&next,960,&bad,&limits,&stop,|_|panic!()).await.is_err());
            assert_eq!(next.study.spec,json!(spec));
            let (updates,trace)=std::sync::mpsc::sync_channel(2*spec.max_trials+2);
            let resumed=storage::search_claimed(&pool,&next,960,&compute,&limits,&stop,move|update| {
                let p=update.progress;
                updates.try_send((p.evaluated_candidates,p.scorable_candidates,p.best_score,update.incumbent)).unwrap();
            }).await.unwrap().unwrap();
            let ManualSearchExit::Completed{outcome,original_archive:Some(archive)}=resumed else {panic!("missing restored Original")};
            assert!(outcome.progress.elapsed_seconds>=next.spent_ms as f64/1000.);
            assert_eq!(pin.restore(&pool,&next,&limits).await.unwrap().unwrap().0,6);
            let cancel=CancelToken::new();let pause=CancelToken::new();
            let control=ManualSearchControl{cancel:&cancel,pause:&pause,remaining_budget:std::time::Duration::from_secs(60),resume_checkpoint:None,max_checkpoint_bytes:limits.max_checkpoint_bytes as usize};
            let mut expected=Vec::new();
            let full=ExactSnapshot::search_triangles_resumable(&input.0,&input.1,&spec,&compute,control,|update| {
                let p=update.progress;
                expected.push((p.evaluated_candidates,p.scorable_candidates,p.best_score,update.incumbent));
            },|_,_|Ok(CheckpointAction::Continue)).unwrap().unwrap();
            let ManualSearchExit::Completed{outcome:mut reference,original_archive}=full else {panic!("unexpected pause")};
            // Restore emits the saved counters once, then exactly the uninterrupted suffix.
            let mut trace=trace.into_iter();
            assert_eq!(trace.next(),Some((2,info.progress.scorable_candidates,info.progress.best_score,None)));
            let boundary=expected.iter().position(|u|u.0==2).unwrap();
            assert_eq!(expected[boundary].2,info.progress.best_score);
            assert_eq!(trace.collect::<Vec<_>>(),expected[boundary+1..]);
            reference.progress.elapsed_seconds=outcome.progress.elapsed_seconds;
            assert_eq!(outcome,reference);
            assert_eq!(original_archive,Some(archive));
            if matches!(mode,Handoff::Directional(_)) {
                let winner=outcome.best.as_ref().unwrap();
                assert_eq!(outcome.progress.evaluated_candidates,12);
                // Publish the final sealed checkpoint through the normal fenced runtime.
                crate::optimization::manual_runtime::execute(&pool,next,"","",&config,&stop,&std::sync::atomic::AtomicBool::new(true)).await;
                let saved=setups_db::optimization::get(&pool,id).await.unwrap().unwrap();
                assert_eq!(saved.status,"completed","{:?}",saved.error);
                assert_eq!(saved.spec,json!(spec));
                let result=saved.result.unwrap();
                assert_eq!(result["best"],json!(winner));
                assert_eq!(result["progress"]["evaluatedCandidates"],12);
                assert_eq!(result["detectorPasses"],reference.detector_passes);
                eprintln!("{} study={id} sequence={seq}->6 incumbent={:?} evaluated=2->12 scorable={} passes={} winner={} score={} shift={}",
                    spec.algorithm_id,info.progress.best_score,outcome.progress.scorable_candidates,outcome.detector_passes,
                    winner.trial_index,winner.score,result["best"]["analytics"]["timeShiftMinutes"]);
                return;
            }
            sqlx::query("update manual_runtime_artifacts set checkpoint_sequence=9 where study_id=$1").bind(id).execute(&pool).await.unwrap();
            assert!(storage::search_claimed(&pool,&next,960,&compute,&limits,&stop,|_|panic!()).await.is_err());
            sqlx::query("update manual_runtime_artifacts set checkpoint_sequence=6,checkpoint=set_byte(checkpoint,0,0) where study_id=$1").bind(id).execute(&pool).await.unwrap();
            assert!(pin.restore(&pool,&next,&limits).await.is_err());
        }));
    }

    #[test]
    #[ignore = "requires disposable resistance-manifest Unix-socket TEST_DATABASE_URL"]
    fn triangle_frozen_pg_roundtrip() {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(isolated_pg::isolated(|pool|async move {
            use crate::optimization::manual_frozen::triangles as storage;
            use setups_db::optimization::manual as db;
            use std::sync::Arc;
            let (mut a,mut spec)=fixture();
            let (mut b,_)=fixture();
            b.instrument_id=43;
            let mut second=spec.instruments[0].clone();
            second.symbol="DEF".into();
            spec.instruments.push(second);
            spec.min_closed_per_cell=2;
            let cutoff=600000;
            for s in [&mut a,&mut b] {
                s.cutoff=cutoff;
                let bar=s.rows[1].1;
                s.rows.extend((100..10000).map(|i|(i*60,bar)));
            }
            a.rows[1].1.volume="9007199254740993.00000001".parse().unwrap();
            let input=Arc::new((vec![b,a],catalog()));
            let limits=db::Limits::default();
            db::create(&pool,"admin","triangles",&json!(spec),&json!({}),None,&limits).await.unwrap();
            let job=db::claim(&pool,None).await.unwrap().unwrap();
            let stop=CancellationToken::new();
            let max=8<<20;
            let manifest=storage::persist(&pool,&job,input.clone(),&spec,max,&limits,&stop).await.unwrap();
            assert!(manifest.chunks>1);
            let run=|data:&storage::Input|ExactSnapshot::search_triangles(&data.0,&data.1,&spec,&StudyLimits::default(),&CancelToken::new(),|_|{}).unwrap().unwrap();
            let before=run(&input);
            assert_eq!(manifest.snapshot_hash,before.best.as_ref().unwrap().provenance.snapshot_hash);
            let restored=storage::load(&pool,&job,&spec,cutoff,max,&limits,&stop).await.unwrap();
            assert_eq!(restored.0[0].rows,input.0[1].rows);
            assert_eq!(restored.0[1].rows,input.0[0].rows);
            let mut after=run(&restored);
            after.progress.elapsed_seconds=before.progress.elapsed_seconds;
            assert_eq!(before,after);
            assert!(storage::load(&pool,&job,&spec,cutoff-60,max,&limits,&stop).await.is_err());
            sqlx::query("update manual_runtime_artifacts set snapshot_manifest=jsonb_set(snapshot_manifest,'{sha256}',to_jsonb(repeat('0',64))) where study_id=$1").bind(job.study.id).execute(&pool).await.unwrap();
            assert!(storage::load(&pool,&job,&spec,cutoff,max,&limits,&stop).await.is_err());
        }));
    }

    #[test]
    fn triangle_frozen_roundtrip_offline_search() {
        let (mut a, mut spec) = fixture();
        let (mut b, _) = fixture();
        b.instrument_id = 43;
        b.token.revision = "9007199254740994".into();
        a.rows[1].1.volume = "9007199254740993.00000001".parse().unwrap();
        a.rows[2].1.open = "100.00000001".parse().unwrap();
        a.rows.remove(13);
        b.rows.pop();
        let mut second = spec.instruments[0].clone();
        second.symbol = "DEF".into();
        spec.instruments.push(second);
        spec.min_closed_per_cell = 2;
        spec.algorithm_search =
            serde_json::from_value(json!({"signalMode":["recognition","breakout","retest"]}))
                .unwrap();
        let snapshots = [b, a];
        let run = |s: &[ExactSnapshot], c: &InstrumentsResponse| {
            ExactSnapshot::search_triangles(
                s,
                c,
                &spec,
                &StudyLimits::default(),
                &CancelToken::new(),
                |_| {},
            )
            .unwrap()
            .unwrap()
        };
        let before = run(&snapshots, &catalog());
        let mut bytes = Vec::new();
        let limits = setups_optimizer::FrozenInputCodecLimits {
            max_encoded_bytes: 65536,
            max_decoded_bytes: 65536,
            max_records: 64,
            max_record_bytes: 1024,
        };
        let digest =
            ExactSnapshot::write_frozen(&snapshots, &catalog(), &spec, &mut bytes, &limits)
                .unwrap();
        assert_eq!(digest.encoded_bytes, bytes.len() as u64);
        let (restored, offline) =
            ExactSnapshot::read_frozen(&mut bytes.as_slice(), &spec, &digest, &limits).unwrap();
        assert_eq!(offline, catalog());
        for (original, decoded) in snapshots.iter().rev().zip(&restored) {
            assert_eq!(original.token, decoded.token);
            assert_eq!(original.rows, decoded.rows);
            assert!(original.minutes().eq(decoded.minutes()));
        }
        let mut after = run(&restored, &offline);
        assert!(before.best.as_ref().unwrap().score > 0.);
        // Only elapsed compute time changes on replay.
        after.progress.elapsed_seconds = before.progress.elapsed_seconds;
        assert_eq!(after, before);
        assert_eq!(
            ExactSnapshot::write_frozen(&restored, &offline, &spec, &mut std::io::sink(), &limits)
                .unwrap(),
            digest
        );
    }

    #[test]
    fn triangle_frozen_rejects_corruption_identity_eof_and_limits() {
        use setups_optimizer::FrozenInputCodecLimits;
        let (s, spec) = fixture();
        let snapshots = [s];
        let limits = FrozenInputCodecLimits {
            max_encoded_bytes: 65536,
            max_decoded_bytes: 65536,
            max_records: 64,
            max_record_bytes: 1024,
        };
        let mut bytes = Vec::new();
        let digest =
            ExactSnapshot::write_frozen(&snapshots, &catalog(), &spec, &mut bytes, &limits)
                .unwrap();
        let reject = |mut data: &[u8], request: &StudyRequest| {
            assert!(ExactSnapshot::read_frozen(&mut data, request, &digest, &limits).is_err())
        };
        reject(&bytes[..bytes.len() - 1], &spec);
        let mut changed = bytes.clone();
        let pos = changed
            .windows(10)
            .position(|w| w == b"1.00000000")
            .unwrap();
        changed[pos] = b'2';
        reject(&changed, &spec);
        changed[..8].copy_from_slice(&u64::MAX.to_le_bytes());
        reject(&changed, &spec);
        let mut wrong = spec.clone();
        wrong.seed += 1;
        reject(&bytes, &wrong);
        wrong = spec.clone();
        wrong.algorithm_version = "2".into();
        reject(&bytes, &wrong);
        let mut bad_catalog = catalog();
        bad_catalog.instruments[0].id = 17;
        assert!(
            ExactSnapshot::write_frozen(
                &snapshots,
                &bad_catalog,
                &spec,
                &mut std::io::sink(),
                &limits
            )
            .is_err()
        );
        for cap in [
            FrozenInputCodecLimits {
                max_records: 3,
                ..limits.clone()
            },
            FrozenInputCodecLimits {
                max_record_bytes: 8,
                ..limits.clone()
            },
            FrozenInputCodecLimits {
                max_decoded_bytes: 512,
                ..limits.clone()
            },
            FrozenInputCodecLimits {
                max_encoded_bytes: digest.encoded_bytes - 1,
                ..limits.clone()
            },
        ] {
            assert!(
                ExactSnapshot::write_frozen(
                    &snapshots,
                    &catalog(),
                    &spec,
                    &mut std::io::sink(),
                    &cap
                )
                .is_err()
            );
            assert!(
                ExactSnapshot::read_frozen(&mut bytes.as_slice(), &spec, &digest, &cap).is_err()
            );
        }
        bytes.push(0);
        reject(&bytes, &spec);
    }

    #[test]
    fn triangle_directional_partial_matches_stop_at_first_candidate() {
        use setups_analytics::TradeDirection::{Long, Short};
        use setups_optimizer::{CheckpointAction, ManualSearchControl, ManualSearchExit, TerminationReason};
        let (snapshots, mut spec) = mixed_market();
        let cat = catalog();
        let limits = StudyLimits { batch_size: 1, ..Default::default() };
        spec.analytics_search.insert("timeShiftMinutes".into(), vec![json!(0), json!(1)]);
        for (id, direction, counts) in [
            ("triangles_bullish", Long, (1, 0)),
            ("triangles_bearish", Short, (0, 1)),
        ] {
            spec.algorithm_id = id.into();
            spec.direction = direction;
            let cancel = CancelToken::new();
            let mut saved = Vec::new();
            let control = ManualSearchControl {
                cancel: &cancel, pause: &CancelToken::new(), resume_checkpoint: None,
                remaining_budget: std::time::Duration::from_secs(spec.max_seconds),
                max_checkpoint_bytes: 1 << 20,
            };
            let stopped = ExactSnapshot::search_triangles_resumable(
                &snapshots, &cat, &spec, &limits, control, |_| {}, |info, data| {
                    if info.sequence == 1 {
                        saved.extend_from_slice(data);
                        cancel.cancel();
                    }
                    Ok(CheckpointAction::Continue)
                },
            ).unwrap().unwrap();
            let ManualSearchExit::Completed { outcome: mut expected, original_archive } = stopped else { panic!() };
            let export = |rows: &[ExactSnapshot], request: &StudyRequest| {
                setups_optimizer::export_triangle_partial(
                    request, ExactSnapshot::catalog_rows(&cat), ExactSnapshot::prefixes(rows),
                    &limits, &saved, 1 << 20, || false,
                )
            };
            let ManualSearchExit::Completed { outcome, original_archive: Some(archive) } =
                export(&snapshots, &spec).unwrap().unwrap() else { panic!("missing partial result") };
            assert_eq!(outcome.reason, TerminationReason::Cancelled);
            assert_eq!(outcome.progress.evaluated_candidates, 1);
            let best = outcome.best.as_ref().unwrap();
            assert!(best.partial);
            assert_eq!(best.analytics.time_shift_minutes, 0);
            let point = &archive.minutes.points[0];
            assert_eq!((point.tp_count, point.sl_count), counts);
            expected.progress.elapsed_seconds = outcome.progress.elapsed_seconds;
            assert_eq!(outcome, expected);
            assert_eq!(Some(archive), original_archive);
            let mut changed = spec.clone();
            changed.analytics_search.clear();
            assert!(export(&snapshots, &changed).is_err());
        }
    }

    #[test]
    fn triangle_directional_resume_preserves_frontier_and_original() {
        use setups_analytics::TradeDirection::{Long, Short};
        use setups_optimizer::{CheckpointAction, FrozenInputCodecLimits, ManualSearchControl, ManualSearchExit};
        let (snapshots, mut spec) = mixed_market();
        spec.max_trials = 12;
        spec.max_seconds = 60;
        spec.algorithm_search = serde_json::from_value(json!({
            "signalMode":["recognition","breakout","retest"],
            "timeframes":[["2m","1m"],["1m","2m"]]
        })).unwrap();
        spec.analytics_search.insert("timeShiftMinutes".into(), vec![json!(0), json!(1)]);
        let codec = FrozenInputCodecLimits {
            max_encoded_bytes: 65536, max_decoded_bytes: 131072, max_records: 64, max_record_bytes: 1024,
        };
        let limits = StudyLimits { cpu_threads: 2, batch_size: 2, ..Default::default() };
        let cancel = CancelToken::new();
        let pause = CancelToken::new();
        let control = || ManualSearchControl {
            cancel: &cancel, pause: &pause, remaining_budget: std::time::Duration::from_secs(60),
            resume_checkpoint: None, max_checkpoint_bytes: 1 << 20,
        };
        for (id, direction, other, winning_shift) in [
            ("triangles_bullish", Long, ("triangles_bearish", Short), 0),
            ("triangles_bearish", Short, ("triangles_bullish", Long), 1),
        ] {
            spec.algorithm_id = id.into();
            spec.direction = direction;
            let mut bytes = Vec::new();
            let digest = ExactSnapshot::write_frozen(&snapshots, &catalog(), &spec, &mut bytes, &codec).unwrap();
            let mut reference = Vec::new();
            let full = ExactSnapshot::search_triangles_resumable(
                &snapshots, &catalog(), &spec, &limits, control(), |_| {}, |info, data| {
                    reference.push((info.sequence, setups_optimizer::triangle_checkpoint_frontier(data)?));
                    Ok(CheckpointAction::Continue)
                },
            ).unwrap().unwrap();
            let ManualSearchExit::Completed { outcome: mut expected, original_archive } = full else { panic!() };
            let mut saved = Vec::new();
            let mut actual = Vec::new();
            let first = ExactSnapshot::search_triangles_resumable(
                &snapshots, &catalog(), &spec, &limits, control(), |_| {}, |info, data| {
                    actual.push((info.sequence, setups_optimizer::triangle_checkpoint_frontier(data)?));
                    if info.sequence == 1 {
                        saved.extend_from_slice(data);
                        return Ok(CheckpointAction::Suspend);
                    }
                    Ok(CheckpointAction::Continue)
                },
            ).unwrap().unwrap();
            let ManualSearchExit::Suspended(info) = first else { panic!() };
            assert_eq!(info.progress.evaluated_candidates, 2);
            assert!(info.progress.best_score.is_some());
            let (mut restored, cat) = ExactSnapshot::read_frozen(&mut bytes.as_slice(), &spec, &digest, &codec).unwrap();
            let resume = || ManualSearchControl { resume_checkpoint: Some(&saved), ..control() };
            let resumed = setups_optimizer::search_triangles_budgeted(
                &spec, ExactSnapshot::catalog_rows(&cat), ExactSnapshot::prefixes(&restored),
                &limits, resume(), |_| {}, |info, data| {
                    actual.push((info.sequence, setups_optimizer::triangle_checkpoint_frontier(data)?));
                    Ok(CheckpointAction::Continue)
                }, &|_, _, _| Some((1, Box::new(()))),
            ).unwrap().unwrap();
            let ManualSearchExit::Completed { outcome, original_archive: Some(archive) } = resumed else { panic!() };
            assert_eq!(actual, reference);
            assert_eq!(outcome.progress.evaluated_candidates, 12);
            expected.progress.elapsed_seconds = outcome.progress.elapsed_seconds;
            assert_eq!(outcome, expected);
            assert_eq!(archive.minutes.points.len(), 1);
            let point = &archive.minutes.points[0];
            let best = outcome.best.as_ref().unwrap();
            assert_eq!(best.analytics.time_shift_minutes, winning_shift);
            let cell = best.matrix.iter().find(|cell| {
                cell.tp_pct == archive.minutes.tp_pct && cell.sl_pct == archive.minutes.sl_pct
            }).unwrap();
            assert_eq!((cell.tp_count, cell.sl_count), (1, 0));
            assert_eq!((point.tp_count, point.sl_count), (cell.tp_count as u64, cell.sl_count as u64));
            assert_eq!(Some(archive), original_archive);
            let reject = |rows: &[ExactSnapshot], request: &StudyRequest| {
                assert!(ExactSnapshot::search_triangles_resumable(
                    rows, &cat, request, &limits, resume(), |_| panic!("foreign checkpoint entered search"),
                    |_, _| panic!(),
                ).is_err());
            };
            let mut changed = spec.clone();
            changed.algorithm_id = other.0.into();
            changed.direction = other.1;
            assert!(ExactSnapshot::read_frozen(&mut bytes.as_slice(), &changed, &digest, &codec).is_err());
            reject(&restored, &changed);
            changed.algorithm_id = "triangles".into();
            changed.direction = direction;
            reject(&restored, &changed);
            changed = spec.clone();
            changed.algorithm_params.insert("timeframes".into(), json!(["1m","2m"]));
            assert!(ExactSnapshot::read_frozen(&mut bytes.as_slice(), &changed, &digest, &codec).is_err());
            reject(&restored, &changed);
            restored[0].rows.last_mut().unwrap().1.volume = Fixed::ZERO;
            reject(&restored, &spec);
        }
    }

    #[test]
    fn triangle_resume_frozen_joint_search() {
        use setups_optimizer::{ManualSearchControl,ManualSearchExit,CheckpointAction,FrozenInputCodecLimits,ManualCheckpointInfo};
        use std::time::Duration;
        let (mut a,mut spec)=fixture();
        let (mut b,_)=fixture();
        b.instrument_id=43;
        b.captured_at="2026-12-15T00:01:00Z".into();
        a.rows.reserve(500);
        let snapshots=[b,a];
        let mut second=spec.instruments[0].clone();
        second.symbol="DEF".into();
        spec.instruments.push(second);
        spec.max_trials=12;
        spec.max_seconds=60;
        spec.min_closed_per_cell=2;
        spec.algorithm_search=serde_json::from_value(json!({"signalMode":["recognition","breakout","retest"],"timeframes":[["2m","1m"],["1m","2m"]]})).unwrap();
        spec.analytics_search=serde_json::from_value(json!({"timeShiftMinutes":[0,1]})).unwrap();
        let codec=FrozenInputCodecLimits{max_encoded_bytes:65536,max_decoded_bytes:131072,max_records:64,max_record_bytes:1024};
        let mut bytes=Vec::new();
        let digest=ExactSnapshot::write_frozen(&snapshots,&catalog(),&spec,&mut bytes,&codec).unwrap();
        let limits=StudyLimits{cpu_threads:2,batch_size:2,..Default::default()};
        let cancel=CancelToken::new();
        let pause=CancelToken::new();
        let mut uninterrupted=ExactSnapshot::search_triangles(&snapshots,&catalog(),&spec,&limits,&cancel,|_|{}).unwrap().unwrap();
        let mut saved=Vec::new();
        let mut commits=Vec::new();
        let control=|| ManualSearchControl{cancel:&cancel,pause:&pause,remaining_budget:Duration::from_secs(40),resume_checkpoint:None,max_checkpoint_bytes:1<<20};
        let record=|info:&ManualCheckpointInfo,data:&[u8]| (info.sequence,info.progress.evaluated_candidates,info.progress.best_score,setups_optimizer::triangle_checkpoint_frontier(data).unwrap());
        let first=ExactSnapshot::search_triangles_resumable(&snapshots,&catalog(),&spec,&limits,control(),|_|{},|info,data| {
            commits.push(record(info,data));
            if info.sequence==1 {saved=data.to_vec(); Ok(CheckpointAction::Suspend)} else {Ok(CheckpointAction::Continue)}
        }).unwrap().unwrap();
        let ManualSearchExit::Suspended(info)=first else {panic!("missing suspension")};
        assert_eq!(info.progress.evaluated_candidates,2);
        assert!(info.progress.best_score.is_some());
        let (mut restored,cat)=ExactSnapshot::read_frozen(&mut bytes.as_slice(),&spec,&digest,&codec).unwrap();
        assert_ne!(restored[0].rows.capacity(),snapshots[1].rows.capacity());
        let resumed=ExactSnapshot::search_triangles_resumable(&restored,&cat,&spec,&limits,ManualSearchControl{remaining_budget:Duration::from_secs(60),resume_checkpoint:Some(&saved),..control()},|_|{},|info,data| {
            commits.push(record(info,data)); Ok(CheckpointAction::Continue)
        }).unwrap().unwrap();
        let ManualSearchExit::Completed{outcome,original_archive:Some(archive)}=resumed else {panic!("missing Original")};
        let best=outcome.best.as_ref().unwrap();
        let pair=setups_optimizer::select_robust_cell(&best.matrix,&spec.tp_levels,&spec.sl_levels,spec.min_closed_per_cell).unwrap().unwrap();
        let cell=best.matrix.iter().find(|c|c.tp_pct==pair.tp_pct && c.sl_pct==pair.sl_pct).unwrap();
        let minutes=&archive.minutes;
        assert_eq!((minutes.tp_pct,minutes.sl_pct),(pair.tp_pct,pair.sl_pct));
        assert_eq!(minutes.points.len(),1);
        let point=&minutes.points[0];
        assert_eq!(point.signal_close_unix,720);
        assert_eq!((point.tp_count,point.sl_count,point.closed_count),(cell.tp_count as u64,cell.sl_count as u64,cell.closed_count as u64));
        assert_eq!(point.closed_count,2);
        assert_eq!(point.sum_r,2.0*pair.tp_pct/pair.sl_pct);
        assert!(minutes.model_daily.is_some());
        assert!(outcome.progress.elapsed_seconds>=20.);
        assert_eq!(outcome.best.as_ref().unwrap().provenance.captured_at,snapshots[0].captured_at);
        uninterrupted.progress.elapsed_seconds=outcome.progress.elapsed_seconds;
        // One extra verification pass per instrument for the baseline winner.
        assert_eq!(outcome.detector_passes,uninterrupted.detector_passes+2);
        uninterrupted.detector_passes=outcome.detector_passes;
        assert_eq!(outcome,uninterrupted);
        let mut reference=Vec::new();
        let full=ExactSnapshot::search_triangles_resumable(&snapshots,&catalog(),&spec,&limits,control(),|_|{},|info,data| {
            reference.push(record(info,data)); Ok(CheckpointAction::Continue)
        }).unwrap().unwrap();
        let ManualSearchExit::Completed{outcome:mut full,original_archive}=full else {panic!("unexpected pause")};
        assert_eq!(original_archive,Some(archive));
        full.progress.elapsed_seconds=outcome.progress.elapsed_seconds;
        assert_eq!(full,outcome);
        assert_eq!(commits,reference);
        assert_eq!(outcome.progress.evaluated_candidates,12);
        assert_eq!(commits.len(),7);
        // Change only the grant, never the pinned search width or packet size.
        let calls=std::cell::Cell::new(0usize);
        let held=std::sync::Arc::new(());
        let deadline=std::cell::Cell::new(None);
        let mut adaptive=Vec::new();
        let changed=setups_optimizer::search_triangles_budgeted(&spec,ExactSnapshot::catalog_rows(&cat),
            ExactSnapshot::prefixes(&restored),&limits,control(),|_|{},|info,data| {
                assert_eq!(std::sync::Arc::strong_count(&held),1);
                adaptive.push(record(info,data));
                Ok(CheckpointAction::Continue)
            },&|wanted,bytes,end| {
                assert_eq!(wanted,2);
                assert!(bytes>0 && bytes<limits.max_working_bytes);
                assert!(deadline.replace(Some(end)).is_none_or(|old|old==end));
                let width=1+calls.get()%2;
                calls.set(calls.get()+1);
                Some((width,Box::new(held.clone())))
            }).unwrap().unwrap();
        let ManualSearchExit::Completed{outcome:mut changed,original_archive:changed_archive}=changed else {panic!("unexpected pause")};
        changed.progress.elapsed_seconds=outcome.progress.elapsed_seconds;
        assert_eq!(changed,outcome);
        assert_eq!(changed_archive,original_archive);
        assert_eq!(adaptive,reference);
        assert_eq!((calls.get(),std::sync::Arc::strong_count(&held)),(6,1));
        let reject=|rows:&[ExactSnapshot],s:&StudyRequest,l:&StudyLimits,data:&[u8]| {
            let result=ExactSnapshot::search_triangles_resumable(rows,&cat,s,l,ManualSearchControl{cancel:&cancel,pause:&pause,remaining_budget:Duration::from_secs(60),resume_checkpoint:Some(data),max_checkpoint_bytes:1<<20},|_|panic!("invalid checkpoint entered search"),|_,_|panic!());
            assert!(result.is_err());
        };
        reject(&restored,&spec,&limits,&saved[..saved.len()-1]);
        let mut damaged=saved.clone();
        let marker=setups_optimizer::MANUAL_SELECTED_MINUTES_EVALUATOR.as_bytes();
        let pos=damaged.windows(marker.len()).position(|v|v==marker).unwrap();
        damaged[pos]=b'X';
        reject(&restored,&spec,&limits,&damaged);
        let mut no_winner=spec.clone();
        no_winner.min_closed_per_cell=3;
        let empty=ExactSnapshot::search_triangles_resumable(&restored,&cat,&no_winner,&limits,control(),|_|{},|_,_|Ok(CheckpointAction::Continue)).unwrap().unwrap();
        let ManualSearchExit::Completed{outcome:empty,original_archive:None}=empty else {panic!("unexpected archive")};
        assert!(empty.best.is_none());
        reject(&restored,&spec,&StudyLimits{batch_size:1,..limits.clone()},&saved);
        let mut changed=spec.clone();changed.seed+=1;
        reject(&restored,&changed,&limits,&saved);
        for s in &mut restored {s.cutoff+=60;}
        reject(&restored,&spec,&limits,&saved);
        for s in &mut restored {s.cutoff-=60;}
        restored[0].rows.last_mut().unwrap().1.volume=Fixed::ZERO;
        reject(&restored,&spec,&limits,&saved);
        let failed=ExactSnapshot::search_triangles_resumable(&snapshots,&catalog(),&spec,&limits,control(),|_|{},|info,_| {
            if info.sequence==1 {Err(StudyError::Execution("commit failed".into()))} else {Ok(CheckpointAction::Continue)}
        });
        assert_eq!(failed,Err(StudyError::Execution("commit failed".into())));
    }

    #[tokio::test]
    async fn triangle_packet_interruption_releases_budget_to_competitor() {
        use setups_optimizer::{ManualSearchControl,ManualSearchExit,CheckpointAction,TerminationReason};
        let (snapshot,mut spec)=fixture();
        spec.max_seconds=30;
        let limits=StudyLimits{cpu_threads:1,batch_size:1,max_working_bytes:128<<20,..Default::default()};
        let budget=crate::resources::ComputeBudget::new(0,0,limits.max_working_bytes as u64);
        let competitor=std::cell::RefCell::new(Box::pin(budget.acquire_packet(1,limits.max_working_bytes as u64,0)));
        let cancel=CancelToken::new();
        let pause=CancelToken::new();
        let control=ManualSearchControl{cancel:&cancel,pause:&pause,remaining_budget:std::time::Duration::from_secs(30),resume_checkpoint:None,max_checkpoint_bytes:1<<20};
        let cat=catalog();
        let result=setups_optimizer::search_triangles_budgeted(&spec,ExactSnapshot::catalog_rows(&cat),
            ExactSnapshot::prefixes(&[snapshot]),&limits,control,|_|{},|info,_| {
                assert_eq!(info.sequence,0);
                Ok(CheckpointAction::Continue)
            },&|wanted,bytes,_| {
                let grant=budget.try_acquire(wanted,bytes as u64,0).unwrap();
                use std::task::{Context, Waker};
                assert!(competitor.borrow_mut().as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
                cancel.cancel();
                Some((grant.threads(),Box::new(grant)))
            }).unwrap().unwrap();
        let ManualSearchExit::Completed{outcome,..}=result else {panic!("unexpected suspension")};
        assert_eq!((outcome.reason,outcome.progress.evaluated_candidates),(TerminationReason::Cancelled,0));
        budget.assert_compute_released();
        let competitor=tokio::time::timeout(std::time::Duration::from_secs(2),competitor.into_inner()).await.unwrap();
        assert_eq!(competitor.threads(),1);
        drop(competitor);
        budget.assert_compute_released();
    }

    #[test]
    fn triangle_directional_search_matches_exhaustive_single_evaluations() {
        use setups_analytics::TradeDirection::{Long, Short};
        let (snapshots, mut spec) = mixed_market();
        let limits = StudyLimits::default();
        let token = CancelToken::new();
        let catalog = catalog();
        spec.max_trials = 24;
        spec.algorithm_params.insert("signalMode".into(), json!("retest"));
        spec.algorithm_search = serde_json::from_value(json!({
            "signalMode":["recognition","breakout","retest"],
            "timeframes":[["2m","1m"],["1m","2m"]]
        })).unwrap();
        spec.analytics_search.insert("timeShiftMinutes".into(), vec![json!(0), json!(1)]);
        for (id, direction, start, winning_mode) in [
            ("triangles_bullish", Long, 720, "recognition"),
            ("triangles_bearish", Short, 840, "breakout"),
        ] {
            spec.algorithm_id = id.into();
            spec.direction = direction;
            spec.from_unix = start;
            spec.to_unix = start + 60;
            let bounded = StudyLimits { max_working_bytes: 4096, ..limits.clone() };
            assert!(matches!(
                ExactSnapshot::search_triangles(&snapshots, &catalog, &spec, &bounded, &token, |_| {}),
                Err(StudyError::ResourceLimit { .. })
            ));
            let mut fixed = spec.clone();
            fixed.algorithm_search.clear();
            fixed.analytics_search.clear();
            let mut direct = Vec::new();
            for mode in &spec.algorithm_search["signalMode"] {
                for frames in &spec.algorithm_search["timeframes"] {
                    for shift in [0, 1] {
                        fixed.algorithm_params.insert("signalMode".into(), mode.clone());
                        fixed.algorithm_params.insert("timeframes".into(), frames.clone());
                        fixed.analytics_params.time_shift_minutes = shift;
                        let result = ExactSnapshot::evaluate_triangle_candidate(
                            &snapshots, &catalog, &fixed, &limits, &token,
                        ).unwrap().unwrap();
                        direct.push((mode, frames, shift, result));
                    }
                }
            }
            let maximum = direct.iter().filter_map(|(_, _, _, r)| r.summary.score).reduce(f64::max).unwrap();
            for batch_size in [1, 12] {
                let result = ExactSnapshot::search_triangles(&snapshots, &catalog, &spec,
                    &StudyLimits { batch_size, ..limits.clone() }, &token, |_| {}).unwrap().unwrap();
                assert_eq!(result.reason, setups_optimizer::TerminationReason::SpaceExhausted);
                assert_eq!(result.progress.evaluated_candidates, direct.len());
                assert_eq!(result.baseline.unwrap().setup_count, 0);
                let best = result.best.unwrap();
                assert_eq!(best.score, maximum);
                assert_eq!(best.params["signalMode"], winning_mode);
                let (_, _, _, expected) = direct.iter().find(|(mode, frames, shift, _)|
                    **mode == best.params["signalMode"] && **frames == best.params["timeframes"]
                        && *shift == best.analytics.time_shift_minutes).unwrap();
                assert_eq!(best.support, expected.summary);
                assert_eq!(best.matrix, expected.matrix);
            }
        }
    }

    #[test]
    fn triangle_search_joint_winner_matches_direct_evaluation() {
        use setups_optimizer::TerminationReason;
        let (a, mut spec) = fixture();
        let (mut b, _) = fixture();
        b.instrument_id = 43;
        let snapshots = [b, a];
        let mut second = spec.instruments[0].clone();
        second.symbol = "DEF".into();
        spec.instruments.push(second);
        spec.min_closed_per_cell = 2;
        spec.min_setups_per_day = 2000.;
        let limits = StudyLimits::default();
        let cancel = CancelToken::new();
        let direct = ExactSnapshot::evaluate_triangle_candidate(
            &snapshots,
            &catalog(),
            &spec,
            &limits,
            &cancel,
        )
        .unwrap()
        .unwrap();
        spec.algorithm_params
            .insert("signalMode".into(), json!("breakout"));
        spec.algorithm_search = serde_json::from_value(
            json!({"signalMode":["recognition","breakout","retest"],"minBars":[8,200]}),
        )
        .unwrap();
        spec.analytics_search = serde_json::from_value(json!({"timeShiftMinutes":[0,1]})).unwrap();
        spec.max_trials = 32;
        let run = |s: &StudyRequest, l: &StudyLimits| {
            ExactSnapshot::search_triangles(&snapshots, &catalog(), s, l, &cancel, |_| {})
        };
        let outcome = run(&spec, &limits).unwrap().unwrap();
        assert_eq!(outcome.reason, TerminationReason::SpaceExhausted);
        assert_eq!(outcome.progress.evaluated_candidates, 6);
        assert!(outcome.invalid_proposals > 0);
        assert_eq!(outcome.baseline.unwrap().setup_count, 0);
        let best = outcome.best.unwrap();
        assert_eq!(best.params["signalMode"], json!("recognition"));
        assert_eq!(best.params["timeframes"], json!(["2m", "1m"]));
        assert_eq!(best.support, direct.summary);
        assert_eq!(best.matrix, direct.matrix);
        assert_eq!(Some(best.score), direct.summary.score);
        assert!(!best.provenance.snapshot_hash.is_empty());
        for bounded in [
            StudyLimits {
                max_working_bytes: 4096,
                ..limits.clone()
            },
            StudyLimits {
                max_domain_values: 1,
                ..limits.clone()
            },
        ] {
            assert!(matches!(
                run(&spec, &bounded),
                Err(StudyError::ResourceLimit { .. })
            ));
        }
        let infeasible = run(
            &spec,
            &StudyLimits {
                max_setups_per_candidate: 1,
                ..limits.clone()
            },
        )
        .unwrap()
        .unwrap();
        assert!(infeasible.best.is_none());
        assert_eq!(infeasible.progress.evaluated_candidates, 6);
        spec.max_trials = 1;
        let baseline = run(&spec, &limits).unwrap().unwrap();
        assert_eq!(baseline.reason, TerminationReason::TrialBudget);
        assert_eq!(baseline.progress.evaluated_candidates, 1);
        assert!(baseline.best.is_none());
        spec.max_trials = 32;
        spec.max_seconds = 1;
        let timed = ExactSnapshot::search_triangles(
            &snapshots,
            &catalog(),
            &spec,
            &StudyLimits {
                batch_size: 1,
                ..limits.clone()
            },
            &cancel,
            |update| {
                if update.progress.evaluated_candidates == 1
                    && update.progress.phase != setups_optimizer::StudyPhase::Cleanup
                {
                    std::thread::sleep(std::time::Duration::from_millis(1010));
                }
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(timed.reason, TerminationReason::TimeBudget);
        assert_eq!(timed.progress.evaluated_candidates, 1);
        let stopped = ExactSnapshot::search_triangles(
            &snapshots,
            &catalog(),
            &spec,
            &StudyLimits {
                batch_size: 1,
                ..limits
            },
            &cancel,
            |update| {
                if update.progress.evaluated_candidates == 1 {
                    cancel.cancel();
                }
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(stopped.reason, TerminationReason::Cancelled);
        assert_eq!(stopped.progress.evaluated_candidates, 1);
        assert!(stopped.best.is_none());
    }

    #[test]
    fn triangle_candidate_joint_threshold_order_and_limits() {
        let (a, mut spec) = fixture();
        let (mut b, _) = fixture();
        b.instrument_id = 43;
        // The second outcome hits SL, not TP. Detection still uses its own prefix.
        b.rows[12].1.high = "101".parse().unwrap();
        b.rows[12].1.low = "80".parse().unwrap();
        spec.min_setups_per_day = 2000.;
        spec.min_closed_per_cell = 2;
        let mut catalog = catalog();
        let token = CancelToken::new();
        let limits = StudyLimits::default();
        let mut second = spec.instruments[0].clone();
        second.symbol = "DEF".into();
        for (snapshot, instrument) in [(&a, spec.instruments[0].clone()), (&b, second.clone())] {
            let mut one = spec.clone();
            one.instruments = vec![instrument];
            let result = single(snapshot, &one, &limits, &token).unwrap().unwrap();
            assert_eq!(result.summary.selected_setup_count, 1);
            assert_eq!(result.summary.score, None);
        }
        spec.instruments.push(second);
        let mut snapshots = [a, b];
        let result = ExactSnapshot::evaluate_triangle_candidate(
            &snapshots, &catalog, &spec, &limits, &token,
        )
        .unwrap()
        .unwrap();
        assert_eq!(result.summary.required_setup_count, Some(2));
        assert_eq!(result.summary.selected_setup_count, 2);
        assert_eq!(result.summary.avg_setups_per_day, Some(2880.));
        assert!(result.summary.score.is_some());
        assert!(
            result
                .matrix
                .iter()
                .all(|cell| (cell.tp_count, cell.sl_count) == (1, 1))
        );
        snapshots.reverse();
        assert_eq!(
            ExactSnapshot::evaluate_triangle_candidate(
                &snapshots, &catalog, &spec, &limits, &token
            )
            .unwrap(),
            Some(result.clone())
        );
        catalog.instruments.reverse();
        assert_eq!(
            ExactSnapshot::evaluate_triangle_candidate(
                &snapshots, &catalog, &spec, &limits, &token
            )
            .unwrap(),
            Some(result)
        );
        let retained: usize = snapshots.iter().map(ExactSnapshot::retained_bytes).sum();
        for bounded in [
            StudyLimits {
                max_snapshot_bytes: retained - 1,
                ..limits.clone()
            },
            StudyLimits {
                max_setups_per_candidate: 1,
                ..limits.clone()
            },
        ] {
            assert!(matches!(
                ExactSnapshot::evaluate_triangle_candidate(
                    &snapshots, &catalog, &spec, &bounded, &token
                ),
                Err(StudyError::ResourceLimit { .. })
            ));
        }
        token.cancel();
        assert_eq!(
            ExactSnapshot::evaluate_triangle_candidate(
                &snapshots, &catalog, &spec, &limits, &token
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn triangle_candidate_rejects_missing_duplicate_or_misbound_sources() {
        let (a, mut spec) = fixture();
        let (mut b, _) = fixture();
        b.instrument_id = 43;
        let token = CancelToken::new();
        let limits = StudyLimits::default();
        assert!(matches!(
            single(&b, &spec, &limits, &token),
            Err(StudyError::InvalidInput(_))
        ));
        let mut second = spec.instruments[0].clone();
        second.symbol = "DEF".into();
        spec.instruments.push(second);
        let mut snapshots = [a, b];
        let reject = |rows: &[ExactSnapshot], cat: &InstrumentsResponse| {
            assert!(matches!(
                ExactSnapshot::evaluate_triangle_candidate(rows, cat, &spec, &limits, &token),
                Err(StudyError::InvalidInput(_))
            ));
        };
        reject(&snapshots[..1], &catalog());
        let mut missing = catalog();
        missing.instruments.pop();
        reject(&snapshots, &missing);
        for (id, symbol) in [(42, "ABC"), (42, "OTHER"), (99, "ABC")] {
            let mut ambiguous = catalog();
            let mut extra = ambiguous.instruments[0].clone();
            extra.id = id;
            extra.symbol = symbol.into();
            ambiguous.instruments.push(extra);
            reject(&snapshots, &ambiguous);
        }
        snapshots[1].instrument_id = 42;
        reject(&snapshots, &catalog());
        snapshots[1].instrument_id = 43;
        snapshots[1].cutoff -= 60;
        reject(&snapshots, &catalog());
        snapshots[1].cutoff += 60;
        spec.instruments[1] = spec.instruments[0].clone();
        assert!(matches!(
            ExactSnapshot::evaluate_triangle_candidate(
                &snapshots,
                &catalog(),
                &spec,
                &limits,
                &token
            ),
            Err(StudyError::InvalidRequest(_))
        ));
    }

    #[test]
    fn triangle_candidate_refuses_substitution_limits_and_cancellation() {
        let (snapshot, mut spec) = fixture();
        let token = CancelToken::new();
        for limits in [
            StudyLimits {
                max_snapshot_bytes: 1,
                ..Default::default()
            },
            StudyLimits {
                max_working_bytes: 1,
                ..Default::default()
            },
            StudyLimits {
                max_setups_per_candidate: 0,
                ..Default::default()
            },
        ] {
            assert!(matches!(
                single(&snapshot, &spec, &limits, &token),
                Err(StudyError::ResourceLimit { .. })
            ));
        }
        let limits = StudyLimits::default();
        spec.algorithm_version = "2".into();
        assert!(matches!(
            single(&snapshot, &spec, &limits, &token),
            Err(StudyError::InvalidRequest(_))
        ));
        spec.algorithm_version = "1".into();
        spec.algorithm_params
            .insert("signalMode".into(), json!("bad"));
        assert!(matches!(
            single(&snapshot, &spec, &limits, &token),
            Err(StudyError::InvalidRequest(_))
        ));
        spec.algorithm_params.remove("signalMode");
        token.cancel();
        assert_eq!(single(&snapshot, &spec, &limits, &token).unwrap(), None);
    }
}
