//! One fixed detector per directional algorithm and immutable minute source.
use setups_detector::triangles::{GeometryDetector, TriangleDetector, TriangleSetup};
use setups_domain::{MINUTE_SECONDS, triangles::{DirectionalTrianglesParams, VersionedTrianglesParams}};
use setups_indicators::{Error, Identity, Timeframe, TriangleMinute};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use crate::WorkerError;
use setups_mdclient::{CandlesQuery, CatalogInstrument, MarketDataClient, TailReadGuardQuery, TailReadToken};
use setups_optimizer::{SnapshotCandle, exact_minutes};
use crate::live::{FixedMemory as Memory, FixedReserve as Reserve};
use std::sync::atomic::{AtomicBool, Ordering};

const STOPPED: &str = "fixed live stopped before persistence";

fn check_stop(stopped: Option<&AtomicBool>) -> Result<(), WorkerError> {
    if stopped.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
        return Err(super::invalid(STOPPED));
    }
    Ok(())
}

// The CPU callback owns its memory lease. Both callbacks must use the same
// platform budget; no implicit serial lane or worker-local pool.
type Cpu = Box<dyn Send>;

pub(super) struct Startup<'a> {
    pool: &'a PgPool,
    market: &'a MarketDataClient,
    reserve: Reserve,
    catalog: Option<(std::time::Instant, Vec<CatalogInstrument>)>,
}

#[derive(Debug, PartialEq)]
pub(super) enum PageOutcome {
    Stopped,
    Disabled,
    Waiting,
    Advanced(i64),
    FenceLost,
}

pub(super) struct Pass {
    pub long: Result<PageOutcome, WorkerError>,
    pub short: Result<PageOutcome, WorkerError>,
}

#[derive(Clone, Copy)]
pub(super) enum EmitFrom {
    Initial(i64), // Only for a new instrument/direction.
    Strict(i64),  // Also require equality on restore.
    Restore,
}

#[derive(Clone, Copy)]
pub(super) enum RunAdmission {
    CurrentCutoff,
    Explicit(EmitFrom, EmitFrom),
}

#[derive(Clone, Copy)]
pub(super) struct FixedInput<'a> {
    pub algorithm_id: &'a str,
    pub version: &'a str,
    pub params: &'a serde_json::Value,
    pub emit_from: EmitFrom,
}

impl<'a> Startup<'a> {
    pub(super) fn new(pool: &'a PgPool, market: &'a MarketDataClient, reserve: Reserve) -> Self {
        Self { pool, market, reserve, catalog: None }
    }

    pub(super) async fn cold_start<const B: bool>(&self, instrument: &CatalogInstrument,
        params: &DirectionalTrianglesParams<B>, emit_from: i64, known_at: i64,
    ) -> Result<Option<Controller<B>>, WorkerError> {
        Controller::cold_start(self.pool, self.market, instrument, params, emit_from, known_at, &self.reserve).await
    }

    pub(super) async fn run(&mut self, admission: RunAdmission,
        stopped: &AtomicBool, notify: &tokio::sync::Notify, mut now_ms: impl FnMut() -> i64,
        mut report: impl FnMut(&CatalogInstrument, Pass),
    ) -> Result<(), WorkerError> {
        let minute_ms = MINUTE_SECONDS * 1000;
        loop {
            // notify_waiters also wakes a Notified created but not yet polled.
            let wake = notify.notified();
            if stopped.load(Ordering::SeqCst) { return Ok(()); }
            let minute = now_ms().div_euclid(minute_ms);
            let cancelled = |err: &WorkerError| matches!(err, WorkerError::Source(s) if s == STOPPED)
                && stopped.load(Ordering::SeqCst);
            let cutoff = minute * MINUTE_SECONDS;
            let (long_emit_from, short_emit_from) = match admission {
                RunAdmission::CurrentCutoff => (EmitFrom::Initial(cutoff), EmitFrom::Initial(cutoff)),
                RunAdmission::Explicit(long, short) => (long, short),
            };
            let mut catching_up = false;
            let result = self.live_catalog_pass(cutoff, long_emit_from, short_emit_from,
                stopped, |item, mut pass| {
                    for lane in [&mut pass.long, &mut pass.short] {
                        if lane.as_ref().is_err_and(cancelled) { *lane = Ok(PageOutcome::Stopped); }
                        if matches!(lane, Ok(PageOutcome::Advanced(next)) if *next < cutoff) {
                            catching_up = true;
                        }
                    }
                    report(item, pass);
                }).await;
            if let Err(err) = result {
                return if cancelled(&err) { Ok(()) } else { Err(err) };
            }
            if catching_up { continue; }
            let now = now_ms();
            if now.div_euclid(minute_ms) != minute { continue; }
            let remaining = minute_ms - now.rem_euclid(minute_ms);
            tokio::select! {
                _ = wake => {},
                _ = tokio::time::sleep(std::time::Duration::from_millis(remaining as u64)) => {},
            }
        }
    }

    pub(super) async fn live_catalog_pass(&mut self, known_at: i64, long_emit_from: EmitFrom, short_emit_from: EmitFrom,
        stopped: &AtomicBool, report: impl FnMut(&CatalogInstrument, Pass),
    ) -> Result<(), WorkerError> {
        check_stop(Some(stopped))?;
        let live = setups_db::settings_get(self.pool, "live").await?;
        check_stop(Some(stopped))?;
        if !live.is_some_and(|v| v["enabled"] == true) { return Ok(()); }
        // Avoid catalog and per-instrument work while both sides are off. Each
        // page still checks its own settings and locks them again at commit.
        let keys = setups_domain::parameter_metadata::DIRECTIONAL_ALGORITHMS
            .map(|identity| format!("algorithm:{}", identity.algorithm_id));
        if !sqlx::query_scalar::<_, bool>("select exists(select from settings where key=any($1) and value->'enabled'='true'::jsonb)")
            .bind(&keys[..]).fetch_one(self.pool).await? { return Ok(()); }
        if self.catalog.as_ref().is_none_or(|(at, _)| at.elapsed() >= std::time::Duration::from_secs(30)) {
            self.catalog = None;
            let catalog = tokio::time::timeout(super::READ_TIMEOUT, self.market.chart_instruments()).await
                .map_err(|_| super::invalid("fixed triangle catalog timeout"))?.map_err(super::detector)?;
            check_stop(Some(stopped))?;
            if catalog.len() > 10_000 {
                return Err(super::invalid("fixed instrument catalog exceeds budget"));
            }
            self.catalog = Some((std::time::Instant::now(), catalog));
        }
        let (_, catalog) = self.catalog.as_ref().expect("validated catalog");
        let selection = setups_db::settings_get(self.pool, "instrument-list:live").await?;
        if selection.is_some_and(|v| v["configured"] == true) {
            let rows = setups_db::controls::instrument_list_by_kind(self.pool, "live").await?;
            let selected: std::collections::HashSet<_> = rows.iter()
                .map(|v| (&v.exchange_code, &v.category, &v.symbol)).collect();
            let items: Vec<_> = catalog.iter().filter(|v| selected.contains(&(&v.exchange, &v.category, &v.symbol))).collect();
            return self.run_items(items.into_iter(), known_at, long_emit_from, short_emit_from, stopped, report).await;
        }
        self.catalog_pass(catalog, known_at, long_emit_from, short_emit_from, stopped, report).await
    }

    pub(super) async fn catalog_pass(&self, catalog: &[CatalogInstrument], known_at: i64,
        long_emit_from: EmitFrom, short_emit_from: EmitFrom, stopped: &AtomicBool, report: impl FnMut(&CatalogInstrument, Pass),
    ) -> Result<(), WorkerError> {
        if catalog.len() > 10_000 {
            return Err(super::invalid("fixed instrument catalog exceeds budget"));
        }
        self.run_items(catalog.iter(), known_at, long_emit_from, short_emit_from, stopped, report).await
    }

    async fn run_items<'i>(&self, items: impl Iterator<Item = &'i CatalogInstrument>, known_at: i64,
        long_emit_from: EmitFrom, short_emit_from: EmitFrom, stopped: &AtomicBool, mut report: impl FnMut(&CatalogInstrument, Pass),
    ) -> Result<(), WorkerError> {
        use std::collections::HashSet;
        let mut ids = HashSet::new();
        let mut keys = HashSet::new();
        let active: Vec<_> = items.filter(|item| item.status == "active").collect();
        let window = super::IO_WORKERS / 2;
        for batch in active.chunks(window) {
            if stopped.load(Ordering::SeqCst) { break; }
            let mut attempts = Vec::with_capacity(batch.len());
            for &item in batch {
                // Claim both identities in catalog order, regardless of completion order.
                let key = (&item.exchange, &item.category, &item.symbol);
                let duplicate = ids.contains(&item.id) || keys.contains(&key);
                if !duplicate {
                    ids.insert(item.id);
                    keys.insert(key);
                }
                attempts.push(async move {
                    if duplicate {
                        let error = || Err(super::invalid("duplicate fixed triangle instrument"));
                        return (item, Pass { long: error(), short: error() }, false, false);
                    }
                    let ((long, retry_long), (short, retry_short)) = tokio::join!(
                        self.catalog_attempt::<true>(item, known_at, long_emit_from, stopped),
                        self.catalog_attempt::<false>(item, known_at, short_emit_from, stopped),
                    );
                    (item, Pass { long, short }, retry_long, retry_short)
                });
            }
            // Release every lease in this window before retrying one lane at a time.
            for (item, mut pass, retry_long, retry_short) in futures::future::join_all(attempts).await {
                if retry_long {
                    pass.long = self.settings_page::<true>(item, known_at, long_emit_from, stopped).await;
                }
                if retry_short {
                    pass.short = self.settings_page::<false>(item, known_at, short_emit_from, stopped).await;
                }
                report(item, pass);
            }
        }
        check_stop(Some(stopped))
    }

    async fn catalog_attempt<const B: bool>(&self, item: &CatalogInstrument, known_at: i64, emit_from: EmitFrom, stopped: &AtomicBool)
        -> (Result<PageOutcome, WorkerError>, bool) {
        use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
        // Both admission callbacks propagate None immediately, before the page commit.
        // Track the local denial, never infer retryability from a WorkerError message.
        let denied = Arc::new(AtomicBool::new(false));
        let flag = denied.clone();
        let reserve = self.reserve.clone();
        let attempt = Startup::new(self.pool, self.market, Arc::new(move |bytes| {
            let Some(lease) = reserve(bytes) else {
                flag.store(true, Ordering::Relaxed);
                return None;
            };
            let flag = flag.clone();
            Some(Box::new(move || {
                let grant = lease();
                if grant.is_none() { flag.store(true, Ordering::Relaxed); }
                grant
            }))
        }));
        let result = attempt.settings_page::<B>(item, known_at, emit_from, stopped).await;
        let retry = result.is_err() && denied.load(Ordering::Relaxed);
        (result, retry)
    }

    pub(super) async fn settings_pass(&self, instrument: &CatalogInstrument, known_at: i64,
        long_emit_from: i64, short_emit_from: i64,
    ) -> Pass {
        let stopped = AtomicBool::new(false);
        let (long, short) = tokio::join!(
            self.settings_page::<true>(instrument, known_at, EmitFrom::Strict(long_emit_from), &stopped),
            self.settings_page::<false>(instrument, known_at, EmitFrom::Strict(short_emit_from), &stopped),
        );
        Pass { long, short }
    }

    async fn settings_page<const B: bool>(&self, instrument: &CatalogInstrument, known_at: i64,
        emit_from: EmitFrom, stopped: &AtomicBool,
    ) -> Result<PageOutcome, WorkerError> {
        check_stop(Some(stopped))?;
        let mut tx = self.pool.begin().await?;
        let blocked = super::live_rejection(&mut tx, instrument).await?.is_some();
        tx.commit().await?;
        if blocked { return Ok(PageOutcome::Disabled); }
        let id = DirectionalTrianglesParams::<B>::IDENTITY;
        let key = format!("algorithm:{}", id.algorithm_id);
        let Some(stored) = setups_db::settings_get(self.pool, &key).await? else {
            return Ok(PageOutcome::Disabled);
        };
        let fields = stored.as_object().ok_or_else(|| super::invalid("invalid triangle settings"))?;
        match fields.get("enabled") {
            None | Some(serde_json::Value::Bool(false)) => return Ok(PageOutcome::Disabled),
            Some(serde_json::Value::Bool(true)) => (),
            _ => return Err(super::invalid("invalid triangle enabled flag")),
        }
        let params = fields.get("params").filter(|p| p.is_object())
            .ok_or_else(|| super::invalid("missing or invalid triangle params"))?;
        self.page::<B>(instrument, known_at, Some(FixedInput {
            algorithm_id: id.algorithm_id, version: fixed_version(&stored)?, params, emit_from,
        }), Some(stopped)).await
    }

    pub(super) async fn pass(&self, instrument: &CatalogInstrument, known_at: i64,
        long: Option<FixedInput<'_>>, short: Option<FixedInput<'_>>,
    ) -> Pass {
        let (long, short) = tokio::join!(
            self.page::<true>(instrument, known_at, long, None),
            self.page::<false>(instrument, known_at, short, None),
        );
        Pass { long, short }
    }

    async fn page<const B: bool>(&self, instrument: &CatalogInstrument, known_at: i64,
        config: Option<FixedInput<'_>>, stopped: Option<&AtomicBool>,
    ) -> Result<PageOutcome, WorkerError> {
        let Some(input) = config else { return Ok(PageOutcome::Disabled) };
        if setups_domain::triangles::directional_identity::<B>(input.algorithm_id, input.version).is_none() {
            return Err(super::invalid("fixed triangle algorithm identity mismatch"));
        }
        let params = VersionedTrianglesParams::<B>::decode(input.algorithm_id, input.version, input.params.clone())?;
        // A pass never retains a head across attempts, including uncertain commits.
        let Some(mut lane) = Controller::cold_claim(self.pool, self.market, instrument, &params,
            input.emit_from, known_at, &self.reserve, stopped).await? else {
            return Ok(PageOutcome::Waiting);
        };
        check_stop(stopped)?;
        let from = lane.next_open_at().await?;
        Ok(match lane.advance_page(self.market, instrument, known_at, stopped).await? {
            None => PageOutcome::FenceLost,
            Some(next) if next == from => PageOutcome::Waiting,
            Some(next) => PageOutcome::Advanced(next),
        })
    }
}

// Detector working set plus per-frame state (same allowance as triangle replay).
// Keep growth pending. SQL bytes, codec payload/re-encode and page buffers are transient.
#[cfg(test)]
fn retained<const B: bool>(params: &DirectionalTrianglesParams<B>) -> u64 {
    MAX_BYTES as u64 + ((params.indicator.params().timeframes.len() as u64 + 1) << 21)
}
const SCRATCH: u64 = 4 * MAX_BYTES as u64 + super::PAGE_BARS as u64 * 4096;

fn memory(reserve: &Reserve, bytes: u64) -> Result<Memory, WorkerError> {
    reserve(bytes).ok_or_else(|| super::invalid("fixed triangle memory budget exhausted"))
}

fn cpu(memory: &Memory) -> Result<Cpu, WorkerError> {
    memory().ok_or_else(|| super::invalid("fixed triangle CPU budget exhausted"))
}

/// A later real closed candle proves interior gaps; EOF never proves a tail.
pub(crate) struct VerifiedHistory<'a> {
    source: &'a Identity,
    instrument: &'a CatalogInstrument,
}

enum AdaptiveDetector<const B: bool> {
    Minutes(FixedDetector<B>),
    Frames(setups_detector::triangles::TriangleFrameDetector, VersionedTrianglesParams<B>),
}

impl VerifiedHistory<'_> {
    /// Detached first-activation payload: no SQL transaction is needed for market I/O.
    pub(crate) async fn restore_active_triangle<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, active: &setups_db::continuous::live::ActiveTriangleCheckpoint)
        -> Result<TriangleDetector, WorkerError> {
        match Self::restore_with_token::<B>(market,instrument,active,false,"1").await?.0 {
            AdaptiveDetector::Minutes(FixedDetector::V1(d)) => Ok(d),
            _ => Err(super::detector(Error::IncompatibleCheckpoint)),
        }
    }

    pub(crate) async fn verify_pending_triangle<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, saved: &setups_db::continuous::live::ActiveTriangleCheckpoint,
        version: &str) -> Result<(), WorkerError> {
        Self::restore_with_token::<B>(market,instrument,saved,false,version).await.map(|_| ())
    }

    async fn restore_with_token<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, active: &setups_db::continuous::live::ActiveTriangleCheckpoint, muted: bool, version: &str)
        -> Result<(AdaptiveDetector<B>,TailReadToken), WorkerError> {
        let source = &active.source;
        let floor = active.emit_from.checked_sub(MINUTE_SECONDS).ok_or_else(|| super::invalid("invalid triangle floor"))?;
        if active.algorithm_id != DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id
            || active.instrument_id != instrument.id || source.venue != instrument.exchange
            || source.instrument != format!("{}:{}",instrument.category,instrument.symbol)
            || source.source != "closed" || source.timeframe != Timeframe::MINUTE
            || source.canonical_start < 0 || source.canonical_start >= active.cursor
            || active.watermark<0 || floor<active.watermark || floor%MINUTE_SECONDS!=0
            || active.catch_up_through.is_some_and(|target| !muted || target<=active.cursor || floor!=active.watermark)
            || (active.cursor<floor && !(muted && floor==active.watermark)) {
            return Err(super::detector(Error::IncompatibleCheckpoint));
        }
        let history = VerifiedHistory { source, instrument };
        let token = history.verify(market,history.token(source)?,active.cursor,active.cursor).await?;
        let params = VersionedTrianglesParams::<B>::decode(&active.algorithm_id,version,active.winner.clone())
            .map_err(|_| super::invalid("invalid active triangle winner"))?;
        let (body,_) = setups_db::continuous::live::triangle_parts(&active.body,active.gap_minutes,active.generation_id,source.canonical_start,active.cursor)?;
        if let Ok(frames) = setups_detector::triangles::TriangleFrameDetector::from_adaptive_checkpoint(body,source,&params,active.cursor) {
            return Ok((AdaptiveDetector::Frames(frames,params),token));
        }
        let detector = FixedDetector::restore(body,source,&params,active.cursor).map_err(super::detector)?;
        Ok((AdaptiveDetector::Minutes(detector),token))
    }

    /// Only complete, signal-free pages can advance without an atomic publication writer.
    pub(crate) async fn prepare_active_page<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, old: &setups_db::continuous::live::ActiveTriangleCheckpoint,
        closed_through: i64) -> Result<(i64,Vec<u8>,Identity),WorkerError> {
        Self::scan_active_page::<B>(market,instrument,old,closed_through,false,"1",|_| {
            Err(super::invalid("active triangle page requires atomic publication"))
        }).await
    }

    #[cfg(all(test, feature = "replay-test-support"))]
    pub(crate) async fn prepare_publication_fixture<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, old: &setups_db::continuous::live::ActiveTriangleCheckpoint,
        closed_through: i64) -> Result<(i64,Vec<u8>,Identity,TriangleSetup),WorkerError> {
        let (next,bytes,source,signals) = Self::prepare_triangle_publication::<B>(market,instrument,old,closed_through).await?;
        let [signal] = signals.try_into().map_err(|_| super::invalid("expected one fixture signal"))?;
        Ok((next,bytes,source,signal))
    }

    #[cfg(all(test, feature = "replay-test-support"))]
    pub(crate) async fn prepare_triangle_publication<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, old: &setups_db::continuous::live::ActiveTriangleCheckpoint,
        closed_through: i64) -> Result<(i64,Vec<u8>,Identity,Vec<TriangleSetup>),WorkerError> {
        Self::publication_page::<B>(market,instrument,old,closed_through,"1").await
    }

    pub(crate) async fn publication_page<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, old: &setups_db::continuous::live::ActiveTriangleCheckpoint,
        closed_through: i64, version: &str) -> Result<(i64,Vec<u8>,Identity,Vec<TriangleSetup>),WorkerError> {
        let mut signals = Vec::new();
        let (next,bytes,source) = Self::scan_active_page::<B>(market,instrument,old,closed_through,false,version,|setup| {
            if signals.len()>=setups_db::continuous::live::MAX_TRIANGLE_PAGE_RAWS {
                return Err(super::invalid("invalid triangle page size"));
            }
            signals.push(setup);
            Ok(())
        }).await?;
        Ok((next,bytes,source,signals))
    }

    /// Detached origin only. Never persist it as a consumed checkpoint.
    pub(crate) async fn capture_waiting_triangle<const B: bool>(market:&MarketDataClient,instrument:&CatalogInstrument,
        profile:&setups_db::continuous::ActiveAdaptiveSlot,watermark:i64,through:i64)
        -> Result<Option<setups_db::continuous::live::ActiveTriangleCheckpoint>,WorkerError> {
        if profile.algorithm_id!=DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id || through<watermark
            || watermark<0 || watermark%60!=0 || through%60!=0 || through.checked_add(60).is_none() {
            return Err(super::invalid("invalid triangle cold frontier"));
        }
        let Some(source)=Self::capture(market,instrument,through).await? else { return Ok(None) };
        Ok(Some(setups_db::continuous::live::ActiveTriangleCheckpoint {
            catch_up_through:Some(through),gap_minutes:setups_db::continuous::live::triangle_gap(&profile.analytics)?,
            generation_id:profile.generation_id,control_revision:profile.config_revision,watermark,
            algorithm_id:profile.algorithm_id.clone(),instrument_id:instrument.id,cursor:source.canonical_start,
            source,emit_from:watermark+60,winner:profile.params.clone(),body:Vec::new(),
        }))
    }

    /// Catch-up consumes candidate or waiting raws without handing any to the publication path.
    pub(crate) async fn catch_up_triangle<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, anchor: &setups_db::continuous::live::ActiveTriangleCheckpoint,
        frontier: i64) -> Result<(i64,Vec<u8>,Identity,Option<i64>),WorkerError> {
        Self::warm_triangle::<B>(market,instrument,anchor,frontier,"1").await
    }

    pub(crate) async fn warm_triangle<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, anchor: &setups_db::continuous::live::ActiveTriangleCheckpoint,
        frontier: i64, version: &str) -> Result<(i64,Vec<u8>,Identity,Option<i64>),WorkerError> {
        let waiting = anchor.cursor<anchor.watermark || anchor.catch_up_through.is_some();
        if waiting && (frontier<anchor.watermark || frontier%MINUTE_SECONDS!=0
            || anchor.catch_up_through.is_some_and(|target| frontier<target)) {
            return Err(super::invalid("invalid triangle catch-up frontier"));
        }
        let end = if waiting { frontier.min(anchor.cursor.saturating_add(super::PAGE_BARS as i64*MINUTE_SECONDS)) } else { frontier };
        let previous = if anchor.body.is_empty() { None } else {
            setups_db::continuous::live::triangle_parts(&anchor.body,anchor.gap_minutes,
                anchor.generation_id,anchor.source.canonical_start,anchor.cursor)?.1
        };
        let mut cluster = anchor.gap_minutes.map(|gap| setups_analytics::CausalCluster::new(gap*60,previous))
            .transpose().map_err(|e| super::invalid(e.to_string()))?;
        let (at,body,source) = Self::scan_active_page::<B>(market,instrument,anchor,end,true,version,|setup| {
            if let Some(state) = &mut cluster {
                setups_db::continuous::live::observe_triangle_close(state,setup.close_time_unix)?;
            }
            Ok(())
        }).await?;
        let raw = cluster.and_then(|c| c.last_raw_close_unix()).filter(|&t| t>anchor.cursor);
        Ok((at,body,source,raw))
    }

    async fn scan_active_page<const B: bool>(market: &MarketDataClient,
        instrument: &CatalogInstrument, old: &setups_db::continuous::live::ActiveTriangleCheckpoint,
        closed_through: i64, muted: bool, version: &str, mut on_setup: impl FnMut(TriangleSetup) -> Result<(),WorkerError>)
        -> Result<(i64,Vec<u8>,Identity),WorkerError> {
        let from = old.cursor;
        let end = closed_through - closed_through % MINUTE_SECONDS;
        if from < 0 || end <= from || end-from > super::PAGE_BARS as i64 * MINUTE_SECONDS {
            return Err(super::invalid("invalid active triangle page"));
        }
        let history = VerifiedHistory { source:&old.source,instrument };
        let (detector,captured,mut last) = if muted && old.body.is_empty() {
            if old.catch_up_through.is_none() || from!=old.source.canonical_start || old.instrument_id!=instrument.id
                || old.algorithm_id!=DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id || old.source.venue!=instrument.exchange
                || old.source.instrument!=format!("{}:{}",instrument.category,instrument.symbol) {
                return Err(super::invalid("invalid triangle cold source"));
            }
            let params = VersionedTrianglesParams::<B>::decode(&old.algorithm_id,version,old.winner.clone())?;
            let detector = if params.indicator_params().timeframes.iter().any(|tf| tf != "1m") {
                AdaptiveDetector::Frames(setups_detector::triangles::TriangleFrameDetector::new_versioned(&params)
                    .map_err(super::detector)?,params)
            } else {
                AdaptiveDetector::Minutes(FixedDetector::new(params,from).map_err(super::detector)?)
            };
            (detector,history.token(&old.source)?,None)
        } else {
            let (detector,token) = Self::restore_with_token::<B>(market,instrument,old,muted,version).await?;
            let (_,last) = setups_db::continuous::live::triangle_parts(&old.body,old.gap_minutes,old.generation_id,old.source.canonical_start,from)?;
            (detector,token,last)
        };
        let mut detector = match detector {
            AdaptiveDetector::Minutes(d) => d,
            AdaptiveDetector::Frames(mut frames,params) => {
                let page = crate::triangle_frames::load_versioned_frames(market,instrument.id,&params,from,end,false).await?;
                crate::triangle_frames::validate_versioned_frames(market,instrument.id,&params,&page).await?;
                let confirmed = history.verify(market,captured,end,end).await?;
                let mut source = old.source.clone();
                source.snapshot = Self::snapshot(instrument.id,&confirmed)?;
                for group in page.events.chunk_by(|a,b| a.close_at == b.close_at) {
                    let at = group[0].close_at;
                    // A missing bucket is a local gap for that timeframe only.
                    // Available frames still advance and may emit; the missing
                    // frame is passed as None so the detector resets its own
                    // pattern state without blocking the whole instrument.
                    if at<=from || at>end {
                        return Err(super::invalid("incomplete adaptive triangle frame group"));
                    }
                    let bars:Vec<_> = group.iter().map(|e| (e.timeframe.as_str(),e.bar,e.extrema)).collect();
                    let updates = frames.step_group(at,&bars).map_err(super::detector)?;
                    if !updates.is_empty() { setups_db::continuous::live::validate_versioned_triangle_order(&old.winner,&updates,version)?; }
                    for setup in updates {
                        last=Some(setup.close_time_unix);
                        on_setup(setup)?;
                    }
                }
                let bytes=frames.encode_adaptive_checkpoint(&source,end).map_err(super::detector)?;
                return Ok((end,setups_db::continuous::live::triangle_body(bytes,old.gap_minutes,old.generation_id,last),source));
            }
        };
        let limit = ((end-from)/MINUTE_SECONDS) as u32;
        let query = CandlesQuery { instrument_id:instrument.id, from_unix:from, to_unix:end,
            after_unix:None, limit:Some(limit) };
        let page = tokio::time::timeout(super::READ_TIMEOUT,market.chart_canonical_page(&query)).await
            .map_err(|_| super::invalid("active triangle history timeout"))?
            .map_err(|e| super::invalid(e.to_string()))?;
        if page.next_cursor_unix.is_some() || page.candles.len()!=limit as usize {
            return Err(super::invalid("incomplete active triangle page"));
        }
        let mut candles = Vec::with_capacity(page.candles.len());
        for row in page.candles {
            let c = row.candle;
            if row.instrument_id != instrument.id || row.source.is_empty() || row.source.len()>128
                || c.open_time_unix != from + candles.len() as i64 * MINUTE_SECONDS {
                return Err(super::invalid("invalid active triangle minute"));
            }
            candles.push(SnapshotCandle { instrument_id:row.instrument_id,open_time_unix:c.open_time_unix,
                open:c.open,high:c.high,low:c.low,close:c.close,volume:c.volume,quote_turnover:c.quote_turnover });
        }
        // Appends before the read are allowed. Validate the extended prefix from the pre-read token.
        let confirmed = history.verify(market,captured,end,end).await?;
        let mut source = old.source.clone();
        source.snapshot = Self::snapshot(instrument.id,&confirmed)?;
        let invalid = |_| super::invalid("invalid active triangle OHLCV");
        for item in exact_minutes(instrument.id,from,end,&candles).map_err(invalid)? {
            let (at,row) = item.map_err(invalid)?;
            let row = row.ok_or_else(|| super::invalid("missing active triangle minute"))?;
            let updates = detector.step(at,Some(row.into())).map_err(super::detector)?;
            if !updates.is_empty() { setups_db::continuous::live::validate_versioned_triangle_order(&old.winner,&updates,version)?; }
            for setup in updates {
                last = Some(setup.close_time_unix);
                on_setup(setup)?;
            }
        }
        let body = setups_db::continuous::live::triangle_body(detector.encode_checkpoint(&source).map_err(super::detector)?,old.gap_minutes,old.generation_id,last);
        Ok((detector.next_open_at(),body,source))
    }

    #[cfg(all(test, feature = "replay-test-support"))]
    pub(crate) async fn verify_fixture(market: &MarketDataClient, instrument: &CatalogInstrument,
        source: &Identity, previous: Option<TailReadToken>, end: i64, cutoff: i64)
        -> Result<TailReadToken, WorkerError> {
        let history = VerifiedHistory { source, instrument };
        history.verify(market, previous.unwrap_or(history.token(source)?), end, cutoff).await
    }

    /// Capture once for a new lane. Resume with the original identity, never
    /// with a replacement token obtained from a fresh observation.
    pub(crate) async fn capture(market: &MarketDataClient, instrument: &CatalogInstrument, known_at: i64)
        -> Result<Option<Identity>, WorkerError> {
        use super::resistance::{MarketSource, VerifiedSource};
        if known_at < MINUTE_SECONDS { return Ok(None); }
        let cutoff = known_at - known_at % MINUTE_SECONDS;
        let instrument_id = instrument.id;
        let reader = MarketSource { client: market, instrument_id };
        let query = TailReadGuardQuery { instrument_id, from_unix: 0, to_unix: 0, previous: None };
        let seen = tokio::time::timeout(super::READ_TIMEOUT, reader.observe(&query, cutoff)).await
            .map_err(|_| super::invalid("triangle capture timeout"))?.map_err(super::detector)?;
        let Some(origin) = seen.earliest_open.filter(|&at| at < cutoff) else { return Ok(None) };
        if origin < 0 || origin % MINUTE_SECONDS != 0 || seen.guard.status != setups_mdclient::TailReadGuardStatus::Valid {
            return Err(super::invalid("invalid triangle history capture"));
        }
        let token = seen.guard.token.ok_or_else(|| super::invalid("missing triangle capture token"))?;
        Ok(Some(Identity { venue: instrument.exchange.clone(), instrument: format!("{}:{}", instrument.category, instrument.symbol),
            source: "closed".into(), snapshot: Self::snapshot(instrument_id, &token)?,
            timeframe: Timeframe::MINUTE, canonical_start: origin }))
    }

    pub(crate) fn snapshot(id: i64, token: &TailReadToken) -> Result<String, WorkerError> {
        token.validate().map_err(super::detector)?;
        let key = format!("ft:{id}:{}:{}", token.epoch, token.revision);
        if id <= 0 || key.len() + 20 > 128 { return Err(super::invalid("invalid triangle snapshot")); }
        Ok(key)
    }

    fn token(&self, saved: &Identity) -> Result<TailReadToken, WorkerError> {
        let invalid = || super::invalid("foreign triangle history snapshot");
        let (epoch, original) = self.source.snapshot.strip_prefix(&format!("ft:{}:", self.instrument.id))
            .and_then(|s| s.rsplit_once(':')).ok_or_else(invalid)?;
        let mut token = TailReadToken { epoch: epoch.into(), revision: original.into() };
        if Self::snapshot(self.instrument.id, &token)? != self.source.snapshot { return Err(invalid()); }
        if saved.snapshot != self.source.snapshot {
            let revision = saved.snapshot.strip_prefix(&self.source.snapshot).and_then(|s| s.strip_prefix('/')).ok_or_else(invalid)?;
            token.revision = revision.into();
            token.validate().map_err(super::detector)?;
            if revision.parse::<i64>().unwrap() < original.parse::<i64>().unwrap() { return Err(invalid()); }
        }
        Ok(token)
    }

    async fn verify(&self, market: &MarketDataClient, previous: TailReadToken, end: i64, cutoff: i64)
        -> Result<TailReadToken, WorkerError> {
        use super::resistance::{MarketSource, VerifiedSource};
        let instrument_id = self.instrument.id;
        let query = TailReadGuardQuery { instrument_id, from_unix: self.source.canonical_start,
            to_unix: end, previous: Some(previous) };
        let reader = MarketSource { client: market, instrument_id };
        let seen = tokio::time::timeout(super::READ_TIMEOUT, reader.observe(&query, cutoff)).await
            .map_err(|_| super::invalid("triangle guard timeout"))?.map_err(super::detector)?;
        if seen.earliest_open != Some(self.source.canonical_start) {
            return Err(super::invalid("triangle history origin changed"));
        }
        query.validated_token(Some(&seen.guard)).ok_or_else(|| super::invalid("triangle history changed or unproven"))
    }
}

/// One caller-driven lane. No page is retained across calls; after a failed or
/// cancelled commit the next call must read the authoritative cursor again.
pub(crate) struct Controller<const B: bool> {
    pool: PgPool,
    source: Identity,
    params: VersionedTrianglesParams<B>,
    emit_from: i64,
    head: Option<ClaimedTriangles<B>>,
    reserve: Reserve,
    _resident: Memory,
}

fn fixed_version(stored: &serde_json::Value) -> Result<&str, WorkerError> {
    match stored.get("algorithmVersion") {
        None => Ok("1"), // Existing fixed settings predate version selection.
        Some(value) => value.as_str().ok_or_else(|| super::invalid("invalid fixed triangle version")),
    }
}

// Lock only after HTTP. The caller holds this row through the claim or page commit.
async fn lock_settings<const B: bool>(tx: &mut Transaction<'_, Postgres>, instrument: &CatalogInstrument,
    expected: &VersionedTrianglesParams<B>)
    -> Result<(), WorkerError> {
    if let Some(reason) = super::live_rejection(tx, instrument).await? {
        return Err(super::invalid(reason));
    }
    let id = expected.identity();
    let stored = sqlx::query_scalar::<_, serde_json::Value>(
        "select value from settings where key=$1 for share")
        .bind(format!("algorithm:{}", id.algorithm_id)).fetch_optional(&mut **tx).await?;
    let current = stored.as_ref().filter(|v| v["enabled"].as_bool() == Some(true))
        .filter(|v| fixed_version(v).is_ok_and(|version| version == id.version))
        .and_then(|v| v.get("params")).filter(|p| p.is_object())
        .map(|p| VersionedTrianglesParams::<B>::decode(id.algorithm_id, id.version, p.clone())).transpose()?;
    if current.as_ref() != Some(expected) {
        return Err(super::invalid("fixed triangle settings changed during page"));
    }
    Ok(())
}

impl<const B: bool> Controller<B> {
    pub(crate) async fn cold_start(
        pool: &PgPool, market: &MarketDataClient, instrument: &CatalogInstrument,
        params: &DirectionalTrianglesParams<B>, emit_from: i64, known_at: i64, reserve: &Reserve,
    ) -> Result<Option<Self>, WorkerError> {
        Self::cold_claim(pool, market, instrument, &VersionedTrianglesParams::V1(params.clone()), EmitFrom::Strict(emit_from), known_at, reserve, None).await
    }

    async fn cold_claim(
        pool: &PgPool, market: &MarketDataClient, instrument: &CatalogInstrument,
        params: &VersionedTrianglesParams<B>, requested: EmitFrom, known_at: i64, reserve: &Reserve, stopped: Option<&AtomicBool>,
    ) -> Result<Option<Self>, WorkerError> {
        check_stop(stopped)?;
        let frames = params.indicator_params().timeframes.len();
        let tracking = match params {
            VersionedTrianglesParams::V1(_) => 0,
            VersionedTrianglesParams::V2(_) => frames * setups_optimizer::GEOMETRY_TRACKING_BYTES_PER_FRAME,
        };
        let resident = memory(reserve, MAX_BYTES as u64 + ((frames as u64 + 1) << 21) + tracking as u64)?;
        let scratch = memory(reserve, SCRATCH)?;
        drop(cpu(&scratch)?);
        let id = params.identity();
        let key = format!("{}:{}", instrument.category, instrument.symbol);
        let saved: Option<(i64, i64, Vec<u8>, Option<i64>)> = sqlx::query_as(
            "select generation,next_open,checkpoint,emit_from_open from triangle_fixed_checkpoints
             where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4")
            .bind(id.algorithm_id).bind(id.version).bind(&instrument.exchange).bind(&key)
            .fetch_optional(pool).await?;
        check_stop(stopped)?;
        let Some((generation, next, bytes, stored)) = saved else {
            let floor = match requested {
                EmitFrom::Initial(value) if value < 0 || value % MINUTE_SECONDS != 0 => {
                    return Err(super::invalid("invalid fixed triangle admission floor"));
                }
                EmitFrom::Restore => return Err(super::invalid("fixed triangle admission floor required")),
                EmitFrom::Strict(value) | EmitFrom::Initial(value) => value,
            };
            let source = VerifiedHistory::capture(market, instrument, known_at).await?;
            check_stop(stopped)?;
            let Some(source) = source else { return Ok(None) };
            let emit_from = if matches!(requested, EmitFrom::Initial(_)) {
                floor.max(source.canonical_start)
            } else { floor };
            let head = ClaimedTriangles::claim_inner(pool, &source, params, emit_from, true, &scratch,
                stopped.map(|flag| (instrument, flag))).await?;
            return Ok(Some(Self { pool: pool.clone(), source, params: params.clone(), emit_from, head: Some(head),
                reserve: reserve.clone(), _resident: resident }));
        };
        let emit_from = stored.ok_or_else(|| super::invalid("missing fixed triangle admission floor"))?;
        if matches!(requested, EmitFrom::Strict(value) if value != emit_from) {
            return Err(super::detector(Error::IncompatibleCheckpoint));
        }
        // Only origin and snapshot are hints. Rebuild the remaining identity
        // independently, then validate the entire FTv1 before claiming ownership.
        let grant = cpu(&scratch)?;
        let hint = checkpoint_identity(&bytes)?;
        let expected = Identity { venue: instrument.exchange.clone(), instrument: key,
            source: "closed".into(), timeframe: Timeframe::MINUTE, canonical_start: hint.canonical_start,
            snapshot: hint.snapshot };
        let mut source = expected.clone();
        if next > source.canonical_start {
            let (base, _) = source.snapshot.rsplit_once('/').ok_or_else(|| super::detector(Error::InvalidCheckpoint))?;
            source.snapshot.truncate(base.len());
        }
        let run = FixedTriangles::restore_versioned(&expected, params, next, emit_from, &bytes).map_err(super::detector)?;
        let history = VerifiedHistory { source: &source, instrument };
        let previous = history.token(&run.source)?;
        if known_at < MINUTE_SECONDS || next > known_at { return Err(super::invalid("triangle cursor beyond knowledge")); }
        let settings = serde_json::to_value(params).map_err(|e| WorkerError::Json(e.to_string()))?;
        drop(grant);
        history.verify(market, previous, next, known_at - known_at % MINUTE_SECONDS).await?;
        check_stop(stopped)?;
        // No DB lock across HTTP. A concurrent claim or page invalidates the proof.
        let mut tx = pool.begin().await?;
        if stopped.is_some() { lock_settings(&mut tx, instrument, params).await?; }
        check_stop(stopped)?;
        let generation = sqlx::query_scalar::<_, i64>(
            "update triangle_fixed_checkpoints set generation=generation+1
             where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4
             and generation=$5 and next_open=$6 and checkpoint=$7 and emit_from_open=$8 returning generation")
            .bind(id.algorithm_id).bind(id.version).bind(&source.venue).bind(&source.instrument)
            .bind(generation).bind(next).bind(bytes).bind(emit_from).fetch_optional(&mut *tx).await?
            .ok_or_else(|| super::invalid("triangle checkpoint changed during cold claim"))?;
        check_stop(stopped)?;
        tx.commit().await?;
        let head = ClaimedTriangles { run, generation, pool: pool.clone(), params: settings, frames };
        Ok(Some(Self { pool: pool.clone(), source, params: params.clone(), emit_from, head: Some(head),
            reserve: reserve.clone(), _resident: resident }))
    }

    #[cfg(test)]
    async fn start(
        pool: &PgPool, source: &Identity, params: &DirectionalTrianglesParams<B>, emit_from: i64, reserve: &Reserve,
    ) -> Result<Self, WorkerError> {
        let resident = memory(reserve, retained(params))?;
        let head = ClaimedTriangles::claim(pool, source, params, emit_from, reserve).await?;
        Ok(Self { pool: pool.clone(), source: source.clone(), params: VersionedTrianglesParams::V1(params.clone()), emit_from,
            head: Some(head), reserve: reserve.clone(), _resident: resident })
    }

    pub(crate) async fn next_open_at(&mut self) -> Result<i64, WorkerError> {
        if self.head.is_some() { return Ok(self.head.as_ref().unwrap().next_open_at()); }
        let scratch = memory(&self.reserve, SCRATCH)?;
        self.cursor(&scratch).await
    }

    async fn cursor(&mut self, scratch: &Memory) -> Result<i64, WorkerError> {
        if self.head.is_none() {
            self.head = Some(ClaimedTriangles::claim_inner(&self.pool, &self.source, &self.params, self.emit_from, false, scratch, None).await?);
        }
        Ok(self.head.as_ref().unwrap().next_open_at())
    }

    /// Seek at most PAGE_BARS real rows within knowledge, then consume at most
    /// PAGE_BARS calendar minutes, even across a much longer interior gap.
    pub(crate) async fn advance_history(
        &mut self, market: &MarketDataClient, instrument: &CatalogInstrument, known_at: i64,
    ) -> Result<Option<i64>, WorkerError> {
        self.advance_page(market, instrument, known_at, None).await
    }

    async fn advance_page(
        &mut self, market: &MarketDataClient, instrument: &CatalogInstrument, known_at: i64, stopped: Option<&AtomicBool>,
    ) -> Result<Option<i64>, WorkerError> {
        if instrument.id <= 0 || instrument.exchange != self.source.venue
            || self.source.instrument.split_once(':') != Some((&instrument.category, &instrument.symbol)) {
            return Err(super::invalid("fixed triangle history instrument mismatch"));
        }
        let scratch = memory(&self.reserve, SCRATCH)?;
        drop(cpu(&scratch)?);
        let from = self.cursor(&scratch).await?;
        check_stop(stopped)?;
        let history = VerifiedHistory { source: &self.source, instrument };
        let previous = history.token(&self.head.as_ref().unwrap().run.source)?;
        let cutoff = known_at.checked_sub(known_at.rem_euclid(MINUTE_SECONDS))
            .ok_or_else(|| super::invalid("invalid triangle history cutoff"))?;
        if from >= cutoff { return Ok(Some(from)); }
        let to = cutoff.min(from.saturating_add(super::PAGE_BARS as i64 * MINUTE_SECONDS));
        // Appends in [from,to) are legal before the read, not during it.
        let captured = history.verify(market, previous, from, to).await?;
        check_stop(stopped)?;
        let limit = ((to - from) / MINUTE_SECONDS) as u32;
        let query = CandlesQuery { instrument_id: instrument.id, from_unix: from, to_unix: cutoff,
            after_unix: None, limit: Some(limit) };
        let page = tokio::time::timeout(super::READ_TIMEOUT, market.chart_canonical_page(&query)).await
            .map_err(|_| super::invalid("fixed triangle history timeout"))?
            .map_err(|e| super::invalid(e.to_string()))?;
        check_stop(stopped)?;
        let grant = cpu(&scratch)?;
        if page.candles.len() > limit as usize {
            return Err(super::invalid("oversized fixed triangle history page"));
        }
        let last = page.candles.last().map(|r| r.candle.open_time_unix);
        if page.next_cursor_unix.is_some() && page.next_cursor_unix != last {
            return Err(super::invalid("invalid fixed triangle history cursor"));
        }
        let Some(last) = last else { return Ok(Some(from)) };
        let mut previous_open = None;
        let mut candles = Vec::with_capacity(page.candles.len());
        for row in page.candles {
            let at = row.candle.open_time_unix;
            if row.source.is_empty() || row.source.len() > 128 || row.instrument_id != instrument.id
                || !(from..cutoff).contains(&at) || at % MINUTE_SECONDS != 0
                || previous_open.is_some_and(|prev| prev >= at) {
                return Err(super::invalid("invalid fixed triangle candle provenance"));
            }
            previous_open = Some(at);
            let c = row.candle;
            candles.push(SnapshotCandle { instrument_id: row.instrument_id, open_time_unix: c.open_time_unix,
                open: c.open, high: c.high, low: c.low, close: c.close, volume: c.volume,
                quote_turnover: c.quote_turnover });
        }
        let invalid = |_| super::invalid("invalid fixed triangle history OHLCV or minute");
        let through = last + MINUTE_SECONDS;
        let end = to.min(through);
        let split = candles.partition_point(|c| c.open_time_unix < end);
        if split < candles.len() {
            // Validate the actual witness without expanding the intervening gap.
            exact_minutes(instrument.id, last, through, &candles[candles.len()-1..]).map_err(invalid)?
                .next().unwrap().map_err(invalid)?;
        }
        let mut rows = Vec::with_capacity(limit as usize);
        for item in exact_minutes(instrument.id, from, end, &candles[..split]).map_err(invalid)? {
            let (at, row) = item.map_err(invalid)?;
            rows.push((at, row.map(Into::into)));
        }
        drop(candles);
        drop(grant);
        check_stop(stopped)?;
        let confirmed = history.verify(market, captured, through, through).await?;
        check_stop(stopped)?;
        let grant = cpu(&scratch)?;
        let mut head = self.head.take().unwrap();
        head.run.source.snapshot = format!("{}/{}", self.source.snapshot, confirmed.revision);
        let source = head.run.source.clone();
        self.head = head.commit_reserved(&source, &rows, grant, stopped.map(|flag| (instrument, &self.params, flag))).await?;
        Ok(self.head.as_ref().map(ClaimedTriangles::next_open_at))
    }

    /// Return the committed next open (possibly a short page), or None on fence loss.
    #[cfg(test)]
    async fn advance(
        &mut self, source: &Identity, rows: &[(i64, Option<TriangleMinute>)],
    ) -> Result<Option<i64>, WorkerError> {
        if source != &self.source || rows.is_empty() {
            return Err(super::invalid("invalid fixed triangle input"));
        }
        let next = self.next_open_at().await?;
        if rows[0].0 != next {
            return Err(super::invalid("fixed triangle page does not start at committed cursor"));
        }
        let scratch = memory(&self.reserve, SCRATCH)?;
        let grant = cpu(&scratch)?;
        let head = self.head.take().unwrap();
        self.head = head.commit_reserved(source, &rows[..rows.len().min(super::PAGE_BARS)], grant, None).await?;
        Ok(self.head.as_ref().map(ClaimedTriangles::next_open_at))
    }
}

pub(crate) struct ClaimedTriangles<const B: bool> {
    run: FixedTriangles<B>,
    generation: i64,
    pool: PgPool,
    params: serde_json::Value,
    frames: usize,
}

fn checkpoint_identity(bytes: &[u8]) -> Result<Identity, WorkerError> {
    #[derive(serde::Deserialize)]
    struct Envelope { payload: String }
    #[derive(serde::Deserialize)]
    struct Payload { state: (Identity, serde::de::IgnoredAny, serde::de::IgnoredAny, serde::de::IgnoredAny, serde::de::IgnoredAny) }
    let invalid = || super::detector(Error::InvalidCheckpoint);
    if bytes.len() <= TRAILER || bytes.len() > MAX_BYTES { return Err(invalid()); }
    let envelope: Envelope = serde_json::from_slice(&bytes[..bytes.len()-TRAILER]).map_err(|_| invalid())?;
    let saved: Payload = serde_json::from_str(&envelope.payload).map_err(|_| invalid())?;
    Ok(saved.state.0)
}

impl<const B: bool> ClaimedTriangles<B> {
    /// Take ownership only after validating the existing FTv1. A failed restore
    /// rolls back the fence change and never replaces an incompatible checkpoint.
    #[cfg(test)]
    async fn claim(
        pool: &PgPool, source: &Identity, params: &DirectionalTrianglesParams<B>, emit_from: i64, reserve: &Reserve,
    ) -> Result<Self, WorkerError> {
        let scratch = memory(reserve, SCRATCH)?;
        Self::claim_inner(pool, source, &VersionedTrianglesParams::V1(params.clone()), emit_from, false, &scratch, None).await
    }

    async fn claim_inner(
        pool: &PgPool, source: &Identity, params: &VersionedTrianglesParams<B>, emit_from: i64, insert_only: bool,
        scratch: &Memory, guarded: Option<(&CatalogInstrument, &AtomicBool)>,
    ) -> Result<Self, WorkerError> {
        let id = params.identity();
        // Same source key as chart indicators: venue = exchange, instrument = category:symbol.
        if !matches!(source.instrument.split_once(':'), Some((category, symbol))
            if !category.is_empty() && !symbol.is_empty() && !symbol.contains(':')) {
            return Err(super::invalid("invalid fixed triangle instrument"));
        }
        let grant = cpu(scratch)?;
        let initial = FixedTriangles::new_versioned(source, params.clone(), emit_from)
            .and_then(|run| run.checkpoint()).map_err(super::detector)?;
        drop(grant);
        let mut tx = pool.begin().await?;
        if let Some((item, flag)) = guarded {
            lock_settings(&mut tx, item, params).await?;
            check_stop(Some(flag))?;
        }
        let (generation, next, bytes): (i64, i64, Vec<u8>) = sqlx::query_as(
            "insert into triangle_fixed_checkpoints as c
             (algorithm_id,algorithm_version,venue,instrument,generation,next_open,checkpoint,emit_from_open)
             values ($1,$2,$3,$4,1,$5,$6,$8)
             on conflict (algorithm_id,algorithm_version,venue,instrument)
             do update set generation=c.generation+1 where not $7 and c.emit_from_open=excluded.emit_from_open
             returning generation,next_open,checkpoint")
            .bind(id.algorithm_id).bind(id.version).bind(&source.venue).bind(&source.instrument)
            .bind(source.canonical_start).bind(initial).bind(insert_only).bind(emit_from).fetch_one(&mut *tx).await?;
        let grant = cpu(scratch)?;
        let mut expected = source.clone();
        if source.snapshot.starts_with("ft:") && next > source.canonical_start {
            // Read only the revision hint; full FTv1 and detector validation below
            // must authenticate the bytes against the caller's original identity.
            let invalid = || super::detector(Error::InvalidCheckpoint);
            let saved = checkpoint_identity(&bytes)?;
            let (base, revision) = saved.snapshot.rsplit_once('/').ok_or_else(invalid)?;
            if base != source.snapshot || revision.parse::<i64>().is_err() { return Err(invalid()); }
            expected.snapshot = saved.snapshot;
        }
        let run = FixedTriangles::restore_versioned(&expected, params, next, emit_from, &bytes)
            .map_err(super::detector)?;
        let frames = params.indicator_params().timeframes.len();
        let params = serde_json::to_value(params).map_err(|e| WorkerError::Json(e.to_string()))?;
        drop(grant);
        check_stop(guarded.map(|(_, flag)| flag))?;
        tx.commit().await?;
        Ok(Self { run, generation, pool: pool.clone(), params, frames })
    }

    pub(crate) fn next_open_at(&self) -> i64 {
        self.run.next_open_at()
    }

    /// Only a committed successor can be reused. On conflict, failure or lost ACK,
    /// reclaim the durable head before selecting the next input page.
    #[cfg(test)]
    async fn commit_page(self, source: &Identity, rows: &[(i64, Option<TriangleMinute>)], reserve: &Reserve) -> Result<Option<Self>, WorkerError> {
        let scratch = memory(reserve, SCRATCH)?;
        self.commit_reserved(source, rows, cpu(&scratch)?, None).await
    }

    async fn commit_reserved(
        mut self, source: &Identity, rows: &[(i64, Option<TriangleMinute>)], grant: Cpu,
        expected_settings: Option<(&CatalogInstrument, &VersionedTrianglesParams<B>, &AtomicBool)>,
    ) -> Result<Option<Self>, WorkerError> {
        if source != &self.run.source || rows.is_empty() || rows.len() > super::PAGE_BARS {
            return Err(super::invalid("invalid fixed triangle page"));
        }
        let (category, symbol) = source.instrument.split_once(':').ok_or_else(|| super::invalid("invalid instrument"))?;
        let id = self.run.identity();
        let expected_next = self.next_open_at();
        let mut setups = Vec::new();
        let started = std::time::Instant::now();
        for &(open, row) in rows {
            // Nested v2 figures may share a close. End the page after a nonempty minute.
            // Never split a minute (simultaneous retests) or advance past an unsaved setup.
            if self.next_open_at() != expected_next && ((!setups.is_empty() && matches!(self.run.detector, FixedDetector::V2(_)))
                || setups.len() + self.frames > super::MAX_SETUP_COMMITS
                || started.elapsed() >= super::SLICE_TIME) {
                break;
            }
            let signals = self.run.step(open, row).map_err(super::detector)?;
            if setups.len() + signals.len() > super::MAX_SETUP_COMMITS {
                return Err(super::invalid("fixed triangle page exceeds setup limit; retry a shorter page"));
            }
            setups.extend(signals);
        }
        let bytes = self.run.checkpoint().map_err(super::detector)?;
        drop(grant);
        let mut tx = self.pool.begin().await?;
        let stopped = expected_settings.map(|(_, _, flag)| flag);
        if let Some((item, expected, _)) = expected_settings {
            lock_settings(&mut tx, item, expected).await?;
        }
        check_stop(stopped)?;
        if !self.save_bytes(&mut tx, expected_next, bytes).await? {
            tx.rollback().await?;
            return Ok(None);
        }
        let fixed = if setups.is_empty() { None } else {
            Some(setups_db::continuous::outbox::fixed_recommendation_in(&mut tx, id.algorithm_id).await?)
        };
        for setup in setups {
            check_stop(stopped)?;
            // A unique conflict is not proof of an identical figure. Never skip it.
            let setup_id=sqlx::query_scalar::<_, i32>(
                "insert into live_setups(exchange_code,category,symbol,algorithm_id,algorithm_version,
                 params,open_time,close_time,close_price,details,fixed_recommendation) values
                 ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) returning id")
                .bind(&source.venue).bind(category).bind(symbol).bind(id.algorithm_id).bind(id.version)
                .bind(&self.params)
                .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.open_time_unix, 0)
                    .ok_or_else(|| super::invalid("invalid triangle open time"))?)
                .bind(chrono::DateTime::<chrono::Utc>::from_timestamp(setup.close_time_unix, 0)
                    .ok_or_else(|| super::invalid("invalid triangle close time"))?)
                .bind(setup.close_price.to_string()).bind(sqlx::types::Json(&setup)).bind(&fixed)
                .fetch_one(&mut *tx).await?;
            setups_db::telegram::fixed_triangle(&mut tx,setup_id,id.algorithm_id,id.version,&self.params,setup.close_time_unix,serde_json::json!(setup),None).await?;
        }
        check_stop(stopped)?;
        tx.commit().await?;
        Ok(Some(self))
    }

    /// Caller owns commit. Roll back the entire batch on a lost fence or cursor conflict.
    #[cfg(test)]
    async fn save(&self, tx: &mut Transaction<'_, Postgres>, expected_next: i64) -> Result<bool, WorkerError> {
        self.save_bytes(tx, expected_next, self.run.checkpoint().map_err(super::detector)?).await
    }

    async fn save_bytes(
        &self, tx: &mut Transaction<'_, Postgres>, expected_next: i64,
        bytes: Vec<u8>,
    ) -> Result<bool, WorkerError> {
        let id = self.run.identity();
        let source = &self.run.source;
        let updated = sqlx::query(
            "update triangle_fixed_checkpoints set next_open=$7, checkpoint=$8
             where algorithm_id=$1 and algorithm_version=$2 and venue=$3 and instrument=$4
             and generation=$5 and next_open=$6 and next_open < $7 and emit_from_open=$9")
            .bind(id.algorithm_id).bind(id.version).bind(&source.venue).bind(&source.instrument)
            .bind(self.generation).bind(expected_next).bind(self.next_open_at()).bind(bytes).bind(self.run.emit_from)
            .execute(&mut **tx).await?;
        Ok(updated.rows_affected() == 1)
    }
}

enum FixedDetector<const B: bool> {
    V1(TriangleDetector),
    V2(GeometryDetector<B>),
}

impl<const B: bool> FixedDetector<B> {
    fn next_open_at(&self) -> i64 {
        match self {
            Self::V1(d) => d.next_open_at(),
            Self::V2(d) => d.next_open_at(),
        }
    }

    fn new(params: VersionedTrianglesParams<B>, start: i64) -> Result<Self, Error> {
        match params {
            VersionedTrianglesParams::V1(p) => TriangleDetector::new_directional(p,start).map(Self::V1),
            VersionedTrianglesParams::V2(p) => GeometryDetector::new(&p,start).map(Self::V2),
        }
    }

    fn restore(bytes: &[u8], source: &Identity, params: &VersionedTrianglesParams<B>, next: i64) -> Result<Self, Error> {
        match params {
            VersionedTrianglesParams::V1(p) => TriangleDetector::from_directional_checkpoint(bytes,source,p,next).map(Self::V1),
            VersionedTrianglesParams::V2(p) => GeometryDetector::from_checkpoint(bytes,source,p,next).map(Self::V2),
        }
    }

    fn step(&mut self, open: i64, row: Option<TriangleMinute>) -> Result<Vec<TriangleSetup>, Error> {
        match self {
            Self::V1(d) => d.step(open,row),
            Self::V2(d) => d.step(open,row),
        }
    }

    fn encode_checkpoint(&self, source: &Identity) -> Result<Vec<u8>, Error> {
        match self {
            Self::V1(d) => d.encode_checkpoint(source),
            Self::V2(d) => d.encode_checkpoint(source),
        }
    }
}

pub(crate) struct FixedTriangles<const B: bool> {
    source: Identity,
    detector: FixedDetector<B>,
    emit_from: i64,
}

// Append in place: detector bytes | FTv1 | emit_from (i64 LE) | SHA-256 of all preceding bytes.
const FORMAT: &[u8; 4] = b"FTv1";
const TRAILER: usize = FORMAT.len() + 8 + 32;
const MAX_BYTES: usize = setups_indicators::MAX_CHECKPOINT_BYTES + TRAILER;

impl<const B: bool> FixedTriangles<B> {
    fn identity(&self) -> setups_domain::parameter_metadata::AlgorithmIdentity {
        match self.detector {
            FixedDetector::V1(_) => DirectionalTrianglesParams::<B>::IDENTITY,
            FixedDetector::V2(_) => setups_domain::triangles::GeometryTrianglesParams::<B>::IDENTITY,
        }
    }

    #[cfg(test)]
    pub(crate) fn new(
        source: &Identity,
        params: DirectionalTrianglesParams<B>,
        emit_from: i64,
    ) -> Result<Self, Error> {
        Self::new_versioned(source, VersionedTrianglesParams::V1(params), emit_from)
    }

    pub(crate) fn new_versioned(
        source: &Identity, params: VersionedTrianglesParams<B>, emit_from: i64,
    ) -> Result<Self, Error> {
        if source.timeframe != Timeframe::MINUTE
            || [&source.venue, &source.instrument, &source.source, &source.snapshot]
                .iter().any(|name| name.is_empty() || name.len() > 128)
        {
            return Err(Error::InvalidIdentity);
        }
        if emit_from < source.canonical_start || emit_from % MINUTE_SECONDS != 0 {
            return Err(Error::InvalidTimestamp);
        }
        let detector = FixedDetector::new(params,source.canonical_start)?;
        Ok(Self { source: source.clone(), detector, emit_from })
    }

    pub(crate) fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        let mut bytes = self.detector.encode_checkpoint(&self.source)?;
        if bytes.len() > setups_indicators::MAX_CHECKPOINT_BYTES {
            return Err(Error::CheckpointTooLarge);
        }
        bytes.reserve_exact(TRAILER);
        bytes.extend_from_slice(FORMAT);
        bytes.extend_from_slice(&self.emit_from.to_le_bytes());
        let checksum = Sha256::digest(&bytes);
        bytes.extend_from_slice(&checksum);
        Ok(bytes)
    }

    #[cfg(test)]
    pub(crate) fn restore(
        source: &Identity,
        params: &DirectionalTrianglesParams<B>,
        next_open: i64,
        expected_emit_from: i64,
        saved: &[u8],
    ) -> Result<Self, Error> {
        Self::restore_versioned(source, &VersionedTrianglesParams::V1(params.clone()), next_open, expected_emit_from, saved)
    }

    pub(crate) fn restore_versioned(
        source: &Identity, params: &VersionedTrianglesParams<B>, next_open: i64,
        expected_emit_from: i64, saved: &[u8],
    ) -> Result<Self, Error> {
        if saved.len() > MAX_BYTES {
            return Err(Error::CheckpointTooLarge);
        }
        if saved.len() <= TRAILER {
            return Err(Error::InvalidCheckpoint);
        }
        let (payload, checksum) = saved.split_at(saved.len() - 32);
        let (inner, metadata) = payload.split_at(saved.len() - TRAILER);
        if !metadata.starts_with(FORMAT) {
            return Err(Error::IncompatibleCheckpoint);
        }
        if Sha256::digest(payload)[..] != *checksum {
            return Err(Error::ChecksumMismatch);
        }
        let emit_from = i64::from_le_bytes(metadata[FORMAT.len()..].try_into().unwrap());
        if emit_from < source.canonical_start || emit_from % MINUTE_SECONDS != 0 {
            return Err(Error::InvalidCheckpoint);
        }
        if emit_from != expected_emit_from {
            return Err(Error::IncompatibleCheckpoint);
        }
        let detector = FixedDetector::restore(inner,source,params,next_open)?;
        Ok(Self { source: source.clone(), detector, emit_from })
    }

    pub(crate) fn next_open_at(&self) -> i64 {
        self.detector.next_open_at()
    }

    /// Feed closed minutes including explicit gaps. Discard on detector error.
    pub(crate) fn step(&mut self, open: i64, row: Option<TriangleMinute>) -> Result<Vec<TriangleSetup>, Error> {
        let setups = self.detector.step(open,row)?;
        Ok(if open < self.emit_from { Vec::new() } else { setups })
    }
}

#[cfg(test)]
mod tests {
    use super::EmitFrom::{Initial, Restore, Strict};
    use super::RunAdmission::Explicit;
    use super::*;
    use setups_api::resources::ComputeBudget;

    use setups_domain::RecommendationDirection::{Long, Short};
    use setups_indicators::Fixed;

    // Mirrored five-pivot sequences separated by two explicit gaps.
    fn minute(i: i64, bear: bool) -> Option<TriangleMinute> {
        let (high, low, close) = match i {
            0 => (72, 68, 70),
            2 | 6 | 10 => (120, 98, 100),
            4 => (102, 80, 100),
            8 => (102, 88, 100),
            12 => (145, 98, 100),
            13 => (145, 98, 140),
            14 => (145, 139, 140),
            15..=17 => (145, 90, 135),
            18.. => return None,
            _ => (102, 98, 100),
        };
        let (high, low, close) = if bear { (200-low, 200-high, 200-close) } else { (high, low, close) };
        let f = |n: i128| Fixed::from_units(n * Fixed::SCALE).unwrap();
        Some(TriangleMinute { open: Some(f(close)), high: f(high), low: f(low), close: f(close), volume: f(1) })
    }

    #[test]
    fn fixed_triangles_geometry_resume_preserves_first_admitted_open() {
        fn check<const B: bool>() {
            let source = Identity { venue: "fixture".into(), instrument: "ABC".into(), source: "closed".into(),
                snapshot: "same".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
            let id = DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
            for (mode, index) in [("recognition",11), ("breakout",13), ("retest",15)] {
                let mut value = serde_json::json!({"signalMode":mode,"timeframes":["1m"],"atrPeriod":2,
                    "leftBars":1,"rightBars":1,"minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20});
                let old = VersionedTrianglesParams::<B>::decode(id,"1",value.clone()).unwrap();
                value.as_object_mut().unwrap().extend(serde_json::json!({"multiScale":true,"useWicks":true,
                    "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0}).as_object().unwrap().clone());
                let params = VersionedTrianglesParams::<B>::decode(id,"2",value).unwrap();
                let VersionedTrianglesParams::V2(p) = &params else { panic!("expected geometry") };
                let mut direct = GeometryDetector::new(p,0).unwrap();
                let floor = (20 + index) * 60;
                let mut run = FixedTriangles::new_versioned(&source,params.clone(),floor).unwrap();
                let legacy = FixedTriangles::new_versioned(&source,old.clone(),floor).unwrap().checkpoint().unwrap();
                assert!(FixedTriangles::restore_versioned(&source,&params,0,floor,&legacy).is_err());
                let mut emitted = Vec::new();
                for i in 0..40 {
                    let at = i * 60;
                    if at == floor || at == floor + 60 || i == 9 {
                        let bytes = run.checkpoint().unwrap();
                        assert!(FixedTriangles::restore_versioned(&source,&old,at,floor,&bytes).is_err());
                        assert!(FixedTriangles::restore_versioned(&source,&params,at,floor+60,&bytes).is_err());
                        run = FixedTriangles::restore_versioned(&source,&params,at,floor,&bytes).unwrap();
                        assert_eq!(run.next_open_at(),at);
                    }
                    let row = minute(i%20,!B);
                    let expected = direct.step(at,row).unwrap();
                    let out = run.step(at,row).unwrap();
                    if at < floor {
                        if i == index { assert_eq!(expected.len(),1); }
                        assert!(out.is_empty());
                    } else {
                        assert_eq!(out,expected);
                        emitted.extend(out);
                    }
                }
                assert_eq!(emitted.len(),1);
                assert_eq!(emitted[0].open_time_unix,floor);
                assert!(emitted[0].quality.is_some());
            }
        }
        check::<true>();
        check::<false>();
    }

    #[tokio::test]
    async fn adaptive_triangle_warmup_matches_direct_after_resume() {
        use axum::{Json,Router,extract::Query,routing::{get,post}};
        use serde_json::{Value,json};
        use setups_db::continuous::live::{ActiveTriangleCheckpoint,triangle_parts};
        async fn check<const B: bool>() {
            let app = Router::new().route("/v1/candles",get(|Query(q):Query<std::collections::HashMap<String,i64>>| async move {
                let candles: Vec<_> = (q["fromUnix"]..q["toUnix"]).step_by(60).map(|at| {
                    let c = minute(at/60,!B).unwrap();
                    json!({"instrumentId":42,"source":"fixture","openTimeUnix":at,"open":c.open.unwrap().to_string(),
                        "high":c.high.to_string(),"low":c.low.to_string(),"close":c.close.to_string(),"volume":"1","quoteTurnover":"0"})
                }).collect();
                Json(json!({"candles":candles,"nextCursorUnix":null}))
            })).route("/v1/candles/tail-batch",post(|Json(body):Json<Value>| async move {
                Json(json!({"checkedAt":"fixture","instruments":[{"instrumentId":42,"status":"known",
                    "earliestStoredOpenTimeUnix":0,"latestStoredOpenTimeUnix":900,"candles":[],
                    "missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}}]}))
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let market = MarketDataClient::new(format!("http://{}",listener.local_addr().unwrap()),"fixture");
            let item = CatalogInstrument {id:42,exchange:"test".into(),category:"linear".into(),symbol:"ABC".into(),status:"active".into()};
            let verify = async {
                let id = DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
                let mut value = json!({"timeframes":["1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                    "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20});
                let legacy = VersionedTrianglesParams::<B>::decode(id,"1",value.clone()).unwrap();
                value.as_object_mut().unwrap().extend(json!({"multiScale":true,"useWicks":true,
                    "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0}).as_object().unwrap().clone());
                let geometry = VersionedTrianglesParams::<B>::decode(id,"2",value).unwrap();
                for (params,other) in [(&legacy,&geometry),(&geometry,&legacy)] {
                    let version = params.identity().version;
                    let mut head = ActiveTriangleCheckpoint {source:Identity {venue:"test".into(),instrument:"linear:ABC".into(),
                        source:"closed".into(),snapshot:"ft:42:fixture:1".into(),timeframe:Timeframe::MINUTE,canonical_start:0},
                        cursor:0,body:vec![],catch_up_through:Some(600),gap_minutes:Some(5),generation_id:7,control_revision:1,
                        watermark:600,algorithm_id:id.into(),instrument_id:42,emit_from:660,winner:json!(params)};
                    let mut direct = FixedDetector::new(params.clone(),0).unwrap();
                    for end in [600,960] {
                        let (at,body,source,_) = VerifiedHistory::warm_triangle::<B>(&market,&item,&head,end,version).await.unwrap();
                        assert_eq!(at,end);
                        for open in (head.cursor..at).step_by(60) { direct.step(open,minute(open/60,!B)).unwrap(); }
                        let (bytes,last) = triangle_parts(&body,Some(5),7,0,at).unwrap();
                        assert_eq!(last,if end==600 { None } else { Some(720) });
                        assert_eq!(bytes,direct.encode_checkpoint(&source).unwrap());
                        head.cursor=at; head.body=body; head.source=source; head.catch_up_through=None;
                        VerifiedHistory::verify_pending_triangle::<B>(&market,&item,&head,version).await.unwrap();
                        head.winner=json!(other);
                        assert!(VerifiedHistory::verify_pending_triangle::<B>(&market,&item,&head,other.identity().version).await.is_err());
                        head.winner=json!(params);
                    }
                }
            };
            tokio::select! { _=verify=>(), result=axum::serve(listener,app)=>panic!("fixture stopped: {result:?}") }
        }
        check::<true>().await;
        check::<false>().await;
    }

    #[test]
    fn fixed_triangles_independent_warmup_and_resume() {
        let source = Identity { venue: "fixture".into(), instrument: "ABC".into(), source: "closed".into(),
            snapshot: "v1".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
        let params = serde_json::json!({"signalMode":"recognition","timeframes":["2m","1m"],
            "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
            "breakoutAtr":0.0,"minCompressionPct":20.0});
        let bull: DirectionalTrianglesParams<true> = serde_json::from_value(params.clone()).unwrap();
        let bear: DirectionalTrianglesParams<false> = serde_json::from_value(params.clone()).unwrap();
        let mut changed = params;
        changed["atrPeriod"] = 3.into();
        let changed = serde_json::from_value(changed).unwrap();
        let other = Identity { instrument: "DEF".into(), ..source.clone() };
        for short_first in [false, true] {
            let floor = 51 * 60;
            let mut long = FixedTriangles::new(&source, bull.clone(), floor).unwrap();
            let mut short = FixedTriangles::new(&source, bear.clone(), floor).unwrap();
            let mut reference = [TriangleDetector::new_directional(bull.clone(), 0).unwrap(),
                TriangleDetector::new_directional(bear.clone(), 0).unwrap()];
            let mut history = Vec::new();
            let mut emitted = Vec::new();
            for i in 0..80 {
                let at = i * 60;
                let row = minute(i % 20, (i / 20 % 2 == 1) ^ short_first);
                if matches!(i, 9 | 51 | 52 | 72) {
                    let a = long.checkpoint().unwrap();
                    let b = short.checkpoint().unwrap();
                    drop((long, short));
                    assert!(FixedTriangles::restore(&source, &bear, at, floor, &a).is_err());
                    assert!(FixedTriangles::restore(&source, &bull, at, floor, &b).is_err());
                    assert!(FixedTriangles::restore(&other, &bull, at, floor, &a).is_err());
                    assert!(FixedTriangles::<true>::restore(&source, &changed, at, floor, &a).is_err());
                    assert!(FixedTriangles::restore(&source, &bear, at-60, floor, &b).is_err());
                    long = FixedTriangles::restore(&source, &bull, at, floor, &a).unwrap();
                    short = FixedTriangles::restore(&source, &bear, at, floor, &b).unwrap();
                    assert_eq!(long.checkpoint().unwrap(), a);
                    assert_eq!(short.checkpoint().unwrap(), b);
                }
                let a = long.step(at, row).unwrap();
                assert_eq!(short.next_open_at(), at);
                let b = short.step(at, row).unwrap();
                for (out, detector) in [a,b].into_iter().zip(&mut reference) {
                    let expected = detector.step(at, row).unwrap();
                    if at < floor {
                        assert!(out.is_empty());
                        history.extend(expected);
                    } else {
                        assert_eq!(out, expected);
                        emitted.extend(out);
                    }
                }
            }
            let order = if short_first { [Short, Long] } else { [Long, Short] };
            for results in [history, emitted] {
                assert_eq!(results.iter().map(|s| s.direction).collect::<Vec<_>>(), order);
            }
        }
    }

    #[test]
    fn fixed_triangles_checkpoint_rejects_corruption_and_wrong_floor() {
        let source = Identity { venue: "fixture".into(), instrument: "ABC".into(), source: "closed".into(),
            snapshot: "v1".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
        let params = DirectionalTrianglesParams::<true>::default();
        let run = FixedTriangles::new(&source, params.clone(), 120).unwrap();
        let bytes = run.checkpoint().unwrap();
        let inner = run.detector.encode_checkpoint(&source).unwrap();
        assert_eq!(bytes.len(), inner.len() + 44);
        assert!(bytes.starts_with(&inner));
        let restore = |saved: &[u8], floor| FixedTriangles::restore(&source, &params, 0, floor, saved);
        assert!(matches!(restore(&bytes, 60), Err(Error::IncompatibleCheckpoint)));
        assert!(matches!(restore(&vec![0; MAX_BYTES+1], 120), Err(Error::CheckpointTooLarge)));
        for invalid in [&bytes[..TRAILER], &bytes[..bytes.len()-1], &inner[..]] {
            assert!(restore(invalid, 120).is_err());
        }
        let mut damaged = bytes.clone();
        damaged[inner.len()+3] = b'2';
        assert!(matches!(restore(&damaged, 120), Err(Error::IncompatibleCheckpoint)));
        for index in [0, inner.len()+4, bytes.len()-1] {
            let mut damaged = bytes.clone();
            damaged[index] ^= 1;
            assert!(matches!(restore(&damaged, 120), Err(Error::ChecksumMismatch)));
        }
        // Even a valid outer digest cannot authorize an invalid publication boundary.
        for invalid in [-60_i64, 121] {
            let mut damaged = bytes.clone();
            let (payload, checksum) = damaged.split_at_mut(bytes.len()-32);
            payload[inner.len()+4..].copy_from_slice(&invalid.to_le_bytes());
            checksum.copy_from_slice(&Sha256::digest(payload));
            assert!(matches!(restore(&damaged, invalid), Err(Error::InvalidCheckpoint)));
        }
    }

    async fn database() -> super::super::tests::Database {
        if let Ok(url) = std::env::var("TEST_DATABASE_URL") {
            let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
            assert!(matches!(options.get_host(), "localhost" | "127.0.0.1" | "::1"));
            return super::super::tests::Database::create(options).await;
        }
        let socket = std::env::var("TRIANGLE_TEST_SOCKET").unwrap();
        let suffix = socket.strip_prefix("/tmp/opencode/native-http-admission.").unwrap();
        assert!(!suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_alphanumeric()));
        let options = sqlx::postgres::PgConnectOptions::new().socket(&socket).port(5432)
            .username("postgres").database("triangle_fixed_checkpoint_test");
        super::super::tests::Database::create(options).await
    }

    async fn live_control(pool: &PgPool, item: &CatalogInstrument, change: &str) {
        use serde_json::json;
        setups_db::settings_set(pool, "live", &json!({"enabled":change != "stop"})).await.unwrap();
        setups_db::settings_set(pool, "instrument-list:live", &json!({"configured":true})).await.unwrap();
        sqlx::query("delete from instrument_lists where list_type='live'").execute(pool).await.unwrap();
        if change != "exclude" {
            sqlx::query("insert into instrument_lists(list_type,exchange_code,category,symbol) values('live',$1,$2,$3)")
                .bind(&item.exchange).bind(&item.category).bind(&item.symbol).execute(pool).await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "isolated PG16 and loopback catalog"]
    async fn fixed_triangles_pg_catalog() {
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use serde_json::json;
        use std::collections::HashMap;
        use std::sync::{Arc, atomic::AtomicUsize};
        let db = database().await;
        let pool = &db.pool;
        setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
        let params = json!({"timeframes":["1m"],"atrPeriod":2});
        for id in ["triangles_bullish", "triangles_bearish"] {
            setups_db::settings_set(pool, &format!("algorithm:{id}"),
                &json!({"enabled":true,"params":params})).await.unwrap();
        }
        let (publish, instruments) = tokio::sync::watch::channel(Vec::<CatalogInstrument>::new());
        let catalogs = Arc::new(AtomicUsize::new(0));
        let reads = Arc::new(AtomicUsize::new(0));
        let requests = catalogs.clone();
        let pages = reads.clone();
        let (late_send, mut late_reads) = tokio::sync::mpsc::channel(4);
        let app = Router::new().route("/v1/instruments", get(move || {
            requests.fetch_add(1, Ordering::SeqCst);
            let list = instruments.borrow().clone();
            async move { Json(json!({"instruments":list})) }
        })).route("/v1/candles/tail-batch", post(|Json(body): Json<serde_json::Value>| async move {
            let id = &body["readGuards"][0]["instrumentId"];
            Json(json!({"checkedAt":"fixture","instruments":[{
                "instrumentId":id,"status":"known","earliestStoredOpenTimeUnix":if id == 2 { 1 } else if id == 15 { 300 } else { 0 },
                "candles":[],"missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}
            }]}))
        })).route("/v1/candles", get(move |Query(q): Query<HashMap<String,i64>>| {
            pages.fetch_add(1, Ordering::SeqCst);
            if q["instrumentId"] == 15 { late_send.try_send(q["fromUnix"]).unwrap(); }
            async move {
            Json(json!({"candles":[{"instrumentId":q["instrumentId"],"source":"fixture","openTimeUnix":q["fromUnix"],
                "open":"70","high":"72","low":"68","close":"70","volume":"1","quoteTurnover":"0"}],
                "nextCursorUnix":null}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture");
        let verify = async {
            let lane = serde_json::from_value::<DirectionalTrianglesParams<true>>(params).unwrap();
            let single = retained(&lane) + SCRATCH;
            let capacity = single * super::super::IO_WORKERS as u64;
            let budget = ComputeBudget::new(usize::MAX, 0, capacity);
            let mut startup = Startup::new(pool, &market, budget.fixed_reserve());
            let mut catalog: Vec<_> = (1..=6).map(|id| CatalogInstrument { id, exchange:"fixture".into(),
                category:"linear".into(), symbol:format!("T{id}"), status:"active".into() }).collect();
            let first = catalog[0].clone();
            catalog.push(first.clone());
            catalog.push(CatalogInstrument { id:7, ..first.clone() });
            catalog.push(CatalogInstrument { symbol:"ALIAS".into(), ..first.clone() });
            catalog.resize(10_001, CatalogInstrument { id:8, symbol:"OFF".into(), status:"inactive".into(), ..first });
            let stopped = AtomicBool::new(true);
            assert!(startup.catalog_pass(&catalog[..6], 600, Strict(0), Strict(60), &stopped, |_, _| panic!("stopped catalog ran")).await.is_err());
            stopped.store(false, Ordering::SeqCst);
            assert!(startup.catalog_pass(&catalog, 600, Strict(0), Strict(60), &stopped, |_, _| panic!("oversized catalog ran")).await.is_err());
            for (next, available) in [(60,single), (120,single), (180,1 << 30), (240,capacity)] {
                let pressure = (available < capacity).then(|| budget.try_reserve_memory(capacity - available).unwrap());
                let mut advanced = Vec::new();
                let mut duplicates = 0;
                let mut failed = 0;
                startup.catalog_pass(&catalog[..10_000], 600, Strict(0), Strict(60), &stopped, |item, pass| {
                    match (pass.long, pass.short) {
                        (Err(_), Err(_)) if item.id == 2 => failed += 1,
                        (Err(WorkerError::Source(l)), Err(WorkerError::Source(s)))
                            if l == "duplicate fixed triangle instrument" && s == l => duplicates += 1,
                        (Ok(PageOutcome::Advanced(l)), Ok(PageOutcome::Advanced(s))) => {
                            assert_eq!((l,s), (next,next));
                            advanced.push(item.id);
                        }
                        result => panic!("unexpected catalog result for {}: {result:?}", item.id),
                    }
                }).await.unwrap();
                advanced.sort_unstable();
                assert_eq!(advanced, [1,3,4,5,6]);
                assert_eq!((duplicates, failed), (3,1));
                drop(pressure);
                assert!(budget.try_acquire(1, capacity, 0).is_some());
                let cursors = sqlx::query_scalar::<_,i64>("select next_open from triangle_fixed_checkpoints")
                    .fetch_all(pool).await.unwrap();
                assert_eq!(cursors, vec![next; 10]);
            }
            let pressure = budget.try_reserve_memory(capacity - single + 1).unwrap();
            let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counter = calls.clone();
            let reserve = budget.fixed_reserve();
            let limited = Startup::new(pool, &market, std::sync::Arc::new(move |bytes| {
                if bytes == SCRATCH { counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }
                reserve(bytes)
            }));
            let mut reports = 0;
            limited.catalog_pass(&catalog[..1], 600, Strict(0), Strict(60), &stopped, |_, pass| {
                reports += 1;
                for result in [pass.long, pass.short] {
                    assert!(matches!(result, Err(WorkerError::Source(s)) if s == "fixed triangle memory budget exhausted"));
                }
            }).await.unwrap();
            assert_eq!(reports, 1);
            assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 4);
            drop(pressure);
            assert!(budget.try_acquire(1, capacity, 0).is_some());
            assert_eq!(sqlx::query_scalar::<_,i64>("select next_open from triangle_fixed_checkpoints")
                .fetch_all(pool).await.unwrap(), vec![240; 10]);
            // Deny the first window, then stop after the first pair of serial retries.
            let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counter = calls.clone();
            let reserve = budget.fixed_reserve();
            let retry = Startup::new(pool, &market, std::sync::Arc::new(move |bytes| {
                if bytes != SCRATCH && counter.fetch_add(1, Ordering::SeqCst) < 8 { return None; }
                reserve(bytes)
            }));
            let mut reports = 0;
            assert!(retry.catalog_pass(&catalog[..6], 600, Strict(0), Strict(60), &stopped, |item, pass| {
                reports += 1;
                for result in [pass.long, pass.short] {
                    if item.id == 1 { assert_eq!(result.unwrap(), PageOutcome::Advanced(300)); }
                    else { assert!(matches!(result, Err(WorkerError::Source(s)) if s.contains("live stopped"))); }
                }
                stopped.store(true, Ordering::SeqCst);
            }).await.is_err());
            assert_eq!(reports, 4);
            assert_eq!(calls.load(Ordering::SeqCst), 10);
            assert!(budget.try_acquire(1, capacity, 0).is_some());
            let cursors = sqlx::query_scalar::<_,i64>("select next_open from triangle_fixed_checkpoints order by next_open")
                .fetch_all(pool).await.unwrap();
            assert_eq!(cursors, [240,240,240,240,240,240,240,240,300,300]);
            stopped.store(false, Ordering::SeqCst);
            startup.catalog_pass(&catalog[..1], 600, Strict(0), Strict(60), &stopped, |_, pass| {
                assert_eq!(pass.long.unwrap(), PageOutcome::Advanced(360));
                assert_eq!(pass.short.unwrap(), PageOutcome::Advanced(360));
            }).await.unwrap();
            let a = &catalog[0];
            let b = &catalog[2];
            let run = async |startup: &mut Startup<'_>| {
                let mut results = Vec::new();
                reads.store(0, Ordering::SeqCst);
                startup.live_catalog_pass(600, Strict(0), Strict(60), &stopped, |item, pass| {
                    let long = pass.long.unwrap();
                    assert_eq!(pass.short.unwrap(), long);
                    results.push((item.id, long));
                }).await?;
                assert_eq!(reads.load(Ordering::SeqCst), 2 * results.len());
                assert!(budget.try_acquire(1, capacity, 0).is_some());
                Ok::<_, WorkerError>(results)
            };
            live_control(pool, a, "stop").await;
            assert!(run(&mut startup).await.unwrap().is_empty());
            live_control(pool, a, "resume").await;
            stopped.store(true, Ordering::SeqCst);
            assert!(run(&mut startup).await.is_err());
            assert_eq!(catalogs.load(Ordering::SeqCst), 0);
            stopped.store(false, Ordering::SeqCst);
            publish.send(vec![CatalogInstrument { status:"off".into(), ..a.clone() }; 10_001]).unwrap();
            assert!(matches!(run(&mut startup).await, Err(WorkerError::Source(s)) if s == "fixed instrument catalog exceeds budget"));
            assert_eq!(reads.load(Ordering::SeqCst), 0);
            publish.send(vec![a.clone(), b.clone(), catalog[9].clone(),
                CatalogInstrument { id:11, exchange:"other".into(), ..a.clone() },
                CatalogInstrument { id:12, category:"spot".into(), ..a.clone() }]).unwrap();
            assert_eq!(run(&mut startup).await.unwrap(), [(1, PageOutcome::Advanced(420))]);
            let saved = async || sqlx::query_as::<_, (i64,i64,Vec<u8>)>(
                "select generation,next_open,checkpoint from triangle_fixed_checkpoints where instrument='linear:T1' order by algorithm_id")
                .fetch_all(pool).await.unwrap();
            let before = saved().await;
            assert_eq!(before.len(), 2);
            live_control(pool, b, "resume").await;
            assert_eq!(run(&mut startup).await.unwrap(), [(3, PageOutcome::Advanced(300))]);
            live_control(pool, a, "exclude").await;
            assert!(run(&mut startup).await.unwrap().is_empty());
            assert_eq!(saved().await, before);
            live_control(pool, a, "stop").await;
            assert!(run(&mut startup).await.unwrap().is_empty());
            live_control(pool, a, "resume").await;
            assert_eq!(run(&mut startup).await.unwrap(), [(1, PageOutcome::Advanced(480))]);
            assert_eq!(catalogs.load(Ordering::SeqCst), 2);
            let before = saved().await;
            startup.catalog.as_mut().unwrap().0 -= std::time::Duration::from_secs(30);
            publish.send(vec![CatalogInstrument { symbol:"X".repeat(1 << 20), ..a.clone() }]).unwrap();
            assert!(run(&mut startup).await.is_err());
            assert!(startup.catalog.is_none());
            assert_eq!(reads.load(Ordering::SeqCst), 0);
            assert_eq!(saved().await, before);
            publish.send(vec![b.clone()]).unwrap();
            assert!(run(&mut startup).await.unwrap().is_empty());
            assert_eq!(saved().await, before);
            assert_eq!(catalogs.load(Ordering::SeqCst), 4);
            publish.send(vec![a.clone(), b.clone(), catalog[9].clone()]).unwrap();
            setups_db::settings_set(pool, "instrument-list:live", &json!({"configured":false})).await.unwrap();
            assert_eq!(run(&mut startup).await.unwrap(), [(3, PageOutcome::Advanced(360))]);
            startup.catalog.as_mut().unwrap().0 -= std::time::Duration::from_secs(30);
            assert_eq!(run(&mut startup).await.unwrap(), [(1, PageOutcome::Advanced(540)), (3, PageOutcome::Advanced(420))]);
            assert_eq!(catalogs.load(Ordering::SeqCst), 5);
            let saved = async || sqlx::query_as::<_, (i64,i64,Vec<u8>,Option<i64>)>(
                "select generation,next_open,checkpoint,emit_from_open from triangle_fixed_checkpoints
                 where instrument='linear:T1' and algorithm_id='triangles_bullish'")
                .fetch_one(pool).await.unwrap();
            assert_eq!(saved().await.3, Some(0));
            let fresh = CatalogInstrument { id:13, symbol:"NEW".into(), ..a.clone() };
            for (index, (stored, requested)) in [(None, Strict(0)), (Some(60), Restore), (Some(0), Strict(60))].into_iter().enumerate() {
                sqlx::query("update triangle_fixed_checkpoints set emit_from_open=$1
                    where instrument='linear:T1' and algorithm_id='triangles_bullish'")
                    .bind(stored).execute(pool).await.unwrap();
                let before = saved().await;
                let mut reports = 0;
                startup.catalog_pass(&[a.clone(), b.clone(), fresh.clone()], 900, requested, Restore, &stopped, |item, pass| {
                    reports += 1;
                    match item.id {
                        1 => {
                            assert!(pass.long.is_err());
                            assert_eq!(pass.short.unwrap(), PageOutcome::Advanced(600 + index as i64 * 60));
                        }
                        3 => {
                            if index == 2 { assert!(pass.long.is_err()); }
                            else { assert_eq!(pass.long.unwrap(), PageOutcome::Advanced(480 + index as i64 * 60)); }
                            assert_eq!(pass.short.unwrap(), PageOutcome::Advanced(480 + index as i64 * 60));
                        }
                        13 => {
                            assert!(matches!(pass.short, Err(WorkerError::Source(s)) if s == "fixed triangle admission floor required"));
                            if index == 0 { assert_eq!(pass.long.unwrap(), PageOutcome::Advanced(60)); }
                        }
                        _ => unreachable!(),
                    }
                }).await.unwrap();
                assert_eq!(reports, 3);
                assert_eq!(saved().await, before);
            }
            assert_eq!(sqlx::query_scalar::<_,i64>("select emit_from_open from triangle_fixed_checkpoints
                where instrument='linear:NEW'").fetch_all(pool).await.unwrap(), [0]);

            publish.send(vec![a.clone(), CatalogInstrument { id:14, symbol:"NEW2".into(), ..a.clone() }]).unwrap();
            let mut mixed = Startup::new(pool, &market, budget.fixed_reserve());
            let notify = tokio::sync::Notify::new();
            let mut reports = 0;
            mixed.run(Explicit(Initial(120), Initial(180)), &stopped, &notify, || 900_000, |item, pass| {
                reports += 1;
                let expected = if item.id == 1 { (600,780) } else { (60,60) };
                assert_eq!(pass.long.unwrap(), PageOutcome::Advanced(expected.0));
                assert_eq!(pass.short.unwrap(), PageOutcome::Advanced(expected.1));
                if reports == 2 { stopped.store(true, Ordering::SeqCst); }
            }).await.unwrap();
            assert_eq!(reports, 2);
            stopped.store(false, Ordering::SeqCst);
            let floors = async || sqlx::query_scalar::<_,i64>("select emit_from_open from triangle_fixed_checkpoints
                where instrument in ('linear:T1','linear:NEW2') order by instrument desc, algorithm_id desc")
                .fetch_all(pool).await.unwrap();
            assert_eq!(floors().await, [0,60,120,180]);
            mixed.live_catalog_pass(900, Initial(240), Initial(300), &stopped, |item, pass| {
                reports += 1;
                let expected = if item.id == 1 { (660,840) } else { (120,120) };
                assert_eq!(pass.long.unwrap(), PageOutcome::Advanced(expected.0));
                assert_eq!(pass.short.unwrap(), PageOutcome::Advanced(expected.1));
            }).await.unwrap();
            assert_eq!(reports, 4);
            assert_eq!(floors().await, [0,60,120,180]);
            sqlx::query("update triangle_fixed_checkpoints set emit_from_open=null
                where instrument='linear:T1' and algorithm_id='triangles_bullish'").execute(pool).await.unwrap();
            let before = saved().await;
            mixed.live_catalog_pass(900, Initial(0), Strict(180), &stopped, |item, pass| {
                reports += 1;
                if item.id == 1 {
                    assert!(matches!(pass.long, Err(WorkerError::Source(s)) if s == "missing fixed triangle admission floor"));
                    assert!(pass.short.is_err());
                } else {
                    assert_eq!(pass.long.unwrap(), PageOutcome::Advanced(180));
                    assert_eq!(pass.short.unwrap(), PageOutcome::Advanced(180));
                }
            }).await.unwrap();
            assert_eq!(reports, 6);
            assert_eq!(saved().await, before);
            let late = [CatalogInstrument { id:15, symbol:"LATE".into(), ..a.clone() }];
            let stored = async || sqlx::query_as::<_, (i64,i64)>("select emit_from_open,next_open
                from triangle_fixed_checkpoints where instrument='linear:LATE' order by algorithm_id desc")
                .fetch_all(pool).await.unwrap();
            for (long, short) in [(Initial(-60), Initial(121)), (Strict(120), Restore)] {
                mixed.catalog_pass(&late, 900, long, short, &stopped, |_, pass| {
                    assert!(pass.long.is_err() && pass.short.is_err());
                }).await.unwrap();
                assert!(stored().await.is_empty());
                assert!(late_reads.try_recv().is_err());
            }
            for (long, short, from) in [(120,540,300), (600,660,360)] {
                mixed.catalog_pass(&late, 900, Initial(long), Initial(short), &stopped, |_, pass| {
                    assert_eq!(pass.long.unwrap(), PageOutcome::Advanced(from + 60));
                    assert_eq!(pass.short.unwrap(), PageOutcome::Advanced(from + 60));
                }).await.unwrap();
                assert_eq!(late_reads.try_recv().unwrap(), from);
                assert_eq!(late_reads.try_recv().unwrap(), from);
                assert!(late_reads.try_recv().is_err());
                assert_eq!(stored().await, [(300,from + 60), (540,from + 60)]);
            }
            assert!(budget.try_acquire(1, capacity, 0).is_some());
        };
        tokio::select! {
            result = tokio::time::timeout(std::time::Duration::from_secs(15), verify) => result.expect("catalog timed out"),
            result = axum::serve(listener, app) => panic!("fixture stopped: {result:?}"),
        }
        db.close().await;
    }

    #[tokio::test]
    #[ignore = "isolated PG16 and loopback closed-minute passes"]
    async fn fixed_triangles_pg_catalog_minutes() {
        catalog_minutes(false).await;
    }

    #[cfg(feature = "replay-test-support")]
    #[tokio::test]
    #[ignore = "isolated PG16 and loopback market"]
    async fn fixed_triangles_pg_runtime_settings() {
        catalog_minutes(true).await;
    }

    async fn catalog_minutes(api_settings: bool) {
        #[cfg(not(feature = "replay-test-support"))]
        let _ = api_settings;
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use serde_json::json;
        use std::collections::HashMap;
        use PageOutcome::{Advanced, Waiting};
        let (publish, available) = tokio::sync::watch::channel(1020_i64);
        // The mixed case shares one UTC series across both readers, including guard tails.
        let numeric_end = chrono::Utc::now().timestamp().div_euclid(60) * 60 - 300;
        let numeric_start = numeric_end - 600;
        let origin = numeric_start - 86400;
        let (append, appended) = tokio::sync::watch::channel(numeric_end);
        let (tails, mut resumed) = tokio::sync::watch::channel([false; 2]);
        let reset_tails = tails.clone();
        let page_appended = appended.clone();
        let candle = std::sync::Arc::new(move |id: i64, at: i64| {
            let i = (at - (numeric_end - 720)) / 60;
            let c = minute(if i == 13 { 11 } else { i.max(0) }, id == 2).unwrap();
            let spike = id == 1 && at == numeric_end - 60;
            json!({"instrumentId":id,"source":"fixture","openTimeUnix":at,
                "open":c.open.unwrap().to_string(),"high":c.high.to_string(),"low":c.low.to_string(),
                "close":c.close.to_string(),"volume":if spike { "10" } else { "1" },
                "quoteTurnover":if spike { "1000".to_owned() } else { c.close.to_string() }})
        });
        let aggregate_candle = candle.clone();
        let tail_candle = candle.clone();
        let aggregate_available = available.clone();
        let aggregate_appended = appended.clone();
        let reads = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let trace = reads.clone();
        let tail_reads = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let tail_trace = tail_reads.clone();
        let app = Router::new().route("/v1/instruments", get(|| async {
            Json(json!({"instruments":[
                {"id":1,"exchange":"fixture","category":"linear","symbol":"UP","status":"active"},
                {"id":2,"exchange":"fixture","category":"linear","symbol":"DOWN","status":"active"}
            ]}))
        })).route("/v1/aggregates/candles", get(move |Query(q): Query<HashMap<String,String>>| {
            let id = q["instrumentId"].parse::<i64>().unwrap();
            let from = q["fromUnix"].parse::<i64>().unwrap();
            let to = q["toUnix"].parse::<i64>().unwrap();
            let limit = q["limit"].parse::<usize>().unwrap();
            let end = if from >= origin { *aggregate_appended.borrow() } else { *aggregate_available.borrow() };
            let rows = (from..to.min(end)).step_by(60).take(limit).map(|at| {
                let row = if from >= origin {
                    aggregate_candle(id, at)
                } else {
                    let c = minute(at / 60, id == 2).unwrap();
                    json!({"instrumentId":id,"source":"fixture","openTimeUnix":at,
                        "open":c.open.unwrap().to_string(),"high":c.high.to_string(),"low":c.low.to_string(),
                        "close":c.close.to_string(),"volume":"1","quoteTurnover":"0"})
                };
                json!({"instrumentId":id,"timeframe":"1m","openTimeUnix":at,"endTimeUnix":at+60,
                    "highTimeUnix":at,"lowTimeUnix":at,"timeClosed":true,"realComplete":true,
                    "current":false,"quality":{},"candle":{
                        "open":row["open"],"high":row["high"],"low":row["low"],"close":row["close"],
                        "volume":row["volume"],"quoteTurnover":row["quoteTurnover"]}})
            }).collect::<Vec<_>>();
            std::future::ready(Json(json!({"candles":rows,"heads":[],
                "snapshot":{"epoch":"fixture","revision":"1"},"checkedAt":"fixture"})))
        })).route("/v1/candles/tail-batch", post(move |Json(body): Json<serde_json::Value>| {
            let end = *appended.borrow();
            let from = body["fromUnix"].as_i64().unwrap();
            let to = body["toUnix"].as_i64().unwrap();
            let rows = body["readGuards"].as_array().unwrap().iter().map(|guard| {
                let id = &guard["instrumentId"];
                let mut row = json!({"instrumentId":id,"status":"known","earliestStoredOpenTimeUnix":0,
                "candles":[],"missingRanges":[{"fromUnix":from,"toUnix":to}],
                "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}
                });
                if from >= origin {
                    if from == numeric_end + 60 && to > from + 60 {
                        tails.send_modify(|seen| seen[id.as_u64().unwrap() as usize - 1] = true);
                    }
                    row["earliestStoredOpenTimeUnix"] = json!(origin);
                    row["latestStoredOpenTimeUnix"] = json!(end - 60);
                    if from < end {
                        let through = to.min(end);
                        row["candles"] = json!((from..through).step_by(60).map(|at| tail_candle(id.as_i64().unwrap(), at)).collect::<Vec<_>>());
                        row["contiguousThroughOpenTimeUnix"] = json!(through - 60);
                        row["missingRanges"] = if through < to { json!([{"fromUnix":through,"toUnix":to}]) } else { json!([]) };
                    }
                }
                row
            }).collect::<Vec<_>>();
            {
                let mut trace = tail_trace.lock().unwrap();
                for row in &rows {
                    let id = row["instrumentId"].as_i64().unwrap();
                    trace.extend(row["candles"].as_array().unwrap().iter()
                        .map(|candle| (id, candle["openTimeUnix"].as_i64().unwrap())));
                }
            }
            std::future::ready(Json(json!({"checkedAt":"fixture","instruments":rows})))
        })).route("/v1/candles", get(move |Query(q): Query<HashMap<String,i64>>| {
            let id = q["instrumentId"];
            let from = q["fromUnix"];
            trace.lock().unwrap().push((id, from));
            if q["toUnix"] >= origin {
                let begin = from.max(origin).max(q.get("afterUnix").map_or(0, |after| after + 60));
                let end = q["toUnix"].min(*page_appended.borrow());
                let page_end = end.min(begin + q["limit"] * 60);
                let candles: Vec<_> = (begin..page_end).step_by(60).map(|at| candle(id, at)).collect();
                return std::future::ready(Json(json!({"candles":candles,"nextCursorUnix":(page_end < end).then_some(page_end-60)})));
            }
            let mut end = q["toUnix"].min(*available.borrow());
            if id == 1 && from >= 840 { end = end.min(from + 60); }
            let candles: Vec<_> = (from..end).step_by(60).map(|at| {
                let c = minute(at/60, id == 2).unwrap();
                json!({"instrumentId":id,"source":"fixture","openTimeUnix":at,
                    "open":c.open.unwrap().to_string(),"high":c.high.to_string(),"low":c.low.to_string(),
                    "close":c.close.to_string(),"volume":"1","quoteTurnover":"0"})
            }).collect();
            let next = (end > from && end < q["toUnix"]).then_some(end - 60);
            std::future::ready(Json(json!({"candles":candles,"nextCursorUnix":next})))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture");
        let verify = async {
            use std::{sync::Arc, time::Duration};
            let budget = ComputeBudget::new(1, 0, 1 << 30);
            async fn wait_directional(pool: &PgPool, check: impl Fn(&[serde_json::Value; 2]) -> bool) -> [serde_json::Value; 2] {
                let wait = async {
                    loop {
                        let mut current = [serde_json::Value::Null, serde_json::Value::Null];
                        for (index, id) in ["triangles_bullish", "triangles_bearish"].into_iter().enumerate() {
                            current[index] = setups_db::settings_get(pool, &format!("live-directional-status:{id}"))
                                .await.unwrap().unwrap_or_default();
                        }
                        if check(&current) { return current; }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                };
                match tokio::time::timeout(Duration::from_secs(15), wait).await {
                    Ok(status) => status,
                    Err(_) => {
                        let mut status = [serde_json::Value::Null, serde_json::Value::Null];
                        for (index, id) in ["triangles_bullish", "triangles_bearish"].into_iter().enumerate() {
                            status[index] = setups_db::settings_get(pool, &format!("live-directional-status:{id}"))
                                .await.unwrap().unwrap_or_default();
                        }
                        let checkpoints = sqlx::query("select instrument,algorithm_id,emit_from_open,next_open from triangle_fixed_profile_checkpoints order by instrument,algorithm_id")
                            .fetch_all(pool).await.unwrap().into_iter().map(|row| {
                                use sqlx::Row;
                                json!({"instrument":row.get::<String,_>(0),"algorithm":row.get::<String,_>(1),
                                    "emitFrom":row.get::<i64,_>(2),"nextOpen":row.get::<i64,_>(3)})
                            }).collect::<Vec<_>>();
                        panic!("directional statuses did not converge: status={status:?} checkpoints={checkpoints:?}");
                    }
                }
            }
            let valid = json!({"enabled":true,"params":{"signalMode":"recognition","timeframes":["1m"],
                "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
                "breakoutAtr":0.0,"minCompressionPct":20.0,"maxBars":11,"maxPoleBars":1}});
            let start = async |pool: &PgPool, id: &str, params: &serde_json::Value| {
                sqlx::query("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,enabled)
                    values('admin',$1,'1',$2,true)").bind(id).bind(params).execute(pool).await.unwrap();
            };
            {
                let db = database().await;
                let pool = &db.pool;
                setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
                setups_db::settings_set(pool, "instrument-list:live", &json!({"configured":true})).await.unwrap();
                sqlx::query("insert into instrument_lists(list_type,exchange_code,category,symbol) values('live','fixture','linear','DOWN')")
                    .execute(pool).await.unwrap();
                start(pool, "triangles_bullish", &valid["params"]).await;
                let stopped = Arc::new(AtomicBool::new(false));
                let notify = Arc::new(tokio::sync::Notify::new());
                let now = Arc::new(std::sync::atomic::AtomicI64::new(660));
                let mut fixed = tokio::spawn(super::super::triangle_frames::ROUTE_TIME.scope(
                    now.clone(),
                    super::super::triangle_frames::run(pool.clone(), market.clone(), budget.fixed_reserve(),
                        stopped.clone(), notify.clone(), None),
                ));
                for cutoff in [660,720,780,840] {
                    now.store(cutoff, Ordering::SeqCst);
                    notify.notify_waiters();
                    wait_directional(pool, |s| {
                        s[0]["targetUnix"] == cutoff && s[0]["total"] == if cutoff < 780 { 1 } else { 2 }
                            && (cutoff < 720 || s[1]["targetUnix"] == cutoff)
                    }).await;
                    let rows = sqlx::query_as::<_,(String,String,i64,i64)>("select instrument,algorithm_id,emit_from_open,next_open
                        from triangle_fixed_profile_checkpoints order by instrument,algorithm_id desc").fetch_all(pool).await.unwrap();
                    let mut expected = vec![("linear:DOWN".to_owned(),"triangles_bullish".to_owned(),660,cutoff)];
                    if cutoff >= 720 { expected.push(("linear:DOWN".into(),"triangles_bearish".into(),720,cutoff)); }
                    if cutoff >= 780 {
                        for id in ["triangles_bullish", "triangles_bearish"] {
                            expected.push(("linear:UP".into(),id.into(),780,cutoff));
                        }
                    }
                    assert_eq!(rows, expected);
                    assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap(), 0);
                    match cutoff {
                        660 => start(pool, "triangles_bearish", &valid["params"]).await,
                        720 => setups_db::settings_set(pool, "instrument-list:live", &json!({"configured":false})).await.unwrap(),
                        840 => stopped.store(true, Ordering::SeqCst),
                        _ => (),
                    }
                    notify.notify_waiters();
                }
                tokio::time::timeout(Duration::from_secs(3), &mut fixed).await.unwrap().unwrap();
                assert!(budget.try_acquire(1, 1 << 30, 0).is_some());
                db.close().await;
            }
            // Both mirrored signals open exactly at admission. Only close makes them visible.
            for (recovery, mixed) in [(None,false), (Some(false),false), (Some(true),false), (Some(false),true)] {
                let timer_recovery = recovery == Some(true);
                use setups_domain::parameter_metadata::{ALGORITHMS, FixedLivePath};
                use std::{sync::Arc, time::Duration};
                let db = database().await;
                let pool = &db.pool;
                setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
                // Only the mixed case admits numeric history ingestion.
                for entry in ALGORITHMS {
                    if matches!(entry.fixed, FixedLivePath::Numeric { .. }) {
                        setups_db::settings_set(pool, &format!("algorithm:{}", entry.identity.algorithm_id),
                            &json!({"enabled":false})).await.unwrap();
                    }
                }
                for id in ["triangles_bullish", "triangles_bearish"] {
                    if recovery.is_none() {
                        setups_db::settings_set(pool, &format!("algorithm:{id}"), &json!({"params":valid["params"]})).await.unwrap();
                        continue;
                    }
                    #[cfg(feature = "replay-test-support")]
                    if api_settings && !mixed {
                        setups_api::save_directional_fixed_settings(pool, id, valid["params"].clone()).await;
                        let saved = setups_db::settings_get(pool, &format!("algorithm:{id}")).await.unwrap().unwrap();
                        start(pool, id, &saved["params"]).await;
                        continue;
                    }
                    start(pool, id, &valid["params"]).await;
                }
                let mut numeric_keys = Vec::new();
                if mixed {
                    let params = setups_domain::AlgorithmParams::Spike(setups_domain::SpikeParams {
                        baseline_long_days:1, baseline_short_days:1, window_minutes:1, price_growth_pct:"0".into(),
                        volume_multiplier:"3".into(), cooldown_minutes:3, max_gap_percent:"2".into(),
                        required_recent_minutes:0, ..Default::default()
                    });
                    sqlx::query("insert into fixed_live_profiles(owner_id,algorithm_id,algorithm_version,params,fixed_analytics,enabled)
                        values('admin',$1,$2,$3,$4,true)").bind(params.algorithm_id()).bind(params.algorithm_version())
                        .bind(json!(params)).bind(setups_domain::parameter_metadata::fixed_analytics(params.algorithm_id(), None).unwrap())
                        .execute(pool).await.unwrap();
                    let algorithms = crate::live::active_live_algorithms(pool).await.unwrap();
                    assert_eq!(algorithms.len(), 1);
                    for id in [1,2] {
                        let key = super::super::checkpoint_key(id, &algorithms[0]);
                        setups_db::settings_set(pool, &key, &json!({"configHash":algorithms[0].config_hash,
                            "nextUnix":numeric_start,"warmupFromUnix":origin,
                            "consumedThroughUnix":numeric_start,"reconstructionSeedOpenUnix":null})).await.unwrap();
                        numeric_keys.push(key);
                    }
                }
                let reserve = budget.fixed_reserve();
                let stopped = Arc::new(AtomicBool::new(false));
                let notify = Arc::new(tokio::sync::Notify::new());
                let slots = budget.try_acquire(usize::MAX, 0, 0).unwrap().threads();
                let close = if mixed { numeric_end } else { 720 };
                let open_at = close - 60;
                let now = Arc::new(std::sync::atomic::AtomicI64::new(open_at));
                let mut fixed = tokio::spawn(super::super::triangle_frames::ROUTE_TIME.scope(
                    now.clone(),
                    super::super::run(pool.clone(), market.clone(), stopped.clone(), notify.clone(), reserve, None),
                ));
                // Dropping a JoinHandle alone detaches the controller on a fixture panic or timeout.
                struct Cleanup(Arc<AtomicBool>, Arc<tokio::sync::Notify>, tokio::task::AbortHandle);
                impl Drop for Cleanup {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::SeqCst);
                        self.1.notify_waiters();
                        self.2.abort();
                    }
                }
                let _cleanup = Cleanup(stopped.clone(), notify.clone(), fixed.abort_handle());
                let mut ids = Vec::new();
                let drive = async {
                    if recovery.is_none() {
                        // Saving parameters without enabling either side must not admit work.
                        let mut first = None;
                        loop {
                            if let Some(status) = setups_db::settings_get(pool, "live-status").await.unwrap() {
                                assert_eq!(status["lastError"], json!(null), "{status}");
                                assert_eq!(status["scanned"], 0);
                                let scan = status["lastScanAt"].as_str().unwrap();
                                if first.get_or_insert_with(|| scan.to_owned()) != scan { break; }
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        stopped.store(true, Ordering::SeqCst);
                        notify.notify_waiters();
                        return;
                    }
                    if mixed {
                        for key in &numeric_keys {
                            let wait = async {
                                loop {
                                    if let Some(cp) = setups_db::settings_get(pool, &key).await.unwrap()
                                        && cp["nextUnix"].as_i64().is_some_and(|next| next > numeric_start) {
                                        assert_eq!(cp["consumedThroughUnix"], cp["nextUnix"]);
                                        assert_eq!(cp["warmupFromUnix"], origin);
                                        break;
                                    }
                                    tokio::time::sleep(Duration::from_millis(20)).await;
                                }
                            };
                            tokio::time::timeout(Duration::from_secs(15), wait).await.expect("numeric warmup did not advance");
                        }
                    }
                    let recovered = if timer_recovery { 780 } else { close };
                    let mut previous = wait_directional(pool, |s| s.iter().all(|status| {
                        status["targetUnix"] == open_at && status["total"] == 2 && status["errors"] == 0
                    })).await;
                    for round in 0..3 {
                        let expected = if round == 0 { open_at } else { recovered };
                        previous = wait_directional(pool, |s| s.iter().enumerate().all(|(index, status)| {
                            let warming = round == 0 && !mixed;
                            status["targetUnix"] == expected && status["total"] == 2 && status["errors"] == 0
                                && if warming {
                                    status["state"] == "warming" && status["ready"] == 0
                                        && status["waiting"] == 2 && status["deferred"] == 2
                                } else {
                                    status["ready"] == 2
                                }
                                && (round == 0 || status["lastScanAt"] != previous[index]["lastScanAt"])
                        })).await;
                        let heads = sqlx::query_as::<_,(i64,i64)>("select emit_from_open,next_open from triangle_fixed_profile_checkpoints")
                            .fetch_all(pool).await.unwrap();
                        assert_eq!(heads, [(open_at, if round == 0 { open_at } else { recovered }); 4]);
                        let rows = sqlx::query_as::<_,(i32,String,String,String,i64,i64,sqlx::types::Json<TriangleSetup>)>(
                            "select id,exchange_code || '/' || category || '/' || symbol,algorithm_id,algorithm_version,
                             extract(epoch from open_time)::bigint,extract(epoch from close_time)::bigint,details
                             from live_setups where algorithm_id <> 'price_volume_spike' and adaptive_slot_id is null
                             and adaptive_generation_id is null and fixed_profile_id is not null order by symbol desc").fetch_all(pool).await.unwrap();
                        if !mixed {
                            assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap(), rows.len() as i64);
                        }
                        assert_eq!(rows.len(), if round == 0 { 0 } else { 2 });
                        for (index, (id, key, algorithm, version, open, stored_close, setup)) in rows.into_iter().enumerate() {
                            let identity = if index == 0 { ("fixture/linear/UP", "triangles_bullish", Long) }
                                else { ("fixture/linear/DOWN", "triangles_bearish", Short) };
                            assert_eq!((key.as_str(), algorithm.as_str(), setup.direction), identity);
                            assert_eq!((version.as_str(), open, stored_close), ("1", open_at, close));
                            assert_eq!((setup.open_time_unix, setup.close_time_unix), (open_at, close));
                            if round == 1 { ids.push(id); } else { assert_eq!(id, ids[index]); }
                        }
                        if round == 0 {
                            loop {
                                if let Some(status) = setups_db::settings_get(pool, "live-status").await.unwrap() {
                                    assert_eq!(status["lastError"], json!(null), "{status}");
                                    assert!(status["lastScanAt"].is_string());
                                    assert_eq!(status["scanned"], if mixed { 2 } else { 0 });
                                    break;
                                }
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            // A repeated notification at the same close must not publish or advance.
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            assert_eq!(sqlx::query_as::<_,(i64,i64)>("select emit_from_open,next_open from triangle_fixed_profile_checkpoints")
                                .fetch_all(pool).await.unwrap(), heads);
                            let mut denied = wait_directional(pool, |s| {
                                s.iter().all(|status| status["targetUnix"] == open_at && status["total"] == 2)
                            }).await;
                            for resource in ["CPU", "memory"] {
                                let holder = if resource == "CPU" {
                                    budget.try_acquire(usize::MAX, 0, 0).unwrap()
                                } else {
                                    budget.try_reserve_memory(1 << 30).unwrap()
                                };
                                now.store(close, Ordering::SeqCst);
                                notify.notify_waiters();
                                denied = wait_directional(pool, |s| s.iter().enumerate().all(|(index, status)| {
                                    status["targetUnix"] == close && status["total"] == 2
                                        && status["ready"] == 0 && status["waiting"] == 2
                                        && status["errors"] == 0
                                        && status["lastScanAt"] != denied[index]["lastScanAt"]
                                })).await;
                                assert_eq!(sqlx::query_as::<_,(i64,i64)>("select emit_from_open,next_open from triangle_fixed_profile_checkpoints")
                                    .fetch_all(pool).await.unwrap(), heads);
                                assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups where algorithm_id <> 'price_volume_spike'").fetch_one(pool).await.unwrap(), 0);
                                drop(holder);
                                assert_eq!(budget.try_acquire(slots, 1 << 30, 0).unwrap().threads(), slots);
                            }
                            if timer_recovery {
                                // No Notify: the current controller must leave its resource wait by timer.
                                now.store(recovered, Ordering::SeqCst);
                                let started = std::time::Instant::now();
                                wait_directional(pool, |s| s.iter().all(|status| {
                                    status["targetUnix"] == recovered && status["ready"] == 2 && status["errors"] == 0
                                })).await;
                                assert!(started.elapsed() >= Duration::from_millis(100));
                            } else {
                                notify.notify_waiters();
                            }
                        }
                        if mixed && round > 0 {
                            let target = if round == 1 { numeric_end } else { numeric_end + 60 };
                            for key in &numeric_keys {
                                let wait = async {
                                    loop {
                                        let cp = setups_db::settings_get(pool, &key).await.unwrap().unwrap();
                                        if cp["nextUnix"] == target {
                                            assert_eq!(cp["consumedThroughUnix"], target);
                                            assert_eq!(cp["warmupFromUnix"], origin);
                                            break;
                                        }
                                        tokio::time::sleep(Duration::from_millis(20)).await;
                                    }
                                };
                                if tokio::time::timeout(Duration::from_secs(5), wait).await.is_err() {
                                    panic!("{key} did not reach {target}: {:?}, status {:?}",
                                        setups_db::settings_get(pool, &key).await, setups_db::settings_get(pool, "live-status").await);
                                }
                            }
                            let spikes = sqlx::query_as::<_,(i32,String,String,i64,i64)>("select id,
                                exchange_code || '/' || category || '/' || symbol, algorithm_version,
                                extract(epoch from open_time)::bigint,extract(epoch from close_time)::bigint
                                from live_setups where algorithm_id='price_volume_spike'").fetch_all(pool).await.unwrap();
                            assert_eq!(spikes.len(), 1);
                            let (id, key, version, open, close) = &spikes[0];
                            assert_eq!(key, "fixture/linear/UP");
                            assert_eq!(version, setups_domain::AlgorithmParams::Spike(Default::default()).algorithm_version());
                            assert_eq!((*open,*close), (numeric_end - 60,numeric_end));
                            if round == 1 {
                                ids.push(*id);
                                append.send(numeric_end + 60).unwrap();
                            } else {
                                assert_eq!(*id, ids[2]);
                                let mut persisted = sqlx::query_scalar::<_,i32>("select id from live_setups")
                                    .fetch_all(pool).await.unwrap();
                                persisted.sort_unstable();
                                ids.sort_unstable();
                                assert_eq!(persisted, ids);
                            }
                        }
                        if round == 2 { stopped.store(true, Ordering::SeqCst); }
                        notify.notify_waiters();
                    }
                };
                {
                    tokio::select! {
                        result = &mut fixed => panic!("fixed exited before shared stop: {result:?}"),
                        () = drive => (),
                    }
                    match tokio::time::timeout(Duration::from_secs(3), &mut fixed).await {
                        Ok(result) => result.expect("fixed controller task failed"),
                        Err(_) => {
                            fixed.abort();
                            panic!("shared stop did not drain both loops: {:?}", fixed.await);
                        }
                    }
                }
                assert_eq!(setups_db::settings_get(pool, "live-status").await.unwrap().unwrap(),
                    json!({"running":false,"lastScanAt":null,"lastError":null}));
                if recovery.is_none() {
                    assert_eq!(sqlx::query_as::<_,(i64,i64)>("select (select count(*) from triangle_fixed_profile_checkpoints),
                        (select count(*) from live_setups)").fetch_one(pool).await.unwrap(), (0,0));
                }
                assert_eq!(budget.try_acquire(slots, 1 << 30, 0).unwrap().threads(), slots);
                if mixed {
                    // The first worker consumed the extra minute only on the numeric side.
                    let restored = numeric_end + 60;
                    let stopped = Arc::new(AtomicBool::new(false));
                    let notify = Arc::new(tokio::sync::Notify::new());
                    let now = Arc::new(std::sync::atomic::AtomicI64::new(restored));
                    reads.lock().unwrap().clear();
                    tail_reads.lock().unwrap().clear();
                    reset_tails.send([false; 2]).unwrap();
                    let mut fixed = tokio::spawn(super::super::triangle_frames::ROUTE_TIME.scope(
                        now.clone(),
                        super::super::run(pool.clone(), market.clone(), stopped.clone(), notify.clone(),
                            budget.fixed_reserve(), None),
                    ));
                    let _cleanup = Cleanup(stopped.clone(), notify.clone(), fixed.abort_handle());
                    for target in [restored, restored + 60] {
                        if target == restored {
                            // A hot poll from both symbols proves reconstruction completed, not just stale DB rows.
                            resumed.wait_for(|seen| *seen == [true; 2]).await.unwrap();
                        } else {
                            append.send(target).unwrap();
                            now.store(target, Ordering::SeqCst);
                            notify.notify_waiters();
                        }
                        wait_directional(pool, |s| s.iter().all(|status| {
                            status["targetUnix"] == target && status["ready"] == 2 && status["errors"] == 0
                        })).await;
                        for key in &numeric_keys {
                            loop {
                                let cp = setups_db::settings_get(pool, &key).await.unwrap().unwrap();
                                assert_eq!(cp["warmupFromUnix"], origin);
                                if cp["nextUnix"] == target {
                                    assert_eq!(cp["consumedThroughUnix"], target);
                                    break;
                                }
                                assert_eq!(cp["nextUnix"], target - 60);
                                tokio::time::sleep(Duration::from_millis(20)).await;
                            }
                        }
                        for id in [1,2] {
                            assert_eq!(tail_reads.lock().unwrap().iter()
                                .any(|&read| read == (id,target-60)), target > restored);
                        }
                        assert_eq!(sqlx::query_as::<_,(i64,i64)>("select emit_from_open,next_open from triangle_fixed_profile_checkpoints")
                            .fetch_all(pool).await.unwrap(), [(open_at,target); 4]);
                        assert_eq!(sqlx::query_scalar::<_,i32>("select id from live_setups order by id")
                            .fetch_all(pool).await.unwrap(), ids);
                    }
                    stopped.store(true, Ordering::SeqCst);
                    notify.notify_waiters();
                    tokio::time::timeout(Duration::from_secs(3), &mut fixed).await.unwrap().unwrap();
                    assert_eq!(budget.try_acquire(slots, 1 << 30, 0).unwrap().threads(), slots);
                }
                db.close().await;
            }
            for (long, short, symbol, algorithm) in [(660,720,"UP","triangles_bullish"), (720,660,"DOWN","triangles_bearish")] {
                let db = database().await;
                let pool = &db.pool;
                setups_db::settings_set(pool, "live", &json!({"enabled":true})).await.unwrap();
                for id in ["triangles_bullish", "triangles_bearish"] {
                    setups_db::settings_set(pool, &format!("algorithm:{id}"), &valid).await.unwrap();
                }
                let mut startup = Startup::new(pool, &market, budget.fixed_reserve());
                let stopped = AtomicBool::new(false);
                for (known, stop, expected, cursor) in [(719,false,Advanced(660),660), (719,false,Waiting,660),
                    (720,true,Waiting,660), (720,false,Advanced(720),720), (720,false,Waiting,720)] {
                    stopped.store(stop, Ordering::SeqCst);
                    let mut reports = 0;
                    let result = startup.live_catalog_pass(known, Strict(long), Strict(short), &stopped, |_, pass| {
                        reports += 1;
                        assert_eq!(pass.long.unwrap(), expected);
                        assert_eq!(pass.short.unwrap(), expected);
                    }).await;
                    if stop { assert!(matches!(result, Err(WorkerError::Source(s)) if s.contains("live stopped"))); }
                    else { result.unwrap(); }
                    assert_eq!(reports, if stop { 0 } else { 2 });
                    assert!(budget.try_acquire(1, 1 << 30, 0).is_some());
                    assert_eq!(sqlx::query_scalar::<_,i64>("select next_open from triangle_fixed_checkpoints")
                        .fetch_all(pool).await.unwrap(), vec![cursor; 4]);
                    let rows = sqlx::query_as::<_,(String,String,i64,i64)>("select symbol,algorithm_id,
                        extract(epoch from open_time)::bigint,extract(epoch from close_time)::bigint from live_setups")
                        .fetch_all(pool).await.unwrap();
                    if cursor == 660 { assert!(rows.is_empty()); }
                    else { assert_eq!(rows, [(symbol.to_owned(), algorithm.to_owned(), 660, 720)]); }
                }
                let notify = tokio::sync::Notify::new();
                let now = std::sync::atomic::AtomicI64::new(720_000);
                let (send, mut received) = tokio::sync::mpsc::channel(2);
                let mut rounds = 0;
                let worker = startup.run(Explicit(Strict(long), Strict(short)), &stopped, &notify, || now.load(Ordering::SeqCst), |item, pass| {
                    let outcome = pass.long.unwrap();
                    assert_eq!(outcome, pass.short.unwrap());
                    if item.id == 1 {
                        rounds += 1;
                        match rounds {
                            2 => notify.notify_waiters(), // wake during the pass
                            3 => now.store(780_000, Ordering::SeqCst), // crossed while busy
                            4 => now.store(839_900, Ordering::SeqCst), // 100 ms to timer
                            _ => (),
                        }
                    }
                    send.try_send((item.id, outcome)).unwrap();
                });
                let drive = async {
                    for (round, expected) in [Waiting, Waiting, Waiting, Advanced(780), Advanced(840)].into_iter().enumerate() {
                        for id in [1,2] {
                            let (actual, outcome) = received.recv().await.unwrap();
                            assert_eq!(actual, id);
                            assert_eq!(outcome, expected);
                        }
                        if round == 0 {
                            assert!(tokio::time::timeout(std::time::Duration::from_millis(80), received.recv()).await.is_err());
                            notify.notify_waiters();
                        } else if round == 3 {
                            now.store(840_000, Ordering::SeqCst);
                        }
                    }
                    stopped.store(true, Ordering::SeqCst);
                    notify.notify_waiters();
                };
                let (result, ()) = tokio::join!(worker, drive);
                result.unwrap();
                assert!(budget.try_acquire(1, 1 << 30, 0).is_some());
                assert_eq!(sqlx::query_scalar::<_,i64>("select next_open from triangle_fixed_checkpoints")
                    .fetch_all(pool).await.unwrap(), vec![840; 4]);
                // Fixed clock, no wake until stop: first catch up, then probe an empty tail.
                for cutoff in [1020, 1080] {
                    stopped.store(false, Ordering::SeqCst);
                    let (send, mut received) = tokio::sync::mpsc::channel(6);
                    let worker = startup.run(Explicit(Strict(long), Strict(short)), &stopped, &notify, || cutoff * 1000, |item, pass| {
                        let outcome = pass.long.unwrap();
                        assert_eq!(outcome, pass.short.unwrap());
                        send.try_send((item.id, outcome)).unwrap();
                    });
                    let drive = async {
                        if cutoff == 1020 {
                            for next in [900, 960, 1020] {
                                assert_eq!(received.recv().await, Some((1, Advanced(next))));
                                assert_eq!(received.recv().await, Some((2, if next == 900 { Advanced(1020) } else { Waiting })));
                            }
                        } else {
                            for id in [1,2] { assert_eq!(received.recv().await, Some((id, Waiting))); }
                        }
                        assert!(tokio::time::timeout(std::time::Duration::from_millis(100), received.recv()).await.is_err());
                        stopped.store(true, Ordering::SeqCst);
                        notify.notify_waiters();
                    };
                    let (result, ()) = tokio::join!(worker, drive);
                    result.unwrap();
                    assert!(budget.try_acquire(1, 1 << 30, 0).is_some());
                    assert_eq!(sqlx::query_scalar::<_,i64>("select next_open from triangle_fixed_checkpoints")
                        .fetch_all(pool).await.unwrap(), vec![1020; 4]);
                }
                assert_eq!(sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap(), 1);
                db.close().await;

                // A late restart must recover each floor even when the clock has moved on.
                let session = async |pool: &PgPool, first: usize, last: usize| {
                    reads.lock().unwrap().clear();
                    let mut startup = Startup::new(pool, &market, budget.fixed_reserve());
                    stopped.store(false, Ordering::SeqCst);
                    let (send, mut received) = tokio::sync::mpsc::channel(4);
                    let (l, s, now) = if first == 1 { (Restore, Restore, 780_000) } else { (Strict(long), Strict(short), 720_000) };
                    let worker = startup.run(Explicit(l, s), &stopped, &notify, || now, |item, pass| {
                        assert_eq!(pass.long.as_ref().unwrap(), pass.short.as_ref().unwrap());
                        send.try_send((item.id, pass.long.unwrap())).unwrap();
                    });
                    let drive = async {
                        for round in first..=last {
                            let expected = match round { 0 => Advanced(660), 2 => Advanced(720), _ => Waiting };
                            for id in [1,2] {
                                let (actual, outcome) = received.recv().await.unwrap();
                                assert_eq!(actual, id);
                                assert_eq!(outcome, expected);
                            }
                            if round == 0 { continue; }
                            let rows = sqlx::query_as::<_,(String,String,i64,i64)>("select symbol,algorithm_id,
                                extract(epoch from open_time)::bigint,extract(epoch from close_time)::bigint from live_setups")
                                .fetch_all(pool).await.unwrap();
                            if round == 1 { assert!(rows.is_empty()); }
                            else { assert_eq!(rows, [(symbol.to_owned(), algorithm.to_owned(), 660, 720)]); }
                            assert_eq!(sqlx::query_scalar::<_,i64>("select next_open from triangle_fixed_checkpoints")
                                .fetch_all(pool).await.unwrap(), vec![if round == 1 { 660 } else { 720 }; 4]);
                            if first == 1 {
                                if round == 2 { continue; } // the next empty-tail read may already be in flight
                                let mut actual = std::mem::take(&mut *reads.lock().unwrap());
                                actual.sort_unstable();
                                let mut expected = Vec::new();
                                for id in [1,2] {
                                    if round <= 3 { expected.extend([(id,660); 2]); }
                                    if round >= 3 { expected.extend([(id,720); 2]); }
                                }
                                assert_eq!(actual, expected);
                            }
                            if round == last { stopped.store(true, Ordering::SeqCst); }
                            else if round == 1 { publish.send(720).unwrap(); }
                            notify.notify_waiters();
                        }
                    };
                    let (result, ()) = tokio::join!(worker, drive);
                    result.unwrap();
                    assert!(received.try_recv().is_err());
                    assert!(budget.try_acquire(1, 1 << 30, 0).is_some());
                };
                for restart in [false, true] {
                    let db = database().await;
                    setups_db::settings_set(&db.pool, "live", &json!({"enabled":true})).await.unwrap();
                    for id in ["triangles_bullish", "triangles_bearish"] {
                        setups_db::settings_set(&db.pool, &format!("algorithm:{id}"), &valid).await.unwrap();
                    }
                    publish.send(660).unwrap();
                    if restart {
                        session(&db.pool, 0, 1).await;
                        // Drop the first Startup before restoring the same four heads.
                        session(&db.pool, 1, 4).await;
                    } else {
                        session(&db.pool, 0, 3).await;
                    }
                    db.close().await;
                }
                publish.send(1020).unwrap();
            }
        };
        tokio::select! {
            result = tokio::time::timeout(std::time::Duration::from_secs(40), verify) => result.expect("minute passes timed out"),
            result = axum::serve(listener, app) => panic!("fixture stopped: {result:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "isolated PG16 and loopback settings changes"]
    async fn fixed_triangles_pg_settings_commit() {
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use serde_json::json;
        use std::{collections::HashMap, time::Duration};
        use tokio::sync::{mpsc, oneshot};
        let db = database().await;
        let pool = &db.pool;
        for bull in [true, false] {
            let (entered, mut waiting) = mpsc::channel::<oneshot::Sender<()>>(1);
            let app = Router::new().route("/v1/candles/tail-batch", post(|Json(body): Json<serde_json::Value>| async move {
                Json(json!({"checkedAt":"fixture","instruments":[{
                    "instrumentId":42,"status":"known","earliestStoredOpenTimeUnix":0,
                    "candles":[],"missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}
                }]}))
            })).route("/v1/candles", get(move |Query(q): Query<HashMap<String,i64>>| {
                let entered = entered.clone();
                async move {
                    let from = q["fromUnix"];
                    if from == 660 {
                        let (release, paused) = oneshot::channel();
                        entered.send(release).await.unwrap();
                        paused.await.unwrap();
                    }
                    // Warm the target to 660; the peer advances one real candle per pass.
                    let end = if q["toUnix"] == 660 { 660 } else { from + 60 };
                    let candles: Vec<_> = (from..end).step_by(60).map(|at| {
                        let c = minute(at/60, !bull).unwrap();
                        json!({"instrumentId":42,"source":"fixture","openTimeUnix":at,
                            "open":c.open.unwrap().to_string(),"high":c.high.to_string(),"low":c.low.to_string(),
                            "close":c.close.to_string(),"volume":"1","quoteTurnover":"0"})
                    }).collect();
                    Json(json!({"candles":candles,"nextCursorUnix":(end < q["toUnix"]).then_some(end-60)}))
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let market = MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture");
            let verify = async {
                let item = CatalogInstrument { id:42, exchange:"fixture".into(), category:"linear".into(),
                    symbol:if bull { "UP" } else { "DOWN" }.into(), status:"active".into() };
                let startup = Startup::new(pool, &market, ComputeBudget::new(1, 0, 1 << 30).fixed_reserve());
                let (own, peer) = if bull { ("triangles_bullish", "triangles_bearish") }
                    else { ("triangles_bearish", "triangles_bullish") };
                let key = format!("algorithm:{own}");
                let other = format!("algorithm:{peer}");
                let valid = json!({"enabled":true,"params":{"signalMode":"recognition","timeframes":["1m"],
                    "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
                    "breakoutAtr":0.0,"minCompressionPct":20.0}});
                let saved = async || sqlx::query_as::<_, (i64,Vec<u8>)>(
                    "select next_open,checkpoint from triangle_fixed_checkpoints where algorithm_id=$1 and instrument=$2")
                    .bind(own).bind(format!("linear:{}", item.symbol)).fetch_one(pool).await.unwrap();
                let count = async || sqlx::query_scalar::<_,i64>(
                    "select count(*) from live_setups where algorithm_id=$1 and symbol=$2")
                    .bind(own).bind(&item.symbol).fetch_one(pool).await.unwrap();
                setups_db::settings_set(pool, &key, &valid).await.unwrap();
                setups_db::settings_set(pool, &other, &json!({"enabled":false})).await.unwrap();
                live_control(pool, &item, "resume").await;
                let warm = startup.settings_pass(&item, 660, 0, 0).await;
                assert_eq!(if bull { warm.long } else { warm.short }.unwrap(), PageOutcome::Advanced(660));
                let before = saved().await;
                let stopped = AtomicBool::new(false);
                let mut reports = 0;
                let (cancelled, ()) = tokio::join!(startup.catalog_pass(std::slice::from_ref(&item), 720, Strict(0), Strict(0), &stopped, |_, pass| {
                    reports += 1;
                    let target = if bull { pass.long } else { pass.short };
                    assert!(matches!(target, Err(WorkerError::Source(s)) if s.contains("live stopped")));
                }), async {
                    let release = waiting.recv().await.unwrap();
                    stopped.store(true, Ordering::SeqCst);
                    release.send(()).unwrap();
                });
                assert!(cancelled.is_err());
                assert_eq!(reports, 1);
                assert_eq!(saved().await, before);
                assert_eq!(count().await, 0);
                for change in ["stop", "exclude"] {
                    let (pass, ()) = tokio::join!(startup.settings_pass(&item, 720, 0, 0), async {
                        let release = waiting.recv().await.unwrap();
                        live_control(pool, &item, change).await;
                        release.send(()).unwrap();
                    });
                    let target = if bull { pass.long } else { pass.short };
                    assert!(matches!(target, Err(WorkerError::Source(s)) if s.starts_with("fixed live ")));
                    assert_eq!(saved().await, before);
                    assert_eq!(count().await, 0);
                    live_control(pool, &item, "resume").await;
                }
                setups_db::settings_set(pool, &other, &valid).await.unwrap();
                for (change, next) in [("params",60), ("disable",120), ("delete",180), ("version",240), ("rename",300)] {
                    setups_db::settings_set(pool, &key, &valid).await.unwrap();
                    let (pass, ()) = tokio::join!(startup.settings_pass(&item, 720, 0, 0), async {
                        let release = waiting.recv().await.unwrap();
                        let mut updated = valid.clone();
                        match change {
                            "params" => updated["params"]["atrPeriod"] = json!(3),
                            "version" => updated["algorithmVersion"] = json!("2"),
                            "disable" => updated["enabled"] = json!(false),
                            "rename" => {
                                updated["algorithmVersion"] = json!("1");
                                updated["externalName"] = json!("Renamed");
                                updated["params"].as_object_mut().unwrap().remove("signalMode"); // same default
                            }
                            _ => (),
                        }
                        if change == "delete" {
                            sqlx::query("delete from settings where key=$1").bind(&key).execute(pool).await.unwrap();
                        } else { setups_db::settings_set(pool, &key, &updated).await.unwrap(); }
                        release.send(()).unwrap();
                    });
                    let (target, independent) = if bull { (pass.long,pass.short) } else { (pass.short,pass.long) };
                    assert_eq!(independent.unwrap(), PageOutcome::Advanced(next));
                    if change == "rename" {
                        assert_eq!(target.unwrap(), PageOutcome::Advanced(720));
                        assert_eq!(saved().await.0, 720);
                        assert_eq!(count().await, 1);
                    } else {
                        assert!(matches!(target, Err(WorkerError::Source(s)) if s == "fixed triangle settings changed during page"));
                        assert_eq!(saved().await, before);
                        assert_eq!(count().await, 0);
                    }
                }
                setups_db::settings_set(pool, &other, &json!({"enabled":false})).await.unwrap();
                let mut geometry = valid.clone();
                geometry["params"].as_object_mut().unwrap().extend(json!({"multiScale":true,"useWicks":true,
                    "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0}).as_object().unwrap().clone());
                for version in [json!(null), json!(2), json!("3"), json!("1"), json!("2")] {
                    geometry["algorithmVersion"] = version.clone();
                    setups_db::settings_set(pool, &key, &geometry).await.unwrap();
                    let pass = startup.settings_pass(&item, 660, 0, 0).await;
                    let target = if bull { pass.long } else { pass.short };
                    if version == "2" { assert_eq!(target.unwrap(), PageOutcome::Advanced(660)); }
                    else { assert!(target.is_err()); }
                }
                let heads: Vec<(String,i64)> = sqlx::query_as("select algorithm_version,next_open from triangle_fixed_checkpoints
                    where algorithm_id=$1 and instrument=$2 order by algorithm_version")
                    .bind(own).bind(format!("linear:{}",item.symbol)).fetch_all(pool).await.unwrap();
                assert_eq!(heads, [("1".into(),720),("2".into(),660)]);
            };
            tokio::select! {
                result = tokio::time::timeout(Duration::from_secs(15), verify) => result.expect("settings race timed out"),
                result = axum::serve(listener, app) => panic!("fixture stopped: {result:?}"),
            }
        }
        db.close().await;
    }

    #[tokio::test]
    #[ignore = "isolated PG16 and loopback guarded cold claims"]
    async fn fixed_triangles_pg_cold_races() {
        use axum::{Json, Router, extract::Query, routing::{get, post}};
        use std::{collections::HashMap, sync::{Arc, Mutex}, time::Duration};
        use tokio::sync::oneshot;
        type Gate = (oneshot::Sender<serde_json::Value>, oneshot::Receiver<()>);
        let db = database().await;
        let gate = Arc::new(Mutex::new(None::<Gate>));
        let pending = gate.clone();
        let (filter, target) = tokio::sync::watch::channel(None::<i64>);
        let app = Router::new().route("/v1/candles/tail-batch", post(move |Json(body): Json<serde_json::Value>| {
            // Only the first request after arming pauses. The winner uses the same server.
            let pause = if target.borrow().is_none_or(|end| body["readGuards"][0]["toUnix"] == end) {
                pending.lock().unwrap().take()
            } else { None };
            async move {
                if let Some((entered, release)) = pause {
                    entered.send(body["readGuards"][0].clone()).unwrap();
                    let _cancelled = release.await.is_err();
                }
                Json(serde_json::json!({"checkedAt":"fixture","instruments":[{
                    "instrumentId":42,"status":"known","earliestStoredOpenTimeUnix":0,
                    "candles":[],"missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":"valid","token":{"epoch":"fixture","revision":"1"}}
                }]}))
            }
        })).route("/v1/candles", get(|Query(q): Query<HashMap<String,i64>>| async move {
            Json(serde_json::json!({"candles":[{"instrumentId":42,"source":"fixture","openTimeUnix":q["fromUnix"],
                "open":"70","high":"72","low":"68","close":"70","volume":"1","quoteTurnover":"0"}],
                "nextCursorUnix":null}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture");
        async fn race<const B: bool, const OTHER: bool>(pool: &PgPool, market: &MarketDataClient,
            gate: &Mutex<Option<Gate>>) {
            let item = CatalogInstrument { id:42, exchange:"fixture".into(), category:"linear".into(),
                symbol:if B { "ABC" } else { "DEF" }.into(), status:"active".into() };
            let params = serde_json::json!({"signalMode":"recognition","timeframes":["1m"],
                "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
                "breakoutAtr":0.0,"minCompressionPct":20.0});
            let own: DirectionalTrianglesParams<B> = serde_json::from_value(params.clone()).unwrap();
            let other: DirectionalTrianglesParams<OTHER> = serde_json::from_value(params).unwrap();
            let capacity = retained(&own) * 4 + SCRATCH * 2;
            let budget = ComputeBudget::new(usize::MAX, 0, capacity);
            let startup = Startup::new(pool, market, budget.fixed_reserve());
            assert!(budget.try_acquire(1, capacity, 0).is_some());
            let start = || startup.cold_start(&item, &own, 0, 600);
            let mut peer = startup.cold_start(&item, &other, 0, 600).await.unwrap().unwrap();
            let saved = async |id: &str| sqlx::query_as::<_, (i64,i64,Vec<u8>)>(
                "select generation,next_open,checkpoint from triangle_fixed_checkpoints
                 where algorithm_id=$1 and instrument=$2")
                .bind(id).bind(format!("linear:{}", item.symbol)).fetch_one(pool).await.unwrap();
            let id = DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
            let peer_id = DirectionalTrianglesParams::<OTHER>::IDENTITY.algorithm_id;
            let untouched = saved(peer_id).await;
            let free = capacity - retained(&other);
            let blocker = budget.try_reserve_memory(free - retained(&own)).unwrap();
            assert!(matches!(start().await, Err(WorkerError::Source(s)) if s.contains("memory budget")));
            drop(blocker);
            assert_eq!(saved(peer_id).await, untouched);
            assert!(budget.try_reserve_memory(free).is_some());
            let mut winner = None::<Controller<B>>;
            for case in ["insert", "generation", "page"] {
                let (entered, waiting) = oneshot::channel();
                let (release, paused) = oneshot::channel();
                *gate.lock().unwrap() = Some((entered, paused));
                let (loser, won) = tokio::join!(start(), async {
                    let guard = waiting.await.unwrap();
                    assert_eq!(guard["previous"].is_null(), case == "insert");
                    assert_eq!(guard["toUnix"], if case == "page" { 60 } else { 0 });
                    if case == "page" {
                        assert_eq!(winner.as_mut().unwrap().advance_history(market, &item, 120).await.unwrap(), Some(120));
                    } else {
                        winner = Some(start().await.unwrap().unwrap());
                    }
                    let won = saved(id).await;
                    release.send(()).unwrap();
                    won
                });
                let error = loser.err().expect("stale cold claim succeeded");
                if case == "insert" {
                    assert!(matches!(error, WorkerError::Db(crate::DbError::Sqlx(sqlx::Error::RowNotFound))), "{error}");
                } else {
                    assert!(matches!(&error, WorkerError::Source(s) if s == "triangle checkpoint changed during cold claim"), "{error}");
                }
                assert_eq!((won.0, won.1), match case { "insert" => (1,0), "generation" => (2,0), _ => (2,120) });
                assert_eq!(saved(id).await, won);
                assert_eq!(saved(peer_id).await, untouched);
                if case != "insert" {
                    let next = won.1 + 60;
                    assert_eq!(winner.as_mut().unwrap().advance_history(market, &item, next).await.unwrap(), Some(next));
                }
            }
            let final_head = saved(id).await;
            assert_eq!((final_head.0, final_head.1), (2,180));
            let free = free - retained(&own);
            assert!(budget.try_reserve_memory(free + 1).is_none());
            let lane = winner.as_mut().unwrap();
            let block = budget.try_reserve_memory(free - SCRATCH + 1).unwrap();
            assert!(matches!(lane.advance_history(market, &item, 240).await, Err(WorkerError::Source(s)) if s.contains("memory budget")));
            drop(block);
            let busy = budget.try_acquire(1, 0, 0).unwrap();
            assert!(matches!(lane.advance_history(market, &item, 240).await, Err(WorkerError::Source(s)) if s.contains("CPU budget")));
            drop(busy);
            assert!(budget.try_reserve_memory(free).is_some());
            let (entered, waiting) = oneshot::channel();
            let (release, paused) = oneshot::channel();
            *gate.lock().unwrap() = Some((entered, paused));
            {
                // select! drops owned losers before the winning branch runs.
                let page = lane.advance_history(market, &item, 240);
                tokio::pin!(page);
                tokio::select! {
                    result = &mut page => panic!("expected paused guard: {result:?}"),
                    guard = waiting => assert_eq!(guard.unwrap()["toUnix"], 180),
                }
                assert!(budget.try_reserve_memory(free - SCRATCH + 1).is_none());
                assert!(budget.try_acquire(1, 0, 0).is_some());
                assert_eq!(peer.advance_history(market, &item, 60).await.unwrap(), Some(60));
            }
            drop(release);
            assert!(budget.try_reserve_memory(free).is_some());
            assert_eq!(peer.advance_history(market, &item, 120).await.unwrap(), Some(120));
            assert_eq!(saved(id).await, final_head);
            lane.head = None;
            let block = budget.try_reserve_memory(free).unwrap();
            assert!(lane.next_open_at().await.is_err());
            assert_eq!(saved(id).await, final_head);
            drop(block);
            assert_eq!(lane.advance_history(market, &item, 240).await.unwrap(), Some(240));
            drop(winner);
            drop(peer);
            assert!(budget.try_acquire(1, capacity, 0).is_some());
        }
        let verify = async {
            race::<true,false>(&db.pool, &market, &gate).await;
            race::<false,true>(&db.pool, &market, &gate).await;
            setups_db::settings_set(&db.pool, "live", &serde_json::json!({"enabled":true})).await.unwrap();
            for bull in [true, false] {
                let pool = &db.pool;
                let item = CatalogInstrument { id:42, exchange:"fixture".into(), category:"linear".into(),
                    symbol:if bull { "UP" } else { "DOWN" }.into(), status:"active".into() };
                let startup = Startup::new(pool, &market, ComputeBudget::new(1, 0, 1 << 30).fixed_reserve());
                let (own, peer) = if bull { ("triangles_bullish", "triangles_bearish") }
                    else { ("triangles_bearish", "triangles_bullish") };
                let key = format!("algorithm:{own}");
                let valid = serde_json::json!({"enabled":true,"params":{"timeframes":["1m"],"atrPeriod":2}});
                let saved = async || sqlx::query_as::<_, (i64,i64,Vec<u8>)>(
                    "select generation,next_open,checkpoint from triangle_fixed_checkpoints where algorithm_id=$1 and instrument=$2")
                    .bind(own).bind(format!("linear:{}", item.symbol)).fetch_optional(pool).await.unwrap();
                setups_db::settings_set(pool, &key, &serde_json::json!({"enabled":false})).await.unwrap();
                setups_db::settings_set(pool, &format!("algorithm:{peer}"), &valid).await.unwrap();
                let pass = async || {
                    let Pass { long, short } = startup.settings_pass(&item, 600, 0, 0).await;
                    if bull { (long, short) } else { (short, long) }
                };
                // Peer guards are now strictly beyond the target's capture/restore frontier.
                for next in [60,120] { assert_eq!(pass().await.1.unwrap(), PageOutcome::Advanced(next)); }
                let mut peer_next = 120;
                for from in [0,60] {
                    filter.send(Some(from)).unwrap();
                    let before = saved().await;
                    assert_eq!(before.is_none(), from == 0);
                    let other = format!("algorithm:{peer}");
                    setups_db::settings_set(pool, &other, &serde_json::json!({"enabled":false})).await.unwrap();
                    setups_db::settings_set(pool, &key, &valid).await.unwrap();
                    let stopped = AtomicBool::new(false);
                    let (entered, waiting) = oneshot::channel();
                    let (release, paused) = oneshot::channel();
                    *gate.lock().unwrap() = Some((entered, paused));
                    let (cancelled, ()) = tokio::join!(startup.catalog_pass(std::slice::from_ref(&item), 600, Strict(0), Strict(0), &stopped, |_, pass| {
                        let target = if bull { pass.long } else { pass.short };
                        assert!(matches!(target, Err(WorkerError::Source(s)) if s.contains("live stopped")));
                    }), async {
                        waiting.await.unwrap();
                        stopped.store(true, Ordering::SeqCst);
                        release.send(()).unwrap();
                    });
                    assert!(cancelled.is_err());
                    assert_eq!(saved().await, before);
                    for change in ["stop", "exclude"] {
                        let (entered, waiting) = oneshot::channel();
                        let (release, paused) = oneshot::channel();
                        *gate.lock().unwrap() = Some((entered, paused));
                        let ((result, _), ()) = tokio::join!(pass(), async {
                            waiting.await.unwrap();
                            live_control(pool, &item, change).await;
                            release.send(()).unwrap();
                        });
                        assert!(matches!(result, Err(WorkerError::Source(s)) if s.starts_with("fixed live ")));
                        assert_eq!(saved().await, before);
                        live_control(pool, &item, "resume").await;
                    }
                    setups_db::settings_set(pool, &other, &valid).await.unwrap();
                    for change in ["disable", "params", "rename"] {
                        setups_db::settings_set(pool, &key, &valid).await.unwrap();
                        let (entered, waiting) = oneshot::channel();
                        let (release, paused) = oneshot::channel();
                        *gate.lock().unwrap() = Some((entered, paused));
                        let ((result, independent), ()) = tokio::join!(pass(), async {
                            let guard = waiting.await.unwrap();
                            assert_eq!(guard["previous"].is_null(), from == 0);
                            let mut updated = valid.clone();
                            match change {
                                "disable" => updated["enabled"] = false.into(),
                                "params" => updated["params"]["atrPeriod"] = 3.into(),
                                _ => updated["externalName"] = "Renamed".into(),
                            }
                            setups_db::settings_set(pool, &key, &updated).await.unwrap();
                            release.send(()).unwrap();
                        });
                        peer_next += 60;
                        assert_eq!(independent.unwrap(), PageOutcome::Advanced(peer_next));
                        if change == "rename" {
                            assert_eq!(result.unwrap(), PageOutcome::Advanced(from+60));
                            let (generation, next, _) = saved().await.unwrap();
                            assert_eq!((generation, next), (from/60+1, from+60));
                        } else {
                            assert!(matches!(result, Err(WorkerError::Source(s)) if s == "fixed triangle settings changed during page"));
                            assert_eq!(saved().await, before);
                        }
                    }
                }
                setups_db::settings_set(pool, "instrument-list:live", &serde_json::json!({"configured":false})).await.unwrap();
            }
            filter.send(None).unwrap();
            for block_long in [true, false] {
                let item = CatalogInstrument { id:42, exchange:"fixture".into(), category:"linear".into(),
                    symbol:if block_long { "GHI" } else { "JKL" }.into(), status:"active".into() };
                let params = |large| serde_json::json!({"signalMode":"recognition",
                    "timeframes":if large { vec!["2m","1m"] } else { vec!["1m"] },
                    "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
                    "breakoutAtr":0.0,"minCompressionPct":20.0});
                let bull: DirectionalTrianglesParams<true> = serde_json::from_value(params(block_long)).unwrap();
                let bear: DirectionalTrianglesParams<false> = serde_json::from_value(params(!block_long)).unwrap();
                let capacity = retained(&bull) + retained(&bear) + 2 * SCRATCH;
                let budget = ComputeBudget::new(usize::MAX, 0, capacity);
                let requests = Arc::new(Mutex::new(Vec::new()));
                let log = requests.clone();
                let reserve = budget.fixed_reserve();
                let startup = Startup::new(&db.pool, &market, Arc::new(move |bytes| {
                    log.lock().unwrap().push(bytes);
                    reserve(bytes)
                }));
                let long_id = DirectionalTrianglesParams::<true>::IDENTITY;
                let short_id = DirectionalTrianglesParams::<false>::IDENTITY;
                let long_input = FixedInput { algorithm_id: long_id.algorithm_id, version: long_id.version,
                    params: &params(block_long), emit_from: Strict(0) };
                let short_input = FixedInput { algorithm_id: short_id.algorithm_id, version: short_id.version,
                    params: &params(!block_long), emit_from: Strict(60) };
                let pass = || startup.pass(&item, 600, Some(long_input), Some(short_input));
                let saved = async |long: bool| sqlx::query_as::<_, (i64,i64,Vec<u8>)>(
                    "select generation,next_open,checkpoint from triangle_fixed_checkpoints
                     where algorithm_id=$1 and instrument=$2")
                    .bind(if long { "triangles_bullish" } else { "triangles_bearish" })
                    .bind(format!("linear:{}", item.symbol)).fetch_one(&db.pool).await.unwrap();
                let first = pass().await;
                assert_eq!(first.long.unwrap(), PageOutcome::Advanced(60));
                assert_eq!(first.short.unwrap(), PageOutcome::Advanced(60));
                let before = saved(block_long).await;
                let available = retained(&bull).min(retained(&bear)) + SCRATCH;
                let pressure = budget.try_reserve_memory(capacity - available).unwrap();
                let Pass { long, short } = pass().await;
                let (blocked, peer) = if block_long { (long, short) } else { (short, long) };
                assert!(matches!(blocked, Err(WorkerError::Source(s)) if s == "fixed triangle memory budget exhausted"));
                assert_eq!(peer.unwrap(), PageOutcome::Advanced(120));
                assert_eq!(saved(block_long).await, before);
                assert_eq!(saved(!block_long).await.1, 120);
                assert!(budget.try_acquire(1, available, 0).is_some());
                drop(pressure);
                let Pass { long, short } = pass().await;
                let (resumed, peer) = if block_long { (long, short) } else { (short, long) };
                assert_eq!(resumed.unwrap(), PageOutcome::Advanced(120));
                assert_eq!(peer.unwrap(), PageOutcome::Advanced(180));
                assert_eq!(saved(block_long).await.1, 120);
                assert_eq!(saved(!block_long).await.1, 180);
                let paused = saved(block_long).await;
                requests.lock().unwrap().clear();
                let Pass { long, short } = startup.pass(&item, 600,
                    (!block_long).then_some(long_input), block_long.then_some(short_input)).await;
                let (disabled, peer) = if block_long { (long, short) } else { (short, long) };
                assert_eq!(disabled.unwrap(), PageOutcome::Disabled);
                assert_eq!(peer.unwrap(), PageOutcome::Advanced(240));
                let peer_bytes = if block_long { retained(&bear) } else { retained(&bull) };
                assert_eq!(*requests.lock().unwrap(), [peer_bytes, SCRATCH, SCRATCH]);
                assert_eq!(saved(block_long).await, paused);
                let active = saved(!block_long).await;
                assert_eq!(active.1, 240);
                requests.lock().unwrap().clear();
                let idle = startup.pass(&item, 600, None, None).await;
                assert_eq!(idle.long.unwrap(), PageOutcome::Disabled);
                assert_eq!(idle.short.unwrap(), PageOutcome::Disabled);
                assert!(requests.lock().unwrap().is_empty());
                assert_eq!(saved(block_long).await, paused);
                assert_eq!(saved(!block_long).await, active);
                let Pass { long, short } = pass().await;
                let (resumed, peer) = if block_long { (long, short) } else { (short, long) };
                assert_eq!(resumed.unwrap(), PageOutcome::Advanced(180));
                assert_eq!(peer.unwrap(), PageOutcome::Advanced(300));
                assert_eq!(saved(block_long).await.1, 180);
                assert_eq!(saved(!block_long).await.1, 300);
                let before = saved(block_long).await;
                let (own, other) = if block_long { (long_input, short_input) } else { (short_input, long_input) };
                let invalid = serde_json::json!({"timeframes":["1m","1m"]});
                for (bad, next) in [
                    (FixedInput { version: "999", ..own }, 360),
                    (FixedInput { algorithm_id: other.algorithm_id, ..own }, 420),
                    (FixedInput { algorithm_id: setups_domain::triangles::TRIANGLES_IDENTITY.algorithm_id, ..own }, 480),
                    (FixedInput { params: &invalid, ..own }, 540),
                ] {
                    requests.lock().unwrap().clear();
                    let (l, s) = if block_long { (bad, other) } else { (other, bad) };
                    let Pass { long, short } = startup.pass(&item, 600, Some(l), Some(s)).await;
                    let (failed, peer) = if block_long { (long, short) } else { (short, long) };
                    if bad.params == &invalid {
                        assert!(matches!(failed, Err(WorkerError::Json(_))));
                    } else {
                        assert!(matches!(failed, Err(WorkerError::Source(s)) if s == "fixed triangle algorithm identity mismatch"));
                    }
                    assert_eq!(*requests.lock().unwrap(), [peer_bytes, SCRATCH, SCRATCH]);
                    assert_eq!(saved(block_long).await, before);
                    assert_eq!(peer.unwrap(), PageOutcome::Advanced(next));
                    assert_eq!(saved(!block_long).await.1, next);
                }
                let Pass { long, short } = pass().await;
                let (resumed, peer) = if block_long { (long, short) } else { (short, long) };
                assert_eq!(resumed.unwrap(), PageOutcome::Advanced(240));
                assert_eq!(saved(block_long).await.1, 240);
                assert_eq!(peer.unwrap(), PageOutcome::Advanced(600));
                let own_key = format!("algorithm:{}", own.algorithm_id);
                let peer_key = format!("algorithm:{}", other.algorithm_id);
                let stored = |input: FixedInput<'_>| serde_json::json!({
                    "enabled":true,"params":input.params,"externalName":"Fixture"
                });
                let configured = || startup.settings_pass(&item, 1200, 0, 60);
                let unchanged = saved(block_long).await;
                setups_db::settings_set(&db.pool, &peer_key, &stored(other)).await.unwrap();
                sqlx::query("delete from settings where key=$1").bind(&own_key).execute(&db.pool).await.unwrap();
                for (value, disabled, next) in [
                    (None, true, 660),
                    (Some(serde_json::json!({"enabled":false,"params":invalid})), true, 720),
                    (Some(serde_json::json!({"externalName":"Fixture"})), true, 780),
                    (Some(serde_json::json!({"enabled":"true","params":own.params})), false, 840),
                    (Some(serde_json::json!({"enabled":true})), false, 900),
                    (Some(serde_json::json!({"enabled":true,"params":invalid})), false, 960),
                ] {
                    if let Some(value) = value {
                        setups_db::settings_set(&db.pool, &own_key, &value).await.unwrap();
                    }
                    requests.lock().unwrap().clear();
                    let Pass { long, short } = configured().await;
                    let (result, peer) = if block_long { (long, short) } else { (short, long) };
                    if disabled { assert_eq!(result.unwrap(), PageOutcome::Disabled); }
                    else { assert!(matches!(result, Err(WorkerError::Source(_) | WorkerError::Json(_)))); }
                    assert_eq!(*requests.lock().unwrap(), [peer_bytes, SCRATCH, SCRATCH]);
                    assert_eq!(saved(block_long).await, unchanged);
                    assert_eq!(peer.unwrap(), PageOutcome::Advanced(next));
                    assert_eq!(saved(!block_long).await.1, next);
                }
                setups_db::settings_set(&db.pool, &own_key, &stored(own)).await.unwrap();
                let peer_before = saved(!block_long).await;
                for change in ["stop", "exclude"] {
                    live_control(&db.pool, &item, change).await;
                    requests.lock().unwrap().clear();
                    let Pass { long, short } = configured().await;
                    assert_eq!(long.unwrap(), PageOutcome::Disabled);
                    assert_eq!(short.unwrap(), PageOutcome::Disabled);
                    assert!(requests.lock().unwrap().is_empty());
                    assert_eq!(saved(block_long).await, unchanged);
                    assert_eq!(saved(!block_long).await, peer_before);
                }
                live_control(&db.pool, &item, "resume").await;
                let Pass { long, short } = configured().await;
                let (resumed, peer) = if block_long { (long, short) } else { (short, long) };
                assert_eq!(resumed.unwrap(), PageOutcome::Advanced(300));
                assert_eq!(peer.unwrap(), PageOutcome::Advanced(1020));
                assert_eq!(saved(block_long).await.1, 300);
                assert_eq!(saved(!block_long).await.1, 1020);
                setups_db::settings_set(&db.pool, "instrument-list:live", &serde_json::json!({"configured":false})).await.unwrap();
                assert!(budget.try_acquire(1, capacity, 0).is_some());
            }
        };
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(15), verify) => result.expect("cold claim race timed out"),
            result = axum::serve(listener, app) => panic!("fixture stopped: {result:?}"),
        }
        db.close().await;
    }

    async fn same_close<const B: bool>() {
        let db = database().await;
        let pool = &db.pool;
        let source = Identity { venue: "fixture".into(), instrument: "linear:ABC".into(), source: "closed".into(),
            snapshot: "v1".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
        let params: DirectionalTrianglesParams<B> = serde_json::from_value(serde_json::json!({
            "signalMode":"retest","timeframes":["5m","1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
            "minHeightAtr":1.0,"minWaveAtr":0.2,"breakoutAtr":0.0,"minCompressionPct":20.0,
            "gapLeftMinutes":0,"gapRightMinutes":0,"touchAtr":0.01
        })).unwrap();
        let mut rows: Vec<_> = (0..70).map(|i| (i*60, minute(i/5, !B))).collect();
        let shift = |v: Fixed| Fixed::from_units(v.units() + (if B {54} else {-54}) * Fixed::SCALE).unwrap();
        for i in 0..15 {
            let mut row = minute(i, !B).unwrap();
            row.high = if i == 14 && !B { Fixed::from_units(110*Fixed::SCALE).unwrap() } else { shift(row.high) };
            row.low = if i == 14 && B { Fixed::from_units(90*Fixed::SCALE).unwrap() } else { shift(row.low) };
            row.close = shift(row.close);
            row.open = Some(row.close);
            rows.push(((70+i)*60, Some(row)));
        }
        let reserve = ComputeBudget::new(1, 0, 1 << 30).fixed_reserve();
        let claim = async || ClaimedTriangles::claim(pool, &source, &params, 0, &reserve).await.unwrap();
        let head = claim().await.commit_page(&source, &rows[..84], &reserve).await.unwrap().unwrap();
        let before = head.run.checkpoint().unwrap();
        let head = match head.commit_page(&source, &rows[84..], &reserve).await {
            Ok(Some(head)) => head,
            Err(error) => {
                assert_eq!(claim().await.run.checkpoint().unwrap(), before);
                assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from live_setups").fetch_one(pool).await.unwrap(), 0);
                panic!("rollback verified at 5040: {error}");
            }
            Ok(None) => panic!("unexpected fence loss"),
        };
        let resumed = claim().await;
        assert_eq!(resumed.next_open_at(), 5100);
        assert_eq!(resumed.run.checkpoint().unwrap(), head.run.checkpoint().unwrap());
        assert!(resumed.commit_page(&source, &rows[84..], &reserve).await.is_err());
        let saved = sqlx::query_scalar::<_,sqlx::types::Json<TriangleSetup>>(
            "select details from live_setups order by id").fetch_all(pool).await.unwrap();
        assert_eq!(saved.len(), 2);
        assert_ne!(saved[0].figure.id, saved[1].figure.id);
        for (setup, frame) in saved.iter().zip(["5m", "1m"]) {
            assert_eq!(setup.figure.timeframe, frame);
            assert_eq!(setup.direction, if B {Long} else {Short});
            assert_eq!((setup.open_time_unix,setup.close_time_unix), (5040,5100));
        }
        db.close().await;
    }

    #[tokio::test]
    #[ignore = "isolated PG16 and loopback candle fixture"]
    async fn fixed_triangles_pg_history() {
        use axum::{Json, Router, extract::Query, routing::get};
        use std::{collections::HashMap, sync::{Arc, Mutex}};
        let db = database().await;
        let item = CatalogInstrument { id: 42, exchange: "fixture".into(), category: "linear".into(),
            symbol: "ABC".into(), status: "active".into() };
        let rows: Vec<_> = (0..3600).map(|i| (i*60, match i {
            800..2800 => None,
            _ => minute(i%20, i >= 2800),
        })).collect();
        let reads = Arc::new(Mutex::new(Vec::new()));
        let (received, available) = tokio::sync::watch::channel(false);
        let appended = available.clone();
        let (fault, guard_fault) = tokio::sync::watch::channel("valid");
        let captures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = captures.clone();
        let requests = reads.clone();
        let data = Arc::new(rows.clone());
        let app = Router::new().route("/v1/candles", get(move |Query(q): Query<HashMap<String,i64>>| {
            let data = data.clone();
            let requests = requests.clone();
            let late_received = *available.borrow();
            async move {
                let (from,to) = (q["fromUnix"], q["toUnix"]);
                assert_eq!(q["instrumentId"], 42);
                assert_eq!(q["limit"]*60, (to-from).min(60000));
                assert!(q["limit"] <= 1000 && !q.contains_key("afterUnix"));
                let n = { let mut log = requests.lock().unwrap(); log.push((from,to)); log.len() };
                let mut candles = Vec::new();
                for &(at, row) in &data[(from/60) as usize..(to/60) as usize] {
                    if at == 660 && !late_received { continue; }
                    let Some(c) = row else { continue };
                    candles.push(serde_json::json!({"instrumentId":42,"source":"fixture","openTimeUnix":at,
                        "open":c.open.unwrap().to_string(),"high":c.high.to_string(),"low":c.low.to_string(),
                        "close":c.close.to_string(),"volume":c.volume.to_string(),"quoteTurnover":"0"}));
                }
                let mut cursor = None;
                if candles.len() > q["limit"] as usize {
                    candles.truncate(q["limit"] as usize);
                    cursor = candles.last().unwrap()["openTimeUnix"].as_i64();
                }
                match n {
                    1 => candles[0]["instrumentId"] = 43.into(),
                    2 => candles[0]["high"] = "1".into(),
                    3 => candles[0]["volume"] = "invalid".into(),
                    4 => candles[0]["openTimeUnix"] = to.into(),
                    5 => { candles.truncate(4); cursor = Some(180); }
                    _ => {}
                }
                Json(serde_json::json!({"candles":candles,"nextCursorUnix":cursor}))
            }
        })).route("/v1/candles/tail-batch", axum::routing::post(move |Json(body): Json<serde_json::Value>| {
            let revision = if *appended.borrow() { 2 } else { 1 };
            let failure = *guard_fault.borrow();
            if body["readGuards"][0]["previous"].is_null() {
                observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            async move {
                let guard = &body["readGuards"][0];
                assert_eq!(guard["instrumentId"], 42);
                assert_eq!(guard["fromUnix"], 0);
                let prev = if guard["previous"].is_null() { revision } else {
                    assert_eq!(guard["previous"]["epoch"], "fixture");
                    guard["previous"]["revision"].as_str().unwrap().parse::<i32>().unwrap()
                };
                let end = guard["toUnix"].as_i64().unwrap();
                let status = match failure {
                    "unknown" => "unknown",
                    "during" if end > 660 => "invalid",
                    "repair" if end > 0 && prev < 3 => "invalid",
                    _ if prev < revision && end > 660 => "invalid",
                    _ => "valid",
                };
                let current = if failure == "repair" { 3 } else { revision };
                Json(serde_json::json!({"checkedAt":"fixture","instruments":[{
                    "instrumentId":42,"status":"known","earliestStoredOpenTimeUnix":0,"latestStoredOpenTimeUnix":215820,
                    "candles":[],"missingRanges":[{"fromUnix":body["fromUnix"],"toUnix":body["toUnix"]}],
                    "readGuard":{"status":status,"token":{"epoch":"fixture","revision":current.to_string()}}
                }]}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let market = MarketDataClient::new(format!("http://{}", listener.local_addr().unwrap()), "fixture");
        let verify = async {
            let params = serde_json::json!({"signalMode":"recognition","timeframes":["1m"],
                "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
                "breakoutAtr":0.0,"minCompressionPct":20.0});
            let bull: DirectionalTrianglesParams<true> = serde_json::from_value(params.clone()).unwrap();
            let bear: DirectionalTrianglesParams<false> = serde_json::from_value(params).unwrap();
            let reserve = ComputeBudget::new(1, 0, 1 << 30).fixed_reserve();
            let startup = Startup::new(&db.pool, &market, reserve.clone());
            let start_long = || startup.cold_start(&item, &bull, 0, 216000);
            let start_short = || startup.cold_start(&item, &bear, 0, 216000);
            drop(start_long().await.unwrap().unwrap());
            drop(start_short().await.unwrap().unwrap());
            fault.send("unknown").unwrap();
            assert!(start_long().await.is_err());
            assert!(start_short().await.is_err());
            fault.send("valid").unwrap();
            let mut long = start_long().await.unwrap().unwrap();
            assert_eq!(long.source.snapshot, "ft:42:fixture:1");
            assert_eq!(long.next_open_at().await.unwrap(), 0);
            assert!(Controller::cold_start(&db.pool, &market, &item, &bull, 60, 216000, &reserve).await.is_err());
            let wrong = CatalogInstrument { symbol: "DEF".into(), ..item.clone() };
            assert!(long.advance_history(&market, &wrong, 719).await.is_err());
            let wrong_id = CatalogInstrument { id:43, ..item.clone() };
            assert!(Controller::cold_start(&db.pool, &market, &wrong_id, &bull, 0, 216000, &reserve).await.is_err());
            assert!(long.advance_history(&market, &wrong_id, 719).await.is_err());
            assert_eq!(long.advance_history(&market, &item, 59).await.unwrap(), Some(0));
            assert!(reads.lock().unwrap().is_empty());
            for _ in 0..4 {
                assert!(long.advance_history(&market, &item, 719).await.is_err());
                assert_eq!(long.next_open_at().await.unwrap(), 0);
            }
            assert_eq!(long.advance_history(&market, &item, 719).await.unwrap(), Some(240));
            assert_eq!(long.advance_history(&market, &item, 719).await.unwrap(), Some(660));
            let count = async || sqlx::query_scalar::<_,i64>("select count(*) from live_setups").fetch_one(&db.pool).await.unwrap();
            assert_eq!(count().await, 0);
            assert_eq!(long.advance_history(&market, &item, 720).await.unwrap(), Some(660));
            let mut short = start_short().await.unwrap().unwrap();
            assert_eq!(short.advance_history(&market, &item, 720).await.unwrap(), Some(660));
            drop(short);
            received.send(true).unwrap();
            let before = long.head.as_ref().unwrap().run.checkpoint().unwrap();
            for case in ["unknown", "during"] {
                fault.send(case).unwrap();
                assert!(long.advance_history(&market, &item, 720).await.is_err());
                assert_eq!(count().await, 0);
                fault.send("valid").unwrap();
                long = start_long().await.unwrap().unwrap();
                assert_eq!(long.head.as_ref().unwrap().run.checkpoint().unwrap(), before);
            }
            fault.send("valid").unwrap();
            assert_eq!(long.advance_history(&market, &item, 720).await.unwrap(), Some(720));
            assert_eq!(count().await, 1);
            assert_eq!(&reads.lock().unwrap()[4..], &[(0,660),(240,660),(660,720),(0,720),(660,720),(660,720)]);
            long = start_long().await.unwrap().unwrap();
            assert_eq!(long.head.as_ref().unwrap().run.source.snapshot, "ft:42:fixture:1/2");
            async fn finish<const B: bool>(lane: &mut Controller<B>, market: &MarketDataClient, item: &CatalogInstrument,
                reads: &Mutex<Vec<(i64,i64)>>) {
                let mut at = lane.next_open_at().await.unwrap();
                let mut empty_page = false;
                while at < 215880 {
                    let next = lane.advance_history(market, item, 216000).await.unwrap().unwrap();
                    assert_eq!(reads.lock().unwrap().last(), Some(&(at, 216000)));
                    empty_page |= at >= 48000 && at+60000 <= 168000;
                    assert!(next > at && next <= 215880);
                    at = next;
                }
                assert!(empty_page);
                assert_eq!(lane.advance_history(market, item, 216000).await.unwrap(), Some(215880));
            }
            finish(&mut long, &market, &item, &reads).await;
            let mut short = start_short().await.unwrap().unwrap();
            assert_eq!(short.next_open_at().await.unwrap(), 660);
            assert_eq!(short.advance_history(&market, &item, 720).await.unwrap(), Some(720));
            short = start_short().await.unwrap().unwrap();
            assert_eq!(short.head.as_ref().unwrap().run.source.snapshot, "ft:42:fixture:1/2");
            finish(&mut short, &market, &item, &reads).await;
            fault.send("repair").unwrap();
            let fresh = Identity { snapshot: "ft:42:fixture:3".into(), ..long.source.clone() };
            assert!(Controller::start(&db.pool, &fresh, &bull, 0, &reserve).await.is_err());
            let n = reads.lock().unwrap().len();
            for _ in 0..2 {
                assert!(long.advance_history(&market, &item, 216060).await.is_err());
                assert!(start_long().await.is_err());
                assert!(start_short().await.is_err());
                assert_eq!(long.next_open_at().await.unwrap(), 215880);
            }
            fault.send("valid").unwrap();
            let saved = async || sqlx::query_as::<_, (i64,i64,Vec<u8>)>(
                "select generation,next_open,checkpoint from triangle_fixed_checkpoints where algorithm_id='triangles_bullish'")
                .fetch_one(&db.pool).await.unwrap();
            let (generation, next, mut bytes) = saved().await;
            assert_eq!(generation, long.head.as_ref().unwrap().generation);
            *bytes.last_mut().unwrap() ^= 1;
            sqlx::query("update triangle_fixed_checkpoints set checkpoint=$1 where algorithm_id='triangles_bullish'")
                .bind(&bytes).execute(&db.pool).await.unwrap();
            assert!(start_long().await.is_err());
            assert_eq!(saved().await, (generation, next, bytes));
            assert_eq!(captures.load(std::sync::atomic::Ordering::SeqCst), 2);
            assert_eq!(reads.lock().unwrap().len(), n);
            eprintln!("history windows: {:?}", reads.lock().unwrap());
            for (mut detector, id) in [(TriangleDetector::new_directional(bull, 0).unwrap(), "triangles_bullish"),
                (TriangleDetector::new_directional(bear, 0).unwrap(), "triangles_bearish")] {
                let expected: Vec<_> = rows.iter().flat_map(|&(at,row)| detector.step(at,row).unwrap()).collect();
                assert_eq!(expected.len(), 40);
                let saved = sqlx::query_scalar::<_,sqlx::types::Json<TriangleSetup>>(
                    "select details from live_setups where algorithm_id=$1 order by open_time")
                    .bind(id).fetch_all(&db.pool).await.unwrap();
                assert_eq!(saved.into_iter().map(|s| s.0).collect::<Vec<_>>(), expected);
            }
        };
        tokio::select! {
            _ = verify => (),
            result = axum::serve(listener, app) => panic!("fixture stopped: {result:?}"),
        }
        db.close().await;
    }

    #[tokio::test]
    #[ignore = "isolated PG16"]
    async fn fixed_triangles_pg_versions() {
        async fn check<const B: bool>(pool: &PgPool) {
            let source = Identity { venue: "fixture".into(), instrument: "linear:ABC".into(), source: "closed".into(),
                snapshot: "same".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
            let id = DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id;
            let reserve = ComputeBudget::new(1, 0, 1 << 30).fixed_reserve();
            let scratch = memory(&reserve, SCRATCH).unwrap();
            let mut value = serde_json::json!({"timeframes":["1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                "minHeightAtr":1,"minWaveAtr":0.2,"breakoutAtr":0,"minCompressionPct":20});
            let old = VersionedTrianglesParams::<B>::decode(id,"1",value.clone()).unwrap();
            value.as_object_mut().unwrap().extend(serde_json::json!({"multiScale":true,"useWicks":true,
                "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0}).as_object().unwrap().clone());
            let new = VersionedTrianglesParams::<B>::decode(id,"2",value).unwrap();
            let rows: Vec<_> = (0..13).map(|i| (i*60,minute(i,!B))).collect();
            for (p,floor,end) in [(&old,0,13),(&new,660,12)] {
                let head = ClaimedTriangles::claim_inner(pool,&source,p,floor,false,&scratch,None).await.unwrap();
                let head = head.commit_page(&source,&rows[..end],&reserve).await.unwrap().unwrap();
                assert_eq!(head.next_open_at(),end as i64 * 60);
                assert_eq!(checkpoint_identity(&head.run.checkpoint().unwrap()).unwrap(),source);
            }
            for (p,floor,next) in [(&old,0,780),(&new,660,720)] {
                assert!(ClaimedTriangles::claim_inner(pool,&source,p,floor+60,false,&scratch,None).await.is_err());
                let head = ClaimedTriangles::claim_inner(pool,&source,p,floor,false,&scratch,None).await.unwrap();
                assert_eq!((head.next_open_at(),head.run.emit_from,head.generation),(next,floor,2));
            }
            let saved: Vec<(String,bool)> = sqlx::query_as("select algorithm_version,details ? 'quality' from live_setups where algorithm_id=$1 order by algorithm_version")
                .bind(id).fetch_all(pool).await.unwrap();
            assert_eq!(saved,[("1".into(),false),("2".into(),true)]);
        }
        let db = database().await;
        check::<true>(&db.pool).await;
        check::<false>(&db.pool).await;
        db.close().await;
    }

    #[tokio::test]
    #[ignore = "isolated PG16"]
    async fn fixed_triangles_pg_controller() {
        let db = database().await;
        let pool = &db.pool;
        let source = Identity { venue: "fixture".into(), instrument: "linear:ABC".into(), source: "closed".into(),
            snapshot: "v1".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
        let params = serde_json::json!({"signalMode":"recognition","timeframes":["1m"],
            "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
            "breakoutAtr":0.0,"minCompressionPct":20.0});
        let bull: DirectionalTrianglesParams<true> = serde_json::from_value(params.clone()).unwrap();
        let bear: DirectionalTrianglesParams<false> = serde_json::from_value(params).unwrap();
        let rows: Vec<_> = (0..1600).map(|i| (i*60, minute(i%20, i >= 800))).collect();
        let reserve = ComputeBudget::new(1, 0, 1 << 30).fixed_reserve();
        let mut long = Controller::start(pool, &source, &bull, 0, &reserve).await.unwrap();
        let mut short = Controller::start(pool, &source, &bear, 0, &reserve).await.unwrap();
        let wrong = Identity { snapshot: "other".into(), ..source.clone() };
        assert!(long.advance(&wrong, &rows).await.is_err());
        let mut replacement = Controller::start(pool, &source, &bull, 0, &reserve).await.unwrap();
        assert_eq!(replacement.advance(&source, &rows[..10]).await.unwrap(), Some(600));
        assert_eq!(long.advance(&source, &rows[..12]).await.unwrap(), None);
        assert!(long.head.is_none());
        assert_eq!(long.next_open_at().await.unwrap(), 600);
        let generation = long.head.as_ref().unwrap().generation;
        assert_eq!(generation, 3);
        sqlx::query("alter table live_setups add constraint controller_fail check(open_time <> to_timestamp(660))")
            .execute(pool).await.unwrap();
        let failure = long.advance(&source, &rows[10..12]).await.unwrap_err();
        assert!(failure.to_string().contains("controller_fail"), "{failure}");
        assert!(long.head.is_none());
        sqlx::query("alter table live_setups drop constraint controller_fail").execute(pool).await.unwrap();
        assert_eq!(long.next_open_at().await.unwrap(), 600);
        assert_eq!(long.head.as_ref().unwrap().generation, generation+1);
        assert_eq!(short.next_open_at().await.unwrap(), 0);
        async fn drain<const B: bool>(lane: &mut Controller<B>, source: &Identity, rows: &[(i64, Option<TriangleMinute>)]) {
            let mut cursor = lane.next_open_at().await.unwrap();
            let mut pages = 0;
            while cursor < rows.len() as i64 * 60 {
                let next = lane.advance(source, &rows[(cursor/60) as usize..]).await.unwrap().unwrap();
                assert!(next > cursor && next - cursor <= super::super::PAGE_BARS as i64 * 60);
                let count = sqlx::query_scalar::<_, i64>("select count(*) from live_setups where algorithm_id=$1
                    and open_time>=to_timestamp($2) and open_time<to_timestamp($3)")
                    .bind(DirectionalTrianglesParams::<B>::IDENTITY.algorithm_id).bind(cursor as f64).bind(next as f64)
                    .fetch_one(&lane.pool).await.unwrap();
                assert!(count <= super::super::MAX_SETUP_COMMITS as i64);
                eprintln!("bull={B} cursor={cursor}->{next} setups={count}");
                pages += 1;
                cursor = next;
            }
            assert!(pages >= 2);
        }
        drain(&mut long, &source, &rows).await;
        assert_eq!(short.next_open_at().await.unwrap(), 0);
        drain(&mut short, &source, &rows).await;
        assert_eq!(short.head.as_ref().unwrap().generation, 1);
        for (mut detector, id) in [(TriangleDetector::new_directional(bull.clone(), 0).unwrap(), "triangles_bullish"),
            (TriangleDetector::new_directional(bear.clone(), 0).unwrap(), "triangles_bearish")] {
            let expected: Vec<_> = rows.iter().flat_map(|&(at,row)| detector.step(at,row).unwrap()).collect();
            assert_eq!(expected.len(), 40);
            let saved = sqlx::query_scalar::<_,sqlx::types::Json<TriangleSetup>>(
                "select details from live_setups where algorithm_id=$1 order by open_time")
                .bind(id).fetch_all(pool).await.unwrap();
            assert_eq!(saved.into_iter().map(|s| s.0).collect::<Vec<_>>(), expected);
        }
        let mut restarted = Controller::start(pool, &source, &bull, 0, &reserve).await.unwrap();
        assert_eq!(restarted.next_open_at().await.unwrap(), 96000);
        assert!(restarted.advance(&source, &rows).await.is_err());
        db.close().await;
    }

    #[tokio::test]
    #[ignore = "isolated PG16"]
    async fn fixed_triangles_pg_same_close_long() { same_close::<true>().await; }

    #[tokio::test]
    #[ignore = "isolated PG16"]
    async fn fixed_triangles_pg_same_close_short() { same_close::<false>().await; }

    #[tokio::test]
    #[ignore = "requires fresh triangle_fixed_checkpoint_test on isolated PG16 Unix socket"]
    async fn fixed_triangles_pg_fenced_resume() {
        let db = database().await;
        let pool = db.pool.clone();
        let source = Identity { venue: "fixture".into(), instrument: "linear:ABC".into(), source: "closed".into(),
            snapshot: "v1".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
        let other = Identity { instrument: "linear:DEF".into(), ..source.clone() };
        let params = serde_json::json!({"signalMode":"recognition","timeframes":["2m","1m"],
            "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
            "breakoutAtr":0.0,"minCompressionPct":20.0});
        let bull: DirectionalTrianglesParams<true> = serde_json::from_value(params.clone()).unwrap();
        let bear: DirectionalTrianglesParams<false> = serde_json::from_value(params).unwrap();
        let rows: Vec<_> = (0..80).map(|i| (i*60, minute(i%20, i/20%2 == 1))).collect();
        let reserve = ComputeBudget::new(1, 0, 1 << 30).fixed_reserve();
        let claim = || ClaimedTriangles::claim(&pool, &source, &bull, 660, &reserve);
        let old = claim().await.unwrap();
        let short = ClaimedTriangles::claim(&pool, &source, &bear, 660, &reserve).await.unwrap();
        let second = ClaimedTriangles::claim(&pool, &other, &bull, 660, &reserve).await.unwrap();
        assert!(second.commit_page(&source, &rows[..12], &reserve).await.is_err());
        let second = ClaimedTriangles::claim(&pool, &other, &bull, 660, &reserve).await.unwrap();
        let old = old.commit_page(&source, &rows[..10], &reserve).await.unwrap().unwrap();
        let long = claim().await.unwrap();
        assert_eq!(long.next_open_at(), 600);
        assert_eq!(long.run.checkpoint().unwrap(), old.run.checkpoint().unwrap());
        assert!(ClaimedTriangles::claim(&pool, &source, &bull, 0, &reserve).await.is_err());
        assert!(old.commit_page(&source, &rows[10..15], &reserve).await.unwrap().is_none());
        let mut tx = pool.begin().await.unwrap();
        assert!(!long.save(&mut tx, 600).await.unwrap()); // equal cursor
        // Simulate a delayed earlier snapshot of the current generation.
        let earlier = ClaimedTriangles { generation: long.generation,
            pool: pool.clone(), params: long.params.clone(), frames: long.frames,
            run: FixedTriangles::new(&source, bull.clone(), 660).unwrap() };
        assert!(!earlier.save(&mut tx, 600).await.unwrap());
        tx.rollback().await.unwrap();
        let before = long.run.checkpoint().unwrap();
        // Fail the second LONG insert after the CAS and first real setup insert.
        sqlx::query("alter table live_setups add constraint fail_second check(open_time <> to_timestamp(3060))")
            .execute(&pool).await.unwrap();
        let failure = long.commit_page(&source, &rows[10..52], &reserve).await.err().unwrap();
        assert!(failure.to_string().contains("fail_second"), "{failure}");
        assert_eq!(sqlx::query_scalar::<_, i64>("select count(*) from live_setups").fetch_one(&pool).await.unwrap(), 0);
        sqlx::query("alter table live_setups drop constraint fail_second").execute(&pool).await.unwrap();
        let long = claim().await.unwrap();
        assert_eq!(long.run.checkpoint().unwrap(), before);
        let long = long.commit_page(&source, &rows[10..52], &reserve).await.unwrap().unwrap();
        let short = short.commit_page(&source, &rows[..72], &reserve).await.unwrap().unwrap();
        let second = second.commit_page(&other, &rows[..12], &reserve).await.unwrap().unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(!long.save(&mut tx, 0).await.unwrap());
        tx.rollback().await.unwrap();
        drop((long, short, second));
        let long = claim().await.unwrap();
        let short = ClaimedTriangles::claim(&pool, &source, &bear, 660, &reserve).await.unwrap();
        let second = ClaimedTriangles::claim(&pool, &other, &bull, 660, &reserve).await.unwrap();
        assert_eq!((long.next_open_at(), short.next_open_at(), second.next_open_at()), (3120,4320,720));
        assert!(long.commit_page(&source, &rows[10..52], &reserve).await.is_err());
        let long = claim().await.unwrap();
        assert!(long.commit_page(&source, &rows[52..], &reserve).await.unwrap().is_some());
        assert!(short.commit_page(&source, &rows[72..], &reserve).await.unwrap().is_some());
        let saved = sqlx::query_as::<_, (String,String,serde_json::Value,i64,i64,String,sqlx::types::Json<TriangleSetup>)>(
            "select symbol,algorithm_id,params,extract(epoch from open_time)::bigint,
             extract(epoch from close_time)::bigint,close_price,details from live_setups
             where exchange_code='fixture' and category='linear' and algorithm_version='1'
             and adaptive_slot_id is null order by symbol,open_time")
            .fetch_all(&pool).await.unwrap();
        let mut reference = [TriangleDetector::new_directional(bull.clone(), 0).unwrap(),
            TriangleDetector::new_directional(bear.clone(), 0).unwrap()];
        let mut expected = Vec::new();
        for &(at,row) in &rows {
            for detector in &mut reference { expected.extend(detector.step(at,row).unwrap()); }
        }
        assert_eq!(expected.len(), 4);
        expected.push(expected[0].clone());
        assert_eq!(saved.len(), expected.len());
        for (i, ((symbol,id,params,open,close,price,details), signal)) in saved.into_iter().zip(expected).enumerate() {
            assert_eq!(symbol, if i == 4 { "DEF" } else { "ABC" });
            let (algorithm, config) = if signal.direction == Long {
                ("triangles_bullish", serde_json::json!(bull))
            } else { ("triangles_bearish", serde_json::json!(bear)) };
            assert_eq!(id, algorithm);
            assert_eq!(params, config);
            assert_eq!((open,close,price), (signal.open_time_unix,signal.close_time_unix,signal.close_price.to_string()));
            assert_eq!(details.0, signal);
        }
        db.close().await;
    }
}
