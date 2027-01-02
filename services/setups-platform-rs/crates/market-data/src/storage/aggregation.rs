pub mod capacity;

use sqlx::{Error, Postgres, Transaction};

use super::targets::FRAMES;
use crate::history_dispatch::Dispatcher;
use sha2::{Digest, Sha256};

#[derive(Clone, Copy)]
pub struct Limits {
    pub jobs: i64,
    pub live_reserve: i64,
    pub minutes: i64,
    pub bytes: i64,
    pub raw_reserve: i64,
    pub targets: i64,
    pub page_size: i64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            jobs: 100,
            live_reserve: 0,
            minutes: 5_270_400,
            bytes: 100 << 30,
            raw_reserve: 5 << 30,
            targets: 4096,
            page_size: 1000,
        }
    }
}

pub enum LiveLane {
    Fresh,
    Catchup { history_allowed: bool },
}

pub async fn claim_live(
    db: &mut PgConnection,
    lane: LiveLane,
    lease_ms: i32,
    page_size: i64,
    now: i64,
) -> Result<Option<sqlx::postgres::PgRow>, Error> {
    if matches!(
        lane,
        LiveLane::Catchup {
            history_allowed: false
        }
    ) {
        return Ok(None);
    }
    if !(1..=300_000).contains(&lease_ms)
        || !(1..=5000).contains(&page_size)
        || !(0..=8_640_000_000_000).contains(&now)
    {
        return Err(Error::InvalidArgument(
            "invalid live claim limits or clock".into(),
        ));
    }
    const FULL: &str = include_str!("claim_live.sql");
    // Keep bootstrap jobs from filling all fresh candidate slots.
    static PREFIX: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        FULL.replace(
            "/* fresh_prefix */",
            "AND j.id IN (SELECT id FROM aggregation_jobs WHERE kind='live' AND status IN ('queued','running')
                AND coalesce(checkpoint#>>'{live,phase}','fresh')='fresh' ORDER BY updated_at,id LIMIT 16)",
        )
    });
    let fresh = matches!(lane, LiveLane::Fresh);
    let claim = |sql: &'static str| {
        sqlx::query(sql)
            .bind(fresh)
            .bind((page_size * 60).max(120))
            .bind(now - now % 60)
            .bind(now)
            .bind(lease_ms)
    };
    // A locked or ineligible prefix must not hide work later in the queue.
    if fresh && let Some(row) = claim(&PREFIX).fetch_optional(&mut *db).await? {
        return Ok(Some(row));
    }
    claim(FULL).fetch_optional(db).await
}

/// The scheduler supplies the disk/fresh-data budget and history owner availability.
pub async fn claim_history(
    db: &mut sqlx::PgConnection,
    allowed: bool,
    lease_ms: i32,
) -> Result<Option<sqlx::postgres::PgRow>, Error> {
    claim_batch(db, allowed, lease_ms, "history", None).await
}

const WINDOW_PREFIX: &str = "live-warmup:window:";

pub async fn claim_window(
    db: &mut PgConnection,
    allowed: bool,
    lease_ms: i32,
) -> Result<Option<sqlx::postgres::PgRow>, Error> {
    claim_batch(db, allowed, lease_ms, "history", Some(WINDOW_PREFIX)).await
}

pub async fn claim_repair(
    db: &mut PgConnection,
    allowed: bool,
    lease_ms: i32,
) -> Result<Option<sqlx::postgres::PgRow>, Error> {
    claim_batch(db, allowed, lease_ms, "repair", None).await
}

async fn claim_batch(
    db: &mut PgConnection,
    allowed: bool,
    lease_ms: i32,
    kind: &str,
    prefix: Option<&str>,
) -> Result<Option<sqlx::postgres::PgRow>, Error> {
    if !allowed {
        return Ok(None);
    }
    if !(1..=300_000).contains(&lease_ms) {
        return Err(Error::InvalidArgument("invalid aggregation lease".into()));
    }
    sqlx::query("WITH candidate AS (
        SELECT id FROM aggregation_jobs WHERE kind=$2 AND
          ($3::text IS NULL OR starts_with(idempotency_key,$3)) AND
          ((status='queued' AND not_before<=now()) OR (status='running' AND lease_until<now()))
        ORDER BY updated_at,id FOR UPDATE SKIP LOCKED LIMIT 1
    ) UPDATE aggregation_jobs j SET status='running',lease_token=gen_random_uuid(),error=NULL,
        lease_until=now()+$1::int*interval '1 millisecond',updated_at=now()
        FROM candidate c WHERE j.id=c.id RETURNING j.id::text,j.kind,lease_token::text,instrument_id,timeframes,
        from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,checkpoint,source_epoch::text,source_generation,idempotency_key")
        .bind(lease_ms).bind(kind).bind(prefix).fetch_optional(db).await
}

use sqlx::{Connection, PgConnection, Row};

#[derive(Debug)]
pub enum PageError {
    Invalid(crate::aggregation::Invalid),
    OwnershipLost,
    SourceChanged,
    EpochChanged,
    Database(Error),
}
impl From<Error> for PageError {
    fn from(e: Error) -> Self {
        Self::Database(e)
    }
}

pub struct HistoryFence {
    repaired: Option<serde_json::Value>,
    kind: &'static str,
    id: String,
    token: String,
    instrument: i32,
    epoch: String,
    generation: i64,
}

pub struct HistoryPage {
    pub fence: HistoryFence,
    pub through: i64,
    pub minutes: Vec<(super::Observation, bool)>, // real candle and overlapping no_trade marker
}

pub struct LivePage {
    pub source: HistoryPage,
    pub available_end: i64,
    pub goal_end: i64,
}

pub async fn read_live_page(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    now: i64,
    limit: i64,
) -> Result<LivePage, PageError> {
    let cursor: i64 = job.try_get("cursor_unix")?;
    let cp: serde_json::Value = job.try_get("checkpoint")?;
    if !super::targets::valid_live(&cp)
        || !(1..=5000).contains(&limit)
        || !(0..=8_640_000_000_000).contains(&now)
    {
        return Err(Error::Protocol("invalid live page".into()).into());
    }
    let latest=sqlx::query_scalar::<_,Option<i64>>("SELECT extract(epoch FROM latest_open_time)::bigint+60 FROM instrument_watermarks WHERE instrument_id=$1")
        .bind(job.try_get::<i32,_>("instrument_id")?).fetch_optional(&mut *db).await?.flatten().unwrap_or(cursor);
    let available_end = cursor.max(latest.min(now - now % 60));
    let goal_end = if cp.get("live").is_some() && cp["live"]["phase"] != "fresh" {
        available_end.min(
            cp["live"]["goalUnix"]
                .as_i64()
                .ok_or_else(|| Error::Protocol("missing live goal".into()))?,
        )
    } else {
        available_end
    };
    let frames: Vec<String> = job.try_get("timeframes")?;
    let from: i64 = job.try_get("from_unix")?;
    let calendar = crate::aggregation::HistoryCalendar::plan_live(
        &frames,
        from,
        cursor,
        goal_end,
        limit as usize,
        &cp,
    )
    .map_err(PageError::Invalid)?;
    let source = read_page(db, job, calendar.end, limit, "live").await?;
    Ok(LivePage {
        source,
        available_end,
        goal_end,
    })
}

/// The caller caps calendar_end by the output bucket budget and closed-minute cutoff.
pub async fn read_history_page(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    calendar_end: i64,
    limit: i64,
) -> Result<HistoryPage, PageError> {
    read_page(db, job, calendar_end, limit, "history").await
}

pub async fn read_repair_page(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    calendar_end: i64,
    limit: i64,
) -> Result<HistoryPage, PageError> {
    read_page(db, job, calendar_end, limit, "repair").await
}

async fn read_page(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    calendar_end: i64,
    limit: i64,
    kind: &'static str,
) -> Result<HistoryPage, PageError> {
    let cursor: i64 = job.try_get("cursor_unix")?;
    let id: i32 = job.try_get("instrument_id")?;
    if !(1..=5000).contains(&limit)
        || calendar_end < cursor
        || calendar_end % 60 != 0
        || (kind != "live" && calendar_end > job.try_get::<i64, _>("effective_to_unix")?)
    {
        return Err(Error::InvalidArgument("invalid history page".into()).into());
    }
    // At most one candle per instrument per aligned minute.
    let mut end = calendar_end;
    if calendar_end.abs_diff(cursor) > (limit * 60) as u64 {
        let probe = sqlx::query_scalar::<_, i64>(
            "SELECT extract(epoch FROM open_time)::bigint FROM candles
            WHERE instrument_id=$1 AND open_time>=to_timestamp($2) AND open_time<to_timestamp($3)
            ORDER BY open_time OFFSET $4 LIMIT 2",
        )
        .bind(id)
        .bind(cursor as f64)
        .bind(calendar_end as f64)
        .bind(limit - 1)
        .fetch_all(&mut *db)
        .await?;
        if probe.len() == 2 {
            end = probe[0] + 60;
        }
    }
    let fence = HistoryFence::register_kind(db, job, end, kind).await?;
    // Recheck overflow: a late insert may have committed between the probe and registration.
    let rows=sqlx::query("WITH marks AS MATERIALIZED (
        SELECT from_ts,to_ts FROM gap_verifications WHERE instrument_id=$1 AND kind='no_trade'
        AND from_ts<to_timestamp($3) AND to_ts>=to_timestamp($2))
        SELECT open_time,open::text,high::text,low::text,close::text,volume::text,quote_turnover::text,
        EXISTS(SELECT FROM marks WHERE open_time BETWEEN from_ts AND to_ts) AS marked
        FROM candles WHERE instrument_id=$1 AND open_time>=to_timestamp($2) AND open_time<to_timestamp($3)
        ORDER BY open_time LIMIT $4").bind(id).bind(cursor as f64).bind(end as f64).bind(limit+1).fetch_all(db).await?;
    let overflow = rows.len() > limit as usize;
    let mut minutes = Vec::with_capacity(rows.len());
    let mut through = end;
    for r in rows.into_iter().take(limit as usize) {
        let candle = super::Observation {
            instrument_id: id,
            open_time: r.try_get(0)?,
            open: r.try_get(1)?,
            high: r.try_get(2)?,
            low: r.try_get(3)?,
            close: r.try_get(4)?,
            volume: r.try_get(5)?,
            quote_turnover: r.try_get(6)?,
        };
        if overflow {
            through = candle.open_time.timestamp() + 60;
        }
        minutes.push((candle, r.try_get("marked")?));
    }
    Ok(HistoryPage {
        fence,
        through,
        minutes,
    })
}

pub struct RepairPlan {
    pub instrument: i32,
    pub generation: i64,
    pub dirty_from: i64,
    pub from: i64,
    pub to: i64,
    /// Empty when the inspected prefix is unowned or already current.
    pub frames: Vec<String>,
}

impl RepairPlan {
    pub async fn enqueue(&self, db: &mut PgConnection, limits: Limits) -> Result<bool, Error> {
        let mut tx = db.begin().await?;
        let (mut lo, mut hi) = (self.from, self.to);
        let repair = !self.frames.is_empty();
        if repair {
            for tf in &self.frames {
                let bounds = |t| {
                    crate::aggregation::Accumulator::bounds(tf, t)
                        .map_err(|_| Error::Protocol("invalid repair bounds".into()))
                };
                lo = lo.min(bounds(self.from)?.0);
                hi = hi.max(bounds(self.to - 60)?.1);
            }
            sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
                .execute(&mut *tx)
                .await?;
            if !super::targets::has_capacity(&mut tx, limits, (hi - lo) / 60, None).await? {
                // The worker may pause before its next query would flush a deferred rollback.
                tx.rollback().await?;
                return Ok(false);
            }
        }
        sqlx::query("SELECT pg_advisory_xact_lock(716243922,$1)")
            .bind(self.instrument)
            .execute(&mut *tx)
            .await?;
        let current=sqlx::query("SELECT FROM aggregation_dirty WHERE instrument_id=$1 AND generation=$2 AND spans @> int8range($3,$4)
            AND NOT EXISTS(SELECT FROM aggregation_jobs WHERE instrument_id=$1 AND kind='repair' AND status IN ('queued','running')) FOR UPDATE")
            .bind(self.instrument).bind(self.generation).bind(self.dirty_from).bind(self.to).fetch_optional(&mut *tx).await?;
        if current.is_none() {
            tx.rollback().await?;
            return Ok(false);
        }
        if repair {
            let id=sqlx::query_scalar::<_,String>("INSERT INTO aggregation_jobs(id,instrument_id,kind,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,checkpoint,source_epoch)
                VALUES(gen_random_uuid(),$1,'repair','repair-v1',$2,$3,$4,$5,$6,$5,$7,(SELECT epoch FROM candle_source_identity WHERE id=1)) RETURNING id::text")
                .bind(self.instrument).bind(&self.frames).bind(self.from).bind(self.to).bind(lo).bind(hi)
                .bind(serde_json::json!({"version":1,"accumulators":{},"ackFrom":self.from,"ackTo":self.to})).fetch_one(&mut *tx).await?;
            sqlx::query("WITH fence AS (INSERT INTO aggregation_fences(job_id,instrument_id,from_unix,to_unix) VALUES($1::text::uuid,$2,$3,$4) RETURNING job_id,generation)
                UPDATE aggregation_jobs SET source_generation=f.generation FROM fence f WHERE id=f.job_id")
                .bind(id).bind(self.instrument).bind(self.from).bind(self.to).execute(&mut *tx).await?;
        }
        // Leave the repair interval dirty until its final publication.
        let clear_to = if repair { self.from } else { self.to };
        if clear_to > self.dirty_from {
            sqlx::query("UPDATE aggregation_dirty SET spans=spans-int8multirange(int8range($2,$3)) WHERE instrument_id=$1")
                .bind(self.instrument).bind(self.dirty_from).bind(clear_to).execute(&mut *tx).await?;
            sqlx::query("DELETE FROM aggregation_dirty WHERE instrument_id=$1 AND spans='{}'::int8multirange").bind(self.instrument).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(true)
    }
}

pub async fn plan_repair(
    db: &mut PgConnection,
    after: i32,
    now: i64,
) -> Result<Option<RepairPlan>, Error> {
    let Some((instrument,generation,dirty_from,hi))=sqlx::query_as::<_,(i32,i64,i64,i64)>("SELECT d.instrument_id,d.generation,lower(r),upper(r)
        FROM aggregation_dirty d CROSS JOIN LATERAL unnest(d.spans) r WHERE NOT EXISTS(
        SELECT FROM aggregation_jobs j WHERE j.instrument_id=d.instrument_id AND j.kind='repair' AND j.status IN ('queued','running'))
        ORDER BY d.instrument_id<=$1,d.instrument_id,lower(r) LIMIT 1").bind(after).fetch_optional(&mut *db).await? else{return Ok(None)};
    let bounds = |tf: &str, t| {
        crate::aggregation::Accumulator::bounds(tf, t)
            .map_err(|_| Error::Protocol("invalid repair bounds".into()))
    };
    let mut plan = RepairPlan {
        instrument,
        generation,
        dirty_from,
        from: dirty_from,
        to: hi,
        frames: vec![],
    };
    // Locate the first owned minute before enumerating at most one UTC day.
    let mut keys = std::collections::BTreeMap::new();
    for first in [true, false] {
        let opens = FRAMES
            .iter()
            .map(|tf| bounds(tf, plan.from).map(|b| b.0))
            .collect::<Result<Vec<_>, _>>()?;
        let ranges = sqlx::query_as::<_, (String, i64, i64)>(include_str!("repair_owners.sql"))
            .bind(instrument)
            .bind(plan.from)
            .bind(plan.to)
            .bind(&FRAMES[..])
            .bind(opens)
            .bind(if first { 1i64 } else { 722 })
            .bind(first.then_some(1i64))
            .fetch_all(&mut *db)
            .await?;
        if first {
            let Some((_, lo, _)) = ranges.first() else {
                return Ok(Some(plan));
            };
            plan.from = *lo;
            plan.to = hi.min((lo.div_euclid(86400) + 1) * 86400);
            continue;
        }
        for (tf, mut lo, end) in ranges {
            while lo < end {
                let (open, next) = bounds(&tf, lo)?;
                let through = end.min(next).min(now - now.rem_euclid(60));
                let saved = keys.entry((tf.clone(), open)).or_insert(through);
                *saved = through.max(*saved);
                lo = next;
            }
        }
    }
    let keys = keys
        .into_iter()
        .map(|((tf, open), through)| serde_json::json!({"tf":tf,"lo":open,"through":through}))
        .collect::<Vec<_>>();
    plan.frames=sqlx::query_scalar("SELECT DISTINCT k.tf FROM jsonb_to_recordset($1) k(tf text,lo bigint,through bigint)
        WHERE NOT EXISTS(SELECT FROM (SELECT * FROM aggregated_candles UNION ALL SELECT * FROM aggregation_heads) c
        WHERE c.instrument_id=$2 AND c.timeframe=k.tf AND c.open_time_unix=k.lo AND c.revision>$3
          AND coalesce((c.provenance->>'sourceThroughUnix')::bigint,0)>=k.through) ORDER BY k.tf")
        .bind(sqlx::types::Json(keys)).bind(instrument).bind(generation).fetch_all(db).await?;
    Ok(Some(plan))
}

/// Acknowledge only isolated last-minute changes proven by all published frames.
pub async fn clear_published_minute(
    db: &mut PgConnection,
    after: i32,
    through: i64,
) -> Result<i32, Error> {
    if through < 60 || through % 60 != 0 {
        return Err(Error::InvalidArgument("invalid closed minute".into()));
    }
    let mut opens = Vec::with_capacity(FRAMES.len());
    for tf in FRAMES {
        opens.push(
            crate::aggregation::Accumulator::bounds(tf, through - 60)
                .map_err(|_| Error::Protocol("invalid minute bounds".into()))?
                .0,
        );
    }
    // Rotate past unproven rows as well. Never wait behind a concurrent raw writer.
    sqlx::query_scalar("WITH batch AS MATERIALIZED (
        SELECT instrument_id,generation,spans FROM aggregation_dirty WHERE instrument_id>$1
          AND spans=int8multirange(int8range($2::bigint-60,$2)) ORDER BY instrument_id LIMIT 64
    ), proven AS MATERIALIZED (
        SELECT b.* FROM batch b WHERE NOT EXISTS (SELECT FROM aggregation_jobs j WHERE j.instrument_id=b.instrument_id
            AND j.kind='repair' AND j.status IN ('queued','running'))
        AND NOT EXISTS (SELECT FROM unnest($3::text[],$4::bigint[]) k(tf,lo) WHERE NOT EXISTS (
            SELECT FROM (SELECT * FROM aggregated_candles UNION ALL SELECT * FROM aggregation_heads) c
            WHERE c.instrument_id=b.instrument_id AND c.timeframe=k.tf AND c.open_time_unix=k.lo
              AND c.revision>b.generation AND (c.provenance->>'sourceThroughUnix')::bigint>=$2))
    ), locked AS MATERIALIZED (
        SELECT d.instrument_id,d.generation,d.spans FROM aggregation_dirty d JOIN proven USING(instrument_id,generation,spans)
        ORDER BY d.instrument_id FOR UPDATE OF d SKIP LOCKED
    ), cleared AS (
        DELETE FROM aggregation_dirty d USING locked l WHERE d.instrument_id=l.instrument_id AND d.generation=l.generation AND d.spans=l.spans
    ) SELECT CASE WHEN count(*)=64 THEN max(instrument_id) ELSE 0 END FROM batch")
        .bind(after).bind(through).bind(&FRAMES[..]).bind(opens).fetch_one(db).await
}

async fn history_allowed(db: &mut PgConnection, limits: Limits) -> Result<bool, Error> {
    sqlx::query_scalar("SELECT pg_database_size(current_database()) + $1::bigint +
        coalesce(sum((greatest(0,extract(epoch FROM (to_ts-from_ts))/60)+1)*512+4096),0) < $2::bigint
        FROM backfill_jobs WHERE status IN ('queued','running','cancel_requested')")
        .bind(limits.raw_reserve).bind(limits.bytes).fetch_one(db).await
}

pub async fn catchup_workers(
    pool: &sqlx::PgPool,
    limits: Limits,
    lease_ms: i32,
    tick_ms: i32,
    statement_ms: i32,
    stop: tokio::sync::watch::Receiver<()>,
    (pressure, capacity, dispatch): (
        &crate::bybit::websocket::Pressure,
        &capacity::Capacity,
        Option<&Dispatcher>,
    ),
) {
    let idle = std::time::Duration::from_millis(tick_ms as u64);
    let lanes = capacity
        .snapshot()
        .configured
        .min(capacity.connection_slots(pool));
    futures_util::future::join_all((0..lanes).map(|index| {
        let mut stop=stop.clone();
        async move {
            while matches!(stop.has_changed(),Ok(false)) {
                let mut delay=idle;
                let page=async {
                    if !pressure.allows_history() || index>=capacity.snapshot().limit {return Ok(false);}
                    // Grow a lazy pool only when the foreground reserve is intact.
                    if pool.num_idle()==0 && pool.size()<pool.options().get_max_connections() && capacity.connection_slots(pool)>index {
                        let cold=tokio::select!{biased; _=stop.changed()=>return Ok(false), db=pool.acquire()=>db?};
                        drop(cold);
                        tokio::task::yield_now().await;
                    }
                    let Some((mut db,_permit))=capacity.try_connection(pool) else {
                        // Pool contention does not mean the work queue is empty.
                        delay=idle.min(std::time::Duration::from_millis(20));
                        return Ok(false);
                    };
                    if !capacity.database(history_allowed(&mut db,limits)).await? || !pressure.allows_history() || !matches!(stop.has_changed(),Ok(false)) || index>=capacity.snapshot().limit {return Ok(false);}
                    let previous:String=sqlx::query_scalar("SHOW statement_timeout").fetch_one(&mut *db).await?;
                    sqlx::query("SELECT set_config('statement_timeout',$1,false)").bind(statement_ms.to_string()).execute(&mut *db).await?;
                    // Keep both claims under one permit and restore the timeout even on error.
                    let result=async {
                        if run_live_once(&mut db,LiveLane::Catchup{history_allowed:true},lease_ms,limits.page_size,chrono::Utc::now().timestamp()).await? {
                            return Ok(true);
                        }
                        if !capacity.database(history_allowed(&mut db,limits)).await? || !pressure.allows_history() || !matches!(stop.has_changed(),Ok(false)) || index>=capacity.snapshot().limit {return Ok(false);}
                        if dispatch.is_some_and(Dispatcher::busy) {return Ok(false);}
                        let Some(job)=claim_window(&mut db,true,lease_ms).await? else {return Ok(false)};
                        run_claimed_history(&mut db,&job,limits.page_size,chrono::Utc::now().timestamp(),dispatch).await
                    }.await;
                    if let Err(e)=sqlx::query("SELECT set_config('statement_timeout',$1,false)").bind(previous).execute(&mut *db).await {
                        db.close_on_drop();
                        return Err(PageError::Database(e));
                    }
                    result
                };
                match page.await {
                    Ok(true)=>continue,
                    Ok(false)=>{},
                    Err(e)=>eprintln!("market-data catchup failed: {e:?}"),
                }
                tokio::select!{biased; _=stop.changed()=>break, _=tokio::time::sleep(delay)=>{}}
            }
        }
    })).await;
}

fn catchup_due(fresh: bool, next_probe: tokio::time::Instant) -> bool {
    !fresh || tokio::time::Instant::now() >= next_probe
}

#[tokio::test(start_paused = true)]
async fn empty_catchup_backoff() {
    let next = tokio::time::Instant::now() + std::time::Duration::from_millis(100);
    tokio::time::advance(std::time::Duration::from_millis(99)).await;
    assert!(!catchup_due(true, next));
    assert!(catchup_due(false, next));
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    assert!(catchup_due(true, next));
}

pub async fn live_worker(
    pool: &sqlx::PgPool,
    limits: Limits,
    lease_ms: i32,
    tick_ms: i32,
    statement_ms: i32,
    stop: tokio::sync::watch::Receiver<()>,
    (pressure, capacity): (&crate::bybit::websocket::Pressure, &capacity::Capacity),
) {
    let idle = std::time::Duration::from_millis(tick_ms as u64);
    let lane = async |index: usize| {
        let mut stop = stop.clone();
        let mut wake = capacity.subscribe_fresh();
        let mut next_wake = tokio::time::Instant::now();
        loop {
            let drain = async {
                let mut db = tokio::select! {biased; _=stop.changed()=>return Ok(()), db=pool.acquire()=>db?};
                db.close_on_drop();
                sqlx::query("SELECT set_config('statement_timeout',$1,false)")
                    .bind(statement_ms.to_string())
                    .execute(&mut *db)
                    .await?;
                let mut next_probe = tokio::time::Instant::now();
                while matches!(stop.has_changed(), Ok(false)) {
                    if index > capacity.fresh_limit() {
                        tokio::select! {biased; _=stop.changed()=>break, _=tokio::time::sleep(idle)=>continue}
                    }
                    let now = chrono::Utc::now().timestamp();
                    let start = tokio::time::Instant::now();
                    let fresh =
                        run_live_once(&mut db, LiveLane::Fresh, lease_ms, limits.page_size, now)
                            .await;
                    capacity.foreground(start.elapsed());
                    let fresh = fresh?;
                    if !matches!(stop.has_changed(), Ok(false)) {
                        break;
                    }
                    // Only the base owner may admit or claim catch-up work.
                    if index != 0 {
                        if !fresh {
                            // Coalesce commits during a drain and allow at most one wake per tick.
                            tokio::select! {
                                biased;
                                _=stop.changed()=>break,
                                _=async { tokio::time::sleep_until(next_wake).await; wake.changed().await }=>next_wake=tokio::time::Instant::now()+idle,
                                _=tokio::time::sleep(idle)=>{}
                            }
                        }
                        continue;
                    }
                    if !catchup_due(fresh, next_probe) {
                        continue;
                    }
                    let allowed = pressure.allows_history()
                        && capacity.database(history_allowed(&mut db, limits)).await?;
                    if allowed && matches!(stop.has_changed(), Ok(false)) {
                        super::targets::admit_live_on(&mut db, limits, now).await?;
                        if !pressure.allows_history() {
                            continue;
                        }
                        if !matches!(stop.has_changed(), Ok(false)) {
                            break;
                        }
                        if run_live_once(
                            &mut db,
                            LiveLane::Catchup {
                                history_allowed: allowed,
                            },
                            lease_ms,
                            limits.page_size,
                            now,
                        )
                        .await?
                        {
                            continue;
                        }
                        // Skip repeated empty probes during a burst, never delay an idle worker.
                        next_probe =
                            tokio::time::Instant::now() + std::time::Duration::from_millis(100);
                    }
                    if !fresh {
                        tokio::select! {biased; _=stop.changed()=>break, _=tokio::time::sleep(idle)=>{}}
                    }
                }
                Ok::<_, PageError>(())
            };
            match drain.await {
                Ok(()) => return,
                Err(PageError::Database(e)) => eprintln!(
                    "market-data live aggregation failed sqlstate={:?}",
                    e.as_database_error().and_then(|d| d.code())
                ),
                Err(e) => eprintln!("market-data live aggregation failed kind={e:?}"),
            }
            tokio::select! {biased; _=stop.changed()=>return, _=tokio::time::sleep(idle)=>{}}
        }
    };
    futures_util::future::join_all((0..=capacity.fresh_workers()).map(lane)).await;
}

async fn enqueue_extrema_repair(
    db: &mut PgConnection,
    cursor: &mut Option<(i32, String, i64)>,
) -> Result<bool, Error> {
    let (id, tf, lo) = cursor
        .as_ref()
        .map(|(id, tf, lo)| (Some(*id), tf.as_str(), *lo))
        .unwrap_or((None, "", 0));
    let row=sqlx::query_as::<_,(i32,String,i64,bool)>("WITH page AS MATERIALIZED (
        SELECT instrument_id,timeframe,open_time_unix,end_time_unix,real_minutes,provenance
        FROM aggregated_candles WHERE (instrument_id,timeframe,open_time_unix)<(coalesce($1,2147483647),$2,$3) OR $1 IS NULL
        ORDER BY instrument_id DESC,timeframe DESC,open_time_unix DESC LIMIT 256
    ), candidate AS (
        SELECT c.* FROM page c LEFT JOIN aggregation_targets t USING(instrument_id,timeframe)
        WHERE c.real_minutes>0 AND (c.provenance->>'highTimeUnix' IS NULL OR c.provenance->>'lowTimeUnix' IS NULL)
          AND NOT EXISTS(SELECT FROM aggregation_dirty d WHERE d.instrument_id=c.instrument_id
            AND d.spans && int8multirange(int8range(c.open_time_unix,c.end_time_unix)))
          AND NOT EXISTS(SELECT FROM aggregation_jobs j WHERE j.instrument_id=c.instrument_id
            AND j.kind='repair' AND j.status IN ('queued','running'))
        ORDER BY coalesce(t.enabled,false) DESC,c.end_time_unix DESC,c.instrument_id,c.timeframe LIMIT 1
    ), marked AS (
        INSERT INTO aggregation_dirty(instrument_id,spans)
        SELECT instrument_id,int8multirange(int8range(open_time_unix,end_time_unix)) FROM candidate
        ON CONFLICT(instrument_id) DO UPDATE SET spans=aggregation_dirty.spans+excluded.spans,
          generation=nextval('aggregation_generation_seq'),updated_at=now() RETURNING instrument_id
    ) SELECT instrument_id,timeframe,open_time_unix,true FROM candidate JOIN marked USING(instrument_id)
      UNION ALL (SELECT instrument_id,timeframe,open_time_unix,false FROM page WHERE NOT EXISTS(SELECT FROM marked)
        ORDER BY instrument_id DESC,timeframe DESC,open_time_unix DESC OFFSET 255 LIMIT 1)")
        .bind(id).bind(tf).bind(lo).fetch_optional(db).await?;
    // Revisit a page after each repair so other missing extrema are not skipped.
    if let Some((_, _, _, true)) = row {
        return Ok(true);
    }
    *cursor = row.map(|(id, tf, lo, _)| (id, tf, lo));
    Ok(false)
}

/// History and repair share one connection and retain at most one page.
pub async fn history_worker(
    pool: &sqlx::PgPool,
    limits: Limits,
    lease_ms: i32,
    tick_ms: i32,
    statement_ms: i32,
    mut stop: tokio::sync::watch::Receiver<()>,
    (pressure, capacity, dispatch): (
        &crate::bybit::websocket::Pressure,
        &capacity::Capacity,
        Option<&Dispatcher>,
    ),
) {
    let mut repair_after = 0;
    let mut extrema_cursor = None;
    let mut history_pages = 0;
    loop {
        let drain = async {
            let mut db =
                tokio::select! {biased; _=stop.changed()=>return Ok(()), db=pool.acquire()=>db?};
            // Never leak the worker's session timeout to an API connection on cancellation.
            db.close_on_drop();
            sqlx::query("SELECT set_config('statement_timeout',$1,false)")
                .bind(statement_ms.to_string())
                .execute(&mut *db)
                .await?;
            while matches!(stop.has_changed(), Ok(false)) {
                let allowed = pressure.allows_history()
                    && capacity.database(history_allowed(&mut db, limits)).await?;
                if !matches!(stop.has_changed(), Ok(false)) {
                    break;
                }
                if allowed {
                    let now = chrono::Utc::now().timestamp();
                    // Reserve every fourth turn for repairs even during a long backfill.
                    if history_pages < 3
                        && !dispatch.is_some_and(Dispatcher::busy)
                        && let Some(job) = claim_history(&mut db, true, lease_ms).await?
                        && run_claimed_history(&mut db, &job, limits.page_size, now, dispatch)
                            .await?
                    {
                        history_pages += 1;
                        continue;
                    }
                    let yielded = history_pages == 3;
                    history_pages = 0;
                    if !matches!(stop.has_changed(), Ok(false)) {
                        break;
                    }
                    if run_repair_once(&mut db, true, lease_ms, limits.page_size, now).await? {
                        continue;
                    }
                    if !matches!(stop.has_changed(), Ok(false)) {
                        break;
                    }
                    if let Some(plan) = plan_repair(&mut db, repair_after, now).await? {
                        repair_after = plan.instrument;
                        if plan.enqueue(&mut db, limits).await? {
                            continue;
                        }
                    } else if enqueue_extrema_repair(&mut db, &mut extrema_cursor).await? {
                        continue;
                    }
                    if yielded {
                        continue;
                    }
                }
                tokio::select! {biased; _=stop.changed()=>break, _=tokio::time::sleep(std::time::Duration::from_millis(tick_ms as u64))=>{}}
            }
            Ok::<_, PageError>(())
        };
        if let Err(e) = drain.await {
            let kind = match e {
                PageError::Database(_) => "database",
                PageError::EpochChanged => "epoch",
                PageError::Invalid(_) => "invalid",
                PageError::SourceChanged => "source",
                PageError::OwnershipLost => "ownership",
            };
            eprintln!("market-data history aggregation failed kind={kind}");
        } else {
            return;
        }
        tokio::select! {biased; _=stop.changed()=>return, _=tokio::time::sleep(std::time::Duration::from_millis(tick_ms as u64))=>{}}
    }
}

/// Process one bounded history page. The caller owns scheduling and error reporting.
pub async fn run_history_once(
    db: &mut PgConnection,
    allowed: bool,
    lease_ms: i32,
    page_size: i64,
    now: i64,
) -> Result<bool, PageError> {
    if !(1..=5000).contains(&page_size) || !(0..=8_640_000_000_000).contains(&now) {
        return Err(Error::InvalidArgument("invalid history page size or clock".into()).into());
    }
    let Some(job) = claim_history(db, allowed, lease_ms).await? else {
        return Ok(false);
    };
    run_claimed_history(db, &job, page_size, now, None).await
}

async fn run_claimed_history(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    page_size: i64,
    now: i64,
    dispatch: Option<&Dispatcher>,
) -> Result<bool, PageError> {
    let mut reservation = None;
    if let Some(client) = dispatch {
        let frames = job.try_get::<Vec<String>, _>("timeframes")?.len();
        let bytes = capacity::page_bytes(page_size as u64, frames)
            .ok_or_else(|| Error::InvalidArgument("invalid history page dimensions".into()))?;
        match client.reserve(bytes).await {
            Ok(page) => reservation = page,
            Err(e) => eprintln!("market-data history reserve failed: {}", e.kind()),
        }
        if reservation.is_none() {
            // Preserve the saved prefix and its fence, even on a lost reservation ACK.
            sqlx::query("UPDATE aggregation_jobs SET status='queued',error='waiting_history_memory',
                lease_token=NULL,lease_until=NULL,updated_at=now(),not_before=now()+interval '1 second'
                WHERE id=$1::text::uuid AND status='running' AND lease_token=$2::text::uuid")
                .bind(job.try_get::<&str,_>("id")?).bind(job.try_get::<&str,_>("lease_token")?)
                .execute(db).await?;
            return Ok(false);
        }
    }
    let result = process_history(db, job, page_size, now).await;
    let finished = finish_page(db, job, result, None).await;
    if let Some(page) = reservation
        && let Err(e) = page.release().await
    {
        // A committed page must not be replayed because the dispatcher lost its ACK.
        eprintln!("market-data history release failed: {}", e.kind());
    }
    finished
}

pub async fn run_repair_once(
    db: &mut PgConnection,
    allowed: bool,
    lease_ms: i32,
    page_size: i64,
    now: i64,
) -> Result<bool, PageError> {
    if !(1..=5000).contains(&page_size) || !(0..=8_640_000_000_000).contains(&now) {
        return Err(Error::InvalidArgument("invalid repair page size or clock".into()).into());
    }
    let Some(job) = claim_repair(db, allowed, lease_ms).await? else {
        return Ok(false);
    };
    let result = process_repair(db, &job, page_size, now).await;
    finish_page(db, &job, result, None).await
}

pub async fn run_live_once(
    db: &mut PgConnection,
    lane: LiveLane,
    lease_ms: i32,
    page_size: i64,
    now: i64,
) -> Result<bool, PageError> {
    let Some(job) = claim_live(db, lane, lease_ms, page_size, now).await? else {
        return Ok(false);
    };
    let result = publish_live_page(db, &job, now, page_size).await;
    finish_page(db, &job, result, Some(now - now % 60)).await
}

async fn finish_page(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    result: Result<(), PageError>,
    live_goal: Option<i64>,
) -> Result<bool, PageError> {
    let error = match result {
        Ok(()) | Err(PageError::OwnershipLost) => return Ok(true),
        Err(e) => e,
    };
    let id = job.try_get::<String, _>("id")?;
    let token = job.try_get::<String, _>("lease_token")?;
    let reset = matches!(error, PageError::SourceChanged);
    let repair = live_goal.is_none() && job.try_get::<&str, _>("kind")? == "repair";
    if reset && repair {
        // Re-select all affected frames. The fence cascades; dirty spans survive.
        sqlx::query("DELETE FROM aggregation_jobs WHERE id=$1::text::uuid AND kind='repair' AND status='running' AND lease_token=$2::text::uuid")
            .bind(id).bind(token).execute(db).await?;
        return Ok(true);
    }
    let retry = !repair
        && live_goal.is_none()
        && job
            .try_get::<Option<String>, _>("idempotency_key")?
            .is_some_and(|k| k.starts_with(WINDOW_PREFIX))
        && matches!(&error,PageError::Database(Error::Database(e)) if match e.code().as_deref(){
            Some("40001"|"40P01")=>true,Some("57014")=>e.message().contains("statement timeout"),_=>false});
    let mut tx = db.begin().await?;
    let updated = if reset && let Some(goal) = live_goal {
        // A late minute invalidates every retained prefix, but not the per-frame floors.
        sqlx::query("UPDATE aggregation_jobs SET status='queued',cursor_unix=least(cursor_unix,
            (SELECT min((value->>'openTimeUnix')::bigint) FROM jsonb_each(checkpoint->'accumulators'))),
            checkpoint=checkpoint || '{\"accumulators\":{},\"markedReal\":{}}'::jsonb ||
              CASE WHEN checkpoint ? 'live' THEN jsonb_build_object('live',(checkpoint->'live') ||
                jsonb_build_object('phase','catchup','admitted',false,'goalUnix',$3::bigint)) ELSE '{}'::jsonb END,
            source_generation=NULL,lease_token=NULL,lease_until=NULL,not_before=to_timestamp(0),updated_at=now()
            WHERE id=$1::text::uuid AND kind='live' AND status='running' AND lease_token=$2::text::uuid")
            .bind(&id).bind(token).bind(goal).execute(&mut *tx).await?
    } else if reset {
        // Rewind only unfinished dependencies, retaining any verified reuse floors.
        sqlx::query("UPDATE aggregation_jobs j SET status='queued',cursor_unix=least(
            coalesce((SELECT min(value::bigint) FROM jsonb_each_text(checkpoint->'historyFloors')
              WHERE (checkpoint->>'historyReuseInitialized')::boolean AND key=ANY(j.timeframes)),cursor_unix),
            (SELECT min((value->>'openTimeUnix')::bigint) FROM jsonb_each(checkpoint->'accumulators')
              WHERE value->>'timeframe'=ANY(j.timeframes))),
            checkpoint=checkpoint || '{\"accumulators\":{},\"markedReal\":{}}'::jsonb,source_generation=NULL,
            lease_token=NULL,lease_until=NULL,not_before=to_timestamp(0),updated_at=now()
            WHERE id=$1::text::uuid AND status='running' AND lease_token=$2::text::uuid")
            .bind(&id).bind(token).execute(&mut *tx).await?
    } else {
        let message = match &error {
            PageError::Database(Error::Database(e)) => e.message().chars().take(1000).collect(),
            PageError::Database(_) => "aggregation database error".to_owned(),
            _ => format!("{error:?}"),
        };
        sqlx::query(
            "UPDATE aggregation_jobs SET status=CASE WHEN $3 THEN 'queued' ELSE 'failed' END,
            error=$4,lease_token=NULL,lease_until=NULL,updated_at=now(),
            not_before=CASE WHEN $3 THEN now()+interval '30 seconds' ELSE not_before END
            WHERE id=$1::text::uuid AND status='running' AND lease_token=$2::text::uuid",
        )
        .bind(&id)
        .bind(token)
        .bind(retry)
        .bind(message)
        .execute(&mut *tx)
        .await?
    };
    if updated.rows_affected() == 1 && !retry {
        sqlx::query("DELETE FROM aggregation_fences WHERE job_id=$1::text::uuid")
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    if reset || updated.rows_affected() == 0 {
        Ok(true)
    } else {
        Err(error)
    }
}

async fn initialize_history_reuse(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
) -> Result<Option<sqlx::postgres::PgRow>, PageError> {
    let mut cp: serde_json::Value = job.try_get("checkpoint")?;
    let mut cursor: i64 = job.try_get("effective_from_unix")?;
    if job.try_get::<i64, _>("cursor_unix")? != cursor
        || job
            .try_get::<Option<i64>, _>("source_generation")?
            .is_some()
        || cp.get("historyReuseInitialized").is_some()
        || cp["accumulators"] != serde_json::json!({})
        || cp["version"] != 1
    {
        return Ok(None);
    }
    let id = job.try_get::<String, _>("id")?;
    let token = job.try_get::<String, _>("lease_token")?;
    let mut tx = db.begin().await?;
    let instrument:i32=sqlx::query_scalar("SELECT instrument_id FROM aggregation_jobs WHERE id=$1::text::uuid AND status='running' AND lease_token=$2::text::uuid FOR UPDATE")
        .bind(&id).bind(&token).fetch_optional(&mut *tx).await?.ok_or(PageError::OwnershipLost)?;
    sqlx::query("SELECT pg_advisory_xact_lock(716243922,$1)")
        .bind(instrument)
        .execute(&mut *tx)
        .await?;
    let Some((epoch_ok,coverage))=sqlx::query_as::<_,(bool,Option<i64>)>("SELECT a.source_epoch=s.epoch,
        CASE WHEN NOT EXISTS(SELECT FROM aggregation_dirty d WHERE d.instrument_id=a.instrument_id
            AND d.spans && int8multirange(int8range(a.effective_from_unix,donor.hi))) THEN donor.hi END
        FROM aggregation_jobs a JOIN candle_source_identity s ON s.id=1
        LEFT JOIN LATERAL (SELECT least(j.cursor_unix,j.to_unix,a.to_unix) hi FROM aggregation_jobs j
          WHERE j.instrument_id=a.instrument_id AND j.kind='history' AND j.status='done' AND j.source_epoch=a.source_epoch
          AND j.from_unix<=a.from_unix AND j.timeframes @> a.timeframes AND least(j.cursor_unix,j.to_unix,a.to_unix)>a.from_unix
          AND ((NOT j.checkpoint ? 'historyReuseInitialized' AND NOT j.checkpoint ? 'historyCoverage') OR
            (j.checkpoint#>>'{historyCoverage,version}'='1' AND j.checkpoint#>>'{historyCoverage,throughUnix}'=j.cursor_unix::text))
          ORDER BY hi DESC,j.id LIMIT 1) donor ON true
        WHERE a.id=$1::text::uuid AND NOT EXISTS(SELECT FROM aggregation_fences WHERE job_id=a.id)")
        .bind(&id).fetch_optional(&mut *tx).await? else {tx.commit().await?;return Ok(None)};
    if !epoch_ok {
        return Err(PageError::EpochChanged);
    }
    if let Some(end) = coverage {
        let from: i64 = job.try_get("from_unix")?;
        cursor = end;
        for tf in job.try_get::<Vec<String>, _>("timeframes")? {
            let floor = crate::aggregation::Accumulator::bounds(&tf, from.max(end - 60))
                .map_err(PageError::Invalid)?
                .0;
            cp["historyFloors"][&tf] = floor.into();
            cursor = cursor.min(floor);
        }
    }
    cp["historyReuseInitialized"] = true.into();
    let updated=sqlx::query("UPDATE aggregation_jobs SET cursor_unix=$2,checkpoint=$3,updated_at=now() WHERE id=$1::text::uuid AND lease_token=$4::text::uuid
        RETURNING id::text,lease_token::text,instrument_id,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,checkpoint,source_epoch::text,source_generation,idempotency_key")
        .bind(id).bind(cursor).bind(cp).bind(token).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(Some(updated))
}

async fn process_history(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    page_size: i64,
    now: i64,
) -> Result<(), PageError> {
    let initialized = initialize_history_reuse(db, job).await?;
    let job = initialized.as_ref().unwrap_or(job);
    process_batch(db, job, page_size, now, "history").await
}

pub async fn process_repair(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    page_size: i64,
    now: i64,
) -> Result<(), PageError> {
    if !(1..=5000).contains(&page_size) || !(0..=8_640_000_000_000).contains(&now) {
        return Err(Error::InvalidArgument("invalid repair page size or clock".into()).into());
    }
    process_batch(db, job, page_size, now, "repair").await
}

async fn process_batch(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    page_size: i64,
    now: i64,
    kind: &'static str,
) -> Result<(), PageError> {
    let cursor: i64 = job.try_get("cursor_unix")?;
    let end = job
        .try_get::<i64, _>("effective_to_unix")?
        .min(now - now % 60)
        .max(cursor);
    let frames: Vec<String> = job.try_get("timeframes")?;
    let cp: serde_json::Value = job.try_get("checkpoint")?;
    let calendar = crate::aggregation::HistoryCalendar::plan(
        &frames,
        job.try_get("from_unix")?,
        job.try_get("to_unix")?,
        cursor,
        end,
        page_size as usize,
        &cp,
    )
    .map_err(PageError::Invalid)?;
    let page = read_page(db, job, calendar.end, page_size, kind).await?;
    let output = calendar
        .consume(cp, &page.minutes, page.through, now)
        .map_err(PageError::Invalid)?;
    page.publish_batch(db, output, end, kind).await
}

pub async fn publish_live_page(
    db: &mut PgConnection,
    job: &sqlx::postgres::PgRow,
    now: i64,
    limit: i64,
) -> Result<(), PageError> {
    let mut page = read_live_page(db, job, now, limit).await?;
    let frames: Vec<String> = job.try_get("timeframes")?;
    let cursor: i64 = job.try_get("cursor_unix")?;
    let repaired = page.source.fence.repaired.is_some();
    let cp = match page.source.fence.repaired.take() {
        Some(cp) => cp,
        None => job.try_get("checkpoint")?,
    };
    let calendar = crate::aggregation::HistoryCalendar::plan_live(
        &frames,
        job.try_get("from_unix")?,
        cursor,
        page.goal_end,
        limit as usize,
        &cp,
    )
    .map_err(PageError::Invalid)?;
    let through = page.source.through;
    let mut output = calendar
        .consume_live(cp, &page.source.minutes, through, now, page.available_end)
        .map_err(PageError::Invalid)?;
    let finished = through == page.goal_end;
    let mut error = None;
    if finished && let Some(live) = output.checkpoint.get_mut("live") {
        live["admitted"] = false.into();
        if through
            < live["goalUnix"]
                .as_i64()
                .ok_or(crate::aggregation::Invalid::Checkpoint)
                .map_err(PageError::Invalid)?
        {
            error = Some("waiting_raw");
        } else if page.available_end > through {
            live["phase"] = "catchup".into();
            error = Some("waiting_live_admission");
        } else {
            live["phase"] = "fresh".into();
        }
    }
    if through == cursor
        && !repaired
        && output.closed.is_empty()
        && job
            .try_get::<Option<i64>, _>("source_generation")?
            .is_some()
    {
        output.heads.clear();
    }
    let mut rows = page.source.projections(db, &output).await?;
    let fence = page.source.fence;
    let id = fence.id.clone();
    let instrument = fence.instrument;
    let (mut tx, generation) = fence.publication(db).await?;
    let targets=sqlx::query_scalar::<_,Vec<String>>("SELECT ARRAY(SELECT timeframe FROM aggregation_targets WHERE instrument_id=$1 AND enabled) FROM collection_targets WHERE instrument_id=$1 AND enabled")
        .bind(instrument).fetch_optional(&mut *tx).await?.ok_or(PageError::OwnershipLost)?;
    let mut heads = rows.split_off(output.closed.len());
    heads.retain(|h| targets.iter().any(|tf| h["timeframe"] == tf.as_str()));
    write_candles(&mut tx, &rows, &heads, through).await?;
    sqlx::query("DELETE FROM aggregation_heads WHERE instrument_id=$1 AND timeframe=ANY($2) AND end_time_unix<=$3")
        .bind(instrument).bind(frames).bind(through).execute(&mut *tx).await?;
    let next = if finished { now - now % 60 + 60 } else { 0 };
    let updated=sqlx::query("WITH moved AS (
        UPDATE aggregation_fences SET from_unix=least($2::bigint,(SELECT min((value->>'openTimeUnix')::bigint) FROM jsonb_each($3::jsonb->'accumulators'))),to_unix=$2
        WHERE job_id=$1::text::uuid RETURNING job_id)
        UPDATE aggregation_jobs SET status='queued',cursor_unix=$2,checkpoint=$3,lease_token=NULL,lease_until=NULL,error=$4,
        not_before=to_timestamp($5),source_generation=$6,updated_at=clock_timestamp() WHERE id=(SELECT job_id FROM moved)")
        .bind(id).bind(through).bind(output.checkpoint).bind(error).bind(next as f64).bind(generation).execute(&mut *tx).await?;
    if updated.rows_affected() != 1 {
        return Err(PageError::OwnershipLost);
    }
    sqlx::query(
        "DELETE FROM aggregation_dirty WHERE instrument_id=$1 AND spans='{}'::int8multirange",
    )
    .bind(instrument)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn write_candles(
    tx: &mut PgConnection,
    closed: &[serde_json::Value],
    heads: &[serde_json::Value],
    through: i64,
) -> Result<(), Error> {
    for (sql, rows) in [
        (include_str!("publish_closed.sql"), closed),
        (include_str!("publish_heads.sql"), heads),
    ] {
        if !rows.is_empty() {
            sqlx::query(sql)
                .bind(sqlx::types::Json(rows))
                .bind(through)
                .execute(&mut *tx)
                .await?;
        }
    }
    Ok(())
}

impl HistoryPage {
    pub async fn publish(
        self,
        db: &mut PgConnection,
        output: crate::aggregation::HistoryOutput,
        job_end: i64,
    ) -> Result<(), PageError> {
        self.publish_batch(db, output, job_end, "history").await
    }

    async fn publish_batch(
        self,
        db: &mut PgConnection,
        output: crate::aggregation::HistoryOutput,
        job_end: i64,
        kind: &str,
    ) -> Result<(), PageError> {
        use serde_json::json;
        let through = self.through;
        if self.fence.kind != kind || through > job_end {
            return Err(Error::Protocol("history cursor beyond cutoff".into()).into());
        }
        let rows = self.projections(db, &output).await?;
        let (closed, heads) = rows.split_at(output.closed.len());
        let id = self.fence.id.clone();
        let instrument = self.fence.instrument;
        let (mut tx, generation) = self.fence.publication(db).await?;
        write_candles(&mut tx, closed, heads, through).await?;
        let mut cp = output.checkpoint;
        let done = through == job_end;
        if done && kind == "repair" {
            // The locked job owns the ACK bounds, not the expanded calendar buckets.
            sqlx::query("UPDATE aggregation_dirty d SET spans=d.spans-int8multirange(int8range(j.from_unix,j.to_unix))
                FROM aggregation_jobs j WHERE j.id=$1::text::uuid AND d.instrument_id=j.instrument_id")
                .bind(&id).execute(&mut *tx).await?;
        }
        if done {
            sqlx::query("DELETE FROM aggregation_fences WHERE job_id=$1::text::uuid")
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            if kind == "repair" {
                sqlx::query("DELETE FROM aggregation_jobs WHERE id=$1::text::uuid")
                    .bind(&id)
                    .execute(&mut *tx)
                    .await?;
            } else {
                let mut final_cp = json!({"version":1,"accumulators":{},"historyReuseInitialized":cp["historyReuseInitialized"].as_bool().unwrap_or(false),"historyCoverage":{"version":1,"throughUnix":through}});
                if let Some(floors) = cp.get("historyFloors") {
                    final_cp["historyFloors"] = floors.clone();
                }
                cp = final_cp;
            }
        } else if kind == "history" {
            sqlx::query("UPDATE aggregation_fences SET from_unix=least($2::bigint,(SELECT min((value->>'openTimeUnix')::bigint) FROM jsonb_each($3::jsonb->'accumulators'))),to_unix=$2 WHERE job_id=$1::text::uuid")
                .bind(&id).bind(through).bind(&cp).execute(&mut *tx).await?;
        }
        // The repair read already fenced the full ACK range plus the page dependencies.
        if !done || kind == "history" {
            let updated=sqlx::query("UPDATE aggregation_jobs SET status=CASE WHEN $2 THEN 'done' ELSE 'queued' END,
            cursor_unix=$3,checkpoint=$4,lease_token=NULL,lease_until=NULL,source_generation=$5,updated_at=clock_timestamp(),
            not_before=CASE WHEN $2 THEN not_before ELSE to_timestamp(0) END WHERE id=$1::text::uuid")
            .bind(id).bind(done).bind(through).bind(cp).bind(generation).execute(&mut *tx).await?;
            if updated.rows_affected() != 1 {
                return Err(PageError::OwnershipLost);
            }
        }
        sqlx::query(
            "DELETE FROM aggregation_dirty WHERE instrument_id=$1 AND spans='{}'::int8multirange",
        )
        .bind(instrument)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Merge marker intervals once for the page. Real overlaps include prior checkpoint minutes.
    pub async fn projections(
        &self,
        db: &mut PgConnection,
        output: &crate::aggregation::HistoryOutput,
    ) -> Result<Vec<serde_json::Value>, Error> {
        use serde_json::json;
        let items = output.closed.iter().chain(&output.heads);
        if output.closed.is_empty() && output.heads.is_empty() {
            return Ok(Vec::new());
        }
        let invalid = || Error::Protocol("invalid history projection".into());
        let mut keys = Vec::new();
        for (p, _) in items.clone() {
            let lo = p["openTimeUnix"].as_i64().ok_or_else(invalid)?;
            let end = p["endTimeUnix"].as_i64().ok_or_else(invalid)?;
            keys.push(json!({"lo":lo,"hi":lo.max(end.min(self.through)),"bucket_end":end}));
        }
        let quality=sqlx::query_as::<_,(i64,bool,String)>("WITH keys AS MATERIALIZED (
            SELECT * FROM ROWS FROM(jsonb_to_recordset($1) AS (lo bigint,hi bigint,bucket_end bigint)) WITH ORDINALITY AS k(lo,hi,bucket_end,ord)
        ), marked AS MATERIALIZED (
            SELECT coalesce(range_agg(int8range(extract(epoch FROM from_ts)::bigint,extract(epoch FROM to_ts)::bigint+60)), '{}'::int8multirange) spans
            FROM gap_verifications WHERE instrument_id=$2 AND kind='no_trade'
              AND from_ts<to_timestamp((SELECT max(hi) FROM keys)) AND to_ts>=to_timestamp((SELECT min(lo) FROM keys))
        ) SELECT (SELECT coalesce(sum((upper(r)-lower(r))/60),0)::bigint FROM unnest(spans*int8multirange(int8range(lo,hi))) r),
            coalesce(i.listed_at>to_timestamp(lo),false) OR coalesce(i.delisted_at<to_timestamp(bucket_end),false),i.status
            FROM keys CROSS JOIN marked CROSS JOIN instruments i WHERE i.id=$2 ORDER BY ord")
            .bind(sqlx::types::Json(&keys)).bind(self.fence.instrument).fetch_all(db).await?;
        if quality.len() != keys.len() {
            return Err(Error::Protocol("missing history quality metadata".into()));
        }
        let mut rows = Vec::with_capacity(keys.len());
        for (((p, real), key), (marked, partial, status)) in items.zip(keys).zip(quality) {
            let no_trade = (marked - real).max(0);
            let missing = (p["missingMinutes"].as_i64().ok_or_else(invalid)? - no_trade).max(0);
            let mut reasons = p["incompleteReasons"]
                .as_array()
                .ok_or_else(invalid)?
                .clone();
            if no_trade > 0 {
                reasons.push(json!("verified_no_trade"));
            }
            if partial {
                reasons.push(json!("instrument_lifecycle"));
            }
            let c = &p["candle"];
            rows.push(json!({"instrument_id":self.fence.instrument,"timeframe":p["timeframe"],
                "open_time_unix":key["lo"].to_string(),"end_time_unix":key["bucket_end"].to_string(),
                "open":c["open"],"high":c["high"],"low":c["low"],"close":c["close"],"volume":c["volume"],"quote_turnover":c["quoteTurnover"],
                "real_minutes":p["observedMinutes"],"expected_minutes":p["expectedMinutes"],
                "data_through_unix":p["dataThroughUnix"].as_i64().map(|n|n.to_string()),"max_minute_unix":p["lastMinuteOpenTimeUnix"].as_i64().map(|n|n.to_string()),
                "quality":{"incompleteReasons":reasons,"noTradeMinutes":no_trade,"missingMinutes":missing,"lifecyclePartial":partial,"instrumentStatus":status,"evaluatedThroughUnix":key["hi"]},
                "provenance":{"version":1,"normalizationVersion":1,"source":"canonical_closed_1m","sourceEpoch":self.fence.epoch,"sourceGeneration":self.fence.generation.to_string(),"sourceThroughUnix":self.through,"highTimeUnix":p["highTimeUnix"],"lowTimeUnix":p["lowTimeUnix"],"jobId":self.fence.id}}));
        }
        Ok(rows)
    }
}

impl HistoryFence {
    async fn lock_owner(&self, db: &mut PgConnection, lock: i32) -> Result<(), PageError> {
        sqlx::query("SELECT pg_advisory_xact_lock($1,$2)")
            .bind(lock)
            .bind(self.instrument)
            .execute(&mut *db)
            .await?;
        if sqlx::query("SELECT 1 FROM aggregation_jobs WHERE id=$1::text::uuid AND kind=$4 AND instrument_id=$2
            AND status='running' AND lease_token=$3::text::uuid FOR UPDATE")
            .bind(&self.id).bind(self.instrument).bind(&self.token).bind(self.kind).fetch_optional(db).await?.is_none(){return Err(PageError::OwnershipLost);}
        Ok(())
    }

    async fn check_epoch(&self, db: &mut PgConnection) -> Result<(), PageError> {
        if !sqlx::query_scalar::<_, bool>(
            "SELECT epoch::text=$1 FROM candle_source_identity WHERE id=1",
        )
        .bind(&self.epoch)
        .fetch_one(db)
        .await?
        {
            return Err(PageError::EpochChanged);
        }
        Ok(())
    }

    /// Register the dependency interval before reading, serialized with the raw writer trigger.
    pub async fn register(
        db: &mut PgConnection,
        job: &sqlx::postgres::PgRow,
        end: i64,
    ) -> Result<Self, PageError> {
        Self::register_kind(db, job, end, "history").await
    }

    async fn register_kind(
        db: &mut PgConnection,
        job: &sqlx::postgres::PgRow,
        end: i64,
        kind: &'static str,
    ) -> Result<Self, PageError> {
        let cursor: i64 = job.try_get("cursor_unix")?;
        let cp: serde_json::Value = job.try_get("checkpoint")?;
        let invalid = || Error::Protocol("invalid history page bounds or checkpoint".into());
        let mut from = cursor;
        for state in cp["accumulators"].as_object().ok_or_else(invalid)?.values() {
            from = from.min(state["openTimeUnix"].as_i64().ok_or_else(invalid)?);
        }
        if from < job.try_get::<i64, _>("effective_from_unix")?
            || (kind != "live" && end > job.try_get::<i64, _>("effective_to_unix")?)
            || end < cursor
            || from % 60 != 0
            || end % 60 != 0
        {
            return Err(invalid().into());
        }
        // Repair acknowledges the full span only after the last page.
        let end = if kind == "repair" {
            from = job.try_get("effective_from_unix")?;
            let ack_to = job.try_get::<i64, _>("to_unix")?;
            if cp["ackFrom"].as_i64() != Some(job.try_get("from_unix")?)
                || cp["ackTo"].as_i64() != Some(ack_to)
            {
                return Err(invalid().into());
            }
            end.max(ack_to)
        } else {
            end
        };
        let expected: Option<i64> = job.try_get("source_generation")?;
        let mut page = Self {
            repaired: None,
            kind,
            id: job.try_get("id")?,
            token: job.try_get("lease_token")?,
            instrument: job.try_get("instrument_id")?,
            epoch: job.try_get("source_epoch")?,
            generation: 0,
        };
        let mut tx = db.begin().await?;
        page.lock_owner(&mut tx, 716243922).await?;
        // Take the snapshot after lock_owner; a stale epoch must not wait on the fence.
        let (epoch_ok, current) = sqlx::query_as::<_, (bool, Option<i64>)>(
            "SELECT epoch::text=$1, CASE WHEN epoch::text=$1 THEN
                (SELECT generation FROM aggregation_fences WHERE job_id=$2::text::uuid FOR UPDATE)
             END FROM candle_source_identity WHERE id=1",
        )
        .bind(&page.epoch)
        .bind(&page.id)
        .fetch_one(&mut *tx)
        .await?;
        if !epoch_ok {
            return Err(PageError::EpochChanged);
        }
        if expected.is_some() && current != expected {
            if kind != "live" || current.is_none() || cp["live"]["phase"] != "fresh" {
                return Err(PageError::SourceChanged);
            }
            // Only a single missing minute in the open month can justify this shortcut.
            // The raw writer is excluded until registration; publication rechecks generation.
            let month = &cp["accumulators"]["1M"];
            let gap = month["dataThroughUnix"].as_i64().unwrap_or(from);
            if month["openTimeUnix"].as_i64() != Some(from)
                || gap < from
                || gap >= cursor
                || month["observedMinutes"].as_i64() != Some((cursor - from) / 60 - 1)
            {
                return Err(PageError::SourceChanged);
            }
            let row=sqlx::query("SELECT open_time,open::text,high::text,low::text,close::text,volume::text,quote_turnover::text
                FROM candles WHERE instrument_id=$1 AND open_time=to_timestamp($2)
                AND NOT EXISTS(SELECT FROM gap_verifications WHERE instrument_id=$1 AND kind='no_trade'
                    AND from_ts<to_timestamp($3) AND to_ts>=to_timestamp($4))")
                .bind(page.instrument).bind(gap as f64).bind(cursor as f64).bind(from as f64)
                .fetch_optional(&mut *tx).await?.ok_or(PageError::SourceChanged)?;
            let minute = super::Observation {
                instrument_id: page.instrument,
                open_time: row.try_get(0)?,
                open: row.try_get(1)?,
                high: row.try_get(2)?,
                low: row.try_get(3)?,
                close: row.try_get(4)?,
                volume: row.try_get(5)?,
                quote_turnover: row.try_get(6)?,
            };
            let frames: Vec<String> = job.try_get("timeframes")?;
            let calendar = crate::aggregation::HistoryCalendar::plan_live(
                &frames,
                job.try_get("from_unix")?,
                cursor,
                cursor,
                1,
                &cp,
            )
            .map_err(PageError::Invalid)?;
            page.repaired = calendar
                .fill_live_gap(&cp, &minute)
                .map_err(PageError::Invalid)?;
            if page.repaired.is_none() {
                return Err(PageError::SourceChanged);
            }
        }
        page.generation=sqlx::query_scalar("INSERT INTO aggregation_fences(job_id,instrument_id,from_unix,to_unix) VALUES($1::text::uuid,$2,$3,$4)
            ON CONFLICT(job_id) DO UPDATE SET from_unix=excluded.from_unix,to_unix=excluded.to_unix RETURNING generation")
            .bind(&page.id).bind(page.instrument).bind(from).bind(end).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        Ok(page)
    }

    /// Publish and checkpoint only inside the returned transaction, holding both row locks.
    pub async fn publication(
        self,
        db: &mut PgConnection,
    ) -> Result<(Transaction<'_, Postgres>, i64), PageError> {
        let mut tx = db.begin().await?;
        self.lock_owner(&mut tx, 716243923).await?;
        let current = sqlx::query_scalar::<_, i64>(
            "SELECT generation FROM aggregation_fences WHERE job_id=$1::text::uuid FOR UPDATE",
        )
        .bind(&self.id)
        .fetch_optional(&mut *tx)
        .await?;
        if current != Some(self.generation) {
            return Err(PageError::SourceChanged);
        }
        self.check_epoch(&mut tx).await?;
        Ok((tx, self.generation))
    }
}

pub(super) async fn advance(
    pool: &sqlx::PgPool,
    only: Option<i32>,
    limits: &Limits,
) -> Result<(), Error> {
    let page=sqlx::query_as::<_,(i32,i32)>("SELECT i.plan_id,i.instrument_id FROM backfill_plan_items i
        JOIN backfill_plans p ON p.id=i.plan_id LEFT JOIN backfill_jobs r ON r.id=i.job_id
        WHERE ($1::int IS NULL OR p.id=$1) AND p.workflow_version=1 AND p.status<>'cancelled'
        AND i.status='enqueued' AND i.aggregation_job_id IS NULL AND (i.raw_ready OR r.status='done')
        AND i.aggregation_status IN ('waiting_raw','pending','throttled')
        ORDER BY i.updated_at,i.plan_id,i.instrument_id LIMIT 64").bind(only).fetch_all(pool).await?;
    for (plan, id) in page {
        let mut tx = pool.begin().await?;
        // All smaller frames fit inside UTC days. Only weeks and months can cross each other.
        let Some((from,to,lo,hi))=sqlx::query_as::<_,(i64,i64,i64,i64)>("SELECT extract(epoch FROM from_ts)::bigint,extract(epoch FROM to_ts)::bigint+60,
            extract(epoch FROM least(date_trunc('week',from_ts AT TIME ZONE 'UTC'),date_trunc('month',from_ts AT TIME ZONE 'UTC')))::bigint,
            extract(epoch FROM greatest(date_trunc('week',to_ts AT TIME ZONE 'UTC')+interval '1 week',date_trunc('month',to_ts AT TIME ZONE 'UTC')+interval '1 month'))::bigint
            FROM backfill_plans WHERE id=$1 AND workflow_version=1 AND status<>'cancelled' FOR UPDATE")
            .bind(plan).fetch_optional(&mut *tx).await? else{continue};
        if sqlx::query("SELECT 1 FROM backfill_plan_items WHERE plan_id=$1 AND instrument_id=$2 AND status='enqueued' AND aggregation_job_id IS NULL FOR UPDATE").bind(plan).bind(id).fetch_optional(&mut *tx).await?.is_none(){continue;}
        let key = format!("backfill-plan:{plan}:instrument:{id}:all-v1");
        let hash = format!(
            "{:x}",
            Sha256::digest(serde_json::json!([id, FRAMES, from, to]).to_string())
        );
        sqlx::query("SELECT pg_advisory_xact_lock(716243921)")
            .execute(&mut *tx)
            .await?;
        let mut job = None;
        let mut status = "pending";
        let mut error = None;
        if from < 0 || from >= to || to > 4102444800 || from % 60 != 0 || to % 60 != 0 {
            status = "failed";
            error = Some(String::from("invalid_range"));
        } else if let Some((existing, same)) = sqlx::query_as::<_, (String, bool)>(
            "SELECT id::text,request_hash=$2 FROM aggregation_jobs WHERE idempotency_key=$1",
        )
        .bind(&key)
        .bind(&hash)
        .fetch_optional(&mut *tx)
        .await?
        {
            if same {
                job = Some(existing)
            } else {
                status = "failed";
                error = Some(String::from("idempotency_conflict"));
            }
        } else if let Some(reason) = history_rejection(&mut tx, id, (hi - lo) / 60, limits).await? {
            status = "throttled";
            error = Some(reason);
        } else {
            job = Some(
                insert_history(&mut tx, id, &key, &hash, &FRAMES[..], from..to, lo..hi).await?,
            );
        }
        sqlx::query("UPDATE backfill_plan_items SET raw_ready=true,aggregation_job_id=$3::text::uuid,aggregation_status=$4,aggregation_error=$5,updated_at=statement_timestamp() WHERE plan_id=$1 AND instrument_id=$2")
            .bind(plan).bind(id).bind(job).bind(status).bind(error).execute(&mut *tx).await?;
        tx.commit().await?;
    }
    Ok(())
}

pub async fn insert_history(
    tx: &mut Transaction<'_, Postgres>,
    id: i32,
    key: &str,
    hash: &str,
    frames: &[&str],
    requested: std::ops::Range<i64>,
    effective: std::ops::Range<i64>,
) -> Result<String, Error> {
    let job=sqlx::query_scalar("INSERT INTO aggregation_jobs(id,instrument_id,kind,idempotency_key,request_hash,timeframes,from_unix,to_unix,effective_from_unix,effective_to_unix,cursor_unix,source_epoch)
        SELECT gen_random_uuid(),$1,'history',$2,$3,$4,$5,$6,$7,$8,$7,epoch FROM candle_source_identity WHERE id=1 RETURNING id::text")
        .bind(id).bind(key).bind(hash).bind(frames).bind(requested.start).bind(requested.end).bind(effective.start).bind(effective.end).fetch_one(&mut **tx).await?;
    sqlx::query("INSERT INTO aggregation_targets(instrument_id,timeframe,enabled) SELECT $1,unnest($2::text[]),false ON CONFLICT(instrument_id,timeframe) DO NOTHING").bind(id).bind(frames).execute(&mut **tx).await?;
    Ok(job)
}

/// Call after taking the shared admission lock and checking the idempotency key.
/// Keep that transaction through insertion so capacity cannot be spent twice.
pub async fn history_rejection(
    tx: &mut Transaction<'_, Postgres>,
    instrument: i32,
    minutes: i64,
    limits: &Limits,
) -> Result<Option<String>, Error> {
    sqlx::query_scalar(include_str!("history_capacity.sql"))
        .bind(instrument)
        .bind(minutes)
        .bind(limits.jobs)
        .bind(limits.live_reserve)
        .bind(limits.minutes)
        .bind(limits.bytes)
        .bind(limits.raw_reserve)
        .bind(limits.targets)
        .bind(limits.page_size)
        .fetch_one(&mut **tx)
        .await
}
