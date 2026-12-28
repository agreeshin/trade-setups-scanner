use crate::{
    bybit::{
        ListingError,
        gate::{Gate, Priority},
        minutes::{self, Window},
    },
    storage::{backfill::missing_ranges, insert_candle_batch},
};
use chrono::{DateTime, TimeDelta, Utc};
use sqlx::PgPool;

#[derive(Debug)]
pub enum RepairError {
    NoHistory,
    SymbolUnavailable,
    Database(sqlx::Error),
    Exchange(ListingError),
}

pub async fn checked_gaps(
    pool: &PgPool,
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    id: i32,
) -> Result<Vec<(DateTime<Utc>, DateTime<Utc>)>, RepairError> {
    let (symbol,first,last)=sqlx::query_as::<_,(String,DateTime<Utc>,DateTime<Utc>)>(
        "SELECT i.symbol,b.first_ts,b.last_ts FROM instruments i CROSS JOIN LATERAL
         (SELECT min(open_time) first_ts,max(open_time) last_ts FROM candles WHERE instrument_id=i.id) b
         WHERE i.id=$1 AND b.first_ts IS NOT NULL")
        .bind(id).fetch_optional(pool).await.map_err(RepairError::Database)?.ok_or(RepairError::NoHistory)?;
    // An empty response for known history cannot establish absence of trading.
    let bars = minutes::fetch(
        client,
        base,
        gate,
        Some(pool),
        Window {
            symbol: &symbol,
            instrument_id: id,
            start_ms: first.timestamp_millis(),
            end_ms: last.min(first + TimeDelta::minutes(719)).timestamp_millis(),
            priority: Priority::History,
            attempts: 6,
        },
    )
    .await
    .map_err(RepairError::Exchange)?;
    if bars.is_empty() {
        return Err(RepairError::SymbolUnavailable);
    }
    let mut db = pool.acquire().await.map_err(RepairError::Database)?;
    crate::storage::backfill::internal_gaps(&mut db, id)
        .await
        .map_err(RepairError::Database)
}

// Keep the session lock out of the idle pool, including on startup failure.
pub async fn start(
    pool: &PgPool,
) -> Result<sqlx::pool::PoolConnection<sqlx::Postgres>, sqlx::Error> {
    let mut owner = pool.acquire().await?;
    owner.close_on_drop();
    if !sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock(72423415)")
        .fetch_one(&mut *owner)
        .await?
    {
        return Err(sqlx::Error::Protocol(
            "backfill worker already active".into(),
        ));
    }
    let recovered = recover_running(pool).await?;
    eprintln!("backfill started recovered={recovered}");
    Ok(owner)
}

pub async fn worker(
    pool: &PgPool,
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    owner: &mut sqlx::PgConnection,
    mut stop: tokio::sync::watch::Receiver<()>,
    pressure: &crate::bybit::websocket::Pressure,
) -> Result<(), sqlx::Error> {
    use sqlx::Connection;
    let mut pulse = tokio::time::interval(std::time::Duration::from_secs(30));
    pulse.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {biased; _=stop.changed()=>break, _=pulse.tick()=>{}}
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(25);
        while stop.has_changed().is_ok() && tokio::time::Instant::now() < deadline {
            owner.ping().await?;
            match run_gap_once(pool, client, base, gate, &stop, pressure).await {
                Ok(true) => continue,
                Ok(false) => break,
                Err(e) => {
                    eprintln!("gap_repair_failed: {e}");
                    break;
                }
            }
        }
        while stop.has_changed().is_ok() {
            owner.ping().await?;
            match run_once(pool, client, base, gate, || {
                stop.has_changed().is_ok() && pressure.allows_history()
            })
            .await
            {
                Ok(true) => continue,
                Ok(false) => break,
                Err(e) => {
                    eprintln!("history_drain_failed: {e}");
                    break;
                }
            }
        }
    }
    Ok(())
}

/// Only at exclusive ingest startup, before any worker can claim a job.
pub async fn recover_running(pool: &PgPool) -> Result<u64, sqlx::Error> {
    Ok(
        sqlx::query("UPDATE backfill_jobs SET status='queued' WHERE status='running'")
            .execute(pool)
            .await?
            .rows_affected(),
    )
}

/// Process at most one job. Do not retain a pool connection across exchange I/O.
pub async fn run_once(
    pool: &PgPool,
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    can_run: impl Fn() -> bool,
) -> Result<bool, sqlx::Error> {
    use crate::bybit::gate::AdmissionError;
    use crate::storage::backfill::{Claim, claim_backfill};
    let claim = {
        let mut db = pool.acquire().await?;
        claim_backfill(&mut db, can_run()).await?
    };
    let (id, instrument, symbol, mut next, end) = match claim {
        None => return Ok(false),
        Some(Claim::Cancelled(_)) => return Ok(true),
        Some(Claim::Running {
            id,
            instrument_id,
            symbol,
            next,
            end,
        }) => (id, instrument_id, symbol, next, end),
    };
    let minute = TimeDelta::minutes(1);
    let mut pending = None;
    let mut failures = 0;
    let mut stopped = false;
    loop {
        let paused = stopped || !can_run();
        if paused {
            sqlx::query("UPDATE backfill_jobs SET status='queued',updated_at=statement_timestamp() WHERE id=$1 AND status='running'").bind(id).execute(pool).await?;
            return Ok(false);
        }
        if next > end {
            break;
        }
        let running =
            sqlx::query_scalar::<_, bool>("SELECT status='running' FROM backfill_jobs WHERE id=$1")
                .bind(id)
                .fetch_one(pool)
                .await?;
        if !running {
            break;
        }
        let last = end.min(next + TimeDelta::minutes(crate::storage::MAX_BATCH_ROWS as i64 - 1));
        match download_chunk(pool, client, base, gate, instrument, &symbol, (next, last)).await {
            Ok(lag) => {
                pending = pending.or(lag);
                failures = 0;
                let updated=sqlx::query("UPDATE backfill_jobs SET checkpoint_ts=$2,updated_at=statement_timestamp() WHERE id=$1 AND status='running'").bind(id).bind(last).execute(pool).await?;
                if updated.rows_affected() == 0 {
                    break;
                }
                next = last + minute;
            }
            Err(ListingError::Admission(AdmissionError::Stopped)) => stopped = true,
            Err(error) => {
                failures += 1;
                if failures > 3 {
                    let error = match error {
                        ListingError::Transport(e) => ListingError::Transport(e.without_url()),
                        other => other,
                    };
                    let message: String = format!("{error:?}").chars().take(512).collect();
                    let updated=sqlx::query("UPDATE backfill_jobs SET status='failed',error=$2,updated_at=statement_timestamp() WHERE id=$1 AND status='running'").bind(id).bind(message).execute(pool).await?;
                    if updated.rows_affected() != 0 {
                        return Ok(true);
                    }
                    break;
                }
            }
        }
    }
    let mut tx = pool.begin().await?;
    let done=sqlx::query_as::<_,(DateTime<Utc>,bool)>("UPDATE backfill_jobs SET status='done',checkpoint_ts=to_ts,updated_at=statement_timestamp() WHERE id=$1 AND status='running' AND checkpoint_ts=to_ts RETURNING from_ts,'continuous'=ANY(requested_by)").bind(id).fetch_optional(&mut *tx).await?;
    if let Some((from, true)) = done {
        // Also recover publication lag after a restart between checkpoint and completion.
        let recent = missing_ranges(&mut tx, instrument, from.max(end - minute), end).await?;
        let tail = pending
            .into_iter()
            .chain(recent.first().map(|r| r.0))
            .min()
            .unwrap_or(end + minute);
        sqlx::query("UPDATE collection_targets SET tail_next_ts=$2 WHERE instrument_id=$1 AND tail_next_ts BETWEEN $3 AND $4").bind(instrument).bind(tail).bind(from).bind(end).execute(&mut *tx).await?;
    } else if done.is_none() {
        sqlx::query("UPDATE backfill_jobs SET status='cancelled',updated_at=statement_timestamp() WHERE id=$1 AND status='cancel_requested' AND cardinality(requested_by)=0").bind(id).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(true)
}

#[derive(Default, Debug)]
pub struct RepairPage {
    more: bool,
    pub filled: usize,
    pub verified: i64,
    pub pending: Option<DateTime<Utc>>,
}

async fn repair_page(
    pool: &PgPool,
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    id: i32,
    job: i32,
    can_run: impl Fn() -> bool,
) -> Result<Option<RepairPage>, RepairError> {
    let gaps = checked_gaps(pool, client, base, gate, id).await?;
    if gaps.is_empty() {
        return Ok(None);
    }
    let symbol: String = sqlx::query_scalar("SELECT symbol FROM instruments WHERE id=$1")
        .bind(id)
        .fetch_one(pool)
        .await
        .map_err(RepairError::Database)?;
    let mut total = RepairPage::default();
    let mut budget = 200_000i64;
    // A full selection may hide further gaps. Recheck before declaring completion.
    total.more = gaps.len() == crate::storage::backfill::GAP_LIMIT;
    for (mut from, to) in gaps {
        if budget == 0 {
            total.more = true;
            break;
        }
        let length = ((to - from).num_minutes() + 1).min(budget);
        let end = from + TimeDelta::minutes(length - 1);
        while from <= end {
            if !can_run() {
                total.more = true;
                return Ok(Some(total));
            }
            let last =
                end.min(from + TimeDelta::minutes(crate::storage::MAX_BATCH_ROWS as i64 - 1));
            let page = fill_page(
                pool,
                client,
                base,
                gate,
                (id, &symbol),
                (from, last),
                Some((job, last == end)),
            )
            .await
            .map_err(RepairError::Exchange)?;
            total.pending = total.pending.or(page.pending);
            from = last + TimeDelta::minutes(1);
        }
        budget -= length;
        total.more |= end < to;
    }
    Ok(Some(total))
}

/// Single exclusive ingest owner. Resume unfinished pages before newer jobs.
pub async fn run_gap_once(
    pool: &PgPool,
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    stop: &tokio::sync::watch::Receiver<()>,
    pressure: &crate::bybit::websocket::Pressure,
) -> Result<bool, sqlx::Error> {
    let allowed = || matches!(stop.has_changed(), Ok(false)) && pressure.allows_history();
    if !allowed() {
        return Ok(false);
    }
    let Some((job,id))=sqlx::query_as::<_,(i32,i32)>("UPDATE gap_repair_jobs SET status='running',updated_at=statement_timestamp()
        WHERE id=(SELECT id FROM gap_repair_jobs WHERE status IN ('queued','running') ORDER BY id LIMIT 1 FOR UPDATE)
        RETURNING id,instrument_id").fetch_optional(pool).await? else{return Ok(false)};
    let result = repair_page(pool, client, base, gate, id, job, allowed).await;
    let (status, error) = match result {
        Ok(Some(page)) => {
            let status = if page.pending.is_some()
                || (page.more && !matches!(stop.has_changed(), Ok(false)))
            {
                "queued"
            } else if page.more {
                "running"
            } else {
                "done"
            };
            (status, None)
        }
        Ok(None) => ("done", None),
        Err(_) if !matches!(stop.has_changed(), Ok(false)) => ("queued", None),
        Err(reason) => {
            let message = match reason {
                RepairError::NoHistory => "no stored history to anchor the repair",
                RepairError::SymbolUnavailable => {
                    "exchange returned no candles for a range already stored; symbol unavailable"
                }
                RepairError::Database(_) | RepairError::Exchange(ListingError::Persistence(_)) => {
                    "gap repair database failure"
                }
                RepairError::Exchange(_) => "gap repair exchange request failed",
            };
            ("failed", Some(message))
        }
    };
    sqlx::query("UPDATE gap_repair_jobs SET status=$2,error=$3,updated_at=statement_timestamp() WHERE id=$1")
        .bind(job).bind(status).bind(error).execute(pool).await?;
    Ok(status != "queued" && allowed())
}

/// Returns the first minute still awaiting exchange publication, not a job checkpoint.
pub async fn download_chunk(
    pool: &PgPool,
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    id: i32,
    symbol: &str,
    range: (DateTime<Utc>, DateTime<Utc>),
) -> Result<Option<DateTime<Utc>>, ListingError> {
    Ok(
        fill_page(pool, client, base, gate, (id, symbol), range, None)
            .await?
            .pending,
    )
}

async fn fill_page(
    pool: &PgPool,
    client: &reqwest::Client,
    base: &reqwest::Url,
    gate: &Gate,
    (id, symbol): (i32, &str),
    range: (DateTime<Utc>, DateTime<Utc>),
    repair: Option<(i32, bool)>,
) -> Result<RepairPage, ListingError> {
    let gaps = {
        let mut db = pool.acquire().await.map_err(ListingError::Persistence)?;
        missing_ranges(&mut db, id, range.0, range.1)
            .await
            .map_err(ListingError::Persistence)?
    };
    let mut page = RepairPage::default();
    let mut batch = Vec::new();
    for (from, to) in gaps {
        let rows = minutes::fetch(
            client,
            base,
            gate,
            Some(pool),
            Window {
                symbol,
                instrument_id: id,
                start_ms: from.timestamp_millis(),
                end_ms: to.timestamp_millis(),
                priority: Priority::History,
                attempts: 6,
            },
        )
        .await?;
        if repair.is_some() {
            batch.extend(rows);
            continue;
        }
        let mut db = pool.acquire().await.map_err(ListingError::Persistence)?;
        persist_range(&mut db, id, (from, to), &rows, "download", &mut page).await?;
    }
    if let Some((job, complete)) = repair {
        // All HTTP reads precede this transaction; a repair page holds at most MAX_BATCH_ROWS.
        let mut tx = pool.begin().await.map_err(ListingError::Persistence)?;
        persist_range(&mut tx, id, range, &batch, "repair", &mut page).await?;
        sqlx::query_scalar::<_,i32>("UPDATE gap_repair_jobs SET gaps_processed=gaps_processed+$2,
            filled_minutes=filled_minutes+$3,verified_minutes=verified_minutes+$4,
            updated_at=statement_timestamp() WHERE id=$1 AND status='running' AND instrument_id=$5 RETURNING id")
            .bind(job).bind(i32::from(complete)).bind(page.filled as i32).bind(page.verified as i32).bind(id)
            .fetch_one(&mut *tx).await.map_err(ListingError::Persistence)?;
        tx.commit().await.map_err(ListingError::Persistence)?;
    }
    Ok(page)
}

async fn persist_range(
    db: &mut sqlx::PgConnection,
    id: i32,
    (from, to): (DateTime<Utc>, DateTime<Utc>),
    rows: &[crate::storage::Observation],
    source: &str,
    page: &mut RepairPage,
) -> Result<(), ListingError> {
    page.filled += insert_candle_batch(db, rows, None)
        .await
        .map_err(ListingError::Persistence)?
        .inserted;
    let minute = TimeDelta::minutes(1);
    let cutoff =
        DateTime::from_timestamp((Utc::now().timestamp().div_euclid(60) - 3) * 60, 0).unwrap();
    // Recheck after the write so concurrent live arrivals are not marked no_trade.
    let mut starts = Vec::new();
    let mut ends = Vec::new();
    for (start, end) in missing_ranges(db, id, from, to)
        .await
        .map_err(ListingError::Persistence)?
    {
        if end > cutoff {
            page.pending.get_or_insert(start.max(cutoff + minute));
        }
        if start <= cutoff {
            page.verified += (end.min(cutoff) - start).num_minutes() + 1;
            starts.push(start);
            ends.push(end.min(cutoff));
        }
    }
    if !starts.is_empty() {
        sqlx::query("INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,kind,source)
                SELECT $1,a,b,'no_trade',$4 FROM unnest($2::timestamptz[],$3::timestamptz[]) t(a,b)")
                .bind(id).bind(starts).bind(ends).bind(source).execute(&mut *db).await.map_err(ListingError::Persistence)?;
    }
    Ok(())
}
