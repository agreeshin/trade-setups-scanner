pub mod aggregation;
pub mod backfill;
pub mod instruments;
pub mod read;
pub mod summaries;
pub mod targets;

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use chrono::{DateTime, Datelike, Months, NaiveDate, Utc};
use serde::Serialize;
use sqlx::{Connection, Error, PgConnection, types::Json};

// One day of backfill. Fresh batches have a smaller admission budget.
pub const MAX_BATCH_ROWS: usize = 1440;

#[derive(Clone, Debug, Serialize)]
pub struct Observation {
    pub instrument_id: i32,
    pub open_time: DateTime<Utc>,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub quote_turnover: String,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct InsertResult {
    pub inserted: usize,
    pub conflicting: usize,
}

pub fn valid_decimal(value: &str) -> bool {
    value.len() <= 128 && decimal_digits(value)
}

pub(crate) fn decimal_digits(value: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    match value.split_once('.') {
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => digits(value),
    }
}

async fn ensure_partitions(
    db: &mut PgConnection,
    first: NaiveDate,
    last: NaiveDate,
) -> Result<(), Error> {
    let missing = sqlx::query_scalar::<_, NaiveDate>(
        "SELECT m::date FROM generate_series(date_trunc('month', $1::date::timestamp),
            date_trunc('month', $2::date::timestamp), interval '1 month') m
         WHERE to_regclass(to_char(m, '\"candles_\"YYYY_MM')) IS NULL ORDER BY m",
    )
    .bind(first)
    .bind(last)
    .fetch_all(&mut *db)
    .await?;
    if !missing.is_empty() {
        // Shared with the TS partition creator; never upgrade the parent lock after inserting.
        sqlx::query("SELECT pg_advisory_xact_lock(72423414)")
            .execute(&mut *db)
            .await?;
        for month in missing {
            let next = month + Months::new(1);
            let ddl = format!(
                "CREATE TABLE IF NOT EXISTS candles_{} PARTITION OF candles
                 FOR VALUES FROM ('{month} 00:00:00+00') TO ('{next} 00:00:00+00')",
                month.format("%Y_%m")
            );
            sqlx::query(&ddl)
                .persistent(false)
                .execute(&mut *db)
                .await?;
        }
    }
    Ok(())
}

/// Input order chooses the first value. Watermark locks serialize WS, REST and repair.
/// A caller already in a transaction retains ownership of its outer commit.
pub async fn insert_candle_batch(
    db: &mut PgConnection,
    rows: &[Observation],
    timeout_ms: Option<u32>,
) -> Result<InsertResult, Error> {
    insert_batch(db, rows, timeout_ms, None).await
}

pub(crate) async fn insert_batch(
    db: &mut PgConnection,
    rows: &[Observation],
    timeout_ms: Option<u32>,
    rest_target: Option<(i32, &str)>,
) -> Result<InsertResult, Error> {
    let Some(first) = rows.first() else {
        return Ok(InsertResult::default());
    };
    if rows.len() > MAX_BATCH_ROWS {
        return Err(Error::InvalidArgument(
            "candle batch exceeds one page".into(),
        ));
    }
    let mut canonical = BTreeMap::new();
    let mut latest = BTreeMap::new();
    let mut from = first.open_time;
    let mut to = from;
    for row in rows {
        let at = row.open_time;
        if at.timestamp() % 60 != 0
            || at.timestamp_subsec_nanos() != 0
            || !(1970..=9998).contains(&at.year())
        {
            return Err(Error::InvalidArgument("invalid candle minute".into()));
        }
        if ![
            &row.open,
            &row.high,
            &row.low,
            &row.close,
            &row.volume,
            &row.quote_turnover,
        ]
        .into_iter()
        .all(|v| valid_decimal(v))
        {
            return Err(Error::InvalidArgument("invalid candle decimal".into()));
        }
        from = from.min(at);
        to = to.max(at);
        canonical.entry((row.instrument_id, at)).or_insert(row);
        let max = latest.entry(row.instrument_id).or_insert(at);
        *max = (*max).max(at);
    }
    let (ids, times): (Vec<_>, Vec<_>) = latest.into_iter().unzip();
    let ordered: Vec<_> = canonical.into_values().collect();
    let mut tx = db.begin().await?;
    let start = Instant::now();
    let check_deadline = || {
        if timeout_ms.is_some_and(|ms| start.elapsed() >= Duration::from_millis(ms.into())) {
            Err(Error::Protocol(
                "candle batch transaction deadline exceeded".into(),
            ))
        } else {
            Ok(())
        }
    };
    if let Some(ms) = timeout_ms {
        check_deadline()?;
        sqlx::query(
            "SELECT set_config('statement_timeout',$1,true), set_config('lock_timeout',$1,true),
                     set_config('idle_in_transaction_session_timeout',$1,true)",
        )
        .bind(ms.to_string())
        .execute(&mut *tx)
        .await?;
    }
    ensure_partitions(&mut tx, from.date_naive(), to.date_naive()).await?;
    check_deadline()?;
    sqlx::query(include_str!("storage/ensure_watermarks.sql"))
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
    check_deadline()?;
    let locked = sqlx::query_scalar::<_, i32>(
        "SELECT w.instrument_id FROM instrument_watermarks w JOIN candle_insert_heads USING(instrument_id)
         WHERE w.instrument_id=ANY($1) ORDER BY w.instrument_id FOR UPDATE OF w",
    ).bind(&ids).fetch_all(&mut *tx).await?;
    if locked != ids {
        return Err(Error::Protocol(
            "missing candle watermark or insert head".into(),
        ));
    }
    // REST and WS must both lock watermarks before collection targets.
    if let Some((id, symbol)) = rest_target {
        if ids != [id] {
            return Err(Error::Protocol("unexpected REST batch instrument".into()));
        }
        let active = sqlx::query_scalar::<_, i32>(
            "SELECT i.id FROM collection_targets t JOIN instruments i ON i.id=t.instrument_id
             JOIN exchanges e ON e.id=i.exchange_id WHERE t.enabled AND i.status='active' AND i.category='linear'
             AND e.code='bybit' AND i.id=$1 AND i.symbol=$2 FOR SHARE OF t,i",
        ).bind(id).bind(symbol).fetch_optional(&mut *tx).await?;
        if active.is_none() {
            tx.rollback().await?;
            return Ok(InsertResult::default());
        }
    }
    check_deadline()?;
    let (inserted, changed, logged, covered) =
        sqlx::query_as::<_, (i64, i64, i64, i64)>(include_str!("storage/insert.sql"))
            .bind(Json(&ordered))
            .fetch_one(&mut *tx)
            .await?;
    if changed != logged || changed != covered {
        return Err(Error::Protocol(
            "incomplete candle journal or coverage".into(),
        ));
    }
    check_deadline()?;
    // The usual all-new batch needs no second read. Otherwise use a fresh READ COMMITTED snapshot.
    let conflicting = if inserted as usize == rows.len() {
        0
    } else {
        let (found, conflicts) =
            sqlx::query_as::<_, (i64, i64)>(include_str!("storage/conflicts.sql"))
                .bind(Json(rows))
                .fetch_one(&mut *tx)
                .await?;
        if found as usize != rows.len() {
            return Err(Error::Protocol(
                "canonical candle missing after insertion".into(),
            ));
        }
        check_deadline()?;
        conflicts as usize
    };
    sqlx::query(
        "WITH latest AS (SELECT * FROM unnest($1::integer[], $2::timestamptz[]) AS k(id,at)),
         advanced AS (
            UPDATE instrument_watermarks w SET latest_open_time=k.at, latest_received_at=statement_timestamp()
            FROM latest k WHERE w.instrument_id=k.id AND (w.latest_open_time IS NULL OR w.latest_open_time < k.at)
         ) UPDATE collection_targets t SET last_collected_ts=k.at FROM latest k
           WHERE t.instrument_id=k.id AND (t.last_collected_ts IS NULL OR t.last_collected_ts < k.at)",
    ).bind(&ids).bind(&times).execute(&mut *tx).await?;
    check_deadline()?;
    tx.commit().await?;
    Ok(InsertResult {
        inserted: inserted as usize,
        conflicting,
    })
}
