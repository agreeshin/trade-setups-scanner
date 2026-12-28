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
    let gaps = {
        let mut db = pool.acquire().await.map_err(ListingError::Persistence)?;
        missing_ranges(&mut db, id, range.0, range.1)
            .await
            .map_err(ListingError::Persistence)?
    };
    let mut pending = None;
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
        let mut db = pool.acquire().await.map_err(ListingError::Persistence)?;
        insert_candle_batch(&mut db, &rows, None)
            .await
            .map_err(ListingError::Persistence)?;
        let minute = TimeDelta::minutes(1);
        let cutoff =
            DateTime::from_timestamp((Utc::now().timestamp().div_euclid(60) - 3) * 60, 0).unwrap();
        // Recheck after the write so concurrent live arrivals are not marked no_trade.
        let mut starts = Vec::new();
        let mut ends = Vec::new();
        for (start, end) in missing_ranges(&mut db, id, from, to)
            .await
            .map_err(ListingError::Persistence)?
        {
            if end > cutoff {
                pending.get_or_insert(start.max(cutoff + minute));
            }
            if start <= cutoff {
                starts.push(start);
                ends.push(end.min(cutoff));
            }
        }
        if !starts.is_empty() {
            sqlx::query("INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,kind,source)
                SELECT $1,a,b,'no_trade','download' FROM unnest($2::timestamptz[],$3::timestamptz[]) t(a,b)")
                .bind(id).bind(starts).bind(ends).execute(&mut *db).await.map_err(ListingError::Persistence)?;
        }
    }
    Ok(pending)
}
