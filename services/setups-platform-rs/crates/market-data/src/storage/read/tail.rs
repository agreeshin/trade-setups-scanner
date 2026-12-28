use super::{Candle, Guard, GuardInput, Snapshot, decode_candle};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Error;
use std::collections::{BTreeMap, BTreeSet};

const MAX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TailQuery {
    pub instrument_ids: Vec<i32>,
    pub from_unix: i64,
    pub to_unix: i64,
    #[serde(default)]
    pub read_guards: Vec<GuardInput>,
}

#[derive(Debug)]
pub enum TailError {
    Invalid,
    TooLarge,
    TooManyItems,
    Database(Error),
    Encoding(serde_json::Error),
}

impl From<Error> for TailError {
    fn from(error: Error) -> Self {
        match error {
            Error::InvalidArgument(_) => Self::Invalid,
            other => Self::Database(other),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Range {
    from_unix: i64,
    to_unix: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Instrument {
    instrument_id: i32,
    status: &'static str,
    earliest_stored_open_time_unix: Option<i64>,
    latest_stored_open_time_unix: Option<i64>,
    contiguous_through_open_time_unix: Option<i64>,
    candles: Vec<Candle>,
    missing_ranges: Vec<Range>,
    #[serde(skip_serializing_if = "Option::is_none")]
    read_guard: Option<Guard>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Tail {
    checked_at: String,
    instruments: Vec<Instrument>,
}

impl Snapshot<'_> {
    /// Return the exact checked JSON bytes so HTTP need not serialize the batch twice.
    pub async fn tail_batch(&mut self, query: &TailQuery) -> Result<Vec<u8>, TailError> {
        let ids = &query.instrument_ids;
        let (lo, hi) = (query.from_unix, query.to_unix);
        if !(1..=200).contains(&ids.len())
            || query.read_guards.len() > ids.len()
            || lo < -62_135_596_800
            || hi > 253_402_300_740
            || lo >= hi
            || hi - lo > 1800
            || lo % 60 != 0
            || hi % 60 != 0
        {
            return Err(TailError::Invalid);
        }
        let mut requested = BTreeSet::new();
        if ids.iter().any(|&id| id <= 0 || !requested.insert(id))
            || query
                .read_guards
                .iter()
                .any(|g| !requested.remove(&g.instrument_id))
        {
            return Err(TailError::Invalid);
        }
        let from = DateTime::<Utc>::from_timestamp(lo, 0).ok_or(TailError::Invalid)?;
        let to = DateTime::<Utc>::from_timestamp(hi, 0).ok_or(TailError::Invalid)?;
        // Legacy imports may exceed today's decimal length bound. Check before transfer.
        let (bytes,checked): (i64,DateTime<Utc>)=sqlx::query_as(
            "SELECT coalesce(sum(octet_length(open::text)+octet_length(high::text)+octet_length(low::text)
              +octet_length(close::text)+octet_length(volume::text)+octet_length(quote_turnover::text)
              +octet_length(to_json(source)::text)+256),0)+262144,statement_timestamp()
             FROM candles WHERE instrument_id=ANY($1) AND open_time >= $2 AND open_time < $3"
        ).bind(ids).bind(from).bind(to).fetch_one(&mut *self.0).await?;
        if bytes > MAX_BYTES as i64 {
            return Err(TailError::TooLarge);
        }
        let mut guards = self.guards(&query.read_guards).await?;
        let metadata=sqlx::query_as::<_,(i32,Option<DateTime<Utc>>,Option<DateTime<Utc>>)>(
            "SELECT i.id,
              (SELECT open_time FROM candles WHERE instrument_id=i.id ORDER BY open_time LIMIT 1),
              coalesce(w.latest_open_time,(SELECT open_time FROM candles WHERE instrument_id=i.id ORDER BY open_time DESC LIMIT 1))
             FROM instruments i LEFT JOIN instrument_watermarks w ON w.instrument_id=i.id WHERE i.id=ANY($1)"
        ).bind(ids).fetch_all(&mut *self.0).await?;
        let mut known = BTreeMap::new();
        for (id, first, last) in metadata {
            known.insert(id, (first, last));
        }
        let rows=sqlx::query(
            "SELECT instrument_id,open_time,open::text,high::text,low::text,close::text,volume::text,quote_turnover::text,source
             FROM candles WHERE instrument_id=ANY($1) AND open_time >= $2 AND open_time < $3
             ORDER BY instrument_id,open_time LIMIT 6001"
        ).bind(ids).bind(from).bind(to).try_map(decode_candle).fetch_all(&mut *self.0).await?;
        if rows.len() > 6000 {
            return Err(TailError::TooManyItems);
        }
        let mut grouped = BTreeMap::<i32, Vec<Candle>>::new();
        for row in rows {
            grouped.entry(row.instrument_id).or_default().push(row);
        }
        let mut instruments = Vec::with_capacity(ids.len());
        for &id in ids {
            let info = known.remove(&id);
            let (first, last) = info.unwrap_or_default();
            let candles = grouped.remove(&id).unwrap_or_default();
            let mut cursor = lo;
            let mut contiguous = None;
            let mut missing = Vec::new();
            for candle in &candles {
                let at = candle.open_time_unix;
                if at > cursor {
                    missing.push(Range {
                        from_unix: cursor,
                        to_unix: at,
                    });
                }
                if missing.is_empty() {
                    contiguous = Some(at);
                }
                cursor = at + 60;
            }
            if cursor < hi {
                missing.push(Range {
                    from_unix: cursor,
                    to_unix: hi,
                });
            }
            instruments.push(Instrument {
                instrument_id: id,
                status: if info.is_some() { "known" } else { "not_found" },
                earliest_stored_open_time_unix: first.map(|t| t.timestamp()),
                latest_stored_open_time_unix: last.map(|t| t.timestamp()),
                contiguous_through_open_time_unix: contiguous,
                candles,
                missing_ranges: missing,
                read_guard: guards.remove(&id),
            });
        }
        let body = serde_json::to_vec(&Tail {
            checked_at: checked.to_rfc3339_opts(SecondsFormat::Millis, true),
            instruments,
        })
        .map_err(TailError::Encoding)?;
        if body.len() > MAX_BYTES {
            return Err(TailError::TooLarge);
        }
        Ok(body)
    }
}
