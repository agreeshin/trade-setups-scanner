pub mod coverage;
pub mod tail;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, Error, PgConnection, Postgres, Row, Transaction, types::Json};
use std::collections::BTreeMap;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Candle {
    pub instrument_id: i32,
    pub open_time_unix: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub quote_turnover: String,
    pub source: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Page {
    pub candles: Vec<Candle>,
    pub next_cursor_unix: Option<i64>,
}

pub enum Purpose {
    Standard,
    WindowWarmup,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Token {
    pub epoch: String,
    pub revision: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GuardInput {
    pub instrument_id: i32,
    pub from_unix: i64,
    pub to_unix: i64,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub previous: Option<Token>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Valid,
    Invalid,
    Unknown,
}

#[derive(Debug, Serialize)]
pub struct Guard {
    pub status: Status,
    pub token: Option<Token>,
}

pub struct Snapshot<'db>(Transaction<'db, Postgres>);

impl<'db> Snapshot<'db> {
    pub async fn begin(db: &'db mut PgConnection) -> Result<Self, Error> {
        Ok(Self(
            db.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .await?,
        ))
    }

    pub async fn finish(self) -> Result<(), Error> {
        self.0.commit().await
    }

    pub async fn page(
        &mut self,
        instrument_id: i32,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        after_unix: Option<i64>,
        limit: Option<usize>,
        purpose: Purpose,
    ) -> Result<Page, Error> {
        let max = match purpose {
            Purpose::Standard => 5000,
            Purpose::WindowWarmup => 192 * 60,
        };
        let limit = limit.unwrap_or(1000).min(max);
        if limit == 0 {
            return Err(Error::InvalidArgument("empty candle page limit".into()));
        }
        let after = after_unix
            .map(|at| {
                DateTime::<Utc>::from_timestamp(at, 0)
                    .ok_or_else(|| Error::InvalidArgument("invalid candle cursor".into()))
            })
            .transpose()?;
        let mut candles = sqlx::query::<Postgres>(
            "SELECT instrument_id,open_time,open::text,high::text,low::text,close::text,volume::text,quote_turnover::text,source
             FROM candles WHERE instrument_id=$1 AND open_time >= $2 AND open_time < $3
               AND open_time > coalesce($4, '-infinity'::timestamptz)
             ORDER BY open_time LIMIT $5",
        ).bind(instrument_id).bind(from).bind(to).bind(after).bind(limit as i64 + 1)
         .try_map(decode_candle).fetch_all(&mut *self.0).await?;
        let next_cursor_unix = (candles.len() > limit).then(|| candles[limit - 1].open_time_unix);
        candles.truncate(limit);
        Ok(Page {
            candles,
            next_cursor_unix,
        })
    }

    pub async fn guards(&mut self, inputs: &[GuardInput]) -> Result<BTreeMap<i32, Guard>, Error> {
        let mut results = BTreeMap::new();
        if inputs.is_empty() {
            return Ok(results);
        }
        if inputs.len() > 200 {
            return Err(Error::InvalidArgument("too many read guards".into()));
        }
        for input in inputs {
            if input.previous.as_ref().is_some_and(|p| {
                p.revision.is_empty()
                    || p.revision.len() > 128
                    || !p.revision.bytes().all(|b| b.is_ascii_digit())
                    || p.epoch.is_empty()
                    || p.epoch.len() > 128
            }) || input.from_unix < 0
                || input.from_unix > input.to_unix
                || input.to_unix > 9_007_199_254_740_991
                || input.from_unix % 60 != 0
                || input.to_unix % 60 != 0
                || input.instrument_id <= 0
            {
                return Err(Error::InvalidArgument("invalid read guard".into()));
            }
        }
        let rows = sqlx::query_as::<_, (i32, String, String, bool, Option<bool>)>(include_str!(
            "guards.sql"
        ))
        .bind(Json(inputs))
        .fetch_all(&mut *self.0)
        .await?;
        for (id, epoch, revision, complete, overlap) in rows {
            let status = match (complete, overlap) {
                (true, Some(false)) => Status::Valid,
                (true, Some(true)) => Status::Invalid,
                _ => Status::Unknown,
            };
            let token = complete.then_some(Token { epoch, revision });
            results.insert(id, Guard { status, token });
        }
        if results.len() != inputs.len() {
            return Err(Error::InvalidArgument("duplicate guard instrument".into()));
        }
        Ok(results)
    }
}

fn decode_candle(row: sqlx::postgres::PgRow) -> Result<Candle, Error> {
    Ok(Candle {
        instrument_id: row.try_get(0)?,
        open_time_unix: row.try_get::<DateTime<Utc>, _>(1)?.timestamp(),
        open: row.try_get(2)?,
        high: row.try_get(3)?,
        low: row.try_get(4)?,
        close: row.try_get(5)?,
        volume: row.try_get(6)?,
        quote_turnover: row.try_get(7)?,
        source: row.try_get(8)?,
    })
}
