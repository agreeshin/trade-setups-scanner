//! Display-only source contract, deliberately separate from CandleDto/replay.
use crate::{MarketDataClient, MdClientError};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChartLiveStatus {
    Fresh,
    Stale,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChartLiveMinute {
    pub open_at: i64,
    pub close_at: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub turnover: String,
    pub confirmed: bool,
    pub source_at_ms: i64,
    pub received_at_ms: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChartLiveSnapshot {
    pub version: u8,
    pub instrument_id: i64,
    pub epoch: String,
    pub revision: String,
    pub status: ChartLiveStatus,
    pub reason: Option<String>,
    pub checked_at_ms: i64,
    pub minutes: Vec<ChartLiveMinute>,
}

fn invalid() -> MdClientError {
    MdClientError::Decode("invalid display-only live snapshot".into())
}

impl ChartLiveSnapshot {
    pub fn validate(&self, instrument_id: i64, now_ms: i64) -> Result<(), MdClientError> {
        if self.version != 1
            || self.instrument_id != instrument_id
            || self.minutes.len() > 10
            || self.epoch.is_empty()
            || self.epoch.len() > 128
            || self.epoch.chars().any(char::is_control)
            || self.revision.is_empty()
            || self.revision.len() > 19
            || !self.revision.bytes().all(|b| b.is_ascii_digit())
            || self.revision.parse::<u64>().is_err()
            || self.reason.as_ref().is_some_and(|s| {
                s.len() > 64 || s.chars().any(|c| !c.is_ascii_lowercase() && c != '_')
            })
            || self.checked_at_ms < now_ms - 30_000
            || self.checked_at_ms > now_ms + 5000
        {
            return Err(invalid());
        }
        let floor = now_ms.div_euclid(60_000) * 60 - 9 * 60;
        let mut previous = None;
        for row in &self.minutes {
            if row.open_at < floor.max(0)
                || row.open_at > now_ms / 1000
                || row.open_at % 60 != 0
                || previous.is_some_and(|at| row.open_at <= at)
                || row.open_at.checked_add(60) != Some(row.close_at)
                || row.source_at_ms < row.open_at.saturating_mul(1000)
                || row.source_at_ms > self.checked_at_ms + 5000
                || row.received_at_ms < 0
                || row.received_at_ms > self.checked_at_ms + 5000
                || (row.confirmed && row.close_at.saturating_mul(1000) > self.checked_at_ms)
                || [
                    &row.open,
                    &row.high,
                    &row.low,
                    &row.close,
                    &row.volume,
                    &row.turnover,
                ]
                .iter()
                .any(|value| {
                    let mut parts = value.split('.');
                    let whole = parts.next().unwrap_or_default();
                    value.is_empty()
                        || value.len() > 128
                        || whole.is_empty()
                        || !whole.bytes().all(|b| b.is_ascii_digit())
                        || parts
                            .next()
                            .is_some_and(|s| s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()))
                        || parts.next().is_some()
                })
            {
                return Err(invalid());
            }
            previous = Some(row.open_at);
        }
        if self.status == ChartLiveStatus::Fresh
            && (self.minutes.is_empty()
                || self.minutes.last().is_some_and(|row| {
                    self.checked_at_ms - row.received_at_ms > 90_000
                        || row.open_at < self.checked_at_ms.div_euclid(60_000) * 60 - 60
                }))
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl MarketDataClient {
    pub async fn chart_live(
        &self,
        instrument_id: i64,
        now_ms: i64,
    ) -> Result<ChartLiveSnapshot, MdClientError> {
        let started = std::time::Instant::now();
        let response = self
            .http
            .get(format!("{}/v1/chart/live", self.base_url))
            .header("x-api-key", &self.api_key)
            .query(&[("instrumentId", instrument_id)])
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.without_url().to_string()))?;
        let body: ChartLiveSnapshot = Self::decode_limited(response, 32 * 1024).await?;
        body.validate(
            instrument_id,
            now_ms.saturating_add(started.elapsed().as_millis().min(i64::MAX as u128) as i64),
        )?;
        Ok(body)
    }
}
