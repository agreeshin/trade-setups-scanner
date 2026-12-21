//! Bounded saved chart reads. Historical reads never initiate work; live heads are display-only.
use crate::{
    CandleDto, CatalogInstrument, InstrumentsResponse, MarketDataClient, MdClientError,
    TailReadToken,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AggregateOhlcv {
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub quote_turnover: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AggregateChartCandle {
    pub instrument_id: i64,
    pub timeframe: String,
    pub open_time_unix: i64,
    pub end_time_unix: i64,
    pub candle: Option<AggregateOhlcv>,
    #[serde(default)]
    pub high_time_unix: Option<i64>,
    #[serde(default)]
    pub low_time_unix: Option<i64>,
    pub time_closed: bool,
    pub real_complete: bool,
    pub current: bool,
    #[serde(default)]
    pub real_minutes: Option<i64>,
    #[serde(default)]
    pub expected_minutes: Option<i64>,
    #[serde(default)]
    pub max_minute_unix: Option<i64>,
    pub quality: Value,
    #[serde(default)]
    pub provenance: Value,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AggregateChartPage {
    pub candles: Vec<AggregateChartCandle>,
    pub heads: Vec<AggregateChartCandle>,
    pub snapshot: TailReadToken,
    pub next_cursor_unix: Option<i64>,
    pub checked_at: String,
}

/// Exact saved-row provenance for indicator manifests, without changing the
/// replay CandleDto or its existing consumers.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CanonicalChartCandle {
    pub instrument_id: i64,
    pub source: String,
    #[serde(flatten)]
    pub candle: CandleDto,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CanonicalChartPage {
    pub candles: Vec<CanonicalChartCandle>,
    pub next_cursor_unix: Option<i64>,
}

pub struct AggregateChartQuery<'a> {
    pub instrument_id: i64,
    pub timeframe: &'a str,
    pub from_unix: i64,
    pub to_unix: i64,
    pub limit: u32,
    pub after_unix: Option<i64>,
    pub snapshot: Option<&'a TailReadToken>,
    pub cutoff_unix: Option<i64>,
    pub include_partial: bool,
}

impl MarketDataClient {
    pub async fn chart_aggregates(
        &self,
        instrument_id: i64,
        timeframe: &str,
        from_unix: i64,
        to_unix: i64,
        limit: u32,
    ) -> Result<AggregateChartPage, MdClientError> {
        self.chart_aggregate_page(&AggregateChartQuery {
            instrument_id,
            timeframe,
            from_unix,
            to_unix,
            limit,
            after_unix: None,
            snapshot: None,
            cutoff_unix: None,
            include_partial: false,
        })
        .await
    }

    pub async fn chart_aggregate_coverage(
        &self,
        instrument_id: i64,
        timeframe: &str,
        from_unix: i64,
        to_unix: i64,
        limit: u32,
    ) -> Result<AggregateChartPage, MdClientError> {
        let request = self
            .http
            .get(format!("{}/v1/aggregates/coverage", self.base_url))
            .header("x-api-key", &self.api_key)
            .timeout(Duration::from_secs(15))
            .query(&[
                ("instrumentId", instrument_id.to_string()),
                ("timeframe", timeframe.to_owned()),
                ("fromUnix", from_unix.to_string()),
                ("toUnix", to_unix.to_string()),
                ("limit", limit.to_string()),
                ("includePartial", "true".to_owned()),
                ("includeCurrent", "false".to_owned()),
            ]);
        let response = request
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.without_url().to_string()))?;
        Self::decode_limited(response, 4 * 1024 * 1024).await
    }

    pub async fn chart_aggregate_head(
        &self,
        instrument_id: i64,
        timeframe: &str,
    ) -> Result<AggregateChartPage, MdClientError> {
        let request = self
            .http
            .get(format!("{}/v1/aggregates/heads", self.base_url))
            .header("x-api-key", &self.api_key)
            .timeout(Duration::from_secs(15))
            .query(&[
                ("instrumentId", instrument_id.to_string()),
                ("timeframe", timeframe.to_owned()),
            ]);
        let response = request
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.without_url().to_string()))?;
        Self::decode_limited(response, 4 * 1024 * 1024).await
    }

    pub async fn chart_aggregate_page(
        &self,
        query: &AggregateChartQuery<'_>,
    ) -> Result<AggregateChartPage, MdClientError> {
        let mut request = self
            .http
            .get(format!("{}/v1/aggregates/candles", self.base_url))
            .header("x-api-key", &self.api_key)
            .timeout(Duration::from_secs(15))
            .query(&[
                ("instrumentId", query.instrument_id.to_string()),
                ("timeframe", query.timeframe.to_owned()),
                ("fromUnix", query.from_unix.to_string()),
                ("toUnix", query.to_unix.to_string()),
                ("limit", query.limit.to_string()),
                ("includePartial", query.include_partial.to_string()),
                ("includeCurrent", "false".to_owned()),
            ]);
        if let Some(after) = query.after_unix {
            request = request.query(&[("afterUnix", after.to_string())]);
        }
        if let Some(token) = query.snapshot {
            token.validate()?;
            request = request.query(&[
                ("snapshotEpoch", &token.epoch),
                ("snapshotRevision", &token.revision),
            ]);
        }
        if let Some(cutoff) = query.cutoff_unix {
            request = request.query(&[("cutoffUnix", cutoff.to_string())]);
        }
        let response = request
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.without_url().to_string()))?;
        Self::decode_limited(response, 4 * 1024 * 1024).await
    }

    pub async fn chart_canonical_page(
        &self,
        query: &crate::CandlesQuery,
    ) -> Result<CanonicalChartPage, MdClientError> {
        let started = std::time::Instant::now();
        let mut request = self
            .http
            .get(format!("{}/v1/candles", self.base_url))
            .header("x-api-key", &self.api_key)
            .timeout(Duration::from_secs(15))
            .query(&[
                ("instrumentId", query.instrument_id.to_string()),
                ("fromUnix", query.from_unix.to_string()),
                ("toUnix", query.to_unix.to_string()),
                ("limit", query.limit.unwrap_or(1000).to_string()),
            ]);
        if let Some(after) = query.after_unix {
            request = request.query(&[("afterUnix", after.to_string())]);
        }
        let response = request
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.without_url().to_string()))?;
        let pressure = super::pressure::parse(response.headers());
        let page = Self::decode_limited(response, 4 * 1024 * 1024).await?;
        self.pressure.record(started, pressure);
        Ok(page)
    }

    /// Request-owned, bounded catalogue; no changes to legacy replay reads.
    pub async fn chart_instruments(&self) -> Result<Vec<CatalogInstrument>, MdClientError> {
        let response = self
            .http
            .get(format!("{}/v1/instruments", self.base_url))
            .header("x-api-key", &self.api_key)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.without_url().to_string()))?;
        let body: InstrumentsResponse = Self::decode_limited(response, 1024 * 1024).await?;
        Ok(body.instruments)
    }
}
