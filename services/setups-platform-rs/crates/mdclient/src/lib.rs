use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::time::Duration;

mod chart;
mod complete_catalog;
pub use complete_catalog::CompleteCatalog;
mod chart_live;
mod preparation;
mod pressure;
pub use pressure::FreshPressure;
pub mod source;
mod tail;

pub use preparation::{
    BackfillAdmission, BackfillHistory, BackfillJob, BackfillStatus, CollectionAdmission,
    HistoryDemand,
};

pub use chart::{
    AggregateChartCandle, AggregateChartPage, AggregateChartQuery, AggregateOhlcv,
    CanonicalChartCandle, CanonicalChartPage,
};
pub use chart_live::{ChartLiveMinute, ChartLiveSnapshot, ChartLiveStatus};
pub use source::ApiCandleSource;
pub use tail::{
    TAIL_MAX_BYTES, TAIL_MAX_INSTRUMENTS, TailBatchQuery, TailBatchResponse, TailCandle,
    TailInstrument, TailMissingRange, TailReadGuard, TailReadGuardQuery, TailReadGuardStatus,
    TailReadToken,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogInstrument {
    pub id: i64,
    pub exchange: String,
    pub category: String,
    pub symbol: String,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstrumentsResponse {
    pub instruments: Vec<CatalogInstrument>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandleDto {
    pub open_time_unix: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub quote_turnover: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandlesResponse {
    pub candles: Vec<CandleDto>,
    pub next_cursor_unix: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoverageGap {
    pub from_unix: i64,
    pub to_unix: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoverageRangeDto {
    pub instrument_id: i64,
    pub from_unix: i64,
    pub to_unix: i64,
    pub split_unix: i64,
    pub expected_minutes: i64,
    pub present_minutes: i64,
    pub missing_minutes: i64,
    /// Confirmed no-trade minutes; raw candle gaps still include these minutes.
    pub verified_minutes: i64,
    pub warmup_expected_minutes: i64,
    pub warmup_present_minutes: i64,
    pub signal_expected_minutes: i64,
    pub signal_present_minutes: i64,
    pub gaps: Vec<CoverageGap>,
    pub gap_count: i64,
    pub offset: i64,
    pub limit: i64,
    pub checked_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CandlesQuery {
    pub instrument_id: i64,
    pub from_unix: i64,
    pub to_unix: i64,
    pub after_unix: Option<i64>,
    pub limit: Option<u32>,
}

#[derive(Debug)]
pub enum MdClientError {
    Http { status: u16, body: String },
    Network(String),
    Decode(String),
}

impl fmt::Display for MdClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MdClientError::Http { status, body } => {
                write!(f, "market data api {status}: {body}")
            }
            MdClientError::Network(message) => write!(f, "market data network error: {message}"),
            MdClientError::Decode(message) => write!(f, "market data decode error: {message}"),
        }
    }
}

impl std::error::Error for MdClientError {}

#[derive(Clone)]
pub struct MarketDataClient {
    pressure: FreshPressure,
    base_url: String,
    api_key: String,
    http: reqwest::Client,
}

impl MarketDataClient {
    pub fn new(base_url: impl Into<String>, api_key: impl Into<String>) -> Self {
        MarketDataClient {
            pressure: FreshPressure::default(),
            base_url: base_url.into(),
            api_key: api_key.into(),
            http: reqwest::Client::new(),
        }
    }

    pub fn with_fresh_pressure(mut self, pressure: FreshPressure) -> Self {
        self.pressure = pressure;
        self
    }

    /// A separate HTTP connection pool for a latency-sensitive consumer. The
    /// shared pool can be exhausted by a large historical preparation pass;
    /// live triangle warm-up must not lose its catalog/frames because of it.
    pub fn with_isolated_http(&self) -> Self {
        Self {
            pressure: self.pressure.clone(),
            base_url: self.base_url.clone(),
            api_key: self.api_key.clone(),
            http: reqwest::Client::new(),
        }
    }

    pub fn fresh_pressure(&self) -> &FreshPressure {
        &self.pressure
    }

    pub async fn instruments(&self) -> Result<Vec<CatalogInstrument>, MdClientError> {
        let response = self
            .http
            .get(format!("{}/v1/instruments", self.base_url))
            .header("x-api-key", &self.api_key)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.to_string()))?;
        let body: InstrumentsResponse = Self::decode(response).await?;
        Ok(body.instruments)
    }

    /// Request a bounded historical aggregation for a live warm-up window.
    /// This fills only the frames the detector needs, instead of replaying the
    /// instrument's entire backlog before the first live evaluation.
    pub async fn create_aggregation_job(
        &self,
        instrument_id: i64,
        timeframes: &[String],
        from_unix: i64,
        to_unix: i64,
        idempotency_key: &str,
        timeout: Duration,
    ) -> Result<(), MdClientError> {
        let response = self
            .http
            .post(format!("{}/v1/aggregates/jobs", self.base_url))
            .header("x-api-key", &self.api_key)
            .timeout(timeout)
            .json(&serde_json::json!({
                "instrumentId": instrument_id,
                "fromUnix": from_unix,
                "toUnix": to_unix,
                "timeframes": timeframes,
                "idempotencyKey": idempotency_key,
            }))
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.to_string()))?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let body = response.text().await.unwrap_or_default();
            return Err(MdClientError::Http { status, body });
        }
        Ok(())
    }

    pub async fn candles(
        &self,
        query: &CandlesQuery,
        timeout: Duration,
    ) -> Result<CandlesResponse, MdClientError> {
        let mut request = self
            .http
            .get(format!("{}/v1/candles", self.base_url))
            .header("x-api-key", &self.api_key)
            .timeout(timeout)
            .query(&[
                ("instrumentId", query.instrument_id.to_string()),
                ("fromUnix", query.from_unix.to_string()),
                ("toUnix", query.to_unix.to_string()),
            ]);
        if let Some(limit) = query.limit {
            request = request.query(&[("limit", limit.to_string())]);
        }
        if let Some(after) = query.after_unix {
            request = request.query(&[("afterUnix", after.to_string())]);
        }
        let started = std::time::Instant::now();
        let response = request
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.to_string()))?;
        let pressure = pressure::parse(response.headers());
        let page = Self::decode_limited(response, TAIL_MAX_BYTES).await?;
        self.pressure.record(started, pressure);
        Ok(page)
    }

    pub async fn ready(&self) -> Result<bool, MdClientError> {
        let response = self
            .http
            .get(format!("{}/ready", self.base_url))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.to_string()))?;
        Ok(response.status().is_success())
    }

    pub async fn proxy(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Option<Value>), MdClientError> {
        let url = format!("{}/v1{path}", self.base_url);
        let method = reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|error| MdClientError::Network(error.to_string()))?;
        let mut request = self
            .http
            .request(method, url)
            .header("x-api-key", &self.api_key)
            .timeout(Duration::from_secs(30));
        if let Some(payload) = body {
            request = request
                .header("content-type", "application/json")
                .json(payload);
        }
        let response = request
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.to_string()))?;
        let status = response.status().as_u16();
        let payload = response.json::<Value>().await.ok();
        Ok((status, payload))
    }

    pub async fn coverage_range(
        &self,
        instrument_id: i64,
        from_unix: i64,
        to_unix: i64,
        split_unix: i64,
        offset: i64,
        limit: i64,
    ) -> Result<CoverageRangeDto, MdClientError> {
        let url = format!(
            "{}/v1/instruments/{instrument_id}/coverage-range?fromUnix={from_unix}&toUnix={to_unix}&splitUnix={split_unix}&offset={offset}&limit={limit}",
            self.base_url
        );
        let response = self
            .http
            .get(url)
            .header("x-api-key", &self.api_key)
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.to_string()))?;
        Self::decode(response).await
    }

    async fn decode<T: serde::de::DeserializeOwned>(
        response: reqwest::Response,
    ) -> Result<T, MdClientError> {
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(MdClientError::Http {
                status: status.as_u16(),
                body: body.chars().take(200).collect(),
            });
        }
        response
            .json::<T>()
            .await
            .map_err(|error| MdClientError::Decode(error.to_string()))
    }
}
