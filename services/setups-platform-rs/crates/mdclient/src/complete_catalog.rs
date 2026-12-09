//! Complete saved v1 instrument catalog. Completeness is the trusted existing
//! nonpaginated endpoint contract, not an immutable lease or historical view.
use crate::{CatalogInstrument, MarketDataClient, MdClientError};
use serde::Deserialize;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    instruments: Vec<CatalogInstrument>,
}
/// No public construction/Deserialize. Always from one complete bounded HTTP
/// response to GET /v1/instruments without pagination/filter query parameters.
pub struct CompleteCatalog {
    instruments: Vec<CatalogInstrument>,
}
impl CompleteCatalog {
    pub fn into_instruments(self) -> Vec<CatalogInstrument> {
        self.instruments
    }
}
impl MarketDataClient {
    pub async fn complete_instruments(&self) -> Result<CompleteCatalog, MdClientError> {
        let response = self
            .http
            .get(format!("{}/v1/instruments", self.base_url))
            .header("x-api-key", &self.api_key)
            .header("cache-control", "no-cache")
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|error| MdClientError::Network(error.without_url().to_string()))?;
        // Strict envelope rejects pagination/partial/result metadata; existing
        // generic chart/instruments readers remain byte-unchanged.
        let body: Envelope = Self::decode_limited(response, 1024 * 1024).await?;
        if body.instruments.len() > 16384 {
            return Err(MdClientError::Decode("complete catalog row budget".into()));
        }
        Ok(CompleteCatalog {
            instruments: body.instruments,
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pagination_or_partial_envelope_is_not_complete_catalog() {
        assert!(
            serde_json::from_str::<Envelope>(r#"{"instruments":[],"nextCursor":"x"}"#).is_err()
        );
        assert!(
            serde_json::from_str::<Envelope>(r#"{"instruments":[],"complete":false}"#).is_err()
        );
        assert!(serde_json::from_str::<Envelope>(r#"{"instruments":[]}"#).is_ok());
        assert!(serde_json::from_str::<Envelope>(r#"{"instruments":["#).is_err());
    }
}
