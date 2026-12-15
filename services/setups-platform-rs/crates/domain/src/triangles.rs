use crate::parameter_metadata::AlgorithmIdentity;
use serde::{Deserialize, Deserializer, Serialize, de::Error};
use serde_json::{Map, Value};
use setups_indicators::TriangleParams;

#[path = "triangle_search.rs"]
mod search;
pub use search::{MAX_COORDINATE_CHOICES, TriangleSearchDomains, triangles_fields};

pub const TRIANGLES_IDENTITY: AlgorithmIdentity = AlgorithmIdentity {
    algorithm_id: "triangles",
    version: "1",
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SignalMode {
    #[default]
    Recognition,
    Breakout,
    Retest,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrianglesParams {
    pub signal_mode: SignalMode,
    #[serde(flatten)]
    pub indicator: TriangleParams,
}

impl<'de> Deserialize<'de> for TrianglesParams {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        // Avoid serde flatten's buffered maps for arbitrary-precision decimals.
        let mut fields = Map::<String, Value>::deserialize(d)?;
        let signal_mode = match fields.remove("signalMode") {
            None => SignalMode::default(),
            Some(value @ Value::String(_)) => {
                serde_json::from_value(value).map_err(D::Error::custom)?
            }
            Some(_) => return Err(D::Error::custom("signalMode must be a string")),
        };
        let indicator: TriangleParams =
            serde_json::from_value(Value::Object(fields)).map_err(D::Error::custom)?;
        indicator.validate().map_err(D::Error::custom)?;
        Ok(Self {
            signal_mode,
            indicator,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn flat_defaults_and_ordered_decimal_round_trip() {
        let defaults: TrianglesParams = serde_json::from_str("{}").unwrap();
        assert_eq!(defaults, TrianglesParams::default());
        let mut expected = json!(TriangleParams::default());
        expected["signalMode"] = json!("recognition");
        assert_eq!(json!(defaults), expected);
        for mode in ["recognition", "breakout", "retest"] {
            let mut value = json!({"timeframes":["2h","1m"], "maxCounterCandlePct":39.5,
                "touchAtr":0.125, "signalMode":mode});
            let params: TrianglesParams = serde_json::from_str(&value.to_string()).unwrap();
            assert_eq!(params.indicator.timeframes, ["2h", "1m"]);
            assert_eq!(params.indicator.max_counter_candle_pct, 39.5);
            assert_eq!(params.indicator.touch_atr, 0.125);
            assert_eq!(json!(params.signal_mode), mode);
            assert_eq!(
                serde_json::from_value::<TrianglesParams>(json!(params)).unwrap(),
                params
            );
            value["timeframes"] = json!(["1m", "2h"]);
            assert_ne!(
                serde_json::from_value::<TrianglesParams>(value).unwrap(),
                params
            );
        }
    }

    #[test]
    fn rejects_wrong_types_unknown_fields_and_invalid_indicator_params() {
        for value in [
            json!([]),
            json!({"signalMode":null}),
            json!({"signalMode":"active"}),
            json!({"signalMode":{"recognition":null}}),
            json!({"triangleStyle":{}}),
            json!({"indicator":{}}),
            json!({"bullish":1}),
            json!({"touchAtr":"0.2"}),
            json!({"atrPeriod":1.5}),
            json!({"timeframes":["1m","1m"]}),
            json!({"minBars":200,"maxBars":100}),
        ] {
            assert!(
                serde_json::from_value::<TrianglesParams>(value.clone()).is_err(),
                "{value}"
            );
        }
    }
}
