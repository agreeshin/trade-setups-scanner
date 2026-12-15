use crate::parameter_metadata::AlgorithmIdentity;
use serde::{Deserialize, Deserializer, Serialize, de::Error};
use serde_json::{Map, Value};
use setups_indicators::{DirectionalTriangles, TriangleParams};

#[path = "triangle_search.rs"]
mod search;
pub use search::{MAX_COORDINATE_CHOICES, TriangleSearchDomains, triangles_fields};

pub fn manual_triangle_identity(id: &str) -> Option<AlgorithmIdentity> {
    [TRIANGLES_IDENTITY, DirectionalTrianglesParams::<true>::IDENTITY, DirectionalTrianglesParams::<false>::IDENTITY]
        .into_iter().find(|identity| identity.algorithm_id == id)
}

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

#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectionalTrianglesParams<const B: bool> {
    pub signal_mode: SignalMode,
    #[serde(flatten)]
    pub indicator: DirectionalTriangles<B>,
}

impl<const B: bool> DirectionalTrianglesParams<B> {
    pub const IDENTITY: AlgorithmIdentity = AlgorithmIdentity {
        algorithm_id: DirectionalTriangles::<B>::ID,
        version: "1",
    };
}

// Avoid serde flatten's buffered maps for arbitrary-precision decimals.
fn split_params<'de, D: Deserializer<'de>>(d: D) -> Result<(SignalMode, Value), D::Error> {
    let mut fields = Map::<String, Value>::deserialize(d)?;
    let mode = match fields.remove("signalMode") {
        None => SignalMode::default(),
        Some(value @ Value::String(_)) => serde_json::from_value(value).map_err(D::Error::custom)?,
        Some(_) => return Err(D::Error::custom("signalMode must be a string")),
    };
    Ok((mode, Value::Object(fields)))
}

impl<'de, const B: bool> Deserialize<'de> for DirectionalTrianglesParams<B> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let (signal_mode, fields) = split_params(d)?;
        let indicator: DirectionalTriangles<B> = serde_json::from_value(fields).map_err(D::Error::custom)?;
        indicator.params().validate().map_err(D::Error::custom)?;
        Ok(Self { signal_mode, indicator })
    }
}

impl<'de> Deserialize<'de> for TrianglesParams {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let (signal_mode, fields) = split_params(d)?;
        let indicator: TriangleParams = serde_json::from_value(fields).map_err(D::Error::custom)?;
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
    fn directional_flat_params_bind_only_own_forms() {
        fn check<const B: bool>(own: &str, foreign: &str) {
            let parse = serde_json::from_value::<DirectionalTrianglesParams<B>>;
            assert_eq!(parse(json!({})).unwrap(), DirectionalTrianglesParams::default());
            let p = parse(json!({own:false,"timeframes":["1M","2m"],"touchAtr":0.125,"signalMode":"retest"})).unwrap();
            let out = json!(p);
            assert_eq!(out[own], false);
            assert_eq!(out["signalMode"], "retest");
            assert_eq!(out["timeframes"], json!(["1M","2m"]));
            assert_eq!(out["touchAtr"], 0.125);
            assert_eq!(parse(out.clone()).unwrap(), p);
            for key in [foreign, "bullish", "bearish", "direction", "indicator", "triangleStyle"] {
                assert!(out.get(key).is_none());
                assert!(parse(json!({key:false})).is_err());
            }
            for bad in [json!({"signalMode":null}),json!({"signalMode":"long"}),json!({"atrPeriod":0}),json!({"timeframes":["1m","1m"]})] {
                assert!(parse(bad).is_err());
            }
        }
        check::<true>("bullishAscending", "bearishDescending");
        check::<false>("bearishDescending", "bullishAscending");
    }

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
