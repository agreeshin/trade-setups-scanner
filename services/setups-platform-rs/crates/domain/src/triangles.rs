use crate::parameter_metadata::AlgorithmIdentity;
use serde::{Deserialize, Deserializer, Serialize, de::Error};
use serde_json::{Map, Value};
use setups_indicators::{DirectionalTriangles, GeometryTriangles, TriangleParams};

#[path = "triangle_search.rs"]
mod search;
pub use search::{MAX_COORDINATE_CHOICES, TriangleSearchDomains, parameter_description, triangles_fields};

pub fn manual_triangle_version(id: &str, version: &str) -> Option<AlgorithmIdentity> {
    directional_identity::<true>(id, version)
        .or_else(|| directional_identity::<false>(id, version))
        .or_else(|| ((id, version) == (TRIANGLES_IDENTITY.algorithm_id, TRIANGLES_IDENTITY.version)).then_some(TRIANGLES_IDENTITY))
}

pub fn manual_triangle_identity(id: &str) -> Option<AlgorithmIdentity> {
    std::iter::once(TRIANGLES_IDENTITY)
        .chain(crate::parameter_metadata::DIRECTIONAL_ALGORITHMS)
        .find(|identity| identity.algorithm_id == id)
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

#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GeometryTrianglesParams<const B: bool> {
    pub signal_mode: SignalMode,
    #[serde(flatten)]
    pub indicator: GeometryTriangles<B>,
}

impl<const B: bool> GeometryTrianglesParams<B> {
    pub const IDENTITY: AlgorithmIdentity = AlgorithmIdentity {
        algorithm_id: DirectionalTriangles::<B>::ID,
        version: "2",
    };
}

/// Exact persisted identity, independent of which version is enabled for new runs.
pub fn directional_identity<const B: bool>(id: &str, version: &str) -> Option<AlgorithmIdentity> {
    [DirectionalTrianglesParams::<B>::IDENTITY, GeometryTrianglesParams::<B>::IDENTITY]
        .into_iter()
        .find(|key| (key.algorithm_id, key.version) == (id, version))
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum VersionedTrianglesParams<const B: bool> {
    V1(DirectionalTrianglesParams<B>),
    V2(GeometryTrianglesParams<B>),
}

impl<const B: bool> VersionedTrianglesParams<B> {
    pub fn identity(&self) -> AlgorithmIdentity {
        match self {
            Self::V1(_) => DirectionalTrianglesParams::<B>::IDENTITY,
            Self::V2(_) => GeometryTrianglesParams::<B>::IDENTITY,
        }
    }

    pub fn indicator_params(&self) -> &TriangleParams {
        match self {
            Self::V1(p) => p.indicator.params(),
            Self::V2(p) => p.indicator.params(),
        }
    }

    pub fn decode(id: &str, version: &str, value: Value) -> serde_json::Result<Self> {
        match directional_identity::<B>(id, version) {
            Some(key) if key == DirectionalTrianglesParams::<B>::IDENTITY => serde_json::from_value(value).map(Self::V1),
            Some(key) if key == GeometryTrianglesParams::<B>::IDENTITY => serde_json::from_value(value).map(Self::V2),
            _ => Err(serde_json::Error::custom("unsupported directional triangle identity")),
        }
    }
}

impl<'de, const B: bool> Deserialize<'de> for GeometryTrianglesParams<B> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let (signal_mode, fields) = split_params(d)?;
        let indicator: GeometryTriangles<B> = serde_json::from_value(fields).map_err(D::Error::custom)?;
        indicator.validate().map_err(D::Error::custom)?;
        Ok(Self { signal_mode, indicator })
    }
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
    fn persisted_direction_and_version_select_exactly_one_schema() {
        fn check<const B: bool>(id: &str, other: &str, foreign: &str) {
            let decode = VersionedTrianglesParams::<B>::decode;
            let v1 = json!(DirectionalTrianglesParams::<B>::default());
            let mut v2 = json!(GeometryTriangles::<B>::default());
            assert_eq!(GeometryTrianglesParams::<B>::IDENTITY.version, GeometryTriangles::<B>::VERSION.to_string());
            assert_eq!(json!(decode(id, "1", json!({})).unwrap()), v1);
            assert!(decode(id, "2", v1).is_err());
            for mode in ["recognition", "breakout", "retest"] {
                v2["signalMode"] = json!(mode);
                v2["timeframes"] = json!(["1h", "30m", "15m", "4h"]);
                v2["touchAtr"] = json!(0.125);
                v2["minQuality"] = json!(88);
                let decoded = decode(id, "2", v2.clone()).unwrap();
                assert!(matches!(decoded, VersionedTrianglesParams::V2(_)));
                assert_eq!(json!(decoded), v2);
            }
            for (name, version) in [(id, "1"), (id, "3"), (other, "2"), ("triangles", "2")] {
                assert!(decode(name, version, v2.clone()).is_err());
            }
            for (field, bad) in [(foreign, json!(false)), ("minQuality", json!(101)),
                ("minAmplitudePct", json!(0)), ("minWaveTransitions", json!(512)),
                ("signalMode", json!("long")), ("useWicks", json!(1))] {
                let mut invalid = v2.clone();
                invalid[field] = bad;
                assert!(decode(id, "2", invalid).is_err(), "{field}");
            }
            v2.as_object_mut().unwrap().remove("multiScale");
            assert!(decode(id, "2", v2).is_err());
        }
        check::<true>("triangles_bullish", "triangles_bearish", "bearishAscending");
        check::<false>("triangles_bearish", "triangles_bullish", "bullishDescending");
    }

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
