//! The module-owned parameter definitions used by both controls and optimizer.
use crate::{
    AlgorithmParams, SPIKE_ALGORITHM_ID, SPIKE_ALGORITHM_VERSION, SPIKE_DROP_ALGORITHM_ID,
    SPIKE_DROP_ALGORITHM_VERSION, RecommendationDirection,
    resistance::{RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION},
    triangles::{DirectionalTrianglesParams, GeometryTrianglesParams, TRIANGLES_IDENTITY, TrianglesParams, triangles_fields},
};
use serde_json::{Value, json};

#[derive(Clone, Copy)]
pub enum FixedLivePath {
    Numeric { checkpoint_suffix: &'static str },
    Native,
}

#[derive(Clone, Copy)]
pub enum AdaptiveLivePath {
    Numeric,
    Native,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlgorithmIdentity {
    pub algorithm_id: &'static str,
    pub version: &'static str,
}

pub const SPIKE_IDENTITY: AlgorithmIdentity = AlgorithmIdentity {
    algorithm_id: SPIKE_ALGORITHM_ID,
    version: SPIKE_ALGORITHM_VERSION,
};
pub const SPIKE_DROP_IDENTITY: AlgorithmIdentity = AlgorithmIdentity {
    algorithm_id: SPIKE_DROP_ALGORITHM_ID,
    version: SPIKE_DROP_ALGORITHM_VERSION,
};
pub const RESISTANCE_SHORT_IDENTITY: AlgorithmIdentity = AlgorithmIdentity {
    algorithm_id: RESISTANCE_SHORT_ALGORITHM_ID,
    version: RESISTANCE_SHORT_ALGORITHM_VERSION,
};

pub struct AlgorithmRegistration {
    pub fixed_directions: &'static [RecommendationDirection],
    pub identity: AlgorithmIdentity,
    pub numeric: Option<NumericParameters>,
    pub fixed: FixedLivePath,
    pub adaptive: AdaptiveLivePath,
}

/// A narrow capability registry: it enables only the directional adaptive
/// warmup handler, not fixed live, activation, or another execution mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectionalWarmupRegistration {
    pub identity: AlgorithmIdentity,
    pub direction: RecommendationDirection,
}

const DIRECTIONAL_DESCRIPTIONS: [AlgorithmDescription; 2] = [
    directional::<true, DirectionalTrianglesParams<true>>(DirectionalTrianglesParams::<true>::IDENTITY, DirectionalTrianglesParams::<true>::fields),
    directional::<false, DirectionalTrianglesParams<false>>(DirectionalTrianglesParams::<false>::IDENTITY, DirectionalTrianglesParams::<false>::fields),
];

const GEOMETRY_DESCRIPTIONS: [AlgorithmDescription; 2] = [
    directional::<true, GeometryTrianglesParams<true>>(GeometryTrianglesParams::<true>::IDENTITY, GeometryTrianglesParams::<true>::fields),
    directional::<false, GeometryTrianglesParams<false>>(GeometryTrianglesParams::<false>::IDENTITY, GeometryTrianglesParams::<false>::fields),
];

pub const DIRECTIONAL_ALGORITHMS: [AlgorithmIdentity; 2] = {
    let [long, short] = DIRECTIONAL_DESCRIPTIONS;
    [long.identity, short.identity]
};

pub fn actual_algorithms() -> impl Iterator<Item = AlgorithmIdentity> {
    ALGORITHMS.iter().map(|entry| entry.identity).chain(DIRECTIONAL_ALGORITHMS)
}

pub fn automatic_actual_supported(id: &str) -> bool {
    numeric_parameters(id).is_some() || algorithm_direction(id).is_some()
}

/// Current registry metadata only; persisted versions still require exact lookup.
pub fn algorithm_direction(id: &str) -> Option<RecommendationDirection> {
    let identity = DIRECTIONAL_ALGORITHMS.iter().find(|entry| entry.algorithm_id == id)?;
    Some(directional_warmup_registration(id, identity.version)?.direction)
}

pub fn directional_warmup_registration(
    id: &str,
    version: &str,
) -> Option<DirectionalWarmupRegistration> {
    // A readable schema alone does not grant live warmup capability.
    let description = DIRECTIONAL_DESCRIPTIONS.into_iter().chain(GEOMETRY_DESCRIPTIONS).find(|schema| {
        (schema.identity.algorithm_id, schema.identity.version) == (id, version)
    })?;
    let (_, direction) = description.directional_metadata()?;
    Some(DirectionalWarmupRegistration {
        identity: description.identity,
        direction,
    })
}

/// Module capabilities do not grant permission to start live.
pub const ALGORITHMS: &[AlgorithmRegistration] = &[
    AlgorithmRegistration {
        identity: SPIKE_IDENTITY,
        fixed_directions: &[RecommendationDirection::Short, RecommendationDirection::Long],
        numeric: Some(SPIKE_PARAMETERS),
        fixed: FixedLivePath::Numeric { checkpoint_suffix: "" },
        adaptive: AdaptiveLivePath::Numeric,
    },
    AlgorithmRegistration {
        identity: SPIKE_DROP_IDENTITY,
        fixed_directions: &[RecommendationDirection::Long, RecommendationDirection::Short],
        numeric: Some(SPIKE_DROP_PARAMETERS),
        fixed: FixedLivePath::Numeric {
            checkpoint_suffix: ":price_drop_volume_spike",
        },
        adaptive: AdaptiveLivePath::Numeric,
    },
    AlgorithmRegistration {
        identity: RESISTANCE_SHORT_IDENTITY,
        fixed_directions: &[RecommendationDirection::Short],
        numeric: None,
        fixed: FixedLivePath::Native,
        adaptive: AdaptiveLivePath::Native,
    },
];

pub type ParameterDecoder = fn(Value) -> serde_json::Result<AlgorithmParams>;

/// First registered side is the fixed-live default. Never part of detector params.
pub fn fixed_analytics(id: &str, raw: Option<&Value>) -> Result<Value, &'static str> {
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Analytics {
        direction: RecommendationDirection,
        tp_pct: Option<f64>,
        sl_pct: Option<f64>,
        #[serde(default)]
        time_shift_minutes: u32,
        price_change_pct: Option<f64>,
    }
    let single = algorithm_direction(id);
    let sides = algorithm_registration(id).map_or(single.as_slice(), |r| r.fixed_directions);
    let default = sides.first().ok_or("unknown_algorithm")?;
    let mut value = raw.cloned().unwrap_or_else(|| json!({}));
    let fields = value.as_object_mut().ok_or("invalid_body")?;
    if raw.is_none() || sides.len() == 1 {
        fields.entry("direction").or_insert_with(|| json!(default));
    }
    let a: Analytics = serde_json::from_value(value).map_err(|_| "invalid_body")?;
    if !sides.contains(&a.direction) || a.time_shift_minutes > 43_200
        || a.tp_pct.is_some() != a.sl_pct.is_some()
        || [a.tp_pct, a.sl_pct].into_iter().flatten().any(|v| !(v > 0.0 && v <= 100.0))
        || a.price_change_pct.is_some_and(|v| !(-100.0..=1000.0).contains(&v))
    {
        return Err("invalid_body");
    }
    Ok(json!(a))
}

#[derive(Clone, Copy)]
pub struct NumericParameters {
    pub version: &'static str,
    pub service_replay: bool,
    pub fields: fn() -> Value,
    pub defaults: fn() -> AlgorithmParams,
    pub decode: ParameterDecoder,
}

pub const SPIKE_PARAMETERS: NumericParameters = NumericParameters {
    version: SPIKE_IDENTITY.version,
    service_replay: true,
    fields: || fields(
            "priceGrowthPct",
            "Рост цены",
            1000,
            "Окно роста цены и оборота",
            "Насколько процентов цена должна вырасти за выбранное окно, чтобы запустить поиск сетапа.",
    ),
    defaults: AlgorithmParams::default,
    decode: |value| serde_json::from_value(value).map(AlgorithmParams::Spike),
};

pub const SPIKE_DROP_PARAMETERS: NumericParameters = NumericParameters {
    version: SPIKE_DROP_IDENTITY.version,
    service_replay: true,
    fields: || fields(
            "priceDropPct",
            "Падение цены",
            100,
            "Окно падения цены и оборота",
            "Насколько процентов цена должна упасть за выбранное окно, чтобы запустить поиск сетапа.",
    ),
    defaults: || AlgorithmParams::SpikeDrop(crate::SpikeDropParams::default()),
    decode: |value| serde_json::from_value(value).map(AlgorithmParams::SpikeDrop),
};

pub fn numeric_parameters(id: &str) -> Option<NumericParameters> {
    algorithm_registration(id)?.numeric
}

pub fn algorithm_registration(id: &str) -> Option<&'static AlgorithmRegistration> {
    ALGORITHMS.iter().find(|entry| entry.identity.algorithm_id == id)
}

/// Internal wire schema only. Decoding applies the module's serde validation,
/// not scenario admission or the additional legacy numeric execution checks.
pub struct AlgorithmDescription {
    pub identity: AlgorithmIdentity,
    pub fields: fn() -> Value,
    parameters: ParameterSchema,
}

enum ParameterSchema {
    Numeric(NumericParameters),
    Resistance,
    Triangles,
    Directional {
        name: &'static str,
        direction: RecommendationDirection,
        defaults: fn() -> Value,
        decode: fn(Value) -> serde_json::Result<Value>,
    },
}

impl AlgorithmDescription {
    pub fn directional_metadata(&self) -> Option<(&'static str, RecommendationDirection)> {
        match &self.parameters {
            ParameterSchema::Directional { name, direction, .. } => Some((*name, *direction)),
            _ => None,
        }
    }

    pub fn defaults(&self) -> Value {
        match &self.parameters {
            ParameterSchema::Numeric(module) => json!((module.defaults)()),
            ParameterSchema::Resistance => json!(crate::ResistanceShortParams::default()),
            ParameterSchema::Triangles => json!(TrianglesParams::default()),
            ParameterSchema::Directional { defaults, .. } => defaults(),
        }
    }

    pub fn decode(&self, value: Value) -> serde_json::Result<Value> {
        match &self.parameters {
            ParameterSchema::Numeric(module) => serde_json::to_value((module.decode)(value)?),
            ParameterSchema::Resistance => serde_json::to_value(serde_json::from_value::<crate::ResistanceShortParams>(value)?),
            ParameterSchema::Triangles => serde_json::to_value(serde_json::from_value::<TrianglesParams>(value)?),
            ParameterSchema::Directional { decode, .. } => decode(value),
        }
    }
}

const fn directional<const B: bool, T: Default + serde::Serialize + serde::de::DeserializeOwned>(
    identity: AlgorithmIdentity, fields: fn() -> Value,
) -> AlgorithmDescription {
    AlgorithmDescription {
        identity,
        fields,
        parameters: ParameterSchema::Directional {
            name: setups_indicators::DirectionalTriangles::<B>::NAME,
            direction: if B { RecommendationDirection::Long } else { RecommendationDirection::Short },
            defaults: || json!(T::default()),
            decode: |v| serde_json::to_value(serde_json::from_value::<T>(v)?),
        },
    }
}

pub fn algorithm_description(id: &str, version: &str) -> Option<AlgorithmDescription> {
    for schema in DIRECTIONAL_DESCRIPTIONS.into_iter().chain(GEOMETRY_DESCRIPTIONS) {
        if (id, version) == (schema.identity.algorithm_id, schema.identity.version) {
            return Some(schema);
        }
    }
    if (id, version) == (TRIANGLES_IDENTITY.algorithm_id, TRIANGLES_IDENTITY.version) {
        return Some(AlgorithmDescription {
            identity: TRIANGLES_IDENTITY,
            fields: triangles_fields,
            parameters: ParameterSchema::Triangles,
        });
    }
    let entry = algorithm_registration(id).filter(|entry| entry.identity.version == version)?;
    if entry.identity == RESISTANCE_SHORT_IDENTITY {
        return Some(AlgorithmDescription {
            identity: entry.identity,
            fields: crate::resistance_short_fields,
            parameters: ParameterSchema::Resistance,
        });
    }
    let numeric = entry.numeric?;
    Some(AlgorithmDescription {
        identity: entry.identity,
        fields: numeric.fields,
        parameters: ParameterSchema::Numeric(numeric),
    })
}

pub fn algorithm_fields(id: &str) -> Option<Value> {
    Some((numeric_parameters(id)?.fields)())
}

fn fields(price_key: &str, price_label: &str, price_max: i32, window_label: &str, price_description: &str) -> Value {
    json!([
        { "key": price_key, "label": price_label, "type": "decimal", "min": 0, "max": price_max, "unit": "%",
          "description": price_description,
          "optimization": {"enabledByDefault":true,"values":["4","8","12","16","20"]} },
        { "key": "windowMinutes", "label": window_label, "type": "integer", "min": 1, "max": 1440, "unit": "мин",
          "description": "За сколько минут цена и оборот должны показать заданное движение.",
          "optimization": {"enabledByDefault":true,"values":[3,5,10,15]} },
        { "key": "volumeMultiplier", "label": "Множитель оборота", "type": "decimal", "min": 0.000001, "max": 1000, "unit": "×",
          "description": "Во сколько раз оборот за окно должен превысить обычный оборот.",
          "optimization": {"enabledByDefault":true,"values":["2","3","4","6"]} },
        { "key": "baselineLongDays", "label": "Длинная база", "type": "integer", "min": 1, "max": 90, "unit": "дней",
          "description": "За сколько дней рассчитывается обычный (базовый) оборот для сравнения.",
          "optimization": {"enabledByDefault":true,"values":[14,30,60]} },
        { "key": "baselineShortDays", "label": "Короткая база", "type": "integer", "min": 1, "max": 90, "unit": "дней",
          "description": "За сколько последних дней рассчитывается короткая база оборота.",
          "optimization": {"enabledByDefault":true,"values":[3,7,14]} },
        { "key": "cooldownMinutes", "label": "Интервал между сетапами", "type": "integer", "min": 0, "max": 10080, "unit": "мин",
          "description": "Минимальный перерыв между сетапами по одному инструменту.",
          "optimization": {"enabledByDefault":true,"values":[0,5,15,60]} },
        { "key": "maxGapPercent", "label": "Допустимая доля пропусков", "type": "decimal", "min": 0, "max": 100, "unit": "%",
          "description": "Какая доля минут в окне может отсутствовать, чтобы расчёт всё же выполнялся.",
          "optimization": {"enabledByDefault":false,"values":["0","1","2"]} },
        { "key": "maxConsecutiveGapMinutes", "label": "Максимальный непрерывный пропуск", "type": "integer", "min": 0, "max": 1440, "unit": "мин",
          "description": "Самый длинный непрерывный участок без свечей, который ещё допускается.",
          "optimization": {"enabledByDefault":false,"values":[0,5,10]} },
        { "key": "requiredRecentMinutes", "label": "Последние минуты без пропусков", "type": "integer", "min": 0, "max": 1440, "unit": "мин",
          "description": "Сколько последних минут перед сигналом должны быть без пропусков.",
          "optimization": {"enabledByDefault":false,"values":[5,10,30]} }
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SpikeDropParams, SpikeParams};
    use std::collections::BTreeSet;

    #[test]
    fn directional_descriptions_match_wire_and_search_coordinates() {
        use crate::triangles::TriangleSearchDomains;
        fn check<const B: bool>(own: &str, other: &str) -> Vec<Value> {
            let identity = DirectionalTrianglesParams::<B>::IDENTITY;
            let id = identity.algorithm_id;
            assert!(algorithm_registration(id).is_none());
            assert!(algorithm_description(id, "3").is_none());
            let schema = algorithm_description(id, "1").unwrap();
            assert_eq!(schema.identity, identity);
            let defaults = schema.defaults();
            assert_eq!(defaults, json!(DirectionalTrianglesParams::<B>::default()));
            assert_eq!(schema.decode(json!({})).unwrap(), defaults);
            let fields = (schema.fields)();
            let fields = fields.as_array().unwrap();
            assert_eq!(fields.len(), defaults.as_object().unwrap().len());
            let mut forms = Vec::new();
            let mut common = Vec::new();
            for field in fields {
                let key = field["key"].as_str().unwrap();
                assert_eq!(defaults.get(key), Some(&field["default"]));
                let axes: TriangleSearchDomains = serde_json::from_value(json!({key:field["optimization"]["values"]})).unwrap();
                DirectionalTrianglesParams::<B>::validate_domains(&axes).unwrap();
                if let Some(shape) = key.strip_prefix(own) {
                    assert_eq!(field["default"], true);
                    forms.push(shape);
                } else {
                    common.push(field.clone());
                }
            }
            assert_eq!(forms, ["Ascending", "Symmetrical", "Descending"]);
            for key in ["bullish", "bearish", &format!("{other}Ascending"), &format!("{other}Symmetrical"), &format!("{other}Descending")] {
                assert!(defaults.get(key).is_none());
                assert!(schema.decode(json!({key:true})).is_err());
                let axes = serde_json::from_value(json!({key:[true]})).unwrap();
                assert!(DirectionalTrianglesParams::<B>::validate_domains(&axes).is_err());
            }
            for frames in [json!(["1h","15m"]), json!(["15m","1h"])] {
                let decoded = schema.decode(json!({"timeframes":frames,"signalMode":"retest"})).unwrap();
                assert_eq!(decoded["timeframes"], frames);
                assert_eq!(decoded["signalMode"], "retest");
            }
            assert!(schema.decode(json!({"timeframes":["1m","1m"]})).is_err());
            assert!(schema.decode(json!({"minBars":200,"maxBars":100})).is_err());
            common
        }
        assert_eq!(check::<true>("bullish", "bearish"), check::<false>("bearish", "bullish"));
    }

    #[test]
    fn geometry_description_registers_exact_directional_warmup() {
        fn check<const B: bool>(direction: RecommendationDirection) {
            let identity = GeometryTrianglesParams::<B>::IDENTITY;
            let id = identity.algorithm_id;
            let schema = algorithm_description(id, "2").unwrap();
            let legacy = algorithm_description(id, "1").unwrap();
            assert_eq!(schema.identity, identity);
            assert_eq!(schema.directional_metadata(), Some((setups_indicators::DirectionalTriangles::<B>::NAME, direction)));
            assert_eq!((schema.fields)(), GeometryTrianglesParams::<B>::fields());
            let defaults = schema.defaults();
            assert_eq!(defaults, json!(GeometryTrianglesParams::<B>::default()));
            assert_eq!(schema.decode(defaults.clone()).unwrap(), defaults);
            assert!(schema.decode(legacy.defaults()).is_err());
            assert!(legacy.decode(defaults).is_err());
            let registration = directional_warmup_registration(id, "2").unwrap();
            assert_eq!((registration.identity, registration.direction), (identity, direction));
            assert_eq!(crate::triangles::manual_triangle_identity(id), Some(legacy.identity));
            assert_eq!(actual_algorithms().filter(|a| a.algorithm_id == id).collect::<Vec<_>>(), [legacy.identity]);
        }
        check::<true>(RecommendationDirection::Long);
        check::<false>(RecommendationDirection::Short);
        assert!(algorithm_description(TRIANGLES_IDENTITY.algorithm_id, "2").is_none());
    }

    #[test]
    fn directional_warmup_capability_is_exact_and_does_not_expand_other_algorithms() {
        use crate::RecommendationDirection::{Long, Short};
        let expected = [
            (DirectionalTrianglesParams::<true>::IDENTITY, Long),
            (DirectionalTrianglesParams::<false>::IDENTITY, Short),
        ];
        assert_eq!(DIRECTIONAL_ALGORITHMS.len(), expected.len());
        for (identity, direction) in expected {
            assert_eq!(algorithm_direction(identity.algorithm_id), Some(direction));
            let registration = directional_warmup_registration(identity.algorithm_id, identity.version).unwrap();
            assert_eq!(registration.identity, identity);
            assert_eq!(registration.direction, direction);
            assert_eq!(
                directional_warmup_registration(identity.algorithm_id, identity.version),
                Some(registration)
            );
            assert!(directional_warmup_registration(identity.algorithm_id, "legacy").is_none());
        }
        for identity in [
            TRIANGLES_IDENTITY,
            SPIKE_IDENTITY,
            SPIKE_DROP_IDENTITY,
            RESISTANCE_SHORT_IDENTITY,
        ] {
            assert!(algorithm_direction(identity.algorithm_id).is_none());
            assert!(directional_warmup_registration(identity.algorithm_id, identity.version).is_none());
        }
        assert!(algorithm_direction("unknown").is_none());
        assert!(directional_warmup_registration("unknown", "1").is_none());
    }

    #[test]
    fn automatic_actual_registry_is_independent_of_live() {
        assert_eq!(actual_algorithms().count(),5);
        for id in [SPIKE_IDENTITY.algorithm_id,SPIKE_DROP_IDENTITY.algorithm_id] {
            assert!(automatic_actual_supported(id));
        }
        assert!(!automatic_actual_supported(RESISTANCE_SHORT_IDENTITY.algorithm_id));
        for id in [DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id,
            DirectionalTrianglesParams::<false>::IDENTITY.algorithm_id] {
            assert!(actual_algorithms().any(|entry| entry.algorithm_id == id));
            assert!(automatic_actual_supported(id));
        }
        assert!(!automatic_actual_supported(TRIANGLES_IDENTITY.algorithm_id));
        assert!(!automatic_actual_supported("unknown"));
    }

    #[test]
    fn triangle_description_is_versioned_and_not_executable() {
        let id = TRIANGLES_IDENTITY.algorithm_id;
        let schema = algorithm_description(id, "1").unwrap();
        assert_eq!(schema.identity, TRIANGLES_IDENTITY);
        assert!(algorithm_description(id, "1.0.0").is_none());
        assert!(algorithm_description("unknown", "1").is_none());
        assert!(algorithm_registration(id).is_none());
        assert!(numeric_parameters(id).is_none());
        assert!(algorithm_fields(id).is_none());
        let defaults = schema.defaults();
        assert_eq!(defaults, json!(TrianglesParams::default()));
        assert_eq!(schema.decode(json!({})).unwrap(), defaults);
        assert_eq!(defaults["signalMode"], "recognition");
        let fields = (schema.fields)();
        let fields = fields.as_array().unwrap();
        assert_eq!(fields.len(), 40);
        assert_eq!(fields.iter().map(|f| f["key"].as_str().unwrap()).collect::<BTreeSet<_>>(),
            defaults.as_object().unwrap().keys().map(String::as_str).collect());
        let params = schema.decode(json!({"signalMode":"retest","timeframes":["2h","1m"],"touchAtr":0.125})).unwrap();
        assert_eq!(params["signalMode"], "retest");
        assert_eq!(params["timeframes"], json!(["2h","1m"]));
        assert_eq!(params["touchAtr"], json!(0.125));
        for invalid in [json!({"signalMode":"late"}), json!({"timeframes":["1m","1m"]}),
            json!({"triangleStyle":{}}), json!({"minBars":200,"maxBars":100})] {
            assert!(schema.decode(invalid).is_err());
        }
        for entry in ALGORITHMS {
            let identity = entry.identity;
            let old = algorithm_description(identity.algorithm_id, identity.version).unwrap();
            assert_eq!(old.identity, identity);
            assert_eq!(old.decode(old.defaults()).unwrap(), old.defaults());
            assert!(algorithm_description(identity.algorithm_id, "unknown").is_none());
        }
    }

    #[test]
    fn registrations_preserve_live_paths_and_numeric_identity() {
        let expected = [
            (SPIKE_IDENTITY, Some("")),
            (SPIKE_DROP_IDENTITY, Some(":price_drop_volume_spike")),
            (RESISTANCE_SHORT_IDENTITY, None),
        ];
        assert_eq!(ALGORITHMS.len(), expected.len());
        for (entry, (identity, suffix)) in ALGORITHMS.iter().zip(expected) {
            assert_eq!(entry.identity, identity);
            let id = identity.algorithm_id;
            match (entry.fixed, entry.adaptive, entry.numeric, suffix) {
                (FixedLivePath::Numeric { checkpoint_suffix }, AdaptiveLivePath::Numeric, Some(numeric), Some(expected)) => {
                    assert_eq!(checkpoint_suffix, expected);
                    let params = (numeric.defaults)();
                    assert_eq!(params.algorithm_id(), id);
                    assert_eq!(params.algorithm_version(), numeric.version);
                    assert_eq!(numeric.version, identity.version);
                }
                (FixedLivePath::Native, AdaptiveLivePath::Native, None, None) => {}
                _ => panic!("inconsistent registration for {id}"),
            }
        }
        assert!(algorithm_registration("unknown-algorithm").is_none());
    }

    #[test]
    fn parameter_decoder_preserves_the_registered_wire_shape() {
        for expected in [AlgorithmParams::Spike(SpikeParams::default()), AlgorithmParams::SpikeDrop(SpikeDropParams::default())] {
            let value = serde_json::to_value(&expected).unwrap();
            let registration = numeric_parameters(expected.algorithm_id()).unwrap();
            assert_eq!((registration.defaults)(), expected);
            let decoded = (registration.decode)(value.clone()).unwrap();
            assert_eq!(decoded, expected);
            assert_eq!(serde_json::to_value(decoded).unwrap(), value);
        }
        assert!(numeric_parameters("unknown-algorithm").is_none());
        assert!(numeric_parameters(crate::resistance::RESISTANCE_SHORT_ALGORITHM_ID).is_none());
    }

    #[test]
    fn metadata_matches_the_actual_serialized_parameters_of_each_module() {
        for (id, params) in [
            (
                SPIKE_ALGORITHM_ID,
                serde_json::to_value(SpikeParams::default()).unwrap(),
            ),
            (
                SPIKE_DROP_ALGORITHM_ID,
                serde_json::to_value(SpikeDropParams::default()).unwrap(),
            ),
        ] {
            let fields = algorithm_fields(id).unwrap();
            let fields = fields.as_array().unwrap();
            let keys: BTreeSet<_> = fields
                .iter()
                .map(|field| field["key"].as_str().unwrap())
                .collect();
            assert_eq!(
                keys,
                params
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect()
            );
            assert_eq!(keys.len(), fields.len());
            for field in fields {
                let key = field["key"].as_str().unwrap();
                assert_eq!(field["type"] == "decimal", params[key].is_string());
                assert!(field["min"].is_number() && field["max"].is_number());
                assert!(
                    field["optimization"]["values"]
                        .as_array()
                        .is_some_and(|v| !v.is_empty())
                );
                for value in field["optimization"]["values"].as_array().unwrap() {
                    assert_eq!(value.is_string(), params[key].is_string());
                }
            }
        }
        assert!(algorithm_fields("not_registered").is_none());
    }
}
