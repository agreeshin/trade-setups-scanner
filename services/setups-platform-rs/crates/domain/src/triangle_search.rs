use super::{DirectionalTrianglesParams, GeometryTrianglesParams, SignalMode, TrianglesParams};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, MapAccess, SeqAccess, Visitor},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt};

pub const MAX_COORDINATE_CHOICES: usize = 64;
const FRAMES: [&str; 12] = [
    "1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
];

#[derive(Clone, Copy)]
enum Kind {
    Mode,
    Frames,
    Flag,
    Integer(u32, u32),
    Decimal(u32),
}
use Kind::*;

// Only independent bounds belong here. Cross-field constraints are checked on
// the complete candidate by TriangleParams::validate, never against defaults.
const FIELDS: &[(&str, &str, &str, &str, Kind)] = &[
    (
        "signalMode",
        "Режим выдачи сигнала",
        "",
        "Определяет, в какой момент выдавать сигнал: сразу при распознавании фигуры, после подтверждённого пробоя или после возврата к пробитой границе.",
        Mode,
    ),
    (
        "timeframes",
        "Таймфреймы в порядке приоритета",
        "",
        "Периоды графика, на которых ищется фигура. Первый — главный; остальные добавляют подтверждающие масштабы.",
        Frames,
    ),
    (
        "bullish",
        "Бычьи фигуры",
        "",
        "Искать фигуры, после которых ожидается рост цены.",
        Flag,
    ),
    (
        "bearish",
        "Медвежьи фигуры",
        "",
        "Искать фигуры, после которых ожидается снижение цены.",
        Flag,
    ),
    (
        "bullishAscending",
        "Бычьи восходящие",
        "",
        "Учитывать бычьи фигуры с растущими минимумами и почти ровной верхней границей.",
        Flag,
    ),
    (
        "bullishDescending",
        "Бычьи нисходящие",
        "",
        "Учитывать бычьи фигуры со снижающимися максимумами и почти ровной нижней границей.",
        Flag,
    ),
    (
        "bullishSymmetrical",
        "Бычьи симметричные",
        "",
        "Учитывать бычьи фигуры, у которых верхняя граница снижается, а нижняя растёт.",
        Flag,
    ),
    (
        "bearishAscending",
        "Медвежьи восходящие",
        "",
        "Учитывать медвежьи фигуры с растущими минимумами и почти ровной верхней границей.",
        Flag,
    ),
    (
        "bearishDescending",
        "Медвежьи нисходящие",
        "",
        "Учитывать медвежьи фигуры со снижающимися максимумами и почти ровной нижней границей.",
        Flag,
    ),
    (
        "bearishSymmetrical",
        "Медвежьи симметричные",
        "",
        "Учитывать медвежьи фигуры, у которых верхняя граница снижается, а нижняя растёт.",
        Flag,
    ),
    (
        "requirePole",
        "Требовать флагшток",
        "",
        "Требовать перед фигурой сильное движение цены, которое подтверждает импульс.",
        Flag,
    ),
    (
        "requirePoleCorrection",
        "Ограничить глубину коррекции флагштока",
        "",
        "Отсекать фигуры, где откат от импульса оказался слишком глубоким.",
        Flag,
    ),
    (
        "maxPoleCorrectionPct",
        "Максимальная глубина коррекции флагштока",
        "%",
        "Наибольший допустимый откат от края импульса до начала фигуры, в процентах от высоты импульса.",
        Decimal(100),
    ),
    (
        "requireCounterCandle",
        "Ограничить откат одной свечой",
        "",
        "Отсекать фигуры, где одна свеча откатилась против импульса слишком сильно.",
        Flag,
    ),
    (
        "maxCounterCandlePct",
        "Максимальный откат одной свечой",
        "%",
        "Наибольший допустимый откат одной свечой, в процентах от высоты импульса.",
        Decimal(100),
    ),
    (
        "minPoleRatio",
        "Минимальное отношение импульса к высоте",
        "×",
        "Во сколько раз импульс должен быть сильнее высоты фигуры.",
        Decimal(10000),
    ),
    (
        "maxPoleBars",
        "Максимальная длина флагштока",
        "свечей",
        "Наибольшее число свечей, за которое должен уложиться импульс перед фигурой.",
        Integer(1, 2048),
    ),
    (
        "atrPeriod",
        "Период ATR",
        "свечей",
        "Число свечей для расчёта средней волатильности. Чем больше период, тем плавнее адаптация к изменчивости рынка.",
        Integer(1, setups_indicators::MAX_WINDOW),
    ),
    (
        "leftBars",
        "Опор слева",
        "свечей",
        "Сколько свечей слева должна превышать вершина или впадина, чтобы считаться экстремумом.",
        Integer(1, 256),
    ),
    (
        "rightBars",
        "Опор справа",
        "свечей",
        "Сколько свечей справа должна превышать вершина или впадина, чтобы считаться экстремумом.",
        Integer(1, 256),
    ),
    (
        "minWaveAtr",
        "Минимальная волна",
        "ATR",
        "Наименьший размер колебания цены, который учитывается при поиске фигуры; измеряется в единицах средней волатильности.",
        Decimal(10000),
    ),
    (
        "minBars",
        "Минимальная длина",
        "свечей",
        "Минимальное число свечей, которое должна занимать фигура.",
        Integer(1, 2048),
    ),
    (
        "maxBars",
        "Максимальная длина",
        "свечей",
        "Максимальное число свечей, которое может занимать фигура.",
        Integer(1, 2048),
    ),
    (
        "minHeightAtr",
        "Минимальная высота",
        "ATR",
        "Минимальная высота фигуры в единицах средней волатильности.",
        Decimal(10000),
    ),
    (
        "touchAtr",
        "Допуск касания",
        "ATR",
        "Насколько близко цена должна подойти к границе фигуры, чтобы касание засчиталось.",
        Decimal(10000),
    ),
    (
        "minTouches",
        "Минимум касаний",
        "",
        "Сколько раз цена должна коснуться границ фигуры.",
        Integer(4, 512),
    ),
    (
        "minCompressionPct",
        "Минимальное сжатие",
        "%",
        "Насколько фигура должна сужаться к своему концу.",
        Decimal(100),
    ),
    (
        "flatPct",
        "Горизонтальность",
        "%",
        "Насколько ровной должна быть граница фигуры, чтобы считаться горизонтальной.",
        Decimal(100),
    ),
    (
        "minInsidePct",
        "Закрытий внутри",
        "%",
        "Какая доля свечей должна закрыться внутри фигуры.",
        Decimal(100),
    ),
    (
        "requireOscillations",
        "Требовать колебания",
        "",
        "Проверять, что цена действительно колеблется внутри фигуры, а не идёт одним движением.",
        Flag,
    ),
    (
        "minUpperThirdPct",
        "Минимальная доля в верхней трети",
        "%",
        "Какая доля свечей должна побывать в верхней трети фигуры.",
        Decimal(100),
    ),
    (
        "minLowerThirdPct",
        "Минимальная доля в нижней трети",
        "%",
        "Какая доля свечей должна побывать в нижней трети фигуры.",
        Decimal(100),
    ),
    (
        "minTransitions",
        "Минимум переходов между третями",
        "",
        "Сколько раз цена должна перейти между верхней и нижней третями фигуры.",
        Integer(0, 511),
    ),
    (
        "gapLeftMinutes",
        "Отступ слева",
        "мин",
        "Сколько минут истории нужно перед фигурой для её проверки.",
        Integer(0, u32::MAX),
    ),
    (
        "gapRightMinutes",
        "Отступ справа",
        "мин",
        "Сколько минут истории нужно после фигуры для её проверки.",
        Integer(0, u32::MAX),
    ),
    (
        "breakoutAtr",
        "Запас пробоя",
        "ATR",
        "Насколько цена должна выйти за границу фигуры, чтобы пробой считался подтверждённым.",
        Decimal(10000),
    ),
    (
        "breakoutBars",
        "Закрытий для пробоя",
        "свечей",
        "Сколько свечей должно закрыться за границей фигуры для подтверждения пробоя.",
        Integer(1, 2048),
    ),
    (
        "requireVolumeFade",
        "Требовать затухание объёма",
        "",
        "Требовать снижения объёма торгов по мере формирования фигуры.",
        Flag,
    ),
    (
        "requireVolumeSpike",
        "Требовать всплеск объёма при пробое",
        "",
        "Требовать заметного роста объёма при пробое границы.",
        Flag,
    ),
    (
        "volumeMultiplier",
        "Множитель объёма",
        "×",
        "Во сколько раз объём при пробое должен превышать обычный объём.",
        Decimal(10000),
    ),
];

const GEOMETRY_FIELDS: &[(&str, &str, &str, &str, Kind)] = &[
    (
        "multiScale",
        "Поиск на нескольких масштабах",
        "",
        "Искать фигуры одновременно на нескольких таймфреймах и объединять подтверждения.",
        Flag,
    ),
    (
        "useWicks",
        "Учитывать тени свечей",
        "",
        "Учитывать тени свечей при определении границ и экстремумов.",
        Flag,
    ),
    (
        "minAmplitudePct",
        "Минимальная амплитуда",
        "%",
        "Минимальный размах цены внутри фигуры, в процентах.",
        Integer(1, 100),
    ),
    (
        "minWaveTransitions",
        "Минимум переходов между границами",
        "",
        "Сколько раз цена должна перейти между границами фигуры.",
        Integer(0, 511),
    ),
    (
        "minQuality",
        "Минимальное качество",
        "баллов",
        "Минимальный балл формы и импульса, при котором фигура допускается.",
        Integer(0, 100),
    ),
];

pub fn parameter_description(key: &str) -> Option<&'static str> {
    FIELDS
        .iter()
        .chain(GEOMETRY_FIELDS)
        .find(|field| field.0 == key)
        .map(|field| field.3)
}

pub fn triangles_fields() -> Value {
    fields(json!(TrianglesParams::default()))
}

impl<const B: bool> GeometryTrianglesParams<B> {
    pub fn fields() -> Value {
        directional_fields(json!(Self::default()))
    }

    /// Only v2 admits geometry axes. Legacy parsing must reject them before search.
    pub fn search_domains(axes: BTreeMap<String, Vec<Value>>) -> Result<TriangleSearchDomains, &'static str> {
        let defaults = json!(Self::default());
        if axes.keys().any(|key| defaults.get(key).is_none()) {
            return Err("unknown_triangle_coordinate");
        }
        TriangleSearchDomains::normalize_axes(axes, GEOMETRY_FIELDS)
    }
}

fn directional_fields(defaults: Value) -> Value {
    let mut result = fields(defaults);
    result.as_array_mut().unwrap().sort_by_key(|field| match field["key"].as_str() {
        Some("signalMode" | "timeframes") => 0,
        Some(key) if key.ends_with("Ascending") => 1,
        Some(key) if key.ends_with("Symmetrical") => 2,
        Some(key) if key.ends_with("Descending") => 3,
        _ => 4,
    });
    result
}

impl<const B: bool> DirectionalTrianglesParams<B> {
    pub fn fields() -> Value {
        directional_fields(json!(Self::default()))
    }

    pub fn validate_domains(domains: &TriangleSearchDomains) -> Result<(), &'static str> {
        let defaults = json!(Self::default());
        if domains.dimensions().any(|(key, _)| defaults.get(key).is_none()) {
            return Err("unknown_triangle_coordinate");
        }
        Ok(())
    }
}

fn fields(defaults: Value) -> Value {
    Value::Array(FIELDS.iter().chain(GEOMETRY_FIELDS).filter(|f| defaults.get(f.0).is_some()).map(|&(key,label,unit,description,kind)| {
        let mut field = match kind {
            Mode => json!({"type":"enum","wireType":"string","options":[SignalMode::Recognition,SignalMode::Breakout,SignalMode::Retest],
                "optionLabels":["Распознавание","Подтверждённый пробой","Ретест"]}),
            Frames => json!({"type":"timeframe_list","wireType":"array","options":FRAMES,
                "ordered":true,"uniqueItems":true,"minItems":1,"maxItems":FRAMES.len()}),
            Flag => json!({"type":"boolean","wireType":"boolean","options":[false,true]}),
            Integer(min,max) => json!({"type":"integer","wireType":"number","min":min,"max":max,"step":1}),
            Decimal(max) => json!({"type":"decimal","wireType":"number","min":0,"max":max}),
        };
        let default = &defaults[key];
        let values = match kind {
            Mode | Flag => field["options"].clone(),
            Frames => json!([default,["15m","1h"],["1h","15m"]]),
            _ => json!([default]),
        };
        field["key"] = json!(key);
        field["pointer"] = json!(format!("/{key}"));
        field["label"] = json!(label);
        field["unit"] = json!(unit);
        field["description"] = json!(description);
        field["default"] = default.clone();
        field["optimization"] = json!({"enabledByDefault":false,"values":values,"maxChoices":MAX_COORDINATE_CHOICES});
        field
    }).collect())
}

fn kind(key: &str, extra: &[(&str, &str, &str, &str, Kind)]) -> Result<Kind, &'static str> {
    FIELDS
        .iter()
        .chain(extra)
        .find(|f| f.0 == key)
        .map(|f| f.4)
        .ok_or("unknown_triangle_coordinate")
}

fn normalize(kind: Kind, value: Value) -> Result<Value, &'static str> {
    let invalid = "invalid_triangle_choice";
    match kind {
        Integer(min, max) => value
            .as_u64()
            .filter(|n| (min as u64..=max as u64).contains(n))
            .map(|n| json!(n)),
        Decimal(max) => value
            .as_f64()
            .filter(|n| (0.0..=max as f64).contains(n))
            .map(|n| json!(if n == 0. { 0. } else { n })),
        Flag => value.is_boolean().then_some(value),
        Mode if value.is_string() => serde_json::from_value::<SignalMode>(value)
            .ok()
            .map(|mode| json!(mode)),
        Frames => {
            let list = value.as_array().ok_or(invalid)?;
            if !(1..=FRAMES.len()).contains(&list.len())
                || list.iter().enumerate().any(|(i, tf)| {
                    !tf.as_str().is_some_and(|s| FRAMES.contains(&s)) || list[..i].contains(tf)
                })
            {
                return Err(invalid);
            }
            Some(value)
        }
        _ => None,
    }
    .ok_or(invalid)
}

/// Sorted keys and choices; each ordered frame list is one indivisible choice.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct TriangleSearchDomains(BTreeMap<String, Vec<Value>>);

impl TriangleSearchDomains {
    pub fn new(axes: BTreeMap<String, Vec<Value>>) -> Result<Self, &'static str> {
        Self::normalize_axes(axes, &[])
    }

    fn normalize_axes(mut axes: BTreeMap<String, Vec<Value>>, extra: &[(&str, &str, &str, &str, Kind)]) -> Result<Self, &'static str> {
        for (key, values) in &mut axes {
            let kind = kind(key, extra)?;
            if !(1..=MAX_COORDINATE_CHOICES).contains(&values.len()) {
                return Err("invalid_triangle_domain_size");
            }
            for value in values.iter_mut() {
                *value = normalize(kind, value.take())?;
            }
            values.sort_by(|a, b| match (a.as_f64(), b.as_f64()) {
                (Some(x), Some(y)) => x.total_cmp(&y),
                _ => a.to_string().cmp(&b.to_string()),
            });
            if values.windows(2).any(|p| p[0] == p[1]) {
                return Err("duplicate_triangle_choice");
            }
        }
        Ok(Self(axes))
    }

    pub fn dimensions(&self) -> impl ExactSizeIterator<Item = (&str, &[Value])> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_slice()))
    }

    /// Proposal count before joint validation. None means larger than u128::MAX.
    pub fn combination_count(&self) -> Option<u128> {
        self.0
            .values()
            .try_fold(1u128, |n, v| n.checked_mul(v.len() as u128))
    }

    pub fn candidate(
        &self,
        base: &TrianglesParams,
        indices: &[usize],
    ) -> Result<TrianglesParams, &'static str> {
        if indices.len() != self.0.len() {
            return Err("invalid_triangle_coordinate_vector");
        }
        let mut effective = json!(base);
        for ((key, values), &index) in self.dimensions().zip(indices) {
            effective[key] = values
                .get(index)
                .ok_or("triangle_coordinate_index_out_of_range")?
                .clone();
        }
        serde_json::from_value(effective).map_err(|_| "invalid_effective_triangle_parameters")
    }

    /// Last axis varies fastest. Works even if the whole product exceeds u128.
    pub fn candidate_at(
        &self,
        base: &TrianglesParams,
        mut ordinal: u128,
    ) -> Result<TrianglesParams, &'static str> {
        let mut indices = vec![0; self.0.len()];
        for (index, values) in indices.iter_mut().zip(self.0.values()).rev() {
            let radix = values.len() as u128;
            *index = (ordinal % radix) as usize;
            ordinal /= radix;
        }
        if ordinal != 0 {
            return Err("triangle_combination_index_out_of_range");
        }
        self.candidate(base, &indices)
    }
}

struct Choices(Vec<Value>);
impl<'de> Deserialize<'de> for Choices {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Array;
        impl<'de> Visitor<'de> for Array {
            type Value = Choices;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a bounded list of triangle choices")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Choices, A::Error> {
                let mut values = Vec::new();
                while let Some(value) = seq.next_element()? {
                    if values.len() == MAX_COORDINATE_CHOICES {
                        return Err(de::Error::custom("invalid_triangle_domain_size"));
                    }
                    values.push(value);
                }
                Ok(Choices(values))
            }
        }
        d.deserialize_seq(Array)
    }
}

impl<'de> Deserialize<'de> for TriangleSearchDomains {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Domains;
        impl<'de> Visitor<'de> for Domains {
            type Value = TriangleSearchDomains;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a triangle search map")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut axes = BTreeMap::new();
                while let Some(key) = map.next_key::<String>()? {
                    kind(&key, &[]).map_err(de::Error::custom)?;
                    if axes.contains_key(&key) {
                        return Err(de::Error::custom("duplicate_triangle_coordinate"));
                    }
                    axes.insert(key, map.next_value::<Choices>()?.0);
                }
                TriangleSearchDomains::new(axes).map_err(de::Error::custom)
            }
        }
        d.deserialize_map(Domains)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn domains(value: Value) -> TriangleSearchDomains {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn geometry_metadata_and_domains_match_each_indicator_without_expanding_v1() {
        fn check<const B: bool>(foreign: &str) {
            let fields = GeometryTrianglesParams::<B>::fields();
            let fields = fields.as_array().unwrap();
            let legacy = DirectionalTrianglesParams::<B>::fields();
            let old = legacy.as_array().unwrap();
            assert_eq!(&fields[..old.len()], old);
            assert_eq!(fields.len(), old.len() + 5);
            let mut defaults = json!(setups_indicators::GeometryTriangles::<B>::default());
            defaults["signalMode"] = json!("recognition");
            let parse = |v| GeometryTrianglesParams::<B>::search_domains(serde_json::from_value(v).unwrap());
            for field in fields {
                let key = field["key"].as_str().unwrap();
                assert_eq!(defaults.as_object_mut().unwrap().remove(key).unwrap(), field["default"]);
                let choices = json!({(key):field["optimization"]["values"]});
                parse(choices.clone()).unwrap();
                if GEOMETRY_FIELDS.iter().any(|f| f.0 == key) {
                    assert!(serde_json::from_value::<TriangleSearchDomains>(choices).is_err());
                    let values = if field["type"] == "boolean" {
                        vec![json!(true), json!(false), json!(1), json!("false")]
                    } else {
                        let min = field["min"].as_i64().unwrap();
                        let max = field["max"].as_i64().unwrap();
                        vec![json!(min), json!(max), json!(min-1), json!(max+1), json!(1.5)]
                    };
                    for (i, value) in values.into_iter().enumerate() {
                        let mut p = json!(GeometryTrianglesParams::<B>::default());
                        p[key] = value.clone();
                        assert_eq!(parse(json!({(key):[value]})).is_ok(), i < 2, "{key}");
                        assert_eq!(serde_json::from_value::<GeometryTrianglesParams<B>>(p).is_ok(), i < 2, "{key}");
                    }
                }
            }
            assert!(defaults.as_object().unwrap().is_empty());
            let axes = parse(json!({"minQuality":[88,0],"useWicks":[true,false],"minTransitions":[2,3],"minWaveTransitions":[1,4]})).unwrap();
            assert_eq!(axes.combination_count(), Some(16));
            assert_eq!(json!(axes)["minQuality"], json!([0,88]));
            assert!(DirectionalTrianglesParams::<B>::validate_domains(&axes).is_err());
            assert!(parse(json!({(foreign):[true]})).is_err());
            assert!(parse(json!({"minQuality":[88,88]})).is_err());
        }
        check::<true>("bearishAscending");
        check::<false>("bullishDescending");
    }

    #[test]
    fn descriptors_match_serialization_and_core_limits() {
        let defaults = json!(TrianglesParams::default());
        let mut remaining = defaults.as_object().unwrap().clone();
        for field in triangles_fields().as_array().unwrap() {
            let key = field["key"].as_str().unwrap();
            assert_eq!(remaining.remove(key).unwrap(), field["default"]);
            assert_eq!(
                defaults.pointer(field["pointer"].as_str().unwrap()),
                Some(&field["default"])
            );
            assert!(
                field["label"]
                    .as_str()
                    .unwrap()
                    .contains(|ch: char| !ch.is_ascii())
            );
            let axis = domains(json!({(key):field["optimization"]["values"]}));
            for i in 0..axis.combination_count().unwrap() {
                axis.candidate_at(&TrianglesParams::default(), i).unwrap();
            }
            if field["wireType"] == "number" {
                let min = field["min"].as_u64().unwrap();
                let max = field["max"].as_u64().unwrap();
                for (n, valid) in [
                    (min as i64 - 1, false),
                    (min as i64, true),
                    (max as i64, true),
                    (max as i64 + 1, false),
                ] {
                    let mut params = json!({"minBars":1,"maxBars":2048,"minUpperThirdPct":0,"minLowerThirdPct":0});
                    params[key] = json!(n);
                    assert_eq!(
                        serde_json::from_value::<TrianglesParams>(params).is_ok(),
                        valid,
                        "{key} {n}"
                    );
                    assert_eq!(
                        serde_json::from_value::<TriangleSearchDomains>(json!({(key):[n]})).is_ok(),
                        valid,
                        "{key} {n}"
                    );
                }
            }
        }
        assert!(remaining.is_empty(), "{remaining:?}");
        let all = domains(json!({"timeframes":[FRAMES]}));
        assert_eq!(
            all.candidate_at(&Default::default(), 0)
                .unwrap()
                .indicator
                .timeframes,
            FRAMES
        );
    }

    #[test]
    fn ordered_frames_and_numeric_choices_preserve_fixed_base() {
        let base: TrianglesParams =
            serde_json::from_value(json!({"minTouches":17,"bullish":false})).unwrap();
        let a = domains(
            json!({"touchAtr":[10,0.125,2],"timeframes":[["2h","1m"],["1m","2h"]],"signalMode":["retest","breakout"]}),
        );
        let b: TriangleSearchDomains = serde_json::from_str(r#"{"signalMode":["breakout","retest"],"timeframes":[["1m","2h"],["2h","1m"]],"touchAtr":[2.0,1.25e-1,10]}"#).unwrap();
        assert_eq!(a, b);
        assert_eq!(domains(json!(a)), a);
        assert_eq!(a.combination_count(), Some(12));
        assert_eq!(
            a.dimensions().map(|(k, _)| k).collect::<Vec<_>>(),
            ["signalMode", "timeframes", "touchAtr"]
        );
        for i in 0..12usize {
            let p = a.candidate_at(&base, i as u128).unwrap();
            assert_eq!(p, a.candidate(&base, &[i / 6, i / 3 % 2, i % 3]).unwrap());
            assert_eq!(
                p.signal_mode,
                [SignalMode::Breakout, SignalMode::Retest][i / 6]
            );
            assert_eq!(
                p.indicator.timeframes,
                [["1m", "2h"], ["2h", "1m"]][i / 3 % 2]
            );
            assert_eq!(p.indicator.touch_atr, [0.125, 2., 10.][i % 3]);
            assert_eq!(p.indicator.min_touches, 17);
            assert!(!p.indicator.bullish);
        }
        assert!(a.candidate_at(&base, 12).is_err());
        assert!(a.candidate(&base, &[0, 0]).is_err());
        assert!(a.candidate(&base, &[0, 0, 3]).is_err());
        let empty = domains(json!({}));
        assert_eq!(empty.combination_count(), Some(1));
        assert_eq!(empty.candidate(&base, &[]).unwrap(), base);
    }

    #[test]
    fn joint_constraints_apply_only_after_all_choices() {
        let d = domains(
            json!({"minBars":[200],"maxBars":[199,200],"minUpperThirdPct":[90.5],"minLowerThirdPct":[9.5,10]}),
        );
        assert_eq!(d.combination_count(), Some(4));
        let valid: Vec<_> = (0..4)
            .filter_map(|i| d.candidate_at(&Default::default(), i).ok())
            .collect();
        assert_eq!(valid.len(), 1);
        let p = &valid[0].indicator;
        assert_eq!(
            (
                p.min_bars,
                p.max_bars,
                p.min_upper_third_pct,
                p.min_lower_third_pct
            ),
            (200, 200, 90.5, 9.5)
        );
    }

    #[test]
    fn rejects_duplicates_wrong_types_and_unbounded_choices() {
        for raw in [
            r#"{"minBars":[1],"minBars":[2]}"#,
            r#"{"touchAtr":[1,1.0]}"#,
            r#"{"touchAtr":[0,-0.0]}"#,
            r#"{"signalMode":["unknown"]}"#,
            r#"{"timeframes":[["1m","1m"]]}"#,
            r#"{"timeframes":[["10h"]]}"#,
            r#"{"timeframes":[["1m"],["1m"]]}"#,
            r#"{"timeframes":["1m"]}"#,
            r#"{"timeframes":[[]]}"#,
            r#"{"atrPeriod":[1.1]}"#,
            r#"{"minWaveAtr":["1"]}"#,
            r#"{"requirePole":[1]}"#,
            r#"{"triangleStyle":[true]}"#,
            r#"{"minBars":[]}"#,
        ] {
            assert!(
                serde_json::from_str::<TriangleSearchDomains>(raw).is_err(),
                "{raw}"
            );
        }
        assert!(
            serde_json::from_value::<TriangleSearchDomains>(
                json!({"maxBars":(1..=65).collect::<Vec<_>>()})
            )
            .is_err()
        );
    }

    #[test]
    fn overflowing_product_still_supports_direct_access() {
        let mut axes = BTreeMap::new();
        for &(key, _, _, _, kind) in FIELDS {
            let start = match kind {
                Integer(min, _) => min,
                Decimal(_) => 0,
                _ => continue,
            };
            axes.insert(
                key.to_owned(),
                (start..start + 64).map(|v| json!(v)).collect(),
            );
        }
        let d = TriangleSearchDomains::new(axes).unwrap();
        assert_eq!(d.combination_count(), None);
        let base = TrianglesParams::default();
        let p = d.candidate(&base, &vec![1; d.dimensions().len()]).unwrap();
        assert_eq!(p.indicator.min_bars, 2);
        assert_eq!(d.candidate_at(&base, 0).unwrap().indicator.min_bars, 1);
    }
}
