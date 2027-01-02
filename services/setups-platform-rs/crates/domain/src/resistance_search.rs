//! Resistance-only forms/search adapter. Legacy algorithm_fields is unchanged.
//! An operation owns <=16*64 choices; each choice is a scalar or <=12 TFs.
//! Count/index operations retain no Cartesian product, cache, or history.
use super::{
    ParameterError, ResistanceDecimal, ResistanceShortParams, ResistanceTimeframe,
    ResistanceTimeframes,
};
use crate::decimal::{Decimal, compare_scaled};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, DeserializeSeed},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt};

pub const MAX_COORDINATE_CHOICES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ResistanceCoordinate {
    ApproachDistancePct,
    MinScore,
    CooldownMinutes,
    RequireDivergence,
    PivotLeftMinutes,
    PivotRightMinutes,
    PivotConfirmationMinutes,
    ImbalanceTimeframes,
    ImbalanceMinWidthPercent,
    DivergenceTimeframes,
    DivergenceLength,
    DivergenceLeftBars,
    DivergenceRightBars,
    DivergenceMaxLag,
    DivergenceMaxDistance,
    DivergenceMinMultiplicity,
}
#[derive(Clone, Copy)]
enum Kind {
    Decimal,
    Integer,
    Boolean,
    TimeframeSet,
}
impl ResistanceCoordinate {
    pub const ALL: [Self; 16] = [
        Self::ApproachDistancePct,
        Self::MinScore,
        Self::CooldownMinutes,
        Self::RequireDivergence,
        Self::PivotLeftMinutes,
        Self::PivotRightMinutes,
        Self::PivotConfirmationMinutes,
        Self::ImbalanceTimeframes,
        Self::ImbalanceMinWidthPercent,
        Self::DivergenceTimeframes,
        Self::DivergenceLength,
        Self::DivergenceLeftBars,
        Self::DivergenceRightBars,
        Self::DivergenceMaxLag,
        Self::DivergenceMaxDistance,
        Self::DivergenceMinMultiplicity,
    ];

    pub fn pointer(self) -> &'static str {
        match self {
            Self::ApproachDistancePct => "/approachDistancePct",
            Self::MinScore => "/minScore",
            Self::CooldownMinutes => "/cooldownMinutes",
            Self::RequireDivergence => "/requireDivergence",
            Self::PivotLeftMinutes => "/pivot/leftMinutes",
            Self::PivotRightMinutes => "/pivot/rightMinutes",
            Self::PivotConfirmationMinutes => "/pivot/confirmationMinutes",
            Self::ImbalanceTimeframes => "/imbalance/timeframes",
            Self::ImbalanceMinWidthPercent => "/imbalance/minWidthPercent",
            Self::DivergenceTimeframes => "/divergenceTimeframes",
            Self::DivergenceLength => "/divergence/length",
            Self::DivergenceLeftBars => "/divergence/leftBars",
            Self::DivergenceRightBars => "/divergence/rightBars",
            Self::DivergenceMaxLag => "/divergence/maxLag",
            Self::DivergenceMaxDistance => "/divergence/maxDistance",
            Self::DivergenceMinMultiplicity => "/divergence/minMultiplicity",
        }
    }
    pub fn key(self) -> String {
        self.pointer()[1..].replace('/', ".")
    }
    fn kind(self) -> Kind {
        match self {
            Self::ApproachDistancePct | Self::ImbalanceMinWidthPercent => Kind::Decimal,
            Self::RequireDivergence => Kind::Boolean,
            Self::ImbalanceTimeframes | Self::DivergenceTimeframes => Kind::TimeframeSet,
            _ => Kind::Integer,
        }
    }
    fn normalized(self, value: Value) -> Result<Value, ParameterError> {
        let mut effective = serde_json::to_value(ResistanceShortParams::default())
            .expect("typed defaults serialize");
        *effective
            .pointer_mut(self.pointer())
            .expect("declared resistance coordinate") = value;
        let params: ResistanceShortParams = serde_json::from_value(effective)
            .map_err(|_| ParameterError("invalid_resistance_coordinate_value"))?;
        let canonical = serde_json::to_value(params).expect("typed parameters serialize");
        Ok(canonical
            .pointer(self.pointer())
            .expect("declared resistance coordinate")
            .clone())
    }
}
impl Serialize for ResistanceCoordinate {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.key())
    }
}
impl<'de> Deserialize<'de> for ResistanceCoordinate {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct CoordinateVisitor;
        impl de::Visitor<'_> for CoordinateVisitor {
            type Value = ResistanceCoordinate;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a resistance coordinate key")
            }
            fn visit_str<E: de::Error>(self, key: &str) -> Result<Self::Value, E> {
                ResistanceCoordinate::ALL
                    .into_iter()
                    .find(|c| c.key() == key)
                    .ok_or_else(|| E::custom("unknown_resistance_coordinate"))
            }
        }
        deserializer.deserialize_str(CoordinateVisitor)
    }
}

/// Same object-of-choice-arrays shape as optimizer SearchMap. Missing keys stay
/// fixed at the supplied base. The 64 bound is per axis, never per product.
// TODO(registry): consume these descriptors/domains in forms and optimizer before
// enabling resistance_short; old numeric-only metadata consumers cannot do so.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ResistanceSearchDomains(BTreeMap<ResistanceCoordinate, Box<[Value]>>);
impl ResistanceSearchDomains {
    pub fn new(
        domains: BTreeMap<ResistanceCoordinate, Vec<Value>>,
    ) -> Result<Self, ParameterError> {
        let mut normalized = BTreeMap::new();
        for (coordinate, values) in domains {
            if values.is_empty() || values.len() > MAX_COORDINATE_CHOICES {
                return Err(ParameterError("invalid_resistance_coordinate_domain_size"));
            }
            let mut values: Vec<_> = values
                .into_iter()
                .map(|value| coordinate.normalized(value))
                .collect::<Result<_, _>>()?;
            values.sort_by(|a, b| {
                if a.is_number() && b.is_number() {
                    let a = Decimal::parse(&a.to_string()).expect("canonical exact scalar");
                    let b = Decimal::parse(&b.to_string()).expect("canonical exact scalar");
                    compare_scaled(a, 1, b, 1).expect("bounded resistance scalar comparison")
                } else {
                    a.to_string().cmp(&b.to_string())
                }
            });
            if values.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(ParameterError("duplicate_resistance_coordinate_choice"));
            }
            normalized.insert(coordinate, values.into_boxed_slice());
        }
        Ok(Self(normalized))
    }

    pub fn dimensions(&self) -> impl ExactSizeIterator<Item = (ResistanceCoordinate, &[Value])> {
        self.0
            .iter()
            .map(|(coordinate, values)| (*coordinate, values.as_ref()))
    }

    /// Exact count of the proposal product, not of eagerly validated/retained
    /// trials. Even 64^16 = 2^96 fits u128; no usize truncation or saturation.
    pub fn combination_count(&self) -> u128 {
        self.0.values().fold(1_u128, |count, values| {
            count
                .checked_mul(values.len() as u128)
                .expect("16 bounded axes fit u128")
        })
    }

    /// Adapter for an optimizer's existing vector of per-axis choice indices.
    /// Indices follow dimensions(), not lexicographic String-key map order.
    pub fn candidate(
        &self,
        base: &ResistanceShortParams,
        coordinates: &[usize],
    ) -> Result<ResistanceShortParams, ParameterError> {
        if coordinates.len() != self.0.len() {
            return Err(ParameterError("invalid_resistance_coordinate_vector"));
        }
        let mut index = 0_u128;
        for (values, choice) in self.0.values().zip(coordinates) {
            if *choice >= values.len() {
                return Err(ParameterError("resistance_coordinate_index_out_of_range"));
            }
            index = index * values.len() as u128 + *choice as u128;
        }
        self.candidate_at(base, index)
    }

    /// Mixed-radix random access in stable ALL/dimensions order; the last active
    /// coordinate varies fastest. Only this one effective candidate is built.
    pub fn candidate_at(
        &self,
        base: &ResistanceShortParams,
        mut index: u128,
    ) -> Result<ResistanceShortParams, ParameterError> {
        base.validate()?;
        if index >= self.combination_count() {
            return Err(ParameterError("resistance_combination_index_out_of_range"));
        }
        let mut effective = serde_json::to_value(base).expect("typed parameters serialize");
        for (coordinate, values) in self.0.iter().rev() {
            let choice = (index % values.len() as u128) as usize;
            index /= values.len() as u128;
            *effective
                .pointer_mut(coordinate.pointer())
                .expect("declared resistance coordinate") = values[choice].clone();
        }
        serde_json::from_value(effective)
            .map_err(|_| ParameterError("invalid_effective_resistance_parameters"))
    }
}

struct ChoicesSeed(ResistanceCoordinate);
impl<'de> DeserializeSeed<'de> for ChoicesSeed {
    type Value = Vec<Value>;
    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_seq(self)
    }
}
impl<'de> de::Visitor<'de> for ChoicesSeed {
    type Value = Vec<Value>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a bounded nonempty array of typed choices")
    }
    fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        fn next<'de, T: Deserialize<'de> + Serialize, A: de::SeqAccess<'de>>(
            seq: &mut A,
        ) -> Result<Option<Value>, A::Error> {
            seq.next_element::<T>()?
                .map(|value| serde_json::to_value(value).map_err(de::Error::custom))
                .transpose()
        }
        let mut values = Vec::with_capacity(MAX_COORDINATE_CHOICES);
        loop {
            let value = match self.0.kind() {
                Kind::Decimal => next::<ResistanceDecimal, _>(&mut seq)?,
                Kind::Integer => next::<u32, _>(&mut seq)?,
                Kind::Boolean => next::<bool, _>(&mut seq)?,
                Kind::TimeframeSet => next::<ResistanceTimeframes, _>(&mut seq)?,
            };
            let Some(value) = value else {
                return Ok(values);
            };
            if values.len() == MAX_COORDINATE_CHOICES {
                return Err(de::Error::custom("resistance_coordinate_choice_limit"));
            }
            values.push(value);
        }
    }
}
impl<'de> Deserialize<'de> for ResistanceSearchDomains {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DomainsVisitor;
        impl<'de> de::Visitor<'de> for DomainsVisitor {
            type Value = ResistanceSearchDomains;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a resistance coordinate search map")
            }
            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut domains = BTreeMap::new();
                while let Some(coordinate) = map.next_key::<ResistanceCoordinate>()? {
                    if domains.contains_key(&coordinate) {
                        return Err(de::Error::custom("duplicate_resistance_coordinate"));
                    }
                    domains.insert(coordinate, map.next_value_seed(ChoicesSeed(coordinate))?);
                }
                ResistanceSearchDomains::new(domains).map_err(de::Error::custom)
            }
        }
        deserializer.deserialize_map(DomainsVisitor)
    }
}

/// Additive descriptors only. Decimal bounds/defaults/choices use numeric JSON,
/// unlike legacy algorithm_fields' decimal strings. pointer is authoritative
/// for nested assignment; key is the flat SearchMap key, never a literal leaf.
pub fn resistance_short_fields() -> Value {
    use ResistanceCoordinate::*;
    fn decimal(text: &str) -> Value {
        serde_json::to_value(text.parse::<ResistanceDecimal>().expect("constant decimal"))
            .expect("exact number")
    }
    let defaults =
        serde_json::to_value(ResistanceShortParams::default()).expect("typed defaults serialize");
    Value::Array(ResistanceCoordinate::ALL.into_iter().map(|coordinate| {
        let (label, unit, min, max, values) = match coordinate {
            ApproachDistancePct => ("Distance to resistance", "%", decimal("0.00000001"), json!(10000), json!([decimal("0.5"),1,2])),
            MinScore => ("Minimum score", "points", json!(1), json!(u32::MAX), json!([1,3,5])),
            CooldownMinutes => ("Cooldown", "min", json!(0), json!(super::MAX_COOLDOWN_MINUTES), json!([0,5,15,60])),
            RequireDivergence => ("Require bearish divergence", "", Value::Null, Value::Null, json!([false,true])),
            PivotLeftMinutes => ("Pivot left window", "min", json!(1), json!(setups_indicators::MAX_WINDOW), json!([360,720,1440])),
            PivotRightMinutes => ("Pivot right window", "min", json!(1), json!(setups_indicators::MAX_WINDOW), json!([360,720,1440])),
            PivotConfirmationMinutes => ("Pivot confirmation interval", "min", json!(1), json!(1440), json!([15,60,240])),
            ImbalanceTimeframes => ("Imbalance timeframes", "", Value::Null, Value::Null, json!([["15m","2h"],["1h"],["1h","4h","1d","1w"]])),
            ImbalanceMinWidthPercent => ("Minimum imbalance width", "%", json!(0), json!(10000), json!([decimal("0.5"),1,2])),
            DivergenceTimeframes => ("Divergence timeframes (ANY)", "", Value::Null, Value::Null, json!([["1h"],["2m","1M"],["1h","4h"]])),
            DivergenceLength => ("RSI length", "bars", json!(1), json!(setups_indicators::MAX_WINDOW), json!([7,14,28])),
            DivergenceLeftBars => ("Divergence left window", "bars", json!(1), json!(256), json!([2,3,5])),
            DivergenceRightBars => ("Divergence right window", "bars", json!(1), json!(256), json!([1,2,3])),
            DivergenceMaxLag => ("Maximum RSI lag", "bars", json!(0), json!(8), json!([0,1,2])),
            DivergenceMaxDistance => ("Maximum anchor distance", "bars", json!(1), json!(setups_indicators::MAX_WINDOW), json!([30,60,120])),
            DivergenceMinMultiplicity => ("Minimum multiplicity", "", json!(1), json!(32), json!([1,2,3])),
        };
        let description = match coordinate {
            ApproachDistancePct => "Насколько близко цена должна подойти к уровню сопротивления, чтобы искать сетап.",
            MinScore => "Минимальная оценка силы сетапа, при которой он допускается.",
            CooldownMinutes => "Минимальный перерыв между сетапами по одному инструменту.",
            RequireDivergence => "Требовать медвежье расхождение цены и индикатора RSI перед входом.",
            PivotLeftMinutes => "Сколько минут слева от экстремума нужно для его подтверждения.",
            PivotRightMinutes => "Сколько минут справа от экстремума нужно для его подтверждения.",
            PivotConfirmationMinutes => "Сколько минут ждать после экстремума, чтобы считать его подтверждённым.",
            ImbalanceTimeframes => "Периоды графика, на которых ищутся зоны дисбаланса.",
            ImbalanceMinWidthPercent => "Минимальная ширина зоны дисбаланса, чтобы она учитывалась.",
            DivergenceTimeframes => "Периоды графика, на которых ищется расхождение цены и RSI.",
            DivergenceLength => "Число свечей для расчёта RSI. Чем больше период, тем плавнее индикатор.",
            DivergenceLeftBars => "Сколько свечей слева нужна для подтверждения вершины или впадины.",
            DivergenceRightBars => "Сколько свечей справа нужна для подтверждения вершины или впадины.",
            DivergenceMaxLag => "Максимальное допустимое отставание экстремума RSI от экстремума цены.",
            DivergenceMaxDistance => "Максимальное расстояние между сравниваемыми экстремумами цены и RSI.",
            DivergenceMinMultiplicity => "Сколько раз должно встретиться расхождение, чтобы оно засчиталось.",
        };
        let mut field = json!({"key":coordinate,"pointer":coordinate.pointer(),"label":label,"unit":unit,
            "description":description,
            "default":defaults.pointer(coordinate.pointer()).expect("declared resistance coordinate"),
            "optimization":{"enabledByDefault":matches!(coordinate,ApproachDistancePct|MinScore|CooldownMinutes|RequireDivergence),"values":values,"maxChoices":MAX_COORDINATE_CHOICES}});
        match coordinate.kind() {
            Kind::Integer | Kind::Decimal => {
                field["type"] = json!(if matches!(coordinate.kind(),Kind::Integer) {"integer"} else {"decimal"});
                field["wireType"] = json!("number"); field["min"]=min; field["max"]=max;
                field["step"]=if matches!(coordinate.kind(),Kind::Integer) { json!(1) } else { decimal("0.00000001") };
            }
            Kind::Boolean => { field["type"]=json!("boolean");field["wireType"]=json!("boolean");field["options"]=json!([false,true]); }
            Kind::TimeframeSet => {
                let options:Vec<_> = ResistanceTimeframe::ALL.into_iter().filter(|tf| coordinate.normalized(json!([tf])).is_ok()).map(|tf| tf.label()).collect();
                field["type"]=json!("timeframe_set");field["wireType"]=json!("array");field["maxItems"]=json!(options.len());
                field["minItems"]=json!(1);field["uniqueItems"]=json!(true);field["options"]=json!(options);
            }
        }
        field
    }).collect())
}

#[cfg(test)]
#[path = "resistance_search_tests.rs"]
mod tests;
