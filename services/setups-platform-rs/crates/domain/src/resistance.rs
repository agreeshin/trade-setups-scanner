//! Additive resistance_short v1 contract, not registration in AlgorithmParams.
//! An effective configuration owns two sets of <=12 enum values; a search space
//! owns <=64 explicit candidates. No Cartesian expansion or process cache.
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use setups_indicators::{Fixed, PivotParams, ResistanceParams, Timeframe};
use std::{fmt, marker::PhantomData, str::FromStr};

pub const RESISTANCE_SHORT_ALGORITHM_ID: &str = "resistance_short";
pub const RESISTANCE_SHORT_ALGORITHM_VERSION: &str = "1.0.0";
pub const RESISTANCE_DEPENDENCIES: [(&str, u16); 3] = [
    ("pivot-high-ray", 2),
    ("imbalance", 1),
    ("rsi-divergence", 2),
];
pub const MAX_DOMAIN_CHOICES: usize = 64;
pub const MAX_COOLDOWN_MINUTES: u32 = 10_080;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParameterError(pub &'static str);
impl fmt::Display for ParameterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for ParameterError {}

/// Exact numeric JSON, in units of 10^-8 like the indicator Fixed schema.
/// The 10,000-percent cap matches imbalance's admitted numeric domain; it also
/// bounds the new approach band without narrowing it to the default 1 percent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ResistanceDecimal(u64);
impl ResistanceDecimal {
    pub const SCALE: u64 = 100_000_000;
    pub const MAX_UNITS: u64 = 10_000 * Self::SCALE;
    pub fn from_units(units: u64) -> Result<Self, ParameterError> {
        if units > Self::MAX_UNITS {
            return Err(ParameterError("resistance_decimal_out_of_range"));
        }
        Ok(Self(units))
    }
    pub fn units(self) -> u64 {
        self.0
    }
}
impl FromStr for ResistanceDecimal {
    type Err = ParameterError;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let invalid = || ParameterError("invalid_resistance_decimal");
        if raw.is_empty() || raw.len() > 64 || raw.starts_with('-') {
            return Err(invalid());
        }
        let (mantissa, exponent) = raw.split_once(['e', 'E']).unwrap_or((raw, "0"));
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        if whole.is_empty()
            || !whole.bytes().all(|b| b.is_ascii_digit())
            || !fraction.bytes().all(|b| b.is_ascii_digit())
            || (mantissa.contains('.') && fraction.is_empty())
        {
            return Err(invalid());
        }
        let exponent_digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        if exponent_digits.is_empty() || !exponent_digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        let digits = format!("{whole}{fraction}");
        let significant = digits.trim_start_matches('0');
        if significant.is_empty() {
            return Ok(Self(0));
        }
        let trimmed = significant.trim_end_matches('0');
        let power = exponent
            .parse::<i32>()
            .map_err(|_| invalid())?
            .checked_sub(fraction.len() as i32)
            .and_then(|n| n.checked_add(8))
            .and_then(|n| n.checked_add((significant.len() - trimmed.len()) as i32))
            .ok_or_else(invalid)?;
        if !(0..=12).contains(&power) || trimmed.len() > 13 {
            return Err(invalid());
        }
        let units = trimmed
            .parse::<u64>()
            .map_err(|_| invalid())?
            .checked_mul(10_u64.pow(power as u32))
            .ok_or_else(invalid)?;
        Self::from_units(units)
    }
}
impl fmt::Display for ResistanceDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let whole = self.0 / Self::SCALE;
        let fraction = self.0 % Self::SCALE;
        if fraction == 0 {
            write!(f, "{whole}")
        } else {
            write!(
                f,
                "{whole}.{}",
                format!("{fraction:08}").trim_end_matches('0')
            )
        }
    }
}
impl Serialize for ResistanceDecimal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let number = self
            .to_string()
            .parse::<serde_json::Number>()
            .map_err(serde::ser::Error::custom)?;
        number.serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for ResistanceDecimal {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        serde_json::Number::deserialize(deserializer)?
            .to_string()
            .parse()
            .map_err(de::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ResistanceTimeframe {
    #[serde(rename = "1m")]
    M1,
    #[serde(rename = "2m")]
    M2,
    #[serde(rename = "5m")]
    M5,
    #[serde(rename = "10m")]
    M10,
    #[serde(rename = "15m")]
    M15,
    #[serde(rename = "30m")]
    M30,
    #[serde(rename = "1h")]
    H1,
    #[serde(rename = "2h")]
    H2,
    #[serde(rename = "4h")]
    H4,
    #[serde(rename = "1d")]
    D1,
    #[serde(rename = "1w")]
    W1,
    #[serde(rename = "1M")]
    Month,
}
impl ResistanceTimeframe {
    pub const ALL: [Self; 12] = [
        Self::M1,
        Self::M2,
        Self::M5,
        Self::M10,
        Self::M15,
        Self::M30,
        Self::H1,
        Self::H2,
        Self::H4,
        Self::D1,
        Self::W1,
        Self::Month,
    ];
    pub fn core_timeframe(self) -> Timeframe {
        match self {
            Self::W1 => Timeframe::MONDAY_WEEK,
            Self::Month => Timeframe::UtcCalendarMonth,
            _ => Timeframe::Fixed {
                seconds: [60, 120, 300, 600, 900, 1800, 3600, 7200, 14400, 86400][self as usize],
                alignment_offset_seconds: 0,
            },
        }
    }
    pub fn label(self) -> &'static str {
        [
            "1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
        ][self as usize]
    }
}

fn bounded_sequence<'de, D, T, const N: usize>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Bounded<T, const N: usize>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>, const N: usize> de::Visitor<'de> for Bounded<T, N> {
        type Value = Vec<T>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "at most {N} values")
        }
        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut values = Vec::with_capacity(N);
            while let Some(value) = seq.next_element()? {
                if values.len() == N {
                    return Err(de::Error::custom("resistance_collection_limit"));
                }
                values.push(value);
            }
            Ok(values)
        }
    }
    deserializer.deserialize_seq(Bounded::<T, N>(PhantomData))
}

/// Canonically ordered nonempty TF set; duplicates are errors, never extra score.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct ResistanceTimeframes(Box<[ResistanceTimeframe]>);
impl ResistanceTimeframes {
    pub fn new(mut values: Vec<ResistanceTimeframe>) -> Result<Self, ParameterError> {
        if values.is_empty() || values.len() > 12 {
            return Err(ParameterError("invalid_resistance_timeframes"));
        }
        values.sort_unstable();
        if values.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(ParameterError("duplicate_resistance_timeframe"));
        }
        Ok(Self(values.into_boxed_slice()))
    }
    pub fn as_slice(&self) -> &[ResistanceTimeframe] {
        &self.0
    }
}
impl<'de> Deserialize<'de> for ResistanceTimeframes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(bounded_sequence::<D, ResistanceTimeframe, 12>(
            deserializer,
        )?)
        .map_err(de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistancePivotParams {
    pub left_minutes: u32,
    pub right_minutes: u32,
    pub confirmation_minutes: u32,
}
impl Default for ResistancePivotParams {
    fn default() -> Self {
        Self {
            left_minutes: 720,
            right_minutes: 720,
            confirmation_minutes: 60,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ResistanceImbalanceParams {
    pub timeframes: ResistanceTimeframes,
    pub min_width_percent: ResistanceDecimal,
}
impl Default for ResistanceImbalanceParams {
    fn default() -> Self {
        use ResistanceTimeframe::*;
        Self {
            timeframes: ResistanceTimeframes::new(vec![H1, H4, D1, W1]).expect("constant TF set"),
            min_width_percent: ResistanceDecimal(ResistanceDecimal::SCALE),
        }
    }
}
pub use setups_indicators::DivergenceParams as ResistanceDivergenceParams;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ParamsWire")]
pub struct ResistanceShortParams {
    #[serde(rename = "approachDistancePct")]
    pub approach_distance_pct: ResistanceDecimal,
    #[serde(rename = "minScore")]
    pub min_score: u32,
    #[serde(rename = "cooldownMinutes")]
    pub cooldown_minutes: u32,
    #[serde(rename = "requireDivergence")]
    pub require_divergence: bool,
    pub pivot: ResistancePivotParams,
    pub imbalance: ResistanceImbalanceParams,
    #[serde(rename = "divergenceTimeframes")]
    pub divergence_timeframes: ResistanceTimeframes,
    pub divergence: ResistanceDivergenceParams,
}
impl Default for ResistanceShortParams {
    fn default() -> Self {
        Self {
            approach_distance_pct: ResistanceDecimal(ResistanceDecimal::SCALE),
            min_score: 3,
            cooldown_minutes: 5,
            require_divergence: true,
            pivot: Default::default(),
            imbalance: Default::default(),
            divergence_timeframes: ResistanceTimeframes::new(vec![ResistanceTimeframe::H1])
                .expect("constant TF set"),
            divergence: Default::default(),
        }
    }
}
#[derive(Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct ParamsWire {
    approach_distance_pct: ResistanceDecimal,
    min_score: u32,
    cooldown_minutes: u32,
    require_divergence: bool,
    pivot: ResistancePivotParams,
    imbalance: ResistanceImbalanceParams,
    divergence_timeframes: ResistanceTimeframes,
    divergence: ResistanceDivergenceParams,
}
impl Default for ParamsWire {
    fn default() -> Self {
        let p = ResistanceShortParams::default();
        Self {
            approach_distance_pct: p.approach_distance_pct,
            min_score: p.min_score,
            cooldown_minutes: p.cooldown_minutes,
            require_divergence: p.require_divergence,
            pivot: p.pivot,
            imbalance: p.imbalance,
            divergence_timeframes: p.divergence_timeframes,
            divergence: p.divergence,
        }
    }
}
impl TryFrom<ParamsWire> for ResistanceShortParams {
    type Error = ParameterError;
    fn try_from(p: ParamsWire) -> Result<Self, Self::Error> {
        let params = Self {
            approach_distance_pct: p.approach_distance_pct,
            min_score: p.min_score,
            cooldown_minutes: p.cooldown_minutes,
            require_divergence: p.require_divergence,
            pivot: p.pivot,
            imbalance: p.imbalance,
            divergence_timeframes: p.divergence_timeframes,
            divergence: p.divergence,
        };
        params.validate()?;
        Ok(params)
    }
}
impl ResistanceShortParams {
    pub fn validate(&self) -> Result<(), ParameterError> {
        if self.approach_distance_pct.units() == 0 {
            return Err(ParameterError("approach_distance_must_be_positive"));
        }
        if self.min_score == 0 {
            return Err(ParameterError("min_score_must_be_positive"));
        }
        if self.cooldown_minutes > MAX_COOLDOWN_MINUTES {
            return Err(ParameterError("cooldown_minutes_out_of_range"));
        }
        self.core_params().map(|_| ())
    }
    /// Only indicator features cross this boundary. Detector thresholds and
    /// cooldown remain owned by the caller, never by ResistanceCore.
    pub fn core_params(&self) -> Result<ResistanceParams, ParameterError> {
        let fixed = |value: ResistanceDecimal| {
            Fixed::from_units(i128::from(value.units())).expect("bounded nonnegative decimal")
        };
        let core = ResistanceParams {
            approach_distance_pct: fixed(self.approach_distance_pct),
            pivot: PivotParams {
                left_minutes: self.pivot.left_minutes,
                right_minutes: self.pivot.right_minutes,
            },
            pivot_confirmation_minutes: self.pivot.confirmation_minutes,
            imbalance_timeframes: self
                .imbalance
                .timeframes
                .as_slice()
                .iter()
                .map(|tf| tf.label().to_owned())
                .collect(),
            imbalance_min_width_percent: fixed(self.imbalance.min_width_percent),
            require_divergence: self.require_divergence,
            divergence_timeframes: self
                .divergence_timeframes
                .as_slice()
                .iter()
                .map(|tf| tf.core_timeframe())
                .collect(),
            divergence: self.divergence,
        };
        core.validate()
            .map_err(|_| ParameterError("invalid_resistance_indicator_parameters"))?;
        Ok(core)
    }
}

/// A finite list of complete effective candidates, including native booleans
/// and TF subsets. Per-coordinate optimizer/UI adapters are not implemented.
/// This admits any combination without building a generic Cartesian framework.
// TODO(registry): add per-coordinate manual/continuous/adaptive consumers before
// exposing the catalog entry; never stringify the boolean or TF-set choices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResistanceShortSearchSpace {
    candidates: Box<[ResistanceShortParams]>,
}
impl Default for ResistanceShortSearchSpace {
    fn default() -> Self {
        Self::new(vec![ResistanceShortParams::default()]).expect("constant default candidate")
    }
}
impl ResistanceShortSearchSpace {
    pub fn new(mut candidates: Vec<ResistanceShortParams>) -> Result<Self, ParameterError> {
        if candidates.is_empty() || candidates.len() > MAX_DOMAIN_CHOICES {
            return Err(ParameterError("invalid_resistance_domain_size"));
        }
        for candidate in &candidates {
            candidate.validate()?;
        }
        candidates.sort_by_cached_key(|candidate| {
            serde_json::to_string(candidate).expect("typed finite parameters serialize")
        });
        if candidates.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(ParameterError("duplicate_resistance_candidate"));
        }
        Ok(Self {
            candidates: candidates.into_boxed_slice(),
        })
    }
    pub fn candidates(&self) -> &[ResistanceShortParams] {
        &self.candidates
    }
}
impl<'de> Deserialize<'de> for ResistanceShortSearchSpace {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            #[serde(
                deserialize_with = "bounded_sequence::<_, ResistanceShortParams, MAX_DOMAIN_CHOICES>"
            )]
            candidates: Vec<ResistanceShortParams>,
        }
        Self::new(Wire::deserialize(deserializer)?.candidates).map_err(de::Error::custom)
    }
}

#[cfg(test)]
#[path = "resistance_tests.rs"]
mod tests;
