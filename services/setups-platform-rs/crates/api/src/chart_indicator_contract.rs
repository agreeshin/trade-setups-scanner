//! Public v1 wire contract: computation parameters only, no presentation state.
use super::super::{BarsQuery, ChartError, MAX_RANGE, MAX_UNIX, TIMEFRAMES, normalized_range};
use serde::{Deserialize, Serialize};
use setups_indicators::{Fixed, GapReason, Quality};
use setups_mdclient::TailReadToken;
use std::collections::BTreeSet;

pub const MAX_INPUTS: usize = 65_536;
pub const MAX_INPUT_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_PAGES: usize = 128;
pub const PAGE_SIZE: u32 = 1000;
pub const MAX_OUTPUT_ITEMS: usize = 32_768;
pub const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
pub const IMBALANCE_TIMEFRAMES: &[&str] = &["15m", "30m", "1h", "2h", "4h", "1d", "1w"];

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Request {
    pub scope: Scope,
    pub instances: Vec<Instance>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Scope {
    pub instrument_id: i64,
    pub timeframe: String,
    pub from: i64,
    pub to: i64,
    pub as_of: i64,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum DirectionalParams<const B: bool> {
    V2(setups_indicators::GeometryTriangles<B>),
    V1(setups_indicators::DirectionalTriangles<B>),
}

impl<const B: bool> Default for DirectionalParams<B> {
    fn default() -> Self { Self::V1(Default::default()) }
}

impl<const B: bool> DirectionalParams<B> {
    pub fn params(&self) -> &setups_indicators::TriangleParams {
        match self { Self::V1(p) => p.params(), Self::V2(p) => p.params() }
    }

    fn valid(&self, version: u16) -> bool {
        match self {
            Self::V1(p) => version == 1 && p.params().validate().is_ok(),
            Self::V2(p) => version == 2 && p.validate().is_ok(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(tag = "definitionId", deny_unknown_fields)]
pub enum Instance {
    #[serde(rename = "triangles_bullish")]
    Bullish {
        #[serde(rename = "instanceId")]
        instance_id: String,
        version: u16,
        #[serde(default)]
        params: DirectionalParams<true>,
    },
    #[serde(rename = "triangles_bearish")]
    Bearish {
        #[serde(rename = "instanceId")]
        instance_id: String,
        version: u16,
        #[serde(default)]
        params: DirectionalParams<false>,
    },
    #[serde(rename = "triangles")]
    Triangles {
        #[serde(rename = "instanceId")]
        instance_id: String,
        version: u16,
        #[serde(default, deserialize_with = "setups_indicators::TriangleParams::from_tagged")]
        params: setups_indicators::TriangleParams,
    },
    #[serde(rename = "pivot-high-ray")]
    Pivot {
        #[serde(rename = "instanceId")]
        instance_id: String,
        version: u16,
        #[serde(default)]
        params: PivotParameters,
    },
    #[serde(rename = "rsi-wilder")]
    Rsi {
        #[serde(rename = "instanceId")]
        instance_id: String,
        version: u16,
        #[serde(default)]
        params: RsiParameters,
    },
    #[serde(rename = "rsi-divergence")]
    Divergence {
        #[serde(rename = "instanceId")]
        instance_id: String,
        version: u16,
        #[serde(default)]
        params: DivergenceParameters,
    },
    #[serde(rename = "imbalance")]
    Imbalance {
        #[serde(rename = "instanceId")]
        instance_id: String,
        version: u16,
        #[serde(default)]
        params: ImbalanceParameters,
    },
}

/// Preserve exact JSON numeric parameters without an intermediate f64.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct NumericFixed(pub Fixed);
impl Serialize for NumericFixed {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let number = self.0.to_string().parse::<serde_json::Number>()
            .map_err(serde::ser::Error::custom)?;
        number.serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for NumericFixed {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let number = serde_json::Number::deserialize(deserializer)?;
        number.to_string().parse().map(Self).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct ImbalanceParameters {
    pub timeframes: Vec<String>,
    pub min_width_percent: NumericFixed,
}
impl Default for ImbalanceParameters {
    fn default() -> Self {
        Self {
            timeframes: ["1h", "4h", "1d", "1w"].map(str::to_owned).to_vec(),
            min_width_percent: NumericFixed("1".parse().expect("constant percent")),
        }
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct PivotParameters {
    pub left_minutes: u32,
    pub right_minutes: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmation_minutes: Option<u32>,
}
impl Default for PivotParameters {
    fn default() -> Self {
        Self {
            left_minutes: 720,
            right_minutes: 720,
            confirmation_minutes: None,
        }
    }
}
#[derive(Debug, Copy, Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RsiParameters {
    pub length: u32,
}
impl Default for RsiParameters {
    fn default() -> Self {
        Self { length: 14 }
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct DivergenceParameters {
    pub length: u32,
    pub left_bars: u32,
    pub right_bars: u32,
    pub max_lag: u32,
    pub max_distance: u32,
    pub min_multiplicity: u32,
}
impl Default for DivergenceParameters {
    fn default() -> Self {
        Self {
            length: 14,
            left_bars: 3,
            right_bars: 2,
            max_lag: 1,
            max_distance: 60,
            min_multiplicity: 2,
        }
    }
}

impl Instance {
    pub fn id(&self) -> &str {
        match self {
            Self::Pivot { instance_id, .. }
            | Self::Rsi { instance_id, .. }
            | Self::Divergence { instance_id, .. }
            | Self::Triangles { instance_id, .. }
            | Self::Bullish { instance_id, .. } | Self::Bearish { instance_id, .. }
            | Self::Imbalance { instance_id, .. } => instance_id,
        }
    }
    pub fn input_timeframe<'a>(&self, chart: &'a str) -> &'a str {
        match self {
            Self::Pivot { .. } | Self::Imbalance { .. } | Self::Triangles { .. }
            | Self::Bullish { .. } | Self::Bearish { .. } => "1m",
            Self::Rsi { .. } | Self::Divergence { .. } => chart,
        }
    }
    pub fn compatible(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Pivot { params: a, version: av, .. }, Self::Pivot { params: b, version: bv, .. }) => a == b && av == bv,
            (Self::Rsi { params: a, .. }, Self::Rsi { params: b, .. }) => a == b,
            (
                Self::Divergence {
                    params: a,
                    version: av,
                    ..
                },
                Self::Divergence {
                    params: b,
                    version: bv,
                    ..
                },
            ) => a == b && av == bv,
            (Self::Imbalance { params: a, .. }, Self::Imbalance { params: b, .. }) => a == b,
            (Self::Triangles { params: a, version: av, .. }, Self::Triangles { params: b, version: bv, .. }) => av == bv && a == b,
            (Self::Bullish { params: a, version: av, .. }, Self::Bullish { params: b, version: bv, .. }) => av == bv && a == b,
            (Self::Bearish { params: a, version: av, .. }, Self::Bearish { params: b, version: bv, .. }) => av == bv && a == b,
            _ => false,
        }
    }
}
impl Request {
    pub fn normalize(mut self) -> Result<Self, ChartError> {
        let s = &mut self.scope;
        if !(1..=i64::from(i32::MAX)).contains(&s.instrument_id)
            || !TIMEFRAMES.contains(&s.timeframe.as_str())
            || s.as_of < 60
            || s.as_of > MAX_UNIX
            || s.as_of > crate::now_ms() / 1000
            || !(1..=8).contains(&self.instances.len())
        {
            return Err(ChartError::invalid("invalid_indicator_request"));
        }
        (s.from, s.to) = normalized_range(
            &BarsQuery {
                instrument_id: s.instrument_id,
                timeframe: s.timeframe.clone(),
                from: Some(s.from),
                to: Some(s.to),
                limit: None,
            },
            s.from,
            s.to,
        )?;
        s.as_of = s.as_of.div_euclid(60) * 60;
        let mut ids = BTreeSet::new();
        for instance in &mut self.instances {
            if instance.id().is_empty()
                || instance.id().len() > 64
                || !instance
                    .id()
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
                || !ids.insert(instance.id().to_owned())
            {
                return Err(ChartError::invalid("invalid_indicator_instance"));
            }
            let valid = match instance {
                Instance::Pivot {
                    version, params, ..
                } => {
                    ((*version == 1 && params.confirmation_minutes.is_none())
                        || (*version == 2 && params.confirmation_minutes.is_some_and(|n| (1..=1440).contains(&n))))
                        && (1..=10_080).contains(&params.left_minutes)
                        && (1..=10_080).contains(&params.right_minutes)
                }
                Instance::Rsi {
                    version, params, ..
                } => *version == 1 && (1..=10_080).contains(&params.length),
                Instance::Divergence { version, params, .. } => {
                    matches!(*version, 1 | 2)
                        && (1..=10_080).contains(&params.length)
                        && (1..=256).contains(&params.left_bars)
                        && (1..=256).contains(&params.right_bars)
                        && params.max_lag <= 8
                        && (1..=10_080).contains(&params.max_distance)
                        && (1..=32).contains(&params.min_multiplicity)
                }
                Instance::Bullish { version, params, .. } => params.valid(*version),
                Instance::Bearish { version, params, .. } => params.valid(*version),
                Instance::Triangles { version, params, .. } => {
                    *version == 1 && params.validate().is_ok()
                        && params.timeframes.iter().all(|tf| TIMEFRAMES.contains(&tf.as_str()))
                        && params.timeframes.iter().collect::<BTreeSet<_>>().len() == params.timeframes.len()
                        && !params.timeframes.is_empty()
                }
                Instance::Imbalance { version, params, .. } => {
                    let unique: BTreeSet<_> = params.timeframes.iter().map(String::as_str).collect();
                    let valid = *version == 1 && !unique.is_empty()
                        && unique.len() == params.timeframes.len()
                        && params.timeframes.iter().all(|tf| IMBALANCE_TIMEFRAMES.contains(&tf.as_str()))
                        && params.min_width_percent.0.units() <= 10_000 * Fixed::SCALE;
                    if valid {
                        params.timeframes.sort_by_key(|tf| IMBALANCE_TIMEFRAMES.iter().position(|candidate| *candidate == tf).expect("validated timeframe"));
                    }
                    valid
                }
            };
            if !valid {
                return Err(ChartError::invalid("invalid_indicator_params"));
            }
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Readiness {
    Ready,
    Warmup { observed: u32, required: u32 },
    Unavailable { reason: &'static str },
}
impl From<Quality> for Readiness {
    fn from(q: Quality) -> Self {
        match q {
            Quality::Ready => Self::Ready,
            Quality::Warmup { observed, required } => Self::Warmup { observed, required },
            Quality::Unavailable(reason) => Self::Unavailable {
                reason: match reason {
                    GapReason::Missing => "missing_bucket",
                    GapReason::Incomplete => "incomplete_bucket",
                    GapReason::SourceUnavailable => "source_unavailable",
                },
            },
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub id: String,
    pub instrument_id: i64,
    pub venue: String,
    pub category: String,
    pub symbol: String,
    pub source: &'static str,
    pub timeframe: String,
    pub raw_earliest_open_at: i64,
    pub canonical_start: Option<i64>,
    pub canonical_end: i64,
    pub read_from: i64,
    pub read_to: i64,
    pub token: TailReadToken,
    pub ordered_input_digest: String,
    pub input_count: usize,
    pub missing_buckets: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ValuePoint {
    pub open_at: i64,
    pub close_at: i64,
    pub available_at: i64,
    pub value: Option<Fixed>,
    pub quality: Readiness,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RayObject {
    pub id: String,
    pub anchor_at: i64,
    pub available_at: i64,
    pub price: Fixed,
    pub ended_at: Option<i64>,
    pub end_available_at: Option<i64>,
    pub active_at_from: bool,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub kind: &'static str,
    pub object_id: String,
    pub anchor_at: i64,
    pub available_at: i64,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputReadiness {
    pub name: &'static str,
    pub quality: Readiness,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultInstance {
    pub instance: Instance,
    pub outputs: Vec<OutputReadiness>,
    pub source_manifest_id: Option<String>,
    /// State after all admissible inputs through asOf, not a viewport warmup.
    pub quality: Readiness,
    pub values: Vec<ValuePoint>,
    pub events: Vec<Event>,
    pub objects: Vec<RayObject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub zones: Option<Vec<setups_indicators::DivergenceZone>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub imbalance_segments: Option<Vec<setups_indicators::ImbalanceSegment>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub triangles: Option<Vec<ChartTriangle>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChartTriangle {
    #[serde(flatten)]
    pub figure: setups_indicators::Triangle,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality: Option<u8>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Response {
    pub status: &'static str,
    pub scope: Scope,
    pub computed_at: i64,
    pub raw_guard: TailReadToken,
    pub manifests: Vec<Manifest>,
    pub instances: Vec<ResultInstance>,
    pub next_cursor: Option<String>,
}

pub fn core_timeframe(timeframe: &str) -> setups_indicators::Timeframe {
    use setups_indicators::Timeframe;
    match timeframe {
        "1w" => Timeframe::MONDAY_WEEK,
        "1M" => Timeframe::UtcCalendarMonth,
        fixed => Timeframe::Fixed {
            seconds: match fixed {
                "1m" => 60,
                "2m" => 120,
                "5m" => 300,
                "10m" => 600,
                "15m" => 900,
                "30m" => 1800,
                "1h" => 3600,
                "2h" => 7200,
                "4h" => 14400,
                "1d" => 86400,
                _ => unreachable!("validated chart timeframe"),
            },
            alignment_offset_seconds: 0,
        },
    }
}
pub fn limit() -> ChartError {
    ChartError(
        axum::http::StatusCode::UNPROCESSABLE_ENTITY,
        "indicator_resource_limit",
    )
}
pub fn unavailable() -> ChartError {
    ChartError(
        axum::http::StatusCode::UNPROCESSABLE_ENTITY,
        "indicator_canonical_input_unavailable",
    )
}
pub fn source_range(from: i64, to: i64) -> Result<(), ChartError> {
    if to <= from || to - from > MAX_RANGE {
        return Err(limit());
    }
    Ok(())
}
