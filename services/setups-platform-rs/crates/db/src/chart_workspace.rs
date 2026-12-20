//! Bounded personal chart presentation. No market-data or trading side effects.
use crate::DbError;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row, postgres::PgRow};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
pub const MAX_PINS: usize = 100;
pub const MAX_VIEWS: usize = 500;
pub const MAX_DRAWINGS: usize = 500;
pub const MAX_DRAWINGS_PER_INSTRUMENT: usize = 100;
const INVALID_DRAWINGS: &str = "invalid_chart_drawings";
pub const MAX_UNIX: i64 = 4_102_444_800;
pub const MAX_INDICATORS: usize = 8;
pub const MAX_INDICATORS_BYTES: usize = 8192;
/// Same initial one-quarter pane height as the chart UI; saved on final drag.
pub const DEFAULT_RSI_PANEL_RATIO: f64 = 0.25;
const INVALID_INDICATORS: &str = "invalid_chart_workspace_indicators";
const INVALID_RSI_RATIO: &str = "invalid_chart_rsi_panel_ratio";
const TIMEFRAMES: &[&str] = &[
    "1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
];

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Workspace {
    pub revision: i64,
    pub selected_instrument_id: Option<i64>,
    pub pins: Vec<Pin>,
    pub views: BTreeMap<String, View>,
    #[serde(default)]
    pub indicators: Vec<Indicator>,
    #[serde(default = "default_rsi_panel_ratio")]
    pub rsi_panel_ratio: f64,
    #[serde(default = "default_zoom_timeframe")]
    pub zoom_timeframe: String,
    #[serde(default)]
    pub drawings_by_instrument: BTreeMap<String, Vec<Drawing>>,
    #[serde(default)]
    pub drawing_defaults: DrawingDefaults,
}

fn default_zoom_timeframe() -> String { "1m".into() }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Drawing {
    pub id: String,
    pub kind: DrawingKind,
    pub points: Vec<DrawingPoint>,
    #[serde(flatten)]
    pub style: DrawingStyle,
}

pub type DrawingDefaults = BTreeMap<DrawingKind, DrawingStyle>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DrawingStyle {
    pub color: String,
    pub width: u8,
    pub line_style: IndicatorLineStyle,
    pub stop_color: String,
    pub target_color: String,
}

impl DrawingStyle {
    fn valid(&self) -> bool {
        (1..=5).contains(&self.width) && [&self.color, &self.stop_color, &self.target_color]
            .iter().all(|c| c.len() == 7 && valid_color(c))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DrawingKind { Horizontal, HorizontalRay, Trend, ShortPosition, LongPosition, PriceRange, DateRange }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrawingPoint { pub time: i64, pub price: f64 }

fn validate_drawings(drawings: &[Drawing]) -> Result<(), Error> {
    if drawings.len() > MAX_DRAWINGS_PER_INSTRUMENT {
        return Err(Error::Invalid("chart_drawings_limit"));
    }
    let mut ids = BTreeSet::new();
    for drawing in drawings {
        use DrawingKind::*;
        let count = match drawing.kind {
            Horizontal | HorizontalRay => 1,
            ShortPosition | LongPosition => 3,
            Trend | PriceRange | DateRange => 2,
        };
        if drawing.id.is_empty() || drawing.id.len() > 128
            || !drawing.id.bytes().all(|b| b.is_ascii_alphanumeric() || b"_.:-".contains(&b))
            || !ids.insert(&drawing.id) || !drawing.style.valid()
            || drawing.points.len() != count
            || drawing.points.iter().any(|p| !(0..=MAX_UNIX).contains(&p.time) || !p.price.is_finite())
        {
            return Err(Error::Invalid(INVALID_DRAWINGS));
        }
        if let [entry, target, stop] = drawing.points.as_slice() {
            let ordered = if drawing.kind == LongPosition {
                stop.price < entry.price && entry.price < target.price
            } else {
                target.price < entry.price && entry.price < stop.price
            };
            if !ordered || stop.time != entry.time || target.time <= entry.time {
                return Err(Error::Invalid(INVALID_DRAWINGS));
            }
        }
    }
    Ok(())
}

fn validate_zoom(timeframe: &str) -> Result<(), Error> {
    if TIMEFRAMES.contains(&timeframe) { Ok(()) } else { Err(Error::Invalid("unsupported_timeframe")) }
}

fn default_rsi_panel_ratio() -> f64 {
    DEFAULT_RSI_PANEL_RATIO
}

impl Default for Workspace {
    fn default() -> Self {
        Self {
            revision: 0,
            selected_instrument_id: None,
            pins: vec![],
            views: BTreeMap::new(),
            indicators: vec![],
            rsi_panel_ratio: DEFAULT_RSI_PANEL_RATIO,
            zoom_timeframe: default_zoom_timeframe(),
            drawings_by_instrument: BTreeMap::new(),
            drawing_defaults: DrawingDefaults::new(),
        }
    }
}

/// Persisted v1 shape matches ChartIndicator. Presentation/visibility are kept
/// outside computation, and are never inputs to an indicator calculation key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Indicator {
    pub computation: IndicatorComputation,
    pub visible: bool,
    pub presentation: IndicatorPresentation,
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

    pub fn valid(&self, version: u16) -> bool {
        match self {
            Self::V1(p) => version == 1 && p.params().validate().is_ok(),
            Self::V2(p) => version == 2 && p.validate().is_ok(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "definitionId",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum IndicatorComputation {
    #[serde(rename = "triangles_bullish")]
    TrianglesBullish {
        instance_id: String,
        version: u16,
        params: DirectionalParams<true>,
    },
    #[serde(rename = "triangles_bearish")]
    TrianglesBearish {
        instance_id: String,
        version: u16,
        params: DirectionalParams<false>,
    },
    #[serde(rename = "triangles")]
    Triangles {
        instance_id: String,
        version: u16,
        #[serde(deserialize_with = "setups_indicators::TriangleParams::from_tagged")]
        params: setups_indicators::TriangleParams,
    },
    #[serde(rename = "pivot-high-ray")]
    PivotHighRay {
        instance_id: String,
        version: u16,
        params: PivotParams,
    },
    #[serde(rename = "rsi-wilder")]
    RsiWilder {
        instance_id: String,
        version: u16,
        params: RsiParams,
    },
    #[serde(rename = "rsi-divergence")]
    RsiDivergence {
        instance_id: String,
        version: u16,
        params: DivergenceParams,
    },
    #[serde(rename = "imbalance")]
    Imbalance { instance_id: String, version: u16, params: ImbalanceParams },
}

const IMBALANCE_TFS: [&str; 7] = ["15m", "30m", "1h", "2h", "4h", "1d", "1w"];

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ImbalanceParams { pub timeframes: Vec<String>, pub min_width_percent: f64 }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ImbalanceStyle {
    #[serde(default, deserialize_with = "ImbalanceStyle::parse_visible", skip_serializing_if = "Option::is_none")]
    pub visible: Option<bool>,
    pub border_color: String,
    pub fill_color: String,
    pub border_opacity: u8,
    pub fill_opacity: u8,
    pub line_style: IndicatorLineStyle,
    pub widths: BTreeMap<String, u8>,
}

impl ImbalanceStyle {
    fn parse_visible<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<bool>, D::Error> {
        bool::deserialize(d).map(Some)
    }

    fn valid(&self) -> bool {
        valid_color(&self.border_color) && valid_color(&self.fill_color)
            && self.border_opacity <= 100 && self.fill_opacity <= 100
            && self.widths.len() == IMBALANCE_TFS.len()
            && self.widths.iter().all(|(tf, px)| IMBALANCE_TFS.contains(&tf.as_str()) && (1..=5).contains(px))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PivotParams {
    pub left_minutes: u32,
    pub right_minutes: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_minutes: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RsiParams {
    pub length: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DivergenceParams {
    pub length: u32,
    pub left_bars: u32,
    pub right_bars: u32,
    pub max_lag: u32,
    pub max_distance: u32,
    pub min_multiplicity: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IndicatorPresentation {
    pub color: String,
    pub width: u8,
    pub line_style: IndicatorLineStyle,
    pub overbought: f64,
    pub oversold: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bullish_color: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearish_color: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bullish_opacity: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearish_opacity: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub imbalance_styles: Option<BTreeMap<String, ImbalanceStyle>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub triangle_style: Option<TriangleStyle>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TriangleStyle {
    pub bullish_color: String,
    pub bullish_width: u8,
    pub bullish_line_style: IndicatorLineStyle,
    pub bearish_color: String,
    pub bearish_width: u8,
    pub bearish_line_style: IndicatorLineStyle,
    pub bullish_arrow_color: String,
    pub bearish_arrow_color: String,
    pub neutral_arrow_color: String,
    pub arrow_size: u8,
    pub bullish_text_color: String,
    pub bearish_text_color: String,
    pub text_size: u8,
    pub show_touches: bool,
    pub show_pole: bool,
    pub show_available_at: bool,
    pub show_completed: bool,
    pub show_invalidated: bool,
}

impl TriangleStyle {
    fn valid(&self) -> bool {
        [&self.bullish_color, &self.bearish_color, &self.bullish_arrow_color,
         &self.bearish_arrow_color, &self.neutral_arrow_color, &self.bullish_text_color, &self.bearish_text_color]
            .into_iter().all(|color| valid_color(color))
            && (1..=5).contains(&self.bullish_width) && (1..=5).contains(&self.bearish_width)
            && (8..=32).contains(&self.arrow_size) && (8..=24).contains(&self.text_size)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IndicatorLineStyle {
    Solid,
    Dashed,
    Dotted,
}

fn validate_indicators(indicators: &[Indicator]) -> Result<(), Error> {
    if indicators.len() > MAX_INDICATORS {
        return Err(Error::Invalid(INVALID_INDICATORS));
    }
    let mut ids = BTreeSet::new();
    for indicator in indicators {
        let style = &indicator.presentation;
        let valid_triangle = |id: &str| {
            id.len() <= 64
                && style.triangle_style.as_ref().is_some_and(TriangleStyle::valid)
        };
        let (id, params_valid) = match &indicator.computation {
            IndicatorComputation::Triangles { instance_id, version, params } =>
                (instance_id, valid_triangle(instance_id) && *version == 1 && params.validate().is_ok()),
            IndicatorComputation::TrianglesBullish { instance_id, version, params } =>
                (instance_id, valid_triangle(instance_id) && params.valid(*version)),
            IndicatorComputation::TrianglesBearish { instance_id, version, params } =>
                (instance_id, valid_triangle(instance_id) && params.valid(*version)),
            IndicatorComputation::Imbalance { instance_id, version, params } => (instance_id,
                *version == 1 && params.min_width_percent.is_finite() && params.min_width_percent >= 0.0
                    && !params.timeframes.is_empty() && params.timeframes.len() <= IMBALANCE_TFS.len()
                    && params.timeframes.iter().all(|tf| IMBALANCE_TFS.contains(&tf.as_str()))
                    && params.timeframes.iter().collect::<BTreeSet<_>>().len() == params.timeframes.len()),
            IndicatorComputation::PivotHighRay {
                instance_id,
                version,
                params,
            } => (
                instance_id,
                (1..=10080).contains(&params.left_minutes)
                    && (1..=10080).contains(&params.right_minutes)
                    && ((*version == 1 && params.confirmation_minutes.is_none()) || (*version == 2 && params.confirmation_minutes.is_some_and(|n| (1..=1440).contains(&n)))),
            ),
            IndicatorComputation::RsiWilder {
                instance_id,
                version,
                params,
            } => (instance_id, *version == 1 && (1..=10080).contains(&params.length)),
            IndicatorComputation::RsiDivergence {
                instance_id,
                version,
                params,
            } => (
                instance_id,
                matches!(*version, 1 | 2)
                    && (1..=10080).contains(&params.length)
                    && (1..=256).contains(&params.left_bars)
                    && (1..=256).contains(&params.right_bars)
                    && params.max_lag <= 8
                    && (1..=10080).contains(&params.max_distance)
                    && (1..=32).contains(&params.min_multiplicity),
            ),
        };
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_.:-".contains(&byte))
            || !ids.insert(id)
            || !params_valid
            || (style.triangle_style.is_some() && !matches!(indicator.computation,
                IndicatorComputation::Triangles { .. } | IndicatorComputation::TrianglesBullish { .. }
                | IndicatorComputation::TrianglesBearish { .. }))
            || style.imbalance_styles.as_ref().is_some_and(|styles|
                !matches!(indicator.computation, IndicatorComputation::Imbalance { .. }) || styles.len() != 4
                    || !["bearishOpen", "bullishOpen", "bearishFilled", "bullishFilled"].iter()
                        .all(|key| styles.get(*key).is_some_and(ImbalanceStyle::valid)))
            || !valid_color(&style.color)
            || !(1..=5).contains(&style.width)
            || !style.oversold.is_finite()
            || !style.overbought.is_finite()
            || style.oversold < 0.0
            || style.overbought > 100.0
            || style.oversold >= style.overbought
            || style.bullish_color.as_ref().is_some_and(|color| !valid_color(color))
            || style.bearish_color.as_ref().is_some_and(|color| !valid_color(color))
            || style.bullish_opacity.is_some_and(|opacity| opacity > 100)
            || style.bearish_opacity.is_some_and(|opacity| opacity > 100)
        {
            return Err(Error::Invalid(INVALID_INDICATORS));
        }
    }
    if serde_json::to_vec(indicators)
        .map_err(|_| Error::Invalid(INVALID_INDICATORS))?
        .len()
        > MAX_INDICATORS_BYTES
    {
        return Err(Error::Invalid(INVALID_INDICATORS));
    }
    Ok(())
}

fn validate_rsi_ratio(ratio: f64) -> Result<(), Error> {
    if !ratio.is_finite() || !(0.15..=0.5).contains(&ratio) {
        return Err(Error::Invalid(INVALID_RSI_RATIO));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Pin {
    pub instrument_id: i64,
    pub color: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct View {
    pub timeframe: String,
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub price_range: Option<PriceRange>,
}

/// These are viewport coordinates, not exact-decimal OHLCV or trade prices.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriceRange {
    pub min: f64,
    pub max: f64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Patch {
    pub revision: i64,
    pub operation: Operation,
}

#[derive(Clone, Debug)]
pub enum Operation {
    Select { instrument_id: i64 },
    View { instrument_id: i64, view: View },
    AcceptView { instrument_id: i64, view: View },
    Pins { pins: Vec<Pin> },
    Indicators { indicators: Vec<Indicator> },
    RsiPanelRatio { rsi_panel_ratio: f64 },
    ZoomTimeframe { zoom_timeframe: String },
    Drawings { instrument_id: i64, drawings: Vec<Drawing>, defaults: DrawingDefaults },
}

impl<'de> Deserialize<'de> for Operation {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct SelectBody {
            instrument_id: i64,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct ViewBody {
            instrument_id: i64,
            view: View,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct PinsBody {
            pins: Vec<Pin>,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct IndicatorsBody {
            indicators: Vec<Indicator>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct RsiPanelRatioBody {
            rsi_panel_ratio: f64,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct ZoomBody { zoom_timeframe: String }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct DrawingsBody {
            instrument_id: i64,
            drawings: Vec<Drawing>,
            #[serde(default)]
            defaults: DrawingDefaults,
        }

        // Internally tagged enums use Serde's generic Content buffer, which
        // cannot decode fractional f64 fields with serde_json/arbitrary_precision.
        // JSON Value retains the number representation; decode the strict typed
        // payload only after removing the operation tag.
        let mut object = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        let kind = object.remove("kind");
        let body = serde_json::Value::Object(object);
        match kind.as_ref().and_then(serde_json::Value::as_str) {
            Some("zoomTimeframe") => {
                let body: ZoomBody = serde_json::from_value(body).map_err(D::Error::custom)?;
                Ok(Self::ZoomTimeframe { zoom_timeframe: body.zoom_timeframe })
            }
            Some("drawings") => {
                let body: DrawingsBody = serde_json::from_value(body).map_err(D::Error::custom)?;
                Ok(Self::Drawings { instrument_id: body.instrument_id, drawings: body.drawings, defaults: body.defaults })
            }
            Some("select") => {
                let body: SelectBody = serde_json::from_value(body).map_err(D::Error::custom)?;
                Ok(Self::Select {
                    instrument_id: body.instrument_id,
                })
            }
            Some("view") => {
                let body: ViewBody = serde_json::from_value(body).map_err(D::Error::custom)?;
                Ok(Self::View {
                    instrument_id: body.instrument_id,
                    view: body.view,
                })
            }
            Some("acceptView") => {
                let body: ViewBody = serde_json::from_value(body).map_err(D::Error::custom)?;
                Ok(Self::AcceptView {
                    instrument_id: body.instrument_id,
                    view: body.view,
                })
            }
            Some("pins") => {
                let body: PinsBody = serde_json::from_value(body).map_err(D::Error::custom)?;
                Ok(Self::Pins { pins: body.pins })
            }
            Some("indicators") => {
                let body: IndicatorsBody =
                    serde_json::from_value(body).map_err(D::Error::custom)?;
                Ok(Self::Indicators {
                    indicators: body.indicators,
                })
            }
            Some("rsiPanelRatio") => {
                let body: RsiPanelRatioBody =
                    serde_json::from_value(body).map_err(D::Error::custom)?;
                Ok(Self::RsiPanelRatio {
                    rsi_panel_ratio: body.rsi_panel_ratio,
                })
            }
            _ => Err(D::Error::custom("unsupported chart workspace operation")),
        }
    }
}

#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    Conflict,
    Database(DbError),
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error.into())
    }
}

fn valid_id(id: i64) -> bool {
    (1..=MAX_SAFE_INTEGER).contains(&id)
}

fn valid_color(color: &str) -> bool {
    let bytes = color.as_bytes();
    matches!(bytes.len(), 4 | 7) && bytes[0] == b'#' && bytes[1..].iter().all(u8::is_ascii_hexdigit)
}

fn validate_view(view: &View) -> Result<(), Error> {
    if !TIMEFRAMES.contains(&view.timeframe.as_str()) {
        return Err(Error::Invalid("unsupported_timeframe"));
    }
    match (view.from, view.to) {
        (None, None) => (),
        (Some(from), Some(to)) if from >= 0 && from < to && to <= MAX_UNIX => (),
        _ => return Err(Error::Invalid("invalid_chart_range")),
    }
    if let Some(range) = &view.price_range
        && (!range.min.is_finite()
            || !range.max.is_finite()
            || range.min >= range.max
            || !(range.max - range.min).is_finite())
    {
        return Err(Error::Invalid("invalid_chart_price_range"));
    }
    Ok(())
}

fn validate_pins(pins: &[Pin]) -> Result<(), Error> {
    if pins.len() > MAX_PINS {
        return Err(Error::Invalid("chart_workspace_pins_limit"));
    }
    let mut ids = BTreeSet::new();
    for pin in pins {
        if !valid_id(pin.instrument_id) || !ids.insert(pin.instrument_id) {
            return Err(Error::Invalid("invalid_chart_pins"));
        }
        if let Some(color) = &pin.color {
            // Byte checks also reject Unicode confusables without slicing UTF-8.
            if !valid_color(color) {
                return Err(Error::Invalid("invalid_chart_pin_color"));
            }
        }
    }
    Ok(())
}

impl Patch {
    /// Decode unknown definitions/versions/payloads without falling back to a
    /// supported definition or dropping settings. Codes never include payloads.
    pub fn parse(value: serde_json::Value) -> Result<Self, Error> {
        let code = match value["operation"]["kind"].as_str() {
            Some("indicators") => INVALID_INDICATORS,
            Some("rsiPanelRatio") => INVALID_RSI_RATIO,
            Some("drawings") => INVALID_DRAWINGS,
            _ => "invalid_chart_workspace_request",
        };
        let patch: Self = serde_json::from_value(value).map_err(|_| Error::Invalid(code))?;
        patch.validate()?;
        Ok(patch)
    }

    pub fn validate(&self) -> Result<(), Error> {
        // Leave room for the next revision without losing JS integer precision.
        if !(0..MAX_SAFE_INTEGER).contains(&self.revision) {
            return Err(Error::Invalid("invalid_chart_workspace_revision"));
        }
        match &self.operation {
            Operation::Select { instrument_id }
            | Operation::View { instrument_id, .. }
            | Operation::AcceptView { instrument_id, .. }
            | Operation::Drawings { instrument_id, .. }
                if !valid_id(*instrument_id) =>
            {
                Err(Error::Invalid("invalid_chart_instrument"))
            }
            Operation::View { view, .. } | Operation::AcceptView { view, .. } => {
                validate_view(view)
            }
            Operation::Pins { pins } => validate_pins(pins),
            Operation::ZoomTimeframe { zoom_timeframe } => validate_zoom(zoom_timeframe),
            Operation::Drawings { drawings, defaults, .. } => {
                if !defaults.values().all(DrawingStyle::valid) { return Err(Error::Invalid(INVALID_DRAWINGS)); }
                validate_drawings(drawings)
            }
            Operation::Indicators { indicators } => validate_indicators(indicators),
            Operation::RsiPanelRatio { rsi_panel_ratio } => validate_rsi_ratio(*rsi_panel_ratio),
            Operation::Select { .. } => Ok(()),
        }
    }
}

impl Workspace {
    fn validate(&self) -> Result<(), Error> {
        if !(0..=MAX_SAFE_INTEGER).contains(&self.revision)
            || self.selected_instrument_id.is_some_and(|id| !valid_id(id))
            || self.views.len() > MAX_VIEWS
        {
            return Err(Error::Invalid("invalid_chart_workspace"));
        }
        validate_pins(&self.pins)?;
        validate_indicators(&self.indicators)?;
        validate_rsi_ratio(self.rsi_panel_ratio)?;
        validate_zoom(&self.zoom_timeframe)?;
        if !self.drawing_defaults.values().all(DrawingStyle::valid) { return Err(Error::Invalid(INVALID_DRAWINGS)); }
        let mut total = 0;
        for (key, drawings) in &self.drawings_by_instrument {
            total += drawings.len();
            if drawings.is_empty() || total > MAX_DRAWINGS
                || !key.parse::<i64>().is_ok_and(|id| valid_id(id) && id.to_string() == *key)
            {
                return Err(Error::Invalid(INVALID_DRAWINGS));
            }
            validate_drawings(drawings)?;
        }
        for (key, view) in &self.views {
            let id = key.parse::<i64>().ok().filter(|id| valid_id(*id));
            if id.is_none_or(|id| id.to_string() != *key) {
                return Err(Error::Invalid("invalid_chart_instrument"));
            }
            validate_view(view)?;
        }
        Ok(())
    }

    fn apply(&mut self, operation: Operation) -> Result<(), Error> {
        match operation {
            Operation::Select { instrument_id } => {
                self.selected_instrument_id = Some(instrument_id)
            }
            Operation::Pins { pins } => self.pins = pins,
            Operation::ZoomTimeframe { zoom_timeframe } => self.zoom_timeframe = zoom_timeframe,
            Operation::Drawings { instrument_id, drawings, defaults } => {
                let key = instrument_id.to_string();
                let others: usize = self.drawings_by_instrument.iter()
                    .filter(|(k, _)| **k != key).map(|(_, v)| v.len()).sum();
                if others + drawings.len() > MAX_DRAWINGS {
                    return Err(Error::Invalid("chart_drawings_limit"));
                }
                self.drawing_defaults.extend(defaults);
                if drawings.is_empty() {
                    self.drawings_by_instrument.remove(&key);
                } else {
                    self.drawings_by_instrument.insert(key, drawings);
                }
            }
            Operation::Indicators { indicators } => self.indicators = indicators,
            Operation::RsiPanelRatio { rsi_panel_ratio } => self.rsi_panel_ratio = rsi_panel_ratio,
            Operation::AcceptView {
                instrument_id,
                view,
            } => {
                // Validate the whole acceptance before either field changes,
                // including when apply is called without the HTTP parser.
                if !valid_id(instrument_id) {
                    return Err(Error::Invalid("invalid_chart_instrument"));
                }
                validate_view(&view)?;
                let key = instrument_id.to_string();
                if self.views.len() >= MAX_VIEWS && !self.views.contains_key(&key) {
                    return Err(Error::Invalid("chart_workspace_views_limit"));
                }
                self.views.insert(key, view);
                self.selected_instrument_id = Some(instrument_id);
            }
            Operation::View {
                instrument_id,
                view,
            } => {
                let key = instrument_id.to_string();
                if self.views.len() >= MAX_VIEWS && !self.views.contains_key(&key) {
                    return Err(Error::Invalid("chart_workspace_views_limit"));
                }
                self.views.insert(key, view);
            }
        }
        Ok(())
    }
}

fn validate_owner(owner: &str) -> Result<(), Error> {
    if owner.is_empty() || owner.len() > 120 {
        return Err(Error::Invalid("invalid_chart_workspace_owner"));
    }
    Ok(())
}

fn decode(row: PgRow) -> Result<Workspace, Error> {
    let workspace = Workspace {
        revision: row.try_get("revision")?,
        selected_instrument_id: row.try_get("selected_instrument_id")?,
        pins: serde_json::from_value(row.try_get("pins")?)
            .map_err(|error| Error::Database(DbError::Json(error.to_string())))?,
        views: serde_json::from_value(row.try_get("views")?)
            .map_err(|error| Error::Database(DbError::Json(error.to_string())))?,
        indicators: serde_json::from_value(row.try_get("indicators")?).map_err(|_| {
            Error::Database(DbError::Json(
                "invalid stored chart workspace indicators".into(),
            ))
        })?,
        rsi_panel_ratio: row.try_get("rsi_panel_ratio")?,
        zoom_timeframe: row.try_get("zoom_timeframe")?,
        drawings_by_instrument: serde_json::from_value(row.try_get("drawings_by_instrument")?)
            .map_err(|_| Error::Database(DbError::Json("invalid stored chart drawings".into())))?,
        drawing_defaults: serde_json::from_value(row.try_get("drawing_defaults")?)
            .map_err(|_| Error::Database(DbError::Json("invalid stored drawing defaults".into())))?,
    };
    workspace
        .validate()
        .map_err(|_| Error::Database(DbError::Json("invalid stored chart workspace".into())))?;
    Ok(workspace)
}

pub async fn get(pool: &PgPool, owner: &str) -> Result<Workspace, Error> {
    validate_owner(owner)?;
    sqlx::query(
        "select revision,selected_instrument_id,pins,views,indicators,rsi_panel_ratio,zoom_timeframe,drawings_by_instrument,drawing_defaults from chart_workspaces where owner_id=$1",
    )
    .bind(owner)
    .fetch_optional(pool)
    .await?
    .map(decode)
    .transpose()
    .map(Option::unwrap_or_default)
}

/// Lock only this owner's small row. Initial insert and CAS are in the same
/// transaction, so concurrent first writes also have exactly one winner.
pub async fn patch(pool: &PgPool, owner: &str, patch: Patch) -> Result<Workspace, Error> {
    validate_owner(owner)?;
    patch.validate()?;
    let mut tx = pool.begin().await?;
    sqlx::query(
        "insert into chart_workspaces(owner_id) values($1) on conflict(owner_id) do nothing",
    )
    .bind(owner)
    .execute(&mut *tx)
    .await?;
    let row = sqlx::query("select revision,selected_instrument_id,pins,views,indicators,rsi_panel_ratio,zoom_timeframe,drawings_by_instrument,drawing_defaults from chart_workspaces where owner_id=$1 for update")
        .bind(owner).fetch_one(&mut *tx).await?;
    let mut workspace = decode(row)?;
    if workspace.revision != patch.revision {
        return Err(Error::Conflict);
    }
    workspace.apply(patch.operation)?;
    workspace.revision += 1;
    sqlx::query("update chart_workspaces set revision=$2,selected_instrument_id=$3,pins=$4,views=$5,indicators=$6,rsi_panel_ratio=$7,zoom_timeframe=$8,drawings_by_instrument=$9,drawing_defaults=$10 where owner_id=$1")
        .bind(owner)
        .bind(workspace.revision)
        .bind(workspace.selected_instrument_id)
        .bind(sqlx::types::Json(&workspace.pins))
        .bind(sqlx::types::Json(&workspace.views))
        .bind(sqlx::types::Json(&workspace.indicators))
        .bind(workspace.rsi_panel_ratio)
        .bind(&workspace.zoom_timeframe)
        .bind(sqlx::types::Json(&workspace.drawings_by_instrument))
        .bind(sqlx::types::Json(&workspace.drawing_defaults))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(workspace)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chart_workspace_drawings_bounds_and_addressed_removal() {
        use serde_json::json;
        let parse = |op| Patch::parse(json!({"revision": 0, "operation": op}));
        let point = json!({"time": MAX_UNIX, "price": -0.5});
        let line = json!({"id":"a", "kind":"horizontal", "points":[point], "color":"#123AbC", "width":5,
            "lineStyle":"dotted", "stopColor":"#ee1122", "targetColor":"#00aa11"});
        let draw = |id: i64, drawings| parse(json!({"kind":"drawings", "instrumentId":id, "drawings":drawings}));
        assert!(parse(json!({"kind":"zoomTimeframe", "zoomTimeframe":"3m"})).is_err());
        assert!(draw(0, json!([])).is_err());
        assert!(draw(1, json!([line,line])).is_err());
        for kind in ["trend", "priceRange", "dateRange"] {
            let mut item = line.clone();
            item["kind"] = json!(kind);
            assert!(draw(1, json!([item])).is_err());
            item["points"] = json!([point, {"time":0,"price":3}]);
            assert!(draw(1, json!([item])).is_ok());
        }
        for (kind, target, stop) in [("longPosition", 3, 1), ("shortPosition", 1, 3)] {
            let mut item = line.clone();
            item["kind"] = json!(kind);
            item["points"] = json!([{"time":1,"price":2},{"time":2,"price":target},{"time":1,"price":stop}]);
            assert!(draw(1, json!([item])).is_ok());
            item["points"][2]["time"] = json!(2);
            assert!(draw(1, json!([item])).is_err());
            item["points"][2] = json!({"time":1,"price":target});
            assert!(draw(1, json!([item])).is_err());
        }
        for (field, value) in [("color", json!("#123")), ("id", json!("")), ("kind", json!("position")),
            ("width",json!(0)), ("width",json!(6)), ("stopColor",json!("#123")), ("lineStyle",json!("other")),
            ("extra",json!(1)), ("kind",json!("ray")), ("kind",json!("rectangle")),
            ("points", json!([{"time":1.5,"price":0}])), ("points", json!([{"time":MAX_UNIX+1,"price":0}]))] {
            let mut item = line.clone();
            item[field] = value;
            assert!(draw(1, json!([item])).is_err());
        }
        let mut batch: Vec<_> = (0..100).map(|i| {
            let mut item = line.clone();
            item["id"] = json!(i.to_string());
            item
        }).collect();
        let mut workspace = Workspace::default();
        for id in 1..=5 { workspace.apply(draw(id, json!(batch)).unwrap().operation).unwrap(); }
        batch.push(line.clone());
        assert!(draw(1, json!(batch)).is_err());
        let before = workspace.clone();
        let style = json!({"color":"#123456","width":1,"lineStyle":"solid","stopColor":"#112233","targetColor":"#445566"});
        let overflow = parse(json!({"kind":"drawings","instrumentId":6,"drawings":[line],"defaults":{"trend":style}})).unwrap();
        assert!(matches!(workspace.apply(overflow.operation), Err(Error::Invalid("chart_drawings_limit"))));
        assert_eq!(workspace, before);
        workspace.apply(draw(1, json!([])).unwrap().operation).unwrap();
        workspace.apply(draw(6, json!([line])).unwrap().operation).unwrap();
        assert!(!workspace.drawings_by_instrument.contains_key("1"));
        workspace.validate().unwrap();
    }

    #[test]
    fn chart_workspace_accept_view_deserializes_exact_existing_view_schema() {
        let body = serde_json::json!({"revision":7,"operation":{"kind":"acceptView","instrumentId":MAX_SAFE_INTEGER,
            "view":{"timeframe":"1h","from":3600,"to":7200,"priceRange":{"min":-0.125,"max":1.75}}}});
        let parsed: Patch = serde_json::from_str(&body.to_string()).unwrap();
        parsed.validate().unwrap();
        assert_eq!(parsed.revision, 7);
        let Operation::AcceptView {
            instrument_id,
            view,
        } = parsed.operation
        else {
            panic!("expected acceptView");
        };
        assert_eq!(instrument_id, MAX_SAFE_INTEGER);
        assert_eq!(
            view,
            View {
                timeframe: "1h".into(),
                from: Some(3600),
                to: Some(7200),
                price_range: Some(PriceRange {
                    min: -0.125,
                    max: 1.75
                })
            }
        );
        let mut automatic = body.clone();
        automatic["operation"]["view"]["priceRange"] = serde_json::Value::Null;
        assert!(Patch::parse(automatic).is_ok());
        let mut invalid = Vec::new();
        let mut value = body.clone();
        value["ownerId"] = serde_json::json!("other");
        invalid.push(value);
        let mut value = body.clone();
        value["operation"]["pins"] = serde_json::json!([]);
        invalid.push(value);
        let mut value = body.clone();
        value["operation"]["view"]["extra"] = serde_json::json!(true);
        invalid.push(value);
        let mut value = body.clone();
        value["operation"]["view"]["priceRange"]["extra"] = serde_json::json!(true);
        invalid.push(value);
        let mut value = body.clone();
        value["operation"]["instrumentId"] = serde_json::json!("7");
        invalid.push(value);
        let mut value = body.clone();
        value["operation"]
            .as_object_mut()
            .unwrap()
            .remove("instrumentId");
        invalid.push(value);
        let mut value = body;
        value["operation"].as_object_mut().unwrap().remove("view");
        invalid.push(value);
        for value in invalid {
            assert!(serde_json::from_str::<Patch>(&value.to_string()).is_err());
            assert!(matches!(
                Patch::parse(value),
                Err(Error::Invalid("invalid_chart_workspace_request"))
            ));
        }
    }

    #[test]
    fn chart_workspace_accept_view_invalid_inputs_leave_both_fields_untouched() {
        let mut invalid = Vec::new();
        for id in [-1, 0, MAX_SAFE_INTEGER + 1] {
            invalid.push((id, view(), "invalid_chart_instrument"));
        }
        let mut value = view();
        value.timeframe = "3m".into();
        invalid.push((8, value, "unsupported_timeframe"));
        let mut value = view();
        value.to = Some(0);
        invalid.push((8, value, "invalid_chart_range"));
        let mut value = view();
        value.to = None;
        invalid.push((8, value, "invalid_chart_range"));
        let mut value = view();
        value.price_range = Some(PriceRange { min: 2.0, max: 1.0 });
        invalid.push((8, value, "invalid_chart_price_range"));
        let mut value = view();
        value.price_range = Some(PriceRange {
            min: 0.0,
            max: f64::INFINITY,
        });
        invalid.push((8, value, "invalid_chart_price_range"));
        let baseline = Workspace {
            selected_instrument_id: Some(7),
            views: BTreeMap::from([("7".into(), view())]),
            ..Workspace::default()
        };
        for (instrument_id, view, expected) in invalid {
            let operation = Operation::AcceptView {
                instrument_id,
                view,
            };
            assert!(
                matches!((Patch {revision:0,operation:operation.clone()}).validate(),Err(Error::Invalid(code)) if code==expected)
            );
            let mut workspace = baseline.clone();
            assert!(
                matches!(workspace.apply(operation),Err(Error::Invalid(code)) if code==expected)
            );
            assert_eq!(
                workspace, baseline,
                "invalid acceptView must not partially select or insert"
            );
        }
    }

    #[test]
    fn chart_workspace_accept_view_atomically_changes_only_selection_and_target_view() {
        let indicators =
            match indicator_patch(serde_json::json!([indicator("rsi-wilder", "rsi:one")]))
                .unwrap()
                .operation
            {
                Operation::Indicators { indicators } => indicators,
                _ => unreachable!(),
            };
        let mut workspace = Workspace {
            revision: 9,
            selected_instrument_id: Some(7),
            views: BTreeMap::from([("7".into(), view()), ("8".into(), view())]),
            pins: vec![Pin {
                instrument_id: 7,
                color: Some("#aBc".into()),
            }],
            indicators,
            rsi_panel_ratio: 0.375,
            ..Workspace::default()
        };
        let accepted = View {
            timeframe: "1h".into(),
            from: Some(3600),
            to: Some(7200),
            price_range: None,
        };
        let mut expected = workspace.clone();
        expected.selected_instrument_id = Some(8);
        expected.views.insert("8".into(), accepted.clone());
        workspace
            .apply(Operation::AcceptView {
                instrument_id: 8,
                view: accepted,
            })
            .unwrap();
        assert_eq!(
            serde_json::to_vec(&workspace).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        workspace.validate().unwrap();
    }

    #[test]
    fn chart_workspace_accept_view_replaces_at_capacity_but_rejects_new_view_before_selecting() {
        let mut workspace = Workspace {
            selected_instrument_id: Some(MAX_SAFE_INTEGER),
            views: (1..=MAX_VIEWS).map(|id| (id.to_string(), view())).collect(),
            ..Workspace::default()
        };
        let replacement = View {
            timeframe: "1h".into(),
            from: Some(3600),
            to: Some(7200),
            price_range: None,
        };
        workspace
            .apply(Operation::AcceptView {
                instrument_id: 7,
                view: replacement.clone(),
            })
            .unwrap();
        assert_eq!(workspace.selected_instrument_id, Some(7));
        assert_eq!(workspace.views.len(), MAX_VIEWS);
        assert_eq!(workspace.views["7"], replacement);
        let before = workspace.clone();
        assert!(matches!(
            workspace.apply(Operation::AcceptView {
                instrument_id: MAX_VIEWS as i64 + 1,
                view: view()
            }),
            Err(Error::Invalid("chart_workspace_views_limit"))
        ));
        assert_eq!(
            workspace, before,
            "capacity failure must leave selection and all views unchanged"
        );
    }

    fn indicator(definition: &str, id: &str) -> serde_json::Value {
        serde_json::json!({"computation":{"instanceId":id,"definitionId":definition,"version":1,
            "params":if definition=="pivot-high-ray" {serde_json::json!({"leftMinutes":720,"rightMinutes":720})} else {serde_json::json!({"length":14})}},
            "visible":true,"presentation":{"color":"#aBc","width":2,"lineStyle":"dashed","overbought":70.5,"oversold":29.25}})
    }

    fn indicator_patch(indicators: serde_json::Value) -> Result<Patch, Error> {
        Patch::parse(
            serde_json::json!({"revision":0,"operation":{"kind":"indicators","indicators":indicators}}),
        )
    }

    #[test]
    fn chart_workspace_triangles_order_and_style_roundtrip() {
        use serde_json::json;
        let mut item = indicator("triangles", "t");
        item["computation"]["params"] = json!(setups_indicators::TriangleParams::default());
        item["computation"]["params"]["timeframes"] = json!(["1M","2m","1m","1w"]);
        item["computation"]["params"]["gapRightMinutes"] = json!(0);
        item["computation"]["params"]["minPoleRatio"] = json!(1.375);
        item["presentation"]["triangleStyle"] = json!({
            "bullishColor":"#2962ff","bullishWidth":2,"bullishLineStyle":"dashed",
            "bearishColor":"#ff6d00","bearishWidth":5,"bearishLineStyle":"dotted",
            "bullishArrowColor":"#22c55e","bearishArrowColor":"#ef4444","neutralArrowColor":"#eab308",
            "arrowSize":32,"bullishTextColor":"#64748b","bearishTextColor":"#abcdef","textSize":8,"showTouches":true,"showPole":false,
            "showAvailableAt":true,"showCompleted":false,"showInvalidated":true
        });
        let mut workspace = Workspace::default();
        workspace.apply(indicator_patch(json!([item])).unwrap().operation).unwrap();
        let restored: Workspace = serde_json::from_slice(&serde_json::to_vec(&workspace).unwrap()).unwrap();
        restored.validate().unwrap();
        assert_eq!(json!(restored.indicators), json!([item]));
        assert_eq!(item["presentation"]["triangleStyle"].as_object().unwrap().len(), 18);
        for (side, other) in [("bullish", "bearish"), ("bearish", "bullish")] {
            let mut directed = item.clone();
            directed["computation"]["definitionId"] = json!(format!("triangles_{side}"));
            directed["computation"]["params"] = json!({"timeframes":["2m","1m"],"touchAtr":0.125});
            indicator_patch(json!([directed])).unwrap();
            let mut geometry = directed.clone();
            geometry["computation"]["instanceId"] = json!("geometry");
            geometry["computation"]["version"] = json!(2);
            geometry["computation"]["params"] = if side == "bullish" {
                json!(setups_indicators::GeometryTriangles::<true>::default())
            } else { json!(setups_indicators::GeometryTriangles::<false>::default()) };
            geometry["computation"]["params"]["minQuality"] = json!(88);
            workspace.apply(indicator_patch(json!([directed, geometry])).unwrap().operation).unwrap();
            let restored: Workspace = serde_json::from_value(json!(workspace)).unwrap();
            restored.validate().unwrap();
            assert_eq!(json!(restored.indicators[1]), geometry);
            geometry["computation"]["version"] = json!(1);
            assert!(indicator_patch(json!([geometry])).is_err());
            for key in ["bullish".into(), "bearish".into(), "direction".into(), format!("{other}Ascending"),
                format!("{other}Descending"), format!("{other}Symmetrical")] {
                let mut bad = directed.clone();
                bad["computation"]["params"][key] = json!(false);
                assert!(indicator_patch(json!([bad])).is_err());
            }
            for (path, value) in [
                ("/computation/version", json!(2)), ("/computation/instanceId", json!("x".repeat(65))),
                ("/computation/params/timeframes", json!(["1m","1m"])), ("/computation/params/touchAtr", json!(-1)),
                ("/presentation/triangleStyle", json!(null)), ("/presentation/triangleStyle/arrowSize", json!(7)),
            ] {
                let mut bad = directed.clone();
                *bad.pointer_mut(path).unwrap() = value;
                assert!(indicator_patch(json!([bad])).is_err(), "{side} {path}");
            }
        }
        for key in ["upperColor", "lowerColor", "textColor"] {
            let mut bad = item.clone();
            bad["presentation"]["triangleStyle"][key] = json!("#123456");
            assert!(indicator_patch(json!([bad])).is_err());
        }
        for (path, value) in [
            ("/computation/params/timeframes", json!(["1m","1m"])),
            ("/computation/params/timeframes", json!(["3h"])),
            ("/computation/params/atrPeriod", json!(0)),
            ("/computation/version", json!(2)),
            ("/presentation/triangleStyle/bullishWidth", json!(6)),
            ("/presentation/triangleStyle/bearishLineStyle", json!("broken")),
            ("/presentation/triangleStyle/bullishTextColor", json!("invalid")),
            ("/presentation/triangleStyle/bearishTextColor", json!("invalid")),
            ("/presentation/triangleStyle/neutralArrowColor", json!("invalid")),
            ("/presentation/triangleStyle/textSize", json!(25)),
            ("/presentation/triangleStyle/arrowSize", json!(7)),
        ] {
            let mut bad = item.clone();
            *bad.pointer_mut(path).unwrap() = value;
            assert!(indicator_patch(json!([bad])).is_err(), "{path}");
        }
        item["computation"] = indicator("rsi-wilder", "rsi")["computation"].clone();
        assert!(indicator_patch(json!([item])).is_err());
    }

    #[test]
    fn chart_workspace_imbalance_styles_roundtrip_without_affecting_computation() {
        use serde_json::json;
        let mut item = indicator("imbalance", "fvg");
        item["computation"]["params"] = json!({"timeframes":["1w","15m"],"minWidthPercent":0.75});
        for (i, key) in ["bearishOpen", "bullishOpen", "bearishFilled", "bullishFilled"].iter().enumerate() {
            item["presentation"]["imbalanceStyles"][*key] = json!({"borderColor":"#123456","fillColor":"#456789", "borderOpacity":10+i, "fillOpacity":24, "lineStyle":if i<2 {"dashed"} else {"dotted"}, "widths":{"15m":1,"30m":1,"1h":2,"2h":2,"4h":3,"1d":3,"1w":4}});
        }
        let mut workspace = Workspace::default();
        workspace.apply(indicator_patch(json!([item])).unwrap().operation).unwrap();
        assert_eq!(serde_json::to_value(workspace.indicators).unwrap(), json!([item]));
        item["presentation"]["imbalanceStyles"]["bearishOpen"]["visible"] = json!(false);
        item["presentation"]["imbalanceStyles"]["bullishFilled"]["visible"] = json!(true);
        let mut saved = Workspace::default();
        saved.apply(indicator_patch(json!([item])).unwrap().operation).unwrap();
        assert_eq!(serde_json::to_value(saved.indicators).unwrap(), json!([item]));
        for invalid in [json!(null), json!(0), json!("false")] {
            let mut bad = item.clone();
            bad["presentation"]["imbalanceStyles"]["bullishOpen"]["visible"] = invalid;
            assert!(indicator_patch(json!([bad])).is_err());
        }
        item["presentation"]["imbalanceStyles"]["bullishOpen"]["widths"]["1w"] = json!(0);
        assert!(indicator_patch(json!([item])).is_err());
    }

    #[test]
    fn chart_workspace_indicator_v1_roundtrip_defaults_and_unrelated_operations() {
        let legacy =
            serde_json::json!({"revision":3,"selectedInstrumentId":7,"pins":[],"views":{}});
        let mut workspace: Workspace = serde_json::from_value(legacy).unwrap();
        assert!(workspace.indicators.is_empty());
        assert_eq!(workspace.rsi_panel_ratio, 0.25);
        let expected = serde_json::json!([
            indicator("pivot-high-ray", "pivot:one"),
            indicator("rsi-wilder", "rsi:one")
        ]);
        workspace
            .apply(indicator_patch(expected.clone()).unwrap().operation)
            .unwrap();
        workspace
            .apply(Operation::RsiPanelRatio {
                rsi_panel_ratio: 0.375,
            })
            .unwrap();
        workspace
            .apply(Operation::Select { instrument_id: 8 })
            .unwrap();
        workspace.apply(Operation::Pins { pins: vec![] }).unwrap();
        workspace
            .apply(Operation::View {
                instrument_id: 8,
                view: view(),
            })
            .unwrap();
        workspace.validate().unwrap();
        let encoded = serde_json::to_value(&workspace).unwrap();
        assert_eq!(encoded["indicators"], expected);
        assert_eq!(encoded["rsiPanelRatio"], 0.375);
        let computation = encoded["indicators"][0]["computation"].clone();
        workspace.indicators[0].visible = false;
        workspace.indicators[0].presentation.color = "#123456".into();
        workspace.indicators[0].presentation.width = 5;
        assert_eq!(
            serde_json::to_value(&workspace).unwrap()["indicators"][0]["computation"],
            computation
        );
    }

    #[test]
    fn chart_workspace_indicators_reject_unknown_and_invalid_payloads_without_reinterpretation() {
        let good = indicator("rsi-wilder", "rsi-1");
        let mut invalid = Vec::new();
        for (path, value) in [
            ("definitionId", serde_json::json!("future-rsi")),
            ("version", serde_json::json!(2)),
            ("instanceId", serde_json::json!("a".repeat(129))),
            ("instanceId", serde_json::json!("")),
            ("instanceId", serde_json::json!("id/unsafe")),
            ("instanceId", serde_json::json!("іd")),
            ("params", serde_json::json!({"length":0})),
            ("params", serde_json::json!({"length":10081})),
            ("params", serde_json::json!({"length":14,"extra":true})),
            ("params", serde_json::json!({"length":"14"})),
        ] {
            let mut value_copy = good.clone();
            value_copy["computation"][path] = value;
            invalid.push(value_copy);
        }
        for (field, value) in [
            ("color", serde_json::json!("#12é")),
            ("width", serde_json::json!(0)),
            ("width", serde_json::json!(6)),
            ("width", serde_json::json!(1.5)),
            ("lineStyle", serde_json::json!("future-style")),
            ("oversold", serde_json::json!(-1)),
            ("overbought", serde_json::json!(101)),
            ("oversold", serde_json::json!(70.5)),
            ("overbought", serde_json::json!("70")),
            ("extra", serde_json::json!(true)),
        ] {
            let mut value_copy = good.clone();
            value_copy["presentation"][field] = value;
            invalid.push(value_copy);
        }
        let mut wrong_visibility = good.clone();
        wrong_visibility["visible"] = serde_json::json!("true");
        invalid.push(wrong_visibility);
        let mut extra = good.clone();
        extra["newSchema"] = serde_json::json!(1);
        invalid.push(extra);
        for value in invalid {
            assert!(matches!(
                indicator_patch(serde_json::json!([value])),
                Err(Error::Invalid(INVALID_INDICATORS))
            ));
        }
        assert!(matches!(
            indicator_patch(serde_json::json!([good.clone(), good.clone()])),
            Err(Error::Invalid(INVALID_INDICATORS))
        ));
        let max: Vec<_> = (0..MAX_INDICATORS)
            .map(|id| indicator("rsi-wilder", &format!("rsi-{id}")))
            .collect();
        assert!(indicator_patch(serde_json::json!(max)).is_ok());
        assert!(matches!(
            indicator_patch(serde_json::json!(
                (0..=MAX_INDICATORS)
                    .map(|id| indicator("rsi-wilder", &format!("rsi-{id}")))
                    .collect::<Vec<_>>()
            )),
            Err(Error::Invalid(INVALID_INDICATORS))
        ));
    }

    #[test]
    fn chart_workspace_indicator_catalog_boundaries_and_finite_ratio_are_enforced() {
        for definition in ["pivot-high-ray", "rsi-wilder"] {
            for bound in [1, 10080] {
                let mut value = indicator(definition, &"A_.:-9".repeat(16));
                value["computation"]["params"] = if definition == "pivot-high-ray" {
                    serde_json::json!({"leftMinutes":bound,"rightMinutes":bound})
                } else {
                    serde_json::json!({"length":bound})
                };
                value["presentation"]["oversold"] = serde_json::json!(0);
                value["presentation"]["overbought"] = serde_json::json!(100);
                assert!(indicator_patch(serde_json::json!([value])).is_ok());
            }
        }
        for ratio in [0.15, 0.25, 0.5] {
            assert!(Patch::parse(serde_json::json!({"revision":0,"operation":{"kind":"rsiPanelRatio","rsiPanelRatio":ratio}})).is_ok());
        }
        for ratio in [f64::NAN, f64::INFINITY, 0.149, 0.501, -1.0] {
            assert!(matches!(
                validate_rsi_ratio(ratio),
                Err(Error::Invalid(INVALID_RSI_RATIO))
            ));
        }
        let mut indicators =
            match indicator_patch(serde_json::json!([indicator("rsi-wilder", "one")]))
                .unwrap()
                .operation
            {
                Operation::Indicators { indicators } => indicators,
                _ => unreachable!(),
            };
        indicators[0].presentation.oversold = f64::NAN;
        assert!(matches!(
            validate_indicators(&indicators),
            Err(Error::Invalid(INVALID_INDICATORS))
        ));
    }

    fn view() -> View {
        View {
            timeframe: "1m".into(),
            from: Some(0),
            to: Some(60),
            price_range: None,
        }
    }

    #[test]
    fn chart_workspace_fractional_viewport_json_decodes_without_ohlcv_strings() {
        let body = r##"{"revision":0,"operation":{"kind":"view","instrumentId":7,"view":{"timeframe":"1m","from":0,"to":60,"priceRange":{"min":-0.125,"max":123.45678901234567}}}}"##;
        let patch: Patch = serde_json::from_str(body).unwrap();
        assert!(patch.validate().is_ok());
        let Operation::View { view, .. } = patch.operation else {
            panic!("expected view");
        };
        assert_eq!(view.price_range.as_ref().unwrap().min, -0.125);
        assert_eq!(view.price_range.as_ref().unwrap().max, 123.45678901234567);
        let encoded = serde_json::to_value(view).unwrap();
        assert!(encoded["priceRange"]["min"].is_number());
        for invalid in [
            body.replace("-0.125", "\"-0.125\""),
            body.replace("123.45678901234567", "1e400"),
            body.replace(
                "\"instrumentId\":7",
                "\"instrumentId\":7,\"ownerId\":\"foreign\"",
            ),
        ] {
            assert!(
                serde_json::from_str::<Patch>(&invalid)
                    .map_or(true, |patch| patch.validate().is_err()),
                "{invalid}"
            );
        }
    }

    #[test]
    fn chart_workspace_validation_bounds_ids_revisions_colors_and_pin_count() {
        for id in [1, MAX_SAFE_INTEGER] {
            assert!(
                Patch {
                    revision: 0,
                    operation: Operation::Select { instrument_id: id }
                }
                .validate()
                .is_ok()
            );
        }
        for id in [i64::MIN, -1, 0, MAX_SAFE_INTEGER + 1] {
            assert!(
                Patch {
                    revision: 0,
                    operation: Operation::Select { instrument_id: id }
                }
                .validate()
                .is_err()
            );
        }
        for revision in [-1, MAX_SAFE_INTEGER, i64::MAX] {
            assert!(
                Patch {
                    revision,
                    operation: Operation::Select { instrument_id: 1 }
                }
                .validate()
                .is_err()
            );
        }
        for color in [None, Some("#aBc"), Some("#A1b2C3"), Some("#000000")] {
            assert!(
                validate_pins(&[Pin {
                    instrument_id: 1,
                    color: color.map(str::to_owned)
                }])
                .is_ok()
            );
        }
        for color in [
            "",
            "#",
            "abc",
            "#abcd",
            "#12345",
            "#12345678",
            "red",
            "#12é",
            "#１２３",
            "#0g0",
            "#abc;display:none",
        ] {
            assert!(
                validate_pins(&[Pin {
                    instrument_id: 1,
                    color: Some(color.into())
                }])
                .is_err(),
                "{color}"
            );
        }
        let mut pins: Vec<_> = (1..=MAX_PINS as i64)
            .map(|instrument_id| Pin {
                instrument_id,
                color: None,
            })
            .collect();
        assert!(validate_pins(&pins).is_ok());
        pins.push(Pin {
            instrument_id: 1000,
            color: None,
        });
        assert!(matches!(
            validate_pins(&pins),
            Err(Error::Invalid("chart_workspace_pins_limit"))
        ));
        pins.truncate(2);
        pins[1].instrument_id = pins[0].instrument_id;
        assert!(validate_pins(&pins).is_err());
    }

    #[test]
    fn chart_workspace_view_validation_preserves_viewport_numbers_not_ohlcv_constraints() {
        let mut view = view();
        for timeframe in TIMEFRAMES {
            view.timeframe = (*timeframe).into();
            assert!(validate_view(&view).is_ok());
        }
        view.timeframe = "3m".into();
        assert!(validate_view(&view).is_err());
        view.timeframe = "1m".into();
        // Large saved windows are paged by readers, not capped at one bar page.
        view.from = Some(0);
        view.to = Some(MAX_UNIX);
        assert!(validate_view(&view).is_ok());
        for (from, to) in [
            (Some(-1), Some(60)),
            (Some(60), Some(60)),
            (Some(61), Some(60)),
            (Some(0), Some(MAX_UNIX + 1)),
            (None, Some(60)),
            (Some(0), None),
        ] {
            view.from = from;
            view.to = to;
            assert!(validate_view(&view).is_err());
        }
        view.from = None;
        view.to = None;
        view.price_range = Some(PriceRange {
            min: -0.125,
            max: 1.75,
        });
        assert!(validate_view(&view).is_ok());
        for (min, max) in [
            (1.0, 1.0),
            (2.0, 1.0),
            (f64::NAN, 1.0),
            (0.0, f64::INFINITY),
            (-f64::MAX, f64::MAX),
        ] {
            view.price_range = Some(PriceRange { min, max });
            assert!(validate_view(&view).is_err());
        }
    }

    #[test]
    fn chart_workspace_view_budget_is_bounded_and_unpin_preserves_instrument_views() {
        let mut workspace = Workspace::default();
        for instrument_id in 1..=MAX_VIEWS as i64 {
            workspace
                .apply(Operation::View {
                    instrument_id,
                    view: view(),
                })
                .unwrap();
        }
        assert!(
            workspace
                .apply(Operation::View {
                    instrument_id: 1,
                    view: view()
                })
                .is_ok()
        );
        assert!(matches!(
            workspace.apply(Operation::View {
                instrument_id: MAX_VIEWS as i64 + 1,
                view: view()
            }),
            Err(Error::Invalid("chart_workspace_views_limit"))
        ));
        workspace
            .apply(Operation::Pins {
                pins: vec![Pin {
                    instrument_id: 1,
                    color: None,
                }],
            })
            .unwrap();
        workspace
            .apply(Operation::Select { instrument_id: 2 })
            .unwrap();
        workspace.apply(Operation::Pins { pins: vec![] }).unwrap();
        assert_eq!(workspace.views.len(), MAX_VIEWS);
        assert_eq!(workspace.selected_instrument_id, Some(2));
        assert!(workspace.validate().is_ok());
    }
}
