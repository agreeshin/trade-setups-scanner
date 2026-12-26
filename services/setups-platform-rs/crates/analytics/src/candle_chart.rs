//! Deterministic dark candlestick PNG for Telegram. The browser
//! lightweight-charts engine cannot run headless in the worker, so this is the
//! same SVG -> resvg/tiny-skia stack already used by the expectancy chart. The
//! visual language (dark theme, candles, volumes, price/date axes and the right
//! free band) mirrors the interactive chart page. Indicator objects are passed
//! in as plain display data: the caller computes them with the shared versioned
//! Rust indicator core; this module owns no second formula and no I/O.
use crate::expectancy_chart::MAX_PNG_BYTES;
use chrono::DateTime;
use resvg::{tiny_skia, usvg};
use std::{fmt, fmt::Write as _, io, io::Cursor};

pub const WIDTH: u32 = 900;
pub const CANDLE_HEIGHT: u32 = 520;
pub const EXPECTANCY_HEIGHT: u32 = 320;
pub const STITCHED_HEIGHT: u32 = CANDLE_HEIGHT + EXPECTANCY_HEIGHT;
pub const MAX_SVG_BYTES: usize = 768 * 1024;

const FONT: &[u8] = include_bytes!("../assets/DejaVuSans-chart.ttf");
const FONT_FAMILY: &str = "DejaVu Sans";
const BACKGROUND: &str = "#121314";
const FOREGROUND: &str = "#eceef0";
const MUTED: &str = "#a5a8af";
const GRID: &str = "#2e3238";
const POSITIVE: &str = "#18cf98";
const NEGATIVE: &str = "#f08a7f";
const NEUTRAL: &str = "#a5a8af";
const RAY: &str = "#f5b041";

const PLOT_LEFT: f64 = 8.0;
const PLOT_RIGHT: f64 = 824.0;
const AXIS_LEFT: f64 = 832.0;
const AXIS_RIGHT: f64 = 892.0;
const TITLE_BASELINE: f64 = 34.0;
const PLOT_TOP: f64 = 66.0;
const PLOT_BOTTOM: f64 = 372.0;
const VOLUME_TOP: f64 = 380.0;
const VOLUME_BOTTOM: f64 = 466.0;
const DATE_BASELINE: f64 = 496.0;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Candle {
    pub open_at: i64,
    pub close_at: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RayOverlay {
    pub anchor_at: i64,
    pub price: f64,
    pub ended_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImbalanceOverlay {
    pub timeframe: String,
    pub bullish: bool,
    pub lower: f64,
    pub upper: f64,
    pub start_at: i64,
    pub end_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DivergenceOverlay {
    pub bullish: bool,
    pub start_at: i64,
    pub end_at: Option<i64>,
    pub through_at: i64,
    pub price: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TriangleOverlay {
    pub id: String,
    pub timeframe: String,
    /// Some(true) bullish, Some(false) bearish, None neutral.
    pub direction: Option<bool>,
    pub start_at: i64,
    pub end_at: i64,
    pub upper_start: f64,
    pub upper_end: f64,
    pub lower_start: f64,
    pub lower_end: f64,
    pub touches: Vec<(i64, f64, bool)>,
    pub pole: Option<(i64, f64, i64, f64)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CandleChart {
    pub symbol: String,
    pub timeframe: String,
    pub candles: Vec<Candle>,
    pub rays: Vec<RayOverlay>,
    pub imbalances: Vec<ImbalanceOverlay>,
    pub divergences: Vec<DivergenceOverlay>,
    pub triangles: Vec<TriangleOverlay>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandleChartError {
    NoCandles,
    InvalidCandle,
    InvalidSymbol,
    InvalidTimeframe,
    SvgTooLarge,
    FontUnavailable,
    SvgInvalid,
    AllocationFailed,
    PngEncoding,
    PngTooLarge,
    InvalidPng,
    DimensionMismatch,
}
impl CandleChartError {
    pub const fn code(self) -> &'static str {
        match self {
            Self::NoCandles => "candle_chart_no_candles",
            Self::InvalidCandle => "candle_chart_invalid_candle",
            Self::InvalidSymbol => "candle_chart_invalid_symbol",
            Self::InvalidTimeframe => "candle_chart_invalid_timeframe",
            Self::SvgTooLarge => "candle_chart_svg_too_large",
            Self::FontUnavailable => "candle_chart_font_unavailable",
            Self::SvgInvalid => "candle_chart_svg_invalid",
            Self::AllocationFailed => "candle_chart_allocation_failed",
            Self::PngEncoding => "candle_chart_png_encoding",
            Self::PngTooLarge => "candle_chart_png_too_large",
            Self::InvalidPng => "candle_chart_invalid_png",
            Self::DimensionMismatch => "candle_chart_dimension_mismatch",
        }
    }
}
impl fmt::Display for CandleChartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for CandleChartError {}

struct BoundedPng(Vec<u8>, bool);
impl io::Write for BoundedPng {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_PNG_BYTES.saturating_sub(self.0.len()) {
            self.1 = true;
            return Err(io::Error::other("candle PNG byte budget exceeded"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct BoundedSvg(String);
impl fmt::Write for BoundedSvg {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if value.len() > MAX_SVG_BYTES.saturating_sub(self.0.len()) {
            return Err(fmt::Error);
        }
        self.0.push_str(value);
        Ok(())
    }
}

fn escape_xml(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn format_price(price: f64) -> String {
    if !price.is_finite() {
        return "—".into();
    }
    if price >= 1000.0 {
        format!("{price:.2}")
    } else if price >= 1.0 {
        format!("{price:.4}")
    } else if price >= 0.01 {
        format!("{price:.6}")
    } else {
        format!("{price:.8}")
    }
}

fn format_date(unix: i64, timeframe: &str) -> String {
    let Some(date) = DateTime::from_timestamp(unix, 0) else {
        return String::new();
    };
    match timeframe {
        "1m" | "2m" | "5m" | "10m" | "15m" | "30m" => date.format("%d %b %H:%M").to_string(),
        "1h" | "2h" | "4h" | "1d" => date.format("%d %b %Y").to_string(),
        _ => date.format("%b %Y").to_string(),
    }
}

fn timeframe_seconds(timeframe: &str) -> Option<i64> {
    Some(match timeframe {
        "1m" => 60,
        "2m" => 120,
        "5m" => 300,
        "10m" => 600,
        "15m" => 900,
        "30m" => 1800,
        "1h" => 3600,
        "2h" => 7200,
        "4h" => 14_400,
        "1d" => 86_400,
        "1w" => 604_800,
        "1M" => 30 * 86_400,
        _ => return None,
    })
}

/// Time-proportional x coordinate for one candle slot. The slot is derived
/// from the visible candle count, but the time step comes from the chart
/// timeframe: a 15m chart must advance one slot per 15 minutes, not per
/// minute. Overlays keep their real timestamps, so a higher-timeframe zone or
/// figure lands at the same place as on the interactive chart.
fn x_at(open_at: i64, first: i64, slot: f64, step_seconds: i64) -> f64 {
    PLOT_LEFT + ((open_at - first) as f64 / step_seconds as f64) * slot
}

fn price_y(price: f64, min: f64, max: f64) -> f64 {
    if !(max > min) {
        return (PLOT_TOP + PLOT_BOTTOM) / 2.0;
    }
    PLOT_BOTTOM - (price - min) / (max - min) * (PLOT_BOTTOM - PLOT_TOP)
}

fn candle_slot(candles: &[Candle]) -> f64 {
    let count = candles.len() as f64;
    // Match the interactive chart's default right offset: a small free band
    // after the last candle, not a zero-width edge.
    let gap = (count * 0.07).clamp(6.0, 24.0);
    (PLOT_RIGHT - PLOT_LEFT) / (count + gap)
}

fn overlay_bounds(chart: &CandleChart) -> (f64, f64) {
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    let first = chart.candles.first().map(|candle| candle.open_at).unwrap_or(0);
    let last = chart
        .candles
        .last()
        .map(|candle| candle.close_at)
        .unwrap_or(0);
    let visible = |start_at: i64, end_at: Option<i64>| {
        end_at.map_or(true, |end| end >= first) && start_at <= last
    };
    for candle in &chart.candles {
        min = min.min(candle.low);
        max = max.max(candle.high);
    }
    for ray in &chart.rays {
        if !visible(ray.anchor_at, ray.ended_at) {
            continue;
        }
        min = min.min(ray.price);
        max = max.max(ray.price);
    }
    for zone in &chart.imbalances {
        if !visible(zone.start_at, zone.end_at) {
            continue;
        }
        min = min.min(zone.lower);
        max = max.max(zone.upper);
    }
    for zone in &chart.divergences {
        if !visible(zone.start_at, Some(zone.end_at.unwrap_or(zone.through_at))) {
            continue;
        }
        min = min.min(zone.price);
        max = max.max(zone.price);
    }
    for triangle in &chart.triangles {
        if !visible(triangle.start_at, Some(triangle.end_at)) {
            continue;
        }
        for price in [
            triangle.upper_start,
            triangle.upper_end,
            triangle.lower_start,
            triangle.lower_end,
        ] {
            min = min.min(price);
            max = max.max(price);
        }
        if let Some(pole) = triangle.pole {
            min = min.min(pole.1).min(pole.3);
            max = max.max(pole.1).max(pole.3);
        }
    }
    (min, max)
}

fn clip_price(min: f64, max: f64) -> (f64, f64) {
    if !min.is_finite() || !max.is_finite() {
        return (0.0, 1.0);
    }
    if (max - min).abs() < f64::EPSILON {
        let pad = min.abs().max(1.0) * 0.04;
        return (min - pad, max + pad);
    }
    let pad = (max - min) * 0.04;
    (min - pad, max + pad)
}

pub fn render_svg(chart: &CandleChart) -> Result<String, CandleChartError> {
    if chart.candles.is_empty() {
        return Err(CandleChartError::NoCandles);
    }
    if chart.symbol.trim().is_empty()
        || chart.symbol.len() > 128
        || chart.symbol.chars().any(char::is_control)
    {
        return Err(CandleChartError::InvalidSymbol);
    }
    if chart.timeframe.is_empty() || chart.timeframe.len() > 8 {
        return Err(CandleChartError::InvalidTimeframe);
    }
    let step_seconds = timeframe_seconds(&chart.timeframe).ok_or(CandleChartError::InvalidTimeframe)?;
    for (index, candle) in chart.candles.iter().enumerate() {
        if !candle.open.is_finite()
            || !candle.high.is_finite()
            || !candle.low.is_finite()
            || !candle.close.is_finite()
            || !candle.volume.is_finite()
            || candle.open_at >= candle.close_at
            || candle.open_at % 60 != 0
            || candle.low <= 0.0
            || candle.low > candle.open.min(candle.close)
            || candle.high < candle.open.max(candle.close)
            || candle.volume < 0.0
            || index > 0 && chart.candles[index - 1].close_at > candle.open_at
        {
            return Err(CandleChartError::InvalidCandle);
        }
    }
    let (raw_min, raw_max) = overlay_bounds(chart);
    if !raw_min.is_finite() || !raw_max.is_finite() {
        return Err(CandleChartError::InvalidCandle);
    }
    let (min, max) = clip_price(raw_min, raw_max);
    let first = chart.candles[0].open_at;
    let slot = candle_slot(&chart.candles);
    let plot_width = PLOT_RIGHT - PLOT_LEFT;
    let mut svg = BoundedSvg(String::with_capacity(64 * 1024));
    writeln!(svg, r#"<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{CANDLE_HEIGHT}" viewBox="0 0 {WIDTH} {CANDLE_HEIGHT}">"#)
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    writeln!(svg, r#"<rect width="{WIDTH}" height="{CANDLE_HEIGHT}" fill="{BACKGROUND}"/>"#)
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    // Title: instrument and timeframe, top-left, large.
    writeln!(
        svg,
        r#"<text x="14" y="{TITLE_BASELINE}" font-family="{FONT_FAMILY}" font-size="26" fill="{FOREGROUND}">{} · {}</text>"#,
        escape_xml(&chart.symbol),
        escape_xml(&chart.timeframe)
    )
    .map_err(|_| CandleChartError::SvgTooLarge)?;

    // Horizontal price grid and right axis.
    for index in 0..=5 {
        let ratio = index as f64 / 5.0;
        let y = PLOT_BOTTOM - ratio * (PLOT_BOTTOM - PLOT_TOP);
        let price = min + ratio * (max - min);
        writeln!(
            svg,
            r#"<line x1="{PLOT_LEFT}" y1="{y:.2}" x2="{PLOT_RIGHT}" y2="{y:.2}" stroke="{GRID}" stroke-width="1"/>"#
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
        writeln!(
            svg,
            r#"<text x="{AXIS_RIGHT}" y="{:.2}" font-family="{FONT_FAMILY}" font-size="12" fill="{MUTED}" text-anchor="end">{}</text>"#,
            y + 4.0,
            format_price(price)
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    }
    // Date ticks: six labels, each at a real candle index.
    let tick_count = 6usize;
    for index in 0..=tick_count {
        let candle_index = index * (chart.candles.len() - 1) / tick_count;
        let candle = &chart.candles[candle_index];
        let x = x_at(candle.open_at, first, slot, step_seconds);
        writeln!(
            svg,
            r#"<line x1="{x:.2}" y1="{PLOT_TOP}" x2="{x:.2}" y2="{VOLUME_BOTTOM}" stroke="{GRID}" stroke-width="1" stroke-opacity="0.55"/>"#
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
        writeln!(
            svg,
            r#"<text x="{x:.2}" y="{DATE_BASELINE}" font-family="{FONT_FAMILY}" font-size="12" fill="{MUTED}" text-anchor="{}">{}</text>"#,
            if index == 0 { "start" } else if index == tick_count { "end" } else { "middle" },
            format_date(candle.open_at, &chart.timeframe)
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    }

    writeln!(svg, r#"<clipPath id="plot"><rect x="{PLOT_LEFT}" y="{PLOT_TOP}" width="{plot_width}" height="{}"/></clipPath>"#, PLOT_BOTTOM - PLOT_TOP)
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    writeln!(svg, r#"<g clip-path="url(#plot)">"#).map_err(|_| CandleChartError::SvgTooLarge)?;

    // Divergence bands: full-height translucent, as on the chart page.
    for zone in &chart.divergences {
        let left = x_at(zone.start_at, first, slot, step_seconds);
        let right = x_at(zone.end_at.unwrap_or(zone.through_at), first, slot, step_seconds);
        if right <= left {
            continue;
        }
        let color = if zone.bullish { POSITIVE } else { NEGATIVE };
        writeln!(
            svg,
            r#"<rect x="{left:.2}" y="{PLOT_TOP}" width="{:.2}" height="{:.2}" fill="{color}" fill-opacity="0.10"/>"#,
            right - left,
            PLOT_BOTTOM - PLOT_TOP
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    }

    // Imbalance rectangles: filled zone with a thin border.
    for zone in &chart.imbalances {
        let left = x_at(zone.start_at, first, slot, step_seconds);
        let right = zone.end_at.map_or(PLOT_RIGHT, |end| x_at(end, first, slot, step_seconds));
        if right <= left {
            continue;
        }
        let color = if zone.bullish { POSITIVE } else { NEGATIVE };
        let y_top = price_y(zone.upper, min, max);
        let y_bottom = price_y(zone.lower, min, max);
        if y_bottom <= y_top {
            continue;
        }
        writeln!(
            svg,
            r#"<rect x="{left:.2}" y="{y_top:.2}" width="{:.2}" height="{:.2}" fill="{color}" fill-opacity="0.13" stroke="{color}" stroke-opacity="0.55" stroke-width="1"/>"#,
            right - left,
            y_bottom - y_top
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    }

    // Pivot-high rays: horizontal dashed lines.
    for ray in &chart.rays {
        let left = x_at(ray.anchor_at, first, slot, step_seconds).max(PLOT_LEFT);
        let right = ray
            .ended_at
            .map_or(PLOT_RIGHT, |end| x_at(end, first, slot, step_seconds))
            .min(PLOT_RIGHT);
        if right <= left {
            continue;
        }
        let y = price_y(ray.price, min, max);
        if y < PLOT_TOP || y > PLOT_BOTTOM {
            continue;
        }
        writeln!(
            svg,
            r#"<line x1="{left:.2}" y1="{y:.2}" x2="{right:.2}" y2="{y:.2}" stroke="{RAY}" stroke-width="2" stroke-dasharray="6 4"/>"#
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
        let anchor_x = x_at(ray.anchor_at, first, slot, step_seconds);
        if anchor_x >= PLOT_LEFT && anchor_x <= PLOT_RIGHT {
            writeln!(
                svg,
                r#"<circle cx="{anchor_x:.2}" cy="{y:.2}" r="3" fill="{RAY}"/>"#
            )
            .map_err(|_| CandleChartError::SvgTooLarge)?;
        }
    }

    // Triangles: two boundaries, touches and optional pole. A higher-period
    // figure on a lower-period chart is shown as a marker, never by fake lines.
    for triangle in &chart.triangles {
        let color = match triangle.direction {
            Some(true) => POSITIVE,
            Some(false) => NEGATIVE,
            None => NEUTRAL,
        };
        let left = x_at(triangle.start_at, first, slot, step_seconds);
        let right = x_at(triangle.end_at, first, slot, step_seconds);
        if right <= left {
            continue;
        }
        let upper_start = price_y(triangle.upper_start, min, max);
        let upper_end = price_y(triangle.upper_end, min, max);
        let lower_start = price_y(triangle.lower_start, min, max);
        let lower_end = price_y(triangle.lower_end, min, max);
        writeln!(
            svg,
            r#"<line x1="{left:.2}" y1="{upper_start:.2}" x2="{right:.2}" y2="{upper_end:.2}" stroke="{color}" stroke-width="2"/>"#
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
        writeln!(
            svg,
            r#"<line x1="{left:.2}" y1="{lower_start:.2}" x2="{right:.2}" y2="{lower_end:.2}" stroke="{color}" stroke-width="2"/>"#
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
        for (at, price, _upper) in &triangle.touches {
            let x = x_at(*at, first, slot, step_seconds);
            if x < PLOT_LEFT || x > PLOT_RIGHT {
                continue;
            }
            let y = price_y(*price, min, max);
            writeln!(svg, r#"<circle cx="{x:.2}" cy="{y:.2}" r="2.5" fill="{BACKGROUND}" stroke="{color}" stroke-width="1.5"/>"#)
                .map_err(|_| CandleChartError::SvgTooLarge)?;
        }
        if let Some((start_at, start_price, end_at, end_price)) = triangle.pole {
            let x0 = x_at(start_at, first, slot, step_seconds);
            let x1 = x_at(end_at, first, slot, step_seconds);
            let y0 = price_y(start_price, min, max);
            let y1 = price_y(end_price, min, max);
            writeln!(svg, r#"<line x1="{x0:.2}" y1="{y0:.2}" x2="{x1:.2}" y2="{y1:.2}" stroke="{color}" stroke-width="1.5" stroke-dasharray="5 4"/>"#)
                .map_err(|_| CandleChartError::SvgTooLarge)?;
        }
        writeln!(
            svg,
            r#"<text x="{:.2}" y="{:.2}" font-family="{FONT_FAMILY}" font-size="11" fill="{color}">{}</text>"#,
            left + 4.0,
            upper_start - 4.0,
            escape_xml(&triangle.timeframe)
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    }

    // Candles and volume.
    let body_width = (slot * 0.64).max(1.0);
    let max_volume = chart
        .candles
        .iter()
        .map(|candle| candle.volume)
        .fold(0.0f64, f64::max)
        .max(f64::EPSILON);
    for candle in &chart.candles {
        let x = x_at(candle.open_at, first, slot, step_seconds) + slot / 2.0;
        let color = if candle.close >= candle.open {
            POSITIVE
        } else {
            NEGATIVE
        };
        let high_y = price_y(candle.high, min, max);
        let low_y = price_y(candle.low, min, max);
        writeln!(
            svg,
            r#"<line x1="{x:.2}" y1="{high_y:.2}" x2="{x:.2}" y2="{low_y:.2}" stroke="{color}" stroke-width="1"/>"#
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
        let open_y = price_y(candle.open, min, max);
        let close_y = price_y(candle.close, min, max);
        let top = open_y.min(close_y);
        let height = (open_y.max(close_y) - top).max(1.0);
        writeln!(
            svg,
            r#"<rect x="{:.2}" y="{top:.2}" width="{body_width:.2}" height="{height:.2}" fill="{color}"/>"#,
            x - body_width / 2.0
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    }

    // Last price line and axis label.
    let last = chart.candles.last().expect("nonempty");
    let last_y = price_y(last.close, min, max);
    writeln!(
        svg,
        r#"<line x1="{PLOT_LEFT}" y1="{last_y:.2}" x2="{PLOT_RIGHT}" y2="{last_y:.2}" stroke="{MUTED}" stroke-width="1" stroke-dasharray="4 4" stroke-opacity="0.75"/>"#
    )
    .map_err(|_| CandleChartError::SvgTooLarge)?;
    writeln!(svg, r#"</g>"#).map_err(|_| CandleChartError::SvgTooLarge)?;
    // Volumes are outside the price-plot clip: their own pane starts below it.
    for candle in &chart.candles {
        let x = x_at(candle.open_at, first, slot, step_seconds) + slot / 2.0;
        let color = if candle.close >= candle.open {
            POSITIVE
        } else {
            NEGATIVE
        };
        let volume_height =
            (candle.volume / max_volume * (VOLUME_BOTTOM - VOLUME_TOP)).max(0.0);
        writeln!(
            svg,
            r#"<rect x="{:.2}" y="{:.2}" width="{body_width:.2}" height="{volume_height:.2}" fill="{color}" fill-opacity="0.35"/>"#,
            x - body_width / 2.0,
            VOLUME_BOTTOM - volume_height
        )
        .map_err(|_| CandleChartError::SvgTooLarge)?;
    }
    writeln!(
        svg,
        r#"<rect x="{AXIS_LEFT}" y="{:.2}" width="{}" height="18" fill="{GRID}"/>"#,
        last_y - 9.0,
        AXIS_RIGHT - AXIS_LEFT
    )
    .map_err(|_| CandleChartError::SvgTooLarge)?;
    writeln!(
        svg,
        r#"<text x="{AXIS_RIGHT}" y="{:.2}" font-family="{FONT_FAMILY}" font-size="12" fill="{FOREGROUND}" text-anchor="end">{}</text>"#,
        last_y + 4.0,
        format_price(last.close)
    )
    .map_err(|_| CandleChartError::SvgTooLarge)?;
    writeln!(svg, "</svg>").map_err(|_| CandleChartError::SvgTooLarge)?;
    Ok(svg.0)
}

fn rasterize_svg(svg: &str) -> Result<Vec<u8>, CandleChartError> {
    if svg.len() > MAX_SVG_BYTES {
        return Err(CandleChartError::SvgTooLarge);
    }
    let mut options = usvg::Options {
        font_family: FONT_FAMILY.into(),
        ..Default::default()
    };
    // Never load system fonts: the same bundled face on every host.
    options.fontdb_mut().load_font_data(FONT.to_vec());
    if options.fontdb.faces().count() != 1 {
        return Err(CandleChartError::FontUnavailable);
    }
    let tree = usvg::Tree::from_str(svg, &options).map_err(|_| CandleChartError::SvgInvalid)?;
    if tree.size().width() != WIDTH as f32 || tree.size().height() != CANDLE_HEIGHT as f32 {
        return Err(CandleChartError::SvgInvalid);
    }
    let mut pixels = tiny_skia::Pixmap::new(WIDTH, CANDLE_HEIGHT)
        .ok_or(CandleChartError::AllocationFailed)?;
    resvg::render(
        &tree,
        tiny_skia::Transform::identity(),
        &mut pixels.as_mut(),
    );
    let rgb = rgba_to_rgb(pixels.data());
    encode_rgb(&rgb, WIDTH, CANDLE_HEIGHT)
}

fn rgba_to_rgb(rgba: &[u8]) -> Vec<u8> {
    let mut rgb = Vec::with_capacity(rgba.len() / 4 * 3);
    for pixel in rgba.chunks_exact(4) {
        rgb.extend_from_slice(&pixel[..3]);
    }
    rgb
}

fn encode_rgb(rgb: &[u8], width: u32, height: u32) -> Result<Vec<u8>, CandleChartError> {
    let expected = width as usize * height as usize * 3;
    if rgb.len() != expected {
        return Err(CandleChartError::InvalidPng);
    }
    let mut output = BoundedPng(Vec::with_capacity(MAX_PNG_BYTES), false);
    let result = (|| {
        let mut encoder = png::Encoder::new(&mut output, width, height);
        encoder.set_color(png::ColorType::Rgb);
        encoder.set_depth(png::BitDepth::Eight);
        encoder.set_compression(png::Compression::Best);
        let mut writer = encoder.write_header()?;
        writer.write_image_data(rgb)?;
        writer.finish()
    })();
    if output.1 {
        return Err(CandleChartError::PngTooLarge);
    }
    if result.is_err() {
        return Err(CandleChartError::PngEncoding);
    }
    if output.0.len() > MAX_PNG_BYTES {
        return Err(CandleChartError::PngTooLarge);
    }
    Ok(output.0)
}

/// Immediate photo placeholder used by the "send text, then add the chart by
/// editing the message" mode. Telegram cannot change a text-only message into a
/// photo, so the message is sent as a photo with the full caption at once; this
/// image is replaced by the real chart through editMessageMedia.
pub fn placeholder_png() -> Result<Vec<u8>, CandleChartError> {
    let svg = format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{CANDLE_HEIGHT}" viewBox="0 0 {WIDTH} {CANDLE_HEIGHT}"><rect width="{WIDTH}" height="{CANDLE_HEIGHT}" fill="{BACKGROUND}"/><text x="{}" y="{}" font-family="{FONT_FAMILY}" font-size="24" fill="{MUTED}" text-anchor="middle">Подготовка графика…</text></svg>"#,
        WIDTH / 2,
        CANDLE_HEIGHT / 2
    );
    rasterize_svg(&svg)
}

pub fn render_png(chart: &CandleChart) -> Result<Vec<u8>, CandleChartError> {
    let svg = render_svg(chart)?;
    let started = std::time::Instant::now();
    let png = rasterize_svg(&svg)?;
    // Diagnostic only; the caller owns structured timing. This keeps a single
    // measurement point without a global cache or log per candle.
    if started.elapsed() > std::time::Duration::from_secs(2) {
        eprintln!(
            "[candle-chart] code=slow_render elapsed_ms={}",
            started.elapsed().as_millis()
        );
    }
    Ok(png)
}

fn decode_rgb(png_bytes: &[u8], width: u32, height: u32) -> Result<Vec<u8>, CandleChartError> {
    let mut decoder = png::Decoder::new(Cursor::new(png_bytes));
    decoder.set_transformations(png::Transformations::normalize_to_color8());
    let mut reader = decoder.read_info().map_err(|_| CandleChartError::InvalidPng)?;
    let info = reader.info();
    let (info_width, info_height, info_depth, info_color) =
        (info.width, info.height, info.bit_depth, info.color_type);
    if info_width != width
        || info_height != height
        || info_depth != png::BitDepth::Eight
        || !matches!(info_color, png::ColorType::Rgb | png::ColorType::Rgba)
    {
        return Err(CandleChartError::DimensionMismatch);
    }
    let mut buffer = vec![0u8; reader.output_buffer_size()];
    let output = reader
        .next_frame(&mut buffer)
        .map_err(|_| CandleChartError::InvalidPng)?;
    if output.width != width || output.height != height {
        return Err(CandleChartError::DimensionMismatch);
    }
    let channels = if info_color == png::ColorType::Rgba { 4 } else { 3 };
    let used = output.buffer_size();
    if used != width as usize * height as usize * channels {
        return Err(CandleChartError::InvalidPng);
    }
    if channels == 3 {
        buffer.truncate(used);
        return Ok(buffer);
    }
    let mut rgb = Vec::with_capacity(width as usize * height as usize * 3);
    for pixel in buffer[..used].chunks_exact(4) {
        rgb.extend_from_slice(&pixel[..3]);
    }
    Ok(rgb)
}

/// Stack a 900x520 candle chart above a 900x320 expectancy chart. The output
/// is a single static RGB PNG, exactly the Telegram attachment shape.
pub fn stitch_vertical(top: &[u8], bottom: &[u8]) -> Result<Vec<u8>, CandleChartError> {
    let top = decode_rgb(top, WIDTH, CANDLE_HEIGHT)?;
    let bottom = decode_rgb(bottom, WIDTH, EXPECTANCY_HEIGHT)?;
    let mut rgb = Vec::with_capacity(WIDTH as usize * STITCHED_HEIGHT as usize * 3);
    rgb.extend_from_slice(&top);
    rgb.extend_from_slice(&bottom);
    encode_rgb(&rgb, WIDTH, STITCHED_HEIGHT)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candle(open_at: i64, open: f64, high: f64, low: f64, close: f64, volume: f64) -> Candle {
        Candle {
            open_at,
            close_at: open_at + 60,
            open,
            high,
            low,
            close,
            volume,
        }
    }

    fn chart() -> CandleChart {
        let mut candles = Vec::new();
        for index in 0..260 {
            let base = 100.0 + (index as f64 * 0.13).sin() * 4.0;
            let open = base;
            let close = base + if index % 3 == 0 { -0.8 } else { 0.9 };
            candles.push(candle(
                index * 60,
                open,
                open.max(close) + 0.4,
                open.min(close) - 0.4,
                close,
                1000.0 + (index % 17) as f64 * 13.0,
            ));
        }
        CandleChart {
            symbol: "BTCUSDT".into(),
            timeframe: "1m".into(),
            candles,
            rays: vec![RayOverlay {
                anchor_at: 20 * 60,
                price: 104.0,
                ended_at: Some(90 * 60),
            }],
            imbalances: vec![ImbalanceOverlay {
                timeframe: "1h".into(),
                bullish: true,
                lower: 99.0,
                upper: 101.0,
                start_at: 30 * 60,
                end_at: None,
            }],
            divergences: vec![DivergenceOverlay {
                bullish: false,
                start_at: 40 * 60,
                end_at: Some(80 * 60),
                through_at: 80 * 60,
                price: 103.0,
            }],
            triangles: vec![TriangleOverlay {
                id: "tri:test".into(),
                timeframe: "15m".into(),
                direction: Some(true),
                start_at: 50 * 60,
                end_at: 150 * 60,
                upper_start: 106.0,
                upper_end: 104.0,
                lower_start: 100.0,
                lower_end: 102.0,
                touches: vec![(60 * 60, 105.0, true), (70 * 60, 101.0, false)],
                pole: Some((40 * 60, 108.0, 50 * 60, 106.0)),
            }],
        }
    }

    #[test]
    fn renders_bounded_900x520_dark_png() {
        let chart = chart();
        let svg = render_svg(&chart).expect("svg");
        assert!(svg.contains("BTCUSDT · 1m"));
        assert!(svg.contains("#121314"));
        let png = render_png(&chart).expect("png");
        assert!(png.len() <= MAX_PNG_BYTES);
        let decoder = png::Decoder::new(Cursor::new(&png));
        let reader = decoder.read_info().expect("info");
        assert_eq!(reader.info().width, WIDTH);
        assert_eq!(reader.info().height, CANDLE_HEIGHT);
        assert_eq!(reader.info().color_type, png::ColorType::Rgb);
    }

    #[test]
    fn right_free_band_is_visible_and_candles_are_not_at_the_edge() {
        let chart = chart();
        let svg = render_svg(&chart).expect("svg");
        let last = chart.candles.last().unwrap();
        let slot = candle_slot(&chart.candles);
        let x = x_at(last.open_at, chart.candles[0].open_at, slot, 60) + slot / 2.0;
        assert!(x < PLOT_RIGHT - 10.0, "last candle x={x}");
        assert!(svg.contains("stroke-dasharray=\"6 4\""));
    }

    #[test]
    fn non_minute_timeframe_spaces_candles_by_their_real_step() {
        let mut chart = chart();
        chart.timeframe = "15m".into();
        for (index, candle) in chart.candles.iter_mut().enumerate() {
            candle.open_at = index as i64 * 900;
            candle.close_at = candle.open_at + 900;
        }
        // The fixture overlays use minute timestamps; this test is about the
        // candle axis, so remove them instead of moving them into the window.
        chart.rays.clear();
        chart.imbalances.clear();
        chart.divergences.clear();
        chart.triangles.clear();
        let svg = render_svg(&chart).expect("svg");
        assert!(svg.contains("BTCUSDT · 15m"));
        let slot = candle_slot(&chart.candles);
        let last = chart.candles.last().unwrap();
        let x = x_at(last.open_at, chart.candles[0].open_at, slot, 900) + slot / 2.0;
        assert!(x < PLOT_RIGHT - 10.0, "last candle x={x}");
        assert!(x > PLOT_RIGHT - 100.0, "right band too wide x={x}");
        // A 15m candle must not be squeezed into the first few minute slots.
        let second = &chart.candles[1];
        let second_x = x_at(second.open_at, chart.candles[0].open_at, slot, 900);
        assert!((second_x - PLOT_LEFT - slot).abs() < 0.01);
    }

    #[test]
    fn overlay_outside_the_visible_window_does_not_stretch_the_price_scale() {
        let mut chart = chart();
        chart.triangles = vec![TriangleOverlay {
            id: "tri:old".into(),
            timeframe: "1m".into(),
            direction: Some(true),
            start_at: -100_000,
            end_at: -90_000,
            upper_start: 1000.0,
            upper_end: 2000.0,
            lower_start: 900.0,
            lower_end: 1900.0,
            touches: Vec::new(),
            pole: None,
        }];
        let (min, max) = overlay_bounds(&chart);
        assert!(min > 0.0 && min < 200.0, "min={min}");
        assert!(max > 0.0 && max < 200.0, "max={max}");
    }

    #[test]
    fn rejects_empty_invalid_and_non_finite_input() {
        let mut bad = chart();
        bad.candles.clear();
        assert_eq!(render_svg(&bad), Err(CandleChartError::NoCandles));
        let mut bad = chart();
        bad.candles[3].low = 0.0;
        assert_eq!(render_svg(&bad), Err(CandleChartError::InvalidCandle));
        let mut bad = chart();
        bad.candles[5].high = f64::NAN;
        assert_eq!(render_svg(&bad), Err(CandleChartError::InvalidCandle));
        let mut bad = chart();
        bad.symbol = " ".into();
        assert_eq!(render_svg(&bad), Err(CandleChartError::InvalidSymbol));
    }

    fn solid_png(width: u32, height: u32) -> Vec<u8> {
        let rgb = vec![7u8; width as usize * height as usize * 3];
        encode_rgb(&rgb, width, height).expect("png")
    }

    #[test]
    fn stitches_candle_over_expectancy_into_one_900x840_png() {
        let top = render_png(&chart()).expect("candle png");
        let bottom = solid_png(WIDTH, EXPECTANCY_HEIGHT);
        let stitched = stitch_vertical(&top, &bottom).expect("stitched");
        assert!(stitched.len() <= MAX_PNG_BYTES);
        let decoder = png::Decoder::new(Cursor::new(&stitched));
        let reader = decoder.read_info().expect("info");
        assert_eq!(reader.info().width, WIDTH);
        assert_eq!(reader.info().height, STITCHED_HEIGHT);
        assert_eq!(reader.info().color_type, png::ColorType::Rgb);
    }

    #[test]
    fn placeholder_is_a_bounded_900x520_png() {
        let png = placeholder_png().expect("placeholder");
        assert!(png.len() <= MAX_PNG_BYTES);
        let decoder = png::Decoder::new(Cursor::new(&png));
        let reader = decoder.read_info().expect("info");
        assert_eq!(reader.info().width, WIDTH);
        assert_eq!(reader.info().height, CANDLE_HEIGHT);
    }

    #[test]
    fn stitching_rejects_wrong_dimensions() {
        let wrong = solid_png(10, 10);
        assert_eq!(
            stitch_vertical(&wrong, &solid_png(WIDTH, EXPECTANCY_HEIGHT)),
            Err(CandleChartError::DimensionMismatch)
        );
    }
}
