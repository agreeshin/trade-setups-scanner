//! Stable, typed production catalog. Presentation defaults do not enter core
//! computation parameters or identities. Optional outputs are explicitly absent.
use super::super::TIMEFRAMES;
use super::contract::*;
use serde::Serialize;
use setups_indicators::{DirectionalTriangles, GeometryTriangles};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Catalog {
    schema_version: u16,
    definitions: Vec<Definition>,
    limits: Limits,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Definition {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'static str>,
    id: &'static str,
    version: u16,
    parameters: Vec<serde_json::Value>,
    input: Input,
    outputs: Vec<Output>,
    presentation_defaults: Presentation,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Parameter {
    name: &'static str,
    kind: &'static str,
    default: u32,
    minimum: u32,
    maximum: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'static str>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Input {
    kind: &'static str,
    timeframe: &'static str,
    chart_timeframes: &'static [&'static str],
    availability: &'static str,
    canonical_start: &'static str,
    gaps: &'static str,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Output {
    name: &'static str,
    version: u16,
    kind: &'static str,
    unit: &'static str,
    panel: &'static str,
    availability: &'static str,
    reason: Option<&'static str>,
    decimal_places: Option<u8>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Presentation {
    color: &'static str,
    width: u8,
    line_style: &'static str,
    overbought: Option<&'static str>,
    oversold: Option<&'static str>,
    scale_min: Option<&'static str>,
    scale_max: Option<&'static str>,
    show_divergences: bool,
    based_on_price_extrema: bool,
    show_bollinger_bands: bool,
    multiplier: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bullish_color: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bearish_color: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bullish_opacity: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bearish_opacity: Option<u8>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Limits {
    max_instances: u8,
    max_viewport_buckets: usize,
    max_input_buckets: usize,
    max_input_bytes: usize,
    source_page_size: u32,
    max_source_pages: usize,
    max_source_range_seconds: i64,
    max_output_items: usize,
    max_response_bytes: usize,
    max_active_rays: usize,
    max_active_ray_bytes: usize,
    request_timeout_seconds: u32,
    persistent_reuse: bool,
}
fn output(
    name: &'static str,
    kind: &'static str,
    unit: &'static str,
    panel: &'static str,
    ready: bool,
) -> Output {
    Output {
        name,
        version: 1,
        kind,
        unit,
        panel,
        availability: if ready { "implemented" } else { "unavailable" },
        reason: (!ready).then_some("not_implemented"),
        decimal_places: ready.then_some(8),
    }
}
fn triangle_parameters(defaults: serde_json::Value) -> Vec<serde_json::Value> {
    defaults.as_object().expect("triangle parameters are an object").iter().map(|(name, value)| {
        let description = setups_domain::triangles::parameter_description(name);
        if name == "timeframes" {
            return serde_json::json!({"name":name,"kind":"timeframes","default":value,"choices":TIMEFRAMES,
                "description": description.unwrap_or("Периоды графика, на которых выполняется поиск.")});
        }
        let kind = if value.is_boolean() { "boolean" } else if value.is_u64() { "integer" } else { "number" };
        serde_json::json!({"name":name,"kind":kind,"default":value,"description":description})
    }).collect()
}

pub fn catalog(triangle_version: u16) -> Catalog {
    let parameter = |name, default| serde_json::json!(Parameter {
        name,
        kind: "integer",
        default,
        minimum: 1,
        maximum: 10_080,
        description: match name {
            "leftMinutes" => Some("Сколько минут слева от вершины нужно, чтобы считать её подтверждённой."),
            "rightMinutes" => Some("Сколько минут справа от вершины нужно, чтобы считать её подтверждённой."),
            "length" => Some("Число свечей для расчёта RSI. Чем больше период, тем плавнее индикатор."),
            _ => None,
        },
    });
    let input = |timeframe, gaps| Input {
        kind: "saved_complete_closed_ohlcv",
        timeframe,
        chart_timeframes: TIMEFRAMES,
        availability: "bar_close",
        canonical_start: "first_compatible_closed_bar_from_raw_earliest",
        gaps,
    };
    let triangles = |id, name, defaults, color| Definition {
        id, name: Some(name), version: triangle_version,
        parameters: triangle_parameters(defaults),
        input: input("1m", "explicit_gap_then_new_warmup"),
        outputs: vec![output("triangles", "objects", "quote", "price_overlay", true)],
        presentation_defaults: Presentation { color, width: 2, line_style: "solid", overbought: None, oversold: None, scale_min: None, scale_max: None, show_divergences: false, based_on_price_extrema: false, show_bollinger_bands: false, multiplier: None, bullish_color: Some("#22c55e"), bearish_color: Some("#ef4444"), bullish_opacity: None, bearish_opacity: None },
    };
    type Bull = DirectionalTriangles<true>;
    type Bear = DirectionalTriangles<false>;
    Catalog {
        schema_version: 1,
        definitions: vec![
            Definition {
                id: "pivot-high-ray", name: None,
                version: 2,
                parameters: vec![
                    parameter("leftMinutes", 720),
                    parameter("rightMinutes", 720),
                    serde_json::json!(Parameter { name: "confirmationMinutes", kind: "integer", default: 60, minimum: 1, maximum: 1440, description: Some("Сколько минут ждать после вершины, чтобы считать её подтверждённой.") }),
                ],
                input: input("1m", "unavailable_on_any_gap"),
                outputs: vec![
                    output("rays", "objects", "quote", "price_overlay", true),
                    output("ray-events", "events", "quote", "price_overlay", true),
                ],
                presentation_defaults: Presentation {
                    color: "#ef5350",
                    width: 1,
                    line_style: "solid",
                    overbought: None,
                    oversold: None,
                    scale_min: None,
                    scale_max: None,
                    show_divergences: false,
                    based_on_price_extrema: false,
                    show_bollinger_bands: false,
                    multiplier: None,
                    bullish_color: None,
                    bearish_color: None,
                    bullish_opacity: None,
                    bearish_opacity: None,
                },
            },
            Definition {
                id: "rsi-wilder", name: None,
                version: 1,
                parameters: vec![parameter("length", 14)],
                input: input("chart_timeframe", "explicit_gap_then_new_warmup"),
                outputs: vec![
                    output("rsi", "series", "percent", "oscillator", true),
                    output("divergences", "events", "percent", "oscillator", false),
                    output("bollinger-bands", "series", "percent", "oscillator", false),
                ],
                presentation_defaults: Presentation {
                    color: "#7e57c2",
                    width: 1,
                    line_style: "solid",
                    overbought: Some("70"),
                    oversold: Some("30"),
                    scale_min: Some("0"),
                    scale_max: Some("100"),
                    show_divergences: false,
                    based_on_price_extrema: false,
                    show_bollinger_bands: false,
                    multiplier: Some("1.5"),
                    bullish_color: None,
                    bearish_color: None,
                    bullish_opacity: None,
                    bearish_opacity: None,
                },
            },
            Definition {
                id: "rsi-divergence", name: None,
                version: 2,
                parameters: vec![
                    parameter("length", 14),
                    serde_json::json!(Parameter { name: "leftBars", kind: "integer", default: 3, minimum: 1, maximum: 256, description: Some("Сколько свечей слева нужна для подтверждения вершины или впадины.") }),
                    serde_json::json!(Parameter { name: "rightBars", kind: "integer", default: 2, minimum: 1, maximum: 256, description: Some("Сколько свечей справа нужна для подтверждения вершины или впадины.") }),
                    serde_json::json!(Parameter { name: "maxLag", kind: "integer", default: 1, minimum: 0, maximum: 8, description: Some("Максимальное допустимое отставание экстремума RSI от экстремума цены.") }),
                    serde_json::json!(Parameter { name: "maxDistance", kind: "integer", default: 60, minimum: 1, maximum: 10_080, description: Some("Максимальное расстояние между сравниваемыми экстремумами цены и RSI.") }),
                    serde_json::json!(Parameter { name: "minMultiplicity", kind: "integer", default: 2, minimum: 1, maximum: 32, description: Some("Сколько раз должно встретиться расхождение, чтобы оно засчиталось.") }),
                ],
                input: input("chart_timeframe", "explicit_gap_then_new_warmup"),
                outputs: vec![output(
                    "zones",
                    "zones",
                    "quote_and_percent",
                    "price_overlay",
                    true,
                )],
                presentation_defaults: Presentation {
                    color: "#26a69a",
                    width: 1,
                    line_style: "solid",
                    overbought: None,
                    oversold: None,
                    scale_min: None,
                    scale_max: None,
                    show_divergences: true,
                    based_on_price_extrema: true,
                    show_bollinger_bands: false,
                    multiplier: None,
                    bullish_color: Some("#26a69a"),
                    bearish_color: Some("#ef5350"),
                    bullish_opacity: Some(20),
                    bearish_opacity: Some(20),
                },
            },
            Definition {
                id: "imbalance", version: 1, name: None,
                parameters: vec![serde_json::json!({"name":"timeframes","kind":"timeframes","default":["1h","4h","1d","1w"],"choices":IMBALANCE_TIMEFRAMES,"description":"Периоды графика, на которых ищутся зоны дисбаланса."}), serde_json::json!({"name":"minWidthPercent","kind":"number","default":1,"minimum":0,"maximum":10000,"description":"Минимальная ширина зоны дисбаланса, чтобы она учитывалась."})],
                input: input("1m", "explicit_gap_then_new_warmup"),
                outputs: vec![output("imbalance-segments", "objects", "quote", "price_overlay", true)],
                presentation_defaults: Presentation { color: "#ef4444", width: 1, line_style: "dashed", overbought: None, oversold: None, scale_min: None, scale_max: None, show_divergences: false, based_on_price_extrema: false, show_bollinger_bands: false, multiplier: None, bullish_color: None, bearish_color: None, bullish_opacity: None, bearish_opacity: None },
            },
            triangles(Bull::ID, Bull::NAME, if triangle_version == 2 { serde_json::json!(GeometryTriangles::<true>::default()) } else { serde_json::json!(Bull::default()) }, "#22c55e"),
            triangles(Bear::ID, Bear::NAME, if triangle_version == 2 { serde_json::json!(GeometryTriangles::<false>::default()) } else { serde_json::json!(Bear::default()) }, "#ef4444"),
        ],
        limits: Limits {
            max_instances: 8,
            max_viewport_buckets: 1000,
            max_input_buckets: MAX_INPUTS,
            max_input_bytes: MAX_INPUT_BYTES,
            source_page_size: PAGE_SIZE,
            max_source_pages: MAX_PAGES,
            max_source_range_seconds: super::super::MAX_RANGE,
            max_output_items: MAX_OUTPUT_ITEMS,
            max_response_bytes: MAX_RESPONSE_BYTES,
            max_active_rays: 4096,
            max_active_ray_bytes: 512 * 1024,
            request_timeout_seconds: 30,
            persistent_reuse: false,
        },
    }
}
