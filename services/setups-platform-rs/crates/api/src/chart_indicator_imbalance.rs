use super::{contract::*, source::Prepared};
use super::super::ChartError;
use setups_indicators::{ImbalanceEngine, ImbalanceSegment, Error};

pub async fn calculate(instance: Instance, params: &ImbalanceParameters, scope: &Scope, input: &Prepared) -> Result<ResultInstance, ChartError> {
    let map_error = |error| match error {
        Error::ActiveLimit { .. } => limit(),
        Error::ArithmeticOverflow => ChartError(axum::http::StatusCode::UNPROCESSABLE_ENTITY, "indicator_numeric_limit"),
        _ => ChartError::source(),
    };
    let mut engine = ImbalanceEngine::new(params.timeframes.clone(), params.min_width_percent.0).map_err(map_error)?;
    let mut segments: Vec<ImbalanceSegment> = Vec::new();
    let mut at = input.manifest.canonical_start.ok_or_else(unavailable)?;
    for (i, row) in input.inputs().enumerate() {
        let closed = engine.step(at, row.map(|bar| (bar.bar.high, bar.low))).map_err(map_error)?;
        segments.extend(closed.into_iter().filter(|segment| segment.start_at < scope.to && segment.end_at.is_some_and(|end| end > scope.from)));
        if segments.len() > MAX_OUTPUT_ITEMS { return Err(limit()); }
        at += 60;
        if i % 512 == 0 { tokio::task::yield_now().await; }
    }
    segments.extend(engine.active().into_iter().filter(|segment| segment.start_at < scope.to && at >= scope.from));
    if segments.len() > MAX_OUTPUT_ITEMS { return Err(limit()); }
    Ok(ResultInstance { instance, outputs: Vec::new(), source_manifest_id: Some(input.manifest.id.clone()), quality: engine.quality().into(), values: Vec::new(), events: Vec::new(), objects: Vec::new(), zones: None, imbalance_segments: Some(segments), triangles: None })
}
