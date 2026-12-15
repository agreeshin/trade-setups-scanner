//! One chronological merge over the shared, snapshot-validated minute chunks.
use super::{
    super::{ChartError, ChartState},
    compute::{core_error, empty},
    contract::*,
    source::{MinutePrefix, Prepared, SourceBar},
};
use setups_indicators::{Triangle, TriangleMinute, TriangleParams, TriangleStream};
use std::{collections::BTreeMap, sync::Arc};

fn minute(row: &SourceBar) -> Result<TriangleMinute, setups_indicators::Error> {
    Ok(TriangleMinute {
        open: row.open_price,
        high: row.bar.high,
        low: row.low,
        close: row.bar.close,
        volume: row.volume.ok_or(setups_indicators::Error::InvalidDecimal)?,
    })
}

pub struct History {
    manifest: Manifest,
    prefix: MinutePrefix,
    stream: TriangleStream,
    params: TriangleParams,
    quality: Readiness,
    figures: Vec<(Arc<Triangle>, usize)>,
    #[cfg(test)]
    pub(super) processed_minutes: usize,
}

fn visible(t: &Triangle, scope: &Scope) -> bool {
    t.available_at <= scope.as_of && t.start_at < scope.to && t.end_at > scope.from
}

pub async fn calculate(
    state: &ChartState,
    instance: &Instance,
    params: &TriangleParams,
    scope: &Scope,
    input: &Prepared,
) -> Result<ResultInstance, ChartError> {
    let mut result = empty(instance.clone(), input);
    let cached = state.indicator_triangles.lock().await.clone();
    let compatible = cached.as_ref().filter(|h| h.params == *params);
    if let Some(history) = compatible.filter(|h| h.manifest.id == input.manifest.id) {
        result.quality = history.quality.clone();
        result.triangles = Some(
            history
                .figures
                .iter()
                .filter(|(t, _)| visible(t, scope))
                .map(|(t, _)| t.as_ref().clone())
                .collect(),
        );
        return Ok(result);
    }
    let start = input.manifest.canonical_start.ok_or_else(unavailable)?;
    let mut figures = BTreeMap::new();
    let mut bytes = 0usize;
    let (mut stream, offset) =
        if let Some(h) = compatible.filter(|h| input.extends_minutes(&h.manifest, &h.prefix)) {
            for (index, (t, size)) in h.figures.iter().enumerate() {
                figures.insert(t.id.clone(), (t.clone(), *size, index + 1));
                bytes += size;
            }
            (h.stream.clone(), h.manifest.input_count)
        } else {
            (
                TriangleStream::new(params.clone(), start).map_err(core_error)?,
                0,
            )
        };
    let mut next_order = figures.len();
    let mut full = true;
    let mut processed_minutes = 0;
    for row in input.minutes_from(offset) {
        let at = start + (offset + processed_minutes) as i64 * 60;
        let events = row
            .as_ref()
            .map(minute)
            .transpose()
            .and_then(|input| stream.step(at, input))
            .map_err(|e| match e {
                setups_indicators::Error::InvalidDecimal => ChartError(
                    axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                    "indicator_input_precision_unsupported",
                ),
                _ => core_error(e),
            })?;
        for triangle in events {
            if triangle.available_at > at + 60 {
                return Err(ChartError::source());
            }
            if !full && !visible(&triangle, scope) {
                continue;
            }
            let size = serde_json::to_vec(&triangle)
                .map_err(|_| ChartError::source())?
                .len();
            let order = match figures.remove(&triangle.id) {
                Some((_, old, order)) => {
                    bytes -= old;
                    order
                }
                None => {
                    next_order += 1;
                    next_order
                }
            };
            figures.insert(triangle.id.clone(), (Arc::new(triangle), size, order));
            bytes += size;
            if full && (figures.len() > MAX_OUTPUT_ITEMS || bytes > MAX_RESPONSE_BYTES) {
                // Dense histories still answer narrow viewports without caching a partial projection.
                full = false;
                figures.retain(|_, (t, _, _)| visible(t, scope));
                bytes = figures.values().map(|(_, size, _)| size).sum();
            }
            if figures.len() > MAX_OUTPUT_ITEMS || bytes > MAX_RESPONSE_BYTES {
                return Err(limit());
            }
        }
        processed_minutes += 1;
        if processed_minutes % 512 == 0 {
            tokio::task::yield_now().await;
        }
    }
    if offset + processed_minutes != input.manifest.input_count {
        return Err(ChartError::source());
    }
    let required = params.atr_period as u32;
    let observed = stream.observed();
    result.quality = if stream.has_gap() {
        Readiness::Unavailable {
            reason: "missing_bucket",
        }
    } else if observed < required {
        Readiness::Warmup { observed, required }
    } else {
        Readiness::Ready
    };
    let mut ordered: Vec<_> = figures.into_values().collect();
    ordered.sort_unstable_by_key(|(_, _, order)| *order);
    let figures: Vec<_> = ordered.into_iter().map(|(t, size, _)| (t, size)).collect();
    result.triangles = Some(
        figures
            .iter()
            .filter(|(t, _)| visible(t, scope))
            .map(|(t, _)| t.as_ref().clone())
            .collect(),
    );
    if full {
        let history = Arc::new(History {
            manifest: input.manifest.clone(),
            prefix: input.minute_prefix(),
            stream,
            #[cfg(test)]
            processed_minutes,
            params: params.clone(),
            quality: result.quality.clone(),
            figures,
        });
        // A slower concurrent calculation must not overwrite a newer publication.
        let mut slot = state.indicator_triangles.lock().await;
        if slot.as_ref().map(Arc::as_ptr) == cached.as_ref().map(Arc::as_ptr) {
            *slot = Some(history);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::super::source;
    use super::*;

    #[test]
    fn ordered_closes_partial_listing_and_gap_never_bridge() {
        let mut stream = TriangleStream::new(
            TriangleParams {
                timeframes: vec!["2m".into(), "1m".into()],
                ..Default::default()
            },
            60,
        )
        .unwrap();
        for at in (60..=420).step_by(60) {
            let mut row =
                source::bar(at, at + 60, "4", "1", if at == 300 { "3" } else { "2" }).unwrap();
            row.volume = Some("1.25".parse().unwrap());
            row.open_price = Some(if at == 240 { "1.5" } else { "2" }.parse().unwrap());
            stream
                .step(at, (at != 120).then_some(minute(&row).unwrap()))
                .unwrap();
            assert_eq!(stream.has_gap(), at < 300);
        }
        assert_eq!(stream.observed(), 2);
    }
}
