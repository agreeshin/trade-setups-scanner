//! One chronological merge over the shared, snapshot-validated minute chunks.
use super::{
    super::{ChartError, ChartState, bounds},
    compute::{core_error, empty},
    contract::*,
    source::{MinutePrefix, Prepared, SourceBar},
};
use setups_indicators::{Fixed, Triangle, TriangleBar, TriangleEngine, TriangleParams};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone)]
struct Bucket {
    tf: String,
    open: i64,
    end: i64,
    bar: Option<TriangleBar>,
    observed: u32,
    gap: bool,
}

impl Bucket {
    fn new(tf: &str, at: i64) -> Result<Self, ChartError> {
        let (open, end) = bounds(tf, at)?;
        Ok(Self {
            tf: tf.to_owned(),
            open,
            end,
            bar: None,
            observed: 0,
            gap: false,
        })
    }

    // Missing first minute (including a partial listing bucket) or an interior
    // gap poisons the entire bucket. Never restart it before the next boundary.
    fn push(&mut self, at: i64, row: Option<&SourceBar>) -> Result<(), ChartError> {
        let Some(row) = row else {
            self.bar = None;
            return Ok(());
        };
        let volume = row.volume.ok_or(ChartError(
            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            "indicator_input_precision_unsupported",
        ))?;
        if at == self.open {
            let open = row.open_price.ok_or(ChartError(
                axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                "indicator_input_precision_unsupported",
            ))?;
            if open < row.low || open > row.bar.high {
                return Err(ChartError::source());
            }
            self.bar = Some(TriangleBar {
                open_at: at,
                open,
                high: row.bar.high,
                low: row.low,
                close: row.bar.close,
                volume,
            });
        } else if let Some(bar) = &mut self.bar {
            bar.high = bar.high.max(row.bar.high);
            bar.low = bar.low.min(row.low);
            bar.close = row.bar.close;
            let units = bar
                .volume
                .units()
                .checked_add(volume.units())
                .ok_or_else(|| core_error(setups_indicators::Error::ArithmeticOverflow))?;
            bar.volume = Fixed::from_units(units).map_err(core_error)?;
        }
        Ok(())
    }
}

fn merge_minute(
    buckets: &mut [Bucket],
    at: i64,
    row: Option<&SourceBar>,
    mut emit: impl FnMut(&str, i64, Option<TriangleBar>) -> Result<(), ChartError>,
) -> Result<(), ChartError> {
    for bucket in buckets {
        bucket.push(at, row)?;
        if at + 60 == bucket.end {
            bucket.gap = bucket.bar.is_none();
            bucket.observed = if bucket.gap { 0 } else { bucket.observed + 1 };
            emit(&bucket.tf, bucket.end, bucket.bar.take())?;
            (bucket.open, bucket.end) = bounds(&bucket.tf, bucket.end)?;
        }
    }
    Ok(())
}

pub struct History {
    manifest: Manifest,
    prefix: MinutePrefix,
    engine: TriangleEngine,
    buckets: Vec<Bucket>,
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
    if let Some(history) = compatible.filter(|h| h.manifest.id == input.manifest.id)
    {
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
    let (mut buckets, mut engine, offset) = if let Some(h) = compatible
        .filter(|h| input.extends_minutes(&h.manifest, &h.prefix))
    {
        for (index, (t, size)) in h.figures.iter().enumerate() {
            figures.insert(t.id.clone(), (t.clone(), *size, index + 1));
            bytes += size;
        }
        (h.buckets.clone(), h.engine.clone(), h.manifest.input_count)
    } else {
        let buckets = params.timeframes.iter().map(|tf| Bucket::new(tf, start))
            .collect::<Result<Vec<_>, _>>()?;
        (buckets, TriangleEngine::new(params.clone()).map_err(core_error)?, 0)
    };
    let mut next_order = figures.len();
    let mut full = true;
    let mut processed_minutes = 0;
    for row in input.minutes_from(offset) {
        let at = start + (offset + processed_minutes) as i64 * 60;
        merge_minute(&mut buckets, at, row.as_ref(), |tf, close, bar| {
            for triangle in engine.step(tf, close, bar).map_err(core_error)? {
                if triangle.available_at > close {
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
            Ok(())
        })?;
        processed_minutes += 1;
        if processed_minutes % 512 == 0 {
            tokio::task::yield_now().await;
        }
    }
    if offset + processed_minutes != input.manifest.input_count {
        return Err(ChartError::source());
    }
    let required = params.atr_period as u32;
    let observed = buckets
        .iter()
        .map(|b| b.observed)
        .min()
        .ok_or_else(unavailable)?;
    result.quality = if buckets.iter().any(|b| b.gap) {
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
            buckets,
            engine,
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
        let mut buckets = [
            Bucket::new("2m", 60).unwrap(),
            Bucket::new("1m", 60).unwrap(),
        ];
        let mut closes = vec![];
        for at in (60..=420).step_by(60) {
            let mut minute =
                source::bar(at, at + 60, "4", "1", if at == 300 { "3" } else { "2" }).unwrap();
            minute.volume = Some("1.25".parse().unwrap());
            minute.open_price = Some(if at == 240 { "1.5" } else { "2" }.parse().unwrap());
            merge_minute(
                &mut buckets,
                at,
                (at != 120).then_some(&minute),
                |tf, close, bar| {
                    closes.push((tf.to_owned(), close, bar));
                    Ok(())
                },
            )
            .unwrap();
        }
        let order: Vec<_> = closes
            .iter()
            .map(|(tf, at, _)| (tf.as_str(), *at))
            .collect();
        assert_eq!(
            order,
            [
                ("2m", 120),
                ("1m", 120),
                ("1m", 180),
                ("2m", 240),
                ("1m", 240),
                ("1m", 300),
                ("2m", 360),
                ("1m", 360),
                ("1m", 420),
                ("2m", 480),
                ("1m", 480)
            ]
        );
        assert!(closes[0].2.is_none() && closes[2].2.is_none() && closes[3].2.is_none());
        let bar = closes[6].2.as_ref().unwrap();
        assert_eq!(bar.open_at, 240);
        assert_eq!(bar.open, "1.5".parse::<Fixed>().unwrap());
        assert_eq!(bar.close, "3".parse::<Fixed>().unwrap());
        assert_eq!(bar.volume, "2.5".parse::<Fixed>().unwrap());
        assert_eq!(buckets[0].observed, 2);
    }
}
