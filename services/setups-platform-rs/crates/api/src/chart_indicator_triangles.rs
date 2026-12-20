//! One chronological merge over the shared, snapshot-validated minute chunks.
use super::{
    super::{ChartError, ChartState},
    compute::{core_error, empty},
    contract::*,
    source::{MinutePrefix, Prepared, SourceBar},
};
use setups_indicators::{GeometryStream, TriangleMinute, TriangleStream};
#[cfg(test)]
use setups_indicators::TriangleParams;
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

#[derive(Clone)]
enum Stream {
    Legacy(TriangleStream),
    Bull(GeometryStream<true>),
    Bear(GeometryStream<false>),
}

impl Stream {
    fn step(&mut self, at: i64, row: Option<TriangleMinute>) -> Result<Vec<ChartTriangle>, setups_indicators::Error> {
        let scored = match self {
            Self::Legacy(s) => return Ok(s.step(at, row)?.into_iter()
                .map(|figure| ChartTriangle { figure, quality: None }).collect()),
            Self::Bull(s) => s.step(at, row)?,
            Self::Bear(s) => s.step(at, row)?,
        };
        Ok(scored.into_iter().map(|(figure, q)| ChartTriangle { figure, quality: Some(q) }).collect())
    }

    fn readiness(&self) -> (u32, bool) {
        match self {
            Self::Legacy(s) => (s.observed(), s.has_gap()),
            Self::Bull(s) => (s.observed(), s.has_gap()),
            Self::Bear(s) => (s.observed(), s.has_gap()),
        }
    }
}

#[cfg_attr(test, derive(Clone))]
pub struct History {
    manifest: Manifest,
    prefix: Arc<MinutePrefix>,
    stream: Stream,
    instance: Instance,
    quality: Readiness,
    figures: Vec<(Arc<ChartTriangle>, usize)>,
    bytes: usize,
    #[cfg(test)]
    pub(super) processed_minutes: usize,
}

#[derive(Default)]
pub struct Cache {
    revision: u64,
    pub(super) entries: std::collections::VecDeque<Arc<History>>,
    #[cfg(test)]
    pub(super) steps: usize,
}

impl Cache {
    #[cfg(test)]
    pub(super) fn check_joint_limits(&self) {
        let a = self.entries[0].as_ref();
        let b = self.entries[1].as_ref();
        assert!(Arc::ptr_eq(&a.prefix, &b.prefix));
        for by_bytes in [false, true] {
            let mut cache = Cache::default();
            let mut full = a.clone();
            if by_bytes { full.bytes = MAX_RESPONSE_BYTES; }
            else { full.figures.resize(MAX_OUTPUT_ITEMS, a.figures[0].clone()); }
            cache.publish(0, full);
            cache.publish(0, b.clone());
            assert_eq!(cache.entries.len(), 1);
            assert_eq!(cache.entries[0].instance, a.instance);
            cache.publish(1, b.clone());
            assert_eq!(cache.entries.len(), 1);
            assert_eq!(cache.entries[0].instance, b.instance);
        }
        let mut cache = Cache::default();
        for n in 1..=10 {
            let mut h = a.clone();
            h.instance = serde_json::from_value(serde_json::json!({"definitionId":"triangles",
                "version":1,"instanceId":"legacy","params":{"atrPeriod":n}})).unwrap();
            cache.publish(cache.revision, h);
            assert_eq!(cache.entries.len(), n.min(8));
        }
    }

    fn publish(&mut self, revision: u64, history: History) {
        // A publication can evict another key. Fence the entire eviction decision.
        if self.revision != revision { return; }
        self.revision += 1;
        self.entries.retain(|h| !h.instance.compatible(&history.instance));
        let mut bytes = history.bytes + self.entries.iter().map(|h| h.bytes).sum::<usize>();
        let mut items = history.figures.len() + self.entries.iter().map(|h| h.figures.len()).sum::<usize>();
        while self.entries.len() >= 8 || bytes > MAX_RESPONSE_BYTES || items > MAX_OUTPUT_ITEMS {
            let Some(old) = self.entries.pop_front() else { return };
            bytes -= old.bytes;
            items -= old.figures.len();
        }
        self.entries.push_back(Arc::new(history));
    }
}

fn visible(item: &ChartTriangle, scope: &Scope) -> bool {
    let t = &item.figure;
    t.available_at <= scope.as_of && t.start_at < scope.to && t.end_at > scope.from
}

pub async fn calculate(
    state: &ChartState,
    instance: &Instance,
    scope: &Scope,
    input: &Prepared,
) -> Result<ResultInstance, ChartError> {
    let mut result = empty(instance.clone(), input);
    let (revision, cached, shared_prefix) = {
        let cache = state.indicator_triangles.lock().await;
        (cache.revision, cache.entries.iter().find(|h| h.instance.compatible(instance)).cloned(),
            cache.entries.iter().find(|h| h.manifest.id == input.manifest.id).map(|h| h.prefix.clone()))
    };
    let compatible = cached.as_ref();
    let params = match instance {
        Instance::Triangles { params, .. } => params,
        Instance::Bullish { params, .. } => params.params(),
        Instance::Bearish { params, .. } => params.params(),
        _ => unreachable!(),
    };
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
                figures.insert(t.figure.id.clone(), (t.clone(), *size, index + 1));
                bytes += size;
            }
            (h.stream.clone(), h.manifest.input_count)
        } else {
            (
                match instance {
                    Instance::Bullish { params: DirectionalParams::V2(p), .. } => p.stream(start).map(Stream::Bull),
                    Instance::Bearish { params: DirectionalParams::V2(p), .. } => p.stream(start).map(Stream::Bear),
                    Instance::Bullish { params: DirectionalParams::V1(p), .. } => p.stream(start).map(Stream::Legacy),
                    Instance::Bearish { params: DirectionalParams::V1(p), .. } => p.stream(start).map(Stream::Legacy),
                    _ => TriangleStream::new(params.clone(), start).map(Stream::Legacy),
                }.map_err(core_error)?,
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
            if triangle.figure.available_at > at + 60 {
                return Err(ChartError::source());
            }
            if !full && !visible(&triangle, scope) {
                continue;
            }
            let size = serde_json::to_vec(&triangle)
                .map_err(|_| ChartError::source())?
                .len();
            let order = match figures.remove(&triangle.figure.id) {
                Some((_, old, order)) => {
                    bytes -= old;
                    order
                }
                None => {
                    next_order += 1;
                    next_order
                }
            };
            figures.insert(triangle.figure.id.clone(), (Arc::new(triangle), size, order));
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
    #[cfg(test)]
    { state.indicator_triangles.lock().await.steps += processed_minutes; }
    let required = params.atr_period as u32;
    let (observed, gap) = stream.readiness();
    result.quality = if gap {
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
        let history = History {
            manifest: input.manifest.clone(),
            prefix: shared_prefix.unwrap_or_else(|| Arc::new(input.minute_prefix())),
            stream,
            #[cfg(test)]
            processed_minutes,
            instance: instance.clone(),
            quality: result.quality.clone(),
            figures,
            bytes,
        };
        state.indicator_triangles.lock().await.publish(revision, history);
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
