//! Thin projections over the common core; never a second indicator formula.
use super::{
    super::{ChartError, ChartState, bounds},
    contract::*,
    source::{Prepared, hex},
};
use setups_indicators::{
    VersionedDivergence, DivergenceParams, GapReason, PivotHighRay, PivotLimits, PivotParams, Ray,
    RayEvent, RsiInput, RsiParams, RsiWilder, ScheduledPivotHighRay,
};
use std::{collections::BTreeMap, sync::Arc};

// One verified full-history projection, independent of the viewport. Dense
// histories exceeding this cache budget still use the bounded request path.
pub struct PivotHistory {
    manifest_id: String,
    params: PivotParameters,
    quality: Readiness,
    events: Vec<RayEvent>,
}

pub struct DivergenceHistory {
    manifest_id: String,
    version: u16,
    params: DivergenceParameters,
    quality: Readiness,
    zones: Vec<setups_indicators::DivergenceZone>,
}

pub(super) fn core_error(error: setups_indicators::Error) -> ChartError {
    match error {
        setups_indicators::Error::ActiveLimit { .. } => limit(),
        setups_indicators::Error::ArithmeticOverflow => ChartError(
            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            "indicator_numeric_limit",
        ),
        _ => ChartError::source(),
    }
}
fn object(ray: Ray, end: Option<i64>, from: i64) -> RayObject {
    RayObject {
        id: hex(ray.id.0),
        anchor_at: ray.anchor_at,
        available_at: ray.available_at,
        price: ray.price,
        ended_at: ray.ended_at,
        end_available_at: end,
        active_at_from: ray.available_at <= from && end.is_none_or(|end| end > from),
    }
}
pub(super) fn empty(instance: Instance, input: &Prepared) -> ResultInstance {
    empty_manifest(instance, &input.manifest.id)
}

pub(super) fn empty_manifest(instance: Instance, id: &str) -> ResultInstance {
    ResultInstance {
        instance,
        outputs: Vec::new(),
        source_manifest_id: Some(id.to_owned()),
        quality: Readiness::Unavailable {
            reason: "missing_bucket",
        },
        values: Vec::new(),
        events: Vec::new(),
        objects: Vec::new(),
        zones: None,
        imbalance_segments: None,
        triangles: None,
    }
}

pub async fn calculate(
    state: &ChartState,
    instance: &Instance,
    scope: &Scope,
    input: &Prepared,
) -> Result<ResultInstance, ChartError> {
    match instance {
        Instance::Triangles { .. } | Instance::Bullish { .. } | Instance::Bearish { .. } => {
            super::triangles::calculate(state, instance, scope, input).await
        }
        Instance::Rsi { params, .. } => rsi(instance.clone(), *params, scope, input).await,
        Instance::Pivot { params, .. } => pivot(state, instance.clone(), *params, scope, input).await,
        Instance::Divergence { params, version, .. } => {
            divergence(state, instance.clone(), *version, *params, scope, input).await
        }
        Instance::Imbalance { params, .. } => {
            super::imbalance::calculate(instance.clone(), params, scope, input).await
        }
    }
}
async fn rsi(
    instance: Instance,
    params: RsiParameters,
    scope: &Scope,
    input: &Prepared,
) -> Result<ResultInstance, ChartError> {
    let mut run = RsiWilder::new(
        input.identity(),
        RsiParams {
            length: params.length,
        },
    )
    .map_err(core_error)?;
    let mut output = empty(instance, input);
    let mut at = input
        .manifest
        .canonical_start
        .expect("prepared first input");
    for (index, row) in input.inputs().enumerate() {
        let end = bounds(&input.manifest.timeframe, at)?.1;
        let step = match row {
            Some(bar) => RsiInput::Close {
                open_at: at,
                close_at: end,
                close: bar.bar.close,
            },
            None => RsiInput::Gap {
                open_at: at,
                close_at: end,
                reason: GapReason::Missing,
            },
        };
        let frame = run.step(step).map_err(core_error)?;
        if at >= scope.from && at < scope.to {
            output.values.push(ValuePoint {
                open_at: at,
                close_at: end,
                available_at: frame.available_at,
                value: frame.value,
                quality: frame.quality.into(),
            });
        }
        at = end;
        if index % 512 == 0 {
            tokio::task::yield_now().await;
        }
    }
    output.quality = run.quality().into();
    Ok(output)
}

async fn divergence(
    state: &ChartState,
    instance: Instance,
    version: u16,
    params: DivergenceParameters,
    scope: &Scope,
    input: &Prepared,
) -> Result<ResultInstance, ChartError> {
    let mut output = empty(instance, input);
    let cached = state
        .indicator_divergence_history
        .lock()
        .await
        .as_ref()
        .filter(|history| {
            history.manifest_id == input.manifest.id && history.params == params && history.version == version
        })
        .cloned();
    if let Some(history) = cached {
        project_zones(&mut output, &history.zones, scope, &history.quality)?;
        return Ok(output);
    }
    let core_params = DivergenceParams {
        length: params.length,
        left_bars: params.left_bars,
        right_bars: params.right_bars,
        max_lag: params.max_lag,
        max_distance: params.max_distance,
        min_multiplicity: params.min_multiplicity,
    };
    let mut run = VersionedDivergence::new(version, input.identity(), core_params).map_err(core_error)?;
    let mut zones = Vec::new();
    let mut quality = Readiness::Warmup {
        observed: 0,
        required: core_params
            .left_bars
            .saturating_add(core_params.right_bars)
            .saturating_add(1)
            .saturating_add(core_params.max_lag),
    };
    let mut at = input.manifest.canonical_start.expect("prepared first input");
    for (index, row) in input.inputs().enumerate() {
        let end = bounds(&input.manifest.timeframe, at)?.1;
        let step = row.map(|bar| (bar.bar.high, bar.low, bar.bar.close));
        let frame = run.step(at, end, step).map_err(core_error)?;
        quality = frame.quality.into();
        if let Some(zone) = frame.ended {
            retain_zone(&mut zones, zone)?;
        }
        if let Some(zone) = frame.active {
            retain_zone(&mut zones, zone)?;
        }
        at = end;
        if index % 512 == 0 {
            tokio::task::yield_now().await;
        }
    }
    let history = Arc::new(DivergenceHistory {
        manifest_id: input.manifest.id.clone(),
        version,
        params,
        quality: quality.clone(),
        zones,
    });
    project_zones(&mut output, &history.zones, scope, &quality)?;
    *state.indicator_divergence_history.lock().await = Some(history);
    Ok(output)
}

fn retain_zone(
    zones: &mut Vec<setups_indicators::DivergenceZone>,
    zone: setups_indicators::DivergenceZone,
) -> Result<(), ChartError> {
    if zones.len() >= MAX_OUTPUT_ITEMS {
        return Err(limit());
    }
    if let Some(existing) = zones.last_mut()
        && existing.start_at == zone.start_at
        && existing.direction == zone.direction
    {
        *existing = zone;
        return Ok(());
    }
    zones.push(zone);
    Ok(())
}

fn project_zones(
    output: &mut ResultInstance,
    zones: &[setups_indicators::DivergenceZone],
    scope: &Scope,
    quality: &Readiness,
) -> Result<(), ChartError> {
    output.quality = quality.clone();
    output.zones = Some(Vec::new());
    for zone in zones {
        let ends_after_from = zone.end_at.is_none_or(|end_at| end_at > scope.from);
        if zone.start_at < scope.to && ends_after_from {
            if output
                .zones
                .as_ref()
                .is_some_and(|zones| zones.len() >= MAX_OUTPUT_ITEMS)
            {
                return Err(limit());
            }
            output
                .zones
                .as_mut()
                .expect("divergence zone output")
                .push(zone.clone());
        }
    }
    Ok(())
}
async fn pivot(
    state: &ChartState,
    instance: Instance,
    params: PivotParameters,
    scope: &Scope,
    input: &Prepared,
) -> Result<ResultInstance, ChartError> {
    let mut output = empty(instance, input);
    // One gap invalidates proof of every still-active ray. No reconstruction
    // across gaps and no convenient restart at the viewport are permitted.
    if input.manifest.missing_buckets > 0 {
        return Ok(output);
    }
    let cached = state.indicator_pivot_history.lock().await.as_ref()
        .filter(|history| history.manifest_id == input.manifest.id && history.params == params).cloned();
    if let Some(history) = cached {
        let mut objects = BTreeMap::new();
        for &event in &history.events {
            project_event(&mut output, &mut objects, scope, event)?;
        }
        finish_pivot(&mut output, objects, history.quality.clone());
        return Ok(output);
    }
    let core_params = PivotParams { left_minutes: params.left_minutes, right_minutes: params.right_minutes };
    let mut run = PivotHighRay::new(input.identity(), core_params, PivotLimits::default()).map_err(core_error)?;
    let mut scheduled = params.confirmation_minutes.map(|minutes| ScheduledPivotHighRay::new(input.identity(), core_params, PivotLimits::default(), minutes)).transpose().map_err(core_error)?;
    let mut objects = BTreeMap::new();
    let mut history = Some(Vec::new());
    for (index, row) in input.inputs().enumerate() {
        let bar = row.expect("verified contiguous pivot input").bar;
        let frame = match &mut scheduled { Some(run) => run.step(bar), None => run.step(bar) }.map_err(core_error)?;
        for event in frame.events {
            if let Some(events) = &mut history {
                if events.len() < MAX_OUTPUT_ITEMS { events.push(event); } else { history = None; }
            }
            project_event(&mut output, &mut objects, scope, event)?;
        }
        if index % 512 == 0 {
            tokio::task::yield_now().await;
        }
    }
    let quality: Readiness = scheduled.as_ref().map_or_else(|| run.quality(), |run| run.quality()).into();
    if let Some(events) = history {
        *state.indicator_pivot_history.lock().await = Some(Arc::new(PivotHistory { manifest_id: input.manifest.id.clone(), params, quality: quality.clone(), events }));
    }
    finish_pivot(&mut output, objects, quality);
    Ok(output)
}

fn project_event(output: &mut ResultInstance, objects: &mut BTreeMap<setups_indicators::RayId, RayObject>, scope: &Scope, event: RayEvent) -> Result<(), ChartError> {
            let (kind, ray, end) = match event {
                RayEvent::Confirmed(ray) => ("confirmed", ray, None),
                RayEvent::Ended { ray, available_at } => ("ended", ray, Some(available_at)),
            };
            // Objects are selected geometrically at the requested knowledge
            // horizon, not by whether confirmation/end fall in the viewport.
            // The core only sees closed inputs through asOf, so every retained
            // confirmation and end is already causally admitted.
            if ray.anchor_at < scope.to {
                if ray.ended_at.is_none_or(|at| at > scope.from) {
                    objects.insert(ray.id, object(ray, end, scope.from));
                } else {
                    objects.remove(&ray.id);
                }
            }
            // Events remain changes on the availability timeline [from,to).
            let available_at = end.unwrap_or(ray.available_at);
            if available_at >= scope.from && available_at < scope.to {
                output.events.push(Event {
                    kind,
                    object_id: hex(ray.id.0),
                    anchor_at: ray.anchor_at,
                    available_at,
                });
            }
        if objects.len() + output.events.len() > MAX_OUTPUT_ITEMS {
            return Err(limit());
        }
    Ok(())
}

fn finish_pivot(output: &mut ResultInstance, objects: BTreeMap<setups_indicators::RayId, RayObject>, quality: Readiness) {
    output.objects = objects.into_values().collect();
    output
        .objects
        .sort_by(|a, b| (a.anchor_at, &a.id).cmp(&(b.anchor_at, &b.id)));
    output.quality = quality;
}
