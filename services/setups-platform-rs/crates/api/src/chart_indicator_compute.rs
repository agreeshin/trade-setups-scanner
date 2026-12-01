//! Thin projections over the common core; never a second indicator formula.
use super::{
    super::{ChartError, bounds},
    contract::*,
    source::{Prepared, hex},
};
use setups_indicators::{
    GapReason, PivotHighRay, PivotLimits, PivotParams, Ray, RayEvent, RsiInput, RsiParams,
    RsiWilder,
};
use std::collections::BTreeMap;

fn core_error(error: setups_indicators::Error) -> ChartError {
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
fn empty(instance: Instance, input: &Prepared) -> ResultInstance {
    ResultInstance {
        instance,
        outputs: Vec::new(),
        source_manifest_id: Some(input.manifest.id.clone()),
        quality: Readiness::Unavailable {
            reason: "missing_bucket",
        },
        values: Vec::new(),
        events: Vec::new(),
        objects: Vec::new(),
    }
}

pub async fn calculate(
    instance: &Instance,
    scope: &Scope,
    input: &Prepared,
) -> Result<ResultInstance, ChartError> {
    match instance {
        Instance::Rsi { params, .. } => rsi(instance.clone(), *params, scope, input).await,
        Instance::Pivot { params, .. } => pivot(instance.clone(), *params, scope, input).await,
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
    for (index, row) in input.inputs.iter().enumerate() {
        let end = bounds(&input.manifest.timeframe, at)?.1;
        let step = match row {
            Some(bar) => RsiInput::Close {
                open_at: at,
                close_at: end,
                close: bar.close,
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
async fn pivot(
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
    let mut run = PivotHighRay::new(
        input.identity(),
        PivotParams {
            left_minutes: params.left_minutes,
            right_minutes: params.right_minutes,
        },
        PivotLimits::default(),
    )
    .map_err(core_error)?;
    let mut objects = BTreeMap::new();
    for (index, row) in input.inputs.iter().enumerate() {
        let bar = row.expect("verified contiguous pivot input");
        let frame = run.step(bar).map_err(core_error)?;
        for event in frame.events {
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
            if frame.available_at >= scope.from && frame.available_at < scope.to {
                output.events.push(Event {
                    kind,
                    object_id: hex(ray.id.0),
                    anchor_at: ray.anchor_at,
                    available_at: frame.available_at,
                });
            }
        }
        if objects.len() + output.events.len() > MAX_OUTPUT_ITEMS {
            return Err(limit());
        }
        if index % 512 == 0 {
            tokio::task::yield_now().await;
        }
    }
    output.objects = objects.into_values().collect();
    output
        .objects
        .sort_by(|a, b| (a.anchor_at, &a.id).cmp(&(b.anchor_at, &b.id)));
    output.quality = run.quality().into();
    Ok(output)
}
