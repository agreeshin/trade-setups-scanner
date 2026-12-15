use super::*;
use setups_analytics::OhlcCandle;
use setups_detector::triangles::TriangleDetector;
use setups_domain::{
    RecommendationDirection,
    triangles::{TRIANGLES_IDENTITY, TrianglesParams},
};
use setups_indicators::{Fixed, TriangleBar, TriangleTouch};

/// One resolved instrument and one fixed candidate. The same guarded prefix is
/// read twice, never copied: only the outcome window gets an analytics projection.
pub fn evaluate_triangle_candidate(
    spec: &StudyRequest,
    canonical_start: i64,
    cutoff: i64,
    retained_bytes: usize,
    minutes: impl Iterator<Item = (i64, Option<ExactOhlcv>)> + Clone,
    limits: &StudyLimits,
    cancel: &CancelToken,
) -> Result<Option<CandidateEvaluation>, StudyError> {
    if cancel.is_cancelled() {
        return Ok(None);
    }
    if spec.algorithm_id != TRIANGLES_IDENTITY.algorithm_id
        || spec.algorithm_version != TRIANGLES_IDENTITY.version
        || spec.instruments.len() != 1
        || !spec.algorithm_search.is_empty()
        || !spec.analytics_search.is_empty()
    {
        return Err(invalid(
            "expected one fixed triangles@1 candidate and instrument",
        ));
    }
    validation::validate_study_coordinates(spec, false)?;
    let bounds = validation::input_bounds_with_warmup(spec, 0)?;
    if canonical_start < 0
        || canonical_start % 60 != 0
        || cutoff % 60 != 0
        || canonical_start >= cutoff
        || cutoff < bounds.detector_to_unix
    {
        return Err(StudyError::InvalidInput(
            "invalid triangle prefix bounds".into(),
        ));
    }
    limit("snapshot_bytes", retained_bytes, limits.max_snapshot_bytes)?;
    let params: TrianglesParams = serde_json::from_value(
        serde_json::to_value(&spec.algorithm_params).map_err(|e| invalid(e.to_string()))?,
    )
    .map_err(|e| invalid(e.to_string()))?;
    let passes = std::sync::atomic::AtomicUsize::new(0);
    let control = Control {
        cancel,
        deadline: Instant::now() + std::time::Duration::from_secs(spec.max_seconds),
        detector_passes: &passes,
    };
    let p = &params.indicator;
    // Allow deque growth and simultaneous tracking/update copies per frame.
    let detector_bytes = p.timeframes.len()
        * (4096
            + 2 * (p.max_bars + p.max_pole_bars) * size_of::<TriangleBar>()
            + (2 * p.max_bars + 4 * 512) * size_of::<TriangleTouch>());
    limit(
        "candidate_working_bytes",
        detector_bytes,
        limits.max_working_bytes,
    )?;
    let end = cutoff.min(bounds.candles_to_unix);
    let mut candles = Vec::new();
    let mut next = canonical_start;
    for (at, row) in minutes.clone().take_while(|(at, _)| *at < end) {
        if control.stopped() {
            return Ok(None);
        }
        if at != next {
            return Err(StudyError::InvalidInput(
                "noncontiguous exact minutes".into(),
            ));
        }
        next += 60;
        if at < bounds.candles_from_unix {
            continue;
        }
        if let Some(row) = row {
            if candles.len() == candles.capacity() {
                let more = candles.len().max(16).min(((end - at) / 60) as usize);
                limit(
                    "candidate_working_bytes",
                    detector_bytes + (candles.len() + more) * size_of::<OhlcCandle>(),
                    limits.max_working_bytes,
                )?;
                candles.try_reserve_exact(more).map_err(|_| {
                    StudyError::Execution("triangle outcome allocation failed".into())
                })?;
            }
            // Match the existing decimal-string -> f64 analytics boundary only.
            let price = |v: Fixed| v.to_string().parse::<f64>().expect("fixed decimal");
            candles.push(OhlcCandle {
                open_time_unix: at,
                open: price(row.open),
                high: price(row.high),
                low: price(row.low),
                close: price(row.close),
            });
        }
    }
    if next < end {
        return Err(StudyError::InvalidInput("incomplete exact minutes".into()));
    }
    let working = detector_bytes + candles.capacity() * size_of::<OhlcCandle>();
    let input = StudyInput {
        instruments: vec![InstrumentInput {
            instrument: spec.instruments[0].clone(),
            detector_bars: vec![],
            candles,
        }],
        snapshot_hash: String::new(),
        captured_at: String::new(),
    };
    let candidate = StudyCandidate {
        params: spec.algorithm_params.clone(),
        analytics: spec.analytics_params.clone(),
    };
    let mut results = evaluate_event_group(
        spec,
        &input,
        &[&candidate],
        limits,
        &control,
        None,
        working,
        |_, summary, emit| {
            let mut detector = TriangleDetector::new(params.clone(), canonical_start)
                .map_err(|e| StudyError::Detector(e.to_string()))?;
            for (at, row) in minutes
                .clone()
                .take_while(|(at, _)| *at < bounds.detector_to_unix)
            {
                if control.stopped() {
                    return Ok(false);
                }
                let signals = detector
                    .step(at, row.map(Into::into))
                    .map_err(|e| StudyError::Detector(e.to_string()))?;
                if at < bounds.candles_from_unix {
                    summary.warmup_minutes += 1;
                    continue;
                }
                if row.is_some() {
                    summary.evaluated_minutes += 1;
                }
                for signal in signals {
                    if matches!(
                        (spec.direction, signal.direction),
                        (TradeDirection::Long, RecommendationDirection::Long)
                            | (TradeDirection::Short, RecommendationDirection::Short)
                    ) {
                        emit(DetectorEvent {
                            open_time_unix: signal.open_time_unix,
                            close_time_unix: signal.close_time_unix,
                            close_price: signal.close_price.to_string(),
                        })?;
                    }
                }
            }
            Ok(!control.stopped())
        },
        #[cfg(test)]
        None,
    )?;
    Ok(results.pop().flatten())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn triangle_candidate_simultaneous_events_use_common_clustering_and_shift() {
        let mut spec: StudyRequest = serde_json::from_value(json!({
            "algorithmId":"triangles","algorithmVersion":"1","algorithmParams":{},
            "analyticsParams":AnalyticsParams::default(),"fromUnix":720,"toUnix":780,
            "instruments":[{"exchange":"test","category":"linear","symbol":"ABC"}],
            "direction":"long","horizonMinutes":1,"tpLevels":[5],"slLevels":[5],
            "minClosedPerCell":1,"minSetupsPerDay":0,"seed":1
        }))
        .unwrap();
        spec.analytics_params.time_shift_minutes = 1;
        spec.analytics_params.price_change_pct = Some(2.);
        let input = StudyInput {
            instruments: vec![InstrumentInput {
                instrument: spec.instruments[0].clone(),
                detector_bars: vec![],
                candles: vec![
                    OhlcCandle {
                        open_time_unix: 720,
                        open: 110.,
                        high: 110.,
                        low: 110.,
                        close: 110.,
                    },
                    OhlcCandle {
                        open_time_unix: 780,
                        open: 110.,
                        high: 120.,
                        low: 110.,
                        close: 110.,
                    },
                ],
            }],
            snapshot_hash: String::new(),
            captured_at: String::new(),
        };
        let token = CancelToken::new();
        let passes = std::sync::atomic::AtomicUsize::new(0);
        let control = Control {
            cancel: &token,
            deadline: Instant::now() + std::time::Duration::from_secs(5),
            detector_passes: &passes,
        };
        for clustered in [false, true] {
            spec.analytics_params.cluster_enabled = clustered;
            let candidate = StudyCandidate {
                params: spec.algorithm_params.clone(),
                analytics: spec.analytics_params.clone(),
            };
            let result = evaluate_event_group(
                &spec,
                &input,
                &[&candidate],
                &StudyLimits::default(),
                &control,
                None,
                0,
                |_, _, emit| {
                    // Distinct prices make the stable first-on-tie choice observable.
                    for price in ["120", "110"] {
                        emit(DetectorEvent {
                            open_time_unix: 660,
                            close_time_unix: 720,
                            close_price: price.into(),
                        })?;
                    }
                    Ok(true)
                },
                None,
            )
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
            assert_eq!(result.summary.setup_count, 2);
            assert_eq!(
                result.matrix[0].price_change_filtered_count,
                usize::from(!clustered)
            );
            assert_eq!(result.matrix[0].tp_count, 1);
            assert_eq!(result.summary.score, Some(1.));
        }
    }
}
