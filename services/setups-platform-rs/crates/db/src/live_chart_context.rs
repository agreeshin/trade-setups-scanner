//! Frozen presentation for newly emitted 1m price/volume setups only. No I/O,
//! settings, indicator facts, retained cache or historical-row rewrite.
use serde_json::{Value, json};
use setups_domain::SpikeSetup;

const OFFSET_SECONDS: i64 = 200 * 60;
const MAX_UNIX: i64 = 4_102_444_800;
const MAX_DETAILS_BYTES: usize = 16 * 1024;
const MAX_DETAIL_STRING_BYTES: usize = 4096;

#[derive(Debug)]
pub(crate) enum ChartContextError {
    InvalidSignal,
    DetailsTooLarge,
    Json(serde_json::Error),
}

impl std::fmt::Display for ChartContextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidSignal => "invalid_live_chart_context_signal",
            Self::DetailsTooLarge => "live_chart_context_details_too_large",
            Self::Json(_) => "live_chart_context_serialization_failed",
        })
    }
}

impl std::error::Error for ChartContextError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Json(error) => Some(error),
            _ => None,
        }
    }
}

/// Callers map this internal validation error to the existing non-transient
/// DbError::Json boundary; no public database-error variant or retry policy changes.
pub(crate) fn details(setup: &SpikeSetup) -> Result<Value, ChartContextError> {
    let signal = setup.close_time_unix;
    let invalid = || ChartContextError::InvalidSignal;
    let from = signal.checked_sub(OFFSET_SECONDS).ok_or_else(invalid)?;
    let to = signal.checked_add(OFFSET_SECONDS).ok_or_else(invalid)?;
    if setup.open_time_unix % 60 != 0
        || setup.open_time_unix.checked_add(60) != Some(signal)
        || signal % 60 != 0
        || from < 0
        || from > signal
        || signal >= to
        || to > MAX_UNIX
    {
        return Err(invalid());
    }
    if setup.details.as_ref().is_some_and(|details| {
        [
            &details.growth_pct,
            &details.volume_long_ratio,
            &details.volume_short_ratio,
        ]
        .into_iter()
        .flatten()
        .any(|value| value.len() > MAX_DETAIL_STRING_BYTES)
    }) {
        return Err(ChartContextError::DetailsTooLarge);
    }
    // SetupDetails has three bounded strings plus scalar fields. Even JSON
    // escaping is bounded (<80 KiB transient); only <=16 KiB may leave this call.
    let mut details = match &setup.details {
        Some(details) => serde_json::to_value(details).map_err(ChartContextError::Json)?,
        None => json!({}),
    };
    details["chartContext"] =
        json!({"version":1,"view":{"timeframe":"1m","from":from,"to":to},"causes":[]});
    if serde_json::to_vec(&details)
        .map_err(ChartContextError::Json)?
        .len()
        > MAX_DETAILS_BYTES
    {
        return Err(ChartContextError::DetailsTooLarge);
    }
    Ok(details)
}

#[cfg(test)]
mod tests {
    use super::*;
    use setups_domain::{AlgorithmParams, SetupDetails, SpikeDropParams, SpikeParams};

    fn setup(signal: i64) -> SpikeSetup {
        let params = AlgorithmParams::Spike(SpikeParams::default());
        SpikeSetup {
            algorithm_id: params.algorithm_id().into(),
            algorithm_version: params.algorithm_version().into(),
            open_time_unix: signal.saturating_sub(60),
            close_time_unix: signal,
            close_price: "1".into(),
            params,
            details: None,
        }
    }

    #[test]
    fn exact_frozen_window_and_all_detector_fields_are_preserved_for_both_algorithms() {
        for params in [
            AlgorithmParams::Spike(SpikeParams::default()),
            AlgorithmParams::SpikeDrop(SpikeDropParams::default()),
        ] {
            let mut raw = setup(60_000);
            raw.algorithm_id = params.algorithm_id().into();
            raw.algorithm_version = params.algorithm_version().into();
            raw.params = params;
            raw.details = Some(SetupDetails {
                growth_pct: Some("12.3400".into()),
                volume_long_ratio: Some("9007199254740993.00000001".into()),
                volume_short_ratio: None,
                over_long: true,
                over_short: false,
                missing_minutes: 3,
            });
            let before = raw.clone();
            let mut expected = json!(raw.details);
            expected["chartContext"] = json!({"version":1,"view":{"timeframe":"1m","from":48_000,"to":72_000},"causes":[]});
            assert_eq!(details(&raw).unwrap(), expected);
            assert_eq!(raw, before);
        }
        assert_eq!(
            details(&setup(60_000)).unwrap(),
            json!({"chartContext":{"version":1,"view":{"timeframe":"1m","from":48_000,"to":72_000},"causes":[]}})
        );
    }

    #[test]
    fn exact_edges_are_accepted_but_overflow_and_malformed_minutes_are_never_clamped() {
        assert_eq!(
            details(&setup(12_000)).unwrap()["chartContext"]["view"]["from"],
            0
        );
        assert_eq!(
            details(&setup(MAX_UNIX - 12_000)).unwrap()["chartContext"]["view"]["to"],
            MAX_UNIX
        );
        for signal in [
            0,
            60,
            11_940,
            12_001,
            MAX_UNIX - 11_940,
            MAX_UNIX,
            i64::MIN,
            i64::MAX,
        ] {
            assert!(
                matches!(
                    details(&setup(signal)),
                    Err(ChartContextError::InvalidSignal)
                ),
                "{signal}"
            );
        }
        let mut malformed = setup(60_000);
        malformed.open_time_unix -= 60;
        assert!(matches!(
            details(&malformed),
            Err(ChartContextError::InvalidSignal)
        ));
    }

    #[test]
    fn oversized_detector_strings_and_escaped_output_fail_without_truncation() {
        for value in ["1".repeat(4097), "\u{1}".repeat(4096)] {
            let mut raw = setup(60_000);
            raw.details = Some(SetupDetails {
                growth_pct: Some(value.clone()),
                volume_long_ratio: None,
                volume_short_ratio: None,
                over_long: false,
                over_short: false,
                missing_minutes: 0,
            });
            assert!(matches!(
                details(&raw),
                Err(ChartContextError::DetailsTooLarge)
            ));
            assert_eq!(raw.details.unwrap().growth_pct, Some(value));
        }
    }
}
