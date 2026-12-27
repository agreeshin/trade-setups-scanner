//! Single registry of Telegram chart settings and the indicators each setup
//! algorithm actually uses. Pure data: no I/O, rendering or strategy side
//! effects. A new algorithm must add one descriptor here; tests enforce that
//! every registered algorithm has one, so a future algorithm cannot silently
//! ship without chart settings.
use serde::{Deserialize, Serialize};

pub const TELEGRAM_ALGORITHMS: [&str; 5] = [
    "price_volume_spike",
    "price_drop_volume_spike",
    "resistance_short",
    "triangles_bullish",
    "triangles_bearish",
];

pub const CHART_TIMEFRAMES: [&str; 12] = [
    "1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
];

pub const MIN_CANDLES: u32 = 60;
pub const MAX_CANDLES: u32 = 1000;
pub const DEFAULT_CANDLES: u32 = 260;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndicatorDescriptor {
    pub id: &'static str,
    pub label: &'static str,
    /// True only when the indicator has a well-defined timeframe for a setup.
    /// The extremum (pivot-high-ray) deliberately has none and is blocked in
    /// the "timeframe source" selector.
    pub can_source_timeframe: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlgorithmChartDescriptor {
    pub algorithm_id: &'static str,
    pub indicators: &'static [IndicatorDescriptor],
}

const RESISTANCE_INDICATORS: [IndicatorDescriptor; 3] = [
    IndicatorDescriptor {
        id: "pivot-high-ray",
        label: "Экстремум",
        can_source_timeframe: false,
    },
    IndicatorDescriptor {
        id: "imbalance",
        label: "Имбалансы",
        can_source_timeframe: true,
    },
    IndicatorDescriptor {
        id: "rsi-divergence",
        label: "Дивергенции RSI",
        can_source_timeframe: true,
    },
];

const BULLISH_INDICATORS: [IndicatorDescriptor; 1] = [IndicatorDescriptor {
    id: "triangles_bullish",
    label: "Бычьи треугольники",
    can_source_timeframe: true,
}];

const BEARISH_INDICATORS: [IndicatorDescriptor; 1] = [IndicatorDescriptor {
    id: "triangles_bearish",
    label: "Медвежьи треугольники",
    can_source_timeframe: true,
}];

const ALGORITHM_CHARTS: [AlgorithmChartDescriptor; 5] = [
    AlgorithmChartDescriptor {
        algorithm_id: "price_volume_spike",
        indicators: &[],
    },
    AlgorithmChartDescriptor {
        algorithm_id: "price_drop_volume_spike",
        indicators: &[],
    },
    AlgorithmChartDescriptor {
        algorithm_id: "resistance_short",
        indicators: &RESISTANCE_INDICATORS,
    },
    AlgorithmChartDescriptor {
        algorithm_id: "triangles_bullish",
        indicators: &BULLISH_INDICATORS,
    },
    AlgorithmChartDescriptor {
        algorithm_id: "triangles_bearish",
        indicators: &BEARISH_INDICATORS,
    },
];

pub fn algorithm_chart(algorithm_id: &str) -> Option<&'static AlgorithmChartDescriptor> {
    ALGORITHM_CHARTS
        .iter()
        .find(|chart| chart.algorithm_id == algorithm_id)
}

pub fn indicator_descriptor(
    algorithm_id: &str,
    indicator_id: &str,
) -> Option<&'static IndicatorDescriptor> {
    algorithm_chart(algorithm_id)?
        .indicators
        .iter()
        .find(|indicator| indicator.id == indicator_id)
}

pub fn default_visible_indicators(algorithm_id: &str) -> Vec<&'static str> {
    algorithm_chart(algorithm_id)
        .map(|chart| chart.indicators.iter().map(|indicator| indicator.id).collect())
        .unwrap_or_default()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeframeMode {
    Fixed,
    Indicator,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMode {
    Wait,
    Edit,
}

/// Frozen per-algorithm Telegram image settings. `visible_indicators = None`
/// means "all indicators of this algorithm" (the default); an empty vector is
/// an explicit "none". This keeps old rows and new UI unambiguous.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct TelegramImageSettings {
    pub expectancy: bool,
    pub candles: bool,
    pub timeframe_mode: TimeframeMode,
    pub timeframe: String,
    pub timeframe_source: Option<String>,
    pub visible_indicators: Option<Vec<String>>,
    pub candle_count: u32,
    pub delivery_mode: DeliveryMode,
}

impl Default for TelegramImageSettings {
    fn default() -> Self {
        Self {
            expectancy: true,
            candles: false,
            timeframe_mode: TimeframeMode::Fixed,
            timeframe: "1m".into(),
            timeframe_source: None,
            visible_indicators: None,
            candle_count: DEFAULT_CANDLES,
            delivery_mode: DeliveryMode::Wait,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageSettingsError {
    UnknownAlgorithm,
    InvalidTimeframe,
    InvalidTimeframeMode,
    InvalidTimeframeSource,
    BlockedTimeframeSource,
    InvalidIndicator,
    InvalidCandleCount,
    InvalidDeliveryMode,
}

impl std::fmt::Display for ImageSettingsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::UnknownAlgorithm => "unknown_algorithm",
            Self::InvalidTimeframe => "invalid_timeframe",
            Self::InvalidTimeframeMode => "invalid_timeframe_mode",
            Self::InvalidTimeframeSource => "invalid_timeframe_source",
            Self::BlockedTimeframeSource => "blocked_timeframe_source",
            Self::InvalidIndicator => "invalid_indicator",
            Self::InvalidCandleCount => "invalid_candle_count",
            Self::InvalidDeliveryMode => "invalid_delivery_mode",
        })
    }
}

pub fn validate_image_settings(
    algorithm_id: &str,
    settings: &TelegramImageSettings,
) -> Result<(), ImageSettingsError> {
    let chart = algorithm_chart(algorithm_id).ok_or(ImageSettingsError::UnknownAlgorithm)?;
    if !CHART_TIMEFRAMES.contains(&settings.timeframe.as_str()) {
        return Err(ImageSettingsError::InvalidTimeframe);
    }
    if !(MIN_CANDLES..=MAX_CANDLES).contains(&settings.candle_count) {
        return Err(ImageSettingsError::InvalidCandleCount);
    }
    match settings.timeframe_mode {
        TimeframeMode::Fixed => {
            if settings.timeframe_source.is_some() {
                return Err(ImageSettingsError::InvalidTimeframeSource);
            }
        }
        TimeframeMode::Indicator => {
            let source = settings
                .timeframe_source
                .as_deref()
                .ok_or(ImageSettingsError::InvalidTimeframeSource)?;
            let descriptor = chart
                .indicators
                .iter()
                .find(|indicator| indicator.id == source)
                .ok_or(ImageSettingsError::InvalidTimeframeSource)?;
            if !descriptor.can_source_timeframe {
                return Err(ImageSettingsError::BlockedTimeframeSource);
            }
        }
    }
    if let Some(visible) = &settings.visible_indicators {
        let mut seen = std::collections::HashSet::new();
        for indicator in visible {
            if !seen.insert(indicator.as_str())
                || !chart.indicators.iter().any(|item| item.id == indicator)
            {
                return Err(ImageSettingsError::InvalidIndicator);
            }
        }
    }
    Ok(())
}

pub fn visible_indicators(
    algorithm_id: &str,
    settings: &TelegramImageSettings,
) -> Vec<&'static str> {
    match &settings.visible_indicators {
        Some(visible) => visible
            .iter()
            .filter_map(|id| indicator_descriptor(algorithm_id, id))
            .map(|indicator| indicator.id)
            .collect(),
        None => default_visible_indicators(algorithm_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_registered_algorithm_has_a_descriptor_and_known_indicators() {
        for algorithm in TELEGRAM_ALGORITHMS {
            let chart = algorithm_chart(algorithm).expect("descriptor");
            assert_eq!(chart.algorithm_id, algorithm);
            for indicator in chart.indicators {
                assert_eq!(indicator_descriptor(algorithm, indicator.id), Some(indicator));
            }
        }
        assert!(algorithm_chart("unknown").is_none());
    }

    #[test]
    fn resistance_extremum_is_blocked_as_timeframe_source_but_zones_are_allowed() {
        assert!(!indicator_descriptor("resistance_short", "pivot-high-ray")
            .unwrap()
            .can_source_timeframe);
        assert!(indicator_descriptor("resistance_short", "imbalance")
            .unwrap()
            .can_source_timeframe);
        assert!(indicator_descriptor("resistance_short", "rsi-divergence")
            .unwrap()
            .can_source_timeframe);
    }

    #[test]
    fn defaults_are_expectancy_only_and_valid_for_every_algorithm() {
        for algorithm in TELEGRAM_ALGORITHMS {
            let settings = TelegramImageSettings::default();
            validate_image_settings(algorithm, &settings).expect("default valid");
            assert!(settings.expectancy);
            assert!(!settings.candles);
            assert_eq!(settings.timeframe_mode, TimeframeMode::Fixed);
            assert_eq!(settings.candle_count, DEFAULT_CANDLES);
        }
    }

    #[test]
    fn indicator_source_validation_is_fail_closed() {
        let mut settings = TelegramImageSettings {
            timeframe_mode: TimeframeMode::Indicator,
            timeframe_source: Some("imbalance".into()),
            ..TelegramImageSettings::default()
        };
        validate_image_settings("resistance_short", &settings).expect("imbalance is a source");
        settings.timeframe_source = Some("pivot-high-ray".into());
        assert_eq!(
            validate_image_settings("resistance_short", &settings),
            Err(ImageSettingsError::BlockedTimeframeSource)
        );
        settings.timeframe_source = Some("triangles_bullish".into());
        assert_eq!(
            validate_image_settings("resistance_short", &settings),
            Err(ImageSettingsError::InvalidTimeframeSource)
        );
        settings.timeframe_source = None;
        assert_eq!(
            validate_image_settings("resistance_short", &settings),
            Err(ImageSettingsError::InvalidTimeframeSource)
        );
        settings.timeframe_mode = TimeframeMode::Fixed;
        settings.timeframe_source = Some("imbalance".into());
        assert_eq!(
            validate_image_settings("resistance_short", &settings),
            Err(ImageSettingsError::InvalidTimeframeSource)
        );
    }

    #[test]
    fn visible_indicators_default_to_all_and_explicit_empty_means_none() {
        assert_eq!(
            visible_indicators("resistance_short", &TelegramImageSettings::default()),
            vec!["pivot-high-ray", "imbalance", "rsi-divergence"]
        );
        let settings = TelegramImageSettings {
            visible_indicators: Some(vec![]),
            ..TelegramImageSettings::default()
        };
        assert!(visible_indicators("resistance_short", &settings).is_empty());
        let mut bad = settings.clone();
        bad.visible_indicators = Some(vec!["triangles_bullish".into()]);
        assert_eq!(
            validate_image_settings("resistance_short", &bad),
            Err(ImageSettingsError::InvalidIndicator)
        );
    }

    #[test]
    fn candle_count_and_delivery_mode_are_bounded() {
        for count in [MIN_CANDLES - 1, MAX_CANDLES + 1] {
            let settings = TelegramImageSettings {
                candle_count: count,
                ..TelegramImageSettings::default()
            };
            assert_eq!(
                validate_image_settings("resistance_short", &settings),
                Err(ImageSettingsError::InvalidCandleCount)
            );
        }
        let settings = TelegramImageSettings {
            candle_count: MAX_CANDLES,
            ..TelegramImageSettings::default()
        };
        validate_image_settings("resistance_short", &settings).expect("max valid");
    }
}
