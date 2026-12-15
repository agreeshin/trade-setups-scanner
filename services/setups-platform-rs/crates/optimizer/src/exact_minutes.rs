use crate::StudyError;
use serde::{Deserialize, Serialize};
use setups_domain::MINUTE_SECONDS;
use setups_indicators::{Fixed, TriangleMinute};

/// Original manual snapshot row. Field order is part of the existing snapshot hash.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotCandle {
    pub instrument_id: i64,
    pub open_time_unix: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
    pub quote_turnover: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExactOhlcv {
    pub open: Fixed,
    pub high: Fixed,
    pub low: Fixed,
    pub close: Fixed,
    pub volume: Fixed,
}

impl From<ExactOhlcv> for TriangleMinute {
    fn from(row: ExactOhlcv) -> Self {
        Self {
            open: Some(row.open),
            high: row.high,
            low: row.low,
            close: row.close,
            volume: row.volume,
        }
    }
}

impl SnapshotCandle {
    fn exact(&self) -> Result<ExactOhlcv, StudyError> {
        let parse = |field: &str, text: &str| {
            text.parse::<Fixed>().map_err(|error| {
                StudyError::InvalidInput(format!("{field} at {}: {error}", self.open_time_unix))
            })
        };
        let row = ExactOhlcv {
            open: parse("open", &self.open)?,
            high: parse("high", &self.high)?,
            low: parse("low", &self.low)?,
            close: parse("close", &self.close)?,
            volume: parse("volume", &self.volume)?,
        };
        if row.low == Fixed::ZERO
            || row.low > row.open.min(row.close)
            || row.high < row.open.max(row.close)
        {
            return Err(StudyError::InvalidInput(format!(
                "invalid OHLC at {}",
                self.open_time_unix
            )));
        }
        Ok(row)
    }
}

/// Supply a complete, single-instrument window (chain pages before filling gaps).
/// Source/transport failures must not be presented as end of input. Abort on Err.
pub fn exact_minutes<'a>(
    instrument_id: i64,
    from: i64,
    to: i64,
    rows: impl IntoIterator<Item = &'a SnapshotCandle>,
) -> Result<impl Iterator<Item = Result<(i64, Option<ExactOhlcv>), StudyError>>, StudyError> {
    if from >= to || from % MINUTE_SECONDS != 0 || to % MINUTE_SECONDS != 0 {
        return Err(StudyError::InvalidInput(
            "invalid exact minute window".into(),
        ));
    }
    let mut rows = rows.into_iter().fuse().peekable();
    let mut at = from;
    Ok(std::iter::from_fn(move || {
        if at == to {
            return None;
        }
        let current = at;
        at += MINUTE_SECONDS;
        let result = (|| {
            let Some(&row) = rows.peek() else {
                return Ok((current, None));
            };
            let time = row.open_time_unix;
            if row.instrument_id != instrument_id
                || time < current
                || time >= to
                || time % MINUTE_SECONDS != 0
            {
                return Err(StudyError::InvalidInput(format!(
                    "invalid instrument or minute {time} at {current}"
                )));
            }
            if time != current {
                return Ok((current, None));
            }
            rows.next();
            if rows
                .peek()
                .is_some_and(|next| next.open_time_unix <= current || next.open_time_unix >= to)
            {
                return Err(StudyError::InvalidInput(format!(
                    "unordered or out-of-window minute after {current}"
                )));
            }
            Ok((current, Some(row.exact()?)))
        })();
        if result.is_err() {
            at = to;
        }
        Some(result)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use setups_indicators::{TriangleParams, TriangleStream};

    fn candle(at: i64) -> SnapshotCandle {
        SnapshotCandle {
            instrument_id: 7,
            open_time_unix: at,
            open: "100.00000001".into(),
            low: "99".into(),
            high: "101".into(),
            close: "100.00000002".into(),
            volume: "0.00000003".into(),
            quote_turnover: "123456.78".into(),
        }
    }

    #[test]
    fn exact_minutes_chain_pages_into_stream_with_explicit_gaps() {
        let a = [candle(60), candle(120)];
        let b = [candle(240)];
        let mut stream = TriangleStream::new(
            TriangleParams {
                timeframes: vec!["1m".into()],
                ..Default::default()
            },
            0,
        )
        .unwrap();
        let mut states = Vec::new();
        for item in exact_minutes(7, 0, 360, a.iter().chain(&b)).unwrap() {
            let (at, row) = item.unwrap();
            let minute = row.map(TriangleMinute::from);
            if let Some(m) = minute {
                assert_eq!(m.open.unwrap().units(), 10_000_000_001);
                assert_eq!(m.close.units(), 10_000_000_002);
                assert_eq!(m.volume.units(), 3);
            }
            stream.step(at, minute).unwrap();
            states.push((at, stream.has_gap(), stream.observed()));
        }
        assert_eq!(
            states,
            [
                (0, true, 0),
                (60, false, 1),
                (120, false, 2),
                (180, true, 0),
                (240, false, 1),
                (300, true, 0)
            ]
        );
        assert_eq!(a[0].quote_turnover, "123456.78");
        assert_eq!(a[0].close, "100.00000002");
    }

    #[test]
    fn exact_minutes_are_lazy_and_preserve_units_beyond_binary_precision() {
        let mut row = candle(0);
        row.low = "9007199254740992".into();
        row.open = row.low.clone();
        row.high = "9007199254740992.00000001".into();
        row.close = row.high.clone();
        row.volume = "0".into();
        let mut minutes = exact_minutes(7, 0, 60_000_000_000, [&row]).unwrap();
        let (_, first) = minutes.next().unwrap().unwrap();
        let first = first.unwrap();
        assert_eq!(first.close.units() - first.open.units(), 1);
        assert_eq!(first.volume, Fixed::ZERO);
        assert_eq!(minutes.next().unwrap().unwrap(), (60, None));
        assert_eq!(
            exact_minutes(7, 0, 120, [])
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            [(0, None), (60, None)]
        );
    }

    #[test]
    fn exact_minutes_reject_invalid_windows_rows_and_trailing_duplicates() {
        for (from, to) in [(0, 0), (60, 0), (1, 60), (0, 61)] {
            assert!(exact_minutes(7, from, to, []).is_err());
        }
        let reject = |rows: &[SnapshotCandle]| {
            let mut input = exact_minutes(7, 0, 180, rows).unwrap();
            assert!(matches!(
                input.find(Result::is_err),
                Some(Err(StudyError::InvalidInput(_)))
            ));
            assert!(input.next().is_none());
        };
        for times in [
            vec![-60],
            vec![1],
            vec![180],
            vec![60, 0],
            vec![120, 120],
            vec![120, 180],
        ] {
            reject(&times.into_iter().map(candle).collect::<Vec<_>>());
        }
        for row in [
            SnapshotCandle {
                instrument_id: 8,
                ..candle(0)
            },
            SnapshotCandle {
                open: "98".into(),
                ..candle(0)
            },
            SnapshotCandle {
                close: "102".into(),
                ..candle(0)
            },
            SnapshotCandle {
                low: "0".into(),
                ..candle(0)
            },
            SnapshotCandle {
                volume: "-1".into(),
                ..candle(0)
            },
            SnapshotCandle {
                volume: "1.000000001".into(),
                ..candle(0)
            },
            SnapshotCandle {
                high: "1e3".into(),
                ..candle(0)
            },
        ] {
            reject(&[row]);
        }
    }
}
