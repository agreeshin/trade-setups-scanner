use crate::Error;
use chrono::{DateTime, Datelike, NaiveDate};
use serde::{Deserialize, Serialize};

/// Exact UTC bucket identity. Fixed offsets are canonical nonnegative remainders
/// from Unix epoch: 0 <= offset < seconds, with both values minute-aligned.
/// Calendar months use proleptic Gregorian UTC first-of-month midnight, never
/// a fixed number of seconds or the host timezone. Out-of-range dates fail.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Timeframe {
    Fixed {
        seconds: u32,
        alignment_offset_seconds: u32,
    },
    UtcCalendarMonth,
}

impl Timeframe {
    pub const MINUTE: Self = Self::Fixed {
        seconds: 60,
        alignment_offset_seconds: 0,
    };

    /// 1970-01-05 00:00 UTC was the first Monday after Unix epoch.
    pub const MONDAY_WEEK: Self = Self::Fixed {
        seconds: 7 * 86_400,
        alignment_offset_seconds: 4 * 86_400,
    };

    /// Checked boundary arithmetic in O(1), including large checkpoint counts.
    /// Starting timestamps must already be exact boundaries; no rounding of
    /// malformed inputs or skipped calendar periods is permitted.
    pub(crate) fn boundary_after(self, start: i64, intervals: u64) -> Result<i64, Error> {
        match self {
            Self::Fixed {
                seconds,
                alignment_offset_seconds,
            } => {
                if seconds == 0
                    || !seconds.is_multiple_of(60)
                    || alignment_offset_seconds >= seconds
                    || !alignment_offset_seconds.is_multiple_of(60)
                {
                    return Err(Error::InvalidIdentity);
                }
                if start.rem_euclid(i64::from(seconds)) != i64::from(alignment_offset_seconds) {
                    return Err(Error::InvalidTimestamp);
                }
                let next = i128::from(intervals)
                    .checked_mul(i128::from(seconds))
                    .and_then(|elapsed| i128::from(start).checked_add(elapsed))
                    .ok_or(Error::TimestampOverflow)?;
                i64::try_from(next).map_err(|_| Error::TimestampOverflow)
            }
            Self::UtcCalendarMonth => {
                let date = DateTime::from_timestamp(start, 0).ok_or(Error::InvalidTimestamp)?;
                if start.rem_euclid(86_400) != 0 || date.day() != 1 {
                    return Err(Error::InvalidTimestamp);
                }
                let index = i128::from(date.year())
                    .checked_mul(12)
                    .and_then(|year| year.checked_add(i128::from(date.month0())))
                    .and_then(|month| month.checked_add(i128::from(intervals)))
                    .ok_or(Error::TimestampOverflow)?;
                let year =
                    i32::try_from(index.div_euclid(12)).map_err(|_| Error::TimestampOverflow)?;
                let month = (index.rem_euclid(12) + 1) as u32;
                let next = NaiveDate::from_ymd_opt(year, month, 1)
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
                    .ok_or(Error::TimestampOverflow)?;
                Ok(next.and_utc().timestamp())
            }
        }
    }

    /// The exact boundary at or before `at`. This is an input-range helper,
    /// never permission to evaluate a partial bucket as closed.
    pub(crate) fn boundary_before_or_at(self, at: i64) -> Result<i64, Error> {
        match self {
            Self::Fixed {
                seconds,
                alignment_offset_seconds,
            } => {
                let remainder = (at - i64::from(alignment_offset_seconds))
                    .rem_euclid(i64::from(seconds));
                Ok(at - remainder)
            }
            Self::UtcCalendarMonth => {
                let date = DateTime::from_timestamp(at, 0).ok_or(Error::InvalidTimestamp)?;
                let first = NaiveDate::from_ymd_opt(date.year(), date.month(), 1)
                    .and_then(|value| value.and_hms_opt(0, 0, 0))
                    .ok_or(Error::InvalidTimestamp)?;
                Ok(first.and_utc().timestamp())
            }
        }
    }

    /// Go back exactly `intervals` complete boundaries from the boundary at or
    /// before `at`. Calendar months use UTC month arithmetic, not fixed seconds.
    pub(crate) fn boundary_before(self, at: i64, intervals: u64) -> Result<i64, Error> {
        let base = self.boundary_before_or_at(at)?;
        match self {
            Self::Fixed { seconds, .. } => {
                let elapsed = i128::from(intervals)
                    .checked_mul(i128::from(seconds))
                    .and_then(|value| i128::from(base).checked_sub(value))
                    .ok_or(Error::TimestampOverflow)?;
                i64::try_from(elapsed).map_err(|_| Error::TimestampOverflow)
            }
            Self::UtcCalendarMonth => {
                let date = DateTime::from_timestamp(base, 0).ok_or(Error::InvalidTimestamp)?;
                let index = i128::from(date.year())
                    .checked_mul(12)
                    .and_then(|year| year.checked_add(i128::from(date.month0())))
                    .and_then(|value| value.checked_sub(i128::from(intervals)))
                    .ok_or(Error::TimestampOverflow)?;
                let year =
                    i32::try_from(index.div_euclid(12)).map_err(|_| Error::TimestampOverflow)?;
                let month = (index.rem_euclid(12) + 1) as u32;
                let boundary = NaiveDate::from_ymd_opt(year, month, 1)
                    .and_then(|value| value.and_hms_opt(0, 0, 0))
                    .ok_or(Error::InvalidTimestamp)?;
                Ok(boundary.and_utc().timestamp())
            }
        }
    }
}
