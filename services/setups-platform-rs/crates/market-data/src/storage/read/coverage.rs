use super::Snapshot;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Error, types::Json};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Interval {
    pub start_unix: i64,
    pub end_unix: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Coverage {
    pub instrument_id: i32,
    pub first_minute_unix: Option<i64>,
    pub last_minute_unix: Option<i64>,
    pub total_candles: i64,
    pub intervals: Vec<Interval>,
    pub gaps: Vec<Interval>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RangeQuery {
    pub from_unix: i64,
    pub to_unix: i64,
    pub split_unix: i64,
    pub offset: Option<i64>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Gap {
    pub from_unix: i64,
    pub to_unix: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CoverageRange {
    pub instrument_id: i32,
    pub from_unix: i64,
    pub to_unix: i64,
    pub split_unix: i64,
    pub expected_minutes: i64,
    pub present_minutes: i64,
    pub missing_minutes: i64,
    pub verified_minutes: i64,
    pub warmup_expected_minutes: i64,
    pub warmup_present_minutes: i64,
    pub signal_expected_minutes: i64,
    pub signal_present_minutes: i64,
    pub gaps: Vec<Gap>,
    pub gap_count: i64,
    pub offset: i64,
    pub limit: i64,
    pub checked_at: String,
}

impl Snapshot<'_> {
    /// Legacy coverage includes both endpoints and only reports internal gaps.
    pub async fn coverage(&mut self, instrument_id: i32) -> Result<Coverage, Error> {
        let rows=sqlx::query_as::<_,(DateTime<Utc>,DateTime<Utc>,i64)>(
            "WITH points AS (
                SELECT open_time,lag(open_time) OVER (ORDER BY open_time) AS prev,
                       row_number() OVER (ORDER BY open_time) AS n
                FROM candles WHERE instrument_id=$1
             ), edges AS (
                SELECT open_time,prev,n FROM points WHERE prev IS NULL OR open_time-prev > interval '1 minute'
                UNION ALL SELECT NULL,open_time,n+1 FROM (SELECT * FROM points ORDER BY n DESC LIMIT 1) last_row
             ), spans AS (
                SELECT open_time,lead(prev) OVER w AS last_time,lead(n) OVER w - n AS amount
                FROM edges WINDOW w AS (ORDER BY n)
             ) SELECT open_time,last_time,amount FROM spans WHERE open_time IS NOT NULL ORDER BY open_time"
        ).bind(instrument_id).fetch_all(&mut *self.0).await?;
        let mut result = Coverage {
            instrument_id,
            first_minute_unix: rows.first().map(|r| r.0.timestamp()),
            last_minute_unix: None,
            total_candles: 0,
            intervals: Vec::with_capacity(rows.len()),
            gaps: Vec::new(),
        };
        for (start, end, count) in rows {
            let start_unix = start.timestamp();
            let end_unix = end.timestamp();
            if let Some(last) = result.last_minute_unix {
                result.gaps.push(Interval {
                    start_unix: last + 60,
                    end_unix: start_unix - 60,
                });
            }
            result.intervals.push(Interval {
                start_unix,
                end_unix,
            });
            result.last_minute_unix = Some(end_unix);
            result.total_candles += count;
        }
        Ok(result)
    }

    pub async fn coverage_range(
        &mut self,
        instrument_id: i32,
        q: &RangeQuery,
    ) -> Result<Option<CoverageRange>, Error> {
        let offset = q.offset.unwrap_or(0);
        let limit = q.limit.unwrap_or(50);
        if instrument_id <= 0
            || q.from_unix < -62_135_596_800
            || q.to_unix > 253_402_300_740
            || q.from_unix >= q.to_unix
            || !(q.from_unix..=q.to_unix).contains(&q.split_unix)
            || !(0..=9_007_199_254_740_991).contains(&offset)
            || !(1..=100).contains(&limit)
        {
            return Err(Error::InvalidArgument(
                "invalid coverage range or split".into(),
            ));
        }
        let ceil = |t: i64| (t + 59).div_euclid(60) * 60;
        let (from_unix, to_unix, split_unix) =
            (ceil(q.from_unix), ceil(q.to_unix), ceil(q.split_unix));
        let row = sqlx::query_as::<_, (i64, i64, i64, i64, Json<Vec<Gap>>, DateTime<Utc>)>(
            include_str!("coverage_range.sql"),
        )
        .bind(instrument_id)
        .bind(from_unix)
        .bind(to_unix)
        .bind(split_unix)
        .bind(limit)
        .bind(offset)
        .fetch_optional(&mut *self.0)
        .await?;
        let Some((
            present_minutes,
            warmup_present_minutes,
            verified_minutes,
            gap_count,
            Json(gaps),
            checked,
        )) = row
        else {
            return Ok(None);
        };
        let expected_minutes = (to_unix - from_unix) / 60;
        Ok(Some(CoverageRange {
            instrument_id,
            from_unix,
            to_unix,
            split_unix,
            expected_minutes,
            present_minutes,
            // Legacy 1m sums clipped markers independently, unlike HTF union semantics.
            missing_minutes: expected_minutes - present_minutes - verified_minutes,
            verified_minutes,
            warmup_expected_minutes: (split_unix - from_unix) / 60,
            warmup_present_minutes,
            signal_expected_minutes: (to_unix - split_unix) / 60,
            signal_present_minutes: present_minutes - warmup_present_minutes,
            gaps,
            gap_count,
            offset,
            limit,
            checked_at: checked.to_rfc3339_opts(SecondsFormat::Millis, true),
        }))
    }
}
