use crate::storage::{Observation, valid_decimal};
use chrono::{DateTime, Datelike, Months};
use serde::Serialize;

#[derive(Debug, PartialEq)]
pub enum Invalid {
    Timeframe,
    Timestamp,
    OutOfBucket,
    Order,
    Decimal,
    Ohlc,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Values {
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    quote_turnover: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Accumulator {
    version: u8,
    timeframe: String,
    open_time_unix: i64,
    end_time_unix: i64,
    expected_minutes: i64,
    observed_minutes: i64,
    first_minute_open_time_unix: Option<i64>,
    last_minute_open_time_unix: Option<i64>,
    data_through_unix: Option<i64>,
    high_time_unix: Option<i64>,
    low_time_unix: Option<i64>,
    candle: Option<Values>,
}

fn parts(s: &str) -> (&str, &str) {
    let (a, b) = s.split_once('.').unwrap_or((s, ""));
    (a.trim_start_matches('0'), b.trim_end_matches('0'))
}
fn render(s: &str) -> String {
    let (a, b) = parts(s);
    let a = if a.is_empty() { "0" } else { a };
    if b.is_empty() {
        a.to_owned()
    } else {
        format!("{a}.{b}")
    }
}
fn less(a: &str, b: &str) -> bool {
    let (x, y) = parts(a);
    let (u, v) = parts(b);
    (x.len(), x, y) < (u.len(), u, v)
}
// Align at the decimal point. At most 44,640 inputs of 128 characters per bucket.
fn sum(a: &str, b: &str) -> String {
    let (x, y) = parts(a);
    let (u, v) = parts(b);
    let scale = y.len().max(v.len());
    let width = x.len().max(u.len()) + 1;
    let mut out = vec![b'0'; width + scale + 1];
    out[width] = b'.';
    for (whole, frac) in [(x, y), (u, v)] {
        let mut carry = 0;
        for i in (0..out.len()).rev() {
            if i == width {
                continue;
            }
            let digit = if i > width {
                frac.as_bytes().get(i - width - 1)
            } else {
                i.checked_sub(width - whole.len())
                    .and_then(|j| whole.as_bytes().get(j))
            };
            let n = out[i] - b'0' + (digit.copied().unwrap_or(b'0') - b'0') + carry;
            out[i] = b'0' + n % 10;
            carry = n / 10;
        }
    }
    render(std::str::from_utf8(&out).expect("decimal digits"))
}

impl Accumulator {
    pub fn new(tf: &str, t: i64) -> Result<Self, Invalid> {
        if t.unsigned_abs() > 8_640_000_000_000 {
            return Err(Invalid::Timestamp);
        }
        let (start, end) = if tf == "1M" {
            let date = DateTime::from_timestamp(t, 0)
                .and_then(|d| d.date_naive().with_day(1))
                .ok_or(Invalid::Timestamp)?;
            let next = date
                .checked_add_months(Months::new(1))
                .ok_or(Invalid::Timestamp)?;
            (
                date.and_time(chrono::NaiveTime::MIN).and_utc().timestamp(),
                next.and_time(chrono::NaiveTime::MIN).and_utc().timestamp(),
            )
        } else {
            let size = 60
                * match tf {
                    "2m" => 2,
                    "5m" => 5,
                    "10m" => 10,
                    "15m" => 15,
                    "30m" => 30,
                    "1h" => 60,
                    "2h" => 120,
                    "4h" => 240,
                    "1d" => 1440,
                    "1w" => 10080,
                    _ => return Err(Invalid::Timeframe),
                };
            let anchor = if tf == "1w" { 4 * 86400 } else { 0 };
            let start = (t - anchor).div_euclid(size) * size + anchor;
            (start, start + size)
        };
        if start < -8_640_000_000_000 || end > 8_640_000_000_000 {
            return Err(Invalid::Timestamp);
        }
        Ok(Self {
            version: 1,
            timeframe: tf.into(),
            open_time_unix: start,
            end_time_unix: end,
            expected_minutes: (end - start) / 60,
            observed_minutes: 0,
            first_minute_open_time_unix: None,
            last_minute_open_time_unix: None,
            data_through_unix: None,
            high_time_unix: None,
            low_time_unix: None,
            candle: None,
        })
    }
    pub fn add(&mut self, c: &Observation) -> Result<(), Invalid> {
        let t = c.open_time.timestamp();
        if t % 60 != 0 || c.open_time.timestamp_subsec_nanos() != 0 {
            return Err(Invalid::Timestamp);
        }
        if !(self.open_time_unix..self.end_time_unix).contains(&t) {
            return Err(Invalid::OutOfBucket);
        }
        if self
            .last_minute_open_time_unix
            .is_some_and(|last| last >= t)
        {
            return Err(Invalid::Order);
        }
        if ![
            &c.open,
            &c.high,
            &c.low,
            &c.close,
            &c.volume,
            &c.quote_turnover,
        ]
        .into_iter()
        .all(|s| valid_decimal(s))
        {
            return Err(Invalid::Decimal);
        }
        if [&c.open, &c.close]
            .into_iter()
            .any(|s| less(s, &c.low) || less(&c.high, s))
        {
            return Err(Invalid::Ohlc);
        }
        if let Some(v) = &mut self.candle {
            if less(&v.high, &c.high) {
                v.high = render(&c.high);
                self.high_time_unix = Some(t);
            }
            if less(&c.low, &v.low) {
                v.low = render(&c.low);
                self.low_time_unix = Some(t);
            }
            v.close = render(&c.close);
            v.volume = sum(&v.volume, &c.volume);
            v.quote_turnover = sum(&v.quote_turnover, &c.quote_turnover);
        } else {
            self.candle = Some(Values {
                open: render(&c.open),
                high: render(&c.high),
                low: render(&c.low),
                close: render(&c.close),
                volume: render(&c.volume),
                quote_turnover: render(&c.quote_turnover),
            });
            self.first_minute_open_time_unix = Some(t);
            self.high_time_unix = Some(t);
            self.low_time_unix = Some(t);
        }
        if self.data_through_unix.unwrap_or(self.open_time_unix) == t {
            self.data_through_unix = Some(t + 60);
        }
        self.last_minute_open_time_unix = Some(t);
        self.observed_minutes += 1;
        Ok(())
    }
}

#[test]
fn ts_checkpoints() {
    use sha2::{Digest, Sha256};
    let mut rows = Vec::new();
    for tf in [
        "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M",
    ] {
        for t in [0, 1709164800, 1709251200, 1709510400] {
            let mut a = Accumulator::new(tf, t).unwrap();
            for d in [0, 60, 180] {
                let c = Observation {
                    instrument_id: 1,
                    open_time: DateTime::from_timestamp(t + d, 0).unwrap(),
                    open: "01.0".into(),
                    high: "3.1".into(),
                    low: if d == 0 { "0.5" } else { "0.1" }.into(),
                    close: if d == 0 { "1" } else { "2" }.into(),
                    volume: "9007199254740993.00000000001".into(),
                    quote_turnover: "0.09".into(),
                };
                if t + d >= a.end_time_unix {
                    assert_eq!(a.add(&c), Err(Invalid::OutOfBucket));
                    continue;
                }
                a.add(&c).unwrap();
                assert_eq!(a.add(&c), Err(Invalid::Order));
            }
            rows.push(a);
        }
    }
    // JSON.stringify of the same createAccumulator/addMinute sequence in model.ts.
    assert_eq!(
        format!("{:x}", Sha256::digest(serde_json::to_vec(&rows).unwrap())),
        "ac6f7400d7768e3c2f38537a5a6e3bc0011b53bd5f99a47711d356f797e4b11f"
    );
    assert_eq!(sum("999.999", "0.001"), "1000");
    assert_eq!(sum("0", "0"), "0");
}
