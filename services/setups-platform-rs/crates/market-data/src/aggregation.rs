use crate::storage::{Observation, valid_decimal};
use chrono::{DateTime, Datelike, Months};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, PartialEq)]
pub enum Invalid {
    Timeframe,
    Timestamp,
    OutOfBucket,
    Order,
    Decimal,
    Ohlc,
    Checkpoint,
    FutureMinute,
    BucketNotClosed,
}

#[derive(Serialize, Deserialize)]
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

pub struct HistoryCalendar<'a> {
    cursor: i64,
    from: i64,
    to: i64,
    page_size: usize,
    pub frames: Vec<(&'a str, i64, i64)>,
    pub end: i64,
    pub projections: usize,
    pub estimated_bytes: usize,
}

pub struct HistoryOutput {
    pub checkpoint: Value,
    // Each projection carries the count of real minutes overlapping no_trade.
    pub closed: Vec<(Value, i64)>,
    pub heads: Vec<(Value, i64)>,
}

impl<'a> HistoryCalendar<'a> {
    /// Stage only a fully dense prefix. The caller still owns source fencing and publication.
    pub fn fill_live_gap(
        &self,
        checkpoint: &Value,
        minute: &Observation,
    ) -> Result<Option<Value>, Invalid> {
        if self.to != i64::MAX
            || checkpoint["live"]["phase"] != "fresh"
            || minute.open_time.timestamp() >= self.cursor
        {
            return Ok(None);
        }
        let mut cp = checkpoint.clone();
        let mut changed = false;
        for &(tf, floor, _) in &self.frames {
            let Some(saved) = checkpoint["accumulators"].get(tf) else {
                return Ok(None);
            };
            let mut acc = Accumulator::restore(saved)?;
            let start = acc.open_time_unix;
            if acc.timeframe != tf
                || start < floor
                || start > self.cursor
                || self.cursor > acc.end_time_unix
                || checkpoint["markedReal"][tf].as_i64() != Some(0)
            {
                return Ok(None);
            }
            if minute.open_time.timestamp() >= start {
                if !acc.fill_single_gap(minute, self.cursor)? {
                    return Ok(None);
                }
                cp["accumulators"][tf] = json!(acc);
                changed = true;
            } else if acc.observed_minutes != (self.cursor - start) / 60 {
                return Ok(None);
            }
        }
        Ok(changed.then_some(cp))
    }

    pub fn plan_live(
        frames: &'a [String],
        from: i64,
        cursor: i64,
        end: i64,
        page_size: usize,
        cp: &Value,
    ) -> Result<Self, Invalid> {
        let bounds = json!({"historyReuseInitialized":true,"historyFloors":cp["live"]["floors"]});
        let mut plan = Self::plan(
            frames,
            from,
            end.max(from).checked_add(60).ok_or(Invalid::Timestamp)?,
            cursor,
            end,
            page_size,
            &bounds,
        )?;
        // Live demand has no upper calendar boundary. Allow one extra visible head per frame.
        plan.to = i64::MAX;
        for (_, _, ceiling) in &mut plan.frames {
            *ceiling = i64::MAX;
        }
        plan.projections += frames.len();
        plan.estimated_bytes += frames.len() * 12288;
        Ok(plan)
    }

    pub fn consume_live(
        &self,
        cp: Value,
        minutes: &[(Observation, bool)],
        through: i64,
        now: i64,
        available_end: i64,
    ) -> Result<HistoryOutput, Invalid> {
        if through > available_end || self.to != i64::MAX {
            return Err(Invalid::Checkpoint);
        }
        let edge = through == available_end && cp["live"]["phase"] == "fresh";
        let mut out = self.consume(cp, minutes, through, now)?;
        if edge {
            // Clock rollover changes visibility, not the source cursor or saved prefix.
            for &(tf, _, _) in &self.frames {
                let Some(saved) = out.checkpoint["accumulators"].get(tf) else {
                    continue;
                };
                let acc = Accumulator::restore(saved)?;
                if acc.end_time_unix <= now {
                    let marked = out.checkpoint["markedReal"][tf]
                        .as_i64()
                        .ok_or(Invalid::Checkpoint)?;
                    out.closed.push((acc.project(now)?, marked));
                    out.heads.push((
                        Accumulator::new(tf, now - now.rem_euclid(60))?.project(now)?,
                        0,
                    ));
                }
            }
        }
        Ok(out)
    }

    pub fn consume(
        &self,
        mut cp: Value,
        minutes: &[(Observation, bool)],
        through: i64,
        now: i64,
    ) -> Result<HistoryOutput, Invalid> {
        if cp["version"] != 1
            || !cp["accumulators"].is_object()
            || cp.get("markedReal").is_some_and(|m| !m.is_object())
            || minutes.len() > self.page_size
        {
            return Err(Invalid::Checkpoint);
        }
        if through < self.cursor || through > self.end || through % 60 != 0 || through > now {
            return Err(Invalid::Timestamp);
        }
        let mut previous = None;
        for (c, _) in minutes {
            let t = c.open_time.timestamp();
            if !(self.cursor..through).contains(&t)
                || t % 60 != 0
                || c.open_time.timestamp_subsec_nanos() != 0
            {
                return Err(Invalid::Timestamp);
            }
            if previous.is_some_and(|(id, last)| id != c.instrument_id || last >= t) {
                return Err(Invalid::Order);
            }
            previous = Some((c.instrument_id, t));
        }
        let mut closed = Vec::new();
        let mut heads = Vec::new();
        for &(tf, floor, ceiling) in &self.frames {
            let saved = cp["accumulators"]
                .as_object_mut()
                .unwrap()
                .remove(tf)
                .map(|v| Accumulator::restore(&v))
                .transpose()?;
            let mut marked = match cp["markedReal"].get(tf) {
                Some(v) => v.as_i64().ok_or(Invalid::Checkpoint)?,
                None => 0,
            };
            cp["markedReal"][tf] = json!(0);
            let mut acc = match saved.filter(|a| (floor..ceiling).contains(&a.open_time_unix)) {
                Some(a) => {
                    if a.timeframe != tf
                        || !(0..=a.observed_minutes).contains(&marked)
                        || a.last_minute_open_time_unix
                            .is_some_and(|t| t >= self.cursor)
                    {
                        return Err(Invalid::Checkpoint);
                    }
                    a
                }
                None if through < floor || self.cursor >= ceiling => continue,
                None => {
                    marked = 0;
                    Accumulator::new(tf, self.cursor.max(floor))?
                }
            };
            let mut input = minutes
                .iter()
                .skip_while(|(c, _)| c.open_time.timestamp() < floor)
                .peekable();
            // Walk calendar boundaries, including intervals with no observations at all.
            for count in 0.. {
                if acc.open_time_unix >= ceiling {
                    break;
                }
                if count >= self.projections / self.frames.len() {
                    return Err(Invalid::Checkpoint);
                }
                while let Some((c, flag)) =
                    input.next_if(|(c, _)| c.open_time.timestamp() < acc.end_time_unix)
                {
                    if c.open_time.timestamp() >= acc.open_time_unix {
                        acc.add(c)?;
                        marked += i64::from(*flag);
                    }
                }
                let relevant = acc.open_time_unix < self.to && acc.end_time_unix > self.from;
                if acc.end_time_unix > through {
                    if relevant && acc.end_time_unix > now {
                        heads.push((acc.project(now)?, marked));
                    }
                    cp["accumulators"][tf] = json!(acc);
                    cp["markedReal"][tf] = json!(marked);
                    break;
                }
                if relevant {
                    closed.push((acc.finalize(now)?, marked));
                }
                acc = Accumulator::new(tf, acc.end_time_unix)?;
                marked = 0;
            }
        }
        Ok(HistoryOutput {
            checkpoint: cp,
            closed,
            heads,
        })
    }

    pub fn plan(
        frames: &'a [String],
        from: i64,
        to: i64,
        cursor: i64,
        mut end: i64,
        page_size: usize,
        checkpoint: &Value,
    ) -> Result<Self, Invalid> {
        if !(1..=11).contains(&frames.len()) || !(1..=5000).contains(&page_size) {
            return Err(Invalid::Checkpoint);
        }
        if from >= to
            || cursor > end
            || [from, to, cursor, end]
                .iter()
                .any(|t| t % 60 != 0 || t.unsigned_abs() > 8_640_000_000_000)
        {
            return Err(Invalid::Timestamp);
        }
        let budget = page_size.clamp(128, 1000);
        let projections = (budget + 1) * frames.len();
        let estimated_bytes = (page_size + 1) * 4096 + projections * 12288;
        let mut ranges = Vec::with_capacity(frames.len());
        for (i, tf) in frames.iter().enumerate() {
            if frames[..i].contains(tf) {
                return Err(Invalid::Timeframe);
            }
            let mut floor = Accumulator::bounds(tf, from)?.0;
            let ceiling = Accumulator::bounds(tf, to - 60)?.1;
            if checkpoint["historyReuseInitialized"] == true
                && let Some(saved) = checkpoint["historyFloors"].get(tf)
            {
                floor = saved.as_i64().ok_or(Invalid::Checkpoint)?;
                if Accumulator::bounds(tf, floor)?.0 != floor {
                    return Err(Invalid::Checkpoint);
                }
            }
            ranges.push((tf.as_str(), floor, ceiling));
            let start = cursor.max(floor);
            if start >= ceiling.min(end) {
                continue;
            }
            // Count calendar buckets even across gaps. Only months have variable width.
            let (open, mut boundary) = Accumulator::bounds(tf, start)?;
            if tf == "1M" {
                for _ in 1..budget {
                    if boundary >= ceiling.min(end) {
                        break;
                    }
                    boundary = Accumulator::bounds(tf, boundary)?.1;
                }
            } else {
                boundary = open + (boundary - open) * budget as i64;
            }
            if boundary < ceiling {
                end = end.min(boundary);
            }
        }
        Ok(Self {
            cursor,
            from,
            to,
            page_size,
            frames: ranges,
            end,
            projections,
            estimated_bytes,
        })
    }
}

impl Accumulator {
    pub fn restore(row: &Value) -> Result<Self, Invalid> {
        use Invalid::Checkpoint;
        let integer = |key: &str| row[key].as_i64().ok_or(Checkpoint);
        let nullable = |key: &str| match row.get(key) {
            Some(Value::Null) => Ok(None),
            _ => integer(key).map(Some),
        };
        let start = integer("openTimeUnix")?;
        let mut a = Self::new(row["timeframe"].as_str().ok_or(Checkpoint)?, start)?;
        let n = integer("observedMinutes")?;
        if integer("version")? != 1
            || start != a.open_time_unix
            || integer("endTimeUnix")? != a.end_time_unix
            || integer("expectedMinutes")? != a.expected_minutes
            || !(0..=a.expected_minutes).contains(&n)
        {
            return Err(Checkpoint);
        }
        a.observed_minutes = n;
        a.first_minute_open_time_unix = nullable("firstMinuteOpenTimeUnix")?;
        a.last_minute_open_time_unix = nullable("lastMinuteOpenTimeUnix")?;
        a.data_through_unix = nullable("dataThroughUnix")?;
        // Older v1 checkpoints did not record extreme timestamps.
        for (key, slot) in [
            ("highTimeUnix", &mut a.high_time_unix),
            ("lowTimeUnix", &mut a.low_time_unix),
        ] {
            if row.get(key).is_some() {
                *slot = nullable(key)?;
            }
        }
        let candle = row.get("candle").ok_or(Checkpoint)?;
        if n == 0 {
            if !candle.is_null()
                || [
                    a.first_minute_open_time_unix,
                    a.last_minute_open_time_unix,
                    a.data_through_unix,
                    a.high_time_unix,
                    a.low_time_unix,
                ]
                .iter()
                .any(Option::is_some)
            {
                return Err(Checkpoint);
            }
            return Ok(a);
        }
        let first = a.first_minute_open_time_unix.ok_or(Checkpoint)?;
        let last = a.last_minute_open_time_unix.ok_or(Checkpoint)?;
        if first < start
            || last >= a.end_time_unix
            || first > last
            || first % 60 != 0
            || last % 60 != 0
            || (n == 1 && first != last)
        {
            return Err(Checkpoint);
        }
        let span = (last - first) / 60 + 1;
        if n > span
            || [a.high_time_unix, a.low_time_unix]
                .into_iter()
                .flatten()
                .any(|t| t % 60 != 0 || !(first..=last).contains(&t))
        {
            return Err(Checkpoint);
        }
        match a.data_through_unix {
            None if first != start => {}
            Some(t)
                if first == start
                    && t % 60 == 0
                    && t > first
                    && (if n == span {
                        t == last + 60
                    } else {
                        t < last && (t - first) / 60 < n
                    }) => {}
            _ => return Err(Checkpoint),
        }
        for key in ["volume", "quoteTurnover"] {
            let s = candle[key].as_str().ok_or(Checkpoint)?;
            if s.len() > 260
                || !crate::storage::decimal_digits(s)
                || parts(s).0.len() > 133
                || s.split_once('.').is_some_and(|(_, f)| f.len() > 126)
            {
                return Err(Invalid::Decimal);
            }
        }
        let v = Values::deserialize(candle).map_err(|_| Checkpoint)?;
        validate_prices(&v.open, &v.high, &v.low, &v.close)?;
        a.candle = Some(v);
        Ok(a)
    }

    pub fn project(&self, now: i64) -> Result<Value, Invalid> {
        if now.unsigned_abs() > 8_640_000_000_000 {
            return Err(Invalid::Timestamp);
        }
        let mut reasons = Vec::new();
        if let (Some(first), Some(last)) = (
            self.first_minute_open_time_unix,
            self.last_minute_open_time_unix,
        ) {
            if last + 60 > now {
                return Err(Invalid::FutureMinute);
            }
            if first != self.open_time_unix {
                reasons.push("missing_first_minute");
            }
            if last != self.end_time_unix - 60 {
                reasons.push("missing_last_minute");
            }
            if self.observed_minutes < (last - first) / 60 + 1 {
                reasons.push("missing_internal_minutes");
            }
        } else {
            reasons.push("no_real_minutes");
        }
        let mut result = json!(self);
        result.as_object_mut().unwrap().remove("version");
        result["timeClosed"] = json!(now >= self.end_time_unix);
        result["complete"] = json!(self.observed_minutes == self.expected_minutes);
        result["missingMinutes"] = json!(self.expected_minutes - self.observed_minutes);
        result["incompleteReasons"] = json!(reasons);
        Ok(result)
    }

    pub fn finalize(&self, now: i64) -> Result<Value, Invalid> {
        let result = self.project(now)?;
        if now < self.end_time_unix {
            return Err(Invalid::BucketNotClosed);
        }
        Ok(result)
    }
    pub fn bounds(tf: &str, t: i64) -> Result<(i64, i64), Invalid> {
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
        Ok((start, end))
    }
    pub fn new(tf: &str, t: i64) -> Result<Self, Invalid> {
        let (start, end) = Self::bounds(tf, t)?;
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
        if !valid_decimal(&c.volume) || !valid_decimal(&c.quote_turnover) {
            return Err(Invalid::Decimal);
        }
        validate_prices(&c.open, &c.high, &c.low, &c.close)?;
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

impl Accumulator {
    /// Requires a trusted add-only prefix from bucket start to cursor for the same instrument.
    pub fn fill_single_gap(&mut self, c: &Observation, cursor: i64) -> Result<bool, Invalid> {
        let t = c.open_time.timestamp();
        if cursor <= self.open_time_unix
            || cursor > self.end_time_unix
            || cursor % 60 != 0
            || self.observed_minutes + 1 != (cursor - self.open_time_unix) / 60
            || self.data_through_unix.unwrap_or(self.open_time_unix) != t
            || self
                .last_minute_open_time_unix
                .is_some_and(|last| last >= cursor)
        {
            return Ok(false);
        }
        if self.last_minute_open_time_unix.is_none_or(|last| t > last) {
            self.add(c)?;
            return Ok(true);
        }
        let (Some(high), Some(low), Some(v)) = (
            self.high_time_unix,
            self.low_time_unix,
            self.candle.as_mut(),
        ) else {
            return Ok(false);
        };
        if c.open_time.timestamp_subsec_nanos() != 0 {
            return Err(Invalid::Timestamp);
        }
        if !valid_decimal(&c.volume) || !valid_decimal(&c.quote_turnover) {
            return Err(Invalid::Decimal);
        }
        validate_prices(&c.open, &c.high, &c.low, &c.close)?;
        if t == self.open_time_unix {
            v.open = render(&c.open);
            self.first_minute_open_time_unix = Some(t);
        }
        if less(&v.high, &c.high) || (t < high && !less(&c.high, &v.high)) {
            v.high = render(&c.high);
            self.high_time_unix = Some(t);
        }
        if less(&c.low, &v.low) || (t < low && !less(&v.low, &c.low)) {
            v.low = render(&c.low);
            self.low_time_unix = Some(t);
        }
        v.volume = sum(&v.volume, &c.volume);
        v.quote_turnover = sum(&v.quote_turnover, &c.quote_turnover);
        self.observed_minutes += 1;
        self.data_through_unix = Some(cursor);
        Ok(true)
    }
}

fn validate_prices(open: &str, high: &str, low: &str, close: &str) -> Result<(), Invalid> {
    if ![open, high, low, close].into_iter().all(valid_decimal) {
        return Err(Invalid::Decimal);
    }
    if [open, close]
        .into_iter()
        .any(|s| less(s, low) || less(high, s))
    {
        return Err(Invalid::Ohlc);
    }
    Ok(())
}

#[test]
fn live_rollover_retains_late_minute() {
    let frames = ["2m".into(), "5m".into()];
    let bar = |t| {
        (
            Observation {
                instrument_id: 1,
                open_time: DateTime::from_timestamp(t, 0).unwrap(),
                open: "1".into(),
                high: "1".into(),
                low: "1".into(),
                close: "1".into(),
                volume: "1".into(),
                quote_turnover: "1".into(),
            },
            t == 0,
        )
    };
    let cp = json!({"version":1,"accumulators":{},"live":{"phase":"fresh","floors":{}}});
    let run = |cursor, end, now, available, cp: Value, data: &[(Observation, bool)]| {
        HistoryCalendar::plan_live(&frames, 0, cursor, end, 10, &cp)
            .unwrap()
            .consume_live(cp, data, end, now, available)
            .unwrap()
    };
    let first = run(0, 60, 61, 60, cp, &[bar(0)]);
    let cp = first.checkpoint;
    let rolled = run(60, 60, 125, 60, cp.clone(), &[]);
    assert_eq!(rolled.checkpoint, cp);
    assert_eq!(rolled.closed.len(), 1);
    assert_eq!(rolled.closed[0].1, 1);
    assert!(rolled.heads.iter().any(|(p, n)| p["timeframe"] == "2m"
        && p["openTimeUnix"] == 120
        && p["observedMinutes"] == 0
        && *n == 0));
    assert!(run(60, 60, 125, 120, cp.clone(), &[]).closed.is_empty());
    let mut catchup = cp.clone();
    catchup["live"]["phase"] = json!("catchup");
    assert!(run(60, 60, 125, 60, catchup, &[]).closed.is_empty());
    let late = run(60, 120, 130, 120, cp, &[bar(60)]);
    assert_eq!(late.closed[0].0["observedMinutes"], 2);
    assert_eq!(late.checkpoint["accumulators"]["5m"]["observedMinutes"], 2);
}

#[test]
fn single_gap_month() {
    let cursor = 40030 * 60;
    let bar = |i: i64| Observation {
        instrument_id: 1,
        open_time: DateTime::from_timestamp(i * 60, 0).unwrap(),
        open: if i == 0 { "1.1" } else { "1" }.into(),
        close: if i == 40029 { "1.2" } else { "1" }.into(),
        high: if i >= 20000 { "3" } else { "2" }.into(),
        low: if i >= 20000 { "0.1" } else { "0.2" }.into(),
        volume: "0.123456789012345678".into(),
        quote_turnover: "1.000000000000000001".into(),
    };
    let mut full = Accumulator::new("1M", 0).unwrap();
    let mut cases = [0, 20000, 40029].map(|i| (i, Accumulator::new("1M", 0).unwrap()));
    for i in 0..40030 {
        let c = bar(i);
        full.add(&c).unwrap();
        for (gap, a) in &mut cases {
            if i != *gap {
                a.add(&c).unwrap();
            }
        }
    }
    for (gap, mut a) in cases {
        assert!(!a.fill_single_gap(&bar(1), cursor).unwrap());
        assert!(a.fill_single_gap(&bar(gap), cursor).unwrap());
        assert!(!a.fill_single_gap(&bar(gap), cursor).unwrap());
        assert_eq!(json!(a), json!(full));
    }
}

#[test]
fn sparse_resume() {
    let frames = ["2m".into(), "5m".into()];
    let minutes = [0, 60, 480].map(|t| {
        (
            Observation {
                instrument_id: 1,
                open_time: DateTime::from_timestamp(t, 0).unwrap(),
                open: "1".into(),
                high: "1".into(),
                low: "1".into(),
                close: "1".into(),
                volume: "0.01".into(),
                quote_turnover: "1".into(),
            },
            t == 0,
        )
    });
    let cp = json!({"version":1,"accumulators":{}});
    let run = |cursor, end, state: Value, data: &[(Observation, bool)]| {
        HistoryCalendar::plan(&frames, 0, 600, cursor, end, 10, &state)
            .unwrap()
            .consume(state, data, end, end)
            .unwrap()
    };
    let all = run(0, 600, cp.clone(), &minutes);
    let first = run(0, 60, cp, &minutes[..1]);
    assert_eq!(first.heads.len(), 2);
    let second = run(60, 120, first.checkpoint, &minutes[1..2]);
    assert_eq!(second.closed[0].1, 1);
    let gap = run(120, 480, second.checkpoint, &[]);
    assert_eq!(
        gap.closed[0].0["incompleteReasons"],
        json!(["no_real_minutes"])
    );
    assert_eq!(gap.closed.last().unwrap().1, 1);
    let last = run(480, 600, gap.checkpoint, &minutes[2..]);
    assert_eq!(last.checkpoint, all.checkpoint);
    let mut split = [first.closed, second.closed, gap.closed, last.closed].concat();
    split.sort_by_key(|(v, _)| (v["timeframe"].to_string(), v["openTimeUnix"].as_i64()));
    assert_eq!(split, all.closed);
    assert_eq!(split.len(), 7);
}

#[test]
fn sparse_calendar() {
    let frames = ["2m".to_owned(), "1M".to_owned()];
    let feb = 1706745600;
    let leap = 1709164800;
    let march = 1709251200;
    let page = |to, cursor, cp: &Value| {
        HistoryCalendar::plan(&frames, leap, to, cursor, march, 1, cp).unwrap()
    };
    let fits = page(1709180160, feb, &Value::Null);
    assert_eq!(fits.frames, [("2m", leap, 1709180160), ("1M", feb, march)]);
    assert_eq!(fits.end, march);
    assert_eq!(fits.projections, 258);
    assert_eq!(fits.estimated_bytes, 8192 + 258 * 12288);
    let first = page(1709180280, feb, &Value::Null);
    assert_eq!(first.end, 1709180160);
    assert_eq!(page(1709180280, first.end, &Value::Null).end, march);
    assert_eq!(
        page(
            1709180280,
            feb,
            &json!({"historyReuseInitialized":true,"historyFloors":{"2m":leap+120}})
        )
        .end,
        march
    );
    let large = HistoryCalendar::plan(&frames, 0, 300000, 0, 300000, 5000, &Value::Null).unwrap();
    assert_eq!(large.end, 120000);
}

#[test]
fn cutoff_and_restore() {
    let mut row = json!(Accumulator::new("5m", 0).unwrap());
    assert_eq!(
        Accumulator::restore(&row).unwrap().finalize(300).unwrap()["incompleteReasons"],
        json!(["no_real_minutes"])
    );
    row["firstMinuteOpenTimeUnix"] = json!(60);
    row["lastMinuteOpenTimeUnix"] = json!(180);
    row["observedMinutes"] = json!(2);
    row["highTimeUnix"] = json!(60);
    row["lowTimeUnix"] = json!(60);
    row["candle"] =
        json!({"open":"1","close":"1","high":"1","low":"1","volume":"2","quoteTurnover":"2"});
    let a = Accumulator::restore(&row).unwrap();
    assert_eq!(a.project(239), Err(Invalid::FutureMinute));
    assert_eq!(a.finalize(240), Err(Invalid::BucketNotClosed));
    assert_eq!(
        a.finalize(300).unwrap(),
        json!({"timeframe":"5m","openTimeUnix":0,"endTimeUnix":300,"timeClosed":true,"complete":false,"expectedMinutes":5,"observedMinutes":2,"missingMinutes":3,"firstMinuteOpenTimeUnix":60,"lastMinuteOpenTimeUnix":180,"dataThroughUnix":null,"highTimeUnix":60,"lowTimeUnix":60,"incompleteReasons":["missing_first_minute","missing_last_minute","missing_internal_minutes"],"candle":row["candle"]})
    );
    row.as_object_mut().unwrap().remove("highTimeUnix");
    assert!(Accumulator::restore(&row).unwrap().project(240).unwrap()["highTimeUnix"].is_null());
    for (key, value) in [
        ("version", 2),
        ("observedMinutes", 4),
        ("dataThroughUnix", 120),
        ("lowTimeUnix", 300),
        ("endTimeUnix", 360),
    ] {
        let mut bad = row.clone();
        bad[key] = json!(value);
        assert!(Accumulator::restore(&bad).is_err());
    }
    row["candle"]["volume"] = json!("9".repeat(134));
    assert!(Accumulator::restore(&row).is_err());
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
            rows.push(Accumulator::restore(&json!(a)).unwrap());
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
