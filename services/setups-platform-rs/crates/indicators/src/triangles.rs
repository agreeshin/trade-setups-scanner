use crate::{Error, Fixed, Identity, Timeframe, atr::AtrState, checkpoint, resistance::bucket};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct TriangleParams {
    pub timeframes: Vec<String>,
    pub bullish: bool,
    pub bearish: bool,
    pub bullish_ascending: bool,
    pub bullish_descending: bool,
    pub bullish_symmetrical: bool,
    pub bearish_ascending: bool,
    pub bearish_descending: bool,
    pub bearish_symmetrical: bool,
    pub require_pole: bool,
    pub require_pole_correction: bool,
    pub max_pole_correction_pct: f64,
    pub require_counter_candle: bool,
    pub max_counter_candle_pct: f64,
    pub min_pole_ratio: f64,
    pub max_pole_bars: usize,
    pub atr_period: u32,
    pub left_bars: usize,
    pub right_bars: usize,
    pub min_wave_atr: f64,
    pub min_bars: usize,
    pub max_bars: usize,
    pub min_height_atr: f64,
    pub touch_atr: f64,
    pub min_touches: usize,
    pub min_compression_pct: f64,
    pub flat_pct: f64,
    pub min_inside_pct: f64,
    pub require_oscillations: bool,
    pub min_upper_third_pct: f64,
    pub min_lower_third_pct: f64,
    pub min_transitions: usize,
    pub gap_left_minutes: u32,
    pub gap_right_minutes: u32,
    pub breakout_atr: f64,
    pub breakout_bars: usize,
    pub require_volume_fade: bool,
    pub require_volume_spike: bool,
    pub volume_multiplier: f64,
}
impl Default for TriangleParams {
    fn default() -> Self {
        Self {
            timeframes: ["5m", "15m", "30m", "1h", "4h"].map(str::to_owned).to_vec(),
            bullish: true,
            bearish: true,
            bullish_ascending: true,
            bullish_descending: true,
            bullish_symmetrical: true,
            bearish_ascending: true,
            bearish_descending: true,
            bearish_symmetrical: true,
            require_pole: false,
            require_pole_correction: false,
            max_pole_correction_pct: 50.,
            require_counter_candle: false,
            max_counter_candle_pct: 40.,
            min_pole_ratio: 1.5,
            max_pole_bars: 30,
            atr_period: 14,
            left_bars: 2,
            right_bars: 2,
            min_wave_atr: 0.7,
            min_bars: 8,
            max_bars: 180,
            min_height_atr: 1.5,
            touch_atr: 0.2,
            min_touches: 5,
            min_compression_pct: 25.,
            flat_pct: 10.,
            min_inside_pct: 90.,
            require_oscillations: false,
            min_upper_third_pct: 20.,
            min_lower_third_pct: 20.,
            min_transitions: 3,
            gap_left_minutes: 60,
            gap_right_minutes: 60,
            breakout_atr: 0.2,
            breakout_bars: 1,
            require_volume_fade: false,
            require_volume_spike: false,
            volume_multiplier: 1.5,
        }
    }
}
fn timeframe(tf: &str) -> Result<Timeframe, Error> {
    let seconds = match tf {
        "1m" => 60,
        "2m" => 120,
        "5m" => 300,
        "10m" => 600,
        "15m" => 900,
        "30m" => 1800,
        "1h" => 3600,
        "2h" => 7200,
        "4h" => 14400,
        "1d" => 86400,
        "1w" => return Ok(Timeframe::MONDAY_WEEK),
        "1M" => return Ok(Timeframe::UtcCalendarMonth),
        _ => return Err(Error::InvalidParams),
    };
    Ok(Timeframe::Fixed {
        seconds,
        alignment_offset_seconds: 0,
    })
}
impl TriangleParams {
    /// Internally tagged serde enums buffer arbitrary-precision JSON decimals
    /// as maps. Reconstitute numbers before decoding the typed parameter set.
    pub fn from_tagged<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        serde_json::from_value(serde_json::Value::deserialize(d)?).map_err(serde::de::Error::custom)
    }
    pub fn validate(&self) -> Result<(), Error> {
        if !(1..=12).contains(&self.timeframes.len())
            || self
                .timeframes
                .iter()
                .enumerate()
                .any(|(i, t)| timeframe(t).is_err() || self.timeframes[..i].contains(t))
            || !(1..=crate::MAX_WINDOW).contains(&self.atr_period)
            || !(1..=2048).contains(&self.max_bars)
            || !(1..=self.max_bars).contains(&self.min_bars)
            || !(4..=512).contains(&self.min_touches)
            || !(1..=2048).contains(&self.max_pole_bars)
            || !(1..=2048).contains(&self.breakout_bars)
            || [self.left_bars, self.right_bars]
                .iter()
                .any(|x| !(1..=256).contains(x))
            || [
                self.min_pole_ratio,
                self.min_wave_atr,
                self.min_height_atr,
                self.touch_atr,
                self.breakout_atr,
                self.volume_multiplier,
            ]
            .iter()
            .any(|x| !(0.0..=10000.).contains(x))
            || self.min_transitions > 511
            || self.min_upper_third_pct + self.min_lower_third_pct > 100.
            || [self.min_compression_pct, self.flat_pct, self.min_inside_pct,
                self.min_lower_third_pct, self.min_upper_third_pct,
                self.max_pole_correction_pct, self.max_counter_candle_pct]
                .iter()
                .any(|x| !(0.0..=100.).contains(x))
        {
            return Err(Error::InvalidParams);
        }
        Ok(())
    }

    /// The finite state horizon per configured timeframe. Each frame needs only
    /// its own candle count; no consumer may substitute a full canonical prefix.
    pub fn warmup_frames(&self, target_unix: i64) -> Result<Vec<TriangleWarmupFrame>, Error> {
        self.validate()?;
        if target_unix < 0 || target_unix % 60 != 0 {
            return Err(Error::InvalidTimestamp);
        }
        let gap_seconds = (i64::from(self.gap_left_minutes) + i64::from(self.gap_right_minutes)) * 60;
        let mut frames = Vec::with_capacity(self.timeframes.len());
        for name in &self.timeframes {
            let frame = timeframe(name.as_str())?;
            let bars = self
                .max_bars
                .checked_add(self.max_pole_bars)
                .map(|value| value.max(self.atr_period as usize))
                .ok_or(Error::ArithmeticOverflow)?;
            if bars > u32::MAX as usize {
                return Err(Error::ArithmeticOverflow);
            }
            let anchor = target_unix
                .checked_sub(gap_seconds)
                .ok_or(Error::TimestampOverflow)?;
            let start = frame
                .boundary_before(anchor, u64::from(bars as u32))?
                .max(0);
            frames.push(TriangleWarmupFrame {
                timeframe: name.clone(),
                bars: bars as u32,
                start_unix: start,
            });
        }
        Ok(frames)
    }
    fn allowed(&self, k: TriangleKind, d: TriangleDirection) -> bool {
        let up = self.bullish
            && match k {
                Ascending => self.bullish_ascending,
                Descending => self.bullish_descending,
                Symmetrical => self.bullish_symmetrical,
            };
        let down = self.bearish
            && match k {
                Ascending => self.bearish_ascending,
                Descending => self.bearish_descending,
                Symmetrical => self.bearish_symmetrical,
            };
        match d {
            Bullish => up,
            Bearish => down,
            Neutral => up || down,
        }
    }
}

/// Direction belongs to the definition, never to the editable parameter map.
#[derive(Debug, Clone, PartialEq)]
pub struct DirectionalTriangles<const BULLISH: bool>(TriangleParams);

/// Separate wire type: a frozen v1 parameter map must never opt into v2 by default.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeometryTriangles<const B: bool> {
    #[serde(flatten)]
    base: DirectionalTriangles<B>,
    pub multi_scale: bool,
    pub min_amplitude_pct: u8,
    pub min_wave_transitions: u16,
    pub use_wicks: bool,
    pub min_quality: u8,
}

impl<const B: bool> Default for GeometryTriangles<B> {
    fn default() -> Self {
        Self {
            base: DirectionalTriangles::default(),
            multi_scale: true,
            min_amplitude_pct: 60,
            min_wave_transitions: 2,
            use_wicks: true,
            min_quality: 0,
        }
    }
}

impl<const B: bool> GeometryTriangles<B> {
    pub const VERSION: u16 = 2;

    pub fn params(&self) -> &TriangleParams {
        self.base.params()
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.params().validate()?;
        if !(1..=100).contains(&self.min_amplitude_pct)
            || self.min_wave_transitions > 511 || self.min_quality > 100
        {
            return Err(Error::InvalidParams);
        }
        Ok(())
    }

    pub fn pivot_windows(&self) -> impl Iterator<Item = (usize, usize)> {
        let p = self.params();
        let (l, r) = (p.left_bars, p.right_bars);
        let mut previous = None;
        [(l, r), ((3 * l).div_ceil(2), r), (2 * l, (3 * r).div_ceil(2)), (3 * l, 2 * r)]
            .into_iter()
            .take(if self.multi_scale { 4 } else { 1 })
            .filter(move |&(left, right)| {
                let pair = (left, right);
                if left > 256 || right > 256 || previous == Some(pair) {
                    return false;
                }
                previous = Some(pair);
                true
            })
    }
}

/// One timeframe's bounded warmup requirement. The start is an exact UTC
/// boundary; consumers must still wait for closed, real-complete input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TriangleWarmupFrame {
    pub timeframe: String,
    pub bars: u32,
    pub start_unix: i64,
}

impl TriangleWarmupFrame {
    /// Count closed buckets before memory admission, without building the close list.
    pub fn boundary_count_until(&self, to_unix: i64) -> Result<usize, Error> {
        let frame = timeframe(&self.timeframe)?;
        if to_unix < 0 || to_unix % 60 != 0 {
            return Err(Error::InvalidTimestamp);
        }
        if self.start_unix >= to_unix {
            return Ok(0);
        }
        frame.boundary_after(self.start_unix, 0)?;
        if let Timeframe::Fixed { seconds, .. } = frame {
            return usize::try_from(to_unix.abs_diff(self.start_unix) / u64::from(seconds))
                .map_err(|_| Error::TimestampOverflow);
        }
        let mut count = 0;
        let mut open = self.start_unix;
        while open < to_unix {
            open = frame.boundary_after(open, 1)?;
            count += usize::from(open <= to_unix);
        }
        Ok(count)
    }

    /// Exact close times of buckets wholly closed before `to_unix`. This loops
    /// only over configured higher-timeframe buckets, never over minutes.
    pub fn boundaries_until(&self, to_unix: i64) -> Result<Vec<i64>, Error> {
        let frame = timeframe(&self.timeframe)?;
        if to_unix < 0 || to_unix % 60 != 0 {
            return Err(Error::InvalidTimestamp);
        }
        let mut closes = Vec::new();
        let mut open = self.start_unix;
        while open < to_unix {
            let close = frame.boundary_after(open, 1)?;
            if close > to_unix {
                break;
            }
            closes.push(close);
            open = close;
        }
        Ok(closes)
    }
}

impl<const B: bool> DirectionalTriangles<B> {
    pub const ID: &'static str = if B { "triangles_bullish" } else { "triangles_bearish" };
    pub const NAME: &'static str = if B { "Бычьи треугольники" } else { "Медвежьи треугольники" };

    fn editable(key: &str) -> bool {
        !matches!(key, "bullish" | "bearish") && !key.starts_with(if B { "bearish" } else { "bullish" })
    }

    pub fn params(&self) -> &TriangleParams { &self.0 }

    pub fn stream(&self, start: i64) -> Result<TriangleStream, Error> {
        TriangleStream::directional(self.0.clone(), start)
    }

    pub fn warmup_frames(&self, target_unix: i64) -> Result<Vec<TriangleWarmupFrame>, Error> {
        self.0.warmup_frames(target_unix)
    }
}

impl<const B: bool> Default for DirectionalTriangles<B> {
    fn default() -> Self {
        Self(TriangleParams { bullish: B, bearish: !B, ..Default::default() })
    }
}

impl<const B: bool> Serialize for DirectionalTriangles<B> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut value = serde_json::to_value(&self.0).map_err(serde::ser::Error::custom)?;
        value.as_object_mut().expect("triangle parameters").retain(|k, _| Self::editable(k));
        value.serialize(serializer)
    }
}

impl<'de, const B: bool> Deserialize<'de> for DirectionalTriangles<B> {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let value = serde_json::Value::deserialize(d)?;
        if !value.as_object().is_some_and(|map| map.keys().all(|k| Self::editable(k))) {
            return Err(D::Error::custom("invalid directional triangle parameters"));
        }
        let mut params: TriangleParams = serde_json::from_value(value).map_err(D::Error::custom)?;
        params.bullish = B;
        params.bearish = !B;
        Ok(Self(params))
    }
}

macro_rules! variants {($name:ident,$($v:ident),+) => {
    #[derive(Debug,Clone,Copy,PartialEq,Eq,Serialize,Deserialize)]
    #[serde(rename_all="camelCase")]
    pub enum $name {$($v),+}
    use $name::*;
}}
variants!(TriangleKind, Ascending, Descending, Symmetrical);
variants!(TriangleDirection, Bullish, Bearish, Neutral);
variants!(
    TriangleState,
    Active,
    BreakoutUp,
    BreakoutDown,
    Invalidated,
    Expired
);
variants!(TriangleSide, Upper, Lower);

#[derive(Debug, Copy, Clone, PartialEq, Serialize, Deserialize)]
pub struct TriangleBar {
    pub open_at: i64,
    pub open: Fixed,
    pub high: Fixed,
    pub low: Fixed,
    pub close: Fixed,
    pub volume: Fixed,
}
#[derive(Debug, Copy, Clone, PartialEq, Serialize, Deserialize)]
pub struct TriangleTouch {
    pub at: i64,
    pub price: Fixed,
    pub side: TriangleSide,
}
#[derive(Debug, Copy, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrianglePole {
    pub start_at: i64,
    pub end_at: i64,
    pub start_price: Fixed,
    pub end_price: Fixed,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Triangle {
    pub id: String,
    pub timeframe: String,
    pub kind: TriangleKind,
    pub direction: TriangleDirection,
    pub state: TriangleState,
    pub start_at: i64,
    pub available_at: i64,
    pub end_at: i64,
    pub upper_start: Fixed,
    pub upper_end: Fixed,
    pub lower_start: Fixed,
    pub lower_end: Fixed,
    pub touches: Vec<TriangleTouch>,
    pub compression_pct: f64,
    pub pole_ratio: f64,
    pub pole: Option<TrianglePole>,
    pub retest_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Tracking {
    // Directional streams only: retain the original slope after delayed disclosure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    projection_at: Option<i64>,
    figure: Triangle,
    initial_upper: Fixed,
    initial_lower: Fixed,
    length: usize,
    volume: f64,
    streak: i32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Stream {
    frame: Timeframe,
    through: Option<i64>,
    atr: AtrState,
    bars: VecDeque<TriangleBar>,
    pivots: VecDeque<TriangleTouch>,
    tracking: Option<Tracking>,
    reserved_to: Option<i64>,
    // The retest tracker can disappear before the next pivot is confirmed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    breakout_open: Option<i64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Run {
    params: TriangleParams,
    streams: Vec<Stream>,
    last: Option<(i64, usize)>,
}
#[derive(Debug, Clone)]
pub struct TriangleEngine(Run, Option<Vec<Option<Tracking>>>);

#[path = "triangle_stream.rs"]
mod minute_stream;
pub use minute_stream::{GeometryPivots, GeometryStream, TriangleGeometry, TriangleMinute, TriangleStream};

#[path = "triangle_selection.rs"]
mod selection;
pub use selection::GeometrySelection;

#[cfg(test)]
#[path = "triangle_tests.rs"]
mod tests;

fn price(v: f64) -> Option<Fixed> {
    (v.is_finite() && v >= 0.5 && v < i128::MAX as f64)
        .then(|| Fixed::from_units(v.round() as i128).ok())
        .flatten()
}

#[derive(Clone, Copy)]
struct Line {
    base: f64,
    slope: f64,
}
impl Line {
    fn at(self, x: i64) -> f64 {
        self.base + self.slope * x as f64
    }
    fn fit(points: &[TriangleTouch], side: TriangleSide, start: i64) -> Option<Self> {
        let (mut n, mut sx, mut sy, mut xx, mut xy) = (0., 0., 0., 0., 0.);
        for t in points.iter().filter(|t| t.side == side) {
            let x = (t.at - start) as f64;
            let y = t.price.units() as f64;
            n += 1.;
            sx += x;
            sy += y;
            xx += x * x;
            xy += x * y;
        }
        let det = n * xx - sx * sx;
        if det <= 0. {
            return None;
        }
        let slope = (n * xy - sx * sy) / det;
        Some(Self {
            base: (sy - slope * sx) / n,
            slope,
        })
    }
}

impl Stream {
    // Pivots alternate. A pullback can separate two independent touches without
    // reaching its own boundary. Try only the deepest such interior deviation.
    fn pullback(points: &[TriangleTouch], wave: f64, tolerance: f64) -> Option<usize> {
        let mut best = None;
        let mut depth = tolerance;
        for (i, w) in points.windows(5).enumerate() {
            let [a, left, mid, right, b] = w else { unreachable!() };
            // Odd input: only removing a pivot on the majority side keeps equal counts.
            if points.len() % 2 == 1 && mid.side != points[0].side {
                continue;
            }
            let sign = if mid.side == Lower { 1. } else { -1. };
            let delta = |t: &TriangleTouch| sign * (t.price.units() - mid.price.units()) as f64;
            if delta(left).min(delta(right)) < wave {
                continue;
            }
            let fraction = (mid.at - a.at) as f64 / (b.at - a.at) as f64;
            let inward = -(delta(a) * (1. - fraction) + delta(b) * fraction);
            if inward > depth {
                depth = inward;
                best = Some(i + 2);
            }
        }
        best
    }

    fn pivot(&mut self, p: &TriangleParams, atr: f64) -> bool {
        let first = self.bars[self.bars.len().saturating_sub(p.max_bars)].open_at;
        while self.pivots.front().is_some_and(|t| t.at < first) {
            self.pivots.pop_front();
        }
        if self.bars.len() <= p.left_bars + p.right_bars || p.right_bars >= p.max_bars {
            return false;
        }
        let index = self.bars.len() - 1 - p.right_bars;
        let b = self.bars[index];
        let mut high = true;
        let mut low = true;
        for j in index - p.left_bars..self.bars.len() {
            if j != index {
                high &= b.high > self.bars[j].high;
                low &= b.low < self.bars[j].low;
                if !high && !low {
                    return false;
                }
            }
        }
        // Outside bars have no known intrabar ordering, never count both extrema.
        if high == low {
            return false;
        }
        let t = TriangleTouch {
            at: b.open_at,
            side: if high { Upper } else { Lower },
            price: if high { b.high } else { b.low },
        };
        if let Some(prev) = self.pivots.back() {
            if prev.side == t.side {
                if (high && prev.price >= t.price) || (!high && prev.price <= t.price) {
                    return false;
                }
                self.pivots.pop_back();
            } else {
                let delta = if high {
                    t.price.units() - prev.price.units()
                } else {
                    prev.price.units() - t.price.units()
                };
                if delta <= 0 || (delta as f64) < atr * p.min_wave_atr {
                    return false;
                }
            }
        }
        self.pivots.push_back(t);
        true
    }

    fn detect(
        &self,
        p: &TriangleParams,
        tf: &str,
        end: i64,
        atr: f64,
        floor: i64,
        mut pending: Option<&mut Option<Tracking>>,
    ) -> Option<Tracking> {
        if self.pivots.len() < p.min_touches {
            return None;
        }
        // Evaluate a bounded set of alternating suffixes, longer support first.
        let count = self.pivots.len().min((p.min_touches + 12).min(512));
        let pivots: Vec<_> = self
            .pivots
            .range(self.pivots.len() - count..)
            .copied()
            .collect();
        let mut selected = Vec::new();
        let tolerance = atr * p.touch_atr + 0.5;
        let extra = count - p.min_touches;
        let candidates = (0..=extra).map(|i| (i, false)).chain((0..extra).map(|i| (i, true)));
        for (offset, fallback) in candidates {
            let points = &pivots[offset..];
            let start = points[0].at;
            if start < floor {
                continue;
            }
            let first = self.bars.partition_point(|b| b.open_at < start);
            let length = self.bars.len() - first;
            if length < p.min_bars {
                continue;
            }
            if length >= p.max_bars {
                continue;
            }
            let mut skipped = None;
            let points = if fallback {
                let Some(i) = Self::pullback(points, atr * p.min_wave_atr, tolerance) else {
                    continue;
                };
                skipped = Some(points[i]);
                selected.clear();
                selected.extend_from_slice(&points[..i]);
                selected.extend_from_slice(&points[i + 1..]);
                selected.as_slice()
            } else {
                points
            };
            let upper = Line::fit(points, Upper, start)?;
            let lower = Line::fit(points, Lower, start)?;
            if let Some(t) = skipped {
                let x = t.at - start;
                let y = t.price.units() as f64;
                if y <= lower.at(x) + tolerance || y >= upper.at(x) - tolerance {
                    continue;
                }
            }
            let height = upper.base - lower.base;
            let width = upper.at(end - start) - lower.at(end - start);
            if height < atr * p.min_height_atr || width <= 0. || width >= height {
                continue;
            }
            let compression = 100. * (1. - width / height);
            if compression + 1e-9 < p.min_compression_pct {
                continue;
            }
            let flat = p.flat_pct * height / 100. / (end - start) as f64;
            let kind = if upper.slope.abs() <= flat && lower.slope > flat {
                Ascending
            } else if lower.slope.abs() <= flat && upper.slope < -flat {
                Descending
            } else if upper.slope < -flat && lower.slope > flat {
                Symmetrical
            } else {
                continue;
            };
            if points.iter().any(|t| {
                let line = if t.side == Upper { upper } else { lower };
                (line.at(t.at - start) - t.price.units() as f64).abs() > tolerance
            }) {
                continue;
            }
            let mut inside = 0;
            let (mut lows, mut highs, mut transitions) = (0usize, 0usize, 0usize);
            let mut last_side = None;
            let mut volumes = [0., 0.];
            let mut broken = false;
            for (j, b) in self.bars.range(first..).enumerate() {
                let x = b.open_at - start;
                let close = b.close.units() as f64;
                let (lo, hi) = (lower.at(x), upper.at(x));
                let within = close >= lo - 0.5 && close <= hi + 0.5;
                if p.require_oscillations {
                    let center = (b.open.units() as f64 + close) / 2.;
                    let third = (hi - lo) / 3.;
                    // The middle third does not interrupt a crossing between extremes.
                    let side = if (lo..=lo + third).contains(&center) {
                        lows += 1;
                        Some(Lower)
                    } else if (hi - third..=hi).contains(&center) {
                        highs += 1;
                        Some(Upper)
                    } else {
                        None
                    };
                    if let Some(side) = side {
                        transitions += usize::from(last_side.is_some_and(|prev| prev != side));
                        last_side = Some(side);
                    }
                }
                inside += usize::from(within);
                if !within && b.open_at >= points.last()?.at {
                    broken = true;
                    break;
                }
                volumes[usize::from(j >= length / 2)] += b.volume.units() as f64;
            }
            if broken
                || (inside as f64) * 100. < p.min_inside_pct * length as f64
                || (p.require_oscillations
                    && (transitions < p.min_transitions
                        || (lows as f64) * 100. < p.min_lower_third_pct * length as f64
                        || (highs as f64) * 100. < p.min_upper_third_pct * length as f64))
                || (p.require_volume_fade
                    && volumes[1] / (length - length / 2) as f64
                        >= volumes[0] / (length / 2) as f64)
            {
                continue;
            }
            let Some((direction, pole, ratio, _)) = impulse(&self.bars, first, p, atr, upper, lower, kind, false) else {
                continue;
            };
            let (Some(us), Some(ls), Some(ue), Some(le)) = (
                price(upper.base),
                price(lower.base),
                price(upper.at(end - start)),
                price(lower.at(end - start)),
            ) else {
                continue;
            };
            if us <= ls || ue <= le {
                continue;
            }
            let figure = Triangle {
                id: format!("tri:v1:{tf}:{start}:{end}"),
                timeframe: tf.to_owned(),
                kind,
                direction,
                state: Active,
                start_at: start,
                available_at: end,
                end_at: end,
                upper_start: us,
                lower_start: ls,
                upper_end: ue,
                lower_end: le,
                touches: points.to_vec(),
                compression_pct: compression,
                pole_ratio: ratio,
                pole,
                retest_at: None,
            };
            let tracking = Tracking {
                projection_at: None,
                figure,
                initial_upper: ue,
                initial_lower: le,
                length,
                volume: (volumes[0] + volumes[1]) / length as f64,
                streak: 0,
            };
            // A neutral suffix cannot win over an already directional shorter suffix.
            if direction == Neutral && let Some(slot) = pending.as_deref_mut() {
                if slot.is_none() { *slot = Some(tracking); }
                continue;
            }
            return Some(tracking);
        }
        None
    }
}

fn impulse(
    bars: &VecDeque<TriangleBar>, first: usize, p: &TriangleParams, atr: f64,
    upper: Line, lower: Line, kind: TriangleKind, measure_correction: bool,
) -> Option<(TriangleDirection, Option<TrianglePole>, f64, Option<f64>)> {
    let mut direction = Neutral;
    let mut pole = None;
    let mut peak_index = 0;
    let mut ratio = 0.;
    if first > 1 {
        let last = bars[first - 1].close;
        let mut origin = first.saturating_sub(p.max_pole_bars + 1);
        for j in origin..first - 1 {
            if (last.units() - bars[j].close.units()).abs() > (last.units() - bars[origin].close.units()).abs() {
                origin = j;
            }
        }
        let delta = last.units() - bars[origin].close.units();
        // Incoming closes determine the side, not a later swing inside the figure.
        if delta != 0 {
            let mut peak = origin + 1;
            let price = |i: usize| if delta > 0 { bars[i].high } else { bars[i].low };
            for i in origin + 2..=first {
                if (delta > 0 && price(i) > price(peak)) || (delta < 0 && price(i) < price(peak)) {
                    peak = i;
                }
            }
            let size = (price(peak).units() - bars[origin].close.units()).abs() as f64;
            ratio = size / (upper.base - lower.base);
            if size >= atr * p.min_wave_atr {
                direction = if delta > 0 { Bullish } else { Bearish };
            }
            if direction != Neutral && ratio >= p.min_pole_ratio {
                pole = Some(TrianglePole {
                    start_at: bars[origin + 1].open_at, end_at: bars[(peak + 1).min(first)].open_at,
                    start_price: bars[origin].close, end_price: price(peak),
                });
                peak_index = peak;
            }
        }
    }
    if (p.require_pole && pole.is_none()) || !p.allowed(kind, direction) { return None; }
    let mut correction_pct = None;
    if p.require_pole_correction || p.require_counter_candle || (measure_correction && pole.is_some()) {
        let impulse = pole.as_ref()?;
        let sign = if direction == Bullish { 1. } else { -1. };
        let base = sign * impulse.start_price.units() as f64;
        let extreme = sign * impulse.end_price.units() as f64;
        let largest_body = bars.range(peak_index..)
            .map(|b| sign * (b.open.units() - b.close.units()) as f64).fold(0., f64::max);
        let size = extreme - base;
        let correction = extreme - sign * (upper.base + lower.base) / 2.;
        if size <= 0.
            || (p.require_pole_correction && correction > size * p.max_pole_correction_pct / 100.)
            || (p.require_counter_candle && largest_body > size * p.max_counter_candle_pct / 100.)
        { return None; }
        correction_pct = Some(100. * correction.max(0.) / size);
    }
    Some((direction, pole, ratio, correction_pct))
}

impl Tracking {
    fn advance(&mut self, p: &TriangleParams, b: TriangleBar, end: i64, atr: f64) -> bool {
        let t = &mut self.figure;
        let elapsed = (end - t.start_at) as f64 / (self.projection_at.unwrap_or(t.available_at) - t.start_at) as f64;
        let project =
            |a: Fixed, b: Fixed| price(a.units() as f64 + (b.units() - a.units()) as f64 * elapsed);
        self.length += 1;
        let edges = project(t.upper_start, self.initial_upper)
            .zip(project(t.lower_start, self.initial_lower))
            .filter(|(u, l)| u > l);
        let Some((upper, lower)) = edges else {
            if t.state == Active {
                t.state = Expired
            }
            return false;
        };
        let up = (b.close.units() - upper.units()) as f64;
        let down = (lower.units() - b.close.units()) as f64;
        if t.state != Active {
            let retest = match t.state {
                BreakoutUp => {
                    up > 0. && (b.low.units() - upper.units()) as f64 <= p.touch_atr * atr
                }
                BreakoutDown => {
                    down > 0. && (lower.units() - b.high.units()) as f64 <= p.touch_atr * atr
                }
                _ => false,
            };
            if !retest {
                return self.length < p.max_bars;
            }
            t.retest_at = Some(end);
            return false;
        }
        t.end_at = end;
        t.upper_end = upper;
        t.lower_end = lower;
        if self.length >= p.max_bars {
            t.state = Expired;
            return false;
        }
        let side = if up > atr * p.breakout_atr {
            1
        } else if down > atr * p.breakout_atr {
            -1
        } else {
            0
        };
        self.streak = if side != 0 && side == self.streak.signum() {
            self.streak + side
        } else {
            side
        };
        if self.streak.unsigned_abs() as usize >= p.breakout_bars {
            let direction = if side == 1 { Bullish } else { Bearish };
            if (t.direction != Neutral && t.direction != direction)
                || !p.allowed(t.kind, direction)
                || (p.require_volume_spike
                    && (b.volume.units() as f64) < self.volume * p.volume_multiplier)
            {
                t.state = Invalidated;
                return false;
            }
            t.direction = direction;
            t.state = if side == 1 { BreakoutUp } else { BreakoutDown };
        }
        true
    }
}

impl TriangleEngine {
    pub fn encode_frames(&self, source: &Identity, context: &str, counts: &[u32]) -> Result<Vec<u8>, Error> {
        source.validate()?;
        checkpoint::encode(context, (source, &self.0, &self.1, counts))
    }

    pub fn restore_frames(bytes: &[u8], source: &Identity, context: &str, params: &TriangleParams) -> Result<(Self,Vec<u32>), Error> {
        let (id,run,pending,counts): (Identity, Run, Option<Vec<Option<Tracking>>>, Vec<u32>) = checkpoint::decode(bytes, context)?;
        if &id != source || pending.is_none() || counts.len()!=params.timeframes.len() { return Err(Error::IncompatibleCheckpoint); }
        Ok((Self::restore_run(run,params,pending)?,counts))
    }
    pub fn new(params: TriangleParams) -> Result<Self, Error> {
        params.validate()?;
        let mut streams = Vec::new();
        for tf in &params.timeframes {
            streams.push(Stream {
                frame: timeframe(tf)?,
                through: None,
                atr: AtrState::new(params.atr_period)?,
                bars: VecDeque::new(),
                pivots: VecDeque::new(),
                tracking: None,
                reserved_to: None,
                breakout_open: None,
            });
        }
        Ok(Self(Run {
            params,
            streams,
            last: None,
        }, None))
    }

    /// Directional engines retain a neutral candidate across frames. This is
    /// the direct per-timeframe entry point; callers supply saved closed bars.
    pub fn directional(params: TriangleParams) -> Result<Self, Error> {
        let mut engine = Self::new(params)?;
        engine.1 = Some(vec![None; engine.0.streams.len()]);
        Ok(engine)
    }
    pub fn encode_checkpoint(&self, source: &Identity) -> Result<Vec<u8>, Error> {
        if self.1.is_some() { return Err(Error::IncompatibleCheckpoint); }
        source.validate()?;
        checkpoint::encode("triangles", (source, &self.0))
    }
    pub fn from_checkpoint(
        bytes: &[u8],
        source: &Identity,
        params: &TriangleParams,
    ) -> Result<Self, Error> {
        source.validate()?;
        params.validate()?;
        let (identity, run): (Identity, Run) = checkpoint::decode(bytes, "triangles")?;
        if identity != *source {
            return Err(Error::IncompatibleCheckpoint);
        }
        Self::restore_run(run, params, None)
    }
    fn restore_run(run: Run, params: &TriangleParams, pending: Option<Vec<Option<Tracking>>>) -> Result<Self, Error> {
        if run.params != *params {
            return Err(Error::IncompatibleCheckpoint);
        }
        if pending.as_ref().is_some_and(|slots| slots.len() != run.streams.len())
            || run.streams.len() != params.timeframes.len()
            || run.last
                != run
                    .streams
                    .iter()
                    .enumerate()
                    .filter_map(|(i, s)| s.through.map(|at| (at, i)))
                    .max()
        {
            return Err(Error::InvalidCheckpoint);
        }
        for (i, (s, tf)) in run.streams.iter().zip(&params.timeframes).enumerate() {
            if s.frame != timeframe(tf)?
                || s.breakout_open.is_some_and(|open| bucket(s.frame, open).ok() != s.reserved_to.map(|end| (open, end))
                    || s.tracking.as_ref().is_some_and(|t| t.figure.state == Active))
                || !s.atr.valid(params.atr_period)
                || s.bars.len() > params.max_bars + params.max_pole_bars
                || s.pivots.len() > params.max_bars
                || s.tracking.as_ref().is_some_and(|t| {
                    (pending.is_none() && t.projection_at.is_some())
                        || t.figure.timeframe != *tf
                        || t.figure.touches.len() > 512
                        || t.figure.available_at <= t.figure.start_at
                        || t.length > params.max_bars
                })
            {
                return Err(Error::InvalidCheckpoint);
            }
            if let Some(slots) = &pending {
                let waiting = slots[i].as_ref();
                if s.reserved_to.is_some_and(|end| end <= 0 || s.through.is_none_or(|at| end > at)
                    || !bucket(s.frame, end - 1).is_ok_and(|(_, close)| close == end))
                    || (waiting.is_some() && s.tracking.as_ref().is_some_and(|t| t.figure.state == Active)) {
                    return Err(Error::InvalidCheckpoint);
                }
                for (tracked, neutral) in [(waiting, true), (s.tracking.as_ref(), false)] {
                    let Some(t) = tracked else { continue };
                    let f = &t.figure;
                    let origin = t.projection_at.unwrap_or(f.available_at);
                    let breakout = if params.bullish { BreakoutUp } else { BreakoutDown };
                    let id = if t.projection_at.is_some() { "tri:confirmed:v1" } else { "tri:v1" };
                    if f.timeframe != *tf || f.id != format!("{id}:{tf}:{}:{}", f.start_at, f.available_at)
                        || !params.allowed(f.kind, f.direction) || (f.direction == Neutral) != neutral
                        || (neutral && (f.pole.is_some() || params.require_pole || params.require_pole_correction || params.require_counter_candle))
                        || (f.state != Active && (neutral || f.state != breakout))
                        || f.retest_at.is_some() || f.available_at > f.end_at || origin <= f.start_at
                        || t.projection_at.is_some_and(|at| at >= f.available_at || f.available_at != f.end_at || f.state != breakout)
                        || !(params.min_bars..params.max_bars).contains(&t.length) || t.length > s.bars.len()
                        || s.bars[s.bars.len() - t.length].open_at != f.start_at
                        || s.frame.boundary_after(f.start_at, t.length as u64).ok() != s.through
                        || !s.bars.iter().skip(s.bars.len() - t.length + params.min_bars - 1)
                            .any(|b| s.frame.boundary_after(b.open_at, 1) == Ok(origin))
                        || !s.bars.iter().any(|b| s.frame.boundary_after(b.open_at, 1) == Ok(f.end_at))
                        || !s.through.is_some_and(|at| f.end_at <= at && (f.state != Active || f.end_at == at))
                        || (!neutral && s.reserved_to != Some(f.end_at))
                        || (neutral && s.breakout_open.or(s.reserved_to).is_some_and(|at| at > f.start_at))
                        || !(params.min_touches..=512).contains(&f.touches.len())
                        || f.touches.first().is_none_or(|pt| pt.at != f.start_at)
                        || f.touches.iter().any(|pt| pt.at < f.start_at || pt.at >= origin)
                        || f.touches.windows(2).any(|w| w[0].at >= w[1].at)
                        || t.initial_upper <= t.initial_lower || f.upper_start <= f.lower_start || f.upper_end <= f.lower_end
                        || t.streak.unsigned_abs() as usize > params.breakout_bars
                        || (f.state == Active && t.streak.unsigned_abs() as usize == params.breakout_bars)
                        || (f.state == breakout && t.streak != if params.bullish { params.breakout_bars as i32 } else { -(params.breakout_bars as i32) })
                    { return Err(Error::InvalidCheckpoint); }
                }
            }
        }
        Ok(Self(run, pending))
    }
    pub fn step(
        &mut self,
        tf: &str,
        close_at: i64,
        bar: Option<TriangleBar>,
    ) -> Result<Vec<Triangle>, Error> {
        let i = self.0.params
            .timeframes
            .iter()
            .position(|v| v == tf)
            .ok_or(Error::InvalidParams)?;
        self.step_index(i, close_at, bar)
    }

    fn step_index(&mut self, i: usize, close_at: i64, bar: Option<TriangleBar>) -> Result<Vec<Triangle>, Error> {
        let Run { params: p, streams, last } = &mut self.0;
        let tf = &p.timeframes[i];
        if close_at <= 0 || last.is_some_and(|prev| prev >= (close_at, i)) {
            return Err(Error::InvalidTimestamp);
        }
        let (open, end) = bucket(streams[i].frame, close_at - 1)?;
        if end != close_at || bar.is_some_and(|b| b.open_at != open) {
            return Err(Error::InvalidTimestamp);
        }
        if let Some(expected) = streams[i].through
            && expected != open
        {
            return Err(Error::NonContiguous {
                expected,
                actual: open,
            });
        }
        let blocked = streams.iter().enumerate().any(|(j, s)| {
            j != i
                && s.tracking
                    .as_ref()
                    .is_some_and(|t| t.figure.state == Active)
        });
        // All earlier reservations start before this close. Only the rightmost
        // padded end can intersect a newly discovered interval ending now.
        let floor = streams
            .iter()
            .enumerate()
            .filter_map(|(j, s)| {
                s.breakout_open.or_else(|| s.reserved_to.map(|end| {
                    end + if i == j {
                        0
                    } else {
                        60 * (i64::from(p.gap_left_minutes) + i64::from(p.gap_right_minutes))
                    }
                }))
            })
            .max()
            .unwrap_or(i64::MIN);
        let s = &mut streams[i];
        let mut pending = self.1.as_mut().map(|slots| &mut slots[i]);
        let atr = s.atr.update(bar.map(|b| (b.high, b.low, b.close)))?;
        *last = Some((close_at, i));
        s.through = Some(close_at);
        let mut output = Vec::new();
        let Some(bar) = bar else {
            if let Some(slot) = pending { *slot = None; }
            s.bars.clear();
            s.pivots.clear();
            if let Some(mut tracked) = s.tracking.take()
                && tracked.figure.state == Active
            {
                tracked.figure.state = Invalidated;
                output.push(tracked.figure)
            }
            return Ok(output);
        };
        s.bars.push_back(bar);
        if s.bars.len() > p.max_bars + p.max_pole_bars {
            s.bars.pop_front();
        }
        let Some(atr) = atr else { return Ok(output) };
        let atr = atr.units() as f64;
        let pivot = s.pivot(p, atr);
        if let Some(mut t) = s.tracking.take() {
            let active = t.figure.state == Active;
            let keep = t.advance(p, bar, close_at, atr);
            if active {
                s.reserved_to = Some(t.figure.end_at);
                s.breakout_open = matches!(t.figure.state, BreakoutUp | BreakoutDown).then_some(open);
            }
            if active || t.figure.retest_at.is_some() {
                output.push(t.figure.clone());
            }
            if keep {
                s.tracking = Some(t);
            }
            if active {
                return Ok(output);
            }
        }
        // Only a confirmed side can reserve. Keep the original projection origin
        // internally for retests, but never backdate public availability.
        if let Some(slot) = pending.as_deref_mut()
            && let Some(mut t) = slot.take()
            && !blocked && t.figure.start_at >= floor
            && t.advance(p, bar, close_at, atr)
        {
            if t.figure.direction == Neutral {
                *slot = Some(t);
            } else {
                t.figure.id = format!("tri:confirmed:v1:{tf}:{}:{close_at}", t.figure.start_at);
                t.projection_at = Some(t.figure.available_at);
                t.figure.available_at = close_at;
                output.push(t.figure.clone());
                s.reserved_to = Some(close_at);
                s.breakout_open = Some(open);
                s.tracking = Some(t);
                return Ok(output);
            }
        }
        if !blocked
            && pivot
            && atr > 0.
            && let Some(t) = s.detect(p, tf, close_at, atr, floor, pending.as_deref_mut())
        {
            if let Some(slot) = pending { *slot = None; }
            s.reserved_to = Some(close_at);
            s.breakout_open = None;
            output.push(t.figure.clone());
            s.tracking = Some(t);
        }
        Ok(output)
    }
}
