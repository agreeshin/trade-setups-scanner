use super::*;

#[path = "triangle_geometry.rs"]
mod geometry;
pub use geometry::TriangleGeometry;

#[path = "triangle_tracking.rs"]
mod tracking;
pub use tracking::GeometryStream;

#[derive(Clone, Serialize, Deserialize)]
struct Scale {
    left: usize,
    right: usize,
    paths: Vec<VecDeque<TriangleTouch>>,
}

/// One source timeframe. All scales share minute aggregation, bars and Wilder ATR.
#[derive(Clone, Serialize, Deserialize)]
pub struct GeometryPivots {
    next: i64,
    partial: Bucket,
    high_at: i64,
    low_at: i64,
    atr: AtrState,
    close_atr: Option<Fixed>,
    params: TriangleParams,
    min_amplitude_pct: u8,
    min_wave_transitions: u16,
    use_wicks: bool,
    min_quality: u8,
    bars: VecDeque<TriangleBar>,
    first: VecDeque<Option<TriangleSide>>,
    scales: Vec<Scale>,
    history: usize,
}

impl GeometryPivots {
    pub fn new<const B: bool>(
        p: &GeometryTriangles<B>,
        tf: &str,
        start: i64,
    ) -> Result<Self, Error> {
        p.validate()?;
        let base = p.params();
        if start % 60 != 0 || !base.timeframes.iter().any(|name| name == tf) {
            return Err(Error::InvalidParams);
        }
        let frame = timeframe(tf)?;
        let (open, end) = bucket(frame, start)?;
        let scales: Vec<_> = p
            .pivot_windows()
            .map(|(left, right)| Scale {
                left,
                right,
                paths: vec![VecDeque::new()],
            })
            .collect();
        let window = scales.iter().map(|s| s.left + s.right + 1).max().unwrap();
        Ok(Self {
            next: start,
            partial: Bucket {
                frame,
                open,
                end,
                bar: None,
                observed: 0,
                gap: false,
            },
            high_at: start,
            low_at: start,
            atr: AtrState::new(base.atr_period)?,
            close_atr: None,
            params: base.clone(),
            min_amplitude_pct: p.min_amplitude_pct,
            min_wave_transitions: p.min_wave_transitions,
            use_wicks: p.use_wicks,
            min_quality: p.min_quality,
            bars: VecDeque::new(),
            first: VecDeque::new(),
            scales,
            history: window.max(base.max_bars + base.max_pole_bars),
        })
    }

    pub fn paths(&self) -> impl Iterator<Item = (usize, usize, &VecDeque<TriangleTouch>)> {
        self.scales
            .iter()
            .flat_map(|s| s.paths.iter().map(|path| (s.left, s.right, path)))
    }

    /// True only at a close that confirms a new or stronger pivot. Discard on error.
    pub fn step(&mut self, at: i64, row: Option<TriangleMinute>) -> Result<bool, Error> {
        if at != self.next {
            return Err(Error::NonContiguous {
                expected: self.next,
                actual: at,
            });
        }
        self.next = at.checked_add(60).ok_or(Error::TimestampOverflow)?;
        let b = &mut self.partial;
        if let Some(r) = row {
            if b.bar.is_none_or(|old| r.high > old.high) {
                self.high_at = at;
            }
            if b.bar.is_none_or(|old| r.low < old.low) {
                self.low_at = at;
            }
        }
        b.push(at, row)?;
        if self.next != b.end {
            return Ok(false);
        }
        self.finish_bar()
    }

    fn saved_bar(
        &mut self,
        end: i64,
        bar: Option<TriangleBar>,
        extrema: Option<(i64, i64)>,
    ) -> Result<bool, Error> {
        let (open, close) = bucket(self.partial.frame, end - 1)?;
        if close != end
            || bar.is_some_and(|b| b.open_at != open)
            || (self.next != 0 && self.next != open)
        {
            return Err(Error::InvalidTimestamp);
        }
        if bar.is_some() {
            let (h, l) = extrema.ok_or(Error::InvalidParams)?;
            if [h, l]
                .into_iter()
                .any(|at| at % 60 != 0 || !(open..end).contains(&at))
            {
                return Err(Error::InvalidTimestamp);
            }
            (self.high_at, self.low_at) = (h, l);
        }
        self.next = end;
        self.partial.bar = bar;
        self.finish_bar()
    }

    fn finish_bar(&mut self) -> Result<bool, Error> {
        let b = &mut self.partial;
        (b.open, b.end) = bucket(b.frame, self.next)?;
        let bar = b.bar.take();
        let atr = self.atr.update(bar.map(|v| (v.high, v.low, v.close)))?;
        self.close_atr = atr;
        b.gap = bar.is_none();
        let Some(bar) = bar else {
            b.observed = 0;
            self.bars.clear();
            self.first.clear();
            for s in &mut self.scales {
                s.paths.truncate(1);
                s.paths[0].clear();
            }
            return Ok(false);
        };
        b.observed = b.observed.saturating_add(1);
        if self.bars.len() == self.history {
            self.bars.pop_front();
            self.first.pop_front();
        }
        self.bars.push_back(bar);
        self.first.push_back(match self.high_at.cmp(&self.low_at) {
            std::cmp::Ordering::Less => Some(Upper),
            std::cmp::Ordering::Greater => Some(Lower),
            std::cmp::Ordering::Equal => None,
        });
        let Some(atr) = atr else { return Ok(false) };
        let wave = atr.units() as f64 * self.params.min_wave_atr;
        let floor = self.bars[self.bars.len().saturating_sub(self.params.max_bars)].open_at;
        let mut changed = false;
        for s in &mut self.scales {
            for path in &mut s.paths {
                while path.front().is_some_and(|p| p.at < floor) {
                    path.pop_front();
                }
            }
            if self.bars.len() <= s.left + s.right || s.right >= self.params.max_bars {
                continue;
            }
            let i = self.bars.len() - 1 - s.right;
            let mid = self.bars[i];
            let (mut high, mut low) = (true, true);
            for other in self
                .bars
                .range(i - s.left..i)
                .chain(self.bars.range(i + 1..))
            {
                high &= mid.high > other.high;
                low &= mid.low < other.low;
                if !high && !low {
                    break;
                }
            }
            if !high && !low {
                continue;
            }
            let touch = |side| TriangleTouch {
                side,
                at: mid.open_at,
                price: if side == Upper { mid.high } else { mid.low },
            };
            if high && low && self.first[i].is_none() {
                // Keep one alternative per last side, never a Cartesian tree of past ties.
                let mut alternatives = Vec::with_capacity(2);
                for side in [Upper, Lower] {
                    let mut path = s
                        .paths
                        .iter()
                        .find(|p| p.back().is_some_and(|v| v.side != side))
                        .unwrap_or(&s.paths[0])
                        .clone();
                    changed |= append(&mut path, touch(side), wave);
                    if !alternatives.contains(&path) {
                        alternatives.push(path);
                    }
                }
                s.paths = alternatives;
            } else {
                let side = if high && low {
                    self.first[i].unwrap()
                } else if high {
                    Upper
                } else {
                    Lower
                };
                for path in &mut s.paths {
                    if append(path, touch(side), wave) {
                        changed = true;
                    } else if high && low {
                        changed |=
                            append(path, touch(if side == Upper { Lower } else { Upper }), wave);
                    }
                }
            }
        }
        Ok(changed)
    }
}

fn append(path: &mut VecDeque<TriangleTouch>, t: TriangleTouch, wave: f64) -> bool {
    if let Some(prev) = path.back() {
        let delta = if t.side == Upper {
            t.price.units() - prev.price.units()
        } else {
            prev.price.units() - t.price.units()
        };
        if delta <= 0 {
            return false;
        }
        if t.side == prev.side {
            path.pop_back();
        } else if (delta as f64) < wave {
            return false;
        }
    }
    path.push_back(t);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minute(high: i128, low: i128) -> TriangleMinute {
        let f = |v| Fixed::from_units(v * Fixed::SCALE).unwrap();
        TriangleMinute {
            open: Some(f(100)),
            high: f(high),
            low: f(low),
            close: f(100),
            volume: f(1),
        }
    }

    fn run<const B: bool>(tie: bool) -> GeometryPivots {
        let mut p = GeometryTriangles::<B>::default();
        p.base.0.timeframes = vec!["2m".into()];
        p.base.0.atr_period = 2;
        p.base.0.max_bars = 12;
        let mut s = GeometryPivots::new(&p, "2m", 0).unwrap();
        for i in 0..22 {
            let r = match i {
                12 if tie => minute(120, 80),
                12 if B => minute(120, 98),
                12 => minute(102, 80),
                13 => minute(120, 80),
                _ => minute(102, 98),
            };
            let changed = s.step(i * 60, Some(r)).unwrap();
            assert_eq!(changed, matches!(i, 17 | 19 | 21));
            for (_, right, path) in s.paths() {
                assert_eq!(path.len(), usize::from(i >= 13 + 2 * right as i64));
            }
        }
        s
    }

    #[test]
    fn first_extreme_is_mirrored_and_confirmed_on_its_own_scale() {
        for (s, side) in [(run::<true>(false), Upper), (run::<false>(false), Lower)] {
            assert_eq!(s.paths().count(), 4);
            for (_, _, path) in s.paths() {
                assert_eq!(path[0].at, 720);
                assert_eq!(path[0].side, side);
            }
        }
    }

    #[test]
    fn same_minute_alternatives_stay_bounded_and_reset_on_gap() {
        let mut s = run::<true>(true);
        assert_eq!(s.paths().count(), 8);
        for i in 22..600 {
            let r = if i % 14 == 0 {
                minute(120, 80)
            } else {
                minute(102, 98)
            };
            s.step(i * 60, Some(r)).unwrap();
            assert!(s.paths().count() <= 8 && s.bars.len() <= s.history);
            for (_, _, path) in s.paths() {
                assert!(path.len() <= 12);
                assert!(
                    path.iter()
                        .zip(path.iter().skip(1))
                        .all(|(a, b)| a.at < b.at && a.side != b.side)
                );
            }
        }
        s.step(600 * 60, None).unwrap();
        s.step(601 * 60, Some(minute(102, 98))).unwrap();
        assert!(s.bars.is_empty() && s.first.is_empty() && s.paths().all(|(_, _, p)| p.is_empty()));
    }
}
