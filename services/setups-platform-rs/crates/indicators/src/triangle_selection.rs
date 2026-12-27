use super::*;

/// Frozen endpoints, not the full touch history. One bounded queue per source TF.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Footprint {
    start: i64,
    end: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    breakout_open: Option<i64>,
    upper: [Fixed; 2],
    lower: [Fixed; 2],
}

impl Footprint {
    fn duplicate(&self, new: &Self, left: i64, right: i64) -> bool {
        let start = self.start.max(new.start);
        let end = self.end.min(new.end);
        let duration = self.end - self.start;
        let other = new.end - new.start;
        // Padding can absorb alignment jitter, never bridge disjoint figures.
        // Compare both projected edges, not just the price at the apex.
        if end <= start {
            return false;
        }
        // Only a neutral figure first disclosed at breakout can still overlap
        // its successor. Do not inflate that single bar with cross-TF padding.
        let (left, right) = if self.breakout_open.is_some_and(|open| new.start >= open) {
            (0, 0)
        } else {
            (left, right)
        };
        let padded = end - start
            + left.min((self.start - new.start).abs())
            + right.min((self.end - new.end).abs());
        let longer = duration.max(other);
        if self.start != new.start && (duration.min(other) * 2 < longer || padded * 10 < longer * 7)
        {
            return false;
        }
        let span = |f: &Self| (f.upper[0].units() - f.lower[0].units()) as f64;
        let width = span(self).min(span(new));
        let mut upper_error = 0.0_f64;
        let mut lower_error = 0.0_f64;
        let mut shared = 0.0;
        let mut envelope = 0.0;
        for at in [start, end] {
            let value = |f: &Self, edge: [Fixed; 2]| {
                edge[0].units() as f64
                    + (edge[1].units() - edge[0].units()) as f64 * (at - f.start) as f64
                        / (f.end - f.start) as f64
            };
            let (u, l) = (value(self, self.upper), value(self, self.lower));
            let (v, m) = (value(new, new.upper), value(new, new.lower));
            upper_error = upper_error.max((u - v).abs());
            lower_error = lower_error.max((l - m).abs());
            shared += (u.min(v) - l.max(m)).max(0.0);
            envelope += u.max(v) - l.min(m);
        }
        // A shared edge can pivot around a later support. Require overlap of
        // both the time window and price corridor, not just a common apex.
        upper_error.max(lower_error) <= 0.10 * width + 0.5
            || (duration.min(other) * 2 >= longer && padded * 10 >= longer * 7
                && (shared >= 0.70 * envelope
                    || (upper_error.min(lower_error) <= 0.16 * width + 0.5
                        && shared >= 0.50 * envelope)))
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct GeometrySelection<const B: bool> {
    recent: Vec<VecDeque<Footprint>>,
    left: i64,
    right: i64,
    last: Option<i64>,
}

impl<const B: bool> GeometrySelection<B> {
    const LIMIT: usize = 256;

    pub(super) fn valid(&self, expected: &Self, start: i64, last: Option<i64>) -> bool {
        self.last == last
            && self.left == expected.left
            && self.right == expected.right
            && self.recent.len() == expected.recent.len()
            && self.recent.iter().all(|q| {
                q.len() <= Self::LIMIT
                    && q.iter().all(|f| {
                        f.start >= start
                            && f.start < f.end
                            && f.breakout_open.is_none_or(|open| open > f.start && open < f.end && open % 60 == 0)
                            && last.is_some_and(|at| f.end <= at)
                            && f.start % 60 == 0
                            && f.end % 60 == 0
                            && f.upper[0] > f.lower[0]
                            && f.upper[1] > f.lower[1]
                    })
                    && q.iter().zip(q.iter().skip(1)).all(|(a, b)| a.end <= b.end)
            })
    }

    pub fn new(params: &GeometryTriangles<B>) -> Result<Self, Error> {
        params.validate()?;
        let p = params.params();
        Ok(Self {
            recent: vec![VecDeque::new(); p.timeframes.len()],
            left: i64::from(p.gap_left_minutes) * 60,
            right: i64::from(p.gap_right_minutes) * 60,
            last: None,
        })
    }

    /// Submit all confirmed directional candidates at a single knowledge boundary.
    /// Neutral hypotheses stay with the caller until a directional breakout.
    pub fn select(
        &mut self,
        at: i64,
        batch: Vec<(usize, TriangleGeometry)>,
    ) -> Result<Vec<(usize, TriangleGeometry)>, Error> {
        self.choose(at, batch, |g| {
            (
                g.direction,
                g.quality,
                Footprint {
                    start: g.touches.first().map_or(-1, |t| t.at),
                    end: at,
                    breakout_open: None,
                    upper: [g.upper_start, g.upper_end],
                    lower: [g.lower_start, g.lower_end],
                },
            )
        })
    }

    pub(super) fn register(
        &mut self,
        at: i64,
        batch: Vec<(usize, (Tracking, u8))>,
    ) -> Result<Vec<(usize, (Tracking, u8))>, Error> {
        self.choose(at, batch, |(tracking, quality)| {
            let f = &tracking.figure;
            (
                f.direction,
                *quality,
                Footprint {
                    start: f.start_at,
                    end: at,
                    breakout_open: tracking.projection_at.map(|_| {
                        bucket(timeframe(&f.timeframe).expect("validated frame"), at - 1)
                            .expect("validated close").0
                    }),
                    upper: [f.upper_start, f.upper_end],
                    lower: [f.lower_start, f.lower_end],
                },
            )
        })
    }

    fn choose<T>(
        &mut self,
        at: i64,
        mut batch: Vec<(usize, T)>,
        describe: impl Fn(&T) -> (TriangleDirection, u8, Footprint),
    ) -> Result<Vec<(usize, T)>, Error> {
        if at <= 0 || self.last.is_some_and(|last| last >= at) {
            return Err(Error::InvalidTimestamp);
        }
        let direction = if B { Bullish } else { Bearish };
        if batch.iter().any(|(i, g)| {
            let (side, _, f) = describe(g);
            *i >= self.recent.len()
                || side != direction
                || f.start < 0
                || f.start >= at
                || f.upper[0] <= f.lower[0]
                || f.upper[1] <= f.lower[1]
        }) {
            return Err(Error::InvalidParams);
        }
        self.last = Some(at);
        for q in &mut self.recent {
            q.retain(|f| at - f.end <= 2 * (f.end - f.start) + self.left + self.right);
        }
        batch.sort_by_key(|(i, g)| (std::cmp::Reverse(describe(g).1), *i));
        batch.retain(|(i, g)| {
            let new = describe(g).2;
            if self.recent.iter().enumerate().any(|(j, q)| {
                let (left, right) = if *i == j {
                    (0, 0)
                } else {
                    (self.left, self.right)
                };
                q.iter().any(|f| {
                    // Same timeframe, start and disclosure time share one figure ID.
                    (*i == j && f.start == new.start && f.end == new.end)
                        || f.duplicate(&new, left, right)
                })
            }) {
                return false;
            }
            let q = &mut self.recent[*i];
            if q.len() == Self::LIMIT {
                q.pop_front();
            }
            q.push_back(new);
            true
        });
        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fit(start: i64, shift: i128, quality: u8) -> TriangleGeometry {
        let price = |n| Fixed::from_units((n + shift) * Fixed::SCALE).unwrap();
        TriangleGeometry {
            quality,
            kind: Symmetrical,
            direction: Bullish,
            upper_start: price(120),
            lower_start: price(80),
            upper_end: price(110),
            lower_end: price(90),
            touches: vec![TriangleTouch {
                at: start,
                side: Upper,
                price: price(120),
            }],
            compression_pct: 50.,
            inside: 10,
            length: 10,
            pole: None,
            pole_ratio: 0.,
            correction_pct: None,
            wave_transitions: 3,
            mean_volume: 1.,
            volume_faded: false,
        }
    }

    #[test]
    fn quality_then_timeframe_then_input_order_without_repainting() {
        let mut s = GeometrySelection::new(&GeometryTriangles::<true>::default()).unwrap();
        let winner = fit(0, 1, 90);
        let got = s
            .select(
                3600,
                vec![
                    (0, fit(0, 0, 70)),
                    (2, fit(0, 0, 90)),
                    (1, winner.clone()),
                    (1, fit(0, 2, 90)),
                ],
            )
            .unwrap();
        assert_eq!(got, vec![(1, winner)]);
        assert!(
            s.select(3660, vec![(0, fit(0, 0, 100)), (1, fit(0, 1, 100))])
                .unwrap()
                .is_empty()
        );
        assert!(s.select(3660, vec![]).is_err());
    }

    #[test]
    fn nested_and_independent_survive_but_aligned_duplicate_does_not() {
        let mut s = GeometrySelection::new(&GeometryTriangles::<true>::default()).unwrap();
        s.select(3600, vec![(1, fit(2400, 0, 80))]).unwrap();
        let got = s
            .select(
                3660,
                vec![
                    (0, fit(0, 0, 90)),
                    (2, fit(2460, 0, 75)),
                    (3, fit(2400, 50, 70)),
                ],
            )
            .unwrap();
        assert_eq!(got.iter().map(|x| x.0).collect::<Vec<_>>(), [0, 3]);
    }

    #[test]
    fn shared_edge_fan_keeps_first_fit_but_not_disjoint_corridor() {
        let mut s = GeometrySelection::new(&GeometryTriangles::<true>::default()).unwrap();
        s.select(3600, vec![(0, fit(0, 0, 80))]).unwrap();
        let mut fan = fit(0, 0, 90);
        fan.lower_start = Fixed::from_units(65 * Fixed::SCALE).unwrap();
        assert!(s.select(3660, vec![(0, fan)]).unwrap().is_empty());
        assert_eq!(s.select(3720, vec![(0, fit(0, 50, 80))]).unwrap().len(), 1);
    }

    #[test]
    fn shared_confirmation_bar_does_not_pad_a_successor_into_a_duplicate() {
        let mut a = Footprint {
            start: 0, end: 3600, breakout_open: None,
            upper: [Fixed::from_units(120).unwrap(); 2],
            lower: [Fixed::from_units(80).unwrap(); 2],
        };
        let mut b = Footprint { start: 3300, end: 6900, ..a.clone() };
        assert!(a.duplicate(&b, 3600, 3600));
        a.breakout_open = Some(3300);
        assert!(!a.duplicate(&b, 3600, 3600));
        b.start -= 60;
        assert!(a.duplicate(&b, 3600, 3600));
    }

    #[test]
    fn bounded_eviction_and_idle_cleanup() {
        let mut s = GeometrySelection::new(&GeometryTriangles::<true>::default()).unwrap();
        for i in 1..=300 {
            s.select(18000 + i * 60, vec![(0, fit(i * 60, i as i128 * 10, 50))])
                .unwrap();
        }
        assert_eq!(s.recent[0].len(), 256);
        assert_eq!(s.recent[0].front().unwrap().end, 18000 + 45 * 60);
        s.select(100000, vec![]).unwrap();
        assert!(s.recent[0].is_empty());
    }
}
