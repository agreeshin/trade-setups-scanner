use super::*;

/// A filtered fit at the current close, not yet registered for tracking.
#[derive(Debug, Clone, PartialEq)]
pub struct TriangleGeometry {
    pub quality: u8,
    pub touches: Vec<TriangleTouch>,
    pub kind: TriangleKind,
    pub upper_start: Fixed,
    pub lower_start: Fixed,
    pub upper_end: Fixed,
    pub lower_end: Fixed,
    pub compression_pct: f64,
    pub inside: usize,
    pub length: usize,
    pub direction: TriangleDirection,
    pub pole: Option<TrianglePole>,
    pub pole_ratio: f64,
    pub correction_pct: Option<f64>,
    pub wave_transitions: usize,
    pub mean_volume: f64,
    pub volume_faded: bool,
}

#[derive(Default)]
struct Crossings {
    last: Option<TriangleSide>,
    count: usize,
}

impl Crossings {
    fn visit(&mut self, side: TriangleSide) {
        self.count += usize::from(self.last.is_some_and(|prev| prev != side));
        self.last = Some(side);
    }

    fn bar(&mut self, low: bool, high: bool, first: Option<TriangleSide>) {
        match (low, high, first) {
            (true, true, Some(side)) => {
                self.visit(side);
                self.visit(if side == Upper { Lower } else { Upper });
            }
            (true, false, _) => self.visit(Lower),
            (false, true, _) => self.visit(Upper),
            _ => {} // A tied minute cannot establish an intrabar sequence.
        }
    }
}

impl GeometryPivots {
    pub fn candidates(&self) -> Vec<TriangleGeometry> {
        let mut out = Vec::new();
        let Some(atr) = self.close_atr else {
            return out;
        };
        if self.next != self.partial.open || atr == Fixed::ZERO {
            return out;
        }
        let p = &self.params;
        let atr = atr.units() as f64;
        let tolerance = atr * p.touch_atr + 0.5;
        let mut points = Vec::new();
        for (_, right, path) in self.paths() {
            if path.len() < p.min_touches
                || path.back().unwrap().at != self.bars[self.bars.len() - 1 - right].open_at
            {
                continue;
            }
            let count = path.len().min((p.min_touches + 12).min(512));
            let last = *path.back().unwrap();
            // Alternating pivots: anchor the latest touch and vary the opposite
            // endpoints by up to two waves. At most 13 * 3 * 3 fits per path.
            for offset in path.len() - count..=path.len() - p.min_touches {
                let start = path[offset].at;
                let first = self.bars.partition_point(|b| b.open_at < start);
                let length = self.bars.len() - first;
                if !(p.min_bars..p.max_bars).contains(&length) {
                    continue;
                }
                let a = offset + usize::from(path[offset].side != last.side);
                for a in (a..path.len() - 1)
                    .step_by(2)
                    .take(if a == offset { 1 } else { 3 })
                {
                    let Some(line) = Line::fit(&[path[a], last], last.side, start) else {
                        continue;
                    };
                    let b = offset + usize::from(path[offset].side == last.side);
                    for left in (b..path.len() - 1)
                        .step_by(2)
                        .take(if b == offset { 1 } else { 3 })
                    {
                        for right in (left + 1..path.len() - 1).rev().step_by(2).take(3) {
                            let Some(other) =
                                Line::fit(&[path[left], path[right]], path[left].side, start)
                            else {
                                continue;
                            };
                            points.clear();
                            for t in path.range(offset..) {
                                let seed = if t.side == last.side { line } else { other };
                                if (seed.at(t.at - start) - t.price.units() as f64).abs()
                                    <= tolerance
                                {
                                    points.push(*t);
                                }
                            }
                            if points.len() < p.min_touches
                                || points[0].at != start
                                || points.last() != Some(&last)
                            {
                                continue;
                            }
                            let upper = points.iter().filter(|t| t.side == Upper).count();
                            if upper.abs_diff(points.len() - upper) > 1
                                || out.iter().any(|g: &TriangleGeometry| g.touches == points)
                            {
                                continue;
                            }
                            if let Some(g) = self.refit(&points, first, atr, tolerance) {
                                out.push(g);
                            }
                        }
                    }
                }
            }
        }
        out
    }

    fn refit(
        &self,
        points: &[TriangleTouch],
        first: usize,
        atr: f64,
        tolerance: f64,
    ) -> Option<TriangleGeometry> {
        let p = &self.params;
        let start = points.first()?.at;
        let end = self.next - start;
        let u = Line::fit(points, Upper, start)?;
        let l = Line::fit(points, Lower, start)?;
        let height = u.base - l.base;
        let width = u.at(end) - l.at(end);
        if height < atr * p.min_height_atr || width <= 0. || width >= height {
            return None;
        }
        let compression_pct = 100. * (1. - width / height);
        if compression_pct + 1e-9 < p.min_compression_pct {
            return None;
        }
        let flat = p.flat_pct * height / 100. / end as f64;
        let kind = if u.slope.abs() <= flat && l.slope > flat {
            Ascending
        } else if l.slope.abs() <= flat && u.slope < -flat {
            Descending
        } else if u.slope < -flat && l.slope > flat {
            Symmetrical
        } else {
            return None;
        };
        if !p.allowed(kind, Neutral) {
            return None;
        }
        let mut quarters = 0u8;
        let mut error = 0.;
        for t in points {
            let line = if t.side == Upper { u } else { l };
            let offset = t.at - start;
            let deviation = (line.at(offset) - t.price.units() as f64).abs();
            if deviation > tolerance {
                return None;
            }
            error += deviation / tolerance;
            quarters |= 1 << (4 * offset / end);
        }
        let length = self.bars.len() - first;
        let mut inside = 0;
        let mut waves = Crossings::default();
        let mut thirds = Crossings::default();
        let (mut lows, mut highs) = (0, 0);
        let mut volume = [0., 0.];
        let zone = (100. - f64::from(self.min_amplitude_pct)) / 200.;
        for (j, b) in self.bars.range(first..).enumerate() {
            let x = b.open_at - start;
            let close = b.close.units() as f64;
            let open = b.open.units() as f64;
            let (lo, hi) = (l.at(x), u.at(x));
            let span = hi - lo;
            let (bottom, top, order) = if self.use_wicks {
                (
                    b.low.units() as f64,
                    b.high.units() as f64,
                    self.first[first + j],
                )
            } else {
                (
                    open.min(close),
                    open.max(close),
                    Some(if open < close { Lower } else { Upper }),
                )
            };
            waves.bar(bottom <= lo + span * zone, top >= hi - span * zone, order);
            if p.require_oscillations {
                let center = (open + close) / 2.;
                if (lo..=lo + span / 3.).contains(&center) {
                    lows += 1;
                    thirds.visit(Lower);
                } else if (hi - span / 3.0..=hi).contains(&center) {
                    highs += 1;
                    thirds.visit(Upper);
                }
            }
            volume[usize::from(j >= length / 2)] += b.volume.units() as f64;
            if close >= lo - 0.5 && close <= hi + 0.5 {
                inside += 1;
            } else if b.open_at >= points.last()?.at {
                return None;
            }
        }
        let volume_faded =
            volume[1] / ((length - length / 2) as f64) < volume[0] / (length / 2) as f64;
        if (inside as f64) * 100. < p.min_inside_pct * length as f64
            || waves.count < usize::from(self.min_wave_transitions)
            || (p.require_volume_fade && !volume_faded)
            || (p.require_oscillations
                && (thirds.count < p.min_transitions
                    || f64::from(lows) * 100. < p.min_lower_third_pct * length as f64
                    || f64::from(highs) * 100. < p.min_upper_third_pct * length as f64))
        {
            return None;
        }
        let (direction, pole, pole_ratio, correction_pct) =
            impulse(&self.bars, first, p, atr, u, l, kind, true)?;
        // Fixed saturation points keep the score independent of the admission threshold.
        let fit = 1. - error / points.len() as f64;
        let support = (points.len().min(6) as f64 / 6.) * f64::from(quarters.count_ones()) / 4.;
        let oscillation = waves.count.min(4) as f64 / 4.;
        let strength = if direction == Neutral {
            0.
        } else {
            (pole_ratio / 3.).min(1.)
        };
        let recovery = correction_pct.map_or(0., |pct| (1. - pct / 100.).max(0.));
        let quality = (20. * fit
            + 15. * support
            + 15. * oscillation
            + 10. * compression_pct / 100.
            + 10. * inside as f64 / length as f64
            + 15. * strength
            + 10. * recovery
            + if volume_faded { 5. } else { 0. })
        .round() as u8;
        if quality < self.min_quality {
            return None;
        }
        let g = TriangleGeometry {
            quality,
            direction,
            pole,
            pole_ratio,
            correction_pct,
            wave_transitions: waves.count,
            mean_volume: (volume[0] + volume[1]) / length as f64,
            volume_faded,
            touches: points.to_vec(),
            kind,
            upper_start: price(u.base)?,
            lower_start: price(l.base)?,
            upper_end: price(u.at(end))?,
            lower_end: price(l.at(end))?,
            compression_pct,
            inside,
            length,
        };
        (g.upper_start > g.lower_start && g.upper_end > g.lower_end).then_some(g)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tied_extremes_do_not_invent_transitions() {
        let mut waves = Crossings::default();
        waves.visit(Upper);
        waves.bar(true, true, None);
        assert_eq!(waves.count, 0);
        waves.bar(true, true, Some(Upper));
        assert_eq!(waves.count, 1);
        waves.bar(true, true, Some(Upper));
        assert_eq!(waves.count, 3);
    }

    #[test]
    fn quality_threshold_includes_equality_without_changing_the_fit() {
        let mut s = sample([130, 92, 107, 76, 118, 88, 112]);
        let best = s
            .candidates()
            .into_iter()
            .max_by_key(|g| g.quality)
            .unwrap();
        assert!(best.quality > 0 && best.quality < 100);
        s.min_quality = best.quality;
        assert!(s.candidates().contains(&best));
        s.min_quality += 1;
        assert!(s.candidates().is_empty());
    }

    #[test]
    fn optional_filters_are_independent() {
        let mut s = sample([130, 92, 107, 76, 118, 88, 112]);
        assert!(!s.candidates().is_empty());
        s.use_wicks = false;
        assert!(s.candidates().is_empty());
        s.use_wicks = true;
        s.params.require_oscillations = true;
        assert!(s.candidates().is_empty());
        s.params.require_oscillations = false;
        s.params.require_volume_fade = true;
        assert!(s.candidates().is_empty());
        s.params.require_volume_fade = false;
        s.params.require_pole = true;
        assert!(s.candidates().is_empty());
    }

    fn sample(prices: [i128; 7]) -> GeometryPivots {
        let mut p = GeometryTriangles::<true>::default();
        p.base.0.timeframes = vec!["1m".into()];
        p.base.0.atr_period = 2;
        p.multi_scale = false;
        let mut s = GeometryPivots::new(&p, "1m", 0).unwrap();
        let f = |v| Fixed::from_units(v * Fixed::SCALE).unwrap();
        for i in 0..=22 {
            let v = if i % 3 == 2 { prices[i / 3] } else { 100 };
            s.step(
                i as i64 * 60,
                Some(TriangleMinute {
                    open: Some(f(100)),
                    high: f(v.max(101)),
                    low: f(v.min(99)),
                    close: f(100),
                    volume: f(1),
                }),
            )
            .unwrap();
        }
        s
    }

    #[test]
    fn fits_boundaries_around_two_internal_pivots_only_at_confirmation() {
        let mut s = sample([130, 92, 107, 76, 118, 88, 112]);
        let g = s.candidates();
        let wanted = g.iter().find(|g| g.touches[0].at == 120).unwrap();
        assert_eq!(wanted.kind, Symmetrical);
        assert_eq!(
            wanted.touches.iter().map(|t| t.at / 60).collect::<Vec<_>>(),
            [2, 11, 14, 17, 20]
        );
        assert_eq!(wanted.inside, wanted.length);
        let f = |v| Fixed::from_units(v * Fixed::SCALE).unwrap();
        s.step(
            23 * 60,
            Some(TriangleMinute {
                open: Some(f(100)),
                high: f(101),
                low: f(99),
                close: f(100),
                volume: Fixed::ZERO,
            }),
        )
        .unwrap();
        assert!(s.candidates().is_empty());
    }

    #[test]
    fn rejects_parallel_channel_and_rising_wedge() {
        assert!(
            sample([120, 80, 120, 80, 120, 80, 120])
                .candidates()
                .is_empty()
        );
        assert!(
            sample([110, 70, 114, 80, 118, 90, 122])
                .candidates()
                .is_empty()
        );
    }
}
