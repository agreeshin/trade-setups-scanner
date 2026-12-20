use super::*;

/// A fit at the current close, not yet a directional detection.
#[derive(Debug, Clone, PartialEq)]
pub struct TriangleGeometry {
    pub touches: Vec<TriangleTouch>,
    pub kind: TriangleKind,
    pub upper_start: Fixed,
    pub lower_start: Fixed,
    pub upper_end: Fixed,
    pub lower_end: Fixed,
    pub compression_pct: f64,
    pub inside: usize,
    pub length: usize,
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
        for t in points {
            let line = if t.side == Upper { u } else { l };
            if (line.at(t.at - start) - t.price.units() as f64).abs() > tolerance {
                return None;
            }
        }
        let mut inside = 0;
        for b in self.bars.range(first..) {
            let x = b.open_at - start;
            let close = b.close.units() as f64;
            if close >= l.at(x) - 0.5 && close <= u.at(x) + 0.5 {
                inside += 1;
            } else if b.open_at >= points.last()?.at {
                return None;
            }
        }
        let length = self.bars.len() - first;
        if (inside as f64) * 100. < p.min_inside_pct * length as f64 {
            return None;
        }
        let g = TriangleGeometry {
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
