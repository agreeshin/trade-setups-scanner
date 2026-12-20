use super::*;

#[cfg(test)]
mod tests {
    use super::*;
    fn setup() -> (Identity, GeometryTriangles<true>) {
        let id = Identity {
            venue: "test".into(),
            instrument: "abc".into(),
            source: "saved".into(),
            snapshot: "a".into(),
            timeframe: Timeframe::MINUTE,
            canonical_start: 0,
        };
        let mut p = GeometryTriangles::<true>::default();
        p.base.0.timeframes = vec!["1m".into(), "5m".into()];
        p.base.0.atr_period = 2;
        p.base.0.breakout_atr = 0.;
        (id, p)
    }
    #[test]
    fn distinct_later_geometry_with_same_start_survives_resume() {
        let (id, mut p) = setup();
        p.multi_scale = false;
        p.base.0.timeframes = vec!["1m".into()];
        p.base.0.breakout_atr = 0.2;
        let mut s = p.stream(0).unwrap();
        let f = |v| Fixed::from_units(v * Fixed::SCALE).unwrap();
        let mut ids = Vec::new();
        for i in 0..27 {
            let c = if i == 0 { 40 } else { 100 };
            let v = if i % 3 == 2 {
                [130, 76, 121, 85, 112, 88, 118, 92, 114][i / 3]
            } else {
                c
            };
            let at = i as i64 * 60;
            let row = TriangleMinute {
                open: Some(f(c)),
                high: f(v.max(c + 1)),
                low: f(v.min(c - 1)),
                close: f(c),
                volume: f(1),
            };
            let bytes = s.encode_checkpoint_for(&id, "stream").unwrap();
            let mut restored =
                GeometryStream::from_checkpoint_for(&bytes, &id, &p, at, "stream").unwrap();
            let events = s.step(at, Some(row)).unwrap();
            assert_eq!(events, restored.step(at, Some(row)).unwrap());
            for (g, _) in events {
                if g.start_at == 120 && g.available_at == at + 60 {
                    assert!(!ids.contains(&g.id));
                    ids.push(g.id);
                }
            }
        }
        assert!(ids.iter().any(|id| id == "tri:v2:1m:120:1020"));
        assert!(ids.iter().any(|id| id == "tri:v2:1m:120:1560"));
    }

    #[test]
    fn every_prefix_resumes_partial_neutral_breakout_and_retest() {
        let (id, p) = setup();
        let mut reference = p.stream(0).unwrap();
        let mut s = reference.clone();
        let f = |v| Fixed::from_units(v * Fixed::SCALE).unwrap();
        let mut seen = [false; 3];
        for i in 0..32 {
            let bytes = s.encode_checkpoint_for(&id, "stream").unwrap();
            s = GeometryStream::from_checkpoint_for(&bytes, &id, &p, i * 60, "stream").unwrap();
            assert_eq!(s.encode_checkpoint_for(&id, "stream").unwrap(), bytes);
            let v = match i {
                2 => 130,
                5 => 92,
                8 => 107,
                11 => 76,
                14 => 118,
                17 => 88,
                20 => 112,
                23 | 24 => 115,
                _ => 100,
            };
            let row = (i != 27).then_some(TriangleMinute {
                open: Some(f(100)),
                high: f(v.max(101)),
                low: f(v.min(99)),
                close: f(if i == 23 || i == 24 { 115 } else { 100 }),
                volume: f(1),
            });
            let events = s.step(i * 60, row).unwrap();
            assert_eq!(events, reference.step(i * 60, row).unwrap());
            seen[0] |= s.tracked[0]
                .iter()
                .any(|(t, _)| t.figure.direction == Neutral);
            seen[1] |= events
                .iter()
                .any(|(x, _)| x.state == BreakoutUp && x.retest_at.is_none());
            seen[2] |= events.iter().any(|(x, _)| x.retest_at.is_some());
        }
        assert_eq!(seen, [true; 3]);
    }
    #[test]
    fn rejects_wrong_binding_and_inconsistent_state() {
        let (id, p) = setup();
        let mut s = p.stream(0).unwrap();
        let bytes = s.encode_checkpoint_for(&id, "stream").unwrap();
        let mut other = p.clone();
        other.min_quality = 5;
        for (src, params, next, ctx) in [
            (&id, &other, 0, "stream"),
            (&id, &p, 60, "stream"),
            (&id, &p, 0, "other"),
            (
                &Identity {
                    snapshot: "b".into(),
                    ..id.clone()
                },
                &p,
                0,
                "stream",
            ),
        ] {
            assert!(GeometryStream::from_checkpoint_for(&bytes, src, params, next, ctx).is_err());
        }
        assert!(
            TriangleStream::from_directional_checkpoint_for(&bytes, &id, &p.base, 0, "stream")
                .is_err()
        );
        s.frames[0].scales[0].paths.clear();
        let bad = s.encode_checkpoint_for(&id, "stream").unwrap();
        assert!(matches!(
            GeometryStream::from_checkpoint_for(&bad, &id, &p, 0, "stream"),
            Err(Error::InvalidCheckpoint)
        ));
    }
}

impl<const B: bool> GeometryStream<B> {
    fn definition(context: &str) -> String {
        directional_definition(
            GeometryTriangles::<B>::VERSION,
            DirectionalTriangles::<B>::ID,
            context,
        )
    }

    pub fn encode_checkpoint_for(
        &self,
        source: &Identity,
        context: &'static str,
    ) -> Result<Vec<u8>, Error> {
        source.validate()?;
        if source.timeframe != Timeframe::MINUTE || source.canonical_start != self.start {
            return Err(Error::IncompatibleCheckpoint);
        }
        checkpoint::encode(
            &Self::definition(context),
            (
                source,
                &self.params,
                &self.frames,
                &self.selection,
                &self.tracked,
            ),
        )
    }

    pub fn from_checkpoint_for(
        bytes: &[u8],
        source: &Identity,
        params: &GeometryTriangles<B>,
        next: i64,
        context: &'static str,
    ) -> Result<Self, Error> {
        source.validate()?;
        let start = source.canonical_start;
        let expected = params.stream(start)?;
        let (identity, saved, frames, selection, tracked): (
            Identity,
            GeometryTriangles<B>,
            Vec<GeometryPivots>,
            GeometrySelection<B>,
            Vec<Vec<(Tracking, u8)>>,
        ) = checkpoint::decode(bytes, &Self::definition(context))?;
        if &identity != source
            || source.timeframe != Timeframe::MINUTE
            || &saved != params
            || next < start
            || next % 60 != 0
            || frames.iter().any(|f| f.next != next)
        {
            return Err(Error::IncompatibleCheckpoint);
        }
        let last = frames
            .iter()
            .map(|f| f.partial.open)
            .filter(|&t| t > start)
            .max();
        if frames.len() != expected.frames.len()
            || tracked.len() != frames.len()
            || !selection.valid(&expected.selection, start, last)
        {
            return Err(Error::InvalidCheckpoint);
        }
        for (i, (frame, template)) in frames.iter().zip(&expected.frames).enumerate() {
            let b = &frame.partial;
            let p = params.params();
            let (open, end) = bucket(template.partial.frame, next)?;
            let valid_bar = |bar: &TriangleBar| {
                bar.low != Fixed::ZERO
                    && bar.low <= bar.open
                    && bar.open <= bar.high
                    && bar.low <= bar.close
                    && bar.close <= bar.high
            };
            if frame.params != *p
                || frame.history != template.history
                || frame.min_quality != params.min_quality
                || frame.use_wicks != params.use_wicks
                || frame.min_wave_transitions != params.min_wave_transitions
                || frame.min_amplitude_pct != params.min_amplitude_pct
                || (b.frame, b.open, b.end) != (template.partial.frame, open, end)
                || (open <= start && b.observed != 0)
                || b.gap != (open > start && b.observed == 0)
                || !frame.atr.valid(p.atr_period)
                || frame.close_atr.is_some() != (b.observed >= p.atr_period)
                || frame.bars.len() != (b.observed as usize).min(frame.history)
                || frame.first.len() != frame.bars.len()
                || frame.scales.len() != template.scales.len()
                || tracked[i].len() > Self::LIMIT
                || b.bar.is_some_and(|bar| {
                    !valid_bar(&bar)
                        || bar.open_at != open
                        || open < start
                        || [frame.high_at, frame.low_at]
                            .iter()
                            .any(|t| !(open..next).contains(t) || t % 60 != 0)
                })
                || frame.bars.iter().enumerate().any(|(j, bar)| {
                    !valid_bar(bar)
                        || bar.open_at < start
                        || b.frame.boundary_after(bar.open_at, 1)
                            != Ok(frame.bars.get(j + 1).map_or(open, |v| v.open_at))
                })
            {
                return Err(Error::InvalidCheckpoint);
            }
            for (s, base) in frame.scales.iter().zip(&template.scales) {
                if (s.left, s.right) != (base.left, base.right) || !(1..=2).contains(&s.paths.len())
                {
                    return Err(Error::InvalidCheckpoint);
                }
                for path in &s.paths {
                    if path.len() > p.max_bars
                        || path
                            .iter()
                            .zip(path.iter().skip(1))
                            .any(|(a, b)| a.at >= b.at || a.side == b.side)
                        || path.iter().any(|pt| {
                            let j = frame.bars.partition_point(|v| v.open_at < pt.at);
                            j + s.right >= frame.bars.len()
                                || j < frame.bars.len().saturating_sub(p.max_bars)
                                || frame.bars[j].open_at != pt.at
                                || pt.price
                                    != if pt.side == Upper {
                                        frame.bars[j].high
                                    } else {
                                        frame.bars[j].low
                                    }
                        })
                    {
                        return Err(Error::InvalidCheckpoint);
                    }
                }
            }
            for (t, q) in &tracked[i] {
                let f = &t.figure;
                let origin = t.projection_at.unwrap_or(f.available_at);
                let prefix = if t.projection_at.is_some() {
                    "tri:confirmed:v2"
                } else {
                    "tri:v2"
                };
                let breakout = if B { BreakoutUp } else { BreakoutDown };
                if !(params.min_quality..=100).contains(q)
                    || f.timeframe != p.timeframes[i]
                    || f.id != format!("{prefix}:{}:{}:{}", f.timeframe, f.start_at, f.available_at)
                    || !(p.min_bars..p.max_bars).contains(&t.length)
                    || t.length > frame.bars.len()
                    || frame.bars[frame.bars.len() - t.length].open_at != f.start_at
                    || f.start_at >= origin
                    || f.available_at > f.end_at
                    || f.end_at > open
                    || f.retest_at.is_some()
                    || !p.allowed(f.kind, f.direction)
                    || (f.state == Active && f.end_at != open)
                    || (f.state != Active && (f.state != breakout || f.direction == Neutral))
                    || t.projection_at.is_some_and(|x| {
                        x >= f.available_at || f.state != breakout || f.available_at != f.end_at
                    })
                    || t.initial_upper <= t.initial_lower
                    || f.upper_start <= f.lower_start
                    || f.upper_end <= f.lower_end
                    || !(p.min_touches..=512).contains(&f.touches.len())
                    || f.touches[0].at != f.start_at
                    || f.touches.last().unwrap().at >= origin
                    || f.touches.windows(2).any(|w| w[0].at >= w[1].at)
                    || t.streak.unsigned_abs() as usize > p.breakout_bars
                    || (t.streak.unsigned_abs() as usize == p.breakout_bars)
                        != (f.state == breakout)
                {
                    return Err(Error::InvalidCheckpoint);
                }
            }
        }
        Ok(Self {
            start,
            params: saved,
            frames,
            selection,
            tracked,
        })
    }
}
