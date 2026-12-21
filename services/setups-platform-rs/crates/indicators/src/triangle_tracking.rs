use super::*;

#[path = "triangle_checkpoint.rs"]
mod snapshot;

#[derive(Clone)]
pub struct GeometryStream<const B: bool> {
    start: i64,
    params: GeometryTriangles<B>,
    frames: Vec<GeometryPivots>,
    selection: GeometrySelection<B>,
    tracked: Vec<Vec<(Tracking, u8)>>,
}

impl<const B: bool> GeometryTriangles<B> {
    pub fn stream(&self, start: i64) -> Result<GeometryStream<B>, Error> {
        let selection = GeometrySelection::new(self)?;
        let frames = self
            .params()
            .timeframes
            .iter()
            .map(|tf| GeometryPivots::new(self, tf, start))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(GeometryStream {
            start,
            params: self.clone(),
            tracked: vec![Vec::new(); frames.len()],
            frames,
            selection,
        })
    }
}

impl TriangleGeometry {
    fn track(self, tf: &str, end: i64) -> Tracking {
        let start_at = self.touches[0].at;
        Tracking {
            projection_at: None,
            initial_upper: self.upper_end,
            initial_lower: self.lower_end,
            length: self.length,
            volume: self.mean_volume,
            streak: 0,
            figure: Triangle {
                id: format!("tri:v2:{tf}:{start_at}:{end}"),
                timeframe: tf.into(),
                kind: self.kind,
                direction: self.direction,
                state: Active,
                start_at,
                available_at: end,
                end_at: end,
                upper_start: self.upper_start,
                lower_start: self.lower_start,
                upper_end: self.upper_end,
                lower_end: self.lower_end,
                touches: self.touches,
                compression_pct: self.compression_pct,
                pole_ratio: self.pole_ratio,
                pole: self.pole,
                retest_at: None,
            },
        }
    }
}

impl<const B: bool> GeometryStream<B> {
    const LIMIT: usize = 256;
    pub fn next_open_at(&self) -> i64 {
        self.frames[0].next
    }
    pub fn observed(&self) -> u32 {
        self.frames
            .iter()
            .map(|f| f.partial.observed)
            .min()
            .unwrap()
    }
    pub fn has_gap(&self) -> bool {
        self.frames.iter().any(|f| f.partial.gap)
    }

    /// Returns only disclosed figures and their frozen quality. Discard the stream on error.
    pub fn step(
        &mut self,
        at: i64,
        row: Option<TriangleMinute>,
    ) -> Result<Vec<(Triangle, u8)>, Error> {
        let end = at.checked_add(60).ok_or(Error::TimestampOverflow)?;
        self.advance_frames(end, |_, frame| {
            let changed = frame.step(at, row)?;
            Ok((frame.partial.open == end).then_some(changed))
        })
    }

    pub fn step_saved(
        &mut self,
        end: i64,
        bars: &[(&str, Option<TriangleBar>, Option<(i64, i64)>)],
    ) -> Result<Vec<(Triangle, u8)>, Error> {
        if end <= 0 || end % 60 != 0 {
            return Err(Error::InvalidTimestamp);
        }
        self.advance_frames(end, |i, frame| {
            let Some((_, bar, extrema)) = bars
                .iter()
                .find(|(tf, _, _)| *tf == frame.params.timeframes[i])
            else {
                return Ok(None);
            };
            frame.saved_bar(end, *bar, *extrema).map(Some)
        })
    }

    pub fn encode_frames(
        &self,
        source: &Identity,
        context: &str,
        counts: &[u32],
    ) -> Result<Vec<u8>, Error> {
        source.validate()?;
        checkpoint::encode(
            context,
            (
                source,
                &self.params,
                &self.frames,
                &self.selection,
                &self.tracked,
                counts,
            ),
        )
    }

    pub fn restore_frames(
        bytes: &[u8],
        source: &Identity,
        context: &str,
        params: &GeometryTriangles<B>,
    ) -> Result<(Self, Vec<u32>), Error> {
        let (id, p, frames, selection, tracked, counts): (
            Identity,
            GeometryTriangles<B>,
            Vec<GeometryPivots>,
            GeometrySelection<B>,
            Vec<Vec<(Tracking, u8)>>,
            Vec<u32>,
        ) = checkpoint::decode(bytes, context)?;
        let n = params.params().timeframes.len();
        if &id != source
            || &p != params
            || frames.len() != n
            || tracked.len() != n
            || counts.len() != n
            || tracked.iter().any(|v| v.len() > Self::LIMIT)
        {
            return Err(Error::IncompatibleCheckpoint);
        }
        Ok((
            Self {
                start: 0,
                params: p,
                frames,
                selection,
                tracked,
            },
            counts,
        ))
    }

    fn advance_frames(
        &mut self,
        end: i64,
        mut advance: impl FnMut(usize, &mut GeometryPivots) -> Result<Option<bool>, Error>,
    ) -> Result<Vec<(Triangle, u8)>, Error> {
        let mut batch = Vec::new();
        let mut output = Vec::new();
        for (i, (frame, tracks)) in self.frames.iter_mut().zip(&mut self.tracked).enumerate() {
            let Some(changed) = advance(i, frame)? else {
                continue;
            };
            let p = &frame.params;
            let tf = &p.timeframes[i];
            tracks.retain_mut(|(t, q)| {
                let active = t.figure.state == Active;
                let hidden = t.figure.direction == Neutral;
                let keep = if let Some(atr) = frame.close_atr {
                    t.advance(p, *frame.bars.back().unwrap(), end, atr.units() as f64)
                } else {
                    if active {
                        t.figure.state = Invalidated;
                    }
                    false
                };
                if hidden {
                    if keep && t.figure.direction != Neutral {
                        t.projection_at = Some(t.figure.available_at);
                        t.figure.available_at = end;
                        t.figure.id = format!("tri:confirmed:v2:{tf}:{}:{end}", t.figure.start_at);
                        batch.push((i, (t.clone(), *q)));
                        return false;
                    }
                } else if active || t.figure.retest_at.is_some() {
                    output.push((t.figure.clone(), *q));
                }
                keep
            });
            if !changed {
                continue;
            }
            let mut candidates = frame.candidates();
            candidates.sort_by_key(|g| std::cmp::Reverse(g.quality));
            for g in candidates {
                let start = g.touches[0].at;
                // Directional fits must reach geometric selection even with a shared start.
                if g.direction == Neutral && tracks.iter().any(|(t, _)| t.figure.start_at == start)
                {
                    continue;
                }
                let q = g.quality;
                let t = g.track(tf, end);
                if t.figure.direction == Neutral {
                    Self::insert(tracks, (t, q))?;
                } else {
                    batch.push((i, (t, q)));
                }
            }
        }
        if self.frames.iter().any(|f| f.partial.open == end) {
            for (i, (t, q)) in self.selection.register(end, batch)? {
                self.tracked[i].retain(|(old, _)| {
                    old.figure.direction != Neutral || old.figure.start_at != t.figure.start_at
                });
                output.push((t.figure.clone(), q));
                Self::insert(&mut self.tracked[i], (t, q))?;
            }
        }
        Ok(output)
    }

    fn insert(tracks: &mut Vec<(Tracking, u8)>, entry: (Tracking, u8)) -> Result<(), Error> {
        if tracks.len() >= Self::LIMIT {
            return Err(Error::ActiveLimit {
                required: tracks.len() + 1,
                allowed: Self::LIMIT,
            });
        }
        tracks.push(entry);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn f(v: i128) -> Fixed {
        Fixed::from_units(v * Fixed::SCALE).unwrap()
    }
    fn candle(v: i128) -> TriangleMinute {
        TriangleMinute {
            open: Some(f(100)),
            high: f(v.max(101)),
            low: f(v.min(99)),
            close: f(v),
            volume: f(1),
        }
    }
    fn seeded(direction: TriangleDirection) -> GeometryStream<true> {
        let mut p = GeometryTriangles::<true>::default();
        p.base.0.timeframes = vec!["1m".into()];
        p.base.0.atr_period = 2;
        p.base.0.breakout_atr = 0.;
        let mut s = p.stream(0).unwrap();
        for i in 0..10 {
            s.step(i * 60, Some(candle(100))).unwrap();
        }
        let g = TriangleGeometry {
            quality: 88,
            touches: vec![TriangleTouch {
                at: 0,
                side: Upper,
                price: f(120),
            }],
            kind: Symmetrical,
            upper_start: f(120),
            lower_start: f(80),
            upper_end: f(110),
            lower_end: f(90),
            compression_pct: 50.,
            inside: 10,
            length: 10,
            direction,
            pole: None,
            pole_ratio: 0.,
            correction_pct: None,
            wave_transitions: 4,
            mean_volume: 1.,
            volume_faded: true,
        };
        s.tracked[0].push((g.track("1m", 600), 88));
        s
    }
    #[test]
    fn neutral_disclosed_only_on_breakout_and_retested_once() {
        let mut s = seeded(Neutral);
        assert!(s.step(600, Some(candle(100))).unwrap().is_empty());
        let (x, q) = s.step(660, Some(candle(115))).unwrap().pop().unwrap();
        assert_eq!(
            (x.state, x.direction, x.available_at, x.upper_end, q),
            (BreakoutUp, Bullish, 720, f(108), 88)
        );
        let (r, q) = s.step(720, Some(candle(115))).unwrap().pop().unwrap();
        assert_eq!(
            (r.id, r.available_at, r.retest_at, q),
            (x.id, 720, Some(780), 88)
        );
        assert!(s.tracked[0].is_empty());
        assert!(s.step(780, Some(candle(115))).unwrap().is_empty());
        let mut wrong = seeded(Neutral);
        assert!(wrong.step(600, Some(candle(80))).unwrap().is_empty());
        assert!(wrong.tracked[0].is_empty());
    }
    #[test]
    fn gap_reverse_and_apex_end_tracking_without_repainting() {
        for row in [None, Some(candle(80))] {
            let mut s = seeded(Bullish);
            let (x, q) = s.step(600, row).unwrap().pop().unwrap();
            assert_eq!((x.state, x.available_at, q), (Invalidated, 600, 88));
            assert!(s.tracked[0].is_empty());
        }
        let mut s = seeded(Bullish);
        for i in 10..20 {
            let (x, q) = s.step(i * 60, Some(candle(100))).unwrap().pop().unwrap();
            assert_eq!(x.id, "tri:v2:1m:0:600");
            assert_eq!(q, 88);
            assert_eq!(x.state, if i == 19 { Expired } else { Active });
        }
        assert!(s.tracked[0].is_empty());
    }
    #[test]
    fn capacity_does_not_evict_disclosed_figures() {
        let mut s = seeded(Bullish);
        let item = s.tracked[0][0].clone();
        s.tracked[0].resize(256, item.clone());
        assert_eq!(
            GeometryStream::<true>::insert(&mut s.tracked[0], item),
            Err(Error::ActiveLimit {
                required: 257,
                allowed: 256
            })
        );
        assert_eq!(s.step(600, None).unwrap().len(), 256);
        assert!(s.tracked[0].is_empty());
    }
}
