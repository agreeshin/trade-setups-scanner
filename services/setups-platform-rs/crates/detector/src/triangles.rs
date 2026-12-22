use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use setups_domain::triangles::VersionedTrianglesParams;
use setups_domain::{
    MINUTE_SECONDS, RecommendationDirection,
    triangles::{DirectionalTrianglesParams, GeometryTrianglesParams, SignalMode, TrianglesParams},
};
use setups_indicators::{
    Error, Fixed, GeometryStream, Identity, Triangle, TriangleBar, TriangleDirection,
    TriangleEngine, TriangleMinute, TriangleState, TriangleStream,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriangleSetup {
    pub open_time_unix: i64,
    pub close_time_unix: i64,
    pub close_price: Fixed,
    pub direction: RecommendationDirection,
    pub signal_mode: SignalMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality: Option<u8>,
    pub figure: Triangle,
}

/// Project a single update from a shared stream, not a final historical snapshot.
/// A contiguous stream crosses each confirmation boundary only once.
pub fn signal_at_close(
    mode: SignalMode,
    close_at: i64,
    close_price: Fixed,
    figure: &Triangle,
) -> Option<TriangleSetup> {
    let (direction, breakout) = match figure.direction {
        TriangleDirection::Bullish => (RecommendationDirection::Long, TriangleState::BreakoutUp),
        TriangleDirection::Bearish => (RecommendationDirection::Short, TriangleState::BreakoutDown),
        TriangleDirection::Neutral => return None,
    };
    let confirmed = match mode {
        SignalMode::Recognition => {
            figure.state == TriangleState::Active && figure.available_at == close_at
        }
        SignalMode::Breakout => {
            figure.state == breakout && figure.end_at == close_at && figure.retest_at.is_none()
        }
        SignalMode::Retest => {
            figure.state == breakout
                && figure.retest_at == Some(close_at)
                && figure.end_at < close_at
        }
    };
    confirmed.then(|| TriangleSetup {
        open_time_unix: close_at - MINUTE_SECONDS,
        close_time_unix: close_at,
        close_price,
        direction,
        signal_mode: mode,
        quality: None,
        figure: figure.clone(),
    })
}

pub struct GeometryDetector<const B: bool> {
    stream: GeometryStream<B>,
    mode: SignalMode,
}

impl<const B: bool> GeometryDetector<B> {
    pub fn new(params: &GeometryTrianglesParams<B>, canonical_start: i64) -> Result<Self, Error> {
        Ok(Self {
            stream: params.indicator.stream(canonical_start)?,
            mode: params.signal_mode,
        })
    }

    fn context(mode: SignalMode) -> &'static str {
        match mode {
            SignalMode::Recognition => "triangles/v2/recognition",
            SignalMode::Breakout => "triangles/v2/breakout",
            SignalMode::Retest => "triangles/v2/retest",
        }
    }

    pub fn next_open_at(&self) -> i64 {
        self.stream.next_open_at()
    }

    pub fn encode_checkpoint(&self, source: &Identity) -> Result<Vec<u8>, Error> {
        self.stream
            .encode_checkpoint_for(source, Self::context(self.mode))
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        source: &Identity,
        params: &GeometryTrianglesParams<B>,
        expected_next_open_at: i64,
    ) -> Result<Self, Error> {
        let stream = GeometryStream::from_checkpoint_for(
            bytes,
            source,
            &params.indicator,
            expected_next_open_at,
            Self::context(params.signal_mode),
        )?;
        Ok(Self {
            stream,
            mode: params.signal_mode,
        })
    }

    /// Push each closed minute in order, including gaps (`None`). Discard on error.
    pub fn step(
        &mut self,
        open_at: i64,
        row: Option<TriangleMinute>,
    ) -> Result<Vec<TriangleSetup>, Error> {
        let updates = self.stream.step(open_at, row)?;
        let Some(row) = row else {
            return Ok(Vec::new());
        };
        Ok(updates
            .into_iter()
            .filter_map(|(figure, quality)| {
                let mut setup =
                    signal_at_close(self.mode, open_at + MINUTE_SECONDS, row.close, &figure)?;
                setup.quality = Some(quality);
                Some(setup)
            })
            .collect())
    }
}

pub struct TriangleDetector {
    stream: TriangleStream,
    mode: SignalMode,
}

/// Direct consumer of already materialized closed candles. Unlike
/// `TriangleDetector`, it never reduces higher timeframes from minutes.
pub struct TriangleFrameDetector {
    engine: FrameEngine,
    mode: SignalMode,
    context: String,
    frames: Vec<String>,
    required: u32,
    counts: Vec<u32>,
    window: Vec<u32>,
    available: Vec<u32>,
    rings: Vec<VecDeque<bool>>,
    readiness_override: Option<Vec<u32>>,
    figures: Vec<(Triangle, Option<u8>)>,
}

enum FrameEngine {
    Legacy(TriangleEngine),
    Bull(GeometryStream<true>),
    Bear(GeometryStream<false>),
}

impl TriangleDetector {
    pub fn new_directional<const B: bool>(
        params: DirectionalTrianglesParams<B>,
        canonical_start: i64,
    ) -> Result<Self, Error> {
        Ok(Self {
            stream: params.indicator.stream(canonical_start)?,
            mode: params.signal_mode,
        })
    }

    pub fn from_directional_checkpoint<const B: bool>(
        bytes: &[u8],
        source: &Identity,
        params: &DirectionalTrianglesParams<B>,
        expected_next_open_at: i64,
    ) -> Result<Self, Error> {
        let stream = TriangleStream::from_directional_checkpoint_for(
            bytes,
            source,
            &params.indicator,
            expected_next_open_at,
            Self::context(params.signal_mode),
        )?;
        Ok(Self {
            stream,
            mode: params.signal_mode,
        })
    }

    fn context(mode: SignalMode) -> &'static str {
        match mode {
            SignalMode::Recognition => "triangles/v1/recognition",
            SignalMode::Breakout => "triangles/v1/breakout",
            SignalMode::Retest => "triangles/v1/retest",
        }
    }

    pub fn next_open_at(&self) -> i64 {
        self.stream.next_open_at()
    }

    pub fn encode_checkpoint(&self, source: &Identity) -> Result<Vec<u8>, Error> {
        self.stream
            .encode_checkpoint_for(source, Self::context(self.mode))
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        source: &Identity,
        params: &TrianglesParams,
        expected_next_open_at: i64,
    ) -> Result<Self, Error> {
        Ok(Self {
            stream: TriangleStream::from_checkpoint_for(
                bytes,
                source,
                &params.indicator,
                expected_next_open_at,
                Self::context(params.signal_mode),
            )?,
            mode: params.signal_mode,
        })
    }

    pub fn new(params: TrianglesParams, canonical_start: i64) -> Result<Self, Error> {
        Ok(Self {
            stream: TriangleStream::new(params.indicator, canonical_start)?,
            mode: params.signal_mode,
        })
    }

    /// Push each closed minute in order, including gaps (`None`). Discard on error.
    pub fn step(
        &mut self,
        open_at: i64,
        row: Option<TriangleMinute>,
    ) -> Result<Vec<TriangleSetup>, Error> {
        let updates = self.stream.step(open_at, row)?;
        let Some(row) = row else {
            return Ok(Vec::new());
        };
        Ok(updates
            .iter()
            .filter_map(|figure| {
                signal_at_close(self.mode, open_at + MINUTE_SECONDS, row.close, figure)
            })
            .collect())
    }
}

impl TriangleFrameDetector {
    // The last closed HTF bucket can precede the adaptive minute cursor.
    // Bind that cursor separately from the market snapshot and detector context.
    fn adaptive_source(source: &Identity, cursor: i64) -> Result<Identity, Error> {
        if cursor <= source.canonical_start || cursor % 60 != 0 || source.snapshot.is_empty() {
            return Err(Error::IncompatibleCheckpoint);
        }
        let mut bound = source.clone();
        bound.snapshot = format!("adaptive-frames-v1/{cursor}/{}", source.snapshot);
        Ok(bound)
    }

    pub fn encode_adaptive_checkpoint(&self, source: &Identity, cursor: i64) -> Result<Vec<u8>, Error> {
        self.encode_checkpoint(&Self::adaptive_source(source, cursor)?)
    }

    pub fn from_adaptive_checkpoint<const B: bool>(
        bytes: &[u8], source: &Identity, params: &VersionedTrianglesParams<B>, cursor: i64,
    ) -> Result<Self, Error> {
        Self::from_checkpoint(bytes, &Self::adaptive_source(source, cursor)?, params)
    }

    pub fn new_versioned<const B: bool>(
        params: &VersionedTrianglesParams<B>,
    ) -> Result<Self, Error> {
        let base = params.indicator_params();
        let (mode, engine) = match params {
            VersionedTrianglesParams::V1(p) => (
                p.signal_mode,
                FrameEngine::Legacy(TriangleEngine::directional(base.clone())?),
            ),
            VersionedTrianglesParams::V2(p) => {
                let raw = serde_json::to_value(&p.indicator).map_err(|_| Error::InvalidParams)?;
                let engine = if B {
                    let g: setups_indicators::GeometryTriangles<true> =
                        serde_json::from_value(raw).map_err(|_| Error::InvalidParams)?;
                    FrameEngine::Bull(g.stream(0)?)
                } else {
                    let g: setups_indicators::GeometryTriangles<false> =
                        serde_json::from_value(raw).map_err(|_| Error::InvalidParams)?;
                    FrameEngine::Bear(g.stream(0)?)
                };
                (p.signal_mode, engine)
            }
        };
        Ok(Self {
            mode,
            engine,
            context: format!(
                "triangle-frames-v2/{B}/{}/{mode:?}",
                params.identity().version
            ),
            frames: base.timeframes.clone(),
            counts: vec![0; base.timeframes.len()],
            required: base.warmup_frames(0)?[0].bars,
            window: base
                .warmup_frames(3_600_000_000)?
                .iter()
                .map(|frame| {
                    frame
                        .boundaries_until(3_600_000_000)
                        .map(|values| values.len() as u32)
                })
                .collect::<Result<Vec<_>, Error>>()?,
            available: vec![0; base.timeframes.len()],
            rings: vec![VecDeque::new(); base.timeframes.len()],
            readiness_override: None,
            figures: vec![],
        })
    }

    /// Prime readiness from the saved warmup window. The detector checkpoint
    /// only stores the consecutive count; a full-window rebuild knows the
    /// actual number of saved bars and must use it for the emission gate.
    pub fn set_readiness_override(&mut self, available: &[u32]) {
        self.readiness_override = Some(available.to_vec());
    }

    pub fn encode_checkpoint(&self, source: &Identity) -> Result<Vec<u8>, Error> {
        match &self.engine {
            FrameEngine::Legacy(e) => e.encode_frames(source, &self.context, &self.counts),
            FrameEngine::Bull(e) => e.encode_frames(source, &self.context, &self.counts),
            FrameEngine::Bear(e) => e.encode_frames(source, &self.context, &self.counts),
        }
    }

    pub fn from_checkpoint<const B: bool>(
        bytes: &[u8],
        source: &Identity,
        params: &VersionedTrianglesParams<B>,
    ) -> Result<Self, Error> {
        let mut detector = Self::new_versioned(params)?;
        let ctx = &detector.context;
        (detector.engine, detector.counts) = match params {
            VersionedTrianglesParams::V1(_) => {
                let (e, c) =
                    TriangleEngine::restore_frames(bytes, source, ctx, params.indicator_params())?;
                (FrameEngine::Legacy(e), c)
            }
            VersionedTrianglesParams::V2(p) => {
                let raw = serde_json::to_value(&p.indicator).map_err(|_| Error::InvalidParams)?;
                if B {
                    let (e, c) = GeometryStream::<true>::restore_frames(
                        bytes,
                        source,
                        ctx,
                        &serde_json::from_value(raw).map_err(|_| Error::InvalidParams)?,
                    )?;
                    (FrameEngine::Bull(e), c)
                } else {
                    let (e, c) = GeometryStream::<false>::restore_frames(
                        bytes,
                        source,
                        ctx,
                        &serde_json::from_value(raw).map_err(|_| Error::InvalidParams)?,
                    )?;
                    (FrameEngine::Bear(e), c)
                }
            }
        };
        detector.reset_availability();
        Ok(detector)
    }

    fn reset_availability(&mut self) {
        self.rings = self
            .counts
            .iter()
            .zip(&self.window)
            .map(|(count, window)| {
                let count = (*count).min(*window) as usize;
                let window = *window as usize;
                let mut ring = VecDeque::with_capacity(window);
                ring.extend(std::iter::repeat(false).take(window.saturating_sub(count)));
                ring.extend(std::iter::repeat(true).take(count));
                ring
            })
            .collect();
        self.available = self
            .rings
            .iter()
            .map(|ring| ring.iter().filter(|present| **present).count() as u32)
            .collect();
    }

    pub fn figures(&self) -> &[(Triangle, Option<u8>)] {
        &self.figures
    }

    pub fn waiting_frames(&self) -> Vec<String> {
        let available = self.readiness_override.as_ref().unwrap_or(&self.available);
        self.frames
            .iter()
            .zip(available)
            .filter(|(_, count)| **count < self.required)
            .map(|(tf, _)| tf.clone())
            .collect()
    }

    pub fn step_group(
        &mut self,
        close: i64,
        bars: &[(&str, Option<TriangleBar>, Option<(i64, i64)>)],
    ) -> Result<Vec<TriangleSetup>, Error> {
        let mut last = None;
        for (tf, bar, _) in bars {
            let i = self
                .frames
                .iter()
                .position(|f| f == tf)
                .ok_or(Error::InvalidParams)?;
            if last.is_some_and(|j| i <= j) {
                return Err(Error::InvalidTimestamp);
            }
            last = Some(i);
            let present = bar.is_some();
            self.counts[i] = if present {
                self.counts[i].saturating_add(1)
            } else {
                0
            };
            let ring = &mut self.rings[i];
            ring.push_back(present);
            while ring.len() > self.window[i] as usize {
                ring.pop_front();
            }
            self.available[i] = ring.iter().filter(|present| **present).count() as u32;
        }
        self.figures.clear();
        let updates = match &mut self.engine {
            FrameEngine::Legacy(e) => {
                for (tf, bar, _) in bars {
                    self.figures
                        .extend(e.step(tf, close, *bar)?.into_iter().map(|f| (f, None)));
                }
                Vec::new()
            }
            FrameEngine::Bull(e) => e.step_saved(close, bars)?,
            FrameEngine::Bear(e) => e.step_saved(close, bars)?,
        };
        self.figures
            .extend(updates.into_iter().map(|(f, q)| (f, Some(q))));
        // The gate uses saved bars in the warmup window, not the consecutive
        // count since the last gap. A local gap must not suppress figures for
        // a whole window when the saved window still has enough bars.
        Ok(self
            .figures
            .iter()
            .filter_map(|(figure, q)| {
                let i = self.frames.iter().position(|tf| tf == &figure.timeframe)?;
                let available = self
                    .readiness_override
                    .as_ref()
                    .map(|values| values[i])
                    .unwrap_or(self.available[i]);
                if available < self.required {
                    return None;
                }
                let bar = bars.iter().find(|(tf, _, _)| *tf == figure.timeframe)?.1?;
                let mut setup = signal_at_close(self.mode, close, bar.close, figure)?;
                setup.quality = *q;
                Some(setup)
            })
            .collect())
    }

    #[cfg(test)]
    pub fn new_directional<const B: bool>(
        params: DirectionalTrianglesParams<B>,
    ) -> Result<Self, Error> {
        Self::new_versioned(&VersionedTrianglesParams::V1(params))
    }

    /// Feed one exact closed aggregate boundary in global close-time order.
    /// At equal close times, use the configured timeframe order.
    #[cfg(test)]
    pub fn step(
        &mut self,
        timeframe: &str,
        close_at: i64,
        bar: Option<TriangleBar>,
    ) -> Result<Vec<TriangleSetup>, Error> {
        let FrameEngine::Legacy(engine) = &mut self.engine else {
            return Err(Error::InvalidParams);
        };
        let updates = engine.step(timeframe, close_at, bar)?;
        let Some(bar) = bar else {
            return Ok(Vec::new());
        };
        Ok(updates
            .iter()
            .filter_map(|figure| signal_at_close(self.mode, close_at, bar.close, figure))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use SignalMode::*;
    use setups_indicators::TriangleParams;

    fn params(signal_mode: SignalMode) -> TrianglesParams {
        TrianglesParams {
            signal_mode,
            indicator: TriangleParams {
                timeframes: vec!["2m".into(), "1m".into()],
                atr_period: 2,
                left_bars: 1,
                right_bars: 1,
                min_height_atr: 1.,
                min_wave_atr: 0.2,
                breakout_atr: 0.,
                min_compression_pct: 20.,
                ..Default::default()
            },
        }
    }

    fn detector(signal_mode: SignalMode) -> TriangleDetector {
        TriangleDetector::new(params(signal_mode), 0).unwrap()
    }

    #[test]
    fn checkpoint_continues_each_mode_without_reissuing_signals() {
        let id = Identity {
            venue: "test".into(),
            instrument: "abc".into(),
            source: "saved".into(),
            snapshot: "v1".into(),
            timeframe: setups_indicators::Timeframe::MINUTE,
            canonical_start: 0,
        };
        for (mode, expected, other) in [
            (Recognition, 720, Breakout),
            (Breakout, 840, Retest),
            (Retest, 960, Recognition),
        ] {
            let p = params(mode);
            let mut reference = detector(mode);
            let mut resumed = detector(mode);
            let mut times = Vec::new();
            for i in 0..22 {
                let at = i * 60;
                let bytes = resumed.encode_checkpoint(&id).unwrap();
                assert!(matches!(
                    TriangleDetector::from_checkpoint(&bytes, &id, &params(other), at),
                    Err(Error::IncompatibleCheckpoint)
                ));
                assert!(matches!(
                    TriangleStream::from_checkpoint(&bytes, &id, &p.indicator, at),
                    Err(Error::IncompatibleCheckpoint)
                ));
                resumed = TriangleDetector::from_checkpoint(&bytes, &id, &p, at).unwrap();
                assert_eq!(resumed.next_open_at(), at);
                let row = (i != 18).then(|| minute(i, false, false));
                let out = resumed.step(at, row).unwrap();
                assert_eq!(out, reference.step(at, row).unwrap());
                for setup in &out {
                    let legacy = serde_json::json!(setup);
                    assert!(legacy.get("quality").is_none());
                    assert_eq!(
                        serde_json::from_value::<TriangleSetup>(legacy).unwrap(),
                        *setup
                    );
                }
                times.extend(out.iter().map(|s| s.close_time_unix));
            }
            assert_eq!(times, [expected]);
            let bytes = resumed.encode_checkpoint(&id).unwrap();
            let mut restored = TriangleDetector::from_checkpoint(&bytes, &id, &p, 22 * 60).unwrap();
            assert!(matches!(
                restored.step(21 * 60, None),
                Err(Error::NonContiguous { .. })
            ));
        }
    }

    fn f(n: i128) -> Fixed {
        Fixed::from_units(n * Fixed::SCALE).unwrap()
    }

    // Five alternating pivots, a wick, a close outside, then a later retest.
    fn minute(i: i64, bearish: bool, neutral: bool) -> TriangleMinute {
        let (h, l, c) = match i {
            0 if !neutral => (72, 68, 70),
            2 | 6 | 10 => (120, 98, 100),
            4 => (102, 80, 100),
            8 => (102, 88, 100),
            12 => (145, 98, 100),
            13 => (145, 98, 140),
            14 => (145, 139, 140),
            15.. => (145, 90, 135),
            _ => (102, 98, 100),
        };
        let (h, l, c) = if bearish {
            (200 - l, 200 - h, 200 - c)
        } else {
            (h, l, c)
        };
        TriangleMinute {
            open: Some(f(c)),
            high: f(h),
            low: f(l),
            close: f(c),
            volume: f(1),
        }
    }

    #[test]
    fn geometry_signals_match_chart_across_every_resume() {
        fn config<const B: bool>(mode: SignalMode) -> GeometryTrianglesParams<B> {
            serde_json::from_value(serde_json::json!({
                "signalMode":mode,"timeframes":["1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                "minHeightAtr":1.0,"minWaveAtr":0.2,"breakoutAtr":0.0,"minCompressionPct":20.0,
                "multiScale":true,"useWicks":true,"minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0
            })).unwrap()
        }
        fn check<const B: bool>(mode: SignalMode, expected: i64, neutral: bool) -> Option<u8> {
            let id = Identity {
                venue: "test".into(),
                instrument: "abc".into(),
                source: "saved".into(),
                snapshot: "same".into(),
                timeframe: setups_indicators::Timeframe::MINUTE,
                canonical_start: 0,
            };
            let p = config::<B>(mode);
            let mut chart = p.indicator.stream(0).unwrap();
            let mut run = GeometryDetector::new(&p, 0).unwrap();
            let v1 = DirectionalTrianglesParams::<B> {
                signal_mode: mode,
                ..Default::default()
            };
            let legacy = TriangleDetector::new_directional(v1.clone(), 0)
                .unwrap()
                .encode_checkpoint(&id)
                .unwrap();
            assert!(GeometryDetector::from_checkpoint(&legacy, &id, &p, 0).is_err());
            let mut signals = Vec::new();
            for i in 0..22 {
                let at = i * 60;
                let bytes = run.encode_checkpoint(&id).unwrap();
                if i == 12 {
                    let other = if mode == Recognition {
                        Breakout
                    } else {
                        Recognition
                    };
                    assert!(
                        GeometryDetector::from_checkpoint(&bytes, &id, &config::<B>(other), at)
                            .is_err()
                    );
                    assert!(
                        TriangleDetector::from_directional_checkpoint(&bytes, &id, &v1, at)
                            .is_err()
                    );
                    if B {
                        assert!(
                            GeometryDetector::from_checkpoint(
                                &bytes,
                                &id,
                                &config::<false>(mode),
                                at
                            )
                            .is_err()
                        );
                    }
                }
                run = GeometryDetector::from_checkpoint(&bytes, &id, &p, at).unwrap();
                assert_eq!(run.next_open_at(), at);
                let row = (i != 18).then(|| minute(i, !B, neutral));
                let updates = chart.step(at, row).unwrap();
                for setup in run.step(at, row).unwrap() {
                    assert!(updates.contains(&(setup.figure.clone(), setup.quality.unwrap())));
                    assert_eq!(
                        setup.direction,
                        if B {
                            RecommendationDirection::Long
                        } else {
                            RecommendationDirection::Short
                        }
                    );
                    assert_eq!(
                        (
                            setup.open_time_unix,
                            setup.close_time_unix,
                            setup.close_price
                        ),
                        (at, expected, row.unwrap().close)
                    );
                    let details = serde_json::json!(setup);
                    assert_eq!(
                        details["figure"]["availableAt"],
                        if neutral { 840 } else { 720 }
                    );
                    assert_eq!(details["quality"], setup.quality.unwrap());
                    signals.push(setup);
                }
            }
            assert_eq!(signals.len(), usize::from(!neutral || mode != Recognition));
            signals.first().and_then(|s| s.quality)
        }
        for neutral in [false, true] {
            for (mode, expected) in [(Recognition, 720), (Breakout, 840), (Retest, 960)] {
                assert_eq!(
                    check::<true>(mode, expected, neutral),
                    check::<false>(mode, expected, neutral)
                );
            }
        }
    }

    #[test]
    fn saved_pairs_resume_like_minutes() {
        fn check<const B: bool>(v2: bool, multi: bool) {
            let mut config = serde_json::json!({
                "signalMode":"recognition","timeframes":["2m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                "minHeightAtr":1.0,"minWaveAtr":0.2,"breakoutAtr":0.0,"minCompressionPct":20.0
            });
            if multi {
                config["timeframes"] = serde_json::json!(["2m", "1m"]);
            }
            let legacy =
                VersionedTrianglesParams::<B>::V1(serde_json::from_value(config.clone()).unwrap());
            let params: VersionedTrianglesParams<B> = if v2 {
                config["minQuality"] = serde_json::json!(0);
                config["minWaveTransitions"] = serde_json::json!(2);
                config["minAmplitudePct"] = serde_json::json!(60);
                config["multiScale"] = serde_json::json!(true);
                config["useWicks"] = serde_json::json!(true);
                VersionedTrianglesParams::V2(serde_json::from_value(config).unwrap())
            } else {
                legacy.clone()
            };
            let id = Identity {
                venue: "test".into(),
                instrument: "abc".into(),
                source: "saved".into(),
                snapshot: "same".into(),
                timeframe: setups_indicators::Timeframe::MINUTE,
                canonical_start: 0,
            };
            let mut saved = TriangleFrameDetector::new_versioned(&params).unwrap();
            let warm = i64::from(saved.required);
            let mut stream: Box<dyn FnMut(i64, TriangleMinute) -> Vec<TriangleSetup>> =
                match &params {
                    VersionedTrianglesParams::V1(p) => {
                        let mut d = TriangleDetector::new_directional(p.clone(), 0).unwrap();
                        Box::new(move |t, r| d.step(t, Some(r)).unwrap())
                    }
                    VersionedTrianglesParams::V2(p) => {
                        let mut d = GeometryDetector::new(p, 0).unwrap();
                        Box::new(move |t, r| d.step(t, Some(r)).unwrap())
                    }
                };
            let mut count = 0;
            for i in 0..warm + 18 {
                let at = i * 120;
                let r = minute((i - warm).max(0), !B, false);
                let mut first = r;
                let mut second = r;
                let mut extrema = (at, at);
                if multi {
                    if i % 2 == 0 {
                        first.low = r.close;
                        second.high = r.close;
                        extrema.1 += 60;
                    } else {
                        first.high = r.close;
                        second.low = r.close;
                        extrema.0 += 60;
                    }
                }
                let one = |t, row: TriangleMinute| {
                    (
                        "1m",
                        Some(TriangleBar {
                            open_at: t,
                            open: row.open.unwrap(),
                            high: row.high,
                            low: row.low,
                            close: row.close,
                            volume: row.volume,
                        }),
                        Some((t, t)),
                    )
                };
                let early = stream(at, first);
                if multi {
                    assert_eq!(saved.step_group(at + 60, &[one(at, first)]).unwrap(), early);
                    count += early.len();
                } else {
                    assert!(early.is_empty());
                }
                let expected = stream(at + 60, second);
                let bar = TriangleBar {
                    open_at: at,
                    open: r.open.unwrap(),
                    high: r.high,
                    low: r.low,
                    close: r.close,
                    volume: Fixed::from_units(2 * r.volume.units()).unwrap(),
                };
                if !multi || i >= warm {
                    let bytes = saved.encode_checkpoint(&id).unwrap();
                    if v2 && i == warm {
                        assert!(
                            TriangleFrameDetector::from_checkpoint(&bytes, &id, &legacy).is_err()
                        );
                    }
                    saved = TriangleFrameDetector::from_checkpoint(&bytes, &id, &params).unwrap();
                }
                let group = [("2m", Some(bar), Some(extrema)), one(at + 60, second)];
                let actual = saved
                    .step_group(at + 120, &group[..if multi { 2 } else { 1 }])
                    .unwrap();
                assert_eq!(actual, expected, "bull={B}, v2={v2}, bar={i}");
                count += actual.len();
            }
            assert!(count > 0, "bull={B}, v2={v2}");
            if multi {
                let at = (warm + 18) * 120;
                let r = minute(18, !B, false);
                let one = |t| {
                    (
                        "1m",
                        Some(TriangleBar {
                            open_at: t,
                            open: r.open.unwrap(),
                            high: r.high,
                            low: r.low,
                            close: r.close,
                            volume: r.volume,
                        }),
                        Some((t, t)),
                    )
                };
                saved.step_group(at + 60, &[one(at)]).unwrap();
                saved
                    .step_group(at + 120, &[("2m", None, None), one(at + 60)])
                    .unwrap();
                let bytes = saved.encode_checkpoint(&id).unwrap();
                let restored =
                    TriangleFrameDetector::from_checkpoint(&bytes, &id, &params).unwrap();
                // The checkpoint stores only the consecutive count. A caller
                // that re-reads the full warmup window primes readiness from
                // the saved bars; a bare restore remains conservative.
                assert_eq!(restored.waiting_frames(), ["2m"]);
            }
        }
        for v2 in [false, true] {
            for multi in [false, true] {
                check::<true>(v2, multi);
                check::<false>(v2, multi);
            }
        }
    }

    #[test]
    fn frame_detector_matches_minute_stream_on_saved_closed_bars() {
        let params: DirectionalTrianglesParams<true> = serde_json::from_value(serde_json::json!({
            "signalMode":"recognition","timeframes":["2m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
            "minHeightAtr":1.0,"minWaveAtr":0.2,"breakoutAtr":0.0,"minCompressionPct":20.0
        }))
        .unwrap();
        let mut minute_detector = TriangleDetector::new_directional(params.clone(), 0).unwrap();
        let versioned = VersionedTrianglesParams::V1(params);
        let mut frame_detector = TriangleFrameDetector::new_versioned(&versioned).unwrap();
        let source = Identity {
            venue: "test".into(), instrument: "abc".into(), source: "closed".into(),
            snapshot: "revision-1".into(), timeframe: setups_indicators::Timeframe::MINUTE,
            canonical_start: 0,
        };
        let mut expected = Vec::new();
        for i in 0..40 {
            let row = minute(i, false, false);
            expected.extend(minute_detector.step(i * 60, Some(row)).unwrap());
        }
        let mut actual = Vec::new();
        for i in 0..20 {
            let first = minute(i * 2, false, false);
            let second = minute(i * 2 + 1, false, false);
            let open = first.open.unwrap();
            let high = if first.high > second.high {
                first.high
            } else {
                second.high
            };
            let low = if first.low < second.low {
                first.low
            } else {
                second.low
            };
            let volume = Fixed::from_units(first.volume.units() + second.volume.units()).unwrap();
            let bar = TriangleBar {
                open_at: i * 120,
                open,
                high,
                low,
                close: second.close,
                volume,
            };
            actual.extend(frame_detector.step("2m", (i + 1) * 120, Some(bar)).unwrap());
            if i == 9 {
                let bytes = frame_detector.encode_adaptive_checkpoint(&source, 1260).unwrap();
                let restore = |data: &[u8], at| TriangleFrameDetector::from_adaptive_checkpoint(
                    data, &source, &versioned, at,
                );
                assert!(restore(&bytes, 1200).is_err());
                assert!(restore(&minute_detector.encode_checkpoint(&source).unwrap(), 2400).is_err());
                frame_detector = restore(&bytes, 1260).unwrap();
            }
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn frame_detector_gap_in_one_timeframe_does_not_block_other_frames() {
        let params: DirectionalTrianglesParams<true> = serde_json::from_value(
            serde_json::json!({
                "signalMode":"recognition","timeframes":["5m","1m"],"atrPeriod":2,"leftBars":1,"rightBars":1,
                "minHeightAtr":1.0,"minWaveAtr":0.2,"breakoutAtr":0.0,"minCompressionPct":20.0,
                "gapLeftMinutes":0,"gapRightMinutes":0,"touchAtr":0.01
            }),
        )
        .unwrap();
        let mut rows: Vec<_> = (0..70)
            .map(|i| {
                minute(
                    match i {
                        10 | 20 | 30 | 40 | 50 => i / 5,
                        69 => 13,
                        _ => 1,
                    },
                    false,
                    true,
                )
            })
            .collect();
        rows[..5].fill(minute(0, false, false));
        let mut detector = TriangleFrameDetector::new_directional(params).unwrap();
        let mut setups = Vec::new();
        for (i, row) in rows.into_iter().enumerate() {
            let close = (i as i64 + 1) * 60;
            if close % 300 == 0 {
                setups.extend(detector.step("5m", close, None).unwrap());
            }
            if close % 60 == 0 {
                let bar = TriangleBar {
                    open_at: i as i64 * 60,
                    open: row.open.unwrap(),
                    high: row.high,
                    low: row.low,
                    close: row.close,
                    volume: row.volume,
                };
                setups.extend(detector.step("1m", close, Some(bar)).unwrap());
            }
        }
        assert_eq!(setups.len(), 1);
        assert_eq!(
            (
                setups[0].figure.timeframe.as_str(),
                setups[0].close_time_unix
            ),
            ("1m", 52 * 60)
        );
    }

    #[test]
    fn directional_same_close_across_timeframes() {
        fn run<const B: bool>(
            mode: SignalMode,
            frames: &[&str],
            rows: &[TriangleMinute],
        ) -> Vec<TriangleSetup> {
            let params: DirectionalTrianglesParams<B> = serde_json::from_value(serde_json::json!({
                "signalMode":mode,"timeframes":frames,"atrPeriod":2,"leftBars":1,"rightBars":1,
                "minHeightAtr":1.0,"minWaveAtr":0.2,"breakoutAtr":0.0,"minCompressionPct":20.0,
                "gapLeftMinutes":0,"gapRightMinutes":0,"touchAtr":0.01
            }))
            .unwrap();
            let mut detector = TriangleDetector::new_directional(params, 0).unwrap();
            rows.iter()
                .enumerate()
                .flat_map(|(i, row)| detector.step(i as i64 * 60, Some(*row)).unwrap())
                .collect()
        }
        fn check<const B: bool>() {
            // Both neutral candidates are independently confirmed on the same close.
            let tie: Vec<_> = (0..70)
                .map(|i| {
                    minute(
                        match i {
                            10 | 20 | 30 | 40 | 50 => i / 5,
                            69 => 13,
                            _ => 1,
                        },
                        !B,
                        true,
                    )
                })
                .collect();
            for frames in [["5m", "1m"], ["1m", "5m"]] {
                for selected in [&frames[..1], &frames[..]] {
                    let out = run::<B>(Breakout, selected, &tie);
                    assert_eq!(out.len(), 1, "{selected:?}");
                    assert_eq!(out[0].figure.timeframe, frames[0]);
                    assert_eq!(out[0].close_time_unix, 70 * 60);
                    assert!(run::<B>(Recognition, selected, &tie).is_empty());
                }
            }
            // With a pole the 1m candidate is already active before the 5m close.
            let mut directed = tie;
            directed[..5].fill(minute(0, !B, false));
            for frames in [["5m", "1m"], ["1m", "5m"]] {
                for selected in [&frames[..1], &frames[..]] {
                    let out = run::<B>(Recognition, selected, &directed);
                    let (winner, close) = if selected == ["5m"] {
                        ("5m", 60)
                    } else {
                        ("1m", 52)
                    };
                    assert_eq!(out.len(), 1);
                    assert_eq!(
                        (out[0].figure.timeframe.as_str(), out[0].close_time_unix),
                        (winner, close * 60)
                    );
                }
            }
            // After the 5m breakout a second 1m triangle forms without
            // touching the old boundary. One wick then crosses both boundaries.
            let mut rows: Vec<_> = (0..70).map(|i| minute(i / 5, !B, false)).collect();
            for i in 0..15 {
                let mut row = minute(i, !B, false);
                let shift = |v: Fixed| {
                    Fixed::from_units(v.units() + if B { f(54).units() } else { -f(54).units() })
                        .unwrap()
                };
                row.high = shift(row.high);
                row.low = shift(row.low);
                row.close = shift(row.close);
                if i == 14 && B {
                    row.low = f(90);
                }
                if i == 14 && !B {
                    row.high = f(110);
                }
                row.open = Some(row.close);
                rows.push(row);
            }
            for frames in [["5m", "1m"], ["1m", "5m"]] {
                for (mode, closes) in [
                    (Recognition, [60, 82]),
                    (Breakout, [70, 84]),
                    (Retest, [85, 85]),
                ] {
                    let out = run::<B>(mode, &frames, &rows);
                    let events: Vec<_> = out
                        .iter()
                        .map(|s| (s.figure.timeframe.as_str(), s.close_time_unix / 60))
                        .collect();
                    let order = if mode == Retest { frames } else { ["5m", "1m"] };
                    assert_eq!(
                        events,
                        [(order[0], closes[0]), (order[1], closes[1])],
                        "{mode:?} {frames:?}"
                    );
                    assert_ne!(out[0].figure.id, out[1].figure.id);
                    assert!(out.iter().all(|s| s.direction
                        == if B {
                            RecommendationDirection::Long
                        } else {
                            RecommendationDirection::Short
                        }));
                }
            }
        }
        check::<true>();
        check::<false>();
    }

    #[test]
    fn directional_pair_matches_solo_and_indicator_across_every_resume() {
        fn config<const B: bool>(mode: SignalMode) -> DirectionalTrianglesParams<B> {
            serde_json::from_value(
                serde_json::json!({"signalMode":mode,"timeframes":["2m","1m"],
                "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
                "breakoutAtr":0.0,"minCompressionPct":20.0}),
            )
            .unwrap()
        }
        let id = Identity {
            venue: "test".into(),
            instrument: "abc".into(),
            source: "saved".into(),
            snapshot: "v1".into(),
            timeframe: setups_indicators::Timeframe::MINUTE,
            canonical_start: 0,
        };
        for (mode, expected, other) in [
            (Recognition, 720, Breakout),
            (Breakout, 840, Retest),
            (Retest, 960, Recognition),
        ] {
            let bull = config::<true>(mode);
            let bear = config::<false>(mode);
            let legacy = detector(mode).encode_checkpoint(&id).unwrap();
            assert!(TriangleDetector::from_directional_checkpoint(&legacy, &id, &bull, 0).is_err());
            for neutral in [true, false] {
                let mut pair = [
                    TriangleDetector::new_directional(bull.clone(), 0).unwrap(),
                    TriangleDetector::new_directional(bear.clone(), 0).unwrap(),
                ];
                let mut charts = [
                    bull.indicator.stream(0).unwrap(),
                    bear.indicator.stream(0).unwrap(),
                ];
                let mut signals = [vec![], vec![]];
                let rows = (0..40).map(|i| (i % 20 < 18).then(|| minute(i % 20, i >= 20, neutral)));
                for (i, row) in rows.clone().enumerate() {
                    let at = i as i64 * 60;
                    for side in 0..2 {
                        let bytes = pair[side].encode_checkpoint(&id).unwrap();
                        if side == 0 {
                            assert!(
                                TriangleDetector::from_directional_checkpoint(
                                    &bytes, &id, &bear, at
                                )
                                .is_err()
                            );
                            assert!(
                                TriangleDetector::from_directional_checkpoint(
                                    &bytes,
                                    &id,
                                    &config::<true>(other),
                                    at
                                )
                                .is_err()
                            );
                            assert!(
                                TriangleDetector::from_checkpoint(&bytes, &id, &params(mode), at)
                                    .is_err()
                            );
                            pair[side] = TriangleDetector::from_directional_checkpoint(
                                &bytes, &id, &bull, at,
                            )
                            .unwrap();
                        } else {
                            assert!(
                                TriangleDetector::from_directional_checkpoint(
                                    &bytes, &id, &bull, at
                                )
                                .is_err()
                            );
                            pair[side] = TriangleDetector::from_directional_checkpoint(
                                &bytes, &id, &bear, at,
                            )
                            .unwrap();
                        }
                        assert_eq!(pair[side].encode_checkpoint(&id).unwrap(), bytes);
                        let out = pair[side].step(at, row).unwrap();
                        let figures = charts[side].step(at, row).unwrap();
                        let projected: Vec<_> = figures
                            .iter()
                            .filter_map(|f| signal_at_close(mode, at + 60, row?.close, f))
                            .collect();
                        assert_eq!(out, projected);
                        signals[side].extend(out);
                    }
                }
                for (side, mut solo) in [
                    TriangleDetector::new_directional(bull.clone(), 0).unwrap(),
                    TriangleDetector::new_directional(bear.clone(), 0).unwrap(),
                ]
                .into_iter()
                .enumerate()
                {
                    let all: Vec<_> = rows
                        .clone()
                        .enumerate()
                        .flat_map(|(i, row)| solo.step(i as i64 * 60, row).unwrap())
                        .collect();
                    assert_eq!(signals[side], all);
                    assert_eq!(all.len(), usize::from(!neutral || mode != Recognition));
                    if let Some(s) = all.first() {
                        assert_eq!(
                            s.direction,
                            [
                                RecommendationDirection::Long,
                                RecommendationDirection::Short
                            ][side]
                        );
                        assert_eq!(s.close_time_unix, expected + side as i64 * 1200);
                        assert_eq!(
                            s.figure.available_at,
                            (if neutral { 840 } else { 720 }) + side as i64 * 1200
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn portalusdt_historical_closes_and_followup_retest() {
        // Bybit PORTALUSDT 2026-12-08, indicator regression HLC in 1e-6.
        // Reconstruct minute input preserving 15m HLC; volume filters are off.
        let hlc = [
            (11194, 11094, 11120),
            (11130, 11034, 11120),
            (11255, 11108, 11230),
            (11232, 10977, 11001),
            (12694, 10996, 12338),
            (12539, 11777, 12081),
            (12154, 11766, 11838),
            (11895, 11715, 11715),
            (11770, 11651, 11658),
            (11741, 11593, 11646),
            (11974, 11088, 11266),
            (11409, 11059, 11205),
            (11231, 11040, 11086),
            (11107, 10905, 11033),
            (11056, 10945, 11011),
            (11242, 10966, 11232),
            (11280, 11145, 11172),
            (11270, 11124, 11226),
            (11230, 11011, 11070),
            (11094, 11012, 11042),
            (11154, 11038, 11145),
            (11166, 11070, 11102),
            (11112, 10912, 10970),
            (11045, 10920, 11034),
            (11076, 10972, 11048),
            (11086, 10984, 11017),
            (11122, 11017, 11059),
            (11088, 11017, 11060),
            (11156, 11053, 11151),
            (11241, 11063, 11074),
            (12275, 11017, 11681),
            (12390, 11490, 12239),
            (13400, 12168, 13082),
            (13423, 12752, 13032),
            (13144, 12662, 12806),
            (12808, 12378, 12433),
            (12486, 12081, 12138),
            (12353, 12087, 12137),
            (13341, 12125, 13217),
            (13280, 13075, 13132),
            (13254, 13052, 13137),
            (13233, 13034, 13206),
            (13224, 13107, 13119),
            (13186, 12927, 13173),
            (13266, 12972, 13091),
            (13299, 13084, 13150),
            (13237, 13126, 13181),
            (13326, 13134, 13142),
            (13213, 12648, 12846),
            (12956, 12689, 12697),
            (12807, 12587, 12596),
            (12701, 12478, 12660),
            (13207, 12590, 13026),
            (13173, 12954, 13066),
            (13143, 12889, 12942),
            (13104, 12866, 12965),
            (13137, 12950, 13137),
            (13162, 12794, 12805),
            (14534, 12737, 14456),
            (14500, 13000, 14000), // synthetic retest after the historical breakout
        ];
        let start = 1_796_695_200;
        let price = |v| Fixed::from_units(v * 100i128).unwrap();
        for (signal_mode, frame) in [(Recognition, 54), (Breakout, 59), (Retest, 60)] {
            let mut run = TriangleDetector::new(
                TrianglesParams {
                    signal_mode,
                    indicator: TriangleParams {
                        timeframes: vec!["15m".into()],
                        ..Default::default()
                    },
                },
                start,
            )
            .unwrap();
            let mut signals = Vec::new();
            for (i, (h, l, c)) in (0..).zip(hlc) {
                for j in 0..15 {
                    let row = TriangleMinute {
                        open: Some(price(c)),
                        high: price(h),
                        low: price(l),
                        close: price(c),
                        volume: f(1),
                    };
                    signals.extend(run.step(start + i * 900 + j * 60, Some(row)).unwrap());
                }
            }
            assert_eq!(signals.len(), 1, "{signal_mode:?}");
            assert_eq!(signals[0].close_time_unix, start + frame * 900);
            assert_eq!(signals[0].direction, RecommendationDirection::Long);
            assert_eq!(signals[0].close_price, price(hlc[frame as usize - 1].2));
        }
    }

    #[test]
    fn directional_confirmations_only_on_their_own_close() {
        for bearish in [false, true] {
            let mut ids = Vec::new();
            for (mode, expected) in [(Recognition, 11), (Breakout, 13), (Retest, 15)] {
                let mut run = detector(mode);
                for i in 0..19 {
                    let row = minute(i, bearish, false);
                    let out = run.step(i * 60, Some(row)).unwrap();
                    assert_eq!(
                        out.len(),
                        usize::from(i == expected),
                        "{mode:?} {bearish} {i}"
                    );
                    if let Some(s) = out.first() {
                        assert_eq!(
                            s.direction,
                            if bearish {
                                RecommendationDirection::Short
                            } else {
                                RecommendationDirection::Long
                            }
                        );
                        assert_eq!(
                            (s.open_time_unix, s.close_time_unix, s.close_price),
                            (i * 60, i * 60 + 60, row.close)
                        );
                        assert_eq!(s.figure.available_at, 720);
                        assert_eq!(s.figure.retest_at, (mode == Retest).then_some(960));
                        assert_eq!(s.figure.timeframe, "1m");
                        assert_eq!(s.figure.touches.len(), 5);
                        ids.push(s.figure.id.clone());
                    }
                }
            }
            assert!(ids.windows(2).all(|pair| pair[0] == pair[1]));
        }
    }

    #[test]
    fn neutral_recognition_is_not_backdated_by_a_later_breakout() {
        let mut recognition = detector(Recognition);
        let mut breakout = detector(Breakout);
        for i in 0..17 {
            let row = Some(minute(i, false, true));
            assert!(recognition.step(i * 60, row).unwrap().is_empty());
            let out = breakout.step(i * 60, row).unwrap();
            assert_eq!(out.len(), usize::from(i == 13));
            if let Some(s) = out.first() {
                assert_eq!((s.figure.available_at, s.close_time_unix), (720, 840));
            }
        }
    }

    #[test]
    fn explicit_gap_does_not_cancel_or_reissue_recognition() {
        let mut run = detector(Recognition);
        let mut signals = Vec::new();
        for i in 0..17 {
            let row = (i != 12).then(|| minute(i, false, false));
            signals.extend(run.step(i * 60, row).unwrap());
        }
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].figure.state, TriangleState::Active);
        assert!(matches!(
            run.step(18 * 60, None),
            Err(Error::NonContiguous { .. })
        ));
    }
}
