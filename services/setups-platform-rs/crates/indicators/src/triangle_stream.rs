use super::*;

#[path = "triangle_pivots.rs"]
mod pivots;
pub use pivots::{GeometryPivots, GeometryStream, TriangleGeometry};

fn directional_definition(version: u16, id: &str, context: &str) -> String {
    format!("directional-triangle-stream/v{version}/{id}/{context}")
}

#[test]
fn directional_checkpoint_rejects_other_version_even_with_identical_payload() {
    let id = DirectionalTriangles::<false>::ID;
    let old = directional_definition(1, id, "stream");
    let new = directional_definition(GeometryTriangles::<false>::VERSION, id, "stream");
    for (write, read) in [(&old, &new), (&new, &old)] {
        let bytes = checkpoint::encode(write, 17u32).unwrap();
        assert_eq!(checkpoint::decode::<u32>(&bytes, read), Err(Error::IncompatibleCheckpoint));
    }
}

#[test]
fn directional_restore_rejects_misbound_and_impossible_slots() {
    let source = Identity { venue: "test".into(), instrument: "abc".into(), source: "saved".into(),
        snapshot: "v1".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
    let p: DirectionalTriangles<true> = serde_json::from_str(r#"{"timeframes":["1m","2m"],
        "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
        "breakoutAtr":0.0,"minCompressionPct":20.0}"#).unwrap();
    let mut stream = p.stream(0).unwrap();
    let price = |n| Fixed::from_units(n * Fixed::SCALE).unwrap();
    let reject = |mut run: TriangleStream, change: fn(&mut TriangleStream)| {
        change(&mut run);
        let bytes = run.encode_checkpoint(&source).unwrap();
        assert!(matches!(TriangleStream::from_directional_checkpoint_for::<true>(
            &bytes, &source, &p, run.next, "stream"), Err(Error::InvalidCheckpoint)));
    };
    for i in 0..=13 {
        let high = match i { 2|6|10 => 120, 12|13 => 145, _ => 102 };
        let low = match i { 4 => 80, 8 => 88, _ => 98 };
        stream.step(i*60, Some(TriangleMinute { open: Some(price(100)), high: price(high), low: price(low),
            close: price(if i == 13 {140} else {100}), volume: price(1) })).unwrap();
        if i == 11 {
            reject(stream.clone(), |r| r.engine.1.as_mut().unwrap().clear());
            reject(stream.clone(), |r| r.engine.1.as_mut().unwrap().push(None));
            reject(stream.clone(), |r| r.engine.1.as_mut().unwrap().swap(0, 1));
            reject(stream.clone(), |r| r.engine.1.as_mut().unwrap()[0].as_mut().unwrap().length = usize::MAX);
            reject(stream.clone(), |r| r.engine.1.as_mut().unwrap()[0].as_mut().unwrap().figure.direction = Bullish);
            reject(stream.clone(), |r| r.engine.1.as_mut().unwrap()[0].as_mut().unwrap().figure.state = Expired);
            reject(stream.clone(), |r| r.engine.0.streams[0].reserved_to = Some(720));
        }
    }
    let bytes = stream.encode_checkpoint(&source).unwrap();
    let restore = |id, params, at| TriangleStream::from_directional_checkpoint_for::<true>(&bytes, id, params, at, "stream");
    let resumed = restore(&source, &p, 840).unwrap();
    assert_eq!(resumed.engine.0.streams[0].tracking.as_ref().unwrap().projection_at, Some(720));
    let mut changed = p.clone();
    changed.0.timeframes.reverse();
    assert!(restore(&source, &changed, 840).is_err());
    assert!(restore(&source, &p, 780).is_err());
    assert!(restore(&Identity { snapshot:"other".into(), ..source.clone() }, &p, 840).is_err());
    reject(stream.clone(), |r| r.engine.0.streams[0].tracking.as_mut().unwrap().projection_at = None);
    reject(stream.clone(), |r| r.engine.0.streams[0].tracking.as_mut().unwrap().projection_at = Some(840));
    reject(stream, |r| r.engine.0.streams[0].tracking.as_mut().unwrap().figure.state = BreakoutDown);
}

#[test]
fn rejects_inconsistent_stream_state_even_with_valid_checksum() {
    let id = Identity {
        venue: "test".into(),
        instrument: "abc".into(),
        source: "saved".into(),
        snapshot: "v1".into(),
        timeframe: Timeframe::MINUTE,
        canonical_start: 0,
    };
    let params = TriangleParams {
        timeframes: vec!["2m".into()],
        ..Default::default()
    };
    let mut stream = TriangleStream::new(params.clone(), 0).unwrap();
    let price = "1".parse().unwrap();
    for at in [0, 60, 120] {
        stream
            .step(
                at,
                Some(TriangleMinute {
                    open: Some(price),
                    high: price,
                    low: price,
                    close: price,
                    volume: price,
                }),
            )
            .unwrap();
    }
    let reject = |mut run: TriangleStream, change: fn(&mut TriangleStream)| {
        change(&mut run);
        let bytes = run.encode_checkpoint(&id).unwrap();
        assert!(matches!(
            TriangleStream::from_checkpoint(&bytes, &id, &params, 180),
            Err(Error::InvalidCheckpoint)
        ));
    };
    reject(stream.clone(), |run| run.buckets[0].end += 60);
    reject(stream.clone(), |run| {
        run.buckets[0].bar.as_mut().unwrap().open_at = 0
    });
    reject(stream.clone(), |run| run.buckets[0].observed = 2);
    reject(stream.clone(), |run| run.buckets[0].gap = true);
    reject(stream, |run| run.engine.0.last = None);
}

#[test]
fn aggregate_preserves_first_open_last_close_and_summed_volume() {
    let mut stream = TriangleStream::new(
        TriangleParams {
            timeframes: vec!["2m".into()],
            ..Default::default()
        },
        240,
    )
    .unwrap();
    for at in [240, 300] {
        stream
            .step(
                at,
                Some(TriangleMinute {
                    open: (at == 240).then(|| "1.5".parse().unwrap()),
                    high: "4".parse().unwrap(),
                    low: "1".parse().unwrap(),
                    close: if at == 300 { "3" } else { "2" }.parse().unwrap(),
                    volume: "1.25".parse().unwrap(),
                }),
            )
            .unwrap();
    }
    let b = stream.engine.0.streams[0].bars.front().unwrap();
    assert_eq!(b.open_at, 240);
    assert_eq!(b.open, "1.5".parse::<Fixed>().unwrap());
    assert_eq!(b.close, "3".parse::<Fixed>().unwrap());
    assert_eq!(b.volume, "2.5".parse::<Fixed>().unwrap());
}

/// Only the first minute of a selected frame needs a representable open.
#[derive(Clone, Copy)]
pub struct TriangleMinute {
    pub open: Option<Fixed>,
    pub high: Fixed,
    pub low: Fixed,
    pub close: Fixed,
    pub volume: Fixed,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bucket {
    frame: Timeframe,
    open: i64,
    end: i64,
    bar: Option<TriangleBar>,
    observed: u32,
    gap: bool,
}

impl Bucket {
    fn push(&mut self, at: i64, row: Option<TriangleMinute>) -> Result<(), Error> {
        // A missing minute poisons the bucket until its next opening boundary.
        let Some(row) = row else {
            self.bar = None;
            return Ok(());
        };
        if at == self.open {
            let open = row.open.ok_or(Error::InvalidDecimal)?;
            if open < row.low || open > row.high {
                return Err(Error::InvalidPrice);
            }
            self.bar = Some(TriangleBar {
                open_at: at,
                open,
                high: row.high,
                low: row.low,
                close: row.close,
                volume: row.volume,
            });
        } else if let Some(bar) = &mut self.bar {
            bar.high = bar.high.max(row.high);
            bar.low = bar.low.min(row.low);
            bar.close = row.close;
            let units = bar
                .volume
                .units()
                .checked_add(row.volume.units())
                .ok_or(Error::ArithmeticOverflow)?;
            bar.volume = Fixed::from_units(units)?;
        }
        Ok(())
    }
}

/// One partially formed candle per configured timeframe, in tie-break order.
#[derive(Clone)]
pub struct TriangleStream {
    engine: TriangleEngine,
    buckets: Vec<Bucket>,
    start: i64,
    next: i64,
}

impl TriangleStream {
    pub(super) fn directional(params: TriangleParams, start: i64) -> Result<Self, Error> {
        let mut stream = Self::new(params, start)?;
        stream.engine.1 = Some(vec![None; stream.buckets.len()]);
        Ok(stream)
    }

    pub fn new(params: TriangleParams, start: i64) -> Result<Self, Error> {
        if start % 60 != 0 {
            return Err(Error::InvalidTimestamp);
        }
        let engine = TriangleEngine::new(params)?;
        let mut buckets = Vec::with_capacity(engine.0.streams.len());
        for s in &engine.0.streams {
            let (open, end) = bucket(s.frame, start)?;
            buckets.push(Bucket {
                frame: s.frame,
                open,
                end,
                bar: None,
                observed: 0,
                gap: false,
            });
        }
        Ok(Self {
            engine,
            buckets,
            start,
            next: start,
        })
    }

    pub fn observed(&self) -> u32 {
        self.buckets
            .iter()
            .map(|b| b.observed)
            .min()
            .expect("validated timeframes")
    }

    pub fn has_gap(&self) -> bool {
        self.buckets.iter().any(|b| b.gap)
    }

    pub fn next_open_at(&self) -> i64 {
        self.next
    }

    pub fn encode_checkpoint(&self, source: &Identity) -> Result<Vec<u8>, Error> {
        self.encode_checkpoint_for(source, "stream")
    }

    /// Bind a stateless consumer's version and policy in the same checksummed envelope.
    pub fn encode_checkpoint_for(
        &self,
        source: &Identity,
        context: &'static str,
    ) -> Result<Vec<u8>, Error> {
        source.validate()?;
        if source.timeframe != Timeframe::MINUTE || source.canonical_start != self.start {
            return Err(Error::IncompatibleCheckpoint);
        }
        if let Some(pending) = &self.engine.1 {
            let id = if self.engine.0.params.bullish { DirectionalTriangles::<true>::ID } else { DirectionalTriangles::<false>::ID };
            return checkpoint::encode(
                &directional_definition(1, id, context),
                (source, &self.engine.0, &self.buckets, self.next, pending),
            );
        }
        checkpoint::encode(
            &format!("triangle-stream/v1/{context}"),
            (source, &self.engine.0, &self.buckets, self.next),
        )
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        source: &Identity,
        params: &TriangleParams,
        expected_next_open_at: i64,
    ) -> Result<Self, Error> {
        Self::from_checkpoint_for(bytes, source, params, expected_next_open_at, "stream")
    }

    pub fn from_checkpoint_for(
        bytes: &[u8],
        source: &Identity,
        params: &TriangleParams,
        expected_next_open_at: i64,
        context: &'static str,
    ) -> Result<Self, Error> {
        source.validate()?;
        params.validate()?;
        let (identity, run, buckets, next): (Identity, Run, Vec<Bucket>, i64) =
            checkpoint::decode(bytes, &format!("triangle-stream/v1/{context}"))?;
        Self::restore(source, params, expected_next_open_at, (identity, run, buckets, next), None)
    }

    pub fn from_directional_checkpoint_for<const B: bool>(
        bytes: &[u8], source: &Identity, params: &DirectionalTriangles<B>,
        expected_next_open_at: i64, context: &'static str,
    ) -> Result<Self, Error> {
        source.validate()?;
        params.params().validate()?;
        let definition = directional_definition(1, DirectionalTriangles::<B>::ID, context);
        let (identity, run, buckets, next, pending) = checkpoint::decode(bytes, &definition)?;
        Self::restore(source, params.params(), expected_next_open_at, (identity, run, buckets, next), Some(pending))
    }

    fn restore(
        source: &Identity, params: &TriangleParams, expected_next_open_at: i64,
        (identity, run, buckets, next): (Identity, Run, Vec<Bucket>, i64),
        pending: Option<Vec<Option<Tracking>>>,
    ) -> Result<Self, Error> {
        if identity != *source
            || source.timeframe != Timeframe::MINUTE
            || next != expected_next_open_at
        {
            return Err(Error::IncompatibleCheckpoint);
        }
        let engine = TriangleEngine::restore_run(run, params, pending)?;
        let start = source.canonical_start;
        if next < start || next % 60 != 0 || buckets.len() != engine.0.streams.len() {
            return Err(Error::InvalidCheckpoint);
        }
        for (b, s) in buckets.iter().zip(&engine.0.streams) {
            let (open, end) = bucket(s.frame, next)?;
            // Before the first boundary, even a mid-bucket canonical start has no closed frame.
            let through = (open > start).then_some(open);
            let quality = if b.gap {
                crate::Quality::Unavailable(crate::GapReason::Missing)
            } else if b.observed < params.atr_period {
                crate::Quality::Warmup {
                    observed: b.observed,
                    required: params.atr_period,
                }
            } else {
                crate::Quality::Ready
            };
            if (b.frame, b.open, b.end) != (s.frame, open, end)
                || s.through != through
                || (through.is_none() && b.observed != 0)
                || b.gap != (through.is_some() && b.observed == 0)
                || quality != s.atr.quality()
                || s.bars.len() != (b.observed as usize).min(params.max_bars + params.max_pole_bars)
                || s.bars
                    .back()
                    .is_some_and(|last| s.frame.boundary_after(last.open_at, 1) != Ok(open))
                || b.bar.is_some_and(|bar| {
                    open < start
                        || next == open
                        || bar.open_at != open
                        || bar.low == Fixed::ZERO
                        || bar.low > bar.open
                        || bar.open > bar.high
                        || bar.low > bar.close
                        || bar.close > bar.high
                })
                || s.tracking.as_ref().is_some_and(|t| {
                    t.figure.available_at > open
                        || t.figure.end_at > open
                        || t.figure.retest_at.is_some()
                })
            {
                return Err(Error::InvalidCheckpoint);
            }
        }
        Ok(Self {
            engine,
            buckets,
            start,
            next,
        })
    }

    /// Feed every minute, including explicit gaps. Discard the stream on error.
    pub fn step(&mut self, at: i64, row: Option<TriangleMinute>) -> Result<Vec<Triangle>, Error> {
        if self.next != at {
            return Err(Error::NonContiguous {
                expected: self.next,
                actual: at,
            });
        }
        self.next = at.checked_add(60).ok_or(Error::TimestampOverflow)?;
        let mut output = Vec::new();
        for (i, b) in self.buckets.iter_mut().enumerate() {
            b.push(at, row)?;
            if self.next == b.end {
                b.gap = b.bar.is_none();
                b.observed = if b.gap {
                    0
                } else {
                    b.observed.saturating_add(1)
                };
                output.extend(self.engine.step_index(i, b.end, b.bar.take())?);
                (b.open, b.end) = bucket(b.frame, b.end)?;
            }
        }
        Ok(output)
    }
}
