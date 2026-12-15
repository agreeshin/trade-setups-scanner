use super::*;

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

#[derive(Clone)]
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
    next: i64,
}

impl TriangleStream {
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
