//! One fixed detector per directional algorithm and immutable minute source.
use setups_detector::triangles::{TriangleDetector, TriangleSetup};
use setups_domain::{MINUTE_SECONDS, triangles::DirectionalTrianglesParams};
use setups_indicators::{Error, Identity, Timeframe, TriangleMinute};

pub(crate) struct FixedTriangles<const B: bool> {
    source: Identity,
    detector: TriangleDetector,
    emit_from: i64,
}

// Keep the publication floor across a restart during warmup. The detector
// checkpoint already binds the source, direction, mode, parameters and cursor.
pub(crate) struct Checkpoint {
    detector: Vec<u8>,
    emit_from: i64,
}

impl<const B: bool> FixedTriangles<B> {
    pub(crate) fn new(
        source: &Identity,
        params: DirectionalTrianglesParams<B>,
        emit_from: i64,
    ) -> Result<Self, Error> {
        if source.timeframe != Timeframe::MINUTE
            || [&source.venue, &source.instrument, &source.source, &source.snapshot]
                .iter().any(|name| name.is_empty() || name.len() > 128)
        {
            return Err(Error::InvalidIdentity);
        }
        if emit_from < source.canonical_start || emit_from % MINUTE_SECONDS != 0 {
            return Err(Error::InvalidTimestamp);
        }
        let detector = TriangleDetector::new_directional(params, source.canonical_start)?;
        Ok(Self { source: source.clone(), detector, emit_from })
    }

    pub(crate) fn checkpoint(&self) -> Result<Checkpoint, Error> {
        Ok(Checkpoint {
            detector: self.detector.encode_checkpoint(&self.source)?,
            emit_from: self.emit_from,
        })
    }

    pub(crate) fn restore(
        source: &Identity,
        params: &DirectionalTrianglesParams<B>,
        next_open: i64,
        saved: &Checkpoint,
    ) -> Result<Self, Error> {
        let detector = TriangleDetector::from_directional_checkpoint(
            &saved.detector, source, params, next_open,
        )?;
        Ok(Self { source: source.clone(), detector, emit_from: saved.emit_from })
    }

    pub(crate) fn next_open_at(&self) -> i64 {
        self.detector.next_open_at()
    }

    /// Feed closed minutes including explicit gaps. Discard on detector error.
    pub(crate) fn step(&mut self, open: i64, row: Option<TriangleMinute>) -> Result<Vec<TriangleSetup>, Error> {
        let setups = self.detector.step(open, row)?;
        Ok(if open < self.emit_from { Vec::new() } else { setups })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use setups_domain::RecommendationDirection::{Long, Short};
    use setups_indicators::Fixed;

    // Mirrored five-pivot sequences separated by two explicit gaps.
    fn minute(i: i64, bear: bool) -> Option<TriangleMinute> {
        let (high, low, close) = match i {
            0 => (72, 68, 70),
            2 | 6 | 10 => (120, 98, 100),
            4 => (102, 80, 100),
            8 => (102, 88, 100),
            12 => (145, 98, 100),
            13 => (145, 98, 140),
            14 => (145, 139, 140),
            15..=17 => (145, 90, 135),
            18.. => return None,
            _ => (102, 98, 100),
        };
        let (high, low, close) = if bear { (200-low, 200-high, 200-close) } else { (high, low, close) };
        let f = |n: i128| Fixed::from_units(n * Fixed::SCALE).unwrap();
        Some(TriangleMinute { open: Some(f(close)), high: f(high), low: f(low), close: f(close), volume: f(1) })
    }

    #[test]
    fn fixed_triangles_independent_warmup_and_resume() {
        let source = Identity { venue: "fixture".into(), instrument: "ABC".into(), source: "closed".into(),
            snapshot: "v1".into(), timeframe: Timeframe::MINUTE, canonical_start: 0 };
        let params = serde_json::json!({"signalMode":"recognition","timeframes":["2m","1m"],
            "atrPeriod":2,"leftBars":1,"rightBars":1,"minHeightAtr":1.0,"minWaveAtr":0.2,
            "breakoutAtr":0.0,"minCompressionPct":20.0});
        let bull: DirectionalTrianglesParams<true> = serde_json::from_value(params.clone()).unwrap();
        let bear: DirectionalTrianglesParams<false> = serde_json::from_value(params.clone()).unwrap();
        let mut changed = params;
        changed["atrPeriod"] = 3.into();
        let changed = serde_json::from_value(changed).unwrap();
        let other = Identity { instrument: "DEF".into(), ..source.clone() };
        for short_first in [false, true] {
            let floor = 51 * 60;
            let mut long = FixedTriangles::new(&source, bull.clone(), floor).unwrap();
            let mut short = FixedTriangles::new(&source, bear.clone(), floor).unwrap();
            let mut reference = [TriangleDetector::new_directional(bull.clone(), 0).unwrap(),
                TriangleDetector::new_directional(bear.clone(), 0).unwrap()];
            let mut history = Vec::new();
            let mut emitted = Vec::new();
            for i in 0..80 {
                let at = i * 60;
                let row = minute(i % 20, (i / 20 % 2 == 1) ^ short_first);
                if matches!(i, 9 | 51 | 52 | 72) {
                    let a = long.checkpoint().unwrap();
                    let b = short.checkpoint().unwrap();
                    assert!(FixedTriangles::restore(&source, &bear, at, &a).is_err());
                    assert!(FixedTriangles::restore(&source, &bull, at, &b).is_err());
                    assert!(FixedTriangles::restore(&other, &bull, at, &a).is_err());
                    assert!(FixedTriangles::<true>::restore(&source, &changed, at, &a).is_err());
                    assert!(FixedTriangles::restore(&source, &bear, at-60, &b).is_err());
                    long = FixedTriangles::restore(&source, &bull, at, &a).unwrap();
                    short = FixedTriangles::restore(&source, &bear, at, &b).unwrap();
                }
                let a = long.step(at, row).unwrap();
                assert_eq!(short.next_open_at(), at);
                let b = short.step(at, row).unwrap();
                for (out, detector) in [a,b].into_iter().zip(&mut reference) {
                    let expected = detector.step(at, row).unwrap();
                    if at < floor {
                        assert!(out.is_empty());
                        history.extend(expected);
                    } else {
                        assert_eq!(out, expected);
                        emitted.extend(out);
                    }
                }
            }
            let order = if short_first { [Short, Long] } else { [Long, Short] };
            for results in [history, emitted] {
                assert_eq!(results.iter().map(|s| s.direction).collect::<Vec<_>>(), order);
            }
        }
    }
}
