use crate::{Bar, Error, Frame, Run};
use std::ops::Range;

/// One consumer-owned snapshot, one instrument/tick size and one parameter set.
/// A cache never accepts bars from a replacement snapshot.
pub struct SnapshotCache<'a> {
    bars: &'a [Bar],
    frontier: Run,
    frames: Vec<Frame>,
}

impl<'a> SnapshotCache<'a> {
    pub fn new(bars: &'a [Bar], left: usize, right: usize) -> Result<Self, Error> {
        // Bound retained fixed-size frames. The snapshot itself is borrowed.
        if bars.len() > 65_536 {
            return Err(Error::SnapshotTooLarge);
        }
        Ok(Self {
            bars,
            frontier: Run::new(left, right)?,
            frames: Vec::new(),
        })
    }

    pub fn computed(&self) -> usize {
        self.frames.len()
    }

    /// Zero-based, half-open positions from the snapshot's causal origin.
    /// Successful prefix steps are retained even if a later bar is invalid.
    pub fn range(&mut self, range: Range<usize>) -> Result<&[Frame], Error> {
        if range.start > range.end || range.end > self.bars.len() {
            return Err(Error::InvalidRange);
        }
        if range.is_empty() {
            return Ok(&[]);
        }
        while self.computed() < range.end {
            let frame = self.frontier.step(self.bars[self.computed()])?;
            self.frames.push(frame);
        }
        Ok(&self.frames[range])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bad_tail_never_becomes_coverage() {
        let bars = [
            Bar {
                at: 60,
                high: 8,
                close: 7,
            },
            Bar {
                at: 120,
                high: 9,
                close: 8,
            },
            Bar {
                at: 240,
                high: 5,
                close: 4,
            },
        ];
        let mut cache = SnapshotCache::new(&bars, 1, 1).unwrap();
        assert!(cache.range(3..3).unwrap().is_empty());
        assert_eq!(cache.computed(), 0);
        assert!(cache.range(1..3).is_err());
        assert_eq!(cache.computed(), 2);
        assert_eq!(cache.range(0..2).unwrap()[1].at, 120);
        assert!(cache.range(2..3).is_err());
        assert_eq!(cache.computed(), 2);
    }

    #[test]
    fn cache_rejects_excessive_snapshots() {
        let bars = vec![
            Bar {
                at: 0,
                high: 1,
                close: 1
            };
            65_537
        ];
        assert!(matches!(
            SnapshotCache::new(&bars, 1, 1),
            Err(Error::SnapshotTooLarge)
        ));
    }
}
