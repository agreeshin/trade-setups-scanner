//! Causal, in-memory indicator prototype over contiguous closed UTC minutes.
//! Prices are positive integer ticks in one caller-defined tick size.

mod cache;
pub use cache::SnapshotCache;

use std::collections::VecDeque;
use std::fmt;

/// A closed minute, timestamped by its close in Unix seconds.
#[derive(Copy, Debug, Clone, Eq, PartialEq)]
pub struct Bar {
    pub at: i64,
    pub high: u64,
    pub close: u64,
}

/// A strict high whose right-hand confirmation window has fully closed.
#[derive(Copy, Debug, Clone, Eq, PartialEq)]
pub struct Pivot {
    pub anchor_at: i64,
    pub available_at: i64,
    pub price: u64,
}

/// An owned snapshot; later steps never revise an earlier frame.
#[derive(Copy, Debug, Clone, Eq, PartialEq)]
pub struct Frame {
    pub at: i64,
    /// Whether a full left + anchor + right window has been observed.
    pub ready: bool,
    /// An event on this minute only, not a carried-forward observation.
    pub confirmed: Option<Pivot>,
    /// Latest confirmed pivot, unless superseded or broken by a higher close.
    pub active: Option<Pivot>,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq)]
pub enum Error {
    InvalidRange,
    SnapshotTooLarge,
    InvalidTimestamp { at: i64 },
    InvalidPrice { high: u64, close: u64 },
    NonContiguous { expected: i64, actual: i64 },
    TimestampOverflow,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRange => write!(
                f,
                "invalid range or pivot window (each side must be 1..=1024)"
            ),
            Self::SnapshotTooLarge => write!(f, "snapshot exceeds the cache limit"),
            Self::InvalidTimestamp { at } => {
                write!(f, "bar close {at} is not a UTC minute boundary")
            }
            Self::InvalidPrice { high, close } => {
                write!(
                    f,
                    "invalid tick prices: require 0 < close <= high, got {close} and {high}"
                )
            }
            Self::NonContiguous { expected, actual } => {
                write!(
                    f,
                    "non-contiguous minute close: expected {expected}, got {actual}"
                )
            }
            Self::TimestampOverflow => write!(f, "next minute close exceeds the timestamp range"),
        }
    }
}

impl std::error::Error for Error {}

/// One instrument and parameter set, advanced exactly once per closed minute.
///
/// The owned ring retains at most `left + right + 1` bars (at most 2,049).
/// Each step scans that bounded window. Dropping the run releases its state;
/// cloning it makes an independent in-memory checkpoint, including warmup.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Run {
    pivots: PivotHigh,
    level: ActiveLevel,
}

impl Run {
    pub fn new(left: usize, right: usize) -> Result<Self, Error> {
        if !(1..=1024).contains(&left) || !(1..=1024).contains(&right) {
            return Err(Error::InvalidRange);
        }
        Ok(Self {
            pivots: PivotHigh {
                left,
                right,
                bars: VecDeque::with_capacity(left + right + 1),
            },
            level: ActiveLevel { current: None },
        })
    }

    /// Rejects malformed, duplicate, reversed or missing minutes without
    /// changing either node. A caller may retry with the correct next bar.
    pub fn step(&mut self, bar: Bar) -> Result<Frame, Error> {
        self.pivots.validate_next(bar)?;
        let output = self.pivots.step(bar);
        let active = self.level.step(bar.close, output.confirmed);
        Ok(Frame {
            at: bar.at,
            ready: output.ready,
            confirmed: output.confirmed,
            active,
        })
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct PivotHigh {
    left: usize,
    right: usize,
    bars: VecDeque<Bar>,
}

#[derive(Copy, Debug, Clone, Eq, PartialEq)]
struct PivotOutput {
    ready: bool,
    confirmed: Option<Pivot>,
}

impl PivotHigh {
    fn validate_next(&self, bar: Bar) -> Result<(), Error> {
        if bar.at % 60 != 0 {
            return Err(Error::InvalidTimestamp { at: bar.at });
        }
        if bar.close == 0 || bar.close > bar.high {
            return Err(Error::InvalidPrice {
                high: bar.high,
                close: bar.close,
            });
        }
        if let Some(previous) = self.bars.back() {
            let expected = previous
                .at
                .checked_add(60)
                .ok_or(Error::TimestampOverflow)?;
            if bar.at != expected {
                return Err(Error::NonContiguous {
                    expected,
                    actual: bar.at,
                });
            }
        }
        Ok(())
    }

    /// Called only after validation; the candidate is exactly `right` bars old.
    fn step(&mut self, bar: Bar) -> PivotOutput {
        let window_len = self.left + self.right + 1;
        if self.bars.len() == window_len {
            self.bars.pop_front();
        }
        self.bars.push_back(bar);
        if self.bars.len() < window_len {
            return PivotOutput {
                ready: false,
                confirmed: None,
            };
        }

        let candidate = self.bars[self.left];
        let strict_high = self
            .bars
            .iter()
            .enumerate()
            .all(|(index, other)| index == self.left || candidate.high > other.high);
        PivotOutput {
            ready: true,
            confirmed: strict_high.then_some(Pivot {
                anchor_at: candidate.at,
                available_at: bar.at,
                price: candidate.high,
            }),
        }
    }
}

/// Stateful consumer of confirmed pivot events, not of unconfirmed candidates.
#[derive(Debug, Clone, Eq, PartialEq)]
struct ActiveLevel {
    current: Option<Pivot>,
}

impl ActiveLevel {
    fn step(&mut self, close: u64, confirmed: Option<Pivot>) -> Option<Pivot> {
        if let Some(pivot) = confirmed {
            self.current = Some(pivot);
        }
        if let Some(pivot) = self.current {
            if close > pivot.price {
                self.current = None;
            }
        }
        self.current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(index: i64, high: u64) -> Bar {
        Bar {
            at: index * 60,
            high,
            close: high,
        }
    }

    #[test]
    fn window_limits_are_checked_before_allocation() {
        for (left, right) in [(0, 1), (1, 0), (1025, 1), (1, 1025), (usize::MAX, 1)] {
            assert_eq!(Run::new(left, right), Err(Error::InvalidRange));
        }
        assert!(Run::new(1, 1).is_ok());
        assert!(Run::new(1024, 1024).is_ok());
    }

    #[test]
    fn asymmetric_window_confirms_only_on_last_right_close() {
        let mut run = Run::new(1, 2).unwrap();
        for (index, high) in [2, 9, 5].into_iter().enumerate() {
            let frame = run.step(bar(index as i64, high)).unwrap();
            assert!(!frame.ready);
            assert_eq!(frame.confirmed, None);
            assert_eq!(frame.active, None);
        }
        let pivot = Pivot {
            anchor_at: 60,
            available_at: 180,
            price: 9,
        };
        assert_eq!(
            run.step(bar(3, 3)).unwrap(),
            Frame {
                at: 180,
                ready: true,
                confirmed: Some(pivot),
                active: Some(pivot),
            }
        );
        let next = run.step(bar(4, 2)).unwrap();
        assert!(next.ready);
        assert_eq!(next.confirmed, None);
        assert_eq!(next.active, Some(pivot));
    }

    #[test]
    fn equality_on_either_side_disqualifies_a_pivot() {
        for highs in [[1, 9, 9, 2, 1], [1, 2, 9, 9, 1]] {
            let mut run = Run::new(2, 2).unwrap();
            for (index, high) in highs.into_iter().enumerate() {
                let frame = run.step(bar(index as i64, high)).unwrap();
                assert_eq!(frame.confirmed, None);
                assert_eq!(frame.active, None);
            }
        }
    }

    #[test]
    fn latest_pivot_supersedes_even_a_higher_old_level() {
        let mut run = Run::new(1, 1).unwrap();
        let frames: Vec<_> = [1, 10, 2, 7, 3, 8, 1]
            .into_iter()
            .enumerate()
            .map(|(index, high)| run.step(bar(index as i64, high)).unwrap())
            .collect();
        assert_eq!(frames[2].active.unwrap().price, 10);
        assert_eq!(frames[4].confirmed.unwrap().price, 7);
        assert_eq!(frames[4].active, frames[4].confirmed);
        assert_eq!(frames[5].confirmed, None);
        assert_eq!(frames[5].active, None);
        assert_eq!(frames[6].active.unwrap().price, 8);
        // Owned earlier frames still carry their original level.
        assert_eq!(frames[2].active.unwrap().price, 10);
    }

    #[test]
    fn only_a_strictly_higher_close_breaks_the_level() {
        let mut run = Run::new(1, 1).unwrap();
        for (index, high) in [2, 10, 3].into_iter().enumerate() {
            run.step(bar(index as i64, high)).unwrap();
        }
        for (index, close) in [(3, 9), (4, 10)] {
            let frame = run
                .step(Bar {
                    at: index * 60,
                    high: 11,
                    close,
                })
                .unwrap();
            assert_eq!(frame.confirmed, None);
            assert_eq!(frame.active.unwrap().price, 10);
        }
        let broken = run
            .step(Bar {
                at: 300,
                high: 12,
                close: 11,
            })
            .unwrap();
        assert_eq!(broken.confirmed, None);
        assert_eq!(broken.active, None);
    }

    #[test]
    fn invalid_input_leaves_both_nodes_unchanged() {
        let mut run = Run::new(1, 1).unwrap();
        for (index, high) in [1, 5, 2].into_iter().enumerate() {
            run.step(bar(index as i64, high)).unwrap();
        }
        let checkpoint = run.clone();
        for invalid in [
            Bar {
                at: 181,
                high: 3,
                close: 2,
            },
            Bar {
                at: 180,
                high: 0,
                close: 0,
            },
            Bar {
                at: 180,
                high: 3,
                close: 0,
            },
            Bar {
                at: 180,
                high: 2,
                close: 3,
            },
            bar(2, 3),
            bar(1, 3),
            bar(4, 3),
        ] {
            assert!(run.step(invalid).is_err());
            assert_eq!(run, checkpoint);
        }
        let mut resumed = checkpoint;
        assert_eq!(run.step(bar(3, 3)), resumed.step(bar(3, 3)));
        assert_eq!(run, resumed);
    }

    #[test]
    fn clones_resume_warmup_and_wrapped_ring_identically() {
        let mut run = Run::new(2, 3).unwrap();
        run.step(bar(-1, 2)).unwrap();
        let mut resumed = run.clone();
        for index in 0..100 {
            let next = bar(index, (index % 7 + 1) as u64);
            assert_eq!(run.step(next), resumed.step(next));
            assert_eq!(run, resumed);
            assert!(run.pivots.bars.len() <= 6);
        }
        let checkpoint = run.clone();
        resumed.step(bar(100, 4)).unwrap();
        assert_eq!(run, checkpoint);
        assert_ne!(run, resumed);
    }

    #[test]
    fn largest_ring_remains_bounded_after_repeated_steps() {
        let mut run = Run::new(1024, 1024).unwrap();
        for index in 0..5000 {
            let frame = run.step(bar(index, u64::MAX)).unwrap();
            assert_eq!(frame.ready, index >= 2048);
            assert_eq!(frame.confirmed, None);
            assert_eq!(frame.active, None);
            assert!(run.pivots.bars.len() <= 2049);
        }
        assert_eq!(run.pivots.bars.len(), 2049);
    }

    #[test]
    fn timestamp_overflow_is_an_error_without_mutation() {
        let mut run = Run::new(1, 1).unwrap();
        let last_minute = i64::MAX - i64::MAX % 60;
        run.step(Bar {
            at: last_minute,
            high: 1,
            close: 1,
        })
        .unwrap();
        let checkpoint = run.clone();
        assert_eq!(run.step(bar(0, 1)), Err(Error::TimestampOverflow));
        assert_eq!(run, checkpoint);
    }
}
