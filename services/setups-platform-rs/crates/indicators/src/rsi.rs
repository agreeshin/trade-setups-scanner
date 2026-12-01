use crate::{Cursor, Error, Fixed, GapReason, Identity, MAX_WINDOW, Quality, fixed::divide_even};
use serde::{Deserialize, Serialize};

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RsiParams {
    pub length: u32,
}

impl Default for RsiParams {
    fn default() -> Self {
        Self { length: 14 }
    }
}

impl RsiParams {
    pub(crate) fn validate(self) -> Result<(), Error> {
        if !(1..=MAX_WINDOW).contains(&self.length) {
            return Err(Error::InvalidParams);
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum RsiInput {
    Close {
        open_at: i64,
        close_at: i64,
        close: Fixed,
    },
    /// One explicit unavailable timeframe bucket. An omitted bucket is an
    /// input-order error, not permission to silently carry or restart RSI.
    Gap {
        open_at: i64,
        close_at: i64,
        reason: GapReason,
    },
}

impl RsiInput {
    fn interval(self) -> (i64, i64) {
        match self {
            Self::Close {
                open_at, close_at, ..
            }
            | Self::Gap {
                open_at, close_at, ..
            } => (open_at, close_at),
        }
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct RsiFrame {
    pub anchor_at: i64,
    pub available_at: i64,
    pub value: Option<Fixed>,
    pub quality: Quality,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Averages {
    pub previous_close: Option<Fixed>,
    pub seed_count: u32,
    pub gain_sum: i128,
    pub loss_sum: i128,
    pub smoothed: Option<(i128, i128)>,
}

/// Wilder v1: seed gains/losses over exactly `length` changes, round each
/// average division to 1e-8 half-even, then recurse with the same policy.
/// The final value is round-half-even(100*SCALE*gain/(gain+loss)); no rounded
/// intermediate RS or float is introduced. The first value needs length+1
/// closes from canonical_start (or the first close after an explicit reset).
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RsiWilder {
    pub(crate) identity: Identity,
    pub(crate) params: RsiParams,
    pub(crate) cursor: Cursor,
    pub(crate) quality: Quality,
    pub(crate) averages: Averages,
}

impl RsiWilder {
    pub fn new(identity: Identity, params: RsiParams) -> Result<Self, Error> {
        identity.validate()?;
        params.validate()?;
        let identity = identity.bound_allocations();
        Ok(Self {
            cursor: Cursor::new(&identity),
            identity,
            params,
            quality: Quality::Warmup {
                observed: 0,
                required: params.length + 1,
            },
            averages: Averages::default(),
        })
    }

    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    pub fn cursor(&self) -> Cursor {
        self.cursor
    }

    pub fn quality(&self) -> Quality {
        self.quality
    }

    /// Fixed O(1) retained state. Calculation is staged in local scalar state;
    /// any validation/checked-i128 error leaves the entire run unchanged.
    pub fn step(&mut self, input: RsiInput) -> Result<RsiFrame, Error> {
        let (open_at, close_at) = input.interval();
        let cursor = self
            .cursor
            .advance(open_at, close_at, self.identity.timeframe)?;
        let mut next = self.averages;
        let (value, quality) = match input {
            RsiInput::Gap { reason, .. } => {
                next = Averages::default();
                (None, Quality::Unavailable(reason))
            }
            RsiInput::Close { close, .. } => {
                if close == Fixed::ZERO {
                    return Err(Error::InvalidPrice);
                }
                if let Some(previous) = next.previous_close {
                    let (gain, loss) = if close >= previous {
                        (close.units() - previous.units(), 0)
                    } else {
                        (0, previous.units() - close.units())
                    };
                    let length = i128::from(self.params.length);
                    if let Some((average_gain, average_loss)) = next.smoothed {
                        next.smoothed = Some((
                            smooth(average_gain, gain, length)?,
                            smooth(average_loss, loss, length)?,
                        ));
                    } else {
                        next.seed_count += 1;
                        next.gain_sum = next
                            .gain_sum
                            .checked_add(gain)
                            .ok_or(Error::ArithmeticOverflow)?;
                        next.loss_sum = next
                            .loss_sum
                            .checked_add(loss)
                            .ok_or(Error::ArithmeticOverflow)?;
                        if next.seed_count == self.params.length {
                            next.smoothed = Some((
                                divide_even(next.gain_sum, length)?,
                                divide_even(next.loss_sum, length)?,
                            ));
                            next.gain_sum = 0;
                            next.loss_sum = 0;
                        }
                    }
                }
                next.previous_close = Some(close);
                match next.smoothed {
                    Some((gain, loss)) => (Some(rsi_value(gain, loss)?), Quality::Ready),
                    None => (
                        None,
                        Quality::Warmup {
                            observed: next.seed_count + 1,
                            required: self.params.length + 1,
                        },
                    ),
                }
            }
        };
        self.cursor = cursor;
        self.averages = next;
        self.quality = quality;
        Ok(RsiFrame {
            anchor_at: open_at,
            available_at: close_at,
            value,
            quality,
        })
    }
}

fn smooth(average: i128, change: i128, length: i128) -> Result<i128, Error> {
    let numerator = average
        .checked_mul(length - 1)
        .and_then(|n| n.checked_add(change))
        .ok_or(Error::ArithmeticOverflow)?;
    divide_even(numerator, length)
}

pub(crate) fn rsi_value(gain: i128, loss: i128) -> Result<Fixed, Error> {
    let units = if gain == 0 && loss == 0 {
        50 * Fixed::SCALE
    } else if loss == 0 {
        100 * Fixed::SCALE
    } else if gain == 0 {
        0
    } else {
        let numerator = gain
            .checked_mul(100 * Fixed::SCALE)
            .ok_or(Error::ArithmeticOverflow)?;
        let denominator = gain.checked_add(loss).ok_or(Error::ArithmeticOverflow)?;
        divide_even(numerator, denominator)?
    };
    Fixed::from_units(units)
}
