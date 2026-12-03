use crate::{
    Anchor, Direction, DivergenceEnd, DivergenceFrame, DivergenceParams, DivergenceZone, Error,
    Fixed, GapReason, Identity, Quality, RsiInput, RsiParams, RsiWilder,
};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Sample {
    at: i64,
    high: Fixed,
    low: Fixed,
    rsi: Fixed,
}

impl Sample {
    fn price(self, high: bool) -> Fixed {
        if high { self.high } else { self.low }
    }
}

// Measure both sides with the same integer inequalities. The exported anchor
// always contains the original RSI, not the reflected internal coordinate.
fn strength(high: bool, value: Fixed) -> i128 {
    if high {
        value.units()
    } else {
        100 * Fixed::SCALE - value.units()
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Side {
    opposite: Option<u64>,
    last: Option<(u64, Anchor)>,
    count: u32,
    armed: bool,
    pulled_back: bool,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Waves {
    next: u64,
    samples: VecDeque<Sample>,
    sides: [Side; 2],
    active: Option<DivergenceZone>,
}

#[derive(Clone)]
pub struct WaveDivergence {
    params: DivergenceParams,
    rsi: RsiWilder,
    waves: Waves,
}

impl WaveDivergence {
    pub fn cursor(&self) -> crate::Cursor { self.rsi.cursor() }

    pub fn quality(&self) -> Quality {
        if self.rsi.quality() != Quality::Ready { return self.rsi.quality(); }
        let required = self.params.left_bars + self.params.right_bars + self.params.max_lag;
        if self.waves.samples.len() <= required as usize {
            Quality::Warmup { observed: self.waves.samples.len().saturating_sub(1) as u32, required }
        } else { Quality::Ready }
    }

    pub fn active_zone(&self) -> Option<&DivergenceZone> { self.waves.active.as_ref() }

    pub(crate) fn retained_capacity_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.waves.samples.capacity() * std::mem::size_of::<Sample>() + 512
    }

    /// Conservative retained allocation bound, including deque growth and the
    /// four bounded source identity strings; no input history is retained.
    pub(crate) fn capacity_budget_bytes(params: DivergenceParams) -> usize {
        let cap = (params.max_distance.max(params.left_bars) + params.right_bars + params.max_lag + 1) as usize;
        std::mem::size_of::<Self>() + 2 * cap * std::mem::size_of::<Sample>() + 512
    }

    pub fn new(identity: Identity, params: DivergenceParams) -> Result<Self, Error> {
        if !params.valid() {
            return Err(Error::InvalidParams);
        }
        Ok(Self {
            params,
            rsi: RsiWilder::new(
                identity,
                RsiParams {
                    length: params.length,
                },
            )?,
            waves: Waves::default(),
        })
    }

    pub fn step(
        &mut self,
        open_at: i64,
        close_at: i64,
        input: Option<(Fixed, Fixed, Fixed)>,
    ) -> Result<DivergenceFrame, Error> {
        if input.is_some_and(|(h, l, c)| l == Fixed::ZERO || c < l || c > h) {
            return Err(Error::InvalidPrice);
        }
        let frame = self.rsi.step(match input {
            Some((_, _, close)) => RsiInput::Close {
                open_at,
                close_at,
                close,
            },
            None => RsiInput::Gap {
                open_at,
                close_at,
                reason: GapReason::Missing,
            },
        })?;
        let state = &mut self.waves;
        let (Some((high, low, _)), Some(rsi)) = (input, frame.value) else {
            let ended = state.active.take().map(|mut z| {
                z.end_at = Some(open_at);
                z.through_at = open_at;
                z.end_reason = Some(DivergenceEnd::Gap);
                z
            });
            *state = Waves::default();
            return Ok(DivergenceFrame {
                quality: frame.quality,
                active: None,
                ended,
            });
        };
        let p = self.params;
        let delay = (p.right_bars + p.max_lag) as usize;
        let cap = p.max_distance.max(p.left_bars) as usize + delay + 1;
        let index = state.next;
        state.next += 1;
        if state.samples.len() == cap {
            state.samples.pop_front();
        }
        let bar = Sample {
            at: open_at,
            high,
            low,
            rsi,
        };
        state.samples.push_back(bar);
        let bars = &state.samples;
        let base = state.next - bars.len() as u64;
        let mut ended = None;
        if let Some(zone) = &mut state.active {
            let high = zone.direction == Direction::Bearish;
            zone.through_at = close_at;
            let reason = if strength(high, rsi) <= 50 * Fixed::SCALE {
                Some(DivergenceEnd::Midline)
            } else if strength(high, rsi) > strength(high, zone.rsi) {
                Some(DivergenceEnd::Broken)
            } else {
                None
            };
            if let Some(reason) = reason {
                zone.end_at = Some(close_at);
                zone.end_reason = Some(reason);
                ended = state.active.take();
                let side = &mut state.sides[usize::from(high)];
                side.count = 0;
                side.armed = false;
                side.last = None;
            }
        }
        let required = p.left_bars as usize + delay;
        if bars.len() <= required {
            return Ok(DivergenceFrame {
                quality: Quality::Warmup {
                    observed: bars.len() as u32 - 1,
                    required: required as u32,
                },
                active: None,
                ended,
            });
        }
        let k = bars.len() - 1 - delay;
        let peak = bars[k];
        let absolute = base + k as u64;
        let extreme = |high: bool| {
            (k - p.left_bars as usize..=k + p.right_bars as usize).all(|j| {
                j == k
                    || if high {
                        bars[j].high < peak.high
                    } else {
                        bars[j].low > peak.low
                    }
            })
        };
        let pivots = [extreme(false), extreme(true)];
        for side in 0..2 {
            let high = side == 1;
            let st = &mut state.sides[side];
            let now = strength(high, rsi);
            let stronger_price = |a: Fixed, b: Fixed| if high { a > b } else { a < b };
            let mut confirmed = false;
            if pivots[side]
                && let Some(origin) = st.opposite
            {
                let begin = (origin.max(absolute.saturating_sub(u64::from(p.max_distance))) - base)
                    as usize;
                let stop = k + p.max_lag as usize;
                let best = (begin + 1..=stop).fold(begin, |a, b| {
                    if strength(high, bars[b].rsi) > strength(high, bars[a].rsi) {
                        b
                    } else {
                        a
                    }
                });
                let osc = strength(high, bars[best].rsi);
                let anchor = Anchor {
                    price_at: peak.at,
                    price: peak.price(high),
                    rsi_at: bars[best].at,
                    rsi: bars[best].rsi,
                };
                let continues = st.last.is_some_and(|(i, prev)| {
                    st.count > 0
                        && origin > i
                        && absolute - i <= u64::from(p.max_distance)
                        && anchor.rsi_at > prev.rsi_at
                        && stronger_price(anchor.price, prev.price)
                        && osc > 50 * Fixed::SCALE
                        && strength(high, prev.rsi) - osc >= 5 * Fixed::SCALE
                        && ((i - base) as usize + 1..k)
                            .any(|j| strength(high, bars[j].rsi) <= osc - 5 * Fixed::SCALE)
                });
                st.count = if continues {
                    st.count.saturating_add(1)
                } else {
                    u32::from(osc >= 70 * Fixed::SCALE)
                };
                st.last = Some((absolute, anchor));
                st.armed = st.count > 0
                    && (best..bars.len()).all(|j| {
                        let v = strength(high, bars[j].rsi);
                        v > 50 * Fixed::SCALE && v <= osc
                    });
                st.pulled_back = (best + 1..bars.len() - 1)
                    .any(|j| strength(high, bars[j].rsi) <= osc - 5 * Fixed::SCALE);
                confirmed = true;
            }
            if pivots[1 - side] {
                st.opposite = Some(absolute);
            }
            let Some((i, anchor)) = st.last else { continue };
            let ref_rsi = strength(high, anchor.rsi);
            if now <= 50 * Fixed::SCALE || now > ref_rsi {
                st.armed = false;
            }
            let start = if p.min_multiplicity == 1 {
                ref_rsi >= 70 * Fixed::SCALE
                    && index > i
                    && index - i <= u64::from(p.max_distance)
                    && st.pulled_back
                    && stronger_price(bar.price(high), anchor.price)
                    && ref_rsi - now >= 5 * Fixed::SCALE
            } else {
                confirmed && st.count >= p.min_multiplicity
            };
            if st.armed && start && ended.is_none() && state.active.is_none() {
                state.active = Some(DivergenceZone {
                    direction: if high {
                        Direction::Bearish
                    } else {
                        Direction::Bullish
                    },
                    start_at: close_at,
                    end_at: None,
                    through_at: close_at,
                    price: anchor.price,
                    rsi: anchor.rsi,
                    multiplicity: if p.min_multiplicity == 1 { 1 } else { st.count },
                    end_reason: None,
                    anchor,
                });
                st.armed = false;
            }
            st.pulled_back |= ref_rsi - now >= 5 * Fixed::SCALE;
        }
        Ok(DivergenceFrame {
            quality: Quality::Ready,
            active: state.active.clone(),
            ended,
        })
    }

    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        crate::checkpoint::encode(
            "rsi-divergence/waves-v2",
            (self.params, self.rsi.encode_checkpoint()?, &self.waves),
        )
    }
    pub fn from_checkpoint(
        bytes: &[u8],
        identity: &Identity,
        params: DivergenceParams,
    ) -> Result<Self, Error> {
        let (p, r, waves): (DivergenceParams, Vec<u8>, Waves) =
            crate::checkpoint::decode(bytes, "rsi-divergence/waves-v2")?;
        if !p.valid() || p != params {
            return Err(Error::IncompatibleCheckpoint);
        }
        let rsi = RsiWilder::from_checkpoint(&r, identity, RsiParams { length: p.length })?;
        let cap = u64::from(p.max_distance.max(p.left_bars) + p.right_bars + p.max_lag + 1);
        if waves.next > rsi.cursor().inputs
            || waves.samples.len() as u64 != waves.next.min(cap)
            || waves.sides.iter().any(|s| {
                s.opposite.is_some_and(|i| i >= waves.next)
                    || s.last.is_some_and(|(i, _)| i >= waves.next)
            })
            || waves.samples.iter().any(|b| {
                b.rsi.units() > 100 * Fixed::SCALE || b.low == Fixed::ZERO || b.low > b.high
            })
        {
            return Err(Error::InvalidCheckpoint);
        }
        Ok(Self {
            params: p,
            rsi,
            waves,
        })
    }
}
