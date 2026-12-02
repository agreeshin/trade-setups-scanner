use crate::{Error, Fixed, GapReason, Identity, Quality, RsiInput, RsiParams, RsiWilder};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct DivergenceParams {
    pub length: u32,
    pub left_bars: u32,
    pub right_bars: u32,
    pub max_lag: u32,
    pub max_distance: u32,
    pub min_multiplicity: u32,
}
impl Default for DivergenceParams {
    fn default() -> Self {
        Self {
            length: 14,
            left_bars: 3,
            right_bars: 2,
            max_lag: 1,
            max_distance: 60,
            min_multiplicity: 2,
        }
    }
}
impl DivergenceParams {
    pub fn valid(self) -> bool {
        (1..=10080).contains(&self.length)
            && (1..=256).contains(&self.left_bars)
            && (1..=256).contains(&self.right_bars)
            && self.max_lag <= 8
            && (1..=10080).contains(&self.max_distance)
            && (1..=32).contains(&self.min_multiplicity)
    }
}
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    Bullish,
    Bearish,
}
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DivergenceEnd {
    Midline,
    Broken,
    Gap,
}
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Anchor {
    pub price_at: i64,
    pub rsi_at: i64,
    pub price: Fixed,
    pub rsi: Fixed,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DivergenceZone {
    pub direction: Direction,
    pub start_at: i64,
    pub end_at: Option<i64>,
    pub through_at: i64,
    pub price: Fixed,
    pub rsi: Fixed,
    pub multiplicity: u32,
    pub end_reason: Option<DivergenceEnd>,
    pub anchor: Anchor,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DivergenceFrame {
    pub quality: Quality,
    pub active: Option<DivergenceZone>,
    pub ended: Option<DivergenceZone>,
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
struct Point {
    index: u64,
    at: i64,
    value: Fixed,
}
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct Side {
    prices: VecDeque<Point>,
    osc: VecDeque<Point>,
    pending: VecDeque<Point>,
    pivots: VecDeque<Point>,
    last: Option<(u64, Anchor)>,
    count: u32,
    armed: bool,
}
fn extrema(
    queue: &mut VecDeque<Point>,
    point: Point,
    width: u64,
    high: bool,
    right: u64,
) -> Option<Point> {
    while queue
        .front()
        .is_some_and(|p| point.index - p.index >= width)
    {
        queue.pop_front();
    }
    while queue.back().is_some_and(|p| {
        if high {
            p.value < point.value
        } else {
            p.value > point.value
        }
    }) {
        queue.pop_back();
    }
    queue.push_back(point);
    let p = *queue.front()?;
    (point.index + 1 >= width
        && p.index + right == point.index
        && !queue.get(1).is_some_and(|q| q.value == p.value))
    .then_some(p)
}
fn exit(high: bool, rsi: Fixed, anchor: Fixed) -> Option<DivergenceEnd> {
    let mid = 50 * Fixed::SCALE;
    if if high {
        rsi.units() <= mid
    } else {
        rsi.units() >= mid
    } {
        Some(DivergenceEnd::Midline)
    } else if if high { rsi > anchor } else { rsi < anchor } {
        Some(DivergenceEnd::Broken)
    } else {
        None
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct State {
    index: u64,
    sides: [Side; 2],
    recent: VecDeque<Point>,
    active: Option<DivergenceZone>,
}
#[derive(Debug, Clone)]
pub struct Divergence {
    params: DivergenceParams,
    rsi: RsiWilder,
    state: State,
}
impl Divergence {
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
            state: State::default(),
        })
    }
    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        crate::checkpoint::encode(
            "rsi-divergence",
            (self.params, self.rsi.encode_checkpoint()?, &self.state),
        )
    }
    pub fn from_checkpoint(
        bytes: &[u8],
        identity: &Identity,
        params: DivergenceParams,
    ) -> Result<Self, Error> {
        let (p, rsi, state): (DivergenceParams, Vec<u8>, State) =
            crate::checkpoint::decode(bytes, "rsi-divergence")?;
        if p != params || !p.valid() {
            return Err(Error::IncompatibleCheckpoint);
        }
        let rsi = RsiWilder::from_checkpoint(&rsi, identity, RsiParams { length: p.length })?;
        if state.index > rsi.cursor().inputs
            || state.recent.len() > 1 + (p.right_bars + 2 * p.max_lag) as usize
            || state.sides.iter().any(|s| {
                s.prices.len() > (p.left_bars + p.right_bars + 1) as usize
                    || s.osc.len() > (p.left_bars + p.right_bars + 1) as usize
                    || s.pending.len() > 1 + p.max_lag as usize
                    || s.pivots.len() > 1 + 2 * p.max_lag as usize
            })
        {
            return Err(Error::InvalidCheckpoint);
        }
        Ok(Self {
            params: p,
            rsi,
            state,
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
        let r = self.rsi.step(match input {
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
        let state = &mut self.state;
        let (Some((h, l, _)), Some(value)) = (input, r.value) else {
            let ended = state.active.take().map(|mut z| {
                z.end_at = Some(open_at);
                z.through_at = open_at;
                z.end_reason = Some(DivergenceEnd::Gap);
                z
            });
            *state = State::default();
            return Ok(DivergenceFrame {
                quality: r.quality,
                active: None,
                ended,
            });
        };
        let p = self.params;
        let i = state.index;
        state.index += 1;
        let right = u64::from(p.right_bars);
        let lag = u64::from(p.max_lag);
        let width = 1 + u64::from(p.left_bars) + right;
        let osc = Point {
            index: i,
            at: open_at,
            value,
        };
        state.recent.push_back(osc);
        while state
            .recent
            .front()
            .is_some_and(|q| i - q.index > right + 2 * lag)
        {
            state.recent.pop_front();
        }
        let mut ended = None;
        if let Some(z) = &mut state.active {
            z.through_at = close_at;
            if let Some(reason) = exit(z.direction == Direction::Bearish, value, z.rsi) {
                z.end_at = Some(close_at);
                z.end_reason = Some(reason);
                ended = state.active.take();
            }
        }
        for (n, s) in state.sides.iter_mut().enumerate() {
            let high = n == 1;
            let price = if high { h } else { l };
            if let Some(q) = extrema(&mut s.osc, osc, width, high, right) {
                s.pivots.push_back(q)
            }
            if let Some(q) = extrema(
                &mut s.prices,
                Point {
                    index: i,
                    at: open_at,
                    value: price,
                },
                width,
                high,
                right,
            ) {
                s.pending.push_back(q)
            }
            while s
                .pivots
                .front()
                .is_some_and(|q| i - q.index > right + 2 * lag)
            {
                s.pivots.pop_front();
            }
            let mut paired = false;
            if s.pending
                .front()
                .is_some_and(|q| q.index + right + lag == i)
            {
                let q = s.pending.pop_front().unwrap();
                if let Some((j, _)) = s
                    .pivots
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| r.index.abs_diff(q.index) <= lag)
                    .min_by_key(|(_, r)| (r.index.abs_diff(q.index), r.index))
                {
                    let r = s.pivots[j];
                    s.pivots.drain(..=j);
                    let a = Anchor {
                        price_at: q.at,
                        rsi_at: r.at,
                        price: q.value,
                        rsi: r.value,
                    };
                    let chain = s.last.is_some_and(|(k, prev)| {
                        q.index - k <= u64::from(p.max_distance)
                            && if high {
                                a.price > prev.price && a.rsi < prev.rsi
                            } else {
                                a.price < prev.price && a.rsi > prev.rsi
                            }
                    });
                    s.count = if chain { s.count.saturating_add(1) } else { 1 };
                    s.last = Some((q.index, a));
                    paired = true;
                    s.armed = !state
                        .recent
                        .iter()
                        .any(|x| x.index >= r.index && exit(high, x.value, a.rsi).is_some());
                }
            }
            let Some((k, a)) = s.last else { continue };
            if exit(high, value, a.rsi).is_some() {
                s.armed = false;
            }
            let start = if p.min_multiplicity == 1 {
                i - k <= u64::from(p.max_distance)
                    && if high {
                        price > a.price && value < a.rsi
                    } else {
                        price < a.price && value > a.rsi
                    }
            } else {
                paired && s.count >= p.min_multiplicity
            };
            if start && s.armed && state.active.is_none() && ended.is_none() {
                state.active = Some(DivergenceZone {
                    direction: if high {
                        Direction::Bearish
                    } else {
                        Direction::Bullish
                    },
                    start_at: close_at,
                    end_at: None,
                    through_at: close_at,
                    price: a.price,
                    rsi: a.rsi,
                    multiplicity: if p.min_multiplicity == 1 { 1 } else { s.count },
                    end_reason: None,
                    anchor: a,
                });
                s.armed = false;
            }
            if ended
                .as_ref()
                .is_some_and(|z| (z.direction == Direction::Bearish) == high)
            {
                s.last = None;
                s.count = 0;
                s.armed = false;
            }
        }
        let quality = if state.index < width + lag {
            Quality::Warmup {
                observed: state.index as u32,
                required: (width + lag) as u32,
            }
        } else {
            Quality::Ready
        };
        Ok(DivergenceFrame {
            quality,
            active: state.active.clone(),
            ended,
        })
    }
}
