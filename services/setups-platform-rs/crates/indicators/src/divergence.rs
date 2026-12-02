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

impl Point {
    fn validate(&self, current_index: u64) -> Result<(), Error> {
        if self.index > current_index || self.at % 60 != 0 {
            return Err(Error::InvalidCheckpoint);
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default)]
struct PairSide {
    prices: VecDeque<Point>,
    osc: VecDeque<Point>,
    pending: VecDeque<Point>,
    pivots: VecDeque<Point>,
}

impl PairSide {
    fn validate(&self, params: &DivergenceParams, current_index: u64) -> Result<(), Error> {
        if self.prices.len() > (params.left_bars + params.right_bars + 1) as usize
            || self.osc.len() > (params.left_bars + params.right_bars + 1) as usize
            || self.pending.len() > 1 + params.max_lag as usize
            || self.pivots.len() > 1 + 2 * params.max_lag as usize
        {
            return Err(Error::InvalidCheckpoint);
        }
        for point in self
            .prices
            .iter()
            .chain(&self.osc)
            .chain(&self.pending)
            .chain(&self.pivots)
        {
            point.validate(current_index)?;
        }
        for queue in [&self.pending, &self.pivots, &self.prices, &self.osc] {
            if queue
                .iter()
                .zip(queue.iter().skip(1))
                .any(|(a, b)| a.index >= b.index)
            {
                return Err(Error::InvalidCheckpoint);
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
struct PairState {
    index: u64,
    recent: VecDeque<Point>,
    sides: [PairSide; 2],
}

impl Default for PairState {
    fn default() -> Self {
        Self {
            index: 0,
            recent: VecDeque::new(),
            sides: [PairSide::default(), PairSide::default()],
        }
    }
}

impl PairState {
    fn validate(&self, params: &DivergenceParams, _identity: &Identity) -> Result<(), Error> {
        if self.index == u64::MAX {
            return Err(Error::InvalidCheckpoint);
        }
        let recent_limit = (params.right_bars + 1 + 2 * params.max_lag).max(1) as usize;
        if self.recent.len() > recent_limit {
            return Err(Error::InvalidCheckpoint);
        }
        for point in &self.recent {
            point.validate(self.index)?;
        }
        self.sides
            .iter()
            .try_for_each(|side| side.validate(params, self.index))?;
        let due_limit = u64::from(params.right_bars) + u64::from(params.max_lag);
        self.sides
            .iter()
            .flat_map(|side| side.pivots.iter())
            .try_for_each(|pivot| {
                self.recent
                    .iter()
                    .find(|point| point.index == pivot.index)
                    .map(|_| ())
                    .ok_or(Error::InvalidCheckpoint)
            })?;
        self.sides.iter().try_for_each(|side| {
            side.pending.iter().try_for_each(|pending| {
                if pending.index <= u64::MAX - due_limit {
                    Ok(())
                } else {
                    Err(Error::InvalidCheckpoint)
                }
            })
        })?;
        Ok(())
    }

    fn advance(
        &mut self,
        open_at: i64,
        high: Fixed,
        low: Fixed,
        rsi: Fixed,
        params: DivergenceParams,
    ) -> PairData {
        let index = self.index;
        let right = u64::from(params.right_bars);
        let lag = u64::from(params.max_lag);
        let width = 1 + u64::from(params.left_bars) + right;
        let oscillator = Point {
            index,
            at: open_at,
            value: rsi,
        };
        self.index += 1;
        self.recent.push_back(oscillator);
        while self
            .recent
            .front()
            .is_some_and(|point| index - point.index > right + 2 * lag)
        {
            self.recent.pop_front();
        }
        let mut data = PairData {
            index,
            prices: [low, high],
            rsi,
            anchors: [None, None],
            paired: [false, false],
            invalidated: [false, false],
        };
        for (side, side_state) in self.sides.iter_mut().enumerate() {
            let is_high = side == 1;
            let price = if is_high { high } else { low };
            if let Some(pivot) = extrema(&mut side_state.osc, oscillator, width, is_high, right) {
                side_state.pivots.push_back(pivot);
            }
            if let Some(pending) = extrema(
                &mut side_state.prices,
                Point {
                    index,
                    at: open_at,
                    value: price,
                },
                width,
                is_high,
                right,
            ) {
                side_state.pending.push_back(pending);
            }
            while side_state
                .pivots
                .front()
                .is_some_and(|point| index - point.index > right + 2 * lag)
            {
                side_state.pivots.pop_front();
            }
            if side_state
                .pending
                .front()
                .is_some_and(|point| point.index + right + lag == index)
            {
                let pending = side_state.pending.pop_front().unwrap();
                if let Some((pivot_index, _)) = side_state
                    .pivots
                    .iter()
                    .enumerate()
                    .filter(|(_, pivot)| pivot.index.abs_diff(pending.index) <= lag)
                    .min_by_key(|(_, pivot)| (pivot.index.abs_diff(pending.index), pivot.index))
                {
                    let pivot = side_state.pivots[pivot_index];
                    side_state.pivots.drain(..=pivot_index);
                    let anchor = Anchor {
                        price_at: pending.at,
                        rsi_at: pivot.at,
                        price: pending.value,
                        rsi: pivot.value,
                    };
                    data.anchors[side] = Some(anchor);
                    data.paired[side] = true;
                    data.invalidated[side] = self.recent.iter().any(|point| {
                        point.index >= pivot.index
                            && exit(is_high, point.value, anchor.rsi).is_some()
                    });
                }
            }
            if let Some(anchor) = data.anchors[side] {
                if exit(is_high, rsi, anchor.rsi).is_some() {
                    data.invalidated[side] = true;
                }
            }
        }
        data
    }
}

#[derive(Debug, Clone, Copy)]
struct PairData {
    index: u64,
    prices: [Fixed; 2],
    rsi: Fixed,
    anchors: [Option<Anchor>; 2],
    paired: [bool; 2],
    invalidated: [bool; 2],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LocalState {
    last: [Option<(u64, Anchor)>; 2],
    count: [u32; 2],
    armed: [bool; 2],
    active: Option<DivergenceZone>,
}

impl Default for LocalState {
    fn default() -> Self {
        Self {
            last: [None, None],
            count: [0, 0],
            armed: [false, false],
            active: None,
        }
    }
}

impl LocalState {
    fn gap(&mut self, open_at: i64) -> Option<DivergenceZone> {
        let ended = self.active.take().map(|mut zone| {
            zone.end_at = Some(open_at);
            zone.through_at = open_at;
            zone.end_reason = Some(DivergenceEnd::Gap);
            zone
        });
        *self = Self::default();
        ended
    }

    fn evaluate(
        &mut self,
        data: &PairData,
        close_at: i64,
        params: DivergenceParams,
    ) -> (Option<DivergenceZone>, Option<DivergenceZone>) {
        let mut ended = None;
        if let Some(zone) = self.active.as_mut() {
            zone.through_at = close_at;
            let is_high = zone.direction == Direction::Bearish;
            if let Some(reason) = exit(is_high, data.rsi, zone.rsi) {
                let mut ended_zone = zone.clone();
                ended_zone.end_at = Some(close_at);
                ended_zone.end_reason = Some(reason);
                let direction = ended_zone.direction;
                ended = Some(ended_zone);
                self.active = None;
                let side = usize::from(direction == Direction::Bearish);
                self.last[side] = None;
                self.count[side] = 0;
                self.armed[side] = false;
            }
        }
        for side in [0, 1] {
            let is_high = side == 1;
            if data.paired[side] {
                let anchor = data.anchors[side].unwrap();
                let chained = self.last[side].is_some_and(|(previous_index, previous)| {
                    data.index - u64::from(params.right_bars + params.max_lag) - previous_index
                        <= u64::from(params.max_distance)
                        && if is_high {
                            anchor.price > previous.price && anchor.rsi < previous.rsi
                        } else {
                            anchor.price < previous.price && anchor.rsi > previous.rsi
                        }
                });
                self.count[side] = if chained {
                    self.count[side].saturating_add(1)
                } else {
                    1
                };
                self.last[side] = Some((
                    data.index - u64::from(params.right_bars + params.max_lag),
                    anchor,
                ));
                self.armed[side] = !data.invalidated[side];
            }
            let Some((last_index, anchor)) = self.last[side] else {
                continue;
            };
            if data.invalidated[side] || exit(is_high, data.rsi, anchor.rsi).is_some() {
                self.armed[side] = false;
            }
            let started = if params.min_multiplicity == 1 {
                data.index - last_index <= u64::from(params.max_distance)
                    && if is_high {
                        data.prices[side] > anchor.price && data.rsi < anchor.rsi
                    } else {
                        data.prices[side] < anchor.price && data.rsi > anchor.rsi
                    }
            } else {
                data.paired[side] && self.count[side] >= params.min_multiplicity
            };
            if started && self.armed[side] && self.active.is_none() && ended.is_none() {
                self.active = Some(DivergenceZone {
                    direction: if is_high {
                        Direction::Bearish
                    } else {
                        Direction::Bullish
                    },
                    start_at: close_at,
                    end_at: None,
                    through_at: close_at,
                    price: anchor.price,
                    rsi: anchor.rsi,
                    multiplicity: if params.min_multiplicity == 1 {
                        1
                    } else {
                        self.count[side]
                    },
                    end_reason: None,
                    anchor,
                });
                self.armed[side] = false;
            }
        }
        (self.active.clone(), ended)
    }

    fn validate(&self, params: &DivergenceParams, current_index: u64) -> Result<(), Error> {
        for side in [0, 1] {
            if self.last[side].is_none() && (self.count[side] != 0 || self.armed[side])
                || self.last[side].is_some_and(|(last_index, _)| last_index > current_index)
            {
                return Err(Error::InvalidCheckpoint);
            }
        }
        if let Some(zone) = &self.active {
            let anchor = zone.anchor;
            if zone.start_at > zone.through_at
                || zone.end_at.is_some()
                || zone.end_reason.is_some()
                || zone.multiplicity == 0
                || zone.multiplicity < params.min_multiplicity
                || zone.anchor != anchor
                || zone.price != anchor.price
                || zone.rsi != anchor.rsi
            {
                return Err(Error::InvalidCheckpoint);
            }
        }
        Ok(())
    }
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
        .is_some_and(|previous| point.index - previous.index >= width)
    {
        queue.pop_front();
    }
    while queue.back().is_some_and(|previous| {
        if high {
            previous.value < point.value
        } else {
            previous.value > point.value
        }
    }) {
        queue.pop_back();
    }
    queue.push_back(point);
    let candidate = *queue.front()?;
    (point.index + 1 >= width
        && candidate.index + right == point.index
        && !queue
            .get(1)
            .is_some_and(|next| next.value == candidate.value))
    .then_some(candidate)
}

fn exit(high: bool, rsi: Fixed, anchor: Fixed) -> Option<DivergenceEnd> {
    let midline = 50 * Fixed::SCALE;
    if if high {
        rsi.units() <= midline
    } else {
        rsi.units() >= midline
    } {
        Some(DivergenceEnd::Midline)
    } else if if high { rsi > anchor } else { rsi < anchor } {
        Some(DivergenceEnd::Broken)
    } else {
        None
    }
}

#[derive(Debug, Clone)]
pub struct Divergence {
    params: DivergenceParams,
    rsi: RsiWilder,
    pair: PairState,
    local: LocalState,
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
            pair: PairState::default(),
            local: LocalState::default(),
        })
    }

    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        crate::checkpoint::encode(
            "rsi-divergence",
            (
                self.params,
                self.rsi.encode_checkpoint()?,
                &self.pair,
                &self.local,
            ),
        )
    }

    pub fn from_checkpoint(
        bytes: &[u8],
        identity: &Identity,
        params: DivergenceParams,
    ) -> Result<Self, Error> {
        let (p, rsi, pair, local): (DivergenceParams, Vec<u8>, PairState, LocalState) =
            crate::checkpoint::decode(bytes, "rsi-divergence")?;
        if p != params || !p.valid() {
            return Err(Error::IncompatibleCheckpoint);
        }
        let rsi = RsiWilder::from_checkpoint(&rsi, identity, RsiParams { length: p.length })?;
        if pair.index > rsi.cursor().inputs {
            return Err(Error::InvalidCheckpoint);
        }
        pair.validate(&p, identity)?;
        local.validate(&p, pair.index)?;
        Ok(Self {
            params: p,
            rsi,
            pair,
            local,
        })
    }

    pub fn step(
        &mut self,
        open_at: i64,
        close_at: i64,
        input: Option<(Fixed, Fixed, Fixed)>,
    ) -> Result<DivergenceFrame, Error> {
        if input.is_some_and(|(high, low, close)| low == Fixed::ZERO || close < low || close > high)
        {
            return Err(Error::InvalidPrice);
        }
        let result = self.rsi.step(match input {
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
        let (Some((high, low, _)), Some(rsi)) = (input, result.value) else {
            let ended = self.local.gap(open_at);
            self.pair = PairState::default();
            return Ok(DivergenceFrame {
                quality: result.quality,
                active: None,
                ended,
            });
        };
        let data = self.pair.advance(open_at, high, low, rsi, self.params);
        let (active, ended) = self.local.evaluate(&data, close_at, self.params);
        let quality = if data.index
            < u64::from(self.params.left_bars)
                + u64::from(self.params.right_bars)
                + u64::from(self.params.max_lag)
        {
            Quality::Warmup {
                observed: data.index as u32,
                required: (u64::from(self.params.left_bars)
                    + u64::from(self.params.right_bars)
                    + u64::from(self.params.max_lag)) as u32,
            }
        } else {
            Quality::Ready
        };
        Ok(DivergenceFrame {
            quality,
            active,
            ended,
        })
    }
}

#[derive(Debug, Clone)]
pub struct DivergenceSweep {
    params: DivergenceParams,
    rsi: RsiWilder,
    pair: PairState,
    locals: Vec<(u32, LocalState)>,
}

pub enum VersionedDivergence {
    Peaks(Divergence),
    Waves(crate::WaveDivergence),
}

impl VersionedDivergence {
    pub fn new(version: u16, identity: Identity, params: DivergenceParams) -> Result<Self, Error> {
        match version {
            1 => Divergence::new(identity, params).map(Self::Peaks),
            2 => crate::WaveDivergence::new(identity, params).map(Self::Waves),
            _ => Err(Error::InvalidParams),
        }
    }
    pub fn step(&mut self, open_at: i64, close_at: i64, input: Option<(Fixed, Fixed, Fixed)>) -> Result<DivergenceFrame, Error> {
        match self {
            Self::Peaks(run) => run.step(open_at, close_at, input),
            Self::Waves(run) => run.step(open_at, close_at, input),
        }
    }
    pub fn encode_checkpoint(&self) -> Result<Vec<u8>, Error> {
        match self { Self::Peaks(run) => run.encode_checkpoint(), Self::Waves(run) => run.encode_checkpoint() }
    }
    pub fn from_checkpoint(version: u16, bytes: &[u8], identity: &Identity, params: DivergenceParams) -> Result<Self, Error> {
        match version {
            1 => Divergence::from_checkpoint(bytes, identity, params).map(Self::Peaks),
            2 => crate::WaveDivergence::from_checkpoint(bytes, identity, params).map(Self::Waves),
            _ => Err(Error::InvalidParams),
        }
    }
}

impl DivergenceSweep {
    pub fn new(
        identity: Identity,
        params: DivergenceParams,
        multiplicities: impl IntoIterator<Item = u32>,
    ) -> Result<Self, Error> {
        let multiplicities = multiplicities.into_iter().take(33).collect::<Vec<_>>();
        if multiplicities.is_empty()
            || multiplicities.len() > 32
            || multiplicities
                .iter()
                .any(|multiplicity| !(1..=32).contains(multiplicity))
        {
            return Err(Error::InvalidParams);
        }
        if !params.valid() {
            return Err(Error::InvalidParams);
        }
        let mut locals = Vec::with_capacity(multiplicities.len());
        locals.extend(
            multiplicities
                .into_iter()
                .map(|n| (n, LocalState::default())),
        );
        Ok(Self {
            params,
            rsi: RsiWilder::new(
                identity,
                RsiParams {
                    length: params.length,
                },
            )?,
            pair: PairState::default(),
            locals,
        })
    }

    pub fn step(
        &mut self,
        open_at: i64,
        close_at: i64,
        input: Option<(Fixed, Fixed, Fixed)>,
        mut emit: impl FnMut(u32, DivergenceFrame),
    ) -> Result<(), Error> {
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
        if let (Some((h, l, _)), Some(value)) = (input, r.value) {
            let data = self.pair.advance(open_at, h, l, value, self.params);
            let required = self.params.left_bars + self.params.right_bars + self.params.max_lag;
            let quality = if data.index < u64::from(required) {
                Quality::Warmup {
                    observed: data.index as u32,
                    required,
                }
            } else {
                Quality::Ready
            };
            for (n, state) in &mut self.locals {
                let (active, ended) = state.evaluate(
                    &data,
                    close_at,
                    DivergenceParams {
                        min_multiplicity: *n,
                        ..self.params
                    },
                );
                emit(
                    *n,
                    DivergenceFrame {
                        active,
                        ended,
                        quality,
                    },
                );
            }
        } else {
            self.pair = PairState::default();
            for (n, state) in &mut self.locals {
                emit(
                    *n,
                    DivergenceFrame {
                        active: None,
                        ended: state.gap(open_at),
                        quality: r.quality,
                    },
                );
            }
        }
        Ok(())
    }
}
