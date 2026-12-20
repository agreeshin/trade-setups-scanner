use crate::checkpoint::{BoundedBytes, SearchRng};
use crate::evaluation::{Control, PrepareDetector, evaluate_group, limit, prepare_spike, validate_input};
use crate::validation::{analytics_with_value, invalid, normalized_decimal, parse_params};
use crate::*;
use rand::{Rng, seq::SliceRandom};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use setups_analytics::TradeDirection;
use setups_domain::triangles::{DirectionalTrianglesParams, GeometryTrianglesParams, TRIANGLES_IDENTITY, TriangleSearchDomains, TrianglesParams};
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

// Packet-owned results are bounded by batch_size and never serialized. Keep
// candidate infeasibility distinct from cancellation/deadline interruption.
enum TrialEvaluation {
    Evaluated(CandidateEvaluation),
    SetupLimitExceeded { limit: usize, requested: usize },
    Interrupted,
}
type PacketEvaluation = Result<Vec<(usize, TrialEvaluation)>, StudyError>;
enum ContinuousBatch {
    Numeric(ContinuousReplay),
    #[cfg(feature = "replay-test-support")]
    Fixture(ContinuousReplay<Value>),
}

#[derive(Clone, Copy)]
enum SearchParameters<'a> {
    Numeric(Option<&'a ManualParameterContract>),
    Triangles,
    Directional(TradeDirection),
    Geometry(TradeDirection),
    #[cfg(feature = "replay-test-support")]
    Fixture,
}

fn triangle_params<T: serde::de::DeserializeOwned + Serialize>(params: &ParamMap) -> Result<ParamMap, StudyError> {
    let typed: T = serde_json::from_value(serde_json::json!(params))
        .map_err(|e| invalid(e.to_string()))?;
    let mut effective: ParamMap = serde_json::from_value(serde_json::json!(typed))
        .map_err(|e| invalid(e.to_string()))?;
    for value in effective.values_mut() {
        if value.is_f64() && value.as_f64() == Some(0.0) { *value = serde_json::json!(0.0); }
    }
    Ok(effective)
}

type TriangleContract = (setups_domain::parameter_metadata::AlgorithmIdentity,
    fn(&ParamMap) -> Result<ParamMap, StudyError>);

fn triangle_contract(side: Option<TradeDirection>) -> TriangleContract {
    match side {
        None => (TRIANGLES_IDENTITY, triangle_params::<TrianglesParams>),
        Some(TradeDirection::Long) => (DirectionalTrianglesParams::<true>::IDENTITY, triangle_params::<DirectionalTrianglesParams<true>>),
        Some(TradeDirection::Short) => (DirectionalTrianglesParams::<false>::IDENTITY, triangle_params::<DirectionalTrianglesParams<false>>),
    }
}

fn directional_parameters(spec: &StudyRequest) -> SearchParameters<'static> {
    if spec.algorithm_version == GeometryTrianglesParams::<true>::IDENTITY.version {
        SearchParameters::Geometry(spec.direction)
    } else {
        SearchParameters::Directional(spec.direction)
    }
}

fn triangle_axes(spec: &StudyRequest, parameters: SearchParameters<'_>) -> Result<(ParamMap, TriangleSearchDomains), StudyError> {
    let side = parameters.triangle_side();
    let (identity, decode) = parameters.contract();
    if spec.algorithm_id != identity.algorithm_id || spec.algorithm_version != identity.version
        || side.is_some_and(|direction| direction != spec.direction) {
        return Err(invalid(format!("expected {}@{}", identity.algorithm_id, identity.version)));
    }
    let axes = spec.algorithm_search.clone();
    let domains = match parameters {
        SearchParameters::Geometry(TradeDirection::Long) => GeometryTrianglesParams::<true>::search_domains(axes),
        SearchParameters::Geometry(TradeDirection::Short) => GeometryTrianglesParams::<false>::search_domains(axes),
        _ => TriangleSearchDomains::new(axes),
    }.map_err(invalid)?;
    if matches!(parameters, SearchParameters::Geometry(_)) {
        return Ok((decode(&spec.algorithm_params)?, domains));
    }
    match side {
        Some(TradeDirection::Long) => DirectionalTrianglesParams::<true>::validate_domains(&domains),
        Some(TradeDirection::Short) => DirectionalTrianglesParams::<false>::validate_domains(&domains),
        None => Ok(()),
    }.map_err(invalid)?;
    Ok((decode(&spec.algorithm_params)?, domains))
}

fn validate_triangle_scope(spec: &StudyRequest, continuous: bool) -> Result<(), StudyError> {
    validation::validate_study_coordinates(spec, continuous)?;
    validation::validate_analytics_domains(spec, spec.algorithm_search.values().map(Vec::len).sum())?;
    validation::input_bounds_with_warmup(spec, 0)?;
    Ok(())
}

pub(crate) fn validate_directional_search(spec: &StudyRequest) -> Result<(), StudyError> {
    validate_triangle_scope(spec, false)?;
    triangle_axes(spec, directional_parameters(spec)).map(drop)
}

/// Prepare the directional search space only. No evaluator or checkpoint admission.
pub fn prepare_directional_triangle_search(spec: &mut StudyRequest) -> Result<(), StudyError> {
    let space = Search::with_rng(spec, true, directional_parameters(spec))?;
    spec.algorithm_params = space.baseline.params;
    spec.algorithm_search = space.dimensions.into_iter().filter(|d| d.algorithm)
        .map(|d| (d.key, d.values)).collect();
    Ok(())
}

pub fn admit_manual_triangles(spec: &mut StudyRequest) -> Result<(), StudyError> {
    validate_triangle_scope(spec, false)?;
    // Expand baseline defaults but preserve the submitted lists in the receipt.
    spec.algorithm_params = triangle_axes(spec, triangle_parameters(spec))?.0;
    Ok(())
}

/// Configuration only: continuous windows need not start on a minute boundary.
pub fn normalize_continuous_triangles(spec: &mut StudyRequest, context: ContinuousContext) -> Result<(), StudyError> {
    continuous::validate_continuous_context(spec, context)?;
    validate_triangle_scope(spec, true)?;
    spec.algorithm_params = triangle_axes(spec, directional_parameters(spec))?.0;
    Ok(())
}

/// Candidate identity only, not a numeric search or execution registration.
pub fn canonical_triangle_candidate_key(candidate: &StudyCandidate) -> Result<String, StudyError> {
    SearchParameters::Triangles.key(candidate)
}

impl SearchParameters<'_> {
    fn triangle_side(self) -> Option<TradeDirection> {
        if let Self::Directional(side) | Self::Geometry(side) = self { Some(side) } else { None }
    }

    fn contract(self) -> TriangleContract {
        match self {
            Self::Geometry(TradeDirection::Long) => (GeometryTrianglesParams::<true>::IDENTITY, triangle_params::<GeometryTrianglesParams<true>>),
            Self::Geometry(TradeDirection::Short) => (GeometryTrianglesParams::<false>::IDENTITY, triangle_params::<GeometryTrianglesParams<false>>),
            Self::Directional(_) | Self::Triangles => triangle_contract(self.triangle_side()),
            _ => unreachable!("not a triangle search"),
        }
    }

    fn normalize(self, value: &mut Value) -> Result<(), StudyError> {
        match self {
            Self::Numeric(_) => {
                if let Value::String(text) = value { *text = normalized_decimal(text)?; }
            }
            // Typed baseline and domains are normalized before dimension construction.
            Self::Triangles | Self::Directional(_) | Self::Geometry(_) => (),
            #[cfg(feature = "replay-test-support")]
            Self::Fixture => value.sort_all_objects(),
        }
        Ok(())
    }

    fn key(self, candidate: &StudyCandidate) -> Result<String, StudyError> {
        if let Self::Numeric(Some(module)) = self
            && let Some(tree) = ManualParameterContract::tree_fields(&(module.fields)())?
        {
            return crate::evaluation::candidate_key_with_analytics(
                tree.canonical_params(&candidate.params)?, &candidate.analytics);
        }
        match self {
            Self::Numeric(_) => canonical_candidate_key(candidate),
            Self::Triangles | Self::Directional(_) | Self::Geometry(_) => {
                let (identity, decode) = self.contract();
                crate::validation::validate_analytics(&candidate.analytics)?;
                crate::evaluation::candidate_key_with_analytics(
                    (identity.algorithm_id, identity.version, decode(&candidate.params)?),
                    &candidate.analytics,
                )
            }
            #[cfg(feature = "replay-test-support")]
            Self::Fixture => {
                let mut value = serde_json::json!(candidate);
                value.sort_all_objects();
                serde_json::to_string(&value).map_err(checkpoint_error)
            }
        }
    }

    fn validate(self, id: &str, params: &ParamMap) -> Result<(), StudyError> {
        match self {
            Self::Numeric(Some(module)) => module.validate_params(params),
            Self::Numeric(None) => parse_params(id, params).map(|_| ()),
            Self::Triangles | Self::Directional(_) | Self::Geometry(_) => {
                let (identity, decode) = self.contract();
                if id != identity.algorithm_id { return Err(invalid("unknown_algorithm")); }
                decode(params).map(drop)
            }
            #[cfg(feature = "replay-test-support")]
            Self::Fixture => crate::continuous::fixture::candidate_warmup(&serde_json::json!(params)).map(|_| ()),
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Dimension {
    key: String,
    algorithm: bool,
    values: Vec<Value>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    coordinates: Vec<usize>,
    score: Option<f64>,
    trial: usize,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Proposal {
    candidate: StudyCandidate,
    coordinates: Option<Vec<usize>>,
    comparison: Option<(usize, usize, Option<f64>)>,
    phase: StudyPhase,
    packet_child: bool,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Influence {
    total_difference: f64,
    comparisons: usize,
    contexts: BTreeSet<usize>,
}

/// All retained state is bounded by dimensions/domain values and maxTrials.
/// It stores coordinates/scores and canonical identities, never trial matrices.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Search {
    baseline: StudyCandidate,
    baseline_coordinates: Option<Vec<usize>>,
    dimensions: Vec<Dimension>,
    initial: Vec<Vec<usize>>,
    initial_index: usize,
    baseline_sent: bool,
    sensitivity_step: usize,
    refinement_step: usize,
    records: Vec<Record>,
    influence: Vec<Influence>,
    #[serde(with = "crate::checkpoint::sorted_strings")]
    seen: HashSet<String>,
    pending: VecDeque<Proposal>,
    random: SearchRng,
    enumeration: Vec<usize>,
    enumeration_finished: bool,
    attempts: usize,
    invalid: usize,
    max_attempts: usize,
    max_trials: usize,
    algorithm_id: String,
}

impl Search {
    fn new(spec: &StudyRequest) -> Result<Self, StudyError> {
        Self::with_rng(spec, false, SearchParameters::Numeric(None))
    }

    fn with_rng(spec: &StudyRequest, durable: bool, parameters: SearchParameters<'_>) -> Result<Self, StudyError> {
        Self::with_scope(spec, durable, parameters, false)
    }

    fn with_scope(spec: &StudyRequest, durable: bool, parameters: SearchParameters<'_>, continuous: bool) -> Result<Self, StudyError> {
        let normalized_domains;
        let (params, algorithm_search) = if matches!(parameters, SearchParameters::Triangles | SearchParameters::Directional(_) | SearchParameters::Geometry(_)) {
            let side = parameters.triangle_side();
            if side.is_some() { validate_triangle_scope(spec, continuous)?; }
            let (params, domains) = triangle_axes(spec, parameters)?;
            normalized_domains = domains.dimensions().map(|(key, values)| (key.to_owned(), values.to_vec())).collect();
            (params, &normalized_domains)
        } else {
            (spec.algorithm_params.clone(), &spec.algorithm_search)
        };
        let baseline = StudyCandidate {
            params,
            analytics: spec.analytics_params.clone(),
        };
        let tree = match parameters {
            SearchParameters::Numeric(Some(module)) => ManualParameterContract::tree_fields(&(module.fields)())?,
            _ => None,
        };
        let mut dimensions = Vec::new();
        for (algorithm, domains) in [
            (true, algorithm_search),
            (false, &spec.analytics_search),
        ] {
            for (key, domain) in domains {
                // Remove provably inactive dimensions before mixed-radix
                // enumeration, not by one-context sensitivity observations.
                if !algorithm
                    && key == "clusterGapMinutes"
                    && !spec.analytics_params.cluster_enabled
                    && spec
                        .analytics_search
                        .get("clusterEnabled")
                        .is_none_or(|values| values.iter().all(|v| v == &Value::Bool(false)))
                {
                    continue;
                }
                let mut values = Vec::new();
                let mut seen = BTreeSet::new();
                for value in domain {
                    let mut value = value.clone();
                    if algorithm { parameters.normalize(&mut value)?; }
                    let identity = if !algorithm
                        && key == "priceChangePct"
                        && spec.analytics_params.time_shift_minutes == 0
                        && spec
                            .analytics_search
                            .get("timeShiftMinutes")
                            .is_none_or(|values| values.iter().all(|v| v.as_i64() == Some(0)))
                    {
                        if value.as_f64().is_some_and(|v| v > 0.0) {
                            // Positive gates are not all equivalent in the
                            // scalar f64 kernel (e.g. 1e-20 can pass at shift 0).
                            value.to_string()
                        } else {
                            "pass".to_string()
                        }
                    } else {
                        value.to_string()
                    };
                    if seen.insert(identity) {
                        values.push(value);
                    }
                }
                values.sort_by(|a, b| {
                    let number = |v: &Value| {
                        v.as_f64()
                            .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
                    };
                    match (number(a), number(b)) {
                        (Some(a_num), Some(b_num)) => a_num
                            .total_cmp(&b_num)
                            .then_with(|| a.to_string().cmp(&b.to_string())),
                        _ => a.to_string().cmp(&b.to_string()),
                    }
                });
                dimensions.push(Dimension {
                    key: match (algorithm, &tree) {
                        (true, Some(fields)) => fields.paths.get(key).ok_or_else(|| invalid("unknown field path"))?.clone(),
                        _ => key.clone(),
                    },
                    algorithm,
                    values,
                });
            }
        }
        let baseline_tree = tree.map(|_| serde_json::json!(baseline.params));
        let baseline_analytics = serde_json::to_value(&baseline.analytics)
            .map_err(|error| invalid(error.to_string()))?;
        let baseline_coordinates: Option<Vec<usize>> = dimensions
            .iter()
            .map(|dimension| {
                let mut value = if dimension.algorithm {
                    match &baseline_tree {
                        Some(tree) => tree.pointer(&dimension.key)?.clone(),
                        None => baseline.params[&dimension.key].clone(),
                    }
                } else {
                    baseline_analytics[&dimension.key].clone()
                };
                if dimension.algorithm {
                    parameters.normalize(&mut value).expect("validated baseline parameter");
                }
                dimension
                    .values
                    .iter()
                    .position(|candidate| candidate == &value)
            })
            .collect();
        let mut random = SearchRng::new(spec.seed, durable);
        let initial_count = spec
            .max_trials
            .saturating_sub(1)
            .min((dimensions.len() * 2).clamp(4, 64))
            .min((spec.max_trials / 8).max(4));
        let mut initial = vec![vec![0; dimensions.len()]; initial_count];
        if initial_count > 0 {
            // Discrete Latin hypercube: each coordinate covers its strata,
            // independently permuted, rather than clustered random starts.
            for (dim, dimension) in dimensions.iter().enumerate() {
                let mut strata: Vec<_> = (0..initial_count).collect();
                strata.shuffle(&mut random);
                for row in 0..initial_count {
                    initial[row][dim] = ((2 * strata[row] + 1) * dimension.values.len()
                        / (2 * initial_count))
                        .min(dimension.values.len() - 1);
                }
            }
        }
        Ok(Self {
            influence: (0..dimensions.len())
                .map(|_| Influence::default())
                .collect(),
            enumeration: vec![0; dimensions.len()],
            dimensions,
            baseline,
            baseline_coordinates,
            initial,
            initial_index: 0,
            baseline_sent: false,
            sensitivity_step: 0,
            refinement_step: 0,
            records: Vec::new(),
            seen: HashSet::new(),
            pending: VecDeque::new(),
            random,
            enumeration_finished: false,
            attempts: 0,
            invalid: 0,
            max_attempts: spec.max_trials.saturating_mul(128).saturating_add(4096),
            max_trials: spec.max_trials,
            algorithm_id: spec.algorithm_id.clone(),
        })
    }

    fn build(
        &self,
        coordinates: Vec<usize>,
        phase: StudyPhase,
        comparison: Option<(usize, usize, Option<f64>)>,
    ) -> Result<Proposal, StudyError> {
        let mut candidate = self.baseline.clone();
        for (dim, &index) in self.dimensions.iter().zip(&coordinates) {
            if dim.algorithm {
                if let Some(path) = dim.key.strip_prefix('/') {
                    let (root, rest) = path.split_at(path.find('/').unwrap_or(path.len()));
                    let root = root.replace("~1", "/").replace("~0", "~");
                    let target = candidate.params.get_mut(&root).and_then(|v| v.pointer_mut(rest))
                        .ok_or_else(|| invalid("missing candidate parameter path"))?;
                    *target = dim.values[index].clone();
                } else {
                    candidate.params.insert(dim.key.clone(), dim.values[index].clone());
                }
            } else {
                analytics_with_value(&mut candidate.analytics, &dim.key, &dim.values[index])?;
            }
        }
        Ok(Proposal {
            candidate,
            coordinates: Some(coordinates),
            comparison,
            phase,
            packet_child: false,
        })
    }

    fn contexts(&self) -> Vec<usize> {
        let mut indexes: Vec<_> = (0..self.records.len()).collect();
        indexes.sort_by(|&a, &b| {
            let left = &self.records[a];
            let right = &self.records[b];
            right
                .score
                .unwrap_or(f64::NEG_INFINITY)
                .total_cmp(&left.score.unwrap_or(f64::NEG_INFINITY))
                .then(left.trial.cmp(&right.trial))
        });
        indexes.truncate(4);
        indexes
    }

    fn random_coordinates(&mut self) -> Vec<usize> {
        self.dimensions
            .iter()
            .map(|dimension| self.random.random_range(0..dimension.values.len()))
            .collect()
    }

    fn next_enumerated(&mut self) -> Option<Vec<usize>> {
        if self.enumeration_finished {
            return None;
        }
        let coordinates = self.enumeration.clone();
        let mut carry = true;
        for (index, dimension) in self.dimensions.iter().enumerate().rev() {
            self.enumeration[index] += 1;
            if self.enumeration[index] < dimension.values.len() {
                carry = false;
                break;
            }
            self.enumeration[index] = 0;
        }
        self.enumeration_finished = carry;
        Some(coordinates)
    }

    fn root(&mut self) -> Result<Option<Proposal>, StudyError> {
        if !self.baseline_sent {
            self.baseline_sent = true;
            return Ok(Some(Proposal {
                candidate: self.baseline.clone(),
                coordinates: self.baseline_coordinates.clone(),
                comparison: None,
                phase: StudyPhase::Initial,
                packet_child: false,
            }));
        }
        if self.dimensions.is_empty() {
            return Ok(None);
        }
        if self.initial_index < self.initial.len() {
            let coordinates = self.initial[self.initial_index].clone();
            self.initial_index += 1;
            return self.build(coordinates, StudyPhase::Initial, None).map(Some);
        }
        let contexts = self.contexts();
        let dims = self.dimensions.len();
        // Two directions, at least three contexts where budget permits. The
        // resulting effects only prioritize moves; no dimension is pruned.
        let sensitivity_count = (dims * 3 * 2).min(self.max_trials / 6);
        if !contexts.is_empty() && self.sensitivity_step < sensitivity_count {
            let step = self.sensitivity_step;
            self.sensitivity_step += 1;
            let context = contexts[(step / dims) % contexts.len()];
            let record = &self.records[context];
            let dim = step % dims;
            let mut coordinates = record.coordinates.clone();
            let width = self.dimensions[dim].values.len();
            let stride = (width / 2).max(1);
            coordinates[dim] = if (step / (dims * contexts.len())).is_multiple_of(2) {
                (coordinates[dim] + stride) % width
            } else {
                (coordinates[dim] + width - stride.min(width)) % width
            };
            return self
                .build(
                    coordinates,
                    StudyPhase::Sensitivity,
                    Some((record.trial, dim, record.score)),
                )
                .map(Some);
        }
        let step = self.refinement_step;
        self.refinement_step += 1;
        if contexts.is_empty() || step % 4 == 3 {
            let coordinates = self.random_coordinates();
            return self
                .build(coordinates, StudyPhase::Refinement, None)
                .map(Some);
        }
        let context = contexts[(step / 4) % contexts.len()];
        let mut coordinates = self.records[context].coordinates.clone();
        let mut priority: Vec<_> = (0..dims).collect();
        priority.sort_by(|&a, &b| {
            let effect = |i: usize| {
                self.influence[i].total_difference / self.influence[i].comparisons.max(1) as f64
            };
            effect(b).total_cmp(&effect(a)).then(a.cmp(&b))
        });
        let count = match step % 4 {
            0 => 1,
            1 => 2.min(dims),
            _ => dims,
        };
        let stage = (self.records.len() * 4 / self.max_trials.max(1)).min(3);
        for offset in 0..count {
            let dim = priority[(step / 4 + offset) % dims];
            let width = self.dimensions[dim].values.len();
            let stride = ((width / 2) >> stage).max(1);
            coordinates[dim] = if self.random.random_bool(0.5) {
                (coordinates[dim] + stride) % width
            } else {
                (coordinates[dim] + width - stride.min(width)) % width
            };
        }
        self.build(coordinates, StudyPhase::Refinement, None)
            .map(Some)
    }

    fn packet_siblings(&mut self, proposal: &Proposal) -> Result<(), StudyError> {
        if proposal.packet_child {
            return Ok(());
        }
        let Some(coordinates) = &proposal.coordinates else {
            return Ok(());
        };
        let analytics_dims: Vec<_> = self
            .dimensions
            .iter()
            .enumerate()
            .filter_map(|(i, d)| (!d.algorithm && d.values.len() > 1).then_some(i))
            .collect();
        // At most two siblings per root, all using exactly its algorithm.
        for offset in 0..analytics_dims.len().min(2) {
            let dim = analytics_dims[(self.attempts + offset) % analytics_dims.len()];
            let mut sibling = coordinates.clone();
            sibling[dim] = (sibling[dim] + 1 + offset) % self.dimensions[dim].values.len();
            let mut child = self.build(sibling, proposal.phase, None)?;
            child.packet_child = true;
            self.pending.push_back(child);
        }
        Ok(())
    }

    #[cfg(test)]
    fn next(&mut self) -> Result<Option<Proposal>, StudyError> {
        self.next_controlled(|| false, SearchParameters::Numeric(None))
    }

    fn next_controlled(
        &mut self,
        stopped: impl Fn() -> bool,
        parameters: SearchParameters<'_>,
    ) -> Result<Option<Proposal>, StudyError> {
        let mut consecutive_misses = 0;
        loop {
            if stopped() {
                return Ok(None);
            }
            if self.attempts >= self.max_attempts {
                return Err(StudyError::Execution(format!(
                    "proposal_attempt_limit: {} attempts, {} invalid combinations",
                    self.attempts, self.invalid
                )));
            }
            self.attempts += 1;
            // A deterministic fallback advances even with invalid coupled
            // combinations/conditional duplicates. Never retry indefinitely.
            let proposal = if consecutive_misses >= 16 || self.attempts.is_multiple_of(5) {
                match self.next_enumerated() {
                    Some(coords) => self.build(coords, StudyPhase::Refinement, None)?,
                    None if consecutive_misses >= 16 => return Ok(None),
                    None => match self
                        .pending
                        .pop_front()
                        .map(Some)
                        .map(Ok)
                        .unwrap_or_else(|| self.root())?
                    {
                        Some(p) => p,
                        None => return Ok(None),
                    },
                }
            } else {
                match self.pending.pop_front() {
                    Some(proposal) => proposal,
                    None => match self.root()? {
                        Some(proposal) => proposal,
                        None => return Ok(None),
                    },
                }
            };
            if parameters.validate(&self.algorithm_id, &proposal.candidate.params).is_err() {
                self.invalid += 1;
                consecutive_misses += 1;
                continue;
            }
            let key = parameters.key(&proposal.candidate)?;
            if !self.seen.insert(key) {
                consecutive_misses += 1;
                continue;
            }
            self.packet_siblings(&proposal)?;
            return Ok(Some(proposal));
        }
    }

    fn observe(&mut self, proposal: &Proposal, score: Option<f64>, trial: usize) {
        if let Some((context, dim, Some(parent_score))) = proposal.comparison
            && let Some(score) = score
        {
            let influence = &mut self.influence[dim];
            influence.total_difference += (score - parent_score).abs();
            influence.comparisons += 1;
            influence.contexts.insert(context);
        }
        if let Some(coordinates) = &proposal.coordinates {
            self.records.push(Record {
                coordinates: coordinates.clone(),
                score,
                trial,
            });
        }
    }

    fn conclusions(&self, completed: usize) -> Vec<String> {
        let mut conclusions = vec![format!(
            "Лучший полностью проверенный кандидат среди {completed} завершённых оценок; глобальный оптимум не доказан."
        )];
        if self.invalid > 0 {
            conclusions.push(format!("Пропущено {} предложений, нарушающих составные ограничения модуля; некорректные кандидаты не оценивались.", self.invalid));
        }
        let mut effects: Vec<_> = self
            .influence
            .iter()
            .enumerate()
            .filter(|(_, effect)| effect.comparisons > 0)
            .collect();
        effects.sort_by(|(_, a), (_, b)| {
            (b.total_difference / b.comparisons as f64)
                .total_cmp(&(a.total_difference / a.comparisons as f64))
        });
        for (dim, effect) in effects.into_iter().take(4) {
            conclusions.push(format!("Наблюдение для {}: среднее абсолютное изменение оценки {:.6} по {} сравнениям в {} контекстах. Это наблюдаемая связь, не доказательство причинности или общего влияния.",
                self.dimensions[dim].key, effect.total_difference / effect.comparisons as f64, effect.comparisons, effect.contexts.len()));
        }
        conclusions
    }
}

fn make_best(
    spec: &StudyRequest,
    input: &StudyInput,
    candidate: &StudyCandidate,
    evaluation: CandidateEvaluation,
    trial: usize,
    continuous: bool,
    observation_cutoff: Option<i64>,
) -> StudyBest {
    StudyBest {
        score: evaluation.summary.score.expect("scorable evaluation"),
        mean_score: (!spec.trend_mode.is_mean()).then(|| score_period_mean(&evaluation.matrix, spec.min_closed_per_cell)).flatten(),
        partial: true,
        params: candidate.params.clone(),
        analytics: EffectiveAnalytics {
            cluster_enabled: candidate.analytics.cluster_enabled,
            cluster_gap_minutes: candidate
                .analytics
                .cluster_enabled
                .then_some(candidate.analytics.cluster_gap_minutes),
            time_shift_minutes: candidate.analytics.time_shift_minutes,
            price_change_pct: candidate.analytics.price_change_pct,
            setup_maturity: candidate
                .analytics
                .cluster_enabled
                .then_some(spec.setup_maturity),
            horizon_minutes: spec.horizon_minutes,
        },
        matrix: evaluation.matrix,
        support: evaluation.summary,
        trial_index: trial,
        trend_mode: spec.trend_mode,
        trend_bend_days: if spec.trend_mode.is_mean() { TrendBendDays::Linear } else { crate::trend::effective_bend(spec) },
        trend_blend_lambda: if spec.trend_mode == TrendMode::Blend { spec.trend_blend_lambda } else { TrendBlendLambda::default() },
        forecast: spec.forecast,
        observation_cutoff,
        provenance: Provenance {
            optimizer_version: if continuous {
                CONTINUOUS_OPTIMIZER_VERSION
            } else {
                OPTIMIZER_VERSION
            }
            .into(),
            seed: spec.seed,
            snapshot_hash: input.snapshot_hash.clone(),
            captured_at: input.captured_at.clone(),
        },
        conclusions: Vec::new(),
    }
}

pub fn run_study(
    spec: &StudyRequest,
    input: &StudyInput,
    limits: &StudyLimits,
    cancel: &CancelToken,
    progress: impl FnMut(StudyUpdate),
) -> Result<StudyOutcome, StudyError> {
    run_study_mode(spec, input, limits, cancel, progress, None)
}

/// Manual runtime entry point with an independently owned immutable archive.
/// Captures only a prospective incumbent, within the SAME deadline/cancel token,
/// before best+ledger are promoted together. A failed capture keeps the previous
/// complete pair. The scientific result/progress/checkpoint schemas are unchanged.
pub fn run_study_with_original_minutes(
    spec:&StudyRequest,input:&StudyInput,limits:&StudyLimits,cancel:&CancelToken,
    progress:impl FnMut(StudyUpdate),
)->Result<(StudyOutcome,Option<ManualOriginalArchive>),StudyError> {
    let observation_cutoff=crate::evaluation::manual_forecast_observation_cutoff(spec,input)?;
    let mut minutes=None;
    let exit=run_engine(spec,input,limits,cancel,progress,EngineMode{
        continuous:None,resume:None,manual_minutes:Some(&mut minutes),
        prepare_detector:Evaluator::Bars(prepare_spike),
        parameters:SearchParameters::Numeric(None),
        #[cfg(test)] manual_capture_observer:None,
    })?;
    match exit {
        ContinuousSearchExit::Completed(outcome)=>Ok((outcome,minutes.map(|minutes|ManualOriginalArchive{observation_cutoff,minutes}))),
        ContinuousSearchExit::Suspended(_)=>Err(StudyError::Execution("unexpected manual suspension".into())),
    }
}

pub(crate) fn run_study_mode(
    spec: &StudyRequest,
    input: &StudyInput,
    limits: &StudyLimits,
    cancel: &CancelToken,
    progress: impl FnMut(StudyUpdate),
    continuous: Option<ContinuousContext>,
) -> Result<StudyOutcome, StudyError> {
    match run_engine(
        spec,
        input,
        limits,
        cancel,
        progress,
        EngineMode {
            continuous,
            prepare_detector: Evaluator::Bars(prepare_spike),
            parameters: SearchParameters::Numeric(None),
            resume: None,
            manual_minutes:None,
            #[cfg(test)] manual_capture_observer:None,
        },
    )? {
        ContinuousSearchExit::Completed(outcome) => Ok(outcome),
        ContinuousSearchExit::Suspended(_) => {
            Err(StudyError::Execution("unexpected manual suspension".into()))
        }
    }
}

pub(crate) type CheckpointCallback<'a> =
    dyn FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError> + 'a;
pub(crate) type PacketAdmission<'a> = dyn Fn(usize, usize, Instant) -> Option<(usize, Box<dyn Send>)> + 'a;
struct ResumeHooks<'a> {
    packet: Option<&'a PacketAdmission<'a>>,
    pair: Option<&'a crate::continuous::PairAdmission<'a>>,
    control: ResumeControl<'a>,
    checkpoint: &'a mut CheckpointCallback<'a>,
}
struct ResumeControl<'a> {
    pause: &'a CancelToken,
    remaining_budget: Duration,
    resume_checkpoint: Option<&'a [u8]>,
    max_checkpoint_bytes: usize,
}
impl<'a> From<ContinuousSearchControl<'a>> for ResumeControl<'a> {
    fn from(c: ContinuousSearchControl<'a>) -> Self {
        Self { pause: c.pause, remaining_budget: c.remaining_budget,
            resume_checkpoint: c.resume_checkpoint, max_checkpoint_bytes: c.max_checkpoint_bytes }
    }
}
impl<'a> From<ManualSearchControl<'a>> for ResumeControl<'a> {
    fn from(c: ManualSearchControl<'a>) -> Self {
        Self { pause: c.pause, remaining_budget: c.remaining_budget,
            resume_checkpoint: c.resume_checkpoint, max_checkpoint_bytes: c.max_checkpoint_bytes }
    }
}
#[derive(Clone, Copy)]
enum Evaluator<'a> {
    Bars(PrepareDetector),
    Triangles(Instant, &'a crate::evaluation::triangles::ExactGroup<'a>, Option<Instant>),
}
struct EngineMode<'a> {
    continuous: Option<ContinuousContext>,
    prepare_detector: Evaluator<'a>,
    parameters: SearchParameters<'a>,
    resume: Option<ResumeHooks<'a>>,
    manual_minutes:Option<&'a mut Option<ContinuousSelectedMinutes>>,
    // A scoped unit-test probe, never compiled into the native runtime or DTOs.
    #[cfg(test)]
    manual_capture_observer:Option<&'a mut dyn FnMut(usize,usize,Instant)>,
}

/// Continuous-only private recovery. Callback MUST durably commit/ack before
/// returning. Maintenance drain does not pause admitted work; `pause` is only an
/// explicit process-shutdown boundary. Original wall deadline belongs to runtime.
pub fn search_continuous_resumable(
    spec: &StudyRequest,
    input: &StudyInput,
    context: ContinuousContext,
    limits: &StudyLimits,
    control: ContinuousSearchControl<'_>,
    progress: impl FnMut(StudyUpdate),
    checkpoint: impl FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
) -> Result<ContinuousSearchExit, StudyError> {
    search_continuous_with_parameters(spec, input, context, limits, control, progress, checkpoint, SearchParameters::Numeric(None), None, None)
}

#[allow(clippy::too_many_arguments)]
pub fn search_continuous_budgeted(
    spec: &StudyRequest, input: &StudyInput, context: ContinuousContext, limits: &StudyLimits,
    control: ContinuousSearchControl<'_>, pair: &crate::continuous::PairAdmission<'_>,
    progress: impl FnMut(StudyUpdate),
    checkpoint: impl FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
) -> Result<ContinuousSearchExit, StudyError> {
    search_continuous_with_parameters(spec, input, context, limits, control, progress, checkpoint, SearchParameters::Numeric(None), Some(pair), None)
}

#[allow(clippy::too_many_arguments)]
pub fn search_continuous_packets(
    spec: &StudyRequest, input: &StudyInput, context: ContinuousContext, limits: &StudyLimits,
    control: ContinuousSearchControl<'_>, packet: &PacketAdmission<'_>,
    extra_worker: &crate::continuous::PairAdmission<'_>, progress: impl FnMut(StudyUpdate),
    checkpoint: impl FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
) -> Result<ContinuousSearchExit, StudyError> {
    search_continuous_with_parameters(spec, input, context, limits, control, progress, checkpoint,
        SearchParameters::Numeric(None), Some(extra_worker), Some(packet))
}

#[cfg(feature = "replay-test-support")]
pub(crate) fn search_fixture_resumable(
    spec: &StudyRequest,
    input: &StudyInput,
    context: ContinuousContext,
    limits: &StudyLimits,
    control: ContinuousSearchControl<'_>,
    progress: impl FnMut(StudyUpdate),
    checkpoint: impl FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
) -> Result<ContinuousSearchExit, StudyError> {
    search_continuous_with_parameters(spec, input, context, limits, control, progress, checkpoint, SearchParameters::Fixture, None, None)
}

#[allow(clippy::too_many_arguments)]
fn search_continuous_with_parameters(
    spec: &StudyRequest,
    input: &StudyInput,
    context: ContinuousContext,
    limits: &StudyLimits,
    control: ContinuousSearchControl<'_>,
    progress: impl FnMut(StudyUpdate),
    mut checkpoint: impl FnMut(&ContinuousCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
    parameters: SearchParameters<'_>,
    pair: Option<&crate::continuous::PairAdmission<'_>>,
    packet: Option<&PacketAdmission<'_>>,
) -> Result<ContinuousSearchExit, StudyError> {
    let cancel = control.cancel;
    run_engine(
        spec,
        input,
        limits,
        cancel,
        progress,
        EngineMode {
            continuous: Some(context),
            prepare_detector: Evaluator::Bars(prepare_spike),
            parameters,
            manual_minutes:None,
            #[cfg(test)] manual_capture_observer:None,
            resume: Some(ResumeHooks {
                packet,
                pair,
                control: control.into(),
                checkpoint: &mut checkpoint,
            }),
        },
    )
}

/// Manual science stays in evaluate_group/evaluate_manual_with_minutes. A
/// checkpoint callback must durably commit/ack the whole payload before returning
/// Continue/Suspend; failure is fatal, never a successful pause. Each call owns
/// only its current frontier, incumbent and matching original scalar ledger.
pub struct ManualNumericModule {
    pub parameters: ManualParameterContract,
    pub prepare_detector: PrepareDetector,
}

impl ManualNumericModule {
    pub const SPIKE: Self = Self {
        parameters: ManualParameterContract {
            algorithm_id: setups_domain::SPIKE_ALGORITHM_ID,
            algorithm_version: setups_domain::SPIKE_ALGORITHM_VERSION,
            fields: setups_domain::parameter_metadata::SPIKE_PARAMETERS.fields,
            validate_candidate: |params| parse_params(setups_domain::SPIKE_ALGORITHM_ID, params).map(|_| ()),
            max_warmup_minutes: crate::validation::spike_max_warmup_minutes,
        },
        prepare_detector: prepare_spike,
    };

    pub const SPIKE_DROP: Self = Self {
        parameters: ManualParameterContract {
            algorithm_id: setups_domain::SPIKE_DROP_ALGORITHM_ID,
            algorithm_version: setups_domain::SPIKE_DROP_ALGORITHM_VERSION,
            fields: setups_domain::parameter_metadata::SPIKE_DROP_PARAMETERS.fields,
            validate_candidate: |params| parse_params(setups_domain::SPIKE_DROP_ALGORITHM_ID, params).map(|_| ()),
            max_warmup_minutes: crate::validation::spike_max_warmup_minutes,
        },
        prepare_detector: prepare_spike,
    };
}

pub fn search_manual_resumable(
    spec: &StudyRequest,
    input: &StudyInput,
    limits: &StudyLimits,
    control: ManualSearchControl<'_>,
    progress: impl FnMut(StudyUpdate),
    checkpoint: impl FnMut(&ManualCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
) -> Result<ManualSearchExit, StudyError> {
    search_manual_with_detector(spec, input, limits, control, progress, checkpoint, prepare_spike, None, None)
}

pub fn search_registered_manual(
    spec: &StudyRequest, input: &StudyInput, limits: &StudyLimits, control: ManualSearchControl<'_>,
    progress: impl FnMut(StudyUpdate),
    checkpoint: impl FnMut(&ManualCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
    module: &ManualNumericModule,
) -> Result<ManualSearchExit, StudyError> {
    search_manual_with_detector(spec, input, limits, control, progress, checkpoint, module.prepare_detector, Some(&module.parameters), None)
}

pub fn search_manual_budgeted(
    spec: &StudyRequest, input: &StudyInput, limits: &StudyLimits, control: ManualSearchControl<'_>,
    progress: impl FnMut(StudyUpdate),
    checkpoint: impl FnMut(&ManualCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
    module: Option<&ManualNumericModule>, packet: &PacketAdmission<'_>,
) -> Result<ManualSearchExit, StudyError> {
    let detector: PrepareDetector = match module { Some(m) => m.prepare_detector, None => prepare_spike };
    search_manual_with_detector(spec, input, limits, control, progress, checkpoint, detector,
        module.map(|m| &m.parameters), Some(packet))
}

fn search_manual_with_detector(
    spec: &StudyRequest,
    input: &StudyInput,
    limits: &StudyLimits,
    control: ManualSearchControl<'_>,
    progress: impl FnMut(StudyUpdate),
    mut checkpoint: impl FnMut(&ManualCheckpointInfo, &[u8]) -> Result<CheckpointAction, StudyError>,
    prepare_detector: PrepareDetector,
    parameters: Option<&ManualParameterContract>,
    packet: Option<&PacketAdmission<'_>>,
) -> Result<ManualSearchExit, StudyError> {
    let observation_cutoff = manual_forecast_observation_cutoff(spec, input)?;
    let cancel = control.cancel;
    let mut minutes = None;
    let exit = run_engine(spec, input, limits, cancel, progress, EngineMode {
        continuous: None,
        prepare_detector: Evaluator::Bars(prepare_detector),
        parameters: SearchParameters::Numeric(parameters),
        resume: Some(ResumeHooks { packet, pair: None, control: control.into(), checkpoint: &mut checkpoint }),
        manual_minutes: Some(&mut minutes),
        #[cfg(test)] manual_capture_observer: None,
    })?;
    Ok(match exit {
        ContinuousSearchExit::Completed(outcome) => ManualSearchExit::Completed {
            outcome,
            original_archive: minutes.map(|minutes| ManualOriginalArchive { observation_cutoff, minutes }),
        },
        ContinuousSearchExit::Suspended(info) => ManualSearchExit::Suspended(info),
    })
}

pub(crate) fn run_triangles(
    spec: &StudyRequest, input: &StudyInput, limits: &StudyLimits, control: ManualSearchControl<'_>,
    checkpoint: Option<&mut CheckpointCallback<'_>>, packet: Option<&PacketAdmission<'_>>,
    progress: impl FnMut(StudyUpdate), start: Instant, evaluate: &crate::evaluation::triangles::ExactGroup<'_>,
) -> Result<ManualSearchExit, StudyError> {
    let cancel = control.cancel;
    let parameters = triangle_parameters(spec);
    let resume = checkpoint.map(|checkpoint| ResumeHooks { packet, pair: None, control: control.into(), checkpoint });
    let mut minutes = None;
    let cutoff = if resume.is_some() { Some(manual_forecast_observation_cutoff(spec,input)?) } else { None };
    match run_engine(spec,input,limits,cancel,progress,EngineMode {
        continuous: None, resume, manual_minutes: cutoff.map(|_| &mut minutes),
        prepare_detector: Evaluator::Triangles(start,evaluate,None), parameters,
        #[cfg(test)] manual_capture_observer: None,
    })? {
        ContinuousSearchExit::Completed(outcome) => Ok(ManualSearchExit::Completed {
            outcome, original_archive: cutoff.zip(minutes).map(|(observation_cutoff, minutes)| ManualOriginalArchive { observation_cutoff, minutes }),
        }),
        ContinuousSearchExit::Suspended(info) => Ok(ManualSearchExit::Suspended(info)),
    }
}

pub(crate) fn run_directional_continuous(
    spec: &StudyRequest, input: &StudyInput, limits: &StudyLimits, control: ContinuousSearchControl<'_>,
    context: ContinuousContext, start: Instant, deadline: Instant,
    checkpoint: &mut CheckpointCallback<'_>, packet: &PacketAdmission<'_>,
    evaluate: &crate::evaluation::triangles::ExactGroup<'_>,
) -> Result<ContinuousSearchExit, StudyError> {
    let cancel = control.cancel;
    let resume = ResumeHooks { packet: Some(packet), pair: None, control: control.into(), checkpoint };
    run_engine(spec, input, limits, cancel, |_| {}, EngineMode {
        continuous: Some(context), resume: Some(resume), manual_minutes: None,
        prepare_detector: Evaluator::Triangles(start, evaluate, Some(deadline)),
        parameters: directional_parameters(spec),
        #[cfg(test)] manual_capture_observer: None,
    })
}

fn reject_directional_execution(spec: &StudyRequest) -> Result<(), StudyError> {
    if spec.algorithm_id == DirectionalTrianglesParams::<true>::IDENTITY.algorithm_id
        || spec.algorithm_id == DirectionalTrianglesParams::<false>::IDENTITY.algorithm_id
    {
        return Err(invalid("directional triangle execution unavailable"));
    }
    Ok(())
}

fn run_engine(
    spec: &StudyRequest,
    input: &StudyInput,
    limits: &StudyLimits,
    cancel: &CancelToken,
    mut progress: impl FnMut(StudyUpdate),
    mut mode: EngineMode<'_>,
) -> Result<ContinuousSearchExit, StudyError> {
    let continuous = mode.continuous;
    let prepare_detector = mode.prepare_detector;
    let parameters = mode.parameters;
    if parameters.triangle_side().is_none() {
        reject_directional_execution(spec)?;
    }
    match (continuous, parameters) {
        (Some(context), SearchParameters::Directional(side) | SearchParameters::Geometry(side)) if side == spec.direction
            && matches!(prepare_detector, Evaluator::Triangles(_, _, Some(_)))
            && mode.resume.is_some() && mode.manual_minutes.is_none() =>
                continuous::validate_continuous_context(spec, context)?,
        (None, SearchParameters::Directional(side) | SearchParameters::Geometry(side)) if matches!(prepare_detector, Evaluator::Triangles(..))
            && mode.resume.is_some() == mode.manual_minutes.is_some() && side == spec.direction => (),
        #[cfg(feature = "replay-test-support")]
        (Some(context), SearchParameters::Fixture) => crate::continuous::fixture::validate_search(spec, context, input)?,
        (None, SearchParameters::Triangles) if matches!(prepare_detector, Evaluator::Triangles(..))
            && spec.algorithm_id == TRIANGLES_IDENTITY.algorithm_id && spec.algorithm_version == TRIANGLES_IDENTITY.version
            && mode.manual_minutes.is_some() == mode.resume.is_some() => (),
        (_, SearchParameters::Triangles | SearchParameters::Directional(_) | SearchParameters::Geometry(_)) => return Err(invalid("triangle search execution unavailable")),
        (Some(context), SearchParameters::Numeric(_)) => validate_continuous_request(spec, context)?,
        (None, SearchParameters::Numeric(Some(module))) => { module.required_input_bounds(spec)?; }
        (None, SearchParameters::Numeric(None)) => validate_request(spec, &default_parameter_descriptors(&spec.algorithm_id)?)?,
        #[cfg(feature = "replay-test-support")]
        (None, SearchParameters::Fixture) => return Err(invalid("fixture requires continuous mode")),
    }
    let forecast_cutoff = if spec.forecast.is_some() {
        Some(match continuous {
            Some(context) => context.observation_cutoff,
            None => crate::evaluation::manual_forecast_observation_cutoff(spec,input)?,
        })
    } else { None };
    validate_limits(limits)?;
    let domain_values: usize = spec
        .algorithm_search
        .values()
        .chain(spec.analytics_search.values())
        .map(Vec::len)
        .sum();
    limit("domain_values", domain_values, limits.max_domain_values)?;
    let serialized_bytes = serde_json::to_vec(spec)
        .map_err(|error| invalid(error.to_string()))?
        .len();
    let manual_archive_bytes = if mode.manual_minutes.is_some() {
        crate::continuous::SelectedMinuteCapture::manual_budget_bytes(spec,limits.max_setups_per_candidate.min(100_000))?
    } else { 0 };
    // Include bounded search identities/coordinates plus a retained incumbent
    // matrix in the working reservation, before allocating a Rayon pool.
    let search_bytes = serialized_bytes
        .saturating_mul(4)
        .saturating_add(limits.cpu_threads * (512 * 1024 + 16 * 1024))
        .saturating_add(spec.max_trials.saturating_mul(
            2048 + (spec.algorithm_search.len() + spec.analytics_search.len()) * 16,
        ))
        .saturating_add(
            spec.tp_levels.len()
                * spec.sl_levels.len()
                * std::mem::size_of::<MatrixCell>()
                * (limits.batch_size + 2),
        )
        // The current incumbent's scalar vector plus one temporary promotion
        // capture/encode reservation. No input/setup references or trial cache.
        .saturating_add(manual_archive_bytes.saturating_mul(2));
    limit(
        "search_working_bytes",
        search_bytes,
        limits.max_working_bytes,
    )?;
    let start = match prepare_detector {
        Evaluator::Triangles(start, ..) => start,
        Evaluator::Bars(_) => Instant::now(),
    };
    let manual_identity = if continuous.is_none() && mode.resume.is_some() {
        Some(ManualCheckpointIdentity {
            snapshot_hash: &input.snapshot_hash,
            captured_at: &input.captured_at,
            observation_cutoff: manual_forecast_observation_cutoff(spec, input)?,
        })
    } else { None };
    let restored = if let Some(hooks) = &mode.resume {
        if hooks.control.remaining_budget > Duration::from_secs(spec.max_seconds)
            || hooks.control.max_checkpoint_bytes == 0
        {
            return Err(checkpoint_error("invalid remaining/checkpoint budget"));
        }
        hooks
            .control
            .resume_checkpoint
            .map(|bytes| {
                if let Some(context) = continuous {
                    decode_checkpoint(bytes, spec, input, context, limits, hooks.control.max_checkpoint_bytes, parameters)
                } else {
                    let state = decode_manual_checkpoint(bytes, spec, manual_identity.unwrap(), limits, hooks.control.max_checkpoint_bytes, parameters)?;
                    if let Some(minutes) = mode.manual_minutes.as_deref_mut() {
                        *minutes = state.original_archive.map(|archive| archive.minutes);
                    }
                    Ok(state.state)
                }
            })
            .transpose()?
    } else {
        None
    };
    let (
        mut search,
        mut snapshot,
        mut best,
        mut baseline,
        mut baseline_infeasible,
        mut submitted,
        mut sequence,
        elapsed_before,
        prior_passes,
    ) = match restored {
        Some(state) => (
            state.search,
            state.progress,
            state.best,
            state.baseline,
            state.baseline_infeasible,
            state.submitted,
            state.sequence,
            Duration::from_nanos(state.elapsed_nanos),
            state.detector_passes,
        ),
        None => (
            Search::with_scope(spec, mode.resume.is_some() || matches!(prepare_detector, Evaluator::Triangles(..)), parameters, continuous.is_some())?,
            StudyProgress {
                phase: StudyPhase::Initial,
                evaluated_candidates: 0,
                scorable_candidates: 0,
                max_trials: spec.max_trials,
                elapsed_seconds: 0.0,
                best_score: None,
            },
            None,
            None,
            false,
            0,
            0,
            Duration::ZERO,
            0,
        ),
    };
    // Manual acquisition consumes active budget too. A caller cannot reset
    // checkpointed compute by accidentally passing a fresh full budget.
    let elapsed_before = if manual_identity.is_some() {
        elapsed_before.max(Duration::from_secs(spec.max_seconds).saturating_sub(
            mode.resume.as_ref().unwrap().control.remaining_budget,
        ))
    } else { elapsed_before };
    let remaining_budget = mode.resume.as_ref().map_or(Duration::from_secs(spec.max_seconds), |h| {
        if manual_identity.is_some() {
            h.control.remaining_budget.min(Duration::from_secs(spec.max_seconds).saturating_sub(elapsed_before))
        } else { h.control.remaining_budget }
    });
    // Include time spent restoring the exact projection in the original wall budget.
    let deadline = match prepare_detector {
        Evaluator::Triangles(_, _, Some(end)) => end.min(start + remaining_budget),
        _ => start + remaining_budget,
    };
    let elapsed_before = if matches!(prepare_detector, Evaluator::Triangles(_, _, Some(_))) {
        elapsed_before.max(Duration::from_secs(spec.max_seconds).saturating_sub(deadline.saturating_duration_since(start)))
    } else { elapsed_before };
    snapshot.elapsed_seconds = elapsed_before.as_secs_f64();
    let elapsed = || elapsed_before.saturating_add(start.elapsed());
    let passes = AtomicUsize::new(prior_passes);
    let control = Control {
        cancel,
        deadline,
        detector_passes: &passes,
    };
    progress(StudyUpdate {
        progress: snapshot.clone(),
        incumbent: None,
        event: None,
    });
    let stats = if matches!(prepare_detector,Evaluator::Triangles(..)) || mode.resume.is_some() && control.stopped() {
        None
    } else {
        validate_input(spec, input, limits, cancel)?
    };
    if let Some(context) = continuous {
        crate::continuous::validate_frozen_cutoff(input, context, cancel)?;
    }
    let mut pool: Option<rayon::ThreadPool> = None;
    if let Some(hooks) = &mut mode.resume {
        if hooks.control.resume_checkpoint.is_none() {
            snapshot.elapsed_seconds = elapsed().as_secs_f64();
            let info = ContinuousCheckpointInfo {
                sequence,
                progress: snapshot.clone(),
            };
            let bytes = encode_engine_checkpoint(
                &search,
                spec,
                parameters,
                input,
                continuous,
                manual_identity,
                mode.manual_minutes.as_deref().and_then(Option::as_ref),
                limits,
                &info,
                &best,
                &baseline,
                baseline_infeasible,
                submitted,
                elapsed(),
                passes.load(Ordering::Relaxed),
                hooks.control.max_checkpoint_bytes,
            )?;
            let action = (hooks.checkpoint)(&info, &bytes)?;
            if !cancel.is_cancelled()
                && !control.stopped()
                && (action == CheckpointAction::Suspend || hooks.control.pause.is_cancelled())
            {
                return Ok(ContinuousSearchExit::Suspended(info));
            }
        } else if hooks.control.pause.is_cancelled() && !cancel.is_cancelled() && !control.stopped()
        {
            return Ok(ContinuousSearchExit::Suspended(ContinuousCheckpointInfo {
                sequence,
                progress: snapshot.clone(),
            }));
        }
    }
    let reason = 'search: loop {
        if cancel.is_cancelled() {
            break TerminationReason::Cancelled;
        }
        if control.stopped() || stats.is_none() && matches!(prepare_detector,Evaluator::Bars(_)) {
            break TerminationReason::TimeBudget;
        }
        if snapshot.evaluated_candidates >= spec.max_trials {
            break TerminationReason::TrialBudget;
        }
        // Catch a user pause racing the preceding callback's return before
        // admitting another batch. This state is already durably acknowledged;
        // no proposals/seen identities have been consumed at this boundary.
        if continuous.is_none()
            && mode.resume.as_ref().is_some_and(|hooks| hooks.control.pause.is_cancelled())
        {
            return Ok(ContinuousSearchExit::Suspended(ContinuousCheckpointInfo {
                sequence, progress: snapshot.clone(),
            }));
        }
        let available = limits
            .batch_size
            .min(spec.max_trials - snapshot.evaluated_candidates);
        let admission = mode.resume.as_ref().and_then(|hooks| hooks.packet);
        let grant = if let Some(admit) = admission {
            let wanted = available.min(limits.cpu_threads);
            let result = admit(wanted, limits.max_working_bytes, control.deadline);
            if cancel.is_cancelled() { break TerminationReason::Cancelled; }
            if control.stopped() { break TerminationReason::TimeBudget; }
            if mode.resume.as_ref().unwrap().control.pause.is_cancelled() {
                return Ok(ContinuousSearchExit::Suspended(ContinuousCheckpointInfo {
                    sequence, progress: snapshot.clone(),
                }));
            }
            Some(result.filter(|(n, _)| (1..=wanted).contains(n))
                .ok_or_else(|| StudyError::Execution("invalid search packet grant".into()))?)
        } else { None };
        let width = grant.as_ref().map_or(limits.cpu_threads, |(threads, _)| *threads);
        if pool.as_ref().is_none_or(|p| p.current_num_threads() != width) {
            pool = Some(rayon::ThreadPoolBuilder::new().num_threads(width).stack_size(512 * 1024)
                .build().map_err(|error| StudyError::Execution(error.to_string()))?);
        }
        let mut batch = Vec::with_capacity(available);
        for _ in 0..available {
            if control.stopped() {
                break;
            }
            match search.next_controlled(|| control.stopped(), parameters)? {
                Some(proposal) => batch.push(proposal),
                None => break,
            }
        }
        if batch.is_empty() {
            break if cancel.is_cancelled() {
                TerminationReason::Cancelled
            } else if control.stopped() {
                TerminationReason::TimeBudget
            } else {
                TerminationReason::SpaceExhausted
            };
        }
        snapshot.phase = batch[0].phase;
        snapshot.elapsed_seconds = elapsed().as_secs_f64();
        progress(StudyUpdate {
            progress: snapshot.clone(),
            incumbent: None,
            event: None,
        });
        let mut groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (index, proposal) in batch.iter().enumerate() {
            let key = serde_json::to_string(&proposal.candidate.params)
                .map_err(|error| invalid(error.to_string()))?;
            groups.entry(key).or_default().push(index);
        }
        let groups: Vec<_> = groups.into_values().collect();
        let mut worker_limits = limits.clone();
        worker_limits.max_working_bytes =
            (limits.max_working_bytes - search_bytes) / groups.len().min(limits.cpu_threads).max(1);
        let pair = mode.resume.as_ref().and_then(|hooks| hooks.pair);
        let results: Vec<PacketEvaluation> = pool.as_ref().unwrap().install(|| {
            groups
                .par_iter()
                .map(|indexes| {
                    let candidates: Vec<_> = indexes
                        .iter()
                        .map(|&index| &batch[index].candidate)
                        .collect();
                    let evaluated = if let Some(context) = continuous.filter(|_| matches!(prepare_detector, Evaluator::Bars(_))) {
                        let mut continuous_limits = worker_limits.clone();
                        let retained_matrices = candidates.len().saturating_sub(1)
                            * spec.tp_levels.len()
                            * spec.sl_levels.len()
                            * std::mem::size_of::<MatrixCell>();
                        continuous_limits.max_working_bytes = worker_limits
                            .max_working_bytes
                            .saturating_sub(retained_matrices);
                        let raw = match match parameters {
                            SearchParameters::Triangles | SearchParameters::Directional(_) | SearchParameters::Geometry(_) => Err(invalid("triangle search execution unavailable")),
                            SearchParameters::Numeric(_) => crate::continuous::materialize_inner(
                                spec, input, candidates[0], context, &continuous_limits,
                                stats.as_ref().expect("validated stats"), &control, pair,
                            ).map(|result| result.map(ContinuousBatch::Numeric)),
                            #[cfg(feature = "replay-test-support")]
                            SearchParameters::Fixture => crate::continuous::fixture::search_materialize(
                                spec, input, candidates[0], context, &continuous_limits, &control,
                            ).map(|result| result.map(ContinuousBatch::Fixture)),
                        } {
                            // This raw-set bound is independent of analytics. Only
                            // proposals sharing this detector pass are infeasible;
                            // every other error, and final materialization, stays fatal.
                            Err(StudyError::ResourceLimit { resource, limit, requested })
                                if resource == "setups_per_candidate" => {
                                return Ok(indexes.iter().map(|&index| (
                                    index, TrialEvaluation::SetupLimitExceeded { limit, requested },
                                )).collect());
                            }
                            result => result?,
                        };
                        match raw {
                            None => vec![None; candidates.len()],
                            Some(raw) => {
                                let mut evaluations = Vec::with_capacity(candidates.len());
                                limit(
                                    "continuous_packet_bytes",
                                    candidates.len()
                                        * spec.tp_levels.len()
                                        * spec.sl_levels.len()
                                        * std::mem::size_of::<MatrixCell>(),
                                    worker_limits.max_working_bytes,
                                )?;
                                for candidate in &candidates {
                                    evaluations.push(
                                        match &raw {
                                            ContinuousBatch::Numeric(raw) => crate::continuous::analyze_inner(
                                                spec, input, raw, candidate, &continuous_limits, &control),
                                            #[cfg(feature = "replay-test-support")]
                                            ContinuousBatch::Fixture(raw) => crate::continuous::fixture::analyze(
                                                spec, input, raw, candidate, &continuous_limits, &control),
                                        }?
                                        .map(|result| result.evaluation),
                                    );
                                }
                                evaluations
                            }
                        }
                    } else if let Evaluator::Bars(prepare_detector) = prepare_detector {
                        evaluate_group(
                            spec,
                            input,
                            &candidates,
                            &worker_limits,
                            stats.as_ref().expect("validated stats"),
                            &control,
                            prepare_detector,
                        )?
                    } else {
                        let Evaluator::Triangles(_, evaluate, _) = prepare_detector else { unreachable!() };
                        match evaluate(&candidates,&worker_limits,&control,None) {
                            Err(StudyError::ResourceLimit { resource, limit, requested }) if resource == "setups_per_candidate" => {
                                return Ok(indexes.iter().map(|&index| (index,TrialEvaluation::SetupLimitExceeded {limit,requested})).collect());
                            }
                            result => result?,
                        }
                    };
                    Ok(indexes.iter().copied().zip(evaluated).map(|(index, value)| {
                        (index, value.map_or(TrialEvaluation::Interrupted, TrialEvaluation::Evaluated))
                    }).collect())
                })
                .collect()
        });
        let mut completed = Vec::new();
        for result in results {
            completed.extend(result?);
        }
        completed.sort_by_key(|(index, _)| *index);
        let mut interrupted = false;
        for (index, evaluation) in completed {
            let trial = submitted + index;
            let evaluation = match evaluation {
                TrialEvaluation::Interrupted => {
                    interrupted = true;
                    continue;
                }
                TrialEvaluation::SetupLimitExceeded { limit, requested } => {
                    // A completed feasibility decision consumes this proposal once,
                    // without a fabricated matrix/baseline or a scorable record.
                    snapshot.evaluated_candidates += 1;
                    if trial == 0 { baseline_infeasible = true; }
                    search.observe(&batch[index], None, trial);
                    snapshot.elapsed_seconds = elapsed().as_secs_f64();
                    progress(StudyUpdate {
                        progress: snapshot.clone(),
                        incumbent: None,
                        event: Some(StudyEvent {
                            at: chrono::Utc::now().to_rfc3339(),
                            kind: "candidate_infeasible".into(),
                            message: format!("Кандидат trial={trial} непригоден: setups_per_candidate requested={requested}, limit={limit}."),
                        }),
                    });
                    continue;
                }
                TrialEvaluation::Evaluated(evaluation) => evaluation,
            };
            if trial == 0 {
                baseline = Some(evaluation.summary.clone());
            }
            snapshot.evaluated_candidates += 1;
            if evaluation.summary.score.is_some() {
                snapshot.scorable_candidates += 1;
            }
            search.observe(&batch[index], evaluation.summary.score, trial);
            let improves = evaluation
                .summary
                .score
                .is_some_and(|score| (continuous.is_some() || spec.trend_mode.is_mean() || score > spec.min_forecast_expectancy)
                    && best.as_ref().is_none_or(|old| score > old.score));
            let incumbent = if improves {
                if let Some(archive)=mode.manual_minutes.as_deref_mut() {
                    let pair=if spec.forecast.is_some() {
                        select_robust_cell_for_mode(&evaluation.matrix,&spec.tp_levels,&spec.sl_levels,spec.min_closed_per_cell,spec.trend_mode)
                    }else{select_robust_cell(&evaluation.matrix,&spec.tp_levels,&spec.sl_levels,spec.min_closed_per_cell)}?;
                    let captured=if let Some(pair)=pair {
                        let mut promotion_limits=limits.clone();
                        // The evaluator charges its collector itself. Reuse the
                        // temporary allowance already held in search_bytes;
                        // the incumbent reservation remains unavailable to it.
                        promotion_limits.max_working_bytes=limits.max_working_bytes
                            .checked_sub(search_bytes)
                            .and_then(|remaining|remaining.checked_add(manual_archive_bytes))
                            .ok_or_else(||StudyError::Execution("manual promotion working reservation is inconsistent".into()))?;
                        #[cfg(test)]
                        let mut closed=0;
                        #[cfg(test)]
                        let mut observe=|| {
                            closed+=1;
                            if let Some(observer)=mode.manual_capture_observer.as_deref_mut() {
                                observer(trial,closed,control.deadline);
                            }
                        };
                        let Some((verified,minutes))=crate::evaluation::evaluate_manual_with_minutes(
                            spec,ContinuousCaptureCell{tp_pct:pair.tp_pct,sl_pct:pair.sl_pct},
                            evaluation.summary.setup_count,&promotion_limits,&control,
                            |minutes| match prepare_detector {
                                Evaluator::Bars(prepare) => crate::evaluation::evaluate_group_inner(
                                    spec,input,&[&batch[index].candidate],&promotion_limits,stats.as_ref().expect("validated stats"),
                                    &control,Some(minutes),prepare,
                                    #[cfg(test)] Some(&mut observe),
                                ),
                                Evaluator::Triangles(_, evaluate, _) => evaluate(
                                    &[&batch[index].candidate],&promotion_limits,&control,Some(minutes),
                                ),
                            },
                        )? else {interrupted=true;continue;};
                        if verified!=evaluation {return Err(StudyError::Execution("manual incumbent capture differs from completed candidate".into()));}
                        Some(minutes)
                    }else if matches!(prepare_detector,Evaluator::Triangles(..)) {
                        return Err(StudyError::Execution("triangle winner missing selected cell".into()));
                    }else{None};
                    if control.stopped() {interrupted=true;continue;}
                    *archive=captured;
                }
                best = Some(make_best(
                    spec,
                    input,
                    &batch[index].candidate,
                    evaluation,
                    trial,
                    continuous.is_some(),
                    forecast_cutoff,
                ));
                best.clone()
            } else {
                None
            };
            snapshot.best_score = best.as_ref().map(|value| value.score);
            snapshot.elapsed_seconds = elapsed().as_secs_f64();
            progress(StudyUpdate {
                progress: snapshot.clone(),
                incumbent,
                event: None,
            });
        }
        drop(grant);
        submitted += batch.len();
        if interrupted {
            break 'search if cancel.is_cancelled() {
                TerminationReason::Cancelled
            } else {
                TerminationReason::TimeBudget
            };
        }
        // NO checkpoint after an interrupted/partially observed batch: Search
        // has already removed pending proposals/inserted seen identities.
        if let Some(hooks) = &mut mode.resume {
            sequence += 1;
            snapshot.elapsed_seconds = elapsed().as_secs_f64();
            let info = ContinuousCheckpointInfo {
                sequence,
                progress: snapshot.clone(),
            };
            let bytes = encode_engine_checkpoint(
                &search,
                spec,
                parameters,
                input,
                continuous,
                manual_identity,
                mode.manual_minutes.as_deref().and_then(Option::as_ref),
                limits,
                &info,
                &best,
                &baseline,
                baseline_infeasible,
                submitted,
                elapsed(),
                passes.load(Ordering::Relaxed),
                hooks.control.max_checkpoint_bytes,
            )?;
            let action = (hooks.checkpoint)(&info, &bytes)?;
            if !cancel.is_cancelled()
                && !control.stopped()
                // A finished manual trial budget wins the user-pause race.
                && (continuous.is_some() || snapshot.evaluated_candidates < spec.max_trials)
                && (action == CheckpointAction::Suspend || hooks.control.pause.is_cancelled())
            {
                return Ok(ContinuousSearchExit::Suspended(info));
            }
        }
    };
    snapshot.phase = StudyPhase::Cleanup;
    snapshot.elapsed_seconds = elapsed().as_secs_f64();
    finalize_best(spec, &search, &snapshot, &mut best, reason);
    let event = (search.invalid > 0).then(|| StudyEvent {
        at: chrono::Utc::now().to_rfc3339(),
        kind: "invalid_combinations".into(),
        message: format!(
            "Пропущено {} предложений с некорректными сочетаниями параметров.",
            search.invalid
        ),
    });
    progress(StudyUpdate {
        progress: snapshot.clone(),
        incumbent: None,
        event,
    });
    Ok(ContinuousSearchExit::Completed(StudyOutcome {
        progress: snapshot,
        best,
        reason,
        baseline,
        invalid_proposals: search.invalid,
        detector_passes: passes.load(Ordering::Relaxed),
    }))
}

fn finalize_best(spec: &StudyRequest, search: &Search, snapshot: &StudyProgress,
    best: &mut Option<StudyBest>, reason: TerminationReason) {
    if let Some(best) = best {
        best.partial = reason == TerminationReason::Cancelled;
        best.conclusions = search.conclusions(snapshot.evaluated_candidates);
        let threshold =
            if spec.min_setups_per_day != 0.0 && !(1e-6..1e9).contains(&spec.min_setups_per_day) {
                format!("{:.6e}", spec.min_setups_per_day)
            } else {
                spec.min_setups_per_day.to_string()
            };
        best.conclusions.insert(1, format!(
            "Допущено после фильтров {} сетапов за {:.6} суток: {:.6} сетапов/сутки; порог {}, требуется не менее {} сетапов.",
            best.support.selected_setup_count, (spec.to_unix - spec.from_unix) as f64 / 86400.0,
            best.support.avg_setups_per_day.expect("new completed summary has frequency"), threshold,
            best.support.required_setup_count.expect("a qualified winner has a representable required count")
        ));
        best.conclusions.truncate(6);
    }
}

fn checkpoint_error(message: impl std::fmt::Display) -> StudyError {
    StudyError::InvalidInput(format!("continuous checkpoint: {message}"))
}
fn validate_limits(limits: &StudyLimits) -> Result<(), StudyError> {
    if limits.cpu_threads == 0 || limits.cpu_threads > 64
        || limits.batch_size == 0 || limits.batch_size > 64
        || limits.max_setups_per_candidate == 0 || limits.max_working_bytes == 0
        || limits.max_snapshot_bytes == 0
    { return Err(invalid("invalid execution limits")); }
    Ok(())
}
fn is_false(value: &bool) -> bool { !value }

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint<S> {
    version: u32,
    optimizer_version: String,
    rng_version: String,
    word_bits: u32,
    request_hash: String,
    input_hash: String,
    captured_at: String,
    observation_cutoff: i64,
    execution_limits: [usize; 6],
    sequence: u64,
    submitted: usize,
    progress: StudyProgress,
    best: Option<StudyBest>,
    baseline: Option<TrialSummary>,
    #[serde(default, skip_serializing_if = "is_false")]
    baseline_infeasible: bool,
    detector_passes: usize,
    elapsed_nanos: u64,
    search: S,
}
fn execution_limits(limits: &StudyLimits) -> [usize; 6] {
    [
        limits.cpu_threads,
        limits.batch_size,
        limits.max_snapshot_bytes,
        limits.max_working_bytes,
        limits.max_setups_per_candidate,
        limits.max_domain_values,
    ]
}
fn request_hash(spec: &StudyRequest, parameters: SearchParameters<'_>) -> Result<String, StudyError> {
    use sha2::{Digest, Sha256};
    let bytes = match parameters {
        SearchParameters::Directional(side) | SearchParameters::Geometry(side) => {
            let identity = parameters.contract().0;
            if spec.direction != side || spec.algorithm_id != identity.algorithm_id || spec.algorithm_version != identity.version {
                return Err(invalid("incompatible directional triangle checkpoint identity"));
            }
            serde_json::to_vec(&(manual_kind(parameters), spec))
        }
        SearchParameters::Triangles if spec.algorithm_id != TRIANGLES_IDENTITY.algorithm_id || spec.algorithm_version != TRIANGLES_IDENTITY.version => return Err(invalid("expected triangles@1")),
        SearchParameters::Numeric(_) | SearchParameters::Triangles => {
            reject_directional_execution(spec)?;
            serde_json::to_vec(spec)
        }
        #[cfg(feature = "replay-test-support")]
        SearchParameters::Fixture => {
            let mut value = serde_json::to_value(spec).map_err(checkpoint_error)?;
            value.sort_all_objects();
            serde_json::to_vec(&value)
        }
    }.map_err(checkpoint_error)?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}
fn checkpoint_cap(limits: &StudyLimits, requested: usize) -> usize {
    // Reserve room for decoded collections, encoding, validation and incumbent
    // copies. The frozen input is under its SEPARATE max_snapshot_bytes budget.
    requested.min(limits.max_working_bytes / 32)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManualCheckpoint<S, A> {
    version: u32,
    kind: String,
    state: Checkpoint<S>,
    original_archive: A,
}
#[derive(Serialize)]
struct ManualArchiveRef<'a> {
    observation_cutoff: i64,
    minutes: &'a ContinuousSelectedMinutes,
}

#[allow(clippy::too_many_arguments)]
fn encode_engine_checkpoint(
    search: &Search, spec: &StudyRequest, parameters: SearchParameters<'_>, input: &StudyInput,
    continuous: Option<ContinuousContext>, manual: Option<ManualCheckpointIdentity<'_>>,
    minutes: Option<&ContinuousSelectedMinutes>, limits: &StudyLimits,
    info: &ContinuousCheckpointInfo, best: &Option<StudyBest>, baseline: &Option<TrialSummary>,
    baseline_infeasible: bool, submitted: usize, elapsed: Duration,
    detector_passes: usize, max_bytes: usize,
) -> Result<Vec<u8>, StudyError> {
    if let Some(context) = continuous {
        return encode_checkpoint(search, spec, parameters, input, context, limits, info, best, baseline,
            baseline_infeasible, submitted, elapsed, detector_passes, max_bytes);
    }
    let identity = manual.ok_or_else(|| checkpoint_error("missing manual identity"))?;
    let checkpoint = ManualCheckpoint {
        version: crate::checkpoint::MANUAL_FORMAT_VERSION,
        kind: manual_kind(parameters).into(),
        state: checkpoint_state(search, spec, parameters, identity, OPTIMIZER_VERSION, limits, info,
            best, baseline, baseline_infeasible, submitted, elapsed, detector_passes)?,
        original_archive: minutes.map(|minutes| ManualArchiveRef {
            observation_cutoff: identity.observation_cutoff, minutes,
        }),
    };
    let mut writer = BoundedBytes { bytes: Vec::new(), limit: checkpoint_cap(limits, max_bytes) };
    ciborium::ser::into_writer(&checkpoint, &mut writer).map_err(checkpoint_error)?;
    Ok(writer.bytes)
}

#[allow(clippy::too_many_arguments)]
fn checkpoint_state<'a>(search: &'a Search, spec: &StudyRequest,
    parameters: SearchParameters<'_>,
    identity: ManualCheckpointIdentity<'_>, optimizer_version: &str,
    limits: &StudyLimits, info: &ContinuousCheckpointInfo, best: &Option<StudyBest>,
    baseline: &Option<TrialSummary>, baseline_infeasible: bool, submitted: usize,
    elapsed: Duration, detector_passes: usize,
) -> Result<Checkpoint<&'a Search>, StudyError> {
    Ok(Checkpoint {
        version: crate::checkpoint::FORMAT_VERSION,
        optimizer_version: optimizer_version.into(),
        rng_version: crate::checkpoint::RNG_VERSION.into(),
        word_bits: usize::BITS,
        request_hash: request_hash(spec, parameters)?,
        input_hash: identity.snapshot_hash.into(),
        captured_at: identity.captured_at.into(),
        observation_cutoff: identity.observation_cutoff,
        execution_limits: execution_limits(limits),
        sequence: info.sequence,
        submitted,
        progress: info.progress.clone(),
        best: best.clone(),
        baseline: baseline.clone(),
        baseline_infeasible,
        detector_passes,
        elapsed_nanos: u64::try_from(elapsed.as_nanos()).map_err(checkpoint_error)?,
        search,
    })
}
#[allow(clippy::too_many_arguments)]
fn encode_checkpoint(
    search: &Search,
    spec: &StudyRequest,
    parameters: SearchParameters<'_>,
    input: &StudyInput,
    context: ContinuousContext,
    limits: &StudyLimits,
    info: &ContinuousCheckpointInfo,
    best: &Option<StudyBest>,
    baseline: &Option<TrialSummary>,
    baseline_infeasible: bool,
    submitted: usize,
    elapsed: Duration,
    detector_passes: usize,
    max_bytes: usize,
) -> Result<Vec<u8>, StudyError> {
    let checkpoint = checkpoint_state(search, spec, parameters, ManualCheckpointIdentity {
        snapshot_hash: &input.snapshot_hash, captured_at: &input.captured_at,
        observation_cutoff: context.observation_cutoff,
    }, CONTINUOUS_OPTIMIZER_VERSION, limits, info, best, baseline, baseline_infeasible,
        submitted, elapsed, detector_passes)?;
    let mut writer = BoundedBytes {
        bytes: Vec::new(),
        limit: checkpoint_cap(limits, max_bytes),
    };
    ciborium::ser::into_writer(&checkpoint, &mut writer).map_err(checkpoint_error)?;
    Ok(writer.bytes)
}

fn decode_checkpoint(
    bytes: &[u8],
    spec: &StudyRequest,
    input: &StudyInput,
    context: ContinuousContext,
    limits: &StudyLimits,
    max_bytes: usize,
    parameters: SearchParameters<'_>,
) -> Result<Checkpoint<Search>, StudyError> {
    limit(
        "checkpoint_bytes",
        bytes.len(),
        checkpoint_cap(limits, max_bytes),
    )?;
    let mut reader = std::io::Cursor::new(bytes);
    let state: Checkpoint<Search> =
        ciborium::de::from_reader(&mut reader).map_err(checkpoint_error)?;
    if reader.position() != bytes.len() as u64 {
        return Err(checkpoint_error("trailing checkpoint bytes"));
    }
    validate_checkpoint(&state, spec, ManualCheckpointIdentity {
        snapshot_hash: &input.snapshot_hash, captured_at: &input.captured_at,
        observation_cutoff: context.observation_cutoff,
    }, CONTINUOUS_OPTIMIZER_VERSION, limits, parameters)?;
    Ok(state)
}

fn manual_kind(parameters: SearchParameters<'_>) -> &'static str {
    match parameters {
        SearchParameters::Triangles => "manual/triangles@1/exact-v2/original-v1",
        SearchParameters::Directional(TradeDirection::Long) => "manual/triangles_bullish@1/exact-v2/original-v1",
        SearchParameters::Directional(TradeDirection::Short) => "manual/triangles_bearish@1/exact-v2/original-v1",
        SearchParameters::Geometry(TradeDirection::Long) => "manual/triangles_bullish@2/exact-v2/original-v1",
        SearchParameters::Geometry(TradeDirection::Short) => "manual/triangles_bearish@2/exact-v2/original-v1",
        _ => "manual",
    }
}

/// Continuous storage counts the initial (sequence zero) checkpoint as its first write.
pub fn directional_checkpoint_sequence(bytes: &[u8]) -> Result<u64, StudyError> {
    #[derive(Deserialize)]
    struct Cursor { sequence: u64 }
    let cursor: Cursor = ciborium::de::from_reader(bytes).map_err(checkpoint_error)?;
    Ok(cursor.sequence)
}

/// Compare the storage cursor before run_engine restores and validates the full state.
pub fn triangle_checkpoint_sequence(bytes: &[u8]) -> Result<u64, StudyError> {
    #[derive(Deserialize)]
    struct Envelope { state: Cursor }
    #[derive(Deserialize)]
    struct Cursor { sequence: u64 }
    let envelope: Envelope = ciborium::de::from_reader(bytes).map_err(checkpoint_error)?;
    Ok(envelope.state.sequence)
}

#[cfg(feature = "replay-test-support")]
pub fn triangle_checkpoint_frontier(bytes: &[u8]) -> Result<[u8;32], StudyError> {
    use sha2::{Digest,Sha256};
    let checkpoint: ManualCheckpoint<Search, Option<ManualOriginalArchive>> =
        ciborium::de::from_reader(bytes).map_err(checkpoint_error)?;
    // Includes ordered trial coordinates, pending proposals, seen keys and RNG cursor.
    let mut hash = Sha256::new();
    ciborium::ser::into_writer(&checkpoint.state.search,&mut hash).map_err(checkpoint_error)?;
    Ok(hash.finalize().into())
}

fn decode_manual_checkpoint(bytes: &[u8], spec: &StudyRequest,
    identity: ManualCheckpointIdentity<'_>, limits: &StudyLimits, max_bytes: usize,
    parameters: SearchParameters<'_>,
) -> Result<ManualCheckpoint<Search, Option<ManualOriginalArchive>>, StudyError> {
    if max_bytes == 0 || limits.max_working_bytes == 0 {
        return Err(checkpoint_error("invalid manual checkpoint budget"));
    }
    limit("checkpoint_bytes", bytes.len(), checkpoint_cap(limits, max_bytes))?;
    let mut reader = std::io::Cursor::new(bytes);
    let checkpoint: ManualCheckpoint<Search, Option<ManualOriginalArchive>> =
        ciborium::de::from_reader(&mut reader).map_err(checkpoint_error)?;
    if reader.position() != bytes.len() as u64
        || checkpoint.version != crate::checkpoint::MANUAL_FORMAT_VERSION
        || checkpoint.kind != manual_kind(parameters)
    {
        return Err(checkpoint_error("incompatible manual envelope/version/trailing bytes"));
    }
    validate_checkpoint(&checkpoint.state, spec, identity, OPTIMIZER_VERSION, limits, parameters)?;
    validate_manual_checkpoint(&checkpoint, spec, identity, limits, matches!(parameters, SearchParameters::Triangles | SearchParameters::Directional(_) | SearchParameters::Geometry(_)))?;
    Ok(checkpoint)
}

/// Stop a paused/queued-resume manual study using ONLY its acknowledged private
/// checkpoint and frozen manifest identity. No pool, market input, detector,
/// re-evaluation or budget consumption. The caller must verify durable artifact
/// checksum and study/owner/executor fencing before publishing this terminal pair.
pub fn export_manual_checkpoint_partial(
    spec: &StudyRequest,
    identity: ManualCheckpointIdentity<'_>,
    limits: &StudyLimits,
    checkpoint: &[u8],
    max_checkpoint_bytes: usize,
) -> Result<(StudyOutcome, Option<ManualOriginalArchive>), StudyError> {
    export_registered_manual_partial(spec, identity, limits, checkpoint, max_checkpoint_bytes, None)
}

pub fn export_registered_manual_partial(
    spec: &StudyRequest, identity: ManualCheckpointIdentity<'_>, limits: &StudyLimits,
    checkpoint: &[u8], max_checkpoint_bytes: usize, module: Option<&ManualNumericModule>,
) -> Result<(StudyOutcome, Option<ManualOriginalArchive>), StudyError> {
    let parameters = module.map(|module| &module.parameters);
    if let Some(parameters) = parameters {
        parameters.required_input_bounds(spec)?;
    } else {
        validate_request(spec, &default_parameter_descriptors(&spec.algorithm_id)?)?;
    }
    validate_limits(limits)?;
    let checkpoint = decode_manual_checkpoint(checkpoint, spec, identity, limits, max_checkpoint_bytes, SearchParameters::Numeric(parameters))?;
    Ok(cancelled_partial(spec, checkpoint))
}

fn triangle_parameters(spec: &StudyRequest) -> SearchParameters<'static> {
    if spec.algorithm_id == TRIANGLES_IDENTITY.algorithm_id {
        SearchParameters::Triangles
    } else {
        directional_parameters(spec)
    }
}

pub(crate) fn triangle_partial(spec: &StudyRequest, input: &StudyInput, limits: &StudyLimits,
    bytes: &[u8], max_bytes: usize) -> Result<ManualSearchExit, StudyError> {
    validate_limits(limits)?;
    let identity = ManualCheckpointIdentity {
        snapshot_hash: &input.snapshot_hash, captured_at: &input.captured_at,
        observation_cutoff: manual_forecast_observation_cutoff(spec, input)?,
    };
    let checkpoint = decode_manual_checkpoint(bytes, spec, identity, limits, max_bytes, triangle_parameters(spec))?;
    let (outcome, original_archive) = cancelled_partial(spec, checkpoint);
    Ok(ManualSearchExit::Completed { outcome, original_archive })
}

fn cancelled_partial(spec: &StudyRequest, checkpoint: ManualCheckpoint<Search, Option<ManualOriginalArchive>>)
    -> (StudyOutcome, Option<ManualOriginalArchive>) {
    let mut state = checkpoint.state;
    state.progress.phase = StudyPhase::Cleanup;
    finalize_best(spec, &state.search, &state.progress, &mut state.best, TerminationReason::Cancelled);
    (StudyOutcome {
        progress: state.progress,
        best: state.best,
        reason: TerminationReason::Cancelled,
        baseline: state.baseline,
        invalid_proposals: state.search.invalid,
        detector_passes: state.detector_passes,
    }, checkpoint.original_archive)
}

fn validate_manual_checkpoint(checkpoint: &ManualCheckpoint<Search, Option<ManualOriginalArchive>>,
    spec: &StudyRequest, identity: ManualCheckpointIdentity<'_>, limits: &StudyLimits, triangles: bool,
) -> Result<(), StudyError> {
    let state = &checkpoint.state;
    if (!triangles && state.baseline_infeasible)
        || state.progress.elapsed_seconds > Duration::from_nanos(state.elapsed_nanos).as_secs_f64()
        || identity.snapshot_hash.is_empty() || identity.snapshot_hash.len() > 256
        || identity.captured_at.is_empty() || identity.captured_at.len() > 64
        || identity.observation_cutoff % 60 != 0
        || identity.observation_cutoff > crate::validation::input_bounds_with_warmup(spec, 0)?.candles_to_unix
        || state.best.is_some() != checkpoint.original_archive.is_some()
    {
        return Err(checkpoint_error("invalid manual budget/identity/incumbent-archive pair"));
    }
    // Prove that the stored winner is exactly the earliest qualifying maximum,
    // not just an arbitrary finite matrix paired with a progress bestScore.
    let mut winner: Option<(usize, f64)> = None;
    let mut consider = |trial, score: Option<f64>| {
        if let Some(score) = score
            && (spec.trend_mode.is_mean() || score > spec.min_forecast_expectancy)
            && winner.is_none_or(|(_, old)| score > old)
        { winner = Some((trial, score)); }
    };
    if state.search.baseline_coordinates.is_none() {
        consider(0, state.baseline.as_ref().and_then(|b| b.score));
    }
    for record in &state.search.records { consider(record.trial, record.score); }
    if state.best.as_ref().map(|b| (b.trial_index, b.score.to_bits()))
        != winner.map(|(trial, score)| (trial, score.to_bits()))
    {
        return Err(checkpoint_error("manual winner differs from committed observations"));
    }
    let Some(best) = &state.best else { return Ok(()); };
    let candidate = if best.trial_index == 0 {
        state.search.baseline.clone()
    } else {
        let record = state.search.records.iter().find(|r| r.trial == best.trial_index)
            .ok_or_else(|| checkpoint_error("manual winner record absent"))?;
        state.search.build(record.coordinates.clone(), StudyPhase::Initial, None)?.candidate
    };
    let expected_analytics = EffectiveAnalytics {
        cluster_enabled: candidate.analytics.cluster_enabled,
        cluster_gap_minutes: candidate.analytics.cluster_enabled.then_some(candidate.analytics.cluster_gap_minutes),
        time_shift_minutes: candidate.analytics.time_shift_minutes,
        price_change_pct: candidate.analytics.price_change_pct,
        setup_maturity: candidate.analytics.cluster_enabled.then_some(spec.setup_maturity),
        horizon_minutes: spec.horizon_minutes,
    };
    let frequency = crate::frequency::FrequencyGate::new(spec)?;
    if best.params != candidate.params || best.analytics != expected_analytics
        || !best.partial || !best.conclusions.is_empty()
        || best.support.setup_count > limits.max_setups_per_candidate
        || best.support.selected_setup_count > best.support.setup_count
        || best.support.avg_setups_per_day != Some(frequency.average(best.support.selected_setup_count))
        || best.support.required_setup_count != frequency.required_setup_count
        || !frequency.accepts(best.support.selected_setup_count)
        || best.matrix.iter().enumerate().any(|(index, cell)| {
            cell.tp_pct != spec.tp_levels[index / spec.sl_levels.len()]
                || cell.sl_pct != spec.sl_levels[index % spec.sl_levels.len()]
                || cell.tp_count.checked_add(cell.sl_count) != Some(cell.closed_count)
                || cell.closed_count > best.support.selected_setup_count
        })
    { return Err(checkpoint_error("manual incumbent differs from original candidate/maturity/matrix")); }
    let archive = checkpoint.original_archive.as_ref().unwrap();
    let minutes = &archive.minutes;
    let selected = if spec.forecast.is_some() {
        select_robust_cell_for_mode(&best.matrix, &spec.tp_levels, &spec.sl_levels, spec.min_closed_per_cell, spec.trend_mode)
    } else {
        select_robust_cell(&best.matrix, &spec.tp_levels, &spec.sl_levels, spec.min_closed_per_cell)
    }?.ok_or_else(|| checkpoint_error("manual incumbent has no original selected cell"))?;
    if archive.observation_cutoff != identity.observation_cutoff
        || minutes.version != CONTINUOUS_SELECTED_MINUTES_VERSION
        || minutes.evaluator != MANUAL_SELECTED_MINUTES_EVALUATOR
        || minutes.tp_pct != selected.tp_pct || minutes.sl_pct != selected.sl_pct
    { return Err(checkpoint_error("manual archive evaluator/cutoff/selected cell mismatch")); }
    limit("selected_minute_points", minutes.points.len(), limits.max_setups_per_candidate.min(100_000))?;
    let cell = best.matrix.iter().find(|cell| cell.tp_pct == minutes.tp_pct && cell.sl_pct == minutes.sl_pct)
        .ok_or_else(|| checkpoint_error("manual archive cell absent"))?;
    let (mut tp, mut sl, mut closed, mut sum) = (0u64, 0u64, 0u64, 0.0);
    let mut previous = None;
    let reward = minutes.tp_pct / minutes.sl_pct;
    for point in &minutes.points {
        let expected_sum = point.tp_count as f64 * reward - point.sl_count as f64;
        let tolerance = 1e-10 * (point.tp_count as f64 * reward + point.sl_count as f64).max(1.0);
        if point.signal_close_unix < spec.from_unix || point.signal_close_unix >= spec.to_unix
            || point.signal_close_unix % 60 != 0
            || previous.is_some_and(|old| old >= point.signal_close_unix)
            || point.closed_count == 0
            || point.tp_count.checked_add(point.sl_count) != Some(point.closed_count)
            || !point.sum_r.is_finite() || (point.sum_r - expected_sum).abs() > tolerance
        { return Err(checkpoint_error("invalid manual original minute/count/R")); }
        tp = tp.checked_add(point.tp_count).ok_or_else(|| checkpoint_error("manual TP overflow"))?;
        sl = sl.checked_add(point.sl_count).ok_or_else(|| checkpoint_error("manual SL overflow"))?;
        closed = closed.checked_add(point.closed_count).ok_or_else(|| checkpoint_error("manual closed overflow"))?;
        sum += point.sum_r;
        previous = Some(point.signal_close_unix);
    }
    let tolerance = 1e-10 * (tp as f64 * reward + sl as f64).max(1.0);
    if (tp, sl, closed) != (cell.tp_count as u64, cell.sl_count as u64, cell.closed_count as u64)
        || closed > best.support.setup_count.min(100_000) as u64
        || !sum.is_finite() || (sum - (tp as f64 * reward - sl as f64)).abs() > tolerance
    { return Err(checkpoint_error("manual original ledger violates cell conservation")); }
    Ok(())
}

fn validate_checkpoint(state: &Checkpoint<Search>, spec: &StudyRequest,
    identity: ManualCheckpointIdentity<'_>, optimizer_version: &str, limits: &StudyLimits,
    parameters: SearchParameters<'_>,
) -> Result<(), StudyError> {
    let manual = optimizer_version == OPTIMIZER_VERSION;
    if state.version != crate::checkpoint::FORMAT_VERSION
        || state.optimizer_version != optimizer_version
        || state.rng_version != crate::checkpoint::RNG_VERSION
        || state.word_bits != usize::BITS
        || state.execution_limits != execution_limits(limits)
        || state.observation_cutoff != identity.observation_cutoff
        || state.request_hash != request_hash(spec, parameters)?
        || state.input_hash != identity.snapshot_hash
        || state.captured_at != identity.captured_at
    {
        return Err(checkpoint_error(
            "incompatible version/request/input/context/limits",
        ));
    }
    let expected = Search::with_scope(spec, true, parameters, !manual)?;
    let search = &state.search;
    let dimensions = search.dimensions.len();
    if search.baseline != expected.baseline
        || search.baseline_coordinates != expected.baseline_coordinates
        || search.dimensions != expected.dimensions
        || search.initial != expected.initial
        || search.max_attempts != expected.max_attempts
        || search.max_trials != spec.max_trials
        || search.algorithm_id != spec.algorithm_id
        || search.initial_index > search.initial.len()
        || search.attempts > search.max_attempts
        || search.invalid > search.attempts
        || search.sensitivity_step > search.attempts
        || search.refinement_step > search.attempts
    {
        return Err(checkpoint_error("invalid frontier/configuration/cursors"));
    }
    let valid_coords = |coords: &[usize]| {
        coords.len() == dimensions
            && coords
                .iter()
                .zip(&search.dimensions)
                .all(|(&i, d)| i < d.values.len())
    };
    if !valid_coords(&search.enumeration)
        || search
            .baseline_coordinates
            .as_ref()
            .is_some_and(|c| !valid_coords(c))
        || search.initial.iter().any(|c| !valid_coords(c))
    {
        return Err(checkpoint_error("invalid coordinate dimensions/index"));
    }
    if state.submitted > spec.max_trials
        || state.progress.evaluated_candidates != state.submitted
        || search.seen.len() != state.submitted
        || state.progress.scorable_candidates > state.submitted
        || state.progress.max_trials != spec.max_trials
        || !state.progress.elapsed_seconds.is_finite()
        || state.progress.elapsed_seconds < 0.0
        || state.progress.best_score.is_some_and(|v| !v.is_finite())
        || state.sequence > state.submitted as u64
        || (state.submitted == 0) != (state.sequence == 0)
        || search.baseline_sent != (state.submitted > 0)
        || (if state.submitted == 0 {
            state.baseline.is_some() || state.baseline_infeasible
        } else { state.baseline.is_some() == state.baseline_infeasible })
        || search.records.len()
            != state
                .submitted
                .saturating_sub(usize::from(search.baseline_coordinates.is_none()))
        || search.pending.len() > spec.max_trials.saturating_mul(2).saturating_add(2)
        || search.influence.len() != dimensions
    {
        return Err(checkpoint_error("inconsistent committed batch counters"));
    }
    if !matches!(
        state.progress.phase,
        StudyPhase::Initial | StudyPhase::Sensitivity | StudyPhase::Refinement
    ) {
        return Err(checkpoint_error("non-search phase"));
    }
    let mut previous = None;
    for record in &search.records {
        if record.trial >= state.submitted
            || previous.is_some_and(|old| old >= record.trial)
            || !valid_coords(&record.coordinates)
            || record.score.is_some_and(|v| !v.is_finite())
        {
            return Err(checkpoint_error("invalid record/index/score"));
        }
        let proposal = search.build(record.coordinates.clone(), StudyPhase::Initial, None)?;
        if !search
            .seen
            .contains(&parameters.key(&proposal.candidate)?)
        {
            return Err(checkpoint_error("observed record absent from seen"));
        }
        previous = Some(record.trial);
    }
    for proposal in &search.pending {
        let Some(coords) = &proposal.coordinates else {
            return Err(checkpoint_error("pending coordinates absent"));
        };
        if !valid_coords(coords)
            || proposal.comparison.is_some_and(|(trial, dim, score)| {
                trial >= state.submitted
                    || dim >= dimensions
                    || score.is_some_and(|v| !v.is_finite())
            })
        {
            return Err(checkpoint_error("invalid pending coordinates/comparison"));
        }
        if search
            .build(coords.clone(), proposal.phase, proposal.comparison)?
            .candidate
            != proposal.candidate
        {
            return Err(checkpoint_error(
                "pending candidate differs from coordinates",
            ));
        }
    }
    for effect in &search.influence {
        if !effect.total_difference.is_finite()
            || effect.total_difference < 0.0
            || effect.comparisons > state.submitted
            || effect.contexts.len() > effect.comparisons
            || effect.contexts.iter().any(|&i| i >= state.submitted)
        {
            return Err(checkpoint_error("invalid influence"));
        }
    }
    let finite_summary = |summary: &TrialSummary| {
        summary.score.is_none_or(f64::is_finite)
            && summary
                .avg_setups_per_day
                .is_none_or(|v| v.is_finite() && v >= 0.0)
    };
    if state.baseline_infeasible {
        let record = search.records.iter().find(|record| record.trial == 0);
        // Out-of-domain baselines have never had coordinate records. Preserve
        // that layout; their existing sent/seen identity still proves trial0.
        let record_valid = match &search.baseline_coordinates {
            Some(coordinates) => record.is_some_and(|r| r.score.is_none() && &r.coordinates == coordinates),
            None => record.is_none(),
        };
        if !record_valid || state.best.as_ref().is_some_and(|best| best.trial_index == 0)
            || !search.seen.contains(&parameters.key(&search.baseline)?)
        {
            return Err(checkpoint_error("inconsistent infeasible baseline marker"));
        }
    }
    if state.baseline.as_ref().is_some_and(|b| !finite_summary(b)) {
        return Err(checkpoint_error("invalid baseline"));
    }
    let scorable = search.records.iter().filter(|r| r.score.is_some()).count()
        + usize::from(
            search.baseline_coordinates.is_none()
                && state.baseline.as_ref().is_some_and(|b| b.score.is_some()),
        );
    let qualifies = |score: f64| !manual || spec.trend_mode.is_mean() || score > spec.min_forecast_expectancy;
    let qualified = search.records.iter().any(|r| r.score.is_some_and(qualifies))
        || (search.baseline_coordinates.is_none() && state.baseline.as_ref().and_then(|b| b.score).is_some_and(qualifies));
    if scorable != state.progress.scorable_candidates
        || state.best.is_some() != qualified
        || state.best.as_ref().map(|b| b.score.to_bits())
            != state.progress.best_score.map(f64::to_bits)
    {
        return Err(checkpoint_error("incumbent/scorable mismatch"));
    }
    if let Some(best) = &state.best {
        let provenance = &best.provenance;
        if !best.score.is_finite()
            || best.trend_mode != spec.trend_mode
            || best.forecast != spec.forecast
            || best.observation_cutoff != spec.forecast.map(|_| identity.observation_cutoff)
            || (!spec.trend_mode.is_mean() && best.trend_bend_days != crate::trend::effective_bend(spec))
            || (spec.trend_mode == TrendMode::Blend && best.trend_blend_lambda != spec.trend_blend_lambda)
            || best.mean_score != (!spec.trend_mode.is_mean()).then(|| score_period_mean(&best.matrix, spec.min_closed_per_cell)).flatten()
            || best.trial_index >= state.submitted
            || !finite_summary(&best.support)
            || best.support.score != Some(best.score)
            || best.matrix.len() != spec.tp_levels.len() * spec.sl_levels.len()
            || best.conclusions.len() > 6
            || provenance.optimizer_version != optimizer_version
            || provenance.seed != spec.seed
            || provenance.snapshot_hash != identity.snapshot_hash
            || provenance.captured_at != identity.captured_at
            || best
                .analytics
                .price_change_pct
                .is_some_and(|v| !v.is_finite())
            || best
                .analytics
                .setup_maturity
                .is_some_and(|v| !v.is_finite())
            || best.matrix.iter().any(|cell| {
                !cell.tp_pct.is_finite()
                    || !cell.sl_pct.is_finite()
                    || cell.risk_expectancy.is_some_and(|v| !v.is_finite())
                    || cell.avg_move_pct.is_some_and(|v| !v.is_finite())
                    || cell.mean_risk_expectancy.is_some_and(|v| !v.is_finite())
                    || cell.forecast_risk_expectancy.is_some_and(|v| !v.is_finite())
                    || (if spec.forecast.is_some() {
                        (!spec.trend_mode.is_mean() != cell.forecast_risk_expectancy.is_some())
                            || (spec.trend_mode == TrendMode::Forecast && cell.risk_expectancy != cell.forecast_risk_expectancy)
                    } else { (spec.trend_mode == TrendMode::Blend) != cell.forecast_risk_expectancy.is_some() })
                    || (spec.trend_mode == TrendMode::Blend && cell.risk_expectancy != cell.mean_risk_expectancy.zip(cell.forecast_risk_expectancy).map(|(mean,forecast)|spec.trend_blend_lambda.combine(mean,forecast)))
                    || (spec.trend_mode.is_mean() == cell.mean_risk_expectancy.is_some())
            })
            || score_matrix(&best.matrix, spec.min_closed_per_cell) != Some(best.score)
        {
            return Err(checkpoint_error("invalid incumbent/matrix/provenance"));
        }
        parameters.validate(&spec.algorithm_id, &best.params).map_err(checkpoint_error)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{SeedableRng, rngs::StdRng};
    use serde_json::json;

    #[test]
    fn triangle_key_defaults_order_modes_and_legacy_bytes() {
        let candidate = |params| StudyCandidate {
            params: serde_json::from_value(params).unwrap(),
            analytics: AnalyticsParams::default(),
        };
        let key = |params| canonical_triangle_candidate_key(&candidate(params)).unwrap();
        assert_eq!(key(json!({})), key(json!(TrianglesParams::default())));
        assert_eq!(key(json!({"touchAtr":-0.0})), key(json!({"touchAtr":0})));
        let mut keys = BTreeSet::new();
        for mode in ["recognition", "breakout", "retest"] {
            for frames in [["1m","2h"],["2h","1m"]] {
                assert!(keys.insert(key(json!({"timeframes":frames,"signalMode":mode}))));
            }
        }
        for value in [json!({"signalMode":"bad"}), json!({"timeframes":["1m","1m"]}),
            json!({"minBars":200}), json!({"minUpperThirdPct":90}), json!({"touchAtr":"0.2"})] {
            assert!(canonical_triangle_candidate_key(&candidate(value)).is_err());
        }
        let mut a = candidate(json!({}));
        a.analytics.cluster_enabled = false;
        let original = canonical_triangle_candidate_key(&a).unwrap();
        a.analytics.cluster_gap_minutes = 2;
        a.analytics.price_change_pct = Some(-1.0);
        assert_eq!(canonical_triangle_candidate_key(&a).unwrap(), original);
        a.analytics.time_shift_minutes = 1;
        assert_ne!(canonical_triangle_candidate_key(&a).unwrap(), original);
        let numeric = SearchParameters::Numeric(None);
        assert_eq!(numeric.key(&candidate(json!({"windowMinutes":5,"priceGrowthPct":"4.00"}))).unwrap(),
            r#"[{"priceGrowthPct":"4","windowMinutes":5},true,480,0,null]"#);
        assert!(numeric.key(&candidate(json!({"signalMode":"recognition"}))).is_err());
    }

    #[test]
    fn directional_triangle_search_is_independent_and_typed() {
        use TradeDirection::{Long, Short};
        let make = |direction, shape: &str| {
            let mut spec = toy_spec();
            spec.direction = direction;
            spec.algorithm_id = triangle_contract(Some(direction)).0.algorithm_id.into();
            spec.algorithm_version = "1".into();
            spec.algorithm_params = serde_json::from_value(json!({"timeframes":["1m","2h"],
                "requirePoleCorrection":true,"requireCounterCandle":true})).unwrap();
            spec.algorithm_search = serde_json::from_value(json!({
                shape:[false,true], "requireOscillations":[true,false],
                "signalMode":["recognition","breakout","retest"], "timeframes":[["2h","1m"],["1m","2h"]],
                "minBars":[8,200], "maxBars":[180,200]
            })).unwrap();
            spec
        };
        let mut specs = [make(Long,"bullishAscending"), make(Short,"bearishDescending")];
        let mut solo = [Vec::new(),Vec::new()];
        for (spec, keys) in specs.iter_mut().zip(&mut solo) {
            let p = SearchParameters::Directional(spec.direction);
            let mut search = Search::with_rng(spec,true,p).unwrap();
            prepare_directional_triangle_search(spec).unwrap();
            assert_eq!(search.baseline.params, spec.algorithm_params);
            assert_eq!(spec.algorithm_params["signalMode"], "recognition");
            assert!(search.baseline_coordinates.is_some());
            let mut frames = BTreeSet::new();
            while let Some(proposal) = search.next_controlled(||false,p).unwrap() {
                let c = &proposal.candidate;
                assert_eq!(c.params["requirePoleCorrection"],true);
                assert_eq!(c.params["requireCounterCandle"],true);
                assert!(c.params["minBars"].as_u64() <= c.params["maxBars"].as_u64());
                frames.insert(c.params["timeframes"].to_string());
                let key = p.key(c).unwrap();
                assert_eq!(key, crate::evaluation::candidate_key_with_analytics(
                    (&spec.algorithm_id, &spec.algorithm_version, &c.params), &c.analytics).unwrap());
                keys.push(key);
                search.observe(&proposal,None,keys.len()-1);
            }
            assert_eq!(frames.len(),2);
            assert!(search.invalid > 0);
            assert_eq!(keys.len(),2*2*3*2*3);
            assert_eq!(search.seen.len(),keys.len());
        }
        let mut pair = specs.each_ref().map(|s| Search::with_rng(s,true,SearchParameters::Directional(s.direction)).unwrap());
        for i in 0..solo[0].len() {
            for side in [1,0] {
                let p = SearchParameters::Directional(specs[side].direction);
                let proposal = pair[side].next_controlled(||false,p).unwrap().unwrap();
                assert_eq!(p.key(&proposal.candidate).unwrap(),solo[side][i]);
                pair[side].observe(&proposal,None,i);
            }
        }
        assert!(pair[0].seen.is_disjoint(&pair[1].seen));
        let empty = StudyCandidate { params: ParamMap::new(), analytics: AnalyticsParams::default() };
        let keys = [SearchParameters::Directional(Long), SearchParameters::Directional(Short), SearchParameters::Triangles]
            .map(|p| p.key(&empty).unwrap());
        assert_eq!(HashSet::from(keys).len(),3);
    }

    #[test]
    fn geometry_search_uses_versioned_axes_and_candidate_keys() {
        use TradeDirection::{Long, Short};
        let mut keys = BTreeSet::new();
        for (direction, id, foreign) in [(Long, "triangles_bullish", "bearishAscending"),
            (Short, "triangles_bearish", "bullishAscending")] {
            let mut spec = toy_spec();
            spec.direction = direction;
            spec.algorithm_id = id.into();
            spec.algorithm_version = "2".into();
            spec.algorithm_params = serde_json::from_value(json!({"multiScale":true,"useWicks":true,
                "minAmplitudePct":60,"minWaveTransitions":2,"minQuality":0,"touchAtr":0.125})).unwrap();
            spec.algorithm_search = serde_json::from_value(json!({"multiScale":[true,false], "useWicks":[true,false],
                "minAmplitudePct":[80,60],"minWaveTransitions":[4,2],"minQuality":[88,0]})).unwrap();
            let mut manual = spec.clone();
            admit_manual_triangles(&mut manual).unwrap();
            prepare_directional_triangle_search(&mut spec).unwrap();
            assert_eq!(manual.algorithm_params, spec.algorithm_params);
            assert_eq!(spec.algorithm_search["minQuality"], [json!(0),json!(88)]);
            let p = triangle_parameters(&spec);
            let old = SearchParameters::Directional(direction);
            assert_ne!(manual_kind(p), manual_kind(old));
            assert!(request_hash(&spec, old).is_err());
            assert!(request_hash(&spec, p).is_ok());
            let mut search = Search::with_rng(&spec, true, p).unwrap();
            let mut count = 0;
            while let Some(proposal) = search.next_controlled(|| false, p).unwrap() {
                let c = &proposal.candidate;
                assert_eq!(c.params["touchAtr"], 0.125);
                assert!(old.key(c).is_err());
                let key = p.key(c).unwrap();
                assert_eq!(key, crate::evaluation::candidate_key_with_analytics((id, "2", &c.params), &c.analytics).unwrap());
                assert!(keys.insert(key));
                search.observe(&proposal, None, count);
                count += 1;
            }
            assert_eq!(count, 32);
            for version in ["1", "3"] {
                let mut bad = spec.clone();
                bad.algorithm_version = version.into();
                assert!(prepare_directional_triangle_search(&mut bad).is_err());
            }
            for (key, value) in [(foreign, json!(true)), ("minQuality", json!(101))] {
                let mut bad = spec.clone();
                bad.algorithm_search.insert(key.into(), vec![value]);
                assert!(prepare_directional_triangle_search(&mut bad).is_err());
            }
            spec.direction = if direction == Long { Short } else { Long };
            assert!(prepare_directional_triangle_search(&mut spec).is_err());
        }
    }

    #[test]
    fn directional_triangle_search_rejects_mismatches_and_legacy_paths() {
        use TradeDirection::{Long, Short};
        for (direction, other, foreign) in [(Long,Short,"bearishAscending"),(Short,Long,"bullishDescending")] {
            let mut spec = toy_spec();
            spec.algorithm_id = triangle_contract(Some(direction)).0.algorithm_id.into();
            spec.algorithm_version = "1".into();
            spec.direction = direction;
            spec.algorithm_params.clear();
            spec.algorithm_search.clear();
            let p = SearchParameters::Directional(direction);
            assert!(Search::with_rng(&spec,true,p).is_ok());
            assert!(Search::with_rng(&spec,true,SearchParameters::Directional(other)).is_err());
            assert!(Search::with_rng(&spec,true,SearchParameters::Triangles).is_err());
            assert!(admit_manual_triangles(&mut spec.clone()).is_ok());
            assert!(admit_manual_triangles(&mut StudyRequest { direction: other, ..spec.clone() }).is_err());
            assert!(request_hash(&spec,p).is_ok());
            assert!(request_hash(&spec,SearchParameters::Directional(other)).is_err());
            assert!(request_hash(&spec,SearchParameters::Triangles).is_err());
            assert!(request_hash(&spec,SearchParameters::Numeric(None)).is_err());
            for (key,value) in [(foreign,json!(true)),("bullish",json!(true)),("bearish",json!(false)),
                ("direction",json!("long")),("timeframes",json!(["1m","1m"])),("signalMode",json!("bad")),("touchAtr",json!("0.2"))] {
                let mut bad = spec.clone();
                bad.algorithm_params.insert(key.into(),value.clone());
                assert!(prepare_directional_triangle_search(&mut bad).is_err());
                bad.algorithm_params.clear();
                bad.algorithm_search.insert(key.into(),vec![value]);
                assert!(prepare_directional_triangle_search(&mut bad).is_err());
            }
            let mut bad = spec.clone();
            bad.direction = other;
            assert!(prepare_directional_triangle_search(&mut bad).is_err());
            assert!(Search::with_rng(&bad,true,p).is_err());
            bad = spec.clone();
            bad.algorithm_id = "triangles".into();
            assert!(prepare_directional_triangle_search(&mut bad).is_err());
            spec.algorithm_version = "2".into();
            assert!(prepare_directional_triangle_search(&mut spec).is_err());
        }
    }

    #[test]
    fn triangle_key_proposals_skip_invalid_pairs_and_restore_seen() {
        let mut spec = toy_spec();
        spec.algorithm_id = "triangles".into();
        spec.algorithm_version = "1".into();
        spec.algorithm_params = serde_json::from_value(json!({"timeframes":["1m","2h"]})).unwrap();
        spec.algorithm_search = serde_json::from_value(json!({
            "signalMode":["recognition","breakout","retest"],"timeframes":[["1m","2h"],["2h","1m"]],
            "minBars":[8,200],"maxBars":[180,200],"minUpperThirdPct":[20,90],"minLowerThirdPct":[20,10]
        })).unwrap();
        let parameters = SearchParameters::Triangles;
        let mut search = Search::with_rng(&spec,true,parameters).unwrap();
        assert!(search.baseline_coordinates.is_some());
        let mut keys = HashSet::new();
        while let Some(p) = search.next_controlled(||false,parameters).unwrap() {
            let key = canonical_triangle_candidate_key(&p.candidate).unwrap();
            assert!(keys.insert(key));
            search.observe(&p,None,keys.len()-1);
        }
        assert!(search.invalid > 0);
        assert_eq!(keys.len(), 3*2*3*3);
        assert_eq!(search.seen,keys);
        let identity = ManualCheckpointIdentity {snapshot_hash:"frozen",captured_at:"test",observation_cutoff:180};
        let limits = StudyLimits::default();
        let info = ContinuousCheckpointInfo {sequence:1,progress:StudyProgress {
            phase:StudyPhase::Refinement,evaluated_candidates:keys.len(),scorable_candidates:0,
            max_trials:spec.max_trials,elapsed_seconds:1.,best_score:None,
        }};
        let state = checkpoint_state(&search,&spec,parameters,identity,OPTIMIZER_VERSION,&limits,
            &info,&None,&None,true,keys.len(),Duration::from_secs(1),keys.len()).unwrap();
        let mut restored: Checkpoint<Search> = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        let check = |state: &Checkpoint<Search>| validate_checkpoint(state,&spec,identity,OPTIMIZER_VERSION,&limits,parameters);
        check(&restored).unwrap();
        restored.search.seen.remove(&parameters.key(&search.baseline).unwrap());
        restored.search.seen.insert("wrong-key".into());
        assert!(check(&restored).is_err());
        spec.algorithm_version = "2".into();
        assert!(Search::with_rng(&spec,true,parameters).is_err());
    }

    #[cfg(feature = "replay-test-support")]
    #[test]
    fn continuous_json_module_resumes_after_first_committed_candidate() {
        use setups_detector::replay_test_support::CONTINUOUS_FIXTURE;
        let (mut spec, _) = manual_fixture();
        let from = 1_800_000_000;
        let cutoff = from + 600;
        let context = ContinuousContext { observation_cutoff: cutoff };
        spec.algorithm_id = CONTINUOUS_FIXTURE.identity.algorithm_id.into();
        spec.algorithm_version = CONTINUOUS_FIXTURE.identity.version.into();
        spec.algorithm_params = serde_json::from_value(json!({"history":{"minutes":1},"trigger":{"close":"110"}})).unwrap();
        spec.algorithm_search = BTreeMap::from([("history".into(), vec![json!({"minutes":1}),json!({"minutes":4})])]);
        spec.analytics_params = AnalyticsParams { cluster_enabled: false, ..AnalyticsParams::default() };
        spec.analytics_search.clear();
        spec.from_unix = from;
        spec.to_unix = cutoff + 17;
        spec.direction = setups_analytics::TradeDirection::Short;
        spec.setup_maturity = 0.0;
        spec.tp_levels = vec![1.0];
        spec.sl_levels = vec![1.0];
        spec.horizon_minutes = 2;
        spec.min_closed_per_cell = 1;
        spec.min_setups_per_day = 0.0;
        spec.max_trials = 2;
        spec.max_seconds = 30;
        spec.trend_mode = TrendMode::Mean;
        spec.forecast = None;
        // The hole leaves three bars before the first signal for the longer
        // warmup. That candidate skips the SL, but still sees the later TP.
        let prices: Vec<_> = (from-300..cutoff).step_by(60).filter(|open| *open != from-240)
            .map(|open| (open, match open-from { -60 | 240 => 110, 0 => 112, 300 => 108, _ => 100 })).collect();
        let input = StudyInput {
            instruments: vec![InstrumentInput { instrument: spec.instruments[0].clone(),
                detector_bars: prices.iter().map(|&(open_time_unix, close)| setups_domain::DetectorBar {
                    open_time_unix, close: close.to_string(), quote_turnover: "1000".into(),
                }).collect(),
                candles: prices.iter().map(|&(open_time_unix, price)| {
                    let close = f64::from(price);
                    setups_analytics::OhlcCandle { open_time_unix, open: close, high: close, low: close, close }
                }).collect(),
            }],
            snapshot_hash: "continuous-json-search-frozen".into(), captured_at: "2026-12-12T00:00:00Z".into(),
        };
        let limits = StudyLimits { cpu_threads: 1, batch_size: 1, ..StudyLimits::default() };
        let cancel = CancelToken::new();
        let pause = CancelToken::new();
        let run = |split: bool, reference_bytes: &mut Vec<Vec<u8>>| {
            let mut committed: Option<Vec<u8>> = None;
            let mut resumed = false;
            loop {
                let mut suspended = None;
                let mut checkpoint = |info: &ContinuousCheckpointInfo, bytes: &[u8]| {
                    let mut state: Checkpoint<Search> = ciborium::de::from_reader(bytes).unwrap();
                    state.elapsed_nanos = 0;
                    state.progress.elapsed_seconds = 0.0;
                    let mut normalized = Vec::new();
                    ciborium::ser::into_writer(&state, &mut normalized).unwrap();
                    reference_bytes.push(normalized);
                    if split && !resumed && info.sequence == 1 {
                        assert_eq!(state.submitted, 1);
                        assert_eq!(state.detector_passes, 1);
                        assert_eq!(state.best.as_ref().unwrap().matrix[0].sl_count, 1);
                        suspended = Some(bytes.to_vec());
                        Ok(CheckpointAction::Suspend)
                    } else { Ok(CheckpointAction::Continue) }
                };
                let exit = run_engine(&spec,&input,&limits,&cancel,|_| {},EngineMode {
                    continuous:Some(context), prepare_detector:Evaluator::Bars(prepare_spike),parameters:SearchParameters::Fixture,
                    manual_minutes:None,manual_capture_observer:None,
                    resume:Some(ResumeHooks { packet: None, pair: None, control:ResumeControl {
                        pause:&pause,remaining_budget:Duration::from_secs(30),resume_checkpoint:committed.as_deref(),
                        max_checkpoint_bytes:4*1024*1024,
                    },checkpoint:&mut checkpoint }),
                }).unwrap();
                match exit {
                    ContinuousSearchExit::Suspended(info) => {
                        assert_eq!(info.sequence,1);
                        let bytes = suspended.take().unwrap();
                        let mut wrong_version = spec.clone();
                        wrong_version.algorithm_version = "unknown".into();
                        let mut wrong_domain = spec.clone();
                        wrong_domain.algorithm_search.get_mut("history").unwrap()[1] = json!({"minutes":3});
                        for (wrong,expected) in [(&wrong_version,"fixture version unavailable"),(&wrong_domain,"incompatible version/request/input/context/limits")] {
                            let mut no_commit = |_: &ContinuousCheckpointInfo, _: &[u8]| panic!("incompatible checkpoint reached evaluation");
                            let error = run_engine(wrong,&input,&limits,&cancel, |_| panic!("incompatible checkpoint entered search"),EngineMode {
                                continuous:Some(context), prepare_detector:Evaluator::Bars(prepare_spike), parameters:SearchParameters::Fixture,
                                manual_minutes:None,manual_capture_observer:None,resume:Some(ResumeHooks { packet: None, pair: None, control:ResumeControl {
                                    pause:&pause,remaining_budget:Duration::from_secs(30),resume_checkpoint:Some(&bytes),
                                    max_checkpoint_bytes:4*1024*1024,
                                },checkpoint:&mut no_commit }),
                            }).err().expect("incompatible checkpoint rejected");
                            assert!(error.to_string().contains(expected),"{error:?}");
                        }
                        committed = Some(bytes);
                        resumed = true;
                    }
                    ContinuousSearchExit::Completed(mut outcome) => {
                        assert_eq!(resumed,split);
                        outcome.progress.elapsed_seconds = 0.0;
                        break outcome;
                    }
                }
            }
        };
        let mut straight = Vec::new();
        let mut split = Vec::new();
        let result = run(false,&mut straight);
        assert_eq!(result,run(true,&mut split));
        assert_eq!(straight,split);
        assert_eq!(straight.len(),3);
        assert_eq!(result.detector_passes,2);
        assert_eq!(result.baseline.unwrap().warmup_minutes,1);
        let best = result.best.unwrap();
        assert_eq!(best.trial_index,1);
        assert_eq!(best.params["history"],json!({"minutes":4}));
        assert_eq!(best.support.warmup_minutes,4);
        assert_eq!(best.matrix[0].tp_count,1);
        assert_eq!(best.matrix[0].sl_count,0);
        assert_eq!(best.score,1.0);
    }

    fn manual_fixture() -> (StudyRequest,StudyInput) {
        const T0:i64=1_699_999_980;
        let minute=|n:i64|T0+n*60;
        let params=setups_domain::SpikeParams{baseline_long_days:1,baseline_short_days:1,..Default::default()};
        let spec:StudyRequest=serde_json::from_value(json!({
            "algorithmId":"price_volume_spike","algorithmVersion":"1.1.1","algorithmParams":params,
            "analyticsParams":{"clusterEnabled":false,"clusterGapMinutes":480,"timeShiftMinutes":0,"priceChangePct":null},
            "analyticsSearch":{"clusterEnabled":[true]},
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"FIXTUREUSDT"}],
            "fromUnix":minute(1440),"toUnix":minute(1500),"direction":"long","seed":42,
            "tpLevels":[20.0],"slLevels":[1.0],"horizonMinutes":30,"minClosedPerCell":1,
            "minSetupsPerDay":0.0,"maxTrials":2,"maxSeconds":30
        })).unwrap();
        let mut bars=Vec::new();let mut candles=Vec::new();
        for n in 0i64..1560 {
            let exponent=((n.min(1464)-1434)/5).max(0) as i32;
            let close=format!("{:.8}",100.0*1.13f64.powi(exponent));
            let price=close.parse::<f64>().unwrap();
            bars.push(setups_domain::DetectorBar{open_time_unix:minute(n),close,
                quote_turnover:if (1435..1465).contains(&n) {"3000"} else {"10"}.into()});
            candles.push(setups_analytics::OhlcCandle{open_time_unix:minute(n),open:price,close:price,
                high:price*1.25,low:if n==1465 {price*0.5} else {price}});
        }
        let input=StudyInput{instruments:vec![InstrumentInput{instrument:spec.instruments[0].clone(),detector_bars:bars,candles}],
            snapshot_hash:"manual-promotion-fixture".into(),captured_at:"2026-11-21T00:00:00Z".into()};
        (spec,input)
    }

    #[cfg(feature = "replay-test-support")]
    #[test]
    fn manual_replay_matches_factory_on_effective_params_and_rejects_wrong_version() {
        use crate::manual_replay::{ManualReplay, SecondFixture};
        let module = SecondFixture::MODULE;
        let replay = SecondFixture::REPLAY;
        let (mut spec, input) = manual_fixture();
        spec.algorithm_id = replay.identity.algorithm_id.into();
        spec.algorithm_version = replay.identity.version.into();
        let effective = json!({"history":{"minutes":5},"label":"saved-label"});
        spec.algorithm_params = serde_json::from_value(effective.clone()).unwrap();
        spec.algorithm_search = serde_json::from_value(json!({"historyMinutes":[2,9,4]})).unwrap();
        assert_eq!(module.parameters.required_input_bounds(&spec).unwrap().max_warmup_minutes, 9);
        spec.algorithm_search.get_mut("historyMinutes").unwrap().remove(1);
        assert_eq!(module.parameters.required_input_bounds(&spec).unwrap().max_warmup_minutes, 5);
        let stats = validate_input(&spec, &input, &StudyLimits::default(), &CancelToken::new()).unwrap().unwrap();
        let prepared = (module.prepare_detector)(&spec, &spec.algorithm_params, &stats).unwrap();
        assert_eq!(prepared.warmup_minutes, 5);
        let mut manual = (prepared.create)().unwrap();
        let (mut direct, _) = replay.detector(&effective).unwrap();
        let mut events = 0;
        for bar in input.instruments[0].detector_bars.iter().skip(1434).take(16) {
            let (status, event) = manual(bar).unwrap();
            let (expected, setup) = direct(bar);
            assert_eq!(status, expected);
            assert_eq!(event.is_some(), setup.is_some());
            if let Some(setup) = setup {
                events += 1;
                let event = event.unwrap();
                assert_eq!(setup["params"], effective);
                assert_eq!(setup["label"], "saved-label");
                assert_eq!(setup["openTimeUnix"], event.open_time_unix);
                assert_eq!(setup["closeTimeUnix"], event.close_time_unix);
                assert_eq!(setup["closePrice"], event.close_price);
            }
        }
        assert_eq!(events, 1);
        spec.algorithm_version = "unknown".into();
        assert!(module.parameters.required_input_bounds(&spec).is_err());
        assert!((module.prepare_detector)(&spec, &spec.algorithm_params, &stats).is_err());
    }

    #[test]
    fn manual_pointer_search_preserves_static_fields_and_rejects_ambiguous_domains() {
        let module = ManualParameterContract {
            algorithm_id: "nested-fixture", algorithm_version: "1",
            fields: || json!([
                {"key":"historyMinutes","pointer":"/history/minutes","type":"integer","min":0,"max":1440},
                {"key":"label","type":"string","static":true}
            ]),
            validate_candidate: |_| Ok(()), max_warmup_minutes: |_| Ok(4),
        };
        let (mut spec, _) = manual_fixture();
        spec.algorithm_id = module.algorithm_id.into();
        spec.algorithm_version = module.algorithm_version.into();
        spec.algorithm_params = serde_json::from_value(json!({"history":{"minutes":3},"label":"second"})).unwrap();
        spec.algorithm_search = serde_json::from_value(json!({"historyMinutes":[2,3,4,4]})).unwrap();
        spec.analytics_search.clear();
        spec.max_trials = 8;
        module.validate(&spec).unwrap();
        let parameters = SearchParameters::Numeric(Some(&module));
        let mut search = Search::with_rng(&spec, true, parameters).unwrap();
        assert_eq!(search.baseline_coordinates, Some(vec![1]));
        let mut seen = BTreeSet::new();
        while let Some(proposal) = search.next_controlled(|| false, parameters).unwrap() {
            let params = &proposal.candidate.params;
            let minutes = params["history"]["minutes"].as_u64().unwrap();
            assert_eq!(json!(params), json!({"history":{"minutes":minutes},"label":"second"}));
            assert!(seen.insert(minutes));
            search.observe(&proposal, Some(minutes as f64), seen.len() - 1);
            let mut bytes = Vec::new();
            ciborium::ser::into_writer(&search, &mut bytes).unwrap();
            search = ciborium::de::from_reader(bytes.as_slice()).unwrap();
        }
        assert_eq!(seen, BTreeSet::from([2,3,4]));
        for bad in [json!({"history":{"minutes":3}}), json!({"history":{},"label":"second"}),
            json!({"history":[3],"label":"second"}), json!({"history":{"minutes":3},"label":1}),
            json!({"history":{"minutes":3,"extra":0},"label":"second"}),
            json!({"history":{"minutes":3},"label":"second","historyMinutes":3}),
            json!({"history":{"minutes":false},"label":"second"}), json!({"history":{"minutes":1441},"label":"second"})] {
            let mut wrong = spec.clone();
            wrong.algorithm_params = serde_json::from_value(bad).unwrap();
            assert!(module.validate(&wrong).is_err());
            assert!(module.validate_params(&wrong.algorithm_params).is_err());
        }
        for bad in [json!({"label":["other"]}), json!({"/history/minutes":[3]}), json!({"history":[3]}),
            json!({"historyMinutes":[]}), json!({"historyMinutes":["3"]}), json!({"historyMinutes":[1441]})] {
            let mut wrong = spec.clone();
            wrong.algorithm_search = serde_json::from_value(bad).unwrap();
            assert!(module.validate(&wrong).is_err());
        }
        let mut ambiguous = module;
        ambiguous.fields = || json!([
            {"key":"historyMinutes","pointer":"/history/minutes","type":"integer","min":0,"max":1440},
            {"key":"alias","pointer":"/history/minutes","type":"integer","min":0,"max":1440},
            {"key":"label","type":"string","static":true}
        ]);
        assert!(ambiguous.validate(&spec).is_err());
    }

    #[test]
    fn manual_packet_admission_preserves_results_and_releases_before_checkpoint() {
        use std::sync::Arc;
        let (mut spec, input) = manual_fixture();
        spec.algorithm_search.insert("cooldownMinutes".into(), vec![json!(1), json!(2)]);
        spec.max_trials = 4;
        let limits = StudyLimits { cpu_threads: 2, batch_size: 2, ..Default::default() };
        let run = |width: usize| {
            let cancel = CancelToken::new();
            let pause = CancelToken::new();
            let held = Arc::new(());
            let calls = std::cell::Cell::new(0);
            let control = ManualSearchControl { cancel: &cancel, pause: &pause, resume_checkpoint: None,
                remaining_budget: Duration::from_secs(30), max_checkpoint_bytes: 4 << 20 };
            let exit = search_manual_budgeted(&spec, &input, &limits, control, |_| {}, |_, _| {
                assert_eq!(Arc::strong_count(&held), 1);
                Ok(CheckpointAction::Continue)
            }, Some(&ManualNumericModule::SPIKE), &|wanted, bytes, _| {
                calls.set(calls.get() + 1);
                assert_eq!(bytes, limits.max_working_bytes);
                match width {
                    0 => { pause.cancel(); None }
                    3 => { cancel.cancel(); None }
                    _ => Some((wanted.min(width), Box::new(held.clone()))),
                }
            }).unwrap();
            assert!(calls.get() > 0);
            match exit {
                ManualSearchExit::Suspended(info) => {
                    assert_eq!((width, info.progress.evaluated_candidates), (0, 0));
                    None
                }
                ManualSearchExit::Completed { mut outcome, original_archive } => {
                    if width == 3 {
                        assert_eq!(outcome.reason, TerminationReason::Cancelled);
                        assert_eq!(outcome.progress.evaluated_candidates, 0);
                        return None;
                    }
                    assert!(calls.get() >= 2);
                    outcome.progress.elapsed_seconds = 0.0;
                    Some((outcome, original_archive))
                }
            }
        };
        assert_eq!(run(1).unwrap(), run(2).unwrap());
        assert!(run(0).is_none() && run(3).is_none());
    }

    #[test]
    fn manual_search_resumes_with_the_same_independent_detector_and_archive() {
        use crate::evaluation::{DetectorEvent, InputStats, PreparedDetector};
        use setups_domain::{DetectorBar, PushStatus};

        fn prepare(spec: &StudyRequest, _: &ParamMap, _: &InputStats) -> Result<PreparedDetector, StudyError> {
            let first_close = spec.from_unix;
            Ok(PreparedDetector {
                warmup_minutes: 0,
                working_bytes: 256,
                create: Box::new(move || Ok(Box::new(move |bar: &DetectorBar| {
                    let close = bar.open_time_unix + 60;
                    Ok((PushStatus::Evaluated, (close == first_close).then(|| DetectorEvent {
                        open_time_unix: bar.open_time_unix,
                        close_time_unix: close,
                        close_price: bar.close.clone(),
                    })))
                }))),
            })
        }

        let (mut spec, input) = manual_fixture();
        spec.algorithm_id = "independent-search-fixture".into();
        spec.algorithm_version = "1".into();
        spec.algorithm_params = BTreeMap::from([("lookback".into(), json!(2))]);
        let module = ManualNumericModule {
            parameters: ManualParameterContract {
                algorithm_id: "independent-search-fixture", algorithm_version: "1",
                fields: || json!([{ "key":"lookback", "type":"integer", "min":1, "max":10 }]),
                validate_candidate: |_| Ok(()), max_warmup_minutes: |_| Ok(2),
            },
            prepare_detector: prepare,
        };
        let limits = StudyLimits { cpu_threads: 1, batch_size: 1, ..Default::default() };
        let cancel = CancelToken::new();
        let pause = CancelToken::new();
        let run = |split: bool, budgeted: bool| {
            let held = std::sync::Arc::new(());
            let grants = std::cell::Cell::new(0);
            let mut snapshots = Vec::new();
            let mut committed = None;
            let mut resumed = false;
            loop {
                let mut next = None;
                let control = ManualSearchControl {
                    cancel: &cancel, pause: &pause, resume_checkpoint: committed.as_deref(),
                    remaining_budget: Duration::from_secs(30), max_checkpoint_bytes: 4 * 1024 * 1024,
                };
                let before = grants.get();
                let checkpoint = |info: &ManualCheckpointInfo, bytes: &[u8]| {
                    assert_eq!(std::sync::Arc::strong_count(&held), 1, "slot held during checkpoint");
                    let mut state: ManualCheckpoint<Search, Option<ManualOriginalArchive>> = ciborium::de::from_reader(bytes).unwrap();
                    state.state.elapsed_nanos = 0;
                    state.state.progress.elapsed_seconds = 0.0;
                    let mut normalized = Vec::new();
                    ciborium::ser::into_writer(&state, &mut normalized).unwrap();
                    snapshots.push(normalized);
                    if split && !resumed && info.sequence == 1 {
                        next = Some(bytes.to_vec());
                        Ok(CheckpointAction::Suspend)
                    } else {
                        Ok(CheckpointAction::Continue)
                    }
                };
                let exit = if budgeted {
                    search_manual_budgeted(&spec, &input, &limits, control, |_| {}, checkpoint, Some(&module),
                        &|wanted, bytes, _| {
                            assert_eq!((wanted, bytes), (1, limits.max_working_bytes));
                            assert_eq!(std::sync::Arc::strong_count(&held), 1);
                            grants.set(grants.get() + 1);
                            Some((1, Box::new(held.clone())))
                        })
                } else {
                    search_registered_manual(&spec, &input, &limits, control, |_| {}, checkpoint, &module)
                }.unwrap();
                if budgeted {
                    assert!(grants.get() > before, "missing admission on start or resume");
                    assert_eq!(std::sync::Arc::strong_count(&held), 1);
                }
                match exit {
                    ManualSearchExit::Suspended(info) => {
                        assert_eq!(info.sequence, 1);
                        assert!(!resumed);
                        committed = Some(next.expect("committed checkpoint"));
                        let identity = ManualCheckpointIdentity {
                            snapshot_hash: &input.snapshot_hash, captured_at: &input.captured_at,
                            observation_cutoff: manual_forecast_observation_cutoff(&spec, &input).unwrap(),
                        };
                        let (stopped, archive) = export_registered_manual_partial(&spec, identity, &limits,
                            committed.as_deref().unwrap(), 4 * 1024 * 1024, Some(&module)).unwrap();
                        assert_eq!(stopped.reason, TerminationReason::Cancelled);
                        assert_eq!(archive.unwrap().minutes.points.len(), 1);
                        resumed = true;
                    }
                    ManualSearchExit::Completed { mut outcome, original_archive } => {
                        assert_eq!(resumed, split);
                        outcome.progress.elapsed_seconds = 0.0;
                        break (outcome, original_archive.expect("nonempty result must build the archive"), snapshots);
                    }
                }
            }
        };
        let reference = run(false, false);
        assert_eq!(reference.0.progress.evaluated_candidates, 2);
        assert!(reference.0.best.as_ref().unwrap().score > 0.0);
        assert_eq!(reference.0.baseline.as_ref().unwrap().setup_count, 1);
        assert_eq!(reference.1.minutes.points.len(), 1);
        assert_eq!(run(true, false), reference, "frontier, outcome, and ledger after a real resume");
        assert_eq!(run(true, true), reference, "budgeted module must preserve the same resume and archive");
    }

    #[test]
    fn manual_newer_promotion_interruption_keeps_complete_incumbent_and_archive() {
        let (spec,input)=manual_fixture();
        let limits=StudyLimits{cpu_threads:1,batch_size:1,max_setups_per_candidate:6,..Default::default()};
        let mut baseline_spec=spec.clone();baseline_spec.max_trials=1;
        let (baseline,baseline_archive)=run_study_with_original_minutes(&baseline_spec,&input,&limits,&CancelToken::new(),|_|{}).unwrap();
        let baseline=baseline.best.unwrap();let baseline_archive=baseline_archive.unwrap().minutes;
        let (complete,_)=run_study_with_original_minutes(&spec,&input,&limits,&CancelToken::new(),|_|{}).unwrap();
        let legacy=run_study(&spec,&input,&limits,&CancelToken::new(),|_|{}).unwrap();
        assert_eq!(complete.best,legacy.best,"completed multi-promotion science is unchanged");
        assert_eq!(complete.baseline,legacy.baseline);assert_eq!(complete.reason,legacy.reason);
        assert!(complete.best.as_ref().unwrap().score>baseline.score,"fixture must really promote a newer candidate");
        assert_eq!(complete.best.unwrap().trial_index,1);
        for timeout in [false,true] {
            let mut request=spec.clone();if timeout {request.max_seconds=1;}
            let token=CancelToken::new();let mut archive=None;let mut reached=None;let mut promotions=Vec::new();
            let mut observer=|trial,closed,deadline:Instant| {
                if trial==1 && closed==1 {
                    reached=Some((trial,closed));
                    if timeout {std::thread::sleep(deadline.saturating_duration_since(Instant::now()));}
                    else {token.cancel();}
                }
            };
            let exit=run_engine(&request,&input,&limits,&token,|update| {
                if let Some(best)=update.incumbent {promotions.push(best.trial_index);}
            },EngineMode{continuous:None,resume:None,manual_minutes:Some(&mut archive),prepare_detector:Evaluator::Bars(prepare_spike),parameters:SearchParameters::Numeric(None),manual_capture_observer:Some(&mut observer)}).unwrap();
            let ContinuousSearchExit::Completed(outcome)=exit else {panic!("manual study cannot suspend");};
            assert_eq!(reached,Some((1,1)),"interruption is inside the real newer capture");
            assert_eq!(outcome.reason,if timeout {TerminationReason::TimeBudget} else {TerminationReason::Cancelled});
            assert_eq!(promotions,vec![0],"incomplete newer candidate must never be published");
            let best=outcome.best.unwrap();assert_eq!(best.trial_index,baseline.trial_index);
            assert_eq!(best.score,baseline.score);assert_eq!(best.params,baseline.params);
            assert_eq!(best.analytics,baseline.analytics);assert_eq!(best.matrix,baseline.matrix);
            assert_eq!(archive.unwrap(),baseline_archive,"prior ledger survives byte-for-byte");
            assert_eq!(outcome.detector_passes,4,"two evaluations and two captures, no post-stop pass");
        }
    }

    #[test]
    fn manual_archive_point_and_byte_boundaries_and_empty_pair_are_explicit() {
        use crate::continuous::SelectedMinuteCapture;
        let (spec,_)=manual_fixture();let pair=ContinuousCaptureCell{tp_pct:20.0,sl_pct:1.0};
        let bytes=SelectedMinuteCapture::manual_budget_bytes(&spec,6).unwrap();
        let mut limits=StudyLimits{max_setups_per_candidate:6,max_working_bytes:bytes-1,..Default::default()};
        assert_eq!(SelectedMinuteCapture::manual(&spec,pair,6,&limits).err(),Some(StudyError::ResourceLimit{
            resource:"manual_minute_working_bytes".into(),limit:bytes-1,requested:bytes}));
        limits.max_working_bytes=bytes;
        assert!(SelectedMinuteCapture::manual(&spec,pair,6,&limits).is_ok());
        assert!(matches!(SelectedMinuteCapture::manual(&spec,pair,7,&limits),Err(StudyError::ResourceLimit{resource,limit:6,requested:7}) if resource=="selected_minute_points"));
        let unlimited=StudyLimits{max_setups_per_candidate:100_001,..Default::default()};
        assert!(matches!(SelectedMinuteCapture::manual(&spec,pair,100_001,&unlimited),Err(StudyError::ResourceLimit{resource,limit:100_000,requested:100_001}) if resource=="selected_minute_points"));
        let token=CancelToken::new();let passes=AtomicUsize::new(0);
        let control=Control{cancel:&token,deadline:Instant::now()+Duration::from_secs(30),detector_passes:&passes};
        let mut matrix=crate::evaluation::empty_matrix(&spec);
        let empty=SelectedMinuteCapture::manual(&spec,pair,0,&limits).unwrap().finish(&matrix,&control).unwrap().unwrap();
        assert!(empty.points.is_empty(),"selected-but-empty capture is Some, not interrupted None");
        assert_eq!(empty.evaluator,MANUAL_SELECTED_MINUTES_EVALUATOR);
        assert!(select_robust_cell(&matrix,&spec.tp_levels,&spec.sl_levels,1).unwrap().is_none(),"existing selector cannot admit an empty winner");
        let mut capture=SelectedMinuteCapture::manual(&spec,pair,6,&limits).unwrap();
        for n in 0..6 {matrix[0].tp_count+=1;capture.record_model(spec.from_unix,(n,0),&matrix[0],true).unwrap();capture.record(spec.from_unix,(n,0),&matrix[0]).unwrap();}
        matrix[0].closed_count=6;
        assert!(matches!(capture.record(spec.from_unix,(5,0),&matrix[0]),Err(StudyError::ResourceLimit{limit:6,requested:7,..})));
        let archive=capture.finish(&matrix,&control).unwrap().unwrap();
        assert_eq!(archive.points.len(),1);assert_eq!(archive.points.capacity(),6);
        assert_eq!((archive.points[0].closed_count,archive.points[0].tp_count,archive.points[0].sum_r),(6,6,120.0));
        assert!(serde_json::to_vec(&archive).unwrap().len()<=256+6*256,"encoding stays within reserved output bytes");
    }

    #[test]
    fn manual_search_reserves_both_archives_and_returns_an_owned_frozen_snapshot() {
        use crate::continuous::SelectedMinuteCapture;
        let (mut spec,mut input)=manual_fixture();spec.max_trials=1;
        let limits=StudyLimits{cpu_threads:1,batch_size:1,max_setups_per_candidate:6,max_working_bytes:1,..Default::default()};
        let requested=|error:StudyError|match error {StudyError::ResourceLimit{resource,requested,..}=>{assert_eq!(resource,"search_working_bytes");requested},error=>panic!("unexpected {error:?}")};
        let old=requested(run_study(&spec,&input,&limits,&CancelToken::new(),|_|{}).unwrap_err());
        let new=requested(run_study_with_original_minutes(&spec,&input,&limits,&CancelToken::new(),|_|{}).unwrap_err());
        assert_eq!(new-old,2*SelectedMinuteCapture::manual_budget_bytes(&spec,6).unwrap());
        let tight=StudyLimits{max_working_bytes:new,..limits.clone()};
        assert!(matches!(run_study_with_original_minutes(&spec,&input,&tight,&CancelToken::new(),|_|{}),Err(StudyError::ResourceLimit{resource,..}) if resource=="candidate_working_bytes"));
        let limits=StudyLimits{max_working_bytes:128*1024*1024,..limits};
        let before=format!("{input:?}");
        let (outcome,archive)=run_study_with_original_minutes(&spec,&input,&limits,&CancelToken::new(),|_|{}).unwrap();
        assert_eq!(format!("{input:?}"),before);
        let archive=archive.unwrap();let saved=archive.clone();
        assert!(archive.observation_cutoff>spec.to_unix,"manual observation retains the post-signal full horizon");
        assert_eq!(archive.observation_cutoff,required_input_bounds(&spec).unwrap().candles_to_unix);
        assert!(!serde_json::to_string(&outcome).unwrap().contains("original-manual-close-1"));
        drop(outcome);input.instruments.clear();drop(input);drop(spec);
        assert_eq!(archive,saved,"archive owns only scalar values and outlives all search/input owners");
    }

    #[test]
    fn manual_zero_closed_matrix_cannot_manufacture_a_winner_or_archive() {
        let (mut spec,input)=manual_fixture();spec.max_trials=1;
        // With zero shift the unchanged positive gate rejects the zero move.
        spec.analytics_params.price_change_pct=Some(1.0);
        let limits=StudyLimits{cpu_threads:1,batch_size:1,max_setups_per_candidate:6,..Default::default()};
        let candidate=StudyCandidate{params:spec.algorithm_params.clone(),analytics:spec.analytics_params.clone()};
        let evaluated=crate::evaluate_candidate(&spec,&input,&candidate,&limits,&CancelToken::new()).unwrap().unwrap();
        assert_eq!(evaluated.matrix[0].closed_count,0);
        assert_eq!(evaluated.matrix[0].price_change_filtered_count,6);
        assert!(select_robust_cell(&evaluated.matrix,&spec.tp_levels,&spec.sl_levels,spec.min_closed_per_cell).unwrap().is_none());
        let (outcome,archive)=run_study_with_original_minutes(&spec,&input,&limits,&CancelToken::new(),|_|{}).unwrap();
        assert!(outcome.best.is_none()&&archive.is_none());
        assert_eq!(outcome.baseline,Some(evaluated.summary));
    }

    #[test]
    fn manual_promotion_charges_the_reserved_temporary_archive_only_once() {
        use crate::continuous::SelectedMinuteCapture;
        let (spec,input)=manual_fixture();
        let limits=StudyLimits{cpu_threads:1,batch_size:1,max_setups_per_candidate:6,..Default::default()};
        let candidate=StudyCandidate{params:spec.algorithm_params.clone(),analytics:spec.analytics_params.clone()};
        let token=CancelToken::new();
        let requested=|error:StudyError,expected:&str|match error {
            StudyError::ResourceLimit{resource,requested,..}=>{assert_eq!(resource,expected);requested},
            error=>panic!("unexpected {error:?}"),
        };
        // Measure the unchanged standalone evaluator's real admission boundary
        // from its base and first setup. All six fixture setups have equal size;
        // exact success and one-byte-below failure below independently check T.
        let tiny=StudyLimits{max_working_bytes:1,..limits.clone()};
        let base=requested(crate::evaluate_candidate(&spec,&input,&candidate,&tiny,&token).unwrap_err(),"candidate_working_bytes");
        let base_limit=StudyLimits{max_working_bytes:base,..limits.clone()};
        let first=requested(crate::evaluate_candidate(&spec,&input,&candidate,&base_limit,&token).unwrap_err(),"candidate_working_bytes");
        let evaluator=base+(first-base)*6;
        let exact=StudyLimits{max_working_bytes:evaluator,..limits.clone()};
        let evaluated=crate::evaluate_candidate(&spec,&input,&candidate,&exact,&token).unwrap().unwrap();
        assert_eq!(evaluated.summary.setup_count,6);
        let below=StudyLimits{max_working_bytes:evaluator-1,..limits.clone()};
        assert_eq!(crate::evaluate_candidate(&spec,&input,&candidate,&below,&token).unwrap_err(),StudyError::ResourceLimit{
            resource:"candidate_working_bytes".into(),limit:evaluator-1,requested:evaluator});
        let search=requested(run_study(&spec,&input,&tiny,&token,|_|{}).unwrap_err(),"search_working_bytes");
        let archive=SelectedMinuteCapture::manual_budget_bytes(&spec,6).unwrap();
        let needed=search+2*archive+evaluator;
        let cap=StudyLimits{max_working_bytes:needed,..limits.clone()};
        let mut promotions=Vec::new();
        let result=run_study_with_original_minutes(&spec,&input,&cap,&token,|update| {
            if let Some(best)=update.incumbent {promotions.push(best.trial_index);}
        });
        assert!(result.is_ok(),"S0={search}, A={archive}, T={evaluator}, global={needed} fits two archives, not three: {result:?}");
        let (outcome,ledger)=result.unwrap();
        assert_eq!(promotions,vec![0,1],"the boundary must allow real replacement of an existing incumbent");
        assert_eq!(outcome.detector_passes,4);
        let legacy=run_study(&spec,&input,&limits,&token,|_|{}).unwrap();
        assert_eq!(outcome.best,legacy.best);assert_eq!(outcome.baseline,legacy.baseline);
        let ledger=ledger.unwrap().minutes;let best=outcome.best.unwrap();
        assert_eq!(ledger.points.iter().map(|point|point.closed_count).sum::<u64>(),best.matrix[0].closed_count as u64);
        let below=StudyLimits{max_working_bytes:needed-1,..limits};
        assert_eq!(run_study_with_original_minutes(&spec,&input,&below,&token,|_|{}).unwrap_err(),StudyError::ResourceLimit{
            resource:"candidate_working_bytes".into(),limit:evaluator-1,requested:evaluator});
        eprintln!("manual promotion boundary: S0={search}, A={archive}, T={evaluator}, accepted={needed}, rejected={}",needed-1);
    }

    fn toy_spec() -> StudyRequest {
        serde_json::from_value(json!({
            "algorithmId":"price_volume_spike", "algorithmVersion":"1.1.1",
            "algorithmParams":setups_domain::SpikeParams::default(), "analyticsParams":AnalyticsParams::default(),
            "instruments":[{"exchange":"bybit","category":"linear","symbol":"BTCUSDT"}],
            "fromUnix":120,"toUnix":180,"direction":"short","seed":42,"maxTrials":128,
            "algorithmSearch":{"priceGrowthPct":["4","6","8","10","12","14","16","18","20"],
                "windowMinutes":[1,2,3,4,5,6,7,8,9],"cooldownMinutes":[1,2,3,4,5,6,7,8,9]}
        })).unwrap()
    }

    #[test]
    fn setup_cap_is_inclusive_at_ten_thousand() {
        assert_eq!(limit("setups_per_candidate", 10_000, 10_000), Ok(()));
        assert_eq!(
            limit("setups_per_candidate", 10_001, 10_000),
            Err(StudyError::ResourceLimit {
                resource: "setups_per_candidate".into(),
                limit: 10_000,
                requested: 10_001,
            })
        );
    }

    #[test]
    fn in_domain_baseline_seeds_contexts_and_has_a_refinable_better_neighbor() {
        let spec = toy_spec();
        let mut search = Search::new(&spec).unwrap();
        let baseline = search.next().unwrap().unwrap();
        let coordinates = baseline
            .coordinates
            .clone()
            .expect("baseline lies in every searched domain");
        search.observe(&baseline, Some(10.0), 0);
        assert_eq!(search.records[0].coordinates, coordinates);
        assert_eq!(search.contexts(), vec![0]);
        search.initial_index = search.initial.len();
        let dim = search
            .dimensions
            .iter()
            .position(|d| d.key == "priceGrowthPct")
            .unwrap();
        search.sensitivity_step = dim;
        let next = search.root().unwrap().unwrap();
        assert_eq!(next.comparison, Some((0, dim, Some(10.0))));
        assert_ne!(next.coordinates.as_ref().unwrap()[dim], coordinates[dim]);
        search.observe(&next, Some(11.0), 1);
        assert_eq!(search.records[search.contexts()[0]].trial, 1);
        let mut outside = spec;
        outside
            .algorithm_params
            .insert("priceGrowthPct".into(), json!("21"));
        assert!(
            Search::new(&outside)
                .unwrap()
                .baseline_coordinates
                .is_none()
        );
    }

    #[test]
    fn multi_context_sensitivity_and_all_refinement_kinds_remain_available() {
        let spec = toy_spec();
        let mut search = Search::new(&spec).unwrap();
        for (trial, coords) in [vec![0, 0, 0], vec![4, 4, 4], vec![8, 8, 8]]
            .into_iter()
            .enumerate()
        {
            let proposal = search.build(coords, StudyPhase::Initial, None).unwrap();
            search.observe(&proposal, Some(trial as f64), trial);
        }
        search.baseline_sent = true;
        search.initial_index = search.initial.len();
        let mut compared = BTreeSet::new();
        for _ in 0..18 {
            let proposal = search.root().unwrap().unwrap();
            if let Some((context, dim, _)) = proposal.comparison {
                compared.insert((context, dim));
            }
        }
        assert!(compared.len() >= search.dimensions.len() * 3);
        search.sensitivity_step = usize::MAX;
        let base = search.records[search.contexts()[0]].coordinates.clone();
        let mut changed = Vec::new();
        for _ in 0..4 {
            let proposal = search.root().unwrap().unwrap();
            changed.push(
                proposal
                    .coordinates
                    .unwrap()
                    .iter()
                    .zip(&base)
                    .filter(|(a, b)| a != b)
                    .count(),
            );
        }
        assert_eq!(&changed[..3], &[1, 2, 3]); // fourth is continuing global exploration
    }

    #[test]
    fn toy_landscape_equal_budget_comparison_against_seeded_random() {
        let mut guided_total = 0.0;
        let mut random_total = 0.0;
        for seed in 0..8 {
            let mut spec = toy_spec();
            spec.seed = seed;
            let mut search = Search::new(&spec).unwrap();
            let objective = |coords: &[usize]| {
                let target = [6.0, 2.0, 5.0];
                -coords
                    .iter()
                    .zip(target)
                    .map(|(&x, t)| (x as f64 - t).powi(2))
                    .sum::<f64>()
            };
            let mut best = f64::NEG_INFINITY;
            for trial in 0..spec.max_trials {
                let proposal = search.next().unwrap().unwrap();
                let value = objective(proposal.coordinates.as_ref().unwrap());
                search.observe(&proposal, Some(value), trial);
                best = best.max(value);
            }
            guided_total += best;
            let mut random = StdRng::seed_from_u64(seed);
            let mut random_best = objective(search.baseline_coordinates.as_ref().unwrap());
            for _ in 1..spec.max_trials {
                random_best = random_best.max(objective(&[
                    random.random_range(0..9),
                    random.random_range(0..9),
                    random.random_range(0..9),
                ]));
            }
            random_total += random_best;
        }
        eprintln!(
            "8-seed sphere landscape, 128 trials: Plan A total={guided_total}, random total={random_total}; optimum=0"
        );
        assert!(
            guided_total >= random_total,
            "bounded heuristic should beat this fixed random reference, not a universal guarantee"
        );
        assert!(guided_total >= -8.0);
    }
}
