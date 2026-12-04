//! Lazy native Plan A proposals. State is bounded by trials and axis choices,
//! not their product; sensitivity prioritizes moves but never prunes an axis.
use super::*;
use crate::checkpoint::SearchRng;
use rand::{Rng, seq::SliceRandom};
use std::collections::BTreeSet;

struct Dimension {
    coordinate: Option<ResistanceCoordinate>,
    key: String,
    values: Vec<Value>,
}
pub(super) struct Proposal {
    pub trial: ResistanceStudyTrial,
    pub coordinates: Option<Vec<usize>>,
    pub key: String,
    comparison: Option<(usize, usize, Option<f64>)>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub trial: usize,
    pub packet: usize,
    pub key: String,
    pub phase: StudyPhase,
    pub coordinates: Option<Vec<usize>>,
    pub score_bits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub clustered: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub eligible: Option<usize>,
    pub core_steps: u64,
    pub assessments: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub research_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evaluation_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub infeasible: Option<ResistanceSetupCapInfeasibility>,
}
impl Record {
    pub fn score(&self) -> Option<f64> {
        self.score_bits.map(f64::from_bits)
    }
}
#[derive(Default)]
struct Influence {
    difference: f64,
    comparisons: usize,
    contexts: BTreeSet<usize>,
}
pub(super) struct Scheduler {
    dimensions: Vec<Dimension>,
    algorithm_dimensions: usize,
    initial: Vec<Vec<usize>>,
    initial_index: usize,
    baseline_sent: bool,
    sensitivity: usize,
    refinement: usize,
    enumeration: Vec<usize>,
    enumeration_finished: bool,
    seen: BTreeSet<String>,
    records: Vec<Record>,
    influence: Vec<Influence>,
    random: SearchRng,
    pub attempts: usize,
    pub invalid: usize,
    outside_infeasible_baseline: bool,
}
fn canonical_raw_params(params: &ResistanceShortParams) -> StudyResult<Value> {
    let mut params = serde_json::to_value(params).map_err(|e| invalid(e.to_string()))?;
    if params["requireDivergence"] == false {
        params
            .as_object_mut()
            .expect("typed parameters")
            .remove("divergence");
        params
            .as_object_mut()
            .expect("typed parameters")
            .remove("divergenceTimeframes");
    }
    Ok(params)
}
pub(super) fn raw_group_key(params: &ResistanceShortParams) -> StudyResult<String> {
    digest(&canonical_raw_params(params)?).map_err(Into::into)
}
fn candidate_key(
    params: &ResistanceShortParams,
    analytics: &AnalyticsParams,
) -> StudyResult<String> {
    let params = canonical_raw_params(params)?;
    let mut analytics = serde_json::to_value(analytics).map_err(|e| invalid(e.to_string()))?;
    if analytics["clusterEnabled"] == false {
        analytics
            .as_object_mut()
            .expect("typed analytics")
            .remove("clusterGapMinutes");
    }
    // Null remains distinct from an enabled zero/signed price gate.
    digest(&(params, analytics)).map_err(Into::into)
}
impl Scheduler {
    pub fn new(
        spec: &ResistanceNativeStudySpec,
        limits: &ResistanceStudyLimits,
    ) -> StudyResult<Self> {
        let mut dimensions = spec
            .plan
            .search
            .dimensions()
            .map(|(coordinate, values)| Dimension {
                coordinate: Some(coordinate),
                key: coordinate.key(),
                values: values.to_vec(),
            })
            .collect::<Vec<_>>();
        let algorithm_dimensions = dimensions.len();
        let mut total = dimensions.iter().map(|d| d.values.len()).sum::<usize>();
        for (key, values) in &spec.analytics_search {
            if values.is_empty() || values.len() > 4096 {
                return Err(invalid("analytics domains require 1..4096 choices"));
            }
            total = total
                .checked_add(values.len())
                .ok_or_else(|| invalid("domain size overflow"))?;
            bounded("domain_values", total, limits.max_domain_values)?;
            let mut canonical = Vec::with_capacity(values.len());
            for value in values {
                let mut params = spec.research.analytics.clone();
                crate::validation::analytics_with_value(&mut params, key, value)
                    .map_err(|e| invalid(e.to_string()))?;
                let value =
                    serde_json::to_value(params).map_err(|e| invalid(e.to_string()))?[key].clone();
                if canonical.contains(&value) {
                    return Err(invalid("duplicate canonical analytics choice"));
                }
                canonical.push(value);
            }
            canonical.sort_by(|a, b| match (a.as_f64(), b.as_f64()) {
                (Some(a), Some(b)) => a.total_cmp(&b),
                _ => a.to_string().cmp(&b.to_string()),
            });
            if key == "clusterGapMinutes"
                && !spec.research.analytics.cluster_enabled
                && spec
                    .analytics_search
                    .get("clusterEnabled")
                    .is_none_or(|v| v.iter().all(|v| v == &Value::Bool(false)))
            {
                continue;
            }
            dimensions.push(Dimension {
                coordinate: None,
                key: key.clone(),
                values: canonical,
            });
        }
        bounded("domain_values", total, limits.max_domain_values)?;
        let mut random = SearchRng::new(spec.seed, true);
        let dims = dimensions.len();
        let count = if dims == 0 {
            0
        } else {
            spec.max_trials
                .saturating_sub(1)
                .min((dims * 2).clamp(4, 64))
                .min((spec.max_trials / 8).max(4))
        };
        let mut initial = vec![vec![0; dims]; count];
        for (index, dimension) in dimensions.iter().enumerate() {
            let mut strata = (0..count).collect::<Vec<_>>();
            strata.shuffle(&mut random);
            for row in 0..count {
                initial[row][index] = ((2 * strata[row] + 1) * dimension.values.len()
                    / (2 * count))
                    .min(dimension.values.len() - 1);
            }
        }
        Ok(Self {
            dimensions,
            algorithm_dimensions,
            initial,
            initial_index: 0,
            baseline_sent: false,
            sensitivity: 0,
            refinement: 0,
            enumeration: vec![0; dims],
            enumeration_finished: false,
            seen: BTreeSet::new(),
            records: Vec::new(),
            influence: (0..dims).map(|_| Influence::default()).collect(),
            random,
            attempts: 0,
            invalid: 0,
            outside_infeasible_baseline: false,
        })
    }
    fn baseline_coordinates(&self, spec: &ResistanceNativeStudySpec) -> Option<Vec<usize>> {
        let params = serde_json::to_value(&spec.plan.base).expect("typed parameters serialize");
        let analytics =
            serde_json::to_value(&spec.research.analytics).expect("typed analytics serialize");
        self.dimensions
            .iter()
            .map(|dimension| {
                let value = if let Some(coordinate) = dimension.coordinate {
                    params
                        .pointer(coordinate.pointer())
                        .expect("typed coordinate")
                } else {
                    &analytics[&dimension.key]
                };
                dimension.values.iter().position(|v| v == value)
            })
            .collect()
    }
    fn build(
        &self,
        spec: &ResistanceNativeStudySpec,
        scope: &str,
        index: usize,
        coordinates: Option<Vec<usize>>,
        phase: StudyPhase,
        comparison: Option<(usize, usize, Option<f64>)>,
    ) -> StudyResult<Proposal> {
        let mut analytics = spec.research.analytics.clone();
        let params = if let Some(coordinates) = &coordinates {
            let params = spec
                .plan
                .search
                .candidate(&spec.plan.base, &coordinates[..self.algorithm_dimensions])
                .map_err(|e| invalid(e.to_string()))?;
            for (dimension, choice) in self
                .dimensions
                .iter()
                .zip(coordinates)
                .skip(self.algorithm_dimensions)
            {
                crate::validation::analytics_with_value(
                    &mut analytics,
                    &dimension.key,
                    &dimension.values[*choice],
                )
                .map_err(|e| invalid(e.to_string()))?;
            }
            params
        } else {
            spec.plan.base.clone()
        };
        let key = candidate_key(&params, &analytics)?;
        let candidate_id = digest(&(scope, index, &key))?;
        Ok(Proposal {
            trial: ResistanceStudyTrial {
                trial_index: index,
                candidate_id,
                params,
                analytics,
                phase,
            },
            coordinates,
            key,
            comparison,
        })
    }
    fn contexts(&self) -> Vec<usize> {
        let mut indices = (0..self.records.len())
            .filter(|i| self.records[*i].coordinates.is_some())
            .collect::<Vec<_>>();
        indices.sort_by(|a, b| {
            let left = self.records[*a].score().unwrap_or(f64::NEG_INFINITY);
            let right = self.records[*b].score().unwrap_or(f64::NEG_INFINITY);
            if left == right {
                self.records[*a].trial.cmp(&self.records[*b].trial)
            } else {
                right.total_cmp(&left)
            }
        });
        indices.truncate(4);
        indices
    }
    fn enumerated(&mut self) -> Option<Vec<usize>> {
        if self.enumeration_finished {
            return None;
        }
        let result = self.enumeration.clone();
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
        Some(result)
    }
    fn root(
        &mut self,
        spec: &ResistanceNativeStudySpec,
    ) -> Option<(Vec<usize>, StudyPhase, Option<(usize, usize, Option<f64>)>)> {
        if self.dimensions.is_empty() {
            return None;
        }
        if self.initial_index < self.initial.len() {
            let c = self.initial[self.initial_index].clone();
            self.initial_index += 1;
            return Some((c, StudyPhase::Initial, None));
        }
        let contexts = self.contexts();
        let dims = self.dimensions.len();
        if !contexts.is_empty() && self.sensitivity < (dims * 6).min(spec.max_trials / 6) {
            let step = self.sensitivity;
            self.sensitivity += 1;
            let context = contexts[(step / dims) % contexts.len()];
            let dim = step % dims;
            let record = &self.records[context];
            let mut coords = record.coordinates.clone().expect("context coordinates");
            let width = self.dimensions[dim].values.len();
            let stride = (width / 2).max(1);
            coords[dim] = if (step / (dims * contexts.len())).is_multiple_of(2) {
                (coords[dim] + stride) % width
            } else {
                (coords[dim] + width - stride.min(width)) % width
            };
            return Some((
                coords,
                StudyPhase::Sensitivity,
                Some((record.trial, dim, record.score())),
            ));
        }
        let step = self.refinement;
        self.refinement += 1;
        if contexts.is_empty() || step % 4 == 3 {
            return Some((
                self.dimensions
                    .iter()
                    .map(|d| self.random.random_range(0..d.values.len()))
                    .collect(),
                StudyPhase::Refinement,
                None,
            ));
        }
        let mut coords = self.records[contexts[(step / 4) % contexts.len()]]
            .coordinates
            .clone()
            .expect("context coordinates");
        let mut priority = (0..dims).collect::<Vec<_>>();
        priority.sort_by(|a, b| {
            let effect = |i: usize| {
                self.influence[i].difference / self.influence[i].comparisons.max(1) as f64
            };
            effect(*b).total_cmp(&effect(*a)).then(a.cmp(b))
        });
        let count = match step % 4 {
            0 => 1,
            1 => 2.min(dims),
            _ => dims,
        };
        let stage = (self.committed() * 4 / spec.max_trials).min(3);
        for offset in 0..count {
            let dim = priority[(step / 4 + offset) % dims];
            let width = self.dimensions[dim].values.len();
            let stride = ((width / 2) >> stage).max(1);
            coords[dim] = if self.random.random_bool(0.5) {
                (coords[dim] + stride) % width
            } else {
                (coords[dim] + width - stride.min(width)) % width
            };
        }
        Some((coords, StudyPhase::Refinement, None))
    }
    pub fn packet(
        &mut self,
        spec: &ResistanceNativeStudySpec,
        scope: &str,
        mut stopped: impl FnMut() -> bool,
    ) -> StudyResult<Vec<Proposal>> {
        if !self.baseline_sent {
            if stopped() {
                return Ok(Vec::new());
            }
            self.baseline_sent = true;
            self.attempts += 1;
            let mut baseline = self.build(spec, scope, 0, None, StudyPhase::Initial, None)?;
            baseline.coordinates = self.baseline_coordinates(spec);
            self.seen.insert(baseline.key.clone());
            return Ok(vec![baseline]);
        }
        let count = spec.packet_size.min(spec.max_trials - self.committed());
        let mut packet = Vec::with_capacity(count);
        let mut misses = 0;
        while packet.len() < count {
            if stopped() {
                break;
            }
            if self.attempts >= spec.max_trials * 128 + 4096 {
                return Err(ResistanceStudyError::ResourceLimit {
                    resource: "proposal_attempts",
                    requested: self.attempts as u128,
                    limit: (spec.max_trials * 128 + 4096) as u128,
                });
            }
            self.attempts += 1;
            let enumerated = misses >= 16 || self.attempts.is_multiple_of(5);
            let root = if enumerated {
                match self.enumerated() {
                    Some(c) => Some((c, StudyPhase::Refinement, None)),
                    None if misses >= 16 => None,
                    None => self.root(spec),
                }
            } else {
                self.root(spec)
            };
            let Some((coords, phase, comparison)) = root else {
                break;
            };
            let proposal = match self.build(
                spec,
                scope,
                self.committed() + packet.len(),
                Some(coords),
                phase,
                comparison,
            ) {
                Ok(proposal) => proposal,
                Err(ResistanceStudyError::InvalidRequest(_)) => {
                    self.invalid += 1;
                    misses += 1;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if !self.seen.insert(proposal.key.clone()) {
                misses += 1;
                continue;
            }
            packet.push(proposal);
            misses = 0;
        }
        Ok(packet)
    }
    pub fn observe(&mut self, proposal: &Proposal, record: Record) {
        if let Some((context, dim, Some(parent))) = proposal.comparison {
            if let Some(score) = record.score() {
                let effect = &mut self.influence[dim];
                effect.difference += (score - parent).abs();
                effect.comparisons += 1;
                effect.contexts.insert(context);
            }
        }
        self.records.push(record);
    }
    #[cfg(test)]
    pub fn dimensions(&self) -> usize {
        self.dimensions.len()
    }
    pub fn committed(&self) -> usize {
        self.records.len() + usize::from(self.outside_infeasible_baseline)
    }
    pub fn observe_outside_infeasible_baseline(&mut self) {
        self.outside_infeasible_baseline = true;
    }
}
