//! Opt-in algorithm projection of the native manual UI request, not HTTP admission.
//! The future full request mapper must validate the remaining study fields before
//! persistence. This projection owns at most 16*64 choices, never their product;
//! dropping the returned plan releases all retained parameter/domain data.
use serde::Deserialize;
use setups_domain::{
    RecommendationDirection,
    resistance::{
        RESISTANCE_SHORT_ALGORITHM_ID, RESISTANCE_SHORT_ALGORITHM_VERSION, ResistanceSearchDomains,
        ResistanceShortParams,
    },
};
use setups_optimizer::{ResistanceBatchPlan, StudyError};

/// Field names/types match buildOptimizationSpec. Other top-level study fields
/// are deliberately outside this projection; unknown algorithm leaves/axes are
/// rejected by the canonical domain deserializers, not silently discarded.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlgorithmRequest {
    algorithm_id: String,
    algorithm_version: String,
    direction: RecommendationDirection,
    algorithm_params: ResistanceShortParams,
    #[serde(default)]
    algorithm_search: ResistanceSearchDomains,
}

impl AlgorithmRequest {
    /// Also used by a future full typed request after bounded body decoding.
    pub fn into_plan(self, max_domain_values: usize) -> Result<ResistanceBatchPlan, StudyError> {
        let invalid = |message: &str| StudyError::InvalidRequest(message.into());
        if self.algorithm_id != RESISTANCE_SHORT_ALGORITHM_ID {
            return Err(invalid("unknown native manual algorithm"));
        }
        if self.algorithm_version != RESISTANCE_SHORT_ALGORITHM_VERSION {
            return Err(invalid("algorithm_version_changed"));
        }
        if self.direction != RecommendationDirection::Short {
            return Err(invalid("resistance_short supports SHORT only"));
        }
        let count = self
            .algorithm_search
            .dimensions()
            .map(|(_, values)| values.len())
            .sum();
        if count > max_domain_values {
            return Err(StudyError::ResourceLimit {
                resource: "domain_values".into(),
                limit: max_domain_values,
                requested: count,
            });
        }
        Ok(ResistanceBatchPlan {
            base: self.algorithm_params,
            search: self.algorithm_search,
        })
    }
}

/// Check the request byte budget before decoding any owned request data.
/// A successful result validates only the algorithm projection, not the full
/// study, analytics/frequency policy, source scope or caller authorization.
pub fn decode_algorithm_plan(
    body: &[u8],
    max_request_bytes: usize,
    max_domain_values: usize,
) -> Result<ResistanceBatchPlan, StudyError> {
    if body.len() > max_request_bytes {
        return Err(StudyError::ResourceLimit {
            resource: "request_bytes".into(),
            limit: max_request_bytes,
            requested: body.len(),
        });
    }
    serde_json::from_slice::<AlgorithmRequest>(body)
        .map_err(|error| {
            StudyError::InvalidRequest(format!("invalid native algorithm request: {error}"))
        })?
        .into_plan(max_domain_values)
}

#[cfg(test)]
#[path = "manual_resistance_request_tests.rs"]
mod tests;
