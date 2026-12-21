//! Isolated, bounded optimizer computations. No network, database or shared caches.
mod checkpoint;
mod continuous;
mod evaluation;
pub use evaluation::triangles::{replay_saved_triangle_groups, evaluate_saved_triangle_candidate, search_saved_triangles, SavedTriangleGroups};
pub use evaluation::triangles::{GEOMETRY_TRACKING_BYTES_PER_FRAME, GeometryReplay, TriangleInputHash, TriangleReplayStats, export_triangle_partial, replay_directional_observed, replay_directional_triangle_prefix, replay_geometry_observed, replay_triangle_prefix};
mod exact_minutes;
pub use exact_minutes::{ExactOhlcv, SnapshotCandle, exact_minutes};
mod frequency;
mod input_codec;
pub use input_codec::triangles as triangle_input_codec;
mod search;
pub mod manual_replay;
mod types;
mod validation;
pub mod resistance_evaluation;
pub use resistance_evaluation::*;

pub use checkpoint::{
    CheckpointAction, ContinuousCheckpointInfo, ContinuousSearchControl, ContinuousSearchExit,
    ManualCheckpointIdentity, ManualCheckpointInfo, ManualSearchControl, ManualSearchExit,
};
pub use checkpoint::{
    FORMAT_VERSION as CONTINUOUS_CHECKPOINT_VERSION,
    RNG_VERSION as CONTINUOUS_CHECKPOINT_RNG_VERSION,
    MANUAL_FORMAT_VERSION as MANUAL_CHECKPOINT_VERSION,
};
pub use continuous::*;
pub use evaluation::{canonical_candidate_key, evaluate_candidate, score_matrix, snapshot_bytes};
pub use evaluation::manual_forecast_observation_cutoff;
pub use evaluation::{DetectorEvent, InputStats, PrepareDetector, PreparedDetector};
pub use evaluation::triangles::{search_bound_triangles, export_bound_partial};
pub use evaluation::triangles::{TrianglePrefix, evaluate_triangle_candidate, search_triangles, search_triangles_resumable, search_triangles_budgeted};
pub use evaluation::triangles::{search_directional_continuous, search_bound_continuous, replay_bound_winner};
pub use evaluation::triangles::{DirectionalWinnerReplay, analyze_directional_replay, recommend_directional, replay_directional_winner};
mod trend;
pub use trend::score_period_mean;
pub use input_codec::{
    FrozenInputCodecLimits, FrozenInputDigest, read_frozen_input, write_frozen_input,
};
pub use search::run_study;
pub use search::{admit_manual_triangles, canonical_triangle_candidate_key, normalize_continuous_triangles, prepare_directional_triangle_search};
pub use search::{directional_checkpoint_sequence, triangle_checkpoint_sequence};
#[cfg(feature = "replay-test-support")]
pub use search::triangle_checkpoint_frontier;
pub use search::run_study_with_original_minutes;
pub use search::{search_continuous_resumable, search_continuous_budgeted, search_continuous_packets};
pub use search::{search_manual_resumable, search_manual_budgeted, export_manual_checkpoint_partial};
pub use search::{ManualNumericModule, export_registered_manual_partial, search_registered_manual};
pub use setups_replay::CancelToken;
pub use types::*;
pub use validation::{ManualParameterContract, default_parameter_descriptors, required_input_bounds, validate_registered_manual_request, validate_request};
pub use validation::parse_params as saved_algorithm_params;

pub const OPTIMIZER_VERSION: &str = "plan-a-3";
pub const CONTINUOUS_OPTIMIZER_VERSION: &str = "plan-a-continuous-1";
