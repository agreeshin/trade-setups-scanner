import { resistanceAlgorithm } from "./resistance-algorithm-fixture";
import type { OptimizationStudy } from "../src/lib/optimization-api";

// Sanitized source-shaped SearchResult v1, not a captured HTTP response or a
// legacy StudyBest. Nested native structs deliberately retain snake_case.
export const resistanceContinuousStudy = {
  id: 61, origin: "continuous", continuousGenerationId: 71, continuousSlotId: 4,
  status: "completed", manualControl: null,
  spec: {
    algorithmId: "resistance_short", algorithmVersion: "1.0.0",
    algorithmParams: resistanceAlgorithm.params, algorithmSearch: {},
    analyticsParams: { clusterEnabled: true, clusterGapMinutes: 480, timeShiftMinutes: 0, priceChangePct: null }, analyticsSearch: {},
    instruments: [{ exchange: "bybit", category: "linear", symbol: "BTCUSDT" }],
    fromUnix: 1794000000, toUnix: 1794086400, direction: "short", setupMaturity: 0,
    horizonMinutes: 10080, tpLevels: [4], slLevels: [2], minClosedPerCell: 1,
    minSetupsPerDay: 4, seed: 42, maxTrials: 256, maxSeconds: 3600,
    trendMode: "blend", trendBlendLambda: 0.6, trendBendDays: "linear",
    forecast: { method: "trend", version: 1, bendDays: "linear" },
  },
  progress: {
    committed_trials: 8, committed_packets: 2, scorable_trials: 3,
    attempted_proposals: 10, invalid_proposals: 2,
    committed_core_steps: 12345, committed_assessments: 234,
    best_score: 0.28, elapsed_ms: 12500,
    infeasible_trials: 1, last_infeasible: { trial_index: 6, observed_raw_at_least: 100001, allowed_raw: 100000 },
  },
  result: {
    format: "resistance-continuous-v1", nativeSpecSha256: "a".repeat(64),
    studyHash: "b".repeat(64), inputHash: "c".repeat(64),
    profile: { profile_id: "4", min_setups_per_day: 4, duration_seconds: 86400, required_setup_count: 4 },
    baseline: { trial_index: 0, eligible_setup_count: 7, objective_score: 0.1 },
    best: {
      trial: {
        trial_index: 3, candidate_id: "native-candidate-3", phase: "initial",
        params: { ...resistanceAlgorithm.params, requireDivergence: false, approachDistancePct: 0.5 },
        analytics: { clusterEnabled: false, clusterGapMinutes: 240, timeShiftMinutes: 3, priceChangePct: 0 },
      },
      research_hash: "d".repeat(64), objective_score: 0.28, mean_score: 0.1,
      eligible_setup_count: 7, has_neighbors: false,
      matrix: [{ tpPct: 4, slPct: 2, riskExpectancy: 0.28, meanRiskExpectancy: 0.1,
        forecastRiskExpectancy: 0.4, avgMovePct: null, closedCount: 6, tpCount: 3, slCount: 3,
        unclosedCount: 1, noDataCount: 0, priceChangeFilteredCount: 2 }],
      diagnostics: [], recommendation: null,
    },
    progress: {
      committed_trials: 8, committed_packets: 2, scorable_trials: 3,
      attempted_proposals: 10, invalid_proposals: 2,
      committed_core_steps: 12345, committed_assessments: 234,
      best_score: 0.28, elapsed_ms: 12500,
      infeasible_trials: 1, last_infeasible: { trial_index: 6, observed_raw_at_least: 100001, allowed_raw: 100000 },
    },
    reason: "trial_budget", failurePolicy: "continuous_setup_cap_infeasible",
    candidateSetupCap: 100000, baselineInfeasible: false,
  },
  forecastBest: null, recommendedPair: null, currentPresentation: { status: "unavailable", reason: "study_presentation_not_initialized" },
  error: null, events: [{ at: "2026-11-07T00:00:00Z", kind: "started", message: "Native search started" }],
  createdAt: "2026-11-07T00:00:00Z", updatedAt: "2026-11-07T00:00:12Z",
} satisfies OptimizationStudy;
