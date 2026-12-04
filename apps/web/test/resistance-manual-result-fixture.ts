import { resistanceAlgorithm } from "./resistance-algorithm-fixture";
import type { OptimizationStudy } from "../src/lib/optimization-api";

// Source-shaped manual_resistance_terminal.rs::project output, not an HTTP
// capture or proof that public native Manual admission has been enabled.
const progress = { phase: "cleanup", evaluatedCandidates: 8, scorableCandidates: 3,
  maxTrials: 8, elapsedSeconds: 12.5, bestScore: 0.5 };

export const resistanceManualStudy = {
  id: 62, origin: "manual", status: "completed", manualControl: null,
  spec: {
    algorithmId: "resistance_short", algorithmVersion: "1.0.0",
    algorithmParams: resistanceAlgorithm.params,
    algorithmSearch: { requireDivergence: [false, true] },
    analyticsParams: { clusterEnabled: true, clusterGapMinutes: 480, timeShiftMinutes: 0, priceChangePct: null },
    analyticsSearch: { clusterEnabled: [false, true], timeShiftMinutes: [0, 3], priceChangePct: [null, 1] },
    instruments: [{ exchange: "bybit", category: "linear", symbol: "BTCUSDT" }],
    fromUnix: 1794000000, toUnix: 1794086400, direction: "short", setupMaturity: 0.4,
    horizonMinutes: 10080, tpLevels: [4], slLevels: [2], minClosedPerCell: 1,
    minSetupsPerDay: 4, seed: 42, maxTrials: 8, maxSeconds: 3600,
    trendMode: "mean", trendBendDays: "linear", trendBlendLambda: 0.7,
  },
  progress,
  result: {
    progress, reason: "trial_budget",
    baseline: { score: 0, selectedSetupCount: 7, avgSetupsPerDay: 7, requiredSetupCount: 4 },
    invalidProposals: 2, nativeStudyHash: "b".repeat(64), nativeInputHash: "c".repeat(64), nativeResultVersion: 1,
    best: {
      score: 0.5, meanScore: 0.5, partial: false, trialIndex: 3,
      params: { ...resistanceAlgorithm.params, requireDivergence: false },
      analytics: { clusterEnabled: false, clusterGapMinutes: null, timeShiftMinutes: 3,
        priceChangePct: 1, setupMaturity: null, horizonMinutes: 10080 },
      matrix: [{ tpPct: 4, slPct: 2, riskExpectancy: 0.5, meanRiskExpectancy: 0.5,
        forecastRiskExpectancy: null, avgMovePct: null, closedCount: 6, tpCount: 3, slCount: 3,
        unclosedCount: 1, noDataCount: 0, priceChangeFilteredCount: 2 }],
      support: { score: 0.5, selectedSetupCount: 7, avgSetupsPerDay: 7, requiredSetupCount: 4 },
      provenance: { optimizerVersion: "resistance-native-study-1", seed: 42,
        snapshotHash: "a".repeat(64), capturedAt: "2026-11-07T21:20:00Z",
        nativeStudyHash: "b".repeat(64), nativeInputHash: "c".repeat(64),
        frozenInput: { version: 2, codec: "framed-cbor-2", kind: "resistance_hlc_1m" } },
      conclusions: [], trendMode: "mean", trendBendDays: "linear", trendBlendLambda: 0.7,
      forecast: null, observationCutoff: 1794086400,
    },
  },
  forecastBest: null, recommendedPair: null, error: null, events: [],
  createdAt: "2026-11-07T21:20:00Z", updatedAt: "2026-11-07T21:20:12Z",
} satisfies OptimizationStudy;
