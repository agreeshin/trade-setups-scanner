import { cleanup, render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { resistanceAlgorithm } from "../../test/resistance-algorithm-fixture";
import { resistanceContinuousStudy } from "../../test/resistance-continuous-result-fixture";
import { getOptimizationStudy } from "../lib/optimization-api";
import { OptimizationResults } from "./optimization-results";
import type { OptimizationController } from "./use-optimization-studies";

const controller: OptimizationController = {
  byAlgorithm: {}, latestByAlgorithm: {}, active: null, ready: true, error: null,
  creating: false, cancelling: null, deleting: null, controlling: null, revision: 0,
  pause: vi.fn(), play: vi.fn(), start: vi.fn(), stop: vi.fn(), remove: vi.fn(), clearError: vi.fn(), refresh: vi.fn(),
};
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });

it("renders the published native continuous winner from a detail GET without legacy best fields or writes", async () => {
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(resistanceContinuousStudy)));
  vi.stubGlobal("fetch", fetch);
  const study = await getOptimizationStudy(61, new AbortController().signal);
  render(<OptimizationResults study={study} algorithm={resistanceAlgorithm} controller={controller} />);

  expect(screen.getByText("resistance-continuous-v1")).toBeInTheDocument();
  expect(screen.getByText("8 / 256")).toBeInTheDocument();
  expect(screen.getByText("12.5")).toBeInTheDocument();
  expect(screen.getByText("Лучший score: 0.28 R")).toBeInTheDocument();
  const params = screen.getByRole("region", { name: "Параметры native-кандидата" });
  expect(within(params).getAllByText("false")).toHaveLength(2);
  expect(within(params).getByText('{"leftMinutes":720,"rightMinutes":720,"confirmationMinutes":60}')).toBeInTheDocument();
  const matrix = screen.getByRole("table", { name: "Матрица native-результата" });
  expect(within(matrix).getByRole("columnheader", { name: "Blend R" })).toBeInTheDocument();
  expect(within(matrix).getByText("0.2800")).toBeInTheDocument();
  expect(within(matrix).getByText("0.1000")).toBeInTheDocument();
  expect(within(matrix).getByText("0.4000")).toBeInTheDocument();
  expect(screen.getByText(/Допуск post-chain и применение в live здесь не подтверждены/)).toBeInTheDocument();
  expect(screen.queryByText("Рекомендованная пара")).not.toBeInTheDocument();
  expect(screen.queryByText(/NaN|undefined/)).not.toBeInTheDocument();
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch.mock.calls[0]?.[0]).toBe("/v1/optimization-studies/61");
  const init = fetch.mock.calls[0]?.[1] as RequestInit | undefined;
  expect(init?.method ?? "GET").toBe("GET");
});

it("keeps a native no-winner result unavailable instead of inventing a zero score or legacy winner", async () => {
  const saved = structuredClone(resistanceContinuousStudy);
  const progress = { ...saved.progress, scorable_trials: 0, best_score: null };
  const wire = { ...saved, progress, result: { ...saved.result, best: null, progress } };
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(JSON.stringify(wire))));
  const study = await getOptimizationStudy(61, new AbortController().signal);
  render(<OptimizationResults study={study} algorithm={resistanceAlgorithm} controller={controller} />);
  expect(screen.getByText(/Нет оценимого native-кандидата/)).toBeInTheDocument();
  expect(screen.queryByRole("table")).not.toBeInTheDocument();
  expect(screen.queryByText("Лучший score: 0.00 R")).not.toBeInTheDocument();
  expect(screen.queryByText(/NaN|undefined/)).not.toBeInTheDocument();
});
