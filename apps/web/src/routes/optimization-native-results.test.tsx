import { cleanup, render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { resistanceAlgorithm } from "../../test/resistance-algorithm-fixture";
import { resistanceContinuousStudy } from "../../test/resistance-continuous-result-fixture";
import { resistanceManualStudy } from "../../test/resistance-manual-result-fixture";
import { getOptimizationStudy } from "../lib/optimization-api";
import { OptimizationResults } from "./optimization-results";
import userEvent from "@testing-library/user-event";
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

it("renders running native envelope counters, elapsed and nullable interim score without a result or writes", async () => {
  const progress = { format: "resistance-continuous-v1" as const, native: resistanceContinuousStudy.progress, maxTrials: 256 };
  const wire = { ...resistanceContinuousStudy, status: "running", result: null, progress };
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(wire)));
  vi.stubGlobal("fetch", fetch);
  const study = await getOptimizationStudy(61, new AbortController().signal);
  const before = JSON.stringify(study);
  const view = render(<OptimizationResults study={study} algorithm={resistanceAlgorithm} controller={controller} />);
  expect(screen.getByText("Сохранённый прогресс native-поиска")).toBeInTheDocument();
  expect(screen.getByText("8 / 256")).toBeInTheDocument();
  expect(screen.getByText("12.5")).toBeInTheDocument();
  expect(screen.getByText("Текущий лучший score").nextElementSibling).toHaveTextContent("0.28 R");
  expect(screen.queryByText(/NaN|undefined/)).not.toBeInTheDocument();
  expect(JSON.stringify(study)).toBe(before);
  const unavailable = { ...study, progress: { ...progress, native: { ...progress.native, best_score: null, scorable_trials: 0 } } };
  view.rerender(<OptimizationResults study={unavailable} algorithm={resistanceAlgorithm} controller={controller} />);
  expect(screen.getByText("Ещё нет оценимого кандидата")).toBeInTheDocument();
  expect(screen.queryByText("0.00 R")).not.toBeInTheDocument();
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("renders the native original selected pair independently of the objective score and forecast-best pair", async () => {
  const saved = { ...resistanceContinuousStudy,
    recommendedPair: { tpPct: 4, slPct: 2, meanR: -0.75, forecastR: 0.91, decisionR: 0.2468, adaptiveAccepted: true },
    forecastBest: { tpPct: 14, slPct: 6, forecastR: 1.23, meanR: 0.2 } };
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(saved)));
  vi.stubGlobal("fetch", fetch);
  const study = await getOptimizationStudy(61, new AbortController().signal);
  render(<OptimizationResults study={study} algorithm={resistanceAlgorithm} controller={controller} />);
  expect(screen.getByText("Лучший score: 0.28 R")).toBeInTheDocument();
  const pair = within(screen.getByRole("region", { name: "Рекомендованная пара" }));
  expect(pair.getByText("4% / 2%")).toBeInTheDocument();
  expect(pair.getByText("-0.75 R")).toBeInTheDocument();
  expect(pair.getByText("0.91 R")).toBeInTheDocument();
  expect(pair.getByText("0.25 R")).toBeInTheDocument();
  expect(pair.queryByText("14% / 6%")).not.toBeInTheDocument();
  expect(pair.getByText(/Это не статус текущего профиля/)).toBeInTheDocument();
  expect(pair.getByText(/исходное поколение #71/)).toBeInTheDocument();
  const comparison = screen.getByRole("region", { name: "Лучшая forecast-пара" });
  expect(within(comparison).getAllByRole("definition").map((item) => item.textContent)).toEqual(["1.23 R", "0.20 R", "14% / 6%"]);
  expect(within(comparison).getByText(/Сравнительный максимум чистого F, не рекомендация/)).toBeInTheDocument();
  expect(screen.getByRole("region", { name: "Рекомендованная пара" }).compareDocumentPosition(comparison) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  expect(screen.queryByText(/Допуск post-chain и применение в live здесь не подтверждены/)).not.toBeInTheDocument();
  expect(study).toEqual(saved);
  expect(fetch).toHaveBeenCalledTimes(1);
});

it.each([null, undefined])("keeps an absent native forecast unavailable without deriving a replacement (%s)", async (forecastBest) => {
  const wire = { ...resistanceContinuousStudy, forecastBest };
  const before = JSON.stringify(wire);
  const fetch = vi.fn().mockResolvedValue(new Response(before));
  vi.stubGlobal("fetch", fetch);
  const study = await getOptimizationStudy(61, new AbortController().signal);
  render(<OptimizationResults study={study} algorithm={resistanceAlgorithm} controller={controller} />);
  const comparison = within(screen.getByRole("region", { name: "Лучшая forecast-пара" }));
  expect(comparison.getByText("—")).toBeInTheDocument();
  expect(comparison.queryAllByRole("definition")).toHaveLength(0);
  expect(comparison.queryByText(/0\.00 R|0\.40 R|4% \/ 2%/)).not.toBeInTheDocument();
  expect(JSON.stringify(study)).toBe(before);
  expect(fetch).toHaveBeenCalledTimes(1);
});

it.each([false, true])("renders native Manual's public projection and original provenance without writes (partial=%s)", async (partial) => {
  const saved = structuredClone(resistanceManualStudy);
  const wire = { ...saved, status: partial ? "cancelled" : "completed",
    result: { ...saved.result, reason: partial ? "cancelled" : "trial_budget", best: { ...saved.result.best, partial } } };
  const fetch = vi.fn().mockResolvedValue(new Response(JSON.stringify(wire)));
  vi.stubGlobal("fetch", fetch);
  const study = await getOptimizationStudy(62, new AbortController().signal);
  const original = JSON.stringify(study);
  render(<OptimizationResults study={study} algorithm={resistanceAlgorithm} controller={controller} />);

  expect(screen.getByText("8 / 8")).toBeInTheDocument();
  expect(screen.getByText("12.5")).toBeInTheDocument();
  expect(screen.getByText("Лучший score: 0.50 R")).toBeInTheDocument();
  const params = within(screen.getByRole("region", { name: "Полные параметры результата" }));
  expect(params.getAllByText("false")).toHaveLength(2);
  expect(params.getByText('{"leftMinutes":720,"rightMinutes":720,"confirmationMinutes":60}')).toBeInTheDocument();
  expect(params.getByText("Time-shift, мин").nextElementSibling).toHaveTextContent("3");
  expect(params.getByText("Смещение цены, %").nextElementSibling).toHaveTextContent("1");
  expect(params.getByText("Разрыв кластера, ч").nextElementSibling).toHaveTextContent("null");
  expect(params.getByText("Зрелость сетапа в кластере").nextElementSibling).toHaveTextContent("null");
  const support = within(screen.getByRole("region", { name: "Поддержка результата" }));
  expect(support.getByText("Выбрано сетапов").nextElementSibling).toHaveTextContent("7");
  expect(support.getByText("Среднее сетапов в день").nextElementSibling).toHaveTextContent("7");
  expect(screen.getByText("resistance-native-study-1")).toBeInTheDocument();
  expect(screen.getByText('{"version":2,"codec":"framed-cbor-2","kind":"resistance_hlc_1m"}')).toBeInTheDocument();
  expect(screen.getByText("nativeInputHash").nextElementSibling).toHaveTextContent(saved.result.nativeInputHash);
  expect(screen.queryByText(/NaN|undefined|\[object Object\]/)).not.toBeInTheDocument();
  expect(screen.queryByText("resistance-continuous-v1")).not.toBeInTheDocument();
  expect(screen.getByText(/Сохранённая рекомендованная пара недоступна/)).toBeInTheDocument();
  await userEvent.click(screen.getByText("Матрица и поддержка результата", { selector: "summary" }));
  const matrix = within(screen.getByRole("table", { name: "Матрица и поддержка результата" }));
  expect(matrix.getAllByRole("cell").map((cell) => cell.textContent)).toEqual(["4.0000", "2.0000", "0.5000", "—", "6", "3", "3", "1", "0", "2"]);
  await userEvent.click(screen.getByRole("button", { name: "О лучшем результате" }));
  expect(screen.getByRole("tooltip")).toHaveTextContent(partial ? "Лучший из частично проверенных вариантов." : "Лучший из полностью проверенных вариантов в рамках бюджета.");
  expect(JSON.stringify(study)).toBe(original);
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch.mock.calls[0]?.[0]).toBe("/v1/optimization-studies/62");
  expect((fetch.mock.calls[0]?.[1] as RequestInit | undefined)?.method ?? "GET").toBe("GET");
});

it("keeps the native Manual no-winner projection empty without fabricating a score or provenance", async () => {
  const saved = structuredClone(resistanceManualStudy);
  const progress = { ...saved.progress, scorableCandidates: 0, bestScore: null };
  const wire = { ...saved, progress, result: { ...saved.result, progress, best: null, baseline: { ...saved.result.baseline, score: null } } };
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(JSON.stringify(wire))));
  const study = await getOptimizationStudy(62, new AbortController().signal);
  render(<OptimizationResults study={study} algorithm={resistanceAlgorithm} controller={controller} />);
  expect(screen.getByText(/Нет оценимого кандидата/)).toHaveTextContent("частотному порогу");
  expect(screen.queryByText(/Лучший score:/)).not.toBeInTheDocument();
  expect(screen.queryByText("optimizerVersion")).not.toBeInTheDocument();
  expect(screen.queryByRole("table")).not.toBeInTheDocument();
  expect(screen.queryByText(/NaN|undefined|\[object Object\]/)).not.toBeInTheDocument();
});
