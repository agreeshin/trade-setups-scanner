import { cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { MemoryRouter } from "react-router";
import { RunsPage } from "./runs-page";

const run = { id: 7, name: "Сохранённое имя", symbol: "BTCUSDT", status: "done", cacheHit: false, setupCount: 0, error: null, algorithmId: "price_volume_spike", algorithmVersion: "1.1.1", fromUnix: 100, toUnix: 200, createdAt: "2026-01-01T00:00:00Z", params: {} };
let listedRuns: Record<string, unknown>[];
const requests: { path: string; method: string }[] = [];
beforeEach(() => {
  requests.length = 0;
  vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
    requests.push({ path, method: init?.method ?? "GET" });
    const data = path === "/v1/replay-runs" ? { runs: listedRuns }
      : path.startsWith("/v1/replay-runs/7?") || path.startsWith("/v1/replay-batches/7?") ? { run: listedRuns[0], setups: [], offset: 0, limit: 100, total: 0 }
      : path === "/v1/algorithms?scope=manual" ? { algorithms: [] }
      : path === "/v1/instruments" ? { instruments: [] } : { value: {} };
    return Promise.resolve(new Response(JSON.stringify(data)));
  }));
});
afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

it.each([
  { isBatch: false, status: "running" }, { isBatch: true, status: "running" },
  { isBatch: false, status: "done" }, { isBatch: true, status: "done" },
])("renders only structured original research names without editing or persisting them (batch=$isBatch, status=$status)", async ({ isBatch, status }) => {
  listedRuns = [{ ...run, isBatch, status, origin: "continuous", continuousStudyId: 41, continuousGenerationId: 999 }];
  render(<MemoryRouter><RunsPage /></MemoryRouter>);
  const table = await screen.findByRole("table");
  const row = within(table).getAllByRole("row")[1]!;
  const cells = within(row).getAllByRole("cell");
  expect(cells[1]).toHaveTextContent(/^Исследование #41$/);
  expect(within(row).queryByText(run.name)).not.toBeInTheDocument();
  expect(within(row).queryByRole("button", { name: "Переименовать запуск 7" })).not.toBeInTheDocument();
  expect(within(row).getByRole("button", { name: "Результаты запуска 7" })).toBeInTheDocument();
  expect(within(row).getByRole("button", { name: `${status === "running" ? "Отменить" : "Удалить"} запуск 7` })).toBeInTheDocument();
  expect(listedRuns[0]!.name).toBe(run.name);
  expect(requests.every((request) => request.method === "GET")).toBe(true);
});

it.each([false, true])("opens results only in a modal and restores the row focus (batch=%s)", async (isBatch) => {
  listedRuns = [{ ...run, isBatch }];
  render(<MemoryRouter><RunsPage /></MemoryRouter>);
  const trigger = await screen.findByRole("button", { name: "Результаты запуска 7" });
  const table = screen.getByRole("table");
  expect(screen.queryByText("Результаты запуска #7")).not.toBeInTheDocument();
  await userEvent.click(trigger);
  const dialog = within(screen.getByRole("dialog", { name: "Результаты запуска #7" }));
  expect(await dialog.findByRole("button", { name: "Скачать CSV запуска" })).toBeEnabled();
  expect(await dialog.findByRole("navigation", { name: "Страницы результатов запуска" })).toBeInTheDocument();
  expect(table.closest('[aria-hidden="true"]')).not.toBeNull();
  await userEvent.keyboard("{Escape}");
  await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  expect(trigger).toHaveFocus();
  expect(await screen.findByRole("table")).toBeVisible();
  expect(requests.every((request) => request.method === "GET")).toBe(true);
});

it.each([
  { origin: "manual", actualStudyId: 41, actualRevision: 9 },
  { origin: "study_actual", actualStudyId: 41, actualRevision: 9, continuousStudyId: 55 },
  { origin: "continuous", continuousGenerationId: 41 },
  { origin: "continuous", continuousStudyId: null, continuousGenerationId: 41 },
  { origin: "continuous", continuousStudyId: 0 },
  { origin: "continuous", continuousStudyId: -1 },
  { origin: "continuous", continuousStudyId: 1.5 },
  { origin: undefined, actualStudyId: 41 },
])("preserves an editable saved name without valid original provenance: %j", async (provenance) => {
  listedRuns = [{ ...run, name: "Исследование #99", ...provenance }];
  render(<MemoryRouter><RunsPage /></MemoryRouter>);
  const table = await screen.findByRole("table");
  const row = within(table).getAllByRole("row")[1]!;
  expect(within(row).getByTitle("Исследование #99")).toHaveTextContent("Исследование #99");
  expect(within(row).getByRole("button", { name: "Переименовать запуск 7" })).toBeInTheDocument();
  expect(within(row).queryByText("После исследования")).not.toBeInTheDocument();
  expect(within(row).queryByText(/ревизия/)).not.toBeInTheDocument();
  expect(within(row).getAllByRole("cell")[0]).toHaveTextContent(/^#7$/);
  expect(requests.every((request) => request.method === "GET")).toBe(true);
});

it("filters recent runs by the persisted origin without guessing from names", async () => {
  listedRuns = [
    { ...run, id: 11, name: "Ручной прогон", origin: "manual" },
    { ...run, id: 12, name: "После исследования #99", origin: "study_actual" },
    { ...run, id: 13, name: "Исследование #13", origin: "continuous", continuousStudyId: 13 },
  ];
  render(<MemoryRouter><RunsPage /></MemoryRouter>);
  const table = await screen.findByRole("table");
  expect(within(table).getAllByRole("row")).toHaveLength(4);
  const filter = screen.getByLabelText("Тип запуска");
  await userEvent.selectOptions(filter, "manual");
  expect(within(table).getAllByRole("row")).toHaveLength(2);
  expect(within(table).getByText("#11")).toBeInTheDocument();
  expect(within(table).queryByText("#12")).not.toBeInTheDocument();
  expect(within(table).queryByText("#13")).not.toBeInTheDocument();
  await userEvent.selectOptions(filter, "study_actual");
  expect(within(table).getAllByRole("row")).toHaveLength(2);
  expect(within(table).getByText("#12")).toBeInTheDocument();
  expect(within(table).queryByText("#11")).not.toBeInTheDocument();
  await userEvent.selectOptions(filter, "continuous");
  expect(within(table).getAllByRole("row")).toHaveLength(2);
  expect(within(table).getByText("Исследование #13")).toBeInTheDocument();
  expect(within(table).queryByText("После исследования #99")).not.toBeInTheDocument();
  await userEvent.selectOptions(filter, "all");
  expect(within(table).getAllByRole("row")).toHaveLength(4);
  expect(requests.every((request) => request.method === "GET")).toBe(true);
});
