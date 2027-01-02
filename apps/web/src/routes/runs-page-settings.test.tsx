import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { FixedProfile } from "../lib/profiles-api";
import type { Algorithm } from "./platform-controls";
import { RunsPage } from "./runs-page";

const algorithm: Algorithm = {
  id: "price_volume_spike", name: "Рост цены и объёма", version: "1.1.1", description: "Рост", enabled: true, studyDirections: ["short", "long"],
  params: { priceGrowthPct: "12", windowMinutes: 5 },
  fields: [
    { key: "priceGrowthPct", label: "Рост цены", type: "decimal", min: 0, max: 100, unit: "%" },
    { key: "windowMinutes", label: "Окно", type: "integer", min: 1, max: 10080, unit: "мин" },
  ],
};
const profiles: FixedProfile[] = [
  { id: 3, algorithmId: algorithm.id, label: "Быстрый", algorithmVersion: "1.1.1", params: { priceGrowthPct: "20", windowMinutes: 3 }, enabled: true, status: null,
    fixedAnalytics: { direction: "short", tpPct: 6, slPct: 3, timeShiftMinutes: 10, priceChangePct: -2 } },
  { id: 4, algorithmId: algorithm.id, label: "Остановленный", algorithmVersion: "1.1.1", params: { priceGrowthPct: "9", windowMinutes: 15 }, enabled: false, status: null, fixedAnalytics: null },
];

let saved: Record<string, unknown>;
const requests: { path: string; method: string; body: unknown }[] = [];
const json = (value: unknown, code = 200) => Promise.resolve(new Response(JSON.stringify(value), { status: code }));
const writes = () => requests.filter((request) => request.method !== "GET");

beforeEach(() => {
  requests.length = 0;
  saved = {};
  vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
    const method = init?.method ?? "GET";
    const body = typeof init?.body === "string" ? JSON.parse(init.body) as Record<string, unknown> : null;
    requests.push({ path, method, body });
    if (path === "/v1/algorithms?scope=manual") return json({ algorithms: [algorithm] });
    if (path === "/v1/settings/ui" && method === "PUT") { saved = (body?.value as Record<string, unknown>) ?? {}; return json({ ok: true }); }
    if (path === "/v1/settings/ui") return json({ value: saved });
    if (path === "/v1/instruments") return json({ instruments: [{ id: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "Trading" }] });
    if (path.startsWith("/v1/fixed-profiles?")) return json({ profiles });
    if (path === "/v1/replay-runs") return json({ runs: [] });
    if (path === "/v1/replay-preflight") return json({ checkedAt: "2026-12-31T10:00:00Z", algorithmVersion: (body?.algorithmVersion as string) ?? "1.1.1", requiredHistoryMinutes: 43200, canRun: true,
      request: { ...(body as object), async: true }, results: [] });
    return json({});
  }));
});
afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

async function openSettings() {
  render(<MemoryRouter><RunsPage /></MemoryRouter>);
  await waitFor(() => expect(screen.getByRole("button", { name: "Проверить данные" })).toBeEnabled());
  fireEvent.change(screen.getByRole("combobox", { name: "Алгоритм" }), { target: { value: algorithm.id } });
  await userEvent.click(screen.getByRole("button", { name: "Настроить алгоритм" }));
  return within(await screen.findByRole("dialog", { name: "Настройки запуска · Рост цены и объёма" }));
}

it("fills the run settings from a saved fixed profile without persisting the picker, and saves edited values per algorithm", async () => {
  const dialog = await openSettings();
  const picker = await dialog.findByRole("combobox", { name: /Профиль постоянного live/ });
  expect(picker).toHaveValue("");
  expect(dialog.getByLabelText("Рост цены (%)")).toHaveValue(12);
  fireEvent.change(picker, { target: { value: "4" } });
  expect(dialog.getByRole("option", { name: "Остановленный · остановлен" })).toBeInTheDocument();
  expect(dialog.getByLabelText("Рост цены (%)")).toHaveValue(9);
  expect(dialog.getByLabelText("Окно (мин)")).toHaveValue(15);
  expect(dialog.getByLabelText("Сдвиг входа, мин")).toHaveValue(0);
  fireEvent.change(picker, { target: { value: "3" } });
  expect(dialog.getByLabelText("Рост цены (%)")).toHaveValue(20);
  expect(dialog.getByLabelText("Направление сделки")).toHaveValue("short");
  expect(dialog.getByLabelText("TP, %")).toHaveValue(6);
  expect(dialog.getByLabelText("Смещение цены, %")).toHaveValue(-2);
  expect(dialog.getByText(/не ниже цены сигнала/)).toBeVisible();
  fireEvent.change(dialog.getByLabelText("Рост цены (%)"), { target: { value: "17" } });
  expect(writes()).toHaveLength(0);
  await userEvent.click(dialog.getByRole("button", { name: "Сохранить" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  expect(writes()).toEqual([expect.objectContaining({ path: "/v1/settings/ui", method: "PUT", body: { value: {
    replayAlgorithms: { price_volume_spike: { version: "1.1.1", params: { priceGrowthPct: "17", windowMinutes: "3" },
      analytics: { direction: "short", tpPct: "6", slPct: "3", timeShiftMinutes: "10", priceChangePct: "-2" }, source: "ручных настроек" } } } } })]);
  await screen.findByText("Настройки запуска алгоритма сохранены.");
  expect(screen.getByText("Источник параметров: На основе ручных настроек.")).toBeInTheDocument();
  // The picker is a one-shot source: it is empty again on reopen while the edited values remain.
  await userEvent.click(screen.getByRole("button", { name: "Настроить алгоритм" }));
  const reopened = within(await screen.findByRole("dialog", { name: "Настройки запуска · Рост цены и объёма" }));
  await waitFor(() => expect(reopened.getByRole("combobox", { name: /Профиль постоянного live/ })).toHaveValue(""));
  expect(reopened.getByLabelText("Рост цены (%)")).toHaveValue(17);
  expect(reopened.getByLabelText("TP, %")).toHaveValue(6);
});

it("sends the edited version and parameters to preflight and persists them on launch", async () => {
  const dialog = await openSettings();
  fireEvent.change(dialog.getByLabelText("Рост цены (%)"), { target: { value: "15" } });
  await userEvent.click(dialog.getByRole("button", { name: "Закрыть без сохранения" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  await userEvent.click(screen.getByRole("button", { name: "Выбрать инструменты" }));
  expect(screen.getByRole("checkbox", { name: "BTCUSDT (Trading)" })).toBeChecked();
  await userEvent.click(screen.getByRole("button", { name: "Закрыть" }));
  fireEvent.change(screen.getByLabelText("Начало"), { target: { value: "2026-10-10T12:00" } });
  fireEvent.change(screen.getByLabelText("Конец"), { target: { value: "2026-10-11T13:00" } });
  await userEvent.click(screen.getByRole("button", { name: "Проверить данные" }));
  expect(requests.find((request) => request.path === "/v1/replay-preflight")?.body).toMatchObject({ algorithmId: algorithm.id, algorithmVersion: "1.1.1",
    params: { priceGrowthPct: "15", windowMinutes: 5 }, instruments: [{ exchange: "bybit", category: "linear", symbol: "BTCUSDT" }] });
  await userEvent.click(await screen.findByRole("button", { name: "Запустить проверенный расчёт" }));
  await screen.findByText(/Запрос запуска принят/);
  expect(requests.find((request) => request.path === "/v1/replay-runs" && request.method === "POST")?.body).toMatchObject({ algorithmVersion: "1.1.1", params: { priceGrowthPct: "15", windowMinutes: 5 } });
  // Closing without saving keeps the edits in memory; the launch is what persists them.
  expect(saved).toMatchObject({ replayAlgorithms: { price_volume_spike: { version: "1.1.1", params: { priceGrowthPct: "15", windowMinutes: "5" } } } });
  expect(saved).not.toHaveProperty("replayAlgorithms.price_volume_spike.profileId");
});

it("restores the last launched settings on load and migrates a legacy v2 geometry draft", async () => {
  saved = { replayAlgorithms: { price_volume_spike: { version: "1.1.1", params: { priceGrowthPct: "8", windowMinutes: "7" }, analytics: { direction: "long", tpPct: "", slPct: "", timeShiftMinutes: "0", priceChangePct: null } } } };
  render(<MemoryRouter><RunsPage /></MemoryRouter>);
  await waitFor(() => expect(screen.getByRole("button", { name: "Проверить данные" })).toBeEnabled());
  fireEvent.change(screen.getByRole("combobox", { name: "Алгоритм" }), { target: { value: algorithm.id } });
  expect(screen.getByText("Источник параметров: На основе стандартных настроек алгоритма.")).toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Настроить алгоритм" }));
  const dialog = within(await screen.findByRole("dialog", { name: "Настройки запуска · Рост цены и объёма" }));
  expect(dialog.getByLabelText("Рост цены (%)")).toHaveValue(8);
  expect(dialog.getByLabelText("Направление сделки")).toHaveValue("long");
  expect(writes()).toHaveLength(0);
});
