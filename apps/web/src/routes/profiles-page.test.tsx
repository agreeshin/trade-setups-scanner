import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { RouteActiveContext } from "./route-active";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { ProfileSummary } from "../lib/profiles-api";
import { ProfilesPage } from "./profiles-page";

const summary: ProfileSummary[] = [
  { id: "adaptive-1", profileId: 1, kind: "adaptive", algorithmId: "triangles_bullish", source: { studyId: 17, generationId: 21 }, minSetupsPerDay: 4, direction: "long",
    selectedCell: { tpPct: 14, slPct: 4, rawR: 0.32 }, meanExpectancy: 0.21, desiredRunning: true, status: "active", activeStatus: "active", pendingStatus: null,
    liveReadinessSummary: { generationId: 21, totalInstruments: 822, readyInstruments: 815, waitingInstruments: 7, waitingReasons: [{ reason: "insufficient_history", count: 7 }], otherWaitingInstruments: 0 }, updatedAt: "2026-12-31T10:00:00Z" },
  { id: "manual-9", profileId: 9, kind: "manual", algorithmId: "triangles_bearish", source: { studyId: 42, generationId: null }, minSetupsPerDay: 2, direction: "short", selectedCell: null,
    desiredRunning: true, status: "warming", activeStatus: "inactive", pendingStatus: "warming", pendingGenerationId: 30, liveReadinessSummary: null, blockingReason: null },
  { id: "fixed-1", profileId: 1, kind: "fixed", algorithmId: "triangles_bullish", label: "Профиль 1", algorithmVersion: "1", enabled: true,
    status: { state: "partial", ready: 812, total: 848, waiting: 36, errors: 0, lastScanAt: "2026-12-31T10:00:00Z" }, fixedAnalytics: { direction: "long", tpPct: 4, slPct: 2, timeShiftMinutes: 0, priceChangePct: null } },
  { id: "fixed-2", profileId: 2, kind: "fixed", algorithmId: "triangles_bullish", label: "Профиль 2", algorithmVersion: "1", enabled: false, status: { state: "stopped", ready: 0, total: 0, waiting: 0, errors: 0 }, fixedAnalytics: null },
];

const image = { expectancy: true, candles: false, timeframeMode: "fixed", timeframe: "1m", timeframeSource: null, visibleIndicators: null, candleCount: 260, deliveryMode: "wait" };
const route = (algorithmId: string, channelIds: string[]) => ({ algorithmId, channelIds, mode: "immediate", image, availableIndicators: [] });
const registry = {
  channels: [{ id: "main", name: "Основной", telegramTitle: "Основной", maskedChatId: "-100*****1", status: "ready", algorithmIds: ["triangles_bullish", "triangles_bearish"] },
    { id: "alt", name: "Запасной", telegramTitle: "Запасной", maskedChatId: "-100*****2", status: "ready", algorithmIds: ["triangles_bullish"] }],
  routes: [route("triangles_bullish", ["main"]), route("triangles_bearish", ["main"])],
  profileRoutes: [
    { ...route("triangles_bearish", ["alt"]), kind: "manual", profileId: 9, enabled: false },
    { ...route("triangles_bullish", ["alt"]), kind: "fixed", profileId: 1, enabled: true },
  ],
};

beforeEach(() => {
  vi.stubGlobal("fetch", vi.fn((path: string) => {
    if (path.startsWith("/v1/profiles?")) {
      const profiles = path.endsWith("active=true") ? [summary[0], summary[2]] : summary;
      return Promise.resolve(Response.json({ profiles, total: profiles.length }));
    }
    if (path === "/v1/algorithms?scope=manual") return Promise.resolve(Response.json({ algorithms: [{ id: "triangles_bullish", name: "Бычьи треугольники", externalName: "Бычьи треугольники" }, { id: "triangles_bearish", name: "Медвежьи треугольники" }] }));
    if (path === "/v1/telegram/channels") return Promise.resolve(Response.json(registry));
    return Promise.resolve(Response.json({}));
  }));
});
afterEach(() => { cleanup(); vi.useRealTimers(); vi.unstubAllGlobals(); });

it("pauses hidden routes and recovers from a network error without navigation", async () => {
  vi.useFakeTimers();
  const original = globalThis.fetch;
  let calls = 0;
  vi.stubGlobal("fetch", vi.fn((path: string) => {
    if (path.startsWith("/v1/profiles?") && ++calls === 1) return Promise.reject(new Error("offline"));
    return original(path);
  }));
  const page = (active: boolean) => <RouteActiveContext.Provider value={active}><ProfilesPage /></RouteActiveContext.Provider>;
  const view = render(page(false));
  expect(calls).toBe(0);
  await act(async () => view.rerender(page(true)));
  expect(screen.getByRole("alert")).toHaveTextContent("offline");
  await act(() => vi.advanceTimersByTimeAsync(15000));
  expect(rows()).toHaveLength(4);
  expect(calls).toBe(2);
  view.rerender(page(false));
  await act(() => vi.advanceTimersByTimeAsync(30000));
  expect(calls).toBe(2);
  await act(async () => view.rerender(page(true)));
  expect(calls).toBe(3);
});

const table = () => screen.getByRole("table", { name: "Сводные профили" });
const rows = () => within(table()).getAllByRole("row").slice(1);
/** The status badge is the fifth column; the second column holds the type badge. */
const statusBadge = (row: HTMLElement) => row.querySelectorAll("td")[4]!.querySelector('[data-slot="badge"]')!;

it("combines adaptive, manual and constant-parameter profiles with short informative statuses", async () => {
  render(<ProfilesPage />);
  await screen.findByRole("table", { name: "Сводные профили" });
  expect(rows()).toHaveLength(4);
  const [adaptive, manual, fixed, stopped] = rows() as [HTMLElement, HTMLElement, HTMLElement, HTMLElement];
  expect(within(adaptive).getByText("Адаптивный")).toBeInTheDocument();
  expect(within(adaptive).getByText("Исследование #17")).toBeInTheDocument();
  expect(statusBadge(adaptive)).toHaveTextContent("Активны 815 из 822");
  expect(statusBadge(adaptive)).toHaveClass("text-warning");
  expect(within(manual).getByText("Ручной")).toBeInTheDocument();
  expect(statusBadge(manual)).toHaveTextContent("Прогрев");
  expect(statusBadge(manual)).toHaveClass("text-warning");
  expect(within(fixed).getByText("Постоянные параметры")).toBeInTheDocument();
  expect(within(fixed).getByText("Профиль 1 · v1")).toBeInTheDocument();
  expect(within(fixed).getByText("LONG · TP 4% / SL 2%")).toBeInTheDocument();
  expect(statusBadge(fixed)).toHaveTextContent("Активны 812 из 848");
  expect(statusBadge(stopped)).toHaveTextContent("Остановлен");
  expect(screen.queryByText(/Готовы 815 из 822/)).not.toBeInTheDocument();
  fireEvent.mouseEnter(statusBadge(adaptive));
  const tooltip = within(await screen.findByRole("tooltip"));
  expect(tooltip.getByText("Готовы 815 из 822; ожидают 7.")).toBeVisible();
  expect(tooltip.getByText("insufficient_history: 7")).toBeVisible();
  expect(tooltip.getByText("Среднее МО: 0.21 R")).toBeVisible();
  fireEvent.keyDown(document, { key: "Escape" });
  fireEvent.mouseEnter(statusBadge(fixed));
  expect(within(await screen.findByRole("tooltip")).getByText(/Готовы 812 из 848; ожидают 36; ошибок 0\./)).toBeVisible();
});

it("keeps issuing terms and readiness separate from a warming replacement", async () => {
  const original = globalThis.fetch;
  vi.stubGlobal("fetch", vi.fn((path: string) => path.startsWith("/v1/profiles?")
    ? Promise.resolve(Response.json({ total: 1, profiles: [{ ...summary[0], activeGenerationId: 21, pendingGenerationId: 22, pendingStudyId: 18, pendingStatus: "warming" }] }))
    : original(path)));
  render(<ProfilesPage />);
  await screen.findByText("Выдаёт: Исследование #17");
  expect(screen.getByText("Прогревается: исследование #18")).toBeVisible();
  expect(screen.getByText("LONG · TP 14% / SL 4% · 0.32 R")).toBeVisible();
  expect(statusBadge(rows()[0]!)).toHaveTextContent("Активны 815 из 822");
});

it("distinguishes a failed replacement, failed startup, disabled live and missing readiness", async () => {
  const original = globalThis.fetch;
  const profiles = [
    { ...summary[0], pendingStatus: "error", pendingError: { code: "init_failed", message: "Нет истории", debug: "hidden-field" } },
    { ...summary[1], pendingStatus: "error", pendingGenerationId: null },
    { ...summary[1], id: "manual-10", blockingReason: "global_live_disabled" },
    { ...summary[2], status: { state: "ready", ready: 0, total: 0 } },
  ];
  vi.stubGlobal("fetch", vi.fn((path: string) => path.startsWith("/v1/profiles?")
    ? Promise.resolve(Response.json({ total: profiles.length, profiles })) : original(path)));
  render(<ProfilesPage />);
  await screen.findByText("Активны 815 из 822 · Ошибка замены");
  expect(screen.getByText("Ошибка")).toBeVisible();
  expect(screen.getByText("Live выключен")).toBeVisible();
  expect(screen.getByText("Ожидание")).toBeVisible();
  fireEvent.mouseEnter(statusBadge(rows()[0]!));
  const tooltip = await screen.findByRole("tooltip");
  expect(tooltip).toHaveTextContent("Последняя ошибка: init_failed: Нет истории");
  expect(tooltip).not.toHaveTextContent("hidden-field");
});

it("filters to running profiles only without offering any controls", async () => {
  render(<ProfilesPage />);
  await screen.findByRole("table", { name: "Сводные профили" });
  expect(within(table()).queryByRole("button")).toBeNull();
  fireEvent.change(screen.getByRole("combobox", { name: "Фильтр профилей" }), { target: { value: "active" } });
  await screen.findByText("Профили: 1–2 из 2");
  expect(rows()).toHaveLength(2);
  expect(within(table()).queryByText("Прогрев")).toBeNull();
  expect(within(table()).queryByText("Остановлен")).toBeNull();
  expect(within(table()).queryByText("Профиль 2")).toBeNull();
});

it("loads the next server page and resets the offset when filtering", async () => {
  const original = globalThis.fetch;
  vi.stubGlobal("fetch", vi.fn((path: string) => {
    if (path.endsWith("active=false")) {
      const offset = Number(new URLSearchParams(path.split("?")[1]).get("offset"));
      const profiles = Array.from({ length: offset ? 1 : 50 }, (_, i) => ({ ...summary[0], id: `adaptive-${offset+i}`, profileId: offset+i }));
      return Promise.resolve(Response.json({ profiles, total: 51 }));
    }
    return original(path);
  }));
  render(<ProfilesPage />);
  fireEvent.click(await screen.findByRole("button", { name: "Далее" }));
  await screen.findByText("Профили: 51–51 из 51");
  expect(rows()).toHaveLength(1);
  fireEvent.change(screen.getByRole("combobox", { name: "Фильтр профилей" }), { target: { value: "active" } });
  await screen.findByText("Профили: 1–2 из 2");
  expect(vi.mocked(fetch).mock.calls.at(-1)?.[0]).toBe("/v1/profiles?offset=0&limit=50&active=true");
});

it("shows the effective Telegram route per profile: inherited, custom or not sent", async () => {
  render(<ProfilesPage />);
  const table = await screen.findByRole("table", { name: "Сводные профили" });
  const [adaptive, manual, custom, stopped] = within(table).getAllByRole("row").slice(1) as [HTMLElement, HTMLElement, HTMLElement, HTMLElement];
  const telegramCell = (row: HTMLElement) => row.querySelectorAll("td")[5]!;
  await waitFor(() => expect(telegramCell(adaptive)).toHaveTextContent("Основной"));
  expect(telegramCell(manual)).toHaveTextContent("Не отправляется");
  expect(telegramCell(custom)).toHaveTextContent("Запасной · свои настройки");
  // A profile without an override inherits even when another profile of the same algorithm has one.
  expect(telegramCell(stopped)).toHaveTextContent("Основной");
  expect(screen.queryByRole("button", { name: /Telegram/ })).toBeNull();
});
