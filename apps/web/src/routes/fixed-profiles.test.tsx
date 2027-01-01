import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { RouteActiveContext } from "./route-active";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { ToastProvider } from "../components/ui/toast";
import type { FixedProfile, FixedProfileStatus } from "../lib/profiles-api";
import { FixedProfiles } from "./fixed-profiles";
import { useTelegramRegistry } from "./telegram-channels";
import type { Registry, TelegramImageSettings } from "../lib/telegram-api";
import type { Algorithm } from "./platform-controls";

const algorithm: Algorithm = {
  id: "triangles_bullish", name: "Бычьи треугольники", version: "1", description: "Треугольники", enabled: true, studyDirections: ["long"],
  params: { atrPeriod: 14 }, fields: [{ key: "atrPeriod", type: "integer", label: "ATR", unit: "", min: 1, max: 100 }],
  fixedVersion: "1", fixedParams: { atrPeriod: 14 },
  fixedAnalytics: { direction: "long", tpPct: 4, slPct: 2, timeShiftMinutes: 0, priceChangePct: null },
  geometryDraft: { version: "2", params: { minQuality: 0 }, fields: [{ key: "minQuality", type: "integer", label: "Качество", unit: "" }] },
};

function status(state: FixedProfileStatus["state"], ready: number, total: number, extra: Partial<FixedProfileStatus> = {}): FixedProfileStatus {
  return { state, ready, total, waiting: total - ready, errors: 0, lastScanAt: "2026-12-31T10:00:00Z", ...extra };
}
function profile(id: number, patch: Partial<FixedProfile> = {}): FixedProfile {
  return { id, algorithmId: algorithm.id, label: `Профиль ${id}`, algorithmVersion: "1", params: { atrPeriod: 14 }, fixedAnalytics: null, enabled: true, status: null, ...patch };
}

let profiles: FixedProfile[];
let createStatus: number;
let createError: string;
const requests: { path: string; method: string; body: unknown }[] = [];
const json = (value: unknown, code = 200) => Promise.resolve(new Response(JSON.stringify(value), { status: code }));
const image: TelegramImageSettings = { expectancy: true, candles: false, timeframeMode: "fixed", timeframe: "1m", timeframeSource: null, visibleIndicators: null, candleCount: 260, deliveryMode: "wait" };
let registry: Registry;

beforeEach(() => {
  requests.length = 0;
  createStatus = 201;
  createError = "profile_duplicate";
  profiles = [];
  registry = {
    channels: [{ id: "main", name: "Основной", telegramTitle: "Основной", maskedChatId: "-100*****1", status: "ready", algorithmIds: [algorithm.id] },
      { id: "alt", name: "Запасной", telegramTitle: "Запасной", maskedChatId: "-100*****2", status: "ready", algorithmIds: [] }],
    routes: [{ algorithmId: algorithm.id, channelIds: ["main"], mode: "immediate", image, availableIndicators: [] }],
    profileRoutes: [],
  };
  vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
    const method = init?.method ?? "GET";
    requests.push({ path, method, body: typeof init?.body === "string" ? JSON.parse(init.body) as unknown : null });
    if (path === "/v1/telegram/channels") return json(registry);
    if (method === "PUT" && path === "/v1/telegram/profile-routes/fixed/1") {
      const body = requests.at(-1)!.body as { mode: "immediate" | "confirmed"; channelIds: string[]; image: typeof image; enabled: boolean };
      registry = { ...registry, profileRoutes: [{ algorithmId: algorithm.id, kind: "fixed", profileId: 1, enabled: body.enabled, channelIds: body.channelIds, mode: body.mode, image: body.image, availableIndicators: [] }] };
      return json(registry);
    }
    if (method === "DELETE" && path === "/v1/telegram/profile-routes/fixed/1") {
      registry = { ...registry, profileRoutes: [] };
      return json(registry);
    }
    if (path.startsWith("/v1/fixed-profiles?")) return json({ profiles });
    if (path === "/v1/fixed-profiles" && method === "POST") return createStatus === 201 ? json({ ...profile(9), ...requests.at(-1)?.body as object }, 201) : json({ error: createError }, createStatus);
    if (/^\/v1\/fixed-profiles\/\d+\/(start|stop)$/.test(path)) return json({ id: 1, enabled: path.endsWith("/start") });
    if (/^\/v1\/fixed-profiles\/\d+$/.test(path) && method === "DELETE") return json({ id: 1, status: "stopping" });
    return json({});
  }));
});
afterEach(() => { cleanup(); vi.useRealTimers(); vi.unstubAllGlobals(); });

it("retries fixed profiles after an outage and cancels polling on route exit", async () => {
  vi.useFakeTimers();
  profiles = [profile(1)];
  vi.mocked(fetch).mockRejectedValueOnce(new Error("offline"));
  const page = (active: boolean) => <RouteActiveContext.Provider value={active}><ToastProvider>
    <FixedProfiles algorithm={algorithm} selected onSaved={vi.fn()} />
  </ToastProvider></RouteActiveContext.Provider>;
  const mounted = render(page(true));
  await act(() => vi.advanceTimersByTimeAsync(0));
  expect(fetch).toHaveBeenCalledTimes(1);
  await act(() => vi.advanceTimersByTimeAsync(15000));
  expect(screen.getByText("Профиль 1")).toBeVisible();
  mounted.rerender(page(false));
  await act(() => vi.advanceTimersByTimeAsync(30000));
  expect(fetch).toHaveBeenCalledTimes(2);
  await act(async () => mounted.rerender(page(true)));
  expect(fetch).toHaveBeenCalledTimes(3);
});

const view = () => render(<ToastProvider><FixedProfiles algorithm={algorithm} selected onSaved={vi.fn()} /></ToastProvider>);
const row = (id: number) => within(screen.getByRole("table", { name: /Профили постоянного live/ })).getAllByRole("row")[id]!;
const badge = (cell: HTMLElement) => cell.querySelector('[data-slot="badge"]')!;

it("distinguishes stopped, waiting, warmup, partial, ready and error states and shows details on hover", async () => {
  profiles = [
    profile(1, { enabled: false }),
    profile(2, { status: null }),
    profile(3, { status: status("warming", 10, 848) }),
    profile(4, { status: status("partial", 812, 848, { detail: { state: "lagging", waitingReason: "waiting_tail", waitingFrames: { "15m": 28, "1h": 0 },
      publicationLatency: { samples: 3, invalid: 0, closeToCommitP95Ms: 1200, lastCloseToCommitMs: 900, lastBatchWriteMs: 40 } } }) }),
    profile(5, { status: status("ready", 848, 848) }),
    profile(6, { status: status("error", 3, 848, { errors: 2 }) }),
    profile(7, { status: status("waiting", 0, 1, { detail: { state: "waiting", waitingReason: "insufficient_history" } }) }),
    profile(8, { status: status("waiting", 0, 0, { detail: { state: "waiting", waitingReason: "live_disabled" } }) }),
  ];
  view();
  await screen.findByRole("table", { name: /Профили постоянного live/ });
  const labels = [1, 2, 3, 4, 5, 6, 7, 8].map((id) => badge(row(id).querySelector("td:nth-child(4)")!).textContent);
  expect(labels).toEqual(["Остановлен", "Ожидание", "Прогрев 10/848", "Активны 812 из 848", "Активно", "Ошибка", "Ожидание", "Live выключен"]);
  expect(badge(row(1).querySelector("td:nth-child(4)")!)).toHaveClass("text-muted-foreground");
  expect(badge(row(2).querySelector("td:nth-child(4)")!)).toHaveClass("text-warning");
  // Warmup is orange and distinct from "warmup finished, some instruments still waiting".
  expect(badge(row(3).querySelector("td:nth-child(4)")!)).toHaveClass("text-warning");
  expect(badge(row(4).querySelector("td:nth-child(4)")!)).toHaveClass("text-warning");
  expect(badge(row(5).querySelector("td:nth-child(4)")!)).toHaveClass("text-success");
  expect(badge(row(6).querySelector("td:nth-child(4)")!)).toHaveClass("text-danger");
  expect(screen.queryByText(/Готовы 812 из 848/)).not.toBeInTheDocument();
  fireEvent.mouseEnter(badge(row(4).querySelector("td:nth-child(4)")!));
  const tooltip = within(await screen.findByRole("tooltip"));
  expect(tooltip.getByText(/Готовы 812 из 848; ожидают 36; ошибок 0\./)).toBeVisible();
  expect(tooltip.getByText("Причина ожидания: Ожидание свежих закрытых минут.")).toBeVisible();
  expect(tooltip.getByText("Ожидают по таймфреймам: 15m — 28")).toBeVisible();
  expect(tooltip.getByText(/От закрытия свечи до записи сигнала: p95 1200 мс/)).toBeVisible();
  fireEvent.keyDown(document, { key: "Escape" });
  fireEvent.mouseEnter(badge(row(3).querySelector("td:nth-child(4)")!));
  expect(within(await screen.findByRole("tooltip")).getByText(/Готовы 10 из 848/)).toBeVisible();
  expect(requests.every((request) => request.method === "GET")).toBe(true);
});

it("starts and stops a profile through its own API and refreshes the list", async () => {
  profiles = [profile(1, { enabled: false })];
  view();
  await screen.findByRole("table", { name: /Профили постоянного live/ });
  await userEvent.click(screen.getByRole("button", { name: "Запустить профиль 1" }));
  expect(requests.find((request) => request.path === "/v1/fixed-profiles/1/start")).toMatchObject({ method: "POST", body: {} });
  expect(await screen.findByText(/Профиль «Профиль 1» запущен\./)).toBeVisible();
  profiles = [profile(1, { enabled: true })];
  // The list is idle-polled slowly; a visibility round-trip forces a fresh read like a returning tab would.
  Object.defineProperty(document, "visibilityState", { value: "hidden", configurable: true });
  document.dispatchEvent(new Event("visibilitychange"));
  Object.defineProperty(document, "visibilityState", { value: "visible", configurable: true });
  document.dispatchEvent(new Event("visibilitychange"));
  expect(await screen.findByRole("button", { name: "Остановить профиль 1" })).toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Остановить профиль 1" }));
  expect(requests.find((request) => request.path === "/v1/fixed-profiles/1/stop")).toMatchObject({ method: "POST", body: {} });
  expect(await screen.findByText(/Профиль «Профиль 1» остановлен\./)).toBeVisible();
});

it("creates a profile from the dialog with parameters and analytics, and a copy inherits the source values", async () => {
  profiles = [profile(1, { fixedAnalytics: { direction: "long", tpPct: 6, slPct: 3, timeShiftMinutes: 10, priceChangePct: null }, params: { atrPeriod: 21 } })];
  view();
  await screen.findByRole("table", { name: /Профили постоянного live/ });
  await userEvent.click(screen.getByRole("button", { name: "Создать копию профиля 1" }));
  const dialog = within(await screen.findByRole("dialog", { name: "Создать копию профиля" }));
  expect(dialog.getByLabelText("ATR")).toHaveValue(21);
  expect(dialog.getByLabelText("TP, %")).toHaveValue(6);
  fireEvent.change(dialog.getByLabelText("ATR"), { target: { value: "28" } });
  await userEvent.click(dialog.getByRole("button", { name: "Сохранить" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  expect(requests.find((request) => request.path === "/v1/fixed-profiles" && request.method === "POST")?.body)
    .toEqual({ algorithmId: algorithm.id, label: "Профиль 1", algorithmVersion: "1", params: { atrPeriod: 28 },
      fixedAnalytics: { direction: "long", tpPct: 6, slPct: 3, timeShiftMinutes: 10, priceChangePct: null } });
  expect(await screen.findByText(/Профиль добавлен\./)).toBeVisible();
});

it("surfaces a server duplicate rejection as a top toast and keeps the dialog open", async () => {
  profiles = [profile(1)];
  createStatus = 409;
  view();
  await screen.findByRole("table", { name: /Профили постоянного live/ });
  await userEvent.click(screen.getByRole("button", { name: "Добавить профиль" }));
  const dialog = within(await screen.findByRole("dialog", { name: "Добавить профиль постоянного live" }));
  await userEvent.click(dialog.getByRole("button", { name: "Сохранить" }));
  // The same rejection is shown as a top toast and inline in the dialog; the dialog stays open for corrections.
  await waitFor(() => expect(screen.getAllByRole("alert").length).toBe(2));
  const toast = screen.getByText("Ошибка: Профиль с такими же параметрами уже существует. Измените параметры копии.").closest('[role="alert"]');
  expect(toast).not.toBeNull();
  expect(toast!.parentElement).toHaveAttribute("aria-live", "polite");
  expect(dialog.getByRole("alert")).toHaveTextContent(/Профиль с такими же параметрами уже существует/);
  expect(screen.getByRole("dialog", { name: "Добавить профиль постоянного live" })).toBeInTheDocument();
});

it("deletes through confirmation after the server reports stop-then-delete", async () => {
  profiles = [profile(1, { enabled: true })];
  view();
  await screen.findByRole("table", { name: /Профили постоянного live/ });
  await userEvent.click(screen.getByRole("button", { name: "Удалить профиль 1" }));
  const confirmation = within(await screen.findByRole("dialog", { name: "Удалить профиль?" }));
  expect(requests.filter((request) => request.method === "DELETE")).toHaveLength(0);
  await userEvent.click(confirmation.getByRole("button", { name: "Удалить" }));
  expect(requests.find((request) => request.method === "DELETE")).toMatchObject({ path: "/v1/fixed-profiles/1" });
  expect(await screen.findByText(/Профиль будет удалён после остановки\./)).toBeVisible();
  await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
});

/** The page wires the shared registry controller into the fixed profile table. */
function TelegramFixedProfiles({ onSaved }: { onSaved: () => void }) {
  const telegram = useTelegramRegistry(true);
  return <FixedProfiles algorithm={algorithm} selected onSaved={onSaved} telegram={telegram} />;
}
const telegramCell = (id: number) => row(id).querySelectorAll("td")[4]!;

it("shows the inherited Telegram route and lets a profile override it or stop sending without a restart", async () => {
  profiles = [profile(1), profile(2, { enabled: true })];
  const onSaved = vi.fn();
  render(<ToastProvider><TelegramFixedProfiles onSaved={onSaved} /></ToastProvider>);
  await screen.findByRole("table", { name: /Профили постоянного live/ });
  await waitFor(() => expect(telegramCell(1)).toHaveTextContent("Основной"));
  expect(requests.filter((request) => request.method === "PUT")).toHaveLength(0);
  await userEvent.click(screen.getByRole("button", { name: "Настройки Telegram профиля 1" }));
  let dialog = within(await screen.findByRole("dialog", { name: "Telegram профиля «Профиль 1»" }));
  expect(dialog.getByRole("radio", { name: "Как у алгоритма" })).toBeChecked();
  await userEvent.click(dialog.getByRole("radio", { name: "Свои настройки" }));
  await userEvent.click(dialog.getByRole("checkbox", { name: "Запасной" }));
  await userEvent.click(dialog.getByRole("checkbox", { name: "Основной" }));
  await userEvent.click(dialog.getByRole("radio", { name: "После подтверждения условий входа" }));
  await userEvent.click(dialog.getByRole("button", { name: "Сохранить" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  expect(requests.find((request) => request.method === "PUT")?.body).toEqual({ mode: "confirmed", channelIds: ["alt"], image, enabled: true });
  expect(await screen.findByText(/Настройки Telegram профиля «Профиль 1» сохранены\./)).toBeVisible();
  await waitFor(() => expect(telegramCell(1)).toHaveTextContent("Запасной · свои настройки"));
  expect(telegramCell(2)).toHaveTextContent("Основной");
  // Telegram changes never touch Start/Stop: no fixed-profile command was sent.
  expect(requests.filter((request) => request.path.startsWith("/v1/fixed-profiles/") && request.method === "POST")).toHaveLength(0);

  // "Do not send" keeps the saved route but disables delivery.
  await userEvent.click(screen.getByRole("button", { name: "Настройки Telegram профиля 1" }));
  dialog = within(await screen.findByRole("dialog", { name: "Telegram профиля «Профиль 1»" }));
  expect(dialog.getByRole("radio", { name: "Свои настройки" })).toBeChecked();
  await userEvent.click(dialog.getByRole("radio", { name: "Не отправлять в Telegram" }));
  await userEvent.click(dialog.getByRole("button", { name: "Сохранить" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  expect(requests.filter((request) => request.method === "PUT").at(-1)?.body).toMatchObject({ channelIds: ["alt"], enabled: false });
  await waitFor(() => expect(telegramCell(1)).toHaveTextContent("Не отправляется"));
  expect(await screen.findByText(/Telegram отключён для профиля «Профиль 1»/)).toBeVisible();

  // Back to inheritance deletes the override and the algorithm route shows again.
  await userEvent.click(screen.getByRole("button", { name: "Настройки Telegram профиля 1" }));
  dialog = within(await screen.findByRole("dialog", { name: "Telegram профиля «Профиль 1»" }));
  expect(dialog.getByRole("radio", { name: "Не отправлять в Telegram" })).toBeChecked();
  await userEvent.click(dialog.getByRole("radio", { name: "Как у алгоритма" }));
  await userEvent.click(dialog.getByRole("button", { name: "Сохранить" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
  expect(requests.find((request) => request.method === "DELETE")?.path).toBe("/v1/telegram/profile-routes/fixed/1");
  await waitFor(() => expect(telegramCell(1)).toHaveTextContent("Основной"));
  expect(await screen.findByText(/снова наследует настройки алгоритма/)).toBeVisible();
});
