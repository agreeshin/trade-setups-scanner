import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AlgorithmTelegram, effectiveTelegram, ProfileTelegramDialog } from "./telegram-channels";
import { ToastProvider } from "../components/ui/toast";
import type { Registry } from "../lib/telegram-api";

const registry: Registry = {
  profileRoutes: [],
  channels: [{ id: "c1", name: "Main", telegramTitle: "Main", maskedChatId: "-100*****123", status: "ready", algorithmIds: ["resistance_short"] }],
  routes: [{
    algorithmId: "resistance_short", channelIds: ["c1"], mode: "immediate",
    image: { expectancy: true, candles: false, timeframeMode: "fixed", timeframe: "15m", timeframeSource: null, visibleIndicators: null, candleCount: 260, deliveryMode: "wait" },
    availableIndicators: [
      { id: "pivot-high-ray", label: "Экстремум", canSourceTimeframe: false },
      { id: "imbalance", label: "Имбалансы", canSourceTimeframe: true },
      { id: "rsi-divergence", label: "Дивергенции RSI", canSourceTimeframe: true },
    ],
  }],
};

afterEach(() => vi.unstubAllGlobals());

describe("AlgorithmTelegram image settings", () => {
  it("renders candles, indicators and saves the selected image contract", async () => {
    const bodies: unknown[] = [];
    vi.stubGlobal("fetch", vi.fn((url: RequestInfo | URL, init?: RequestInit) => {
      const path = typeof url === "string" ? url : url instanceof URL ? url.href : url.url;
      if (init?.method === "PUT" && path.includes("/v1/telegram/routes/resistance_short")) {
        bodies.push(typeof init.body === "string" ? JSON.parse(init.body) as unknown : null);
        return Promise.resolve(new Response(JSON.stringify(registry), { status: 200 }));
      }
      return Promise.resolve(new Response(JSON.stringify(registry), { status: 200 }));
    }));
    const run = vi.fn((command?: (signal: AbortSignal) => Promise<Response>) => {
      if (command) void command(new AbortController().signal);
    });
    const state = { data: registry, busy: false, error: "", message: "", run } as unknown as Parameters<typeof AlgorithmTelegram>[0]["state"];
    render(<AlgorithmTelegram state={state} algorithmId="resistance_short" />);
    expect(screen.getByText("Подключено:")).toBeInTheDocument();
    expect(screen.getByText("Main")).toBeInTheDocument();
    const user = userEvent.setup();
    await user.click(screen.getByRole("button", { name: "Настроить Telegram" }));
    const dialog = within(await screen.findByRole("dialog", { name: "Telegram · настройки алгоритма" }));

    expect(dialog.getByRole("switch", { name: "График матожидания" })).toHaveAttribute("aria-checked", "true");
    const candles = dialog.getByRole("switch", { name: "Свечной график" });
    expect(candles).toHaveAttribute("aria-checked", "false");
    fireEvent.click(candles);
    expect(candles).toHaveAttribute("aria-checked", "true");

    expect(dialog.getByText("Индикаторы на графике")).toBeInTheDocument();
    expect(dialog.getByRole("checkbox", { name: "Экстремум" })).toHaveAttribute("aria-checked", "true");
    expect(dialog.getByRole("checkbox", { name: "Имбалансы" })).toHaveAttribute("aria-checked", "true");
    fireEvent.click(dialog.getByRole("checkbox", { name: "Имбалансы" }));
    expect(dialog.getByRole("checkbox", { name: "Имбалансы" })).toHaveAttribute("aria-checked", "false");

    fireEvent.click(dialog.getByRole("button", { name: "Сохранить Telegram" }));
    await waitFor(() => expect(bodies).toHaveLength(1));
    const body = bodies[0] as { mode: string; channelIds: string[]; image: Record<string, unknown> };
    expect(body.mode).toBe("immediate");
    expect(body.channelIds).toEqual(["c1"]);
    expect(body.image).toMatchObject({
      expectancy: true, candles: true, timeframeMode: "fixed", timeframe: "15m",
      timeframeSource: null, visibleIndicators: ["pivot-high-ray", "rsi-divergence"],
      candleCount: 260, deliveryMode: "wait",
    });
    expect(run).toHaveBeenCalled();
  });
});

describe("per-profile Telegram routes", () => {
  const custom = { ...registry.routes[0]!, channelIds: ["c1"], mode: "confirmed" as const, kind: "manual" as const, profileId: 4, enabled: true };
  const off = { ...custom, kind: "fixed" as const, profileId: 9, enabled: false };
  const data: Registry = { ...registry, profileRoutes: [custom, off] };

  it("resolves the effective route: override, disabled, or inherited", () => {
    expect(effectiveTelegram(data, "resistance_short", "manual", 4)).toEqual({ state: "custom", text: "Main · свои настройки" });
    expect(effectiveTelegram(data, "resistance_short", "fixed", 9)).toEqual({ state: "off", text: "Не отправляется" });
    expect(effectiveTelegram(data, "resistance_short", "adaptive", 4)).toEqual({ state: "inherited", text: "Main" });
    expect(effectiveTelegram(data, "resistance_short")).toEqual({ state: "inherited", text: "Main" });
    expect(effectiveTelegram(data, "price_volume_spike")).toEqual({ state: "inherited", text: "Не настроено" });
    expect(effectiveTelegram(null, "resistance_short")).toEqual({ state: "unknown", text: "Нет данных" });
  });

  it("starts a saved override in custom mode and reverts to inheritance through DELETE", async () => {
    const requests: { method: string; path: string }[] = [];
    vi.stubGlobal("fetch", vi.fn((path: string, init?: RequestInit) => {
      requests.push({ method: init?.method ?? "GET", path });
      return Promise.resolve(new Response(JSON.stringify(data), { status: 200 }));
    }));
    const run = vi.fn();
    const state = { data, busy: false, error: "", message: "", run } as unknown as Parameters<typeof ProfileTelegramDialog>[0]["state"];
    const onClose = vi.fn();
    render(<ToastProvider><ProfileTelegramDialog target={{ kind: "manual", id: 4, algorithmId: "resistance_short", title: "Ручной профиль 4" }} state={state} onClose={onClose} /></ToastProvider>);
    const dialog = within(await screen.findByRole("dialog", { name: "Telegram профиля «Ручной профиль 4»" }));
    expect(dialog.getByRole("radio", { name: "Свои настройки" })).toBeChecked();
    expect(dialog.getByRole("radio", { name: "После подтверждения условий входа" })).toBeChecked();
    expect(screen.getByRole("button", { name: "Сохранить" })).toBeDisabled();
    fireEvent.click(screen.getByRole("radio", { name: "Как у алгоритма" }));
    fireEvent.click(screen.getByRole("button", { name: "Сохранить" }));
    await waitFor(() => expect(onClose).toHaveBeenCalled());
    expect(requests.find((request) => request.method === "DELETE")?.path).toBe("/v1/telegram/profile-routes/manual/4");
    expect(requests.some((request) => request.method === "PUT")).toBe(false);
    expect(run).toHaveBeenCalled();
    expect(await screen.findByText(/снова наследует настройки алгоритма/)).toBeVisible();
  });
});
