import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AlgorithmTelegram } from "./telegram-channels";
import type { Registry } from "../lib/telegram-api";

const registry: Registry = {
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

    expect(screen.getByRole("switch", { name: "График матожидания" })).toHaveAttribute("aria-checked", "true");
    const candles = screen.getByRole("switch", { name: "Свечной график" });
    expect(candles).toHaveAttribute("aria-checked", "false");
    fireEvent.click(candles);
    expect(candles).toHaveAttribute("aria-checked", "true");

    expect(screen.getByText("Индикаторы на графике")).toBeInTheDocument();
    expect(screen.getByRole("checkbox", { name: "Экстремум" })).toHaveAttribute("aria-checked", "true");
    expect(screen.getByRole("checkbox", { name: "Имбалансы" })).toHaveAttribute("aria-checked", "true");
    fireEvent.click(screen.getByRole("checkbox", { name: "Имбалансы" }));
    expect(screen.getByRole("checkbox", { name: "Имбалансы" })).toHaveAttribute("aria-checked", "false");

    fireEvent.click(screen.getByRole("button", { name: "Сохранить Telegram" }));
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
