import { afterEach, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { applyInterfaceSettings, DEFAULT_INTERFACE_SETTINGS } from "../lib/datetime-format";
import { HistoryPage } from "./history-page";
import { PENDING_HISTORY_COMMAND_KEY, type BackfillPipeline, type BackfillPlanItemsPage, type BackfillPlanRow } from "../lib/history-api";

afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); sessionStorage.clear(); applyInterfaceSettings(DEFAULT_INTERFACE_SETTINGS); });

async function openPicker() { await userEvent.click(screen.getByRole("button", { name: "Выбрать инструменты" })); }
async function closePicker() { await userEvent.click(screen.getByRole("button", { name: "Закрыть" })); }

const catalog = {
  instruments: [
    { id: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "active" },
    { id: 2, exchange: "bybit", category: "linear", symbol: "ETHUSDT", status: "active" },
    { id: 3, exchange: "bybit", category: "linear", symbol: "OLDUSDT", status: "delisted" },
  ],
};
const emptyCounts = { queued: 0, running: 0, done: 0, cancel_requested: 0, cancelled: 0, failed: 0 };
const planFixture: BackfillPlanRow = { id: 5, fromUnix: 1767225600, toUnix: 1767312000, status: "active", counts: { total: 2, pending: 1, enqueued: 1, failed: 0, cancelled: 0 }, activeJobs: 1, pipeline: null, createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z" };
const pipeline: BackfillPipeline = { version: 1, status: "running", totalInstruments: 850, completedInstruments: 834,
  timeframes: ["2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"],
  raw: { pending: 0, throttled: 0, queued: 0, running: 0, cancel_requested: 0, done: 850, failed: 0, cancelled: 0 },
  htf: { waiting_raw: 0, pending: 10, throttled: 5, queued: 0, running: 0, done: 834, failed: 1, cancelled: 0 } };
const pipelinePlan: BackfillPlanRow = { ...planFixture, status: "completed", counts: { total: 850, pending: 0, enqueued: 850, failed: 0, cancelled: 0 }, activeJobs: 0, pipeline };
const failedPlan: BackfillPlanRow = { ...pipelinePlan, retryOfPlanId: null, retryPlanId: null, retryEligible: true, failedInstruments: 2,
  pipeline: { ...pipeline, status: "failed", completedInstruments: 848,
    htf: { waiting_raw: 0, pending: 0, throttled: 0, queued: 0, running: 0, done: 848, failed: 2, cancelled: 0 } } };
const retryPlan: BackfillPlanRow = { ...failedPlan, id: 9, retryOfPlanId: 5, retryEligible: false, failedInstruments: 0,
  counts: { total: 2, pending: 0, enqueued: 2, failed: 0, cancelled: 0 },
  pipeline: { ...pipeline, status: "running", totalInstruments: 2, completedInstruments: 0,
    raw: { ...pipeline.raw, done: 2 },
    htf: { waiting_raw: 0, pending: 2, throttled: 0, queued: 0, running: 0, done: 0, failed: 0, cancelled: 0 } } };
const coverageSummary = {
  instruments: [
    { instrumentId: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "active", firstMinuteUnix: 1767225600, lastMinuteUnix: 1767312000, totalCandles: 1440, missingMinutes: 5, verifiedMinutes: 2 },
    { instrumentId: 2, exchange: "bybit", category: "linear", symbol: "ETHUSDT", status: "active", firstMinuteUnix: null, lastMinuteUnix: null, totalCandles: 0, missingMinutes: 0, verifiedMinutes: 0 },
    { instrumentId: 3, exchange: "bybit", category: "linear", symbol: "OLDUSDT", status: "delisted", firstMinuteUnix: null, lastMinuteUnix: null, totalCandles: 0, missingMinutes: 0, verifiedMinutes: 0 },
  ],
};

function stubFetch(options: { instruments?: typeof catalog.instruments; counts?: typeof emptyCounts; plans?: BackfillPlanRow[]; summaries?: unknown; historyResponses?: ("lost" | "conflict" | "invalid_ack" | "ack")[]; retryResponses?: ("lost" | "conflict" | "invalid_ack" | "ack")[]; retryPlans?: BackfillPlanRow[]; itemsPages?: Record<string, BackfillPlanItemsPage>; itemsError?: boolean } = {}) {
  const posts: { url: string; body: unknown }[] = [];
  vi.stubGlobal("fetch", vi.fn((url: string, init?: RequestInit) => {
    const path = url.replace(/^https?:\/\/[^/]+/, "");
    if (init?.method === "POST") {
      posts.push({ url: path, body: typeof init.body === "string" ? (JSON.parse(init.body) as unknown) : null });
      if (path.endsWith("/retry-failed")) {
        const attempt = posts.filter((post) => post.url.endsWith("/retry-failed")).length - 1;
        const outcome = options.retryResponses?.[attempt] ?? "ack";
        if (outcome === "lost") return Promise.reject(new Error("Retry ACK lost"));
        if (outcome === "conflict") return Promise.resolve(new Response(JSON.stringify({ error: "retry_not_available" }), { status: 409 }));
        return Promise.resolve(new Response(JSON.stringify({ plan: outcome === "invalid_ack" ? {} : options.retryPlans?.[attempt] ?? retryPlan, created: attempt === 0 }), { status: 202 }));
      }
      if (path === "/v1/history/backfill-plans") {
        const attempt = posts.filter((post) => post.url === path).length - 1;
        const outcome = options.historyResponses?.[attempt] ?? "ack";
        if (outcome === "lost") return Promise.reject(new Error("ACK lost"));
        if (outcome === "conflict") return Promise.resolve(new Response(JSON.stringify({ error: "idempotency_conflict" }), { status: 409 }));
        if (outcome === "invalid_ack") return Promise.resolve(new Response(JSON.stringify({ plan: {} }), { status: 202 }));
        return Promise.resolve(new Response(JSON.stringify({ plan: planFixture }), { status: 202 }));
      }
      if (path === "/v1/history/gap-repairs") return Promise.resolve(new Response(JSON.stringify({ created: 2 }), { status: 202 }));
      return Promise.resolve(new Response(JSON.stringify({ jobs: [], created: 2, declined: 0 }), { status: 202 }));
    }
    if (init?.method === "PUT") {
      posts.push({ url: path, body: typeof init.body === "string" ? (JSON.parse(init.body) as unknown) : null });
      if (path === "/v1/history/collection-targets") return Promise.resolve(new Response(JSON.stringify({ updated: 2, enabled: true }), { status: 200 }));
      return Promise.resolve(new Response(JSON.stringify({}), { status: 200 }));
    }
    if (path === "/v1/instruments") return Promise.resolve(new Response(JSON.stringify(options.instruments ? { instruments: options.instruments } : catalog), { status: 200 }));
    if (path === "/v1/history/instruments/coverage-summary") return Promise.resolve(new Response(JSON.stringify(options.summaries ?? coverageSummary), { status: 200 }));
    if (path === "/v1/history/instruments/listing") return Promise.resolve(new Response(JSON.stringify({ instruments: options.instruments ?? catalog.instruments.slice(0, 2) }), { status: 200 }));
    if (path === "/v1/history/backfill-jobs") return Promise.resolve(new Response(JSON.stringify({ jobs: [], nextBeforeId: null, counts: options.counts ?? emptyCounts }), { status: 200 }));
    if (path === "/v1/history/backfill-plans") return Promise.resolve(new Response(JSON.stringify({ plans: options.plans ?? [] }), { status: 200 }));
    if (/^\/v1\/history\/backfill-plans\/\d+\/items\?/.test(path)) {
      const cursor = new URL(path, "http://fixture").searchParams.get("afterInstrumentId") ?? "0";
      return Promise.resolve(new Response(JSON.stringify(options.itemsPages?.[cursor] ?? { items: [], nextAfterInstrumentId: null }), { status: options.itemsError ? 503 : 200 }));
    }
    if (path === "/v1/history/gap-repairs") return Promise.resolve(new Response(JSON.stringify({ jobs: [] }), { status: 200 }));
    if (path === "/v1/history/collection-targets") return Promise.resolve(new Response(JSON.stringify({ targets: [] }), { status: 200 }));
    return Promise.resolve(new Response(JSON.stringify({}), { status: 200 }));
  }));
  return posts;
}

it("shows the server-side bulk load status that survives page reloads", async () => {
  stubFetch({ counts: { ...emptyCounts, queued: 2, running: 1 } });
  render(<HistoryPage />);
  expect(await screen.findByText(/Идёт массовая загрузка истории: активных заданий 3/)).toBeInTheDocument();
  expect(screen.getByText(/в очереди 2, выполняется 1/)).toBeInTheDocument();
});

it("reports raw inactivity separately from HTF progress and routine collection", async () => {
  stubFetch();
  render(<HistoryPage />);
  expect(await screen.findByText(/Активных raw-заданий загрузки сейчас нет/)).toBeInTheDocument();
});

it("imports the bybit listing, keeps the list editable and submits one confirmed batch", async () => {
  applyInterfaceSettings({ ...DEFAULT_INTERFACE_SETTINGS, timezone: "Asia/Yekaterinburg" });
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(new Date("2026-11-20T12:00:00Z"));
  const posts = stubFetch();
  render(<HistoryPage />);
  await screen.findByText(/Выбрано инструментов: 0/);
  expect(screen.queryByText(/Лимит одного запуска/)).not.toBeInTheDocument();
  expect(screen.queryByText(/Уменьшите список/)).not.toBeInTheDocument();
  await openPicker();
  expect(screen.getByRole("button", { name: "Импортировать текущий листинг Bybit (линейные USDT perpetual)" })).toHaveClass("max-w-full", "whitespace-normal");
  await userEvent.click(screen.getByRole("button", { name: "Импортировать текущий листинг Bybit (линейные USDT perpetual)" }));
  expect(await screen.findByText(/Импортирован текущий листинг Bybit: 2/)).toBeInTheDocument();
  expect(await screen.findByText(/Выбрано инструментов: 2/)).toBeInTheDocument();
  await closePicker();
  fireEvent.change(screen.getByLabelText("Начало загрузки"), { target: { value: "2026-01-01T00:00" } });
  fireEvent.change(screen.getByLabelText("Конец загрузки"), { target: { value: "2026-01-02T00:00" } });
  await userEvent.click(screen.getByRole("button", { name: "Создать план загрузки (2)" }));
  expect(await screen.findByText(/Создан план загрузки #5: 2 инструментов/)).toBeInTheDocument();
  await userEvent.click(within(screen.getByRole("region", { name: "Загрузить историю" })).getByRole("button", { name: "О разделе" }));
  expect(screen.getByText(/Один план подготавливает 1m и все 11 старших периодов/)).toBeInTheDocument();
  expect(screen.getByText(/Загрузка истории не включает выключенный текущий сбор/)).toBeInTheDocument();
  expect(posts).toHaveLength(1);
  const plan = posts[0] as { url: string; body: { instrumentIds: number[]; fromUnix: number; toUnix: number } };
  expect(plan.url).toBe("/v1/history/backfill-plans");
  expect(plan.body.instrumentIds).toEqual([1, 2]);
  expect(plan.body.fromUnix).toBe(Date.parse("2025-12-31T19:00:00Z") / 1000);
  expect(plan.body.toUnix).toBe(Date.parse("2026-01-01T19:00:00Z") / 1000);
  expect((posts[0]!.body as { idempotencyKey: string }).idempotencyKey).toMatch(/^[A-Za-z0-9._:-]{1,128}$/);
});

it("creates the full 844-instrument plan without randomUUID and retains its fallback identity after lost ACK", async () => {
  applyInterfaceSettings({ ...DEFAULT_INTERFACE_SETTINGS, timezone: "UTC" });
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(new Date("2026-12-01T12:00:00Z"));
  const getRandomValues = vi.fn(crypto.getRandomValues.bind(crypto));
  vi.stubGlobal("crypto", { getRandomValues });
  const instruments = Array.from({ length: 844 }, (_, index) => ({ ...catalog.instruments[0]!, id: index + 1, symbol: `COIN${index + 1}USDT` }));
  const posts = stubFetch({ instruments, historyResponses: ["lost", "ack"] });
  const view = render(<HistoryPage />);
  await screen.findByText(/Выбрано инструментов: 0/);
  await openPicker();
  await userEvent.click(screen.getByRole("button", { name: "Импортировать текущий листинг Bybit (линейные USDT perpetual)" }));
  await screen.findByText(/Выбрано инструментов: 844/);
  await closePicker();
  fireEvent.change(screen.getByLabelText("Начало загрузки"), { target: { value: "2026-05-31T00:00" } });
  fireEvent.change(screen.getByLabelText("Конец загрузки"), { target: { value: "2026-11-30T00:00" } });
  fireEvent.change(screen.getByLabelText("Конец загрузки"), { target: { value: "2026-11-30T12:00" } });
  await userEvent.click(screen.getByRole("button", { name: "Создать план загрузки (844)" }));
  expect(screen.queryByText("crypto.randomUUID is not a function")).not.toBeInTheDocument();
  expect(await screen.findByText("ACK lost")).toBeInTheDocument();
  expect(posts).toHaveLength(1);
  expect(posts[0]).toEqual({ url: "/v1/history/backfill-plans", body: {
    instrumentIds: instruments.map((instrument) => instrument.id),
    fromUnix: Date.parse("2026-05-31T00:00:00Z") / 1000,
    toUnix: Date.parse("2026-11-30T12:00:00Z") / 1000,
    idempotencyKey: expect.stringMatching(/^[0-9a-f]{32}$/) as unknown,
  } });
  expect(getRandomValues).toHaveBeenCalledTimes(1);
  view.unmount(); render(<HistoryPage />);
  await userEvent.click(screen.getByRole("button", { name: "Повторить неподтверждённую команду" }));
  await screen.findByText(/Создан план загрузки #5/);
  expect(posts).toHaveLength(2);
  expect(posts[1]).toEqual(posts[0]);
  expect(getRandomValues).toHaveBeenCalledTimes(1);
  expect(sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY)).toBeNull();
}, 15_000);

it("shows durable raw-done / HTF-pending, throttled and failed counters over all 850 items on every tab and reload", async () => {
  const posts = stubFetch({ plans: [pipelinePlan] });
  const view = render(<HistoryPage />);
  const common = await screen.findByRole("region", { name: "Прогресс планов истории" });
  expect(within(common).getByText(/Обработано 834 из 850 инструментов/)).toBeInTheDocument();
  expect(within(common).getByText(/1m:.*готово 850/)).toBeInTheDocument();
  expect(within(common).getByText(/HTF:.*ожидает 10.*ограничено ресурсами 5.*ошибка 1/)).toBeInTheDocument();
  expect(screen.getByText("постановка завершена")).toBeInTheDocument();
  const row = screen.getByRole("region", { name: "Прогресс плана 5" });
  expect(within(row).getByText(/Обработано 834 из 850/)).toBeInTheDocument();
  for (const name of ["Текущий сбор свечей", "Задания загрузки", "Старшие свечи"]) {
    await userEvent.click(screen.getByRole("tab", { name }));
    expect(within(common).getByText(/HTF:.*ожидает 10.*ограничено ресурсами 5/)).toBeVisible();
  }
  view.unmount(); render(<HistoryPage />);
  expect(within(await screen.findByRole("region", { name: "Прогресс планов истории" })).getByText(/Обработано 834 из 850/)).toBeInTheDocument();
  expect(posts).toEqual([]);
});

it.each([null, undefined])("never infers HTF completion for a legacy pipeline %s", async (legacy) => {
  const legacyPlan = { ...pipelinePlan };
  if (legacy === null) legacyPlan.pipeline = null;
  else delete legacyPlan.pipeline;
  stubFetch({ plans: [legacyPlan] }); render(<HistoryPage />);
  expect(await screen.findByText("постановка завершена")).toBeInTheDocument();
  expect(screen.getAllByText(/Прогресс raw\/HTF неизвестен/).length).toBeGreaterThan(0);
  expect(screen.queryByText(/Обработано 850 из 850/)).not.toBeInTheDocument();
  expect(screen.queryByText("Обработка завершена")).not.toBeInTheDocument();
});

it("distinguishes 850 dispatched plan instruments from 16 raw jobs after the cached834 bypass", async () => {
  const cachedPlan: BackfillPlanRow = { ...pipelinePlan, activeJobs: 16, pipeline: { ...pipeline, completedInstruments: 0,
    raw: { ...pipeline.raw, done: 834, queued: 16 },
    htf: { ...pipeline.htf, waiting_raw: 16, pending: 834, throttled: 0, done: 0, failed: 0 },
  } };
  stubFetch({ plans: [cachedPlan], counts: { ...emptyCounts, queued: 16 } }); render(<HistoryPage />);
  expect(await screen.findByText("постановка завершена")).toBeInTheDocument();
  expect(screen.getByRole("columnheader", { name: "Постановка инструментов" })).toBeInTheDocument();
  expect(screen.getByRole("columnheader", { name: "Инструментов: назначено / ждёт / ошибки" })).toBeInTheDocument();
  expect(screen.getByRole("columnheader", { name: "Активных raw-заданий" })).toBeInTheDocument();
  expect(screen.getByRole("cell", { name: "850 / 0 / 0" })).toBeInTheDocument();
  expect(screen.getByRole("cell", { name: "16" })).toBeInTheDocument();
  const progress = screen.getByRole("region", { name: "Прогресс плана 5" });
  expect(within(progress).getByText(/1m:.*в очереди 16.*готово 834/)).toBeInTheDocument();
  expect(within(progress).getByText(/HTF:.*ждёт raw 16.*ожидает 834/)).toBeInTheDocument();
  expect(within(progress).getByText(/Обработано 0 из 850/)).toBeInTheDocument();
  expect(screen.queryByText("все поставлены в очередь")).not.toBeInTheDocument();
  expect(screen.queryByText("Обработка завершена")).not.toBeInTheDocument();
});

it("can cancel the plan while HTF is outstanding after raw dispatch completed", async () => {
  const posts = stubFetch({ plans: [pipelinePlan] }); render(<HistoryPage />);
  await userEvent.click(await screen.findByRole("button", { name: "Отменить план 5" }));
  expect(await screen.findByText(/Отмена плана #5 запрошена/)).toBeInTheDocument();
  expect(posts.map((post) => post.url)).toEqual(["/v1/history/backfill-plans/5/cancel"]);
});

it("offers retry only for a terminal failed full workflow, never raw-dispatch completion or cancelled/legacy/healthy plans", async () => {
  const inProgress = { ...pipelinePlan, id: 4, retryEligible: true, failedInstruments: 1 };
  stubFetch({ plans: [inProgress, { ...failedPlan, id: 6, status: "cancelled" }, { ...failedPlan, id: 7, pipeline: null },
    { ...failedPlan, id: 8, pipeline: { ...failedPlan.pipeline!, status: "done" } }, failedPlan] });
  render(<HistoryPage />);
  expect(await screen.findByRole("button", { name: "Повторить ошибки плана 5 (2)" })).toBeInTheDocument();
  expect(screen.getAllByRole("button", { name: /Повторить ошибки/ })).toHaveLength(1);
});

it("posts one server-selected retry command and shows the returned child even while the plan list remains stale", async () => {
  const posts = stubFetch({ plans: [failedPlan] }); render(<HistoryPage />);
  await userEvent.click(await screen.findByRole("button", { name: "Повторить ошибки плана 5 (2)" }));
  expect(await screen.findByText("Повтор ошибок плана #5")).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Повтор #9" })).toBeInTheDocument();
  expect(screen.getByRole("region", { name: "Прогресс плана 9" })).toHaveTextContent("Обработано 0 из 2");
  expect(screen.queryByRole("button", { name: /Повторить ошибки/ })).not.toBeInTheDocument();
  expect(posts).toEqual([{ url: "/v1/history/backfill-plans/5/retry-failed", body: {} }]);
  expect(await screen.findByRole("region", { name: "Инструменты плана 9" })).toBeInTheDocument();
});

it("keeps retry explicit after lost ACK/reload and does not depend on edited history form dates", async () => {
  const posts = stubFetch({ plans: [failedPlan], retryResponses: ["lost", "ack"] });
  const view = render(<HistoryPage />); await userEvent.click(await screen.findByRole("button", { name: /Повторить ошибки плана 5/ }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Retry ACK lost");
  expect(screen.queryByText("Повтор ошибок плана #5")).not.toBeInTheDocument();
  view.unmount(); render(<HistoryPage />); await screen.findByRole("button", { name: /Повторить ошибки плана 5/ });
  expect(posts).toHaveLength(1);
  fireEvent.change(screen.getByLabelText("Начало загрузки"), { target: { value: "2020-01-01T00:00" } });
  await userEvent.click(screen.getByRole("button", { name: /Повторить ошибки плана 5/ }));
  await screen.findByText("Повтор ошибок плана #5");
  expect(posts).toEqual(Array.from({ length: 2 }, () => ({ url: "/v1/history/backfill-plans/5/retry-failed", body: {} })));
});

it.each(["conflict", "invalid_ack"] as const)("does not show a successful retry for %s", async (outcome) => {
  const posts = stubFetch({ plans: [failedPlan], retryResponses: [outcome] }); render(<HistoryPage />);
  await userEvent.click(await screen.findByRole("button", { name: /Повторить ошибки плана 5/ }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Повтор ошибок плана #5 не подтверждён");
  expect(screen.queryByText("Повтор ошибок плана #5")).not.toBeInTheDocument(); expect(posts).toHaveLength(1);
});

it("removes an uncertain ACK banner when a later saved read confirms the accepted child without another POST", async () => {
  const plans = [failedPlan]; const posts = stubFetch({ plans, retryResponses: ["lost"] }); render(<HistoryPage />);
  await userEvent.click(await screen.findByRole("button", { name: /Повторить ошибки плана 5/ }));
  expect(await screen.findByRole("alert")).toHaveTextContent("Retry ACK lost");
  plans.splice(0, 1, { ...failedPlan, retryEligible: false, retryPlanId: 9 }, retryPlan);
  await userEvent.click(screen.getByRole("tab", { name: "Текущий сбор свечей" }));
  await userEvent.click(screen.getByRole("button", { name: "Обновить историю" }));
  await userEvent.click(screen.getByRole("tab", { name: "Загрузка истории" }));
  expect(await screen.findByRole("button", { name: "Повтор #9" })).toBeInTheDocument();
  expect(screen.queryByRole("alert")).not.toBeInTheDocument(); expect(posts).toHaveLength(1);
});

it("blocks parallel clicks and aborts the finite retry request on unmount", async () => {
  stubFetch({ plans: [failedPlan] });
  const fetch = vi.mocked(globalThis.fetch); const original = fetch.getMockImplementation()!;
  let command: RequestInit | undefined, requests = 0;
  fetch.mockImplementation((input, init) => {
    if (typeof input === "string" && input.endsWith("/retry-failed")) {
      requests++; command = init; return new Promise<Response>((_resolve, reject) => {
        init?.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")), { once: true });
      });
    }
    return original(input, init);
  });
  const view = render(<HistoryPage />); const button = await screen.findByRole("button", { name: /Повторить ошибки плана 5/ });
  fireEvent.click(button); fireEvent.click(button); expect(requests).toBe(1); expect(button).toBeDisabled();
  view.unmount(); expect(command?.signal?.aborted).toBe(true);
});

it("links an accepted parent after reload and permits a new explicit retry only from its failed child", async () => {
  const child = { ...failedPlan, id: 9, retryOfPlanId: 5 };
  const grandchild = { ...retryPlan, id: 10, retryOfPlanId: 9 };
  const posts = stubFetch({ plans: [{ ...failedPlan, retryEligible: false, retryPlanId: 9 }, child], retryPlans: [grandchild] });
  render(<HistoryPage />); expect(await screen.findByRole("button", { name: "Повтор #9" })).toBeInTheDocument();
  expect(screen.queryByRole("button", { name: /Повторить ошибки плана 5/ })).not.toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: /Повторить ошибки плана 9/ }));
  expect(await screen.findByText("Повтор ошибок плана #9")).toBeInTheDocument();
  expect(posts).toEqual([{ url: "/v1/history/backfill-plans/9/retry-failed", body: {} }]);
});

it("pages per-plan instrument details without accumulating earlier records or creating work", async () => {
  const item = { instrumentId: 1, dispatchStatus: "enqueued", rawStatus: "done" as const, htfStatus: "throttled" as const, rawJobId: null, aggregationJobId: null, rawError: null, htfError: "database_bytes_exceeded", aggregationCursorUnix: null };
  const posts = stubFetch({ plans: [pipelinePlan], itemsPages: {
    "0": { items: [item], nextAfterInstrumentId: 1 },
    "1": { items: [{ ...item, instrumentId: 2, htfStatus: "running", aggregationJobId: "saved-htf-job", aggregationCursorUnix: 1767225600, htfError: null }], nextAfterInstrumentId: null },
  } });
  render(<HistoryPage />); await userEvent.click(await screen.findByRole("button", { name: "Инструменты плана 5" }));
  const detail = await screen.findByRole("region", { name: "Инструменты плана 5" });
  expect(await within(detail).findByText("database_bytes_exceeded")).toBeInTheDocument();
  await userEvent.click(within(detail).getByRole("button", { name: "Следующие инструменты" }));
  expect(await within(detail).findByText(/saved-htf-job/)).toBeInTheDocument();
  expect(within(detail).queryByText("database_bytes_exceeded")).not.toBeInTheDocument();
  expect(within(detail).queryByRole("button", { name: "Следующие инструменты" })).not.toBeInTheDocument();
  await userEvent.click(within(detail).getByRole("button", { name: "Сначала" }));
  expect(await within(detail).findByText("database_bytes_exceeded")).toBeInTheDocument();
  expect(posts).toEqual([]);
});

it("keeps failed item reads unknown rather than showing no instruments", async () => {
  stubFetch({ plans: [pipelinePlan], itemsError: true }); render(<HistoryPage />);
  await userEvent.click(await screen.findByRole("button", { name: "Инструменты плана 5" }));
  expect(await screen.findByText(/Инструменты плана неизвестны/)).toBeInTheDocument();
  expect(screen.queryByText("В этой странице инструментов нет.")).not.toBeInTheDocument();
});

it("polls item details only while visible and aborts requests/timers when closed or unmounted", async () => {
  stubFetch({ plans: [pipelinePlan] }); const view = render(<HistoryPage />);
  await userEvent.click(await screen.findByRole("button", { name: "Инструменты плана 5" }));
  await screen.findByText("В этой странице инструментов нет.");
  await userEvent.click(screen.getByRole("tab", { name: "Текущий сбор свечей" }));
  vi.useFakeTimers();
  fireEvent.click(screen.getByRole("tab", { name: "Загрузка истории" }));
  await act(async () => { await Promise.resolve(); });
  const fetch = vi.mocked(globalThis.fetch);
  const reads = () => fetch.mock.calls.filter(([url]) => typeof url === "string" && url.includes("/backfill-plans/5/items?"));
  const before = reads().length;
  await act(async () => { await vi.advanceTimersByTimeAsync(3001); });
  expect(reads().length).toBeGreaterThan(before);
  fireEvent.click(screen.getByRole("tab", { name: "Задания загрузки" }));
  const paused = reads().length;
  await act(async () => { await vi.advanceTimersByTimeAsync(6000); });
  expect(reads()).toHaveLength(paused);
  expect(reads().some(([, init]) => init?.signal?.aborted)).toBe(true);
  view.unmount(); expect(vi.getTimerCount()).toBe(0);
});

async function prepareHistory() {
  await openPicker();
  await userEvent.click(screen.getByRole("button", { name: "Импортировать текущий листинг Bybit (линейные USDT perpetual)" }));
  await screen.findByText(/Выбрано инструментов: 2/);
  await closePicker();
  fireEvent.change(screen.getByLabelText("Начало загрузки"), { target: { value: "2026-01-01T00:00" } });
  fireEvent.change(screen.getByLabelText("Конец загрузки"), { target: { value: "2026-01-02T00:00" } });
}
it("retains the exact single POST identity after lost ACK/reload and uses a new key for later intentional identical loading", async () => {
  const posts = stubFetch({ historyResponses: ["lost", "ack", "ack"] });
  const view = render(<HistoryPage />); await prepareHistory();
  await userEvent.click(screen.getByRole("button", { name: "Создать план загрузки (2)" }));
  expect(await screen.findByText("ACK lost")).toBeInTheDocument();
  expect(sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY)).not.toBeNull();
  view.unmount(); render(<HistoryPage />);
  expect(posts).toHaveLength(1);
  await userEvent.click(screen.getByRole("button", { name: "Повторить неподтверждённую команду" }));
  await screen.findByText(/Создан план загрузки #5/);
  expect(posts).toHaveLength(2); expect(posts[1]!.body).toEqual(posts[0]!.body);
  expect(sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY)).toBeNull();
  await prepareHistory(); await userEvent.click(screen.getByRole("button", { name: "Создать план загрузки (2)" }));
  await screen.findByText(/Создан план загрузки #5/);
  const first = posts[0]!.body as { idempotencyKey: string };
  const later = posts[2]!.body as { idempotencyKey: string };
  expect(later.idempotencyKey).not.toBe(first.idempotencyKey);
  expect(posts.every((post) => post.url === "/v1/history/backfill-plans")).toBe(true);
});

it("retains HTTP409 identity until explicit new intent and does not auto-submit a replacement", async () => {
  const posts = stubFetch({ historyResponses: ["conflict", "ack"] }); render(<HistoryPage />); await prepareHistory();
  await userEvent.click(screen.getByRole("button", { name: "Создать план загрузки (2)" }));
  expect(await screen.findByText("idempotency_conflict")).toBeInTheDocument();
  const before = sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY);
  expect(before).not.toBeNull();
  await userEvent.click(screen.getByRole("button", { name: "Новая команда вместо повтора" }));
  expect(posts).toHaveLength(1); expect(sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY)).toBeNull();
  await userEvent.click(screen.getByRole("button", { name: "Создать план загрузки (2)" }));
  await screen.findByText(/Создан план загрузки #5/);
  expect(posts[1]!.body).not.toEqual(posts[0]!.body);
});

it("does not send a POST when pending identity cannot be persisted", async () => {
  const posts = stubFetch(); render(<HistoryPage />); await prepareHistory();
  vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => { throw new Error("Storage denied"); });
  await userEvent.click(screen.getByRole("button", { name: "Создать план загрузки (2)" }));
  expect(await screen.findByText("Storage denied")).toBeInTheDocument(); expect(posts).toEqual([]);
});

it("does not clear uncertain identity for a malformed success response", async () => {
  const posts = stubFetch({ historyResponses: ["invalid_ack"] }); render(<HistoryPage />); await prepareHistory();
  await userEvent.click(screen.getByRole("button", { name: "Создать план загрузки (2)" }));
  expect(await screen.findByText(/подтверждение плана некорректно/)).toBeInTheDocument();
  expect(posts).toHaveLength(1); expect(sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY)).not.toBeNull();
});

it("shows the coverage overview table with data-only default and symbol filter", async () => {
  stubFetch();
  render(<HistoryPage />);
  await userEvent.click(screen.getByRole("tab", { name: "Текущий сбор свечей" }));
  expect(await screen.findByRole("heading", { name: "Обзор покрытия истории" })).toBeInTheDocument();
  expect(screen.getByText(/Инструментов со свечами: 1 из 3/)).toBeInTheDocument();
  expect(screen.getByText("1440")).toBeInTheDocument();
  expect(screen.getByText("5")).toBeInTheDocument();
  expect(screen.getAllByRole("columnheader", { name: "Из них без торговли" })).toHaveLength(1);
  expect(screen.getByText("2")).toBeInTheDocument();
  expect(screen.queryByText("—")).not.toBeInTheDocument();
  fireEvent.click(screen.getByLabelText("Только инструменты со свечами"));
  expect(await screen.findAllByText("—")).toHaveLength(4);
  fireEvent.change(screen.getByLabelText("Фильтр по символу"), { target: { value: "zzz" } });
  expect(await screen.findByText("Нет инструментов по текущему фильтру.")).toBeInTheDocument();
});

it("keeps building/unavailable instruments visible and last-good stale counts without false empty values", async () => {
  stubFetch({ summaries: { instruments: [
    { ...coverageSummary.instruments[0], summaryStatus: "stale", summaryUpdatedAt: "2026-11-25T00:00:00Z" },
    { ...coverageSummary.instruments[1], summaryStatus: "building", totalCandles: null, missingMinutes: null, verifiedMinutes: null },
    { ...coverageSummary.instruments[2], summaryStatus: "unavailable", totalCandles: null, missingMinutes: null, verifiedMinutes: null },
  ] } });
  render(<HistoryPage />);
  await userEvent.click(screen.getByRole("tab", { name: "Текущий сбор свечей" }));
  expect(await screen.findByText("Сводка строится")).toBeInTheDocument();
  expect(screen.getByText("Сводка недоступна")).toBeInTheDocument();
  expect(screen.getByText("Сводка устарела — последние подтверждённые данные")).toBeInTheDocument();
  expect(screen.getByText("1440")).toBeInTheDocument();
  expect(screen.getByText(/Покрытие ещё неизвестно для 2 инструментов/)).toBeInTheDocument();
  expect(screen.getAllByText("неизвестно")).toHaveLength(10);
  expect(screen.queryByText("Нет инструментов по текущему фильтру.")).not.toBeInTheDocument();
});

it.each(["UTC", "Asia/Yekaterinburg", "America/New_York"])("resets a newly picked date to LOCAL midnight in configured %s", (timezone) => {
  applyInterfaceSettings({ ...DEFAULT_INTERFACE_SETTINGS, timezone });
  stubFetch();
  render(<HistoryPage />);
  const from = screen.getByLabelText("Начало загрузки");
  fireEvent.change(from, { target: { value: "2026-01-30T14:30" } });
  expect(from).toHaveValue("2026-01-30T00:00");
  fireEvent.change(from, { target: { value: "2026-01-30T09:15" } });
  expect(from).toHaveValue("2026-01-30T09:15");
  fireEvent.change(from, { target: { value: "2026-02-01T09:15" } });
  expect(from).toHaveValue("2026-02-01T00:00");
});

it.each([
  ["Asia/Yekaterinburg", "2026-01-09T22:35:49Z", "2026-01-10T03:35", "2026-01-09T09:20"],
  ["America/New_York", "2026-01-10T02:35:49Z", "2026-01-09T21:35", "2026-01-10T09:20"],
])("sets today's end to the current wall time in configured %s", (timezone, now, today, other) => {
  applyInterfaceSettings({ ...DEFAULT_INTERFACE_SETTINGS, timezone });
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(new Date(now));
  stubFetch();
  render(<HistoryPage />);
  const to = screen.getByLabelText("Конец загрузки");
  fireEvent.change(to, { target: { value: `${today.slice(0, 10)}T09:20` } });
  expect(to).toHaveValue(today);
  const edited = `${today.slice(0, 10)}T12:10`;
  fireEvent.change(to, { target: { value: edited } });
  expect(to).toHaveValue(edited);
  fireEvent.change(to, { target: { value: other } });
  expect(to).toHaveValue(`${other.slice(0, 10)}T00:00`);
});

it("lists active plans with pending items and cancels a plan", async () => {
  const posts = stubFetch({ plans: [planFixture] });
  render(<HistoryPage />);
  expect(await screen.findByText(/Активных планов загрузки: 1/)).toBeInTheDocument();
  expect(screen.getByText(/Инструментов ожидают освобождения лимитов очереди: 1/)).toBeInTheDocument();
  await userEvent.click(screen.getByRole("button", { name: "Отменить план 5" }));
  expect(await screen.findByText(/Отмена плана #5 запрошена/)).toBeInTheDocument();
  expect(posts.some((post) => post.url === "/v1/history/backfill-plans/5/cancel")).toBe(true);
});

it("bulk-enables collection for listing-imported instruments", async () => {
  const posts = stubFetch();
  render(<HistoryPage />);
  await userEvent.click(screen.getByRole("tab", { name: "Текущий сбор свечей" }));
  expect(await screen.findByText(/Актуальность HTF неизвестна: Неподдерживаемый формат/)).toBeInTheDocument();
  await openPicker();
  expect(screen.getByRole("button", { name: "Импортировать листинг для сбора" })).toBeEnabled();
  await userEvent.click(screen.getByRole("button", { name: "Импортировать листинг для сбора" }));
  expect(await screen.findByText(/Листинг Bybit загружен: 2 инструментов/)).toBeInTheDocument();
  await closePicker();
  await userEvent.click(screen.getByRole("button", { name: "Включить сбор для выбранных (2)" }));
  expect(await screen.findByText(/Сбор включён для 2 инструментов/)).toBeInTheDocument();
  expect(posts.find((post) => post.url === "/v1/history/collection-targets")?.body).toEqual({ instrumentIds: [1, 2], enabled: true });
});

it("starts gap repairs for listing-imported instruments", async () => {
  const posts = stubFetch();
  render(<HistoryPage />);
  await userEvent.click(screen.getByRole("tab", { name: "Текущий сбор свечей" }));
  await openPicker();
  await userEvent.click(screen.getByRole("button", { name: "Импортировать листинг для сбора" }));
  expect(await screen.findByText(/Листинг Bybit загружен: 2 инструментов/)).toBeInTheDocument();
  await closePicker();
  await userEvent.click(screen.getByRole("button", { name: "Проверить и заполнить пропуски (2)" }));
  expect(await screen.findByText(/Создано операций ремонта пропусков: 2/)).toBeInTheDocument();
  expect(posts.find((post) => post.url === "/v1/history/gap-repairs")?.body).toEqual({ instrumentIds: [1, 2] });
});

it("groups long lists into separate tabs", async () => {
  stubFetch();
  render(<HistoryPage />);
  expect(await screen.findByRole("heading", { name: "Загрузить историю" })).toBeInTheDocument();
  expect(screen.queryByRole("heading", { name: "Текущий сбор свечей" })).not.toBeInTheDocument();
  await userEvent.click(screen.getByRole("tab", { name: "Текущий сбор свечей" }));
  expect(await screen.findByRole("heading", { name: "Текущий сбор свечей" })).toBeInTheDocument();
  expect(screen.getByText("Выберите инструмент для управления сбором.")).toBeInTheDocument();
  await userEvent.click(screen.getByRole("tab", { name: "Задания загрузки" }));
  expect(await screen.findByText("Заданий загрузки пока нет.")).toBeInTheDocument();
});

it("keeps the higher-timeframe inspector optional and read-only without altering ordinary loading", async () => {
  const posts = stubFetch();
  render(<HistoryPage />);
  await userEvent.click(screen.getByRole("tab", { name: "Старшие свечи" }));
  expect(await screen.findByRole("heading", { name: "Старшие свечи" })).toBeInTheDocument();
  expect(screen.getByLabelText("Инструмент старших свечей")).toHaveValue("");
  await userEvent.click(within(screen.getByRole("region", { name: "Старшие свечи" })).getByRole("button", { name: "О разделе" }));
  expect(screen.getByText(/Эта страница ничего не рассчитывает, не загружает и не переключает/)).toBeInTheDocument();
  expect(screen.queryByRole("switch")).not.toBeInTheDocument();
  expect(screen.queryByRole("button", { name: /Заполнить старшую историю/ })).not.toBeInTheDocument();
  expect(posts).toEqual([]);
  await userEvent.click(screen.getByRole("tab", { name: "Загрузка истории" }));
  expect(await screen.findByRole("heading", { name: "Загрузить историю" })).toBeInTheDocument();
  expect(screen.getByLabelText("Начало загрузки")).toHaveValue("");
});
