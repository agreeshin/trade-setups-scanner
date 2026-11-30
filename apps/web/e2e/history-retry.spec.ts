import { expect, test, type Page } from "@playwright/test";
import type { BackfillPlanRow } from "../src/lib/history-api";

const timeframes = ["2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"];
function failedPlan(): BackfillPlanRow {
  return {
    id: 4, fromUnix: 1780185600, toUnix: 1796022000, status: "completed",
    retryOfPlanId: null, retryPlanId: null, retryEligible: true, failedInstruments: 2,
    counts: { total: 3, pending: 0, enqueued: 3, failed: 0, cancelled: 0 }, activeJobs: 0,
    createdAt: "2026-11-30T07:00:00Z", updatedAt: "2026-11-30T08:00:00Z",
    pipeline: {
      version: 1, status: "failed", totalInstruments: 3, completedInstruments: 1, timeframes,
      raw: { pending: 0, throttled: 0, queued: 0, running: 0, cancel_requested: 0, done: 3, failed: 0, cancelled: 0 },
      htf: { waiting_raw: 0, pending: 0, throttled: 0, queued: 0, running: 0, done: 1, failed: 2, cancelled: 0 },
    },
  };
}
function retryPlan(): BackfillPlanRow {
  const parent = failedPlan();
  return { ...parent, id: 5, status: "completed", retryOfPlanId: 4, retryEligible: false, failedInstruments: 0,
    counts: { ...parent.counts, total: 2, enqueued: 2 },
    pipeline: { ...parent.pipeline!, status: "running", totalInstruments: 2, completedInstruments: 0,
      raw: { ...parent.pipeline!.raw, done: 2 }, htf: { ...parent.pipeline!.htf, done: 0, failed: 0, queued: 2 } },
  };
}
async function fixture(page: Page, initial: BackfillPlanRow, loseAck = false) {
  let plans = [initial];
  let posts = 0;
  let releasePost: (() => void) | undefined;
  await page.route("**/v1/**", async (route) => {
    const request = route.request();
    const path = new URL(request.url()).pathname;
    if (path === "/v1/history/backfill-plans/4/retry-failed") {
      expect(request.method()).toBe("POST");
      expect(request.postDataJSON()).toEqual({});
      posts++;
      await new Promise<void>((resolve) => { releasePost = resolve; });
      const child = retryPlan();
      plans = [child, { ...initial, retryPlanId: child.id, retryEligible: false }];
      if (loseAck) return route.abort("failed");
      return route.fulfill({ status: 202, json: { plan: child, created: true } });
    }
    expect(request.method()).toBe("GET");
    if (path === "/v1/session") return route.fulfill({ json: { authenticated: true, expiresAt: Date.now() + 3600000 } });
    if (path === "/v1/status") return route.fulfill({ json: { platform: "ready", marketData: "ready" } });
    if (path === "/v1/settings/ui") return route.fulfill({ json: { value: {} } });
    if (path === "/v1/algorithms") return route.fulfill({ json: { algorithms: [] } });
    if (path === "/v1/instruments") return route.fulfill({ json: { instruments: [
      { id: 1, exchange: "bybit", category: "linear", symbol: "BTCUSDT", status: "active" },
      { id: 23, exchange: "bybit", category: "linear", symbol: "4STOCKUSDT", status: "active" },
      { id: 42, exchange: "bybit", category: "linear", symbol: "AGIUSDT", status: "active" },
    ] } });
    if (path === "/v1/history/backfill-plans") return route.fulfill({ json: { plans } });
    if (path === "/v1/history/backfill-jobs") return route.fulfill({ json: { jobs: [], counts: { queued: 0, running: 0, done: 0, cancel_requested: 0, cancelled: 0, failed: 0 } } });
    if (path === "/v1/history/collection-targets") return route.fulfill({ json: { targets: [] } });
    if (path === "/v1/history/gap-repairs") return route.fulfill({ json: { jobs: [] } });
    if (path.endsWith("/items")) return route.fulfill({ json: { items: [], nextAfterInstrumentId: null } });
    return route.fulfill({ status: 503, json: { error: "fixture unavailable" } });
  });
  return { posts: () => posts, release: () => { expect(releasePost).toBeDefined(); releasePost!(); } };
}

for (const viewport of [{ width: 1440, height: 1000 }, { width: 375, height: 812 }]) {
  test(`history retry preserves the parent and shows the subset plan at ${viewport.width}px`, async ({ page }) => {
    await page.setViewportSize(viewport);
    const state = await fixture(page, failedPlan());
    await page.goto("/history");
    const button = page.getByRole("button", { name: "Повторить ошибки плана 4 (2)", exact: true });
    await expect(button).toBeVisible();
    expect(state.posts()).toBe(0);
    await button.click();
    await expect.poll(state.posts).toBe(1);
    await expect(button).toBeDisabled();
    state.release();
    await expect(page.getByText("Повтор ошибок плана #4", { exact: true })).toBeVisible();
    await expect(page.getByRole("region", { name: "Прогресс плана 4", exact: true })).toContainText("Обработано 1 из 3");
    await expect(page.getByRole("region", { name: "Прогресс плана 5", exact: true })).toContainText("Обработано 0 из 2");
    await expect(page.getByRole("button", { name: /^Повторить ошибки/ })).toHaveCount(0);
    await page.reload();
    await expect(page.getByText("Повтор ошибок плана #4", { exact: true })).toBeVisible();
    expect(state.posts()).toBe(1);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  });
}

test("raw dispatch completion does not offer retry while HTF is still pending", async ({ page }) => {
  const plan = failedPlan();
  plan.retryEligible = false;
  plan.pipeline = { ...plan.pipeline!, status: "running", completedInstruments: 0,
    htf: { ...plan.pipeline!.htf, done: 0, pending: 1 } };
  const state = await fixture(page, plan);
  await page.goto("/history");
  await expect(page.getByRole("region", { name: "Прогресс плана 4", exact: true })).toContainText("Обрабатывается");
  await expect(page.getByRole("button", { name: /^Повторить ошибки/ })).toHaveCount(0);
  expect(state.posts()).toBe(0);
});

test("a lost retry ACK is recovered by polling and reload without a second POST", async ({ page }) => {
  const state = await fixture(page, failedPlan(), true);
  await page.goto("/history");
  await page.getByRole("button", { name: "Повторить ошибки плана 4 (2)", exact: true }).click();
  await expect.poll(state.posts).toBe(1);
  state.release();
  await expect(page.getByRole("alert").filter({ hasText: /fetch|network|ответ|Failed/i })).toBeVisible();
  await expect(page.getByText("Повтор ошибок плана #4", { exact: true })).toBeVisible();
  await expect(page.getByRole("alert").filter({ hasText: /Повтор ошибок плана #4 не подтверждён/ })).toHaveCount(0);
  expect(state.posts()).toBe(1);
  await page.reload();
  await expect(page.getByText("Повтор ошибок плана #4", { exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: /^Повторить ошибки/ })).toHaveCount(0);
  expect(state.posts()).toBe(1);
});
