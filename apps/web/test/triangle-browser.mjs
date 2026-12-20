// Invoked against a disposable Rust server; Rust runs the scheduler between configure and profiles.
import assert from "node:assert/strict";
import { chromium, expect } from "@playwright/test";
import { createServer } from "vite";

const api = process.argv[2];
const mode = process.argv[3] ?? "manual";
const geometry = mode === "geometry";
const configureGeometry = mode === "configure-geometry";
const continuousVersion = process.argv[4] ?? "1";
assert.ok(geometry || configureGeometry || ["manual", "configure", "profiles", "replay"].includes(mode));
assert.match(api, /^http:\/\/127\.0\.0\.1:\d+$/);
const web = await createServer({ envFile: false, server: { host: "127.0.0.1", port: 0, hmr: false }, logLevel: "error" });
let browser, page;
try {
  await web.listen();
  const origin = new URL(web.resolvedUrls.local[0]).origin;
  browser = await chromium.launch();
  page = await browser.newPage({ timezoneId: "UTC", serviceWorkers: "block" });
  page.setDefaultTimeout(10000);
  const errors = [];
  const posts = [];
  const sides = mode === "replay" ? JSON.parse(process.argv[4]) : [
    { id: "triangles_bullish", direction: "long", symbol: "ABC", instrumentId: 42, frames: ["2m", "1m"], initialThreshold: 0.6, threshold: 0.7 },
    { id: "triangles_bearish", direction: "short", symbol: "DEF", instrumentId: 43, frames: ["1m", "2m"], initialThreshold: 0.8, threshold: 0.9 },
  ];
  let active;
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;
    const method = request.method();
    if (url.origin !== origin) { errors.push("external request"); return route.abort(); }
    if (!path.startsWith("/v1/") && method === "GET") return route.continue();
    const json = (body) => route.fulfill({ json: body });
    if (method === "GET") {
      if (path === "/v1/session") return json({ authenticated: true, expiresAt: Date.now() + 3600000 });
      if (path === "/v1/status") return json({ platform: "ready", marketData: "ready" });
      // The replay fixture mounts only the settings, instruments and replay routers.
      if (mode === "replay" && /^\/v1\/(adaptive-|continuous-studies|optimization-studies)/.test(path)) {
        return route.fulfill({ status: 404, json: { error: "not_in_fixture" } });
      }
    }
    const replay = mode === "replay" && method === "POST" && !url.search && active
      && ["/v1/replay-preflight", "/v1/replay-runs"].includes(path)
      && request.postDataJSON().algorithmId === active.id && !posts.includes(active.id);
    if (replay && path === "/v1/replay-runs") posts.push(active.id);
    const create = (mode === "manual" || geometry) && path === "/v1/optimization-studies" && method === "POST" && active
      && request.postDataJSON().algorithmVersion === (geometry ? "2" : "1")
      && request.postDataJSON().algorithmId === active.id && request.postDataJSON().direction === active.direction
      && !posts.includes(active.id);
    if (create) posts.push(active.id);
    const body = method === "PUT" && (mode === "configure" || configureGeometry) ? request.postDataJSON() : null;
    const update = method === "PUT" && active && mode !== "profiles" && ((path === `/v1/optimization-drafts/${active.id}`
      && (mode === "manual" || (geometry && url.search === "?algorithmVersion=2") || (configureGeometry && ["", "?algorithmVersion=2"].includes(url.search)
        && body?.value?.shared?.scope?.direction === active.direction) || (mode === "configure" && body?.value?.shared?.scope?.direction === active.direction
        && [String(active.initialThreshold), String(active.threshold)].includes(body.value.continuous?.minSetupsPerDay))))
      || (mode === "manual" && path === "/v1/optimization-studies/actual/continuous" && url.searchParams.get("algorithmId") === active.id));
    const continuous = (mode === "configure" || configureGeometry) && active && !url.search && (
      (method === "PUT" && path === `/v1/continuous-studies/${active.id}` && !active.saved
        && body.study.algorithmVersion === (configureGeometry ? "2" : continuousVersion)
        && body?.study?.algorithmId === active.id && body.study.direction === active.direction
        && body.adaptiveEnabled === false && body.minSetupsPerDay?.length === 1 && body.minSetupsPerDay[0] === active.threshold)
      || (mode === "configure" && method === "POST" && path === `/v1/continuous-studies/${active.id}/start` && active.saved && !posts.includes(active.id)));
    if (continuous && method === "PUT") active.saved = true;
    if (continuous && method === "POST") posts.push(active.id);
    const control = mode === "profiles" && method === "POST" && !url.search && active?.command
      && path === `/v1/continuous-studies/${active.id}/${active.command}`;
    if (control) active.command = null; // One request per armed UI action.
    const read = method === "GET" && (["/v1/algorithms", "/v1/instruments", "/v1/settings/ui", "/v1/continuous-studies",
      "/v1/adaptive-profiles", "/v1/optimization-studies/actual/continuous"].includes(path)
      || (mode === "profiles" && active?.profileId && path === `/v1/adaptive-profiles/${active.profileId}`)
      || /^\/v1\/optimization-studies(?:\/\d+(?:\/actual|\/presentation\.png)?)?$/.test(path)
      || /^\/v1\/adaptive-live\/[^/]+\/permission$/.test(path)
      || sides.some(({ id }) => path === `/v1/optimization-drafts/${id}`));
    const replayRead = mode === "replay" && method === "GET" && /^\/v1\/(replay-runs|replay-batches)(\/\d+)?$/.test(path);
    const settings = method === "PUT" && active && !url.search && (
      (mode === "replay" && (active.geometry ? path === "/v1/settings/ui" && request.postDataJSON().value.replay.algorithmId === active.id : path === `/v1/algorithms/${active.id}`))
      || (mode === "manual" && path === `/v1/adaptive-live/${active.id}/permission`));
    if (replay || replayRead || create || update || continuous || control || read || settings) {
      const response = await route.fetch({ url: api + path + url.search, headers: { ...request.headers(), "x-api-key": "fixture" }, maxRedirects: 0 });
      if (!response.ok()) errors.push(`${method} ${path}: ${response.status()}`);
      if (replay && !response.ok()) console.error(path, (await response.text()).slice(0, 180));
      return route.fulfill({ response });
    }
    if (method !== "GET" || url.href.includes("triangles")) errors.push(`${method} ${path}${url.search}`);
    return route.fulfill({ status: 404, json: { error: "not_in_fixture" } });
  });

  const catalog = page.waitForResponse(`${origin}/v1/algorithms?scope=manual`);
  await page.goto(origin + "/algorithms");
  const { algorithms } = await (await catalog).json();
  assert.ok(!algorithms.some(({ id }) => id === "triangles"));
  if (mode === "replay") {
    for (const side of sides) {
      if (side.geometry) continue;
      active = side;
      await saveFixed(page, origin, algorithms.find(({ id }) => id === side.id), side);
    }
    await page.goto(origin + "/runs");
  }
  for (const side of sides) {
    active = side;
    if (mode === "replay") await runReplay(page, origin, side, algorithms.find(item => item.id === side.id).geometryDraft);
    else await runSide(page, origin, algorithms.find(({ id }) => id === side.id), side, posts, sides.find((item) => item !== side));
  }
  assert.deepEqual(posts, mode === "profiles" || configureGeometry ? [] : sides.map(({ id }) => id));
  assert.deepEqual(errors, []);
} finally {
  await page?.unrouteAll({ behavior: "wait" });
  await browser?.close();
  await web.close();
}

async function saveFixed(page, origin, algorithm, side) {
  const { id, params, fields } = algorithm;
  const name = algorithm.externalName ?? algorithm.name;
  const tab = page.getByRole("tab", { name: "Live-сканирование с постоянными параметрами", exact: true });
  const enabled = page.getByRole("checkbox", { name: "Включён для live-сканирования" });
  const save = page.getByRole("button", { name: "Сохранить алгоритм", exact: true });
  const open = async () => {
    await page.getByRole("tab", { name, exact: true }).click();
    await tab.click();
    await expect(enabled).not.toBeChecked();
  };
  await open();
  const { algorithmParameterDisplayLabel } = await web.ssrLoadModule("/src/lib/algorithm-parameters.ts");
  const input = key => page.getByRole("spinbutton", { name: algorithmParameterDisplayLabel(fields.find(f => f.key === key)), exact: true });
  const changed = { ...params, maxPoleCorrectionPct: id === "triangles_bullish" ? 41 : 42 };
  const submit = async (values, live) => {
    const [response] = await Promise.all([
      page.waitForResponse(r => r.url() === `${origin}/v1/algorithms/${id}` && r.request().method() === "PUT"), save.click(),
    ]);
    assert.equal(response.status(), 200);
    const card = await response.json();
    assert.deepEqual([card.id, card.params, card.enabled], [id, values, live]);
  };
  await input("maxPoleCorrectionPct").fill(String(changed.maxPoleCorrectionPct));
  await submit(changed, false);
  await page.reload();
  await open();
  await expect(input("maxPoleCorrectionPct")).toHaveValue(String(changed.maxPoleCorrectionPct));
  const preview = await page.evaluate(async body => (await fetch("/v1/replay-preflight", {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
  })).json(), { algorithmId: id, fromUnix: side.fromUnix, toUnix: side.toUnix,
    instruments: [{ exchange: "bybit", category: "linear", symbol: side.symbol }] });
  assert.deepEqual(preview.request.params, changed);
  await enabled.click();
  await submit(changed, true);
  await enabled.click();
  await input("maxPoleCorrectionPct").fill(String(params.maxPoleCorrectionPct));
  await submit(params, false);
}

async function runReplay(page, origin, { id, direction, symbol, fromUnix, toUnix, geometry }, draft) {
  const button = name => page.getByRole("button", { name, exact: true });
  await page.getByLabel("Алгоритм", { exact: true }).selectOption(id);
  await button("Убрать все").click();
  await page.getByRole("checkbox", { name: new RegExp(`^${symbol} `) }).click();
  for (const [label, unix] of [["Начало", fromUnix], ["Конец", toUnix]]) {
    const input = page.getByLabel(label, { exact: true });
    const date = new Date(unix * 1000).toISOString().slice(0, 16);
    // Date changes reset the time to local midnight in the replay form.
    await input.fill(date.slice(0, 10) + "T00:00");
    await input.fill(date);
  }
  if (geometry) {
    const version = page.getByLabel("Версия треугольников");
    await version.selectOption("2");
    const expand = page.getByText("Параметры геометрии v2 для этого запуска");
    await expand.click();
    const { algorithmParameterDisplayLabel } = await web.ssrLoadModule("/src/lib/algorithm-parameters.ts");
    for (const field of draft.fields) {
      const value = geometry[field.key];
      if (JSON.stringify(value) === JSON.stringify(draft.params[field.key])) continue;
      const label = algorithmParameterDisplayLabel(field);
      const input = page.getByLabel(label, { exact: true });
      if (field.type === "timeframe_list") {
        for (const tf of value) if (!draft.params[field.key].includes(tf)) await button(`${label}: добавить ${tf}`).click();
        for (const tf of draft.params[field.key]) if (!value.includes(tf)) await button(`${label}: удалить ${tf}`).click();
      } else if (["boolean", "enum"].includes(field.type)) await input.selectOption(String(value));
      else await input.fill(String(value));
    }
    await button("Сохранить форму").click();
    await expect(page.getByText("Форма сохранена в базе сигналов.")).toBeVisible();
    await page.reload();
    await expect(version).toHaveValue("2");
    await expand.click();
    const quality = draft.fields.find(field => field.key === "minQuality");
    await expect(page.getByLabel(algorithmParameterDisplayLabel(quality), { exact: true })).toHaveValue(String(geometry.minQuality));
  }
  const post = async (path, label) => {
    const response = page.waitForResponse(r => r.url() === origin + path && r.request().method() === "POST");
    await button(label).click();
    const result = await response;
    assert.ok(result.ok(), `${id}: ${path} HTTP ${result.status()}`);
    return result;
  };
  const check = await post("/v1/replay-preflight", "Проверить данные");
  const request = check.request().postDataJSON();
  assert.deepEqual(request.instruments.map(item => item.symbol), [symbol]);
  assert.deepEqual([request.fromUnix, request.toUnix], [fromUnix, toUnix]);
  const preview = await check.json();
  if (geometry) assert.deepEqual([request.algorithmVersion, request.params, preview.request.params], ["2", geometry, geometry]);
  assert.equal(preview.canRun, true);
  const created = await post("/v1/replay-runs", "Запустить проверенный расчёт");
  assert.deepEqual(created.request().postDataJSON(), preview.request);
  const row = page.getByRole("row").filter({ hasText: id });
  await expect(row).toContainText("done", { timeout: 30000 });
  const trigger = row.getByRole("button", { name: /^Результаты запуска / });
  const runId = Number((await trigger.innerText()).slice(1));
  await page.reload();
  const loaded = page.waitForResponse(r => new RegExp(`^/v1/replay-(runs|batches)/${runId}$`).test(new URL(r.url()).pathname));
  await trigger.click();
  const { run, setups, total } = await (await loaded).json();
  if (geometry) assert.deepEqual([run.algorithmVersion, run.params], ["2", geometry]);
  assert.deepEqual([run.id, run.algorithmId, run.fromUnix, run.toUnix], [runId, id, fromUnix, toUnix]);
  assert.ok(total > 0 && setups.length > 0 && setups.every(item => item.algorithmId === id && item.symbol === symbol));
  await expect(page.getByRole("dialog").getByLabel(`Исходный сетап ${direction.toUpperCase()}`)).toHaveCount(setups.length);
  await page.keyboard.press("Escape");
  console.log(`${id}: reopened replay #${runId}, ${total} setups`);
}

async function runSide(page, origin, algorithm, side, posts, other) {
  const { id, direction, symbol, instrumentId, frames, initialThreshold, threshold } = side;
  assert.ok(algorithm, id);
  assert.deepEqual(algorithm.studyDirections, [direction]);
  assert.deepEqual(algorithm.liveSupport, { fixed: true, adaptive: true });
  assert.equal(algorithm.enabled, false);
  assert.equal(algorithm.continuousSupported, true);
  assert.equal(algorithm.actualRefreshSupported, true);
  assert.equal(algorithm.manualOnly, false);
  assert.equal(algorithm.manualSupported, true);
  assert.equal(algorithm.draftSupported, true);
  const name = algorithm.externalName ?? algorithm.name;
  const dialog = page.getByRole("dialog");
  const input = (label) => dialog.getByLabel(label, { exact: true });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const flexible = page.getByRole("tab", { name: "Live-сканирование с гибкими параметрами", exact: true });
  const constant = page.getByRole("tab", { name: "Live-сканирование с постоянными параметрами", exact: true });
  const select = async () => {
    await page.getByRole("tab", { name, exact: true }).click();
    await expect(flexible).toHaveAttribute("aria-selected", "true");
    await expect(constant).toBeVisible();
    await expect(page.getByRole("status").filter({ hasText: "Адаптивный live не разрешён." })).toBeVisible();
    await expect(button("Настроить непрерывное исследование")).toBeEnabled();
  };
  if (mode !== "manual" && !geometry) {
    await select();
    if (configureGeometry) {
      const version = input("Версия треугольников");
      const frequency = input("Минимум сетапов в день — список профилей");
      const quality = input(`Baseline: ${algorithm.geometryDraft.fields.find(field => field.key === "minQuality").label}`);
      const save = button("Сохранить параметры");
      const open = button("Настроить непрерывное исследование");
      const value = direction === "long" ? "67" : "73";
      const writeDraft = async (suffix, n) => {
        await frequency.fill(String(n));
        const [response] = await Promise.all([
          page.waitForResponse(r => r.url() === `${origin}/v1/optimization-drafts/${id}${suffix}` && r.request().method() === "PUT"
            && r.request().postDataJSON().value.continuous.minSetupsPerDay === String(n)), frequency.blur(),
        ]);
        assert.equal(response.status(), 200);
      };
      await open.click();
      await expect(save).toBeEnabled();
      await expect(version).toHaveValue("1");
      await expect(frequency).toHaveValue(String(initialThreshold));
      await writeDraft("", 3);
      await version.selectOption("2");
      await expect(save).toBeEnabled();
      await expect(input("Направление сделки")).toHaveValue(direction);
      await quality.fill(value);
      await writeDraft("?algorithmVersion=2", threshold);
      const [response] = await Promise.all([
        page.waitForResponse(r => r.url() === `${origin}/v1/continuous-studies/${id}` && r.request().method() === "PUT"), save.click(),
      ]);
      const state = await response.json();
      assert.equal(response.status(), 200, state.error);
      assert.equal(state.status, "stopped");
      assert.equal(state.config.study.algorithmVersion, "2");
      assert.equal(state.config.study.algorithmParams.minQuality, Number(value));
      await expect(dialog).toHaveCount(0);
      await page.reload();
      await select();
      await open.click();
      await expect(save).toBeEnabled();
      await expect(version).toHaveValue("2");
      await expect(frequency).toHaveValue(String(threshold));
      await expect(quality).toHaveValue(value);
      await version.selectOption("1");
      await expect(save).toBeEnabled();
      await expect(frequency).toHaveValue("3");
      await expect(quality).toHaveCount(0);
      await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
      await expect(dialog).toHaveCount(0);
      return;
    }
    if (mode === "configure") {
      await button("Настроить непрерывное исследование").click();
      await expect(button("Сохранить параметры")).toBeEnabled();
      await expect(input("Версия треугольников")).toHaveValue(continuousVersion);
      await expect(input("Направление сделки")).toBeDisabled();
      await expect(input("Направление сделки")).toHaveValue(direction);
      const frequency = input("Минимум сетапов в день — список профилей");
      await expect(frequency).toHaveValue(String(initialThreshold));
      await frequency.fill(String(threshold));
      const endpoint = `${origin}/v1/continuous-studies/${id}`;
      for (const [method, url, label, status] of [
        ["PUT", endpoint, "Сохранить параметры", "stopped"],
        ["POST", `${endpoint}/start`, "Запустить непрерывное исследование", "running"],
      ]) {
        const [response] = await Promise.all([
          page.waitForResponse((r) => r.url() === url && r.request().method() === method), button(label).click(),
        ]);
        const state = await response.json();
        assert.ok(response.ok(), `${method} ${url}: ${response.status()} ${state.error}`);
        assert.equal(state.algorithmId, id);
        assert.equal(state.status, status);
        assert.equal(state.config.study.algorithmId, id);
        assert.equal(state.config.study.algorithmVersion, continuousVersion);
        if (continuousVersion === "2") assert.equal(state.config.study.algorithmParams.minQuality, direction === "long" ? 1 : 2);
        assert.equal(state.config.study.direction, direction);
        assert.deepEqual(state.config.minSetupsPerDay, [threshold]);
        assert.equal(state.config.adaptiveEnabled, false);
        await expect(dialog).toHaveCount(0);
        await expect(page.getByText(`Очередь порогов: ${threshold} ·`)).toBeVisible();
      }
      await expect(button("Остановить непрерывное исследование")).toBeEnabled();
      console.log(`${id}: ${direction} ${initialThreshold} -> ${threshold}, saved and started, live disabled`);
      return;
    }

    const [list] = await Promise.all([
      page.waitForResponse(`${origin}/v1/adaptive-profiles?algorithmId=${id}&offset=0&limit=50`),
      button("Обновить статус адаптивных профилей").click(),
    ]);
    const { profiles, total } = await list.json();
    assert.equal(total, 1);
    assert.equal(profiles.length, 1);
    const [profile] = profiles;
    const { studyId, acceptedGenerationId } = profile;
    assert.ok(Number.isSafeInteger(studyId) && studyId > 0);
    assert.equal(profile.direction, direction);
    assert.equal(profile.activeStatus, "inactive");
    assert.equal(profile.adaptiveEnabled, false);
    const row = page.getByRole("table", { name: `Адаптивные профили · ${name}`, exact: true })
      .getByRole("row").filter({ hasText: `Исследование #${studyId} принято` });
    await expect(row.getByRole("cell").first()).toHaveText(String(threshold));
    await expect(row.getByRole("button", { name: /^(Запустить|Остановить) адаптивный профиль/ })).toBeVisible();
    await row.getByRole("button", { name: /Нет действующего поколения/ }).click();
    await expect(page.getByRole("tooltip")).toContainText("Адаптивные сигналы этого профиля не формируются.");
    await page.keyboard.press("Escape");

    // The card exposes the accepted study through history, not a separate profile dialog.
    side.profileId = profile.id;
    const detail = await page.evaluate(async (path) => (await fetch(path)).json(), `/v1/adaptive-profiles/${profile.id}`);
    const endpoint = `${origin}/v1/optimization-studies/${studyId}`;
    const [studyResponse, actualResponse] = await Promise.all([
      page.waitForResponse(endpoint), page.waitForResponse((r) => r.url().startsWith(`${endpoint}/actual?`)),
      button(`Результат исследования ${studyId}`).click(),
    ]);
    const study = await studyResponse.json();
    assert.equal(study.id, studyId);
    assert.equal(study.origin, "continuous");
    assert.equal(study.status, "completed");
    assert.equal(study.continuousSlotId, profile.id);
    assert.equal(study.continuousGenerationId, acceptedGenerationId);
    for (const value of [profile, detail]) {
      assert.equal(value.id, profile.id);
      assert.equal(value.algorithmId, id);
      assert.equal(value.acceptedGenerationId, acceptedGenerationId);
      assert.equal(value.minSetupsPerDay, threshold);
      assert.equal(value.activeGenerationId, null);
      assert.equal(value.liveWatermark, null);
    }
    assert.equal(detail.result.recommendation.direction, direction);
    for (const spec of [detail.spec, study.spec]) {
      assert.equal(spec.algorithmId, id);
      assert.equal(spec.algorithmVersion, continuousVersion);
      if (continuousVersion === "2") assert.equal(spec.algorithmParams.minQuality, direction === "long" ? 1 : 2);
      assert.equal(spec.direction, direction);
      assert.equal(spec.minSetupsPerDay, threshold);
    }
    assert.equal((await actualResponse.json()).studyId, studyId);
    await expect(dialog.getByRole("heading", { name: `Исследование #${studyId} · ${name}`, exact: true })).toBeVisible();
    await expect(dialog.getByRole("region", { name: "Статус исследования" })).toContainText(`${id} · версия ${continuousVersion} · ${direction.toUpperCase()}`);
    if (continuousVersion === "2") {
      assert.deepEqual(study.result.best.params, study.spec.algorithmParams);
      await expect(dialog.getByRole("heading", { name: /^Лучший score:/ })).toBeVisible();
    }
    await expect(dialog.getByRole("region", { name: "Фиксированные требования исследования" })
      .getByText("Минимум сетапов в день", { exact: true }).locator("..").locator("dd")).toHaveText(String(threshold));
    await button("Закрыть").click();
    await expect(dialog).toHaveCount(0);
    const get = (path) => page.evaluate(async (url) => (await fetch(url)).json(), path);
    const snapshot = async () => {
      const { processes, maintenance } = await get("/v1/continuous-studies");
      assert.deepEqual([maintenance.admissionPaused, maintenance.state, maintenance.activeChains], [true, "drained", 0]);
      const current = processes.find((p) => p.algorithmId === id);
      const peer = processes.find((p) => p.algorithmId === other.id);
      assert.ok(current && peer);
      return { current, peer };
    };
    const retained = async (algorithmId) => {
      const { profiles } = await get(`/v1/adaptive-profiles?algorithmId=${algorithmId}&offset=0&limit=50`);
      const { studies } = await get(`/v1/optimization-studies?limit=20&offset=0&algorithmId=${algorithmId}`);
      assert.equal(profiles.length, 1);
      const accepted = studies.find((s) => s.id === profiles[0].studyId);
      assert.equal(accepted?.status, "completed");
      assert.equal(accepted.continuousSlotId, profiles[0].id);
      assert.equal(accepted.continuousGenerationId, profiles[0].acceptedGenerationId);
      return { profiles, history: studies.map((s) => [s.id, s.status, s.continuousSlotId, s.continuousGenerationId, s.spec]) };
    };
    const { current, peer } = await snapshot();
    assert.deepEqual([current.status, current.desiredRunning, current.activeStudyId, current.pauseRequested], ["running", true, null, false]);
    const before = await Promise.all([retained(id), retained(other.id)]);
    assert.deepEqual(before[0].profiles, [profile]);
    const pause = button("Приостановить непрерывное исследование");
    const play = button("Возобновить непрерывное исследование");
    const stop = button("Остановить непрерывное исследование");
    for (const action of ["pause", "start", "pause", "stop"]) {
      const paused = action === "pause", stopping = action === "stop";
      if (action !== "start") {
        await (paused ? pause : stop).click();
        await expect(dialog).toContainText(`Алгоритм: ${name}.`);
      }
      const trigger = action === "start" ? play : dialog.getByRole("button", {
        name: paused ? "Приостановить исследование" : "Остановить исследование", exact: true,
      });
      side.command = action;
      const [response] = await Promise.all([
        page.waitForResponse((r) => r.request().method() === "POST" && r.url() === `${origin}/v1/continuous-studies/${id}/${action}`),
        trigger.click(),
      ]);
      assert.equal(response.status(), 202);
      const state = await response.json();
      assert.ok(stopping ? ["stopping", "stopped"].includes(state.status) : state.status === "running", state.status);
      assert.deepEqual([state.algorithmId, state.desiredRunning, state.activeStudyId, state.pauseRequested, state.pauseState],
        [id, !stopping, null, paused, paused ? "paused" : null]);
      assert.equal(state.configRevision, current.configRevision + Number(stopping));
      assert.deepEqual(state.config, current.config);
      await expect(dialog).toHaveCount(0);
      if (stopping) {
        const start = button("Запустить непрерывное исследование");
        await expect.poll(async () => {
          await button("Обновить статус непрерывного процесса").click();
          return await start.isVisible() && await start.isEnabled();
        }, { timeout: 15000 }).toBe(true);
      }
      await expect(page.getByRole("status").filter({ hasText: paused ? "На паузе" : stopping ? "Остановлено" : "Непрерывное исследование включено" })).toBeVisible();
      await expect(pause).toBeEnabled({ enabled: action === "start" });
      await expect(page.getByText("Идёт обслуживание. Новые исследования не начнутся до его завершения.", { exact: true })).toBeVisible({ visible: !stopping });
      if (paused) await expect(play).toBeEnabled();
      else await expect(play).toHaveCount(0);
      if (!stopping) await expect(stop).toBeEnabled();
      const after = await snapshot();
      assert.deepEqual(after.current, stopping ? { ...state, status: "stopped", phase: null } : state);
      assert.deepEqual(after.peer, peer);
    }
    assert.deepEqual(await Promise.all([retained(id), retained(other.id)]), before);
    assert.deepEqual(await get(`/v1/adaptive-profiles/${profile.id}`), detail);
    await expect(row).toBeVisible();
    await expect(button(`Результат исследования ${studyId}`)).toBeVisible();
    console.log(`${id}: ${direction} ${threshold}, profile #${profile.id}, generation #${acceptedGenerationId}, study #${studyId}, pause/play/pause/stopped, peer and history preserved, live disabled`);
    return;
  }
  const instrument = dialog.getByRole("checkbox", { name: new RegExp(`^${symbol} `) });
  await select();
  const permission = page.getByRole("switch", { name: "Разрешить адаптивное live-сканирование" });
  await expect(permission).not.toBeChecked();
  if (geometry) algorithm = { ...algorithm, ...algorithm.geometryDraft };
  else for (const enabled of [true, false]) {
    await permission.click();
    const [response] = await Promise.all([
      page.waitForResponse(r => r.url() === `${origin}/v1/adaptive-live/${id}/permission` && r.request().method() === "PUT"),
      button("Сохранить разрешение адаптивного live").click(),
    ]);
    assert.deepEqual(await response.json(), { algorithmId: id, enabled });
    await expect(permission).toBeEnabled();
    await expect(permission).toBeChecked({ checked: enabled });
  }
  const open = async () => {
    await select();
    const instruments = page.waitForResponse(`${origin}/v1/instruments`);
    await button(geometry ? "Настроить геометрию v2 · ручное исследование" : `Запустить новое исследование ${name}`).click();
    const list = (await (await instruments).json()).instruments;
    assert.ok(list.some((item) => item.id === instrumentId && item.symbol === symbol && item.exchange === "bybit" && item.category === "linear"));
    await expect(button("Начать исследование")).toBeEnabled();
    await expect(input("Направление сделки")).toBeDisabled();
    await expect(input("Направление сделки")).toHaveValue(direction);
  };
  await open();
  await button("Убрать все").click();
  await instrument.check();
  const { groupTriangleParameters } = await web.ssrLoadModule('/src/lib/triangle-parameter-groups.ts');
  const { ungrouped, groups } = groupTriangleParameters(algorithm.fields, direction === 'long' ? 'bullish' : 'bearish');
  const fields = [...ungrouped, ...groups.flatMap(group => group.fields)];
  assert.equal(fields.length, algorithm.fields.length);
  for (const { label } of fields) {
    await expect(input(`Baseline: ${label}`)).toHaveCount(1);
    await expect(input(`Подбирать: ${label}`)).toHaveCount(1);
  }
  const values = { atrPeriod: 2, leftBars: 1, rightBars: 1, minHeightAtr: 1, minWaveAtr: 0.2, breakoutAtr: 0, minCompressionPct: 20 };
  for (const { key, label } of algorithm.fields) {
    if (Object.hasOwn(values, key)) await input(`Baseline: ${label}`).fill(String(values[key]));
  }
  const frameLabel = `Baseline: ${algorithm.fields.find(({ key }) => key === "timeframes").label}`;
  for (const tf of ["1m", "2m"]) if (!algorithm.params.timeframes.includes(tf)) await button(`${frameLabel}: добавить ${tf}`).click();
  for (const tf of algorithm.params.timeframes) if (!frames.includes(tf)) await button(`${frameLabel}: удалить ${tf}`).click();
  const up = button(`${frameLabel}: ${frames[0]} выше`);
  if (await up.isEnabled()) await up.click();
  await input("Начало периода сигналов").fill("1970-01-01T00:12");
  await input("Конец периода сигналов").fill("1970-01-01T00:13");
  await input("Горизонт сделки, мин (фиксирован)").fill("2");
  await input("Минимум сетапов в день").fill("0");
  await input("Уровни TP, %").fill("5, 10");
  await input("Уровни SL, %").fill("5, 10");
  for (const label of ["Кластеризация", "Разрыв кластера, мин", "Гейт цены, %"]) await input(`Подбирать: ${label}`).uncheck();
  await input("Значения: Time-shift, мин").fill("0, 1");
  await input("Бюджет trials").fill("2");
  const saved = page.waitForResponse((response) => response.url().endsWith(`/v1/optimization-drafts/${id}${geometry ? "?algorithmVersion=2" : ""}`)
    && response.request().method() === "PUT" && response.request().postDataJSON().value.shared.scope.maxTrials === "2");
  await input("Бюджет trials").blur();
  const draft = await saved;
  assert.equal(draft.status(), 200, (await draft.json()).error);
  assert.equal(draft.request().postDataJSON().value.shared.scope.direction, direction);
  await page.reload();
  await open();
  await expect(instrument).toBeChecked();
  await expect(input("Бюджет trials")).toHaveValue("2");
  await expect(input(frameLabel).getByText(`1. ${frames[0]}`, { exact: true })).toBeVisible();
  assert.ok(!posts.includes(id));
  const created = page.waitForResponse((response) => response.url().endsWith("/v1/optimization-studies") && response.request().method() === "POST");
  await button("Начать исследование").click();
  const response = await created;
  const queued = await response.json();
  assert.equal(response.status(), 202, queued.error);
  assert.equal(queued.spec.algorithmId, id);
  assert.equal(queued.spec.direction, direction);
  assert.equal(queued.spec.maxTrials, 2);
  assert.deepEqual([queued.spec.fromUnix, queued.spec.toUnix], [720, 780]);
  assert.deepEqual(queued.spec.instruments, [{ exchange: "bybit", category: "linear", symbol }]);
  assert.deepEqual(queued.spec.algorithmParams, { ...algorithm.params, ...values, timeframes: frames });
  assert.deepEqual(queued.spec.analyticsSearch.timeShiftMinutes, [0, 1]);
  const score = dialog.getByRole("heading", { name: /^Лучший score:/ });
  if (geometry) {
    await expect(dialog).toHaveCount(0);
    const path = `/v1/optimization-studies/${queued.id}`;
    await expect.poll(() => page.evaluate(async url => (await (await fetch(url)).json()).status, path), { timeout: 20000 }).toBe("completed");
    await page.reload();
    await select();
    const [detail] = await Promise.all([page.waitForResponse(origin + path), button(`Результат исследования ${queued.id}`).click()]);
    const study = await detail.json();
    assert.equal(study.id, queued.id);
    assert.deepEqual(study.spec, queued.spec);
    assert.equal(study.spec.algorithmVersion, "2");
    assert.equal(study.result.progress.evaluatedCandidates, 2);
    await expect(dialog.getByRole("region", { name: "Статус исследования" })).toContainText(`${id} · версия 2 · ${direction.toUpperCase()}`);
    await expect(dialog.getByText("Завершено", { exact: true })).toBeVisible();
    await expect(score).toBeVisible();
    await button("Закрыть").click();
    await expect(permission).not.toBeChecked();
    return;
  }
  await expect(score).toBeVisible({ timeout: 20000 });
  const winner = await score.innerText();
  await button("Закрыть").click();
  const detailPath = `/v1/optimization-studies/${queued.id}`;
  const actual = page.waitForResponse((r) => r.url().startsWith(`${origin}${detailPath}/actual?`) && r.request().method() === "GET");
  await button(`Результат исследования ${queued.id}`).click();
  const report = await (await actual).json();
  assert.equal(report.studyId, queued.id);
  assert.equal(report.originalReport.researchPeriodEndUnix, 780);
  await expect(dialog.getByText(/Дневная группировка: UTC/)).toBeVisible();
  await expect(dialog.getByText("Завершено", { exact: true })).toBeVisible();
  await expect(score).toHaveText(winner);
  await expect(dialog.getByRole("region", { name: "Полные параметры результата" })).toContainText(JSON.stringify(frames));
  // Closing the detail reactivates history. Wait for publication before that read.
  await expect.poll(() => page.evaluate(async (path) => {
    const { status, spec, result, currentPresentation } = await (await fetch(path)).json();
    return [status, spec.algorithmId, spec.direction, result?.progress.evaluatedCandidates, currentPresentation.snapshot?.source];
  }, detailPath), { timeout: 10000 }).toEqual(["completed", id, direction, 2, "initial"]);
  await button("Закрыть").click();
  const pngPath = `${detailPath}/presentation.png?revision=1`;
  const [png] = await Promise.all([
    page.waitForResponse(`${origin}${pngPath}`),
    button(`График PNG исследования ${queued.id}`).click(),
  ]);
  assert.equal(png.status(), 200);
  assert.equal(png.headers()["content-type"], "image/png");
  await expect(dialog.getByText("Исходные данные исследования", { exact: true })).toBeVisible();
  const image = dialog.getByRole("img", { name: `Сохранённый график матожидания исследования ${queued.id}, ревизия 1`, exact: true });
  assert.deepEqual(await image.evaluate(async (img) => {
    await img.decode();
    return [img.naturalWidth, img.naturalHeight];
  }), [900, 320]);
  await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  assert.equal(algorithm.actualRefreshSupported, true);
  const control = page.getByRole("switch", { name: "Включить непрерывный пересчёт факт матожидания", exact: true });
  await expect(control).toBeEnabled();
  const initial = await control.isChecked();
  const endpoint = `${origin}/v1/optimization-studies/actual/continuous?algorithmId=${id}`;
  for (const enabled of [!initial, initial]) {
    const [updated] = await Promise.all([
      page.waitForResponse((r) => r.url() === endpoint && r.request().method() === "PUT"), control.click(),
    ]);
    assert.equal(updated.status(), 200);
    const state = await updated.json();
    assert.equal(state.algorithmId, id);
    assert.equal(state.enabled, enabled);
    await expect(control).toBeChecked({ checked: enabled });
    await expect(control).toBeEnabled();
  }
  console.log(`${id}: ${direction} ${symbol}, ${algorithm.fields.length} fields, restored draft, study #${queued.id}, 2 trials, ${winner}, history, actual, automatic settings and initial PNG 900x320 OK`);
}
