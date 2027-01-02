import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { TelegramRelayEnvelope } from "../lib/telegram-relay-api";
import { TelegramRelaySettingsSection } from "./telegram-relay-settings";
import { RouteActiveContext } from "./route-active";

const path = "/v1/telegram-relay";
const requestId = "d380c45e-89aa-49c8-b6d4-7e4d1c0ead15";
const uuid = vi.fn((): ReturnType<Crypto["randomUUID"]> => requestId);
const configured: TelegramRelayEnvelope = {
  settings: { enabled: true, endpointUrl: "https://relay.example/", revision: 2 },
  status: { endpointUrl: "https://relay.example/", settingsRevision: 2, secretConfigured: true, state: "connected", telegramChannel: "unknown", checkedAt: "2026-11-14T12:00:00Z", reason: null },
};
let server: TelegramRelayEnvelope;
let readStatus: number;
const channelsPath = "/v1/telegram/channels";
const channels = ["Основной", "Второй"].map((name, index) => ({
  id: `c${index}`, name, telegramTitle: `Лента ${index}`, maskedChatId: `-100*****789${index}`, status: "unknown", algorithmIds: [],
}));
let endpointBusy: boolean;
const calls: { path: string; method: string; body: unknown; signal: AbortSignal | null | undefined }[] = [];
const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status });
const requestPath = (url: RequestInfo | URL) => typeof url === "string" ? url : url instanceof URL ? url.href : url.url;
function record(url: RequestInfo | URL, init?: RequestInit) {
  const call = { path: requestPath(url), method: init?.method ?? "GET", body: typeof init?.body === "string" ? JSON.parse(init.body) as unknown : null, signal: init?.signal };
  calls.push(call); return call;
}
function fetchRelay(url: RequestInfo | URL, init?: RequestInit): Promise<Response> {
  const call = record(url, init);
  if (call.path === channelsPath && call.method === "GET") return Promise.resolve(json({ channels, routes: [] }));
  if (call.path === `${channelsPath}/c1/test` && call.method === "POST") return Promise.resolve(new Response(null, { status: 204 }));
  if (call.method === "GET") return Promise.resolve(json(server, readStatus));
  const input = call.body as { enabled?: boolean; endpointUrl?: string; expectedRevision: number; requestId?: string };
  if (input.expectedRevision !== server.settings.revision) return Promise.resolve(json({}, 409));
  if (call.method === "PUT") {
    if (endpointBusy) return Promise.resolve(json({ error: "telegram_relay_endpoint_busy", message: "PRIVATE_RAW_DIAGNOSTIC" }, 409));
    const revision = server.settings.revision + 1;
    server = { settings: { enabled: input.enabled!, endpointUrl: input.endpointUrl!, revision },
      status: { ...server.status, endpointUrl: input.endpointUrl!, settingsRevision: revision, state: input.enabled ? "unknown" : "disabled", checkedAt: null, telegramChannel: "unknown", reason: null } };
    return Promise.resolve(json(server));
  }
  if (call.path.endsWith("/probe")) {
    server = { ...server, status: { ...server.status, state: "connected", checkedAt: "2026-11-14T12:01:00Z" } };
    return Promise.resolve(json(server));
  }
  return Promise.resolve(json({}, 404));
}
function delayNext() {
  let finish: ((response: Response) => void) | undefined;
  vi.mocked(globalThis.fetch).mockImplementationOnce((url, init) => { record(url, init); return new Promise<Response>((resolve) => { finish = resolve; }); });
  return async (value: unknown) => { await act(async () => { finish?.(json(value)); await Promise.resolve(); }); };
}
const tick = async (ms = 0) => { await act(async () => { await vi.advanceTimersByTimeAsync(ms); }); };
const mutations = () => calls.filter((call) => call.method !== "GET");
const gets = () => calls.filter((call) => call.method === "GET" && call.path === path);
const endpoint = () => screen.getByRole("textbox", { name: "HTTPS-адрес Telegram relay" });
const save = () => screen.getByRole("button", { name: "Сохранить Telegram relay" });
const probe = () => screen.getByRole("button", { name: "Проверить Telegram relay" });
const test = () => within(screen.getByRole("article", { name: "Второй" })).getByRole("button", { name: "Отправить тест" });
const refresh = () => screen.getByRole("button", { name: "Обновить статус Telegram" });
beforeEach(() => {
  vi.useFakeTimers(); calls.length = 0; server = structuredClone(configured); readStatus = 200; endpointBusy = false;
  vi.spyOn(document, "visibilityState", "get").mockReturnValue("visible");
  uuid.mockClear(); vi.spyOn(crypto, "randomUUID").mockImplementation(uuid);
  vi.stubGlobal("fetch", vi.fn<typeof globalThis.fetch>(fetchRelay));
});
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });

it("shows the same registered topic in the registry and algorithm picker", async () => {
  const { AlgorithmTelegram, useTelegramRegistry } = await import("./telegram-channels");
  function Picker() {
    return <AlgorithmTelegram state={useTelegramRegistry(true)} algorithmId="triangle" />;
  }
  vi.mocked(globalThis.fetch).mockImplementation((url, init) => requestPath(url) === channelsPath
    ? Promise.resolve(json({ channels: [{ ...channels[1], topicId: 42 }], routes: [] })) : fetchRelay(url, init));
  render(<><TelegramRelaySettingsSection active /><Picker /></>); await tick();
  expect(screen.getAllByText(/Топик 42/)).toHaveLength(1);
  fireEvent.click(screen.getByRole("button", { name: "Настроить Telegram" }));
  expect(screen.getByRole("checkbox", { name: /Топик 42/ })).toBeEnabled();
});

it("registers a group topic separately and clears the address after submit", async () => {
  render(<TelegramRelaySettingsSection active />); await tick();
  expect(screen.queryByLabelText("Topic ID")).toBeNull();
  fireEvent.click(screen.getByLabelText("Топик группы"));
  fireEvent.change(screen.getByLabelText("Имя топика"), { target: { value: "Triangles" } });
  fireEvent.change(screen.getByLabelText("Chat ID"), { target: { value: "-1001234567890" } });
  const topic = screen.getByLabelText("Topic ID");
  fireEvent.change(topic, { target: { value: "1" } });
  expect(topic).toBeInvalid();
  fireEvent.change(topic, { target: { value: "42" } });
  vi.mocked(globalThis.fetch).mockImplementationOnce((url, init) => { record(url, init); return Promise.resolve(json({})); });
  fireEvent.click(screen.getByRole("button", { name: "Добавить топик" })); await tick();
  expect(mutations()).toEqual([expect.objectContaining({ path: channelsPath, method: "POST",
    body: { requestId, name: "Triangles", chatId: "-1001234567890", topicId: 42 } })]);
  expect(screen.getByLabelText("Chat ID")).toHaveValue("");
  expect(screen.queryByLabelText("Topic ID")).toBeNull();
});

it("keeps a topic binding when only its name changes", async () => {
  const topic = { ...channels[1], topicId: 42 };
  vi.mocked(globalThis.fetch).mockImplementation((url, init) => {
    if (requestPath(url) === channelsPath) return Promise.resolve(json({ channels: [topic], routes: [] }));
    if (requestPath(url) === `${channelsPath}/c1`) { record(url, init); return Promise.resolve(json({})); }
    return fetchRelay(url, init);
  });
  render(<TelegramRelaySettingsSection active />); await tick();
  expect(screen.getByText(/Топик 42/)).toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "Изменить" }));
  expect(screen.getByLabelText("Topic ID")).toBeDisabled();
  fireEvent.change(screen.getByLabelText("Имя топика"), { target: { value: "Renamed" } });
  fireEvent.click(screen.getByRole("button", { name: "Сохранить адресата" })); await tick();
  expect(mutations()).toEqual([expect.objectContaining({ path: `${channelsPath}/c1`, method: "PUT", body: { requestId, name: "Renamed" } })]);
});

it("keeps relay authentication separate from channel readiness and never probes or sends on render/read/poll", async () => {
  render(<TelegramRelaySettingsSection active />); await tick();
  expect(screen.getByText("Relay доступен · ключ подтверждён")).toBeInTheDocument();
  expect(screen.getAllByText(/Права не подтверждены/)).toHaveLength(2);
  expect(screen.queryByRole("button", { name: "Отправить тест в Telegram" })).toBeNull();
  expect(screen.getByText(/Ключ подписи на основном сервере: настроен/)).toBeInTheDocument();
  await tick(14999); expect(gets()).toHaveLength(1);
  await tick(1); expect(gets()).toHaveLength(2); expect(mutations()).toHaveLength(0);
  expect(uuid).not.toHaveBeenCalled();
});

it("saves a disabled empty setup or canonical HTTPS origin without touching age/Push/live or restarting services", async () => {
  server = { settings: { enabled: false, endpointUrl: "", revision: 0 }, status: { ...configured.status, endpointUrl: "", settingsRevision: 0, state: "disabled", checkedAt: null } };
  render(<TelegramRelaySettingsSection active />); await tick();
  expect(screen.getByText("Доставка отключена")).toBeInTheDocument(); expect(probe()).toBeDisabled(); expect(test()).toBeDisabled();
  fireEvent.click(screen.getByRole("checkbox", { name: "Включить Telegram" }));
  expect(save()).toBeDisabled();
  fireEvent.change(endpoint(), { target: { value: "http://relay.example/" } }); expect(save()).toBeDisabled();
  fireEvent.change(endpoint(), { target: { value: "https://NEW.example" } });
  expect(probe()).toBeDisabled(); expect(test()).toBeDisabled(); expect(mutations()).toHaveLength(0);
  fireEvent.click(save()); await tick();
  expect(mutations()).toEqual([expect.objectContaining({ path, method: "PUT", body: { enabled: true, endpointUrl: "https://new.example/", expectedRevision: 0 } })]);
  expect(endpoint()).toHaveValue("https://new.example/"); expect(server.settings.revision).toBe(1);
  expect(screen.getByText(/Настройки Telegram сохранены/)).toHaveTextContent("Перезапуск сервисов не требуется");
  expect(screen.queryByText("Relay доступен · ключ подтверждён")).not.toBeInTheDocument();
  fireEvent.click(probe()); await tick();
  expect(mutations()[1]).toMatchObject({ path: `${path}/probe`, method: "POST", body: { expectedRevision: 1 } });
  expect(calls.every(call => call.path.startsWith(path) || (call.path === channelsPath && call.method === "GET"))).toBe(true);
});

it("sends one explicit test only to the second channel and rereads the registry without claiming delivery", async () => {
  render(<TelegramRelaySettingsSection active />); await tick();
  fireEvent.click(test()); fireEvent.click(test()); await tick();
  expect(mutations()).toEqual([expect.objectContaining({ path: `${channelsPath}/c1/test`, method: "POST", body: { requestId } })]);
  expect(uuid).toHaveBeenCalledOnce();
  expect(calls.at(-1)).toMatchObject({ path: channelsPath, method: "GET" });
  expect(screen.getByText(/Тест для «Второй» принят сервером/)).toHaveTextContent("Проверьте канал");
  expect(screen.queryByText(/Тестовое сообщение отправлено/)).toBeNull();
  await tick(30000); expect(mutations()).toHaveLength(1); expect(uuid).toHaveBeenCalledOnce();
});
it.each(["timeout", "error"] as const)("shows unconfirmed test on %s without manufacturing a sent acknowledgment or retry", async (state) => {
  render(<TelegramRelaySettingsSection active />); await tick();
  vi.mocked(globalThis.fetch).mockImplementationOnce((url, init) => {
    record(url, init);
    return state === "timeout" ? Promise.reject(new DOMException("PRIVATE_DETAIL", "TimeoutError")) : Promise.resolve(json({ message: "PRIVATE_DETAIL" }, 503));
  });
  fireEvent.click(test()); await tick();
  expect(screen.getByRole("alert")).toHaveTextContent(state === "timeout" ? "Нет подтверждения от сервера" : "Результат не подтверждён");
  expect(screen.queryByText(/PRIVATE_DETAIL|принят сервером|Тестовое сообщение отправлено/)).toBeNull();
  expect(mutations()[0]?.path).toBe(`${channelsPath}/c1/test`);
  await tick(30000); expect(mutations()).toHaveLength(1);
});

it("aborts an in-flight addressed test on close and ignores a late success without retry", async () => {
  const view = render(<TelegramRelaySettingsSection active />); await tick();
  const finish = delayNext(); fireEvent.click(test()); await tick();
  expect(screen.getAllByRole("button", { name: "Отправить тест" }).every(button => button.hasAttribute("disabled"))).toBe(true);
  view.rerender(<TelegramRelaySettingsSection active={false} />);
  expect(mutations()).toHaveLength(1); expect(mutations()[0]?.signal?.aborted).toBe(true);
  view.rerender(<TelegramRelaySettingsSection active />); await tick();
  await finish({}); await tick(30000);
  expect(screen.queryByText(/принят сервером|Тестовое сообщение отправлено/)).toBeNull();
  expect(mutations()).toHaveLength(1); expect(uuid).toHaveBeenCalledOnce();
});

it("retains a dirty address across a slow poll and never revives old-endpoint green or enables unsaved commands", async () => {
  render(<TelegramRelaySettingsSection active />); await tick();
  const finish = delayNext(); await tick(15000);
  fireEvent.change(endpoint(), { target: { value: "https://new.example/" } });
  await finish(configured); await tick();
  expect(endpoint()).toHaveValue("https://new.example/");
  expect(screen.getByText(/Сначала сохраните изменения/)).toBeInTheDocument();
  expect(screen.queryByText("Relay доступен · ключ подтверждён")).not.toBeInTheDocument();
  expect(probe()).toBeDisabled(); expect(test()).toBeDisabled(); expect(save()).toBeEnabled();
  expect(mutations()).toHaveLength(0);
});
it.each(["endpoint", "revision"])("does not trust connected status bound to a different %s", async (mismatch) => {
  server.status = { ...server.status, telegramChannel: "ready", ...(mismatch === "endpoint" ? { endpointUrl: "https://old.example/" } : { settingsRevision: 1 }) };
  render(<TelegramRelaySettingsSection active />); await tick();
  expect(screen.queryByText("Relay доступен · ключ подтверждён")).not.toBeInTheDocument();
  expect(screen.getAllByText(/Права не подтверждены/)).toHaveLength(2);
  expect(probe()).toBeDisabled(); expect(test()).toBeDisabled();
});

it("retains the original draft revision on concurrent change/409 and only resets on explicit user action", async () => {
  render(<TelegramRelaySettingsSection active />); await tick();
  fireEvent.change(endpoint(), { target: { value: "https://draft.example/" } });
  server = { settings: { enabled: true, endpointUrl: "https://other.example/", revision: 3 },
    status: { ...server.status, endpointUrl: "https://other.example/", settingsRevision: 3, state: "unknown", checkedAt: null } };
  await tick(15000); expect(endpoint()).toHaveValue("https://draft.example/");
  fireEvent.click(save()); await tick();
  expect(mutations()[0]?.body).toEqual({ enabled: true, endpointUrl: "https://draft.example/", expectedRevision: 2 });
  expect(screen.getByRole("alert")).toHaveTextContent("Черновик сохранён");
  expect(endpoint()).toHaveValue("https://draft.example/");
  await tick(15000); expect(mutations()).toHaveLength(1);
  fireEvent.click(screen.getByRole("button", { name: "Сбросить изменения relay" }));
  expect(endpoint()).toHaveValue("https://other.example/"); expect(screen.queryByRole("alert")).not.toBeInTheDocument();
});

it("keeps the new-origin draft on endpoint-busy 409 and retries saving only on another explicit click", async () => {
  render(<TelegramRelaySettingsSection active />); await tick();
  fireEvent.change(endpoint(), { target: { value: "https://new.example/" } });
  endpointBusy = true; fireEvent.click(save()); await tick();
  expect(screen.getByRole("alert")).toHaveTextContent("Дождитесь завершения текущих отправок и повторите сохранение");
  expect(screen.queryByText(/PRIVATE_RAW_DIAGNOSTIC/)).not.toBeInTheDocument();
  expect(endpoint()).toHaveValue("https://new.example/"); expect(server.settings.endpointUrl).toBe("https://relay.example/");
  await tick(30000); expect(mutations()).toHaveLength(1); expect(probe()).toBeDisabled(); expect(test()).toBeDisabled();
  endpointBusy = false; fireEvent.click(save()); await tick();
  expect(mutations()).toHaveLength(2); expect(server.settings.endpointUrl).toBe("https://new.example/");
  expect(screen.queryByText("Relay доступен · ключ подтверждён")).not.toBeInTheDocument();
  fireEvent.click(probe()); await tick(); expect(screen.getByText("Relay доступен · ключ подтверждён")).toBeInTheDocument();
});

it("pauses all status observation for hidden subsection, route and document, preserving draft and resuming immediately", async () => {
  const visibility = vi.spyOn(document, "visibilityState", "get");
  const view = render(<RouteActiveContext.Provider value><TelegramRelaySettingsSection active={false} /></RouteActiveContext.Provider>);
  await tick(60000); expect(calls).toHaveLength(0);
  view.rerender(<RouteActiveContext.Provider value><TelegramRelaySettingsSection active /></RouteActiveContext.Provider>); await tick();
  fireEvent.change(endpoint(), { target: { value: "https://draft.example/" } });
  view.rerender(<RouteActiveContext.Provider value><TelegramRelaySettingsSection active={false} /></RouteActiveContext.Provider>);
  await tick(60000); expect(gets()).toHaveLength(1); expect(vi.getTimerCount()).toBe(0);
  view.rerender(<RouteActiveContext.Provider value={false}><TelegramRelaySettingsSection active /></RouteActiveContext.Provider>);
  await tick(60000); expect(gets()).toHaveLength(1);
  view.rerender(<RouteActiveContext.Provider value><TelegramRelaySettingsSection active /></RouteActiveContext.Provider>); await tick();
  expect(gets()).toHaveLength(2); expect(endpoint()).toHaveValue("https://draft.example/");
  visibility.mockReturnValue("hidden"); act(() => { document.dispatchEvent(new Event("visibilitychange")); });
  await tick(60000); expect(gets()).toHaveLength(2); expect(vi.getTimerCount()).toBe(0);
  visibility.mockReturnValue("visible"); act(() => { document.dispatchEvent(new Event("visibilitychange")); });
  await tick(); expect(gets()).toHaveLength(3); expect(endpoint()).toHaveValue("https://draft.example/");
  view.unmount(); expect(vi.getTimerCount()).toBe(0);
});

it.each(["5xx", "timeout", "invalid DTO"])("keeps the last snapshot stale/disabled after transient %s and recovers via GET after 15s", async (failure) => {
  render(<TelegramRelaySettingsSection active />); await tick();
  if (failure === "5xx") readStatus = 503;
  else if (failure === "timeout") delayNext();
  else vi.mocked(globalThis.fetch).mockResolvedValueOnce(json({}));
  await tick(15000); if (failure === "timeout") await tick(10000);
  expect(screen.getByText(/Показан последний подтверждённый снимок/)).toBeInTheDocument();
  expect(probe()).toBeDisabled(); expect(test()).toBeDisabled();
  expect(screen.queryByText("Relay доступен · ключ подтверждён")).not.toBeInTheDocument();
  readStatus = 200; const count = gets().length;
  await tick(14999); expect(gets()).toHaveLength(count);
  await tick(1); expect(probe()).toBeEnabled(); expect(gets()).toHaveLength(count + 1);
  expect(mutations()).toHaveLength(0);
});
it.each([401, 403, 404, 405, 501])("suspends automatic reads after HTTP %i until manual refresh", async (status) => {
  readStatus = status; render(<TelegramRelaySettingsSection active />); await tick(60000);
  expect(gets()).toHaveLength(1); expect(mutations()).toHaveLength(0); expect(probe()).toBeDisabled();
  readStatus = 200; fireEvent.click(refresh()); await tick(); expect(probe()).toBeEnabled();
});

it("aborts on subsection cleanup and discards late old responses after a new observer is active", async () => {
  const finish = delayNext(); const view = render(<TelegramRelaySettingsSection active />); await tick();
  view.rerender(<TelegramRelaySettingsSection active={false} />); expect(gets()[0]?.signal?.aborted).toBe(true);
  server.status = { ...server.status, state: "unknown" };
  view.rerender(<TelegramRelaySettingsSection active />); await tick();
  await finish(configured); await tick();
  expect(screen.queryByText("Relay доступен · ключ подтверждён")).not.toBeInTheDocument();
  view.unmount(); expect(vi.getTimerCount()).toBe(0);
});
it("displays only secret configuration presence and safe mapped reasons, never raw tokens or errors", async () => {
  server.status = { ...server.status, secretConfigured: false, reason: { code: "unknown_private_detail", message: "PRIVATE_TOKEN_HMAC_OR_TELEGRAM_URL" } };
  render(<TelegramRelaySettingsSection active />); await tick();
  expect(screen.getByText(/Ключ подписи на основном сервере: не настроен/)).toBeInTheDocument();
  expect(probe()).toBeDisabled(); expect(test()).toBeDisabled();
  expect(screen.getAllByRole("textbox")).toHaveLength(3);
  expect(screen.getByLabelText("Chat ID")).toHaveValue("");
  expect(screen.getByLabelText("Имя канала")).toBeDisabled();
  expect(screen.queryByText(/PRIVATE_TOKEN_HMAC_OR_TELEGRAM_URL/)).not.toBeInTheDocument();
  expect(screen.queryByLabelText(/токен|HMAC/i)).not.toBeInTheDocument();
});
