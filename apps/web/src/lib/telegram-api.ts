import { apiFetch } from "./platform-api";
// Telegram requires a UUID even on HTTP origins without crypto.randomUUID.
function randomRequestId() {
  if (typeof crypto.randomUUID === "function") return crypto.randomUUID();
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6]! & 15) | 64;
  bytes[8] = (bytes[8]! & 63) | 128;
  return Array.from(bytes, (byte, i) => ([4, 6, 8, 10].includes(i) ? "-" : "") + byte.toString(16).padStart(2, "0")).join("");
}

export interface Channel {
  id: string; name: string; telegramTitle: string; maskedChatId: string;
  topicId?: number;
  status: "ready" | "unknown" | "error"; algorithmIds: string[];
}
export interface TelegramImageSettings {
  expectancy: boolean; candles: boolean; timeframeMode: "fixed" | "indicator"; timeframe: string;
  timeframeSource: string | null; visibleIndicators: string[] | null; candleCount: number;
  deliveryMode: "wait" | "edit";
}
export interface ChartIndicator { id: string; label: string; canSourceTimeframe: boolean }
export interface Route {
  algorithmId: string; channelIds: string[]; mode: "immediate" | "confirmed";
  image: TelegramImageSettings; availableIndicators: ChartIndicator[];
}
export type ProfileKind = "adaptive" | "manual" | "fixed";
/** Decision 77: a complete per-profile route. `enabled=false` means "feed only". */
export interface ProfileRoute extends Route {
  kind: ProfileKind; profileId: number; enabled: boolean; label?: string | null;
}
export interface ProfileRouteBody { mode: Route["mode"]; channelIds: string[]; image: TelegramImageSettings; enabled: boolean }
export interface Registry { channels: Channel[]; routes: Route[]; profileRoutes: ProfileRoute[] }
export interface Delivery { channelId: string; name: string; status: string }

class TelegramError extends Error {}
export function telegramError(error: unknown) {
  return error instanceof TelegramError ? error.message : "Нет подтверждения от сервера. Обновите данные перед повтором команды.";
}

async function request(path: string, signal: AbortSignal, method = "GET", body?: object) {
  const response = await apiFetch(`/v1/telegram/${path}`, {
    method, cache: "no-store", redirect: "error", signal: AbortSignal.any([signal, AbortSignal.timeout(15000)]),
    ...(body && { headers: { "content-type": "application/json" }, body: JSON.stringify(body) }),
  });
  if (!response.ok) throw new TelegramError(response.status === 403 ? "Недостаточно прав для управления Telegram."
    : response.status === 401 ? "Войдите заново для доступа к Telegram."
    : response.status === 409 ? "Конфликт настроек или канал уже зарегистрирован. Обновите список."
    : [400, 422].includes(response.status) ? "Проверьте адрес, доступность темы и права бота на отправку текста и фото."
    : `Telegram: HTTP ${response.status}. Результат не подтверждён.`);
  return response;
}

const invalid = new TelegramError("Некорректный ответ реестра Telegram.");
export async function getRegistry(signal: AbortSignal): Promise<Registry> {
  const payload = await (await request("channels", signal)).json() as unknown;
  const strings = (ids: string[]) => Array.isArray(ids) && ids.every(id => typeof id === "string");
  if (!payload || typeof payload !== "object") throw invalid;
  const { channels, routes, profileRoutes } = payload as Partial<Registry>;
  if (!Array.isArray(channels) || !Array.isArray(routes)) throw invalid;
  if (profileRoutes !== undefined && !Array.isArray(profileRoutes)) throw invalid;
  return {
    profileRoutes: (profileRoutes ?? []).map(({ kind, profileId, enabled, label, ...route }) => {
      if (!(["adaptive", "manual", "fixed"] as string[]).includes(kind) || typeof profileId !== "number" || !Number.isSafeInteger(profileId) || profileId <= 0
        || typeof enabled !== "boolean" || (label != null && typeof label !== "string")) throw invalid;
      return { ...parseRoute(route), kind, profileId, enabled, ...(label != null && { label }) };
    }),
    channels: channels.map(({ id, name, telegramTitle, maskedChatId, topicId, status, algorithmIds }) => {
      if (!strings([id, name, telegramTitle, maskedChatId]) || !maskedChatId.includes("*") || !strings(algorithmIds)
        || (topicId !== undefined && (!Number.isInteger(topicId) || topicId < 2 || topicId > 2147483647))
        || !["ready", "unknown", "error"].includes(status)) throw invalid;
      return { id, name, telegramTitle, maskedChatId, ...(topicId !== undefined && { topicId }), status, algorithmIds };
    }),
    routes: routes.map(parseRoute),
  };
}

function parseRoute({ algorithmId, mode, channelIds, image, availableIndicators }: Route): Route {
  if (typeof algorithmId !== "string" || !Array.isArray(channelIds) || !channelIds.every(id => typeof id === "string") || !["immediate", "confirmed"].includes(mode)
    || !image || typeof image !== "object" || !["fixed", "indicator"].includes(image.timeframeMode)
    || !["wait", "edit"].includes(image.deliveryMode) || typeof image.timeframe !== "string"
    || !Number.isInteger(image.candleCount) || image.candleCount < 60 || image.candleCount > 1000
    || (image.timeframeSource !== null && typeof image.timeframeSource !== "string")
    || (image.visibleIndicators !== null && (!Array.isArray(image.visibleIndicators)
      || !image.visibleIndicators.every(indicator => typeof indicator === "string")))
    || !Array.isArray(availableIndicators) || availableIndicators.some(indicator =>
      !indicator || typeof indicator.id !== "string" || typeof indicator.label !== "string"
      || typeof indicator.canSourceTimeframe !== "boolean")) throw invalid;
  return {
    algorithmId, mode, channelIds: [...new Set(channelIds)],
    image: {
      expectancy: image.expectancy === true, candles: image.candles === true,
      timeframeMode: image.timeframeMode, timeframe: image.timeframe,
      timeframeSource: image.timeframeSource, visibleIndicators: image.visibleIndicators,
      candleCount: image.candleCount, deliveryMode: image.deliveryMode,
    },
    availableIndicators,
  };
}

export function saveChannel(id: string | null, name: string, chatId: string, signal: AbortSignal, topicId?: number) {
  return request(id === null ? "channels" : `channels/${encodeURIComponent(id)}`, signal, id === null ? "POST" : "PUT",
    { name, ...(chatId && { chatId, topicId }), requestId: randomRequestId() });
}
export function channelAction(id: string, action: "probe" | "test" | "delete", signal: AbortSignal) {
  const path = `channels/${encodeURIComponent(id)}`;
  return action === "delete" ? request(path, signal, "DELETE") : request(`${path}/${action}`, signal, "POST", { requestId: randomRequestId() });
}
export function saveRoute({ algorithmId, mode, channelIds, image }: Route, signal: AbortSignal) {
  return request(`routes/${encodeURIComponent(algorithmId)}`, signal, "PUT", { mode, channelIds, image });
}
export function saveProfileRoute(kind: ProfileKind, profileId: number, body: ProfileRouteBody, signal: AbortSignal) {
  return request(`profile-routes/${kind}/${profileId}`, signal, "PUT", body);
}
/** Reverts the profile to inheriting the algorithm route. */
export function deleteProfileRoute(kind: ProfileKind, profileId: number, signal: AbortSignal) {
  return request(`profile-routes/${kind}/${profileId}`, signal, "DELETE");
}
export async function getDeliveries(setupId: number, signal: AbortSignal): Promise<Delivery[]> {
  const payload = await (await request(`setups/${setupId}`, signal)).json() as unknown;
  if (!payload || typeof payload !== "object") throw new TelegramError("Некорректный ответ об отправках Telegram.");
  const { deliveries } = payload as { deliveries: Delivery[] };
  if (!Array.isArray(deliveries)) throw new TelegramError("Некорректный ответ об отправках Telegram.");
  return deliveries.map(({ channelId, name, status }) => {
    if (![channelId, name, status].every(value => typeof value === "string")) throw new TelegramError("Некорректный ответ об отправках Telegram.");
    return { channelId, name, status };
  });
}
