import { apiFetch } from "./platform-api";
import { randomRequestId } from "./utils";

export interface Channel {
  id: string; name: string; telegramTitle: string; maskedChatId: string;
  status: "ready" | "unknown" | "error"; algorithmIds: string[];
}
export interface Route { algorithmId: string; channelIds: string[]; mode: "immediate" | "confirmed" }
export interface Registry { channels: Channel[]; routes: Route[] }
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
    : [400, 422].includes(response.status) ? "Проверьте параметры команды и права бота в канале."
    : `Telegram: HTTP ${response.status}. Результат не подтверждён.`);
  return response;
}

export async function getRegistry(signal: AbortSignal): Promise<Registry> {
  const { channels, routes }: Registry = await (await request("channels", signal)).json();
  const strings = (ids: string[]) => Array.isArray(ids) && ids.every(id => typeof id === "string");
  const invalid = new TelegramError("Некорректный ответ реестра Telegram.");
  if (!Array.isArray(channels) || !Array.isArray(routes)) throw invalid;
  return {
    channels: channels.map(({ id, name, telegramTitle, maskedChatId, status, algorithmIds }) => {
      if (!strings([id, name, telegramTitle, maskedChatId]) || !maskedChatId.includes("*") || !strings(algorithmIds)
        || !["ready", "unknown", "error"].includes(status)) throw invalid;
      return { id, name, telegramTitle, maskedChatId, status, algorithmIds };
    }),
    routes: routes.map(({ algorithmId, mode, channelIds }) => {
      if (typeof algorithmId !== "string" || !strings(channelIds) || !["immediate", "confirmed"].includes(mode)) throw invalid;
      return { algorithmId, mode, channelIds: [...new Set(channelIds)] };
    }),
  };
}

export function saveChannel(id: string | null, name: string, chatId: string, signal: AbortSignal) {
  return request(id === null ? "channels" : `channels/${encodeURIComponent(id)}`, signal, id === null ? "POST" : "PUT",
    { name, ...(chatId && { chatId }), requestId: randomRequestId() });
}
export function channelAction(id: string, action: "probe" | "test" | "delete", signal: AbortSignal) {
  const path = `channels/${encodeURIComponent(id)}`;
  return action === "delete" ? request(path, signal, "DELETE") : request(`${path}/${action}`, signal, "POST", { requestId: randomRequestId() });
}
export function saveRoute({ algorithmId, mode, channelIds }: Route, signal: AbortSignal) {
  return request(`routes/${encodeURIComponent(algorithmId)}`, signal, "PUT", { mode, channelIds });
}
export async function getDeliveries(setupId: number, signal: AbortSignal): Promise<Delivery[]> {
  const { deliveries }: { deliveries: Delivery[] } = await (await request(`setups/${setupId}`, signal)).json();
  return deliveries.map(({ channelId, name, status }) => {
    if (![channelId, name, status].every(value => typeof value === "string")) throw new TelegramError("Некорректный ответ об отправках Telegram.");
    return { channelId, name, status };
  });
}
