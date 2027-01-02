import { useEffect, useRef, useState, type FormEvent } from "react";
import { Button } from "../components/ui/button";
import { Checkbox } from "../components/ui/checkbox";
import { Switch } from "../components/ui/switch";
import { Field } from "../components/ui/field";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { channelAction, deleteProfileRoute, getDeliveries, getRegistry, saveChannel, saveProfileRoute, saveRoute, telegramError,
  type Channel, type Delivery, type ProfileKind, type Registry, type Route, type TelegramImageSettings } from "../lib/telegram-api";
import { CHART_TIMEFRAMES } from "../lib/chart-api";
import { useRouteActive } from "./route-active";
import { useToast } from "../components/ui/toast";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "../components/ui/dialog";

export function useTelegramRegistry(selected: boolean) {
  const active = useRouteActive() && selected;
  const [data, setData] = useState<Registry | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const current = useRef<AbortController | null>(null);

  async function run(command?: (signal: AbortSignal) => Promise<Response>, success = "") {
    if (current.current) return;
    const controller = new AbortController();
    current.current = controller;
    const { signal } = controller;
    setBusy(true); setError(""); setMessage("");
    let accepted = false;
    try {
      if (command) {
        await command(signal);
        if (signal.aborted) return;
        accepted = true; setMessage(success);
      }
      const next = await getRegistry(signal);
      if (!signal.aborted) setData(next);
    } catch (cause) {
      if (signal.aborted) return;
      if (!command || accepted) setData(null);
      setError((accepted ? "Не удалось обновить реестр. " : "") + telegramError(cause));
    } finally {
      if (!signal.aborted) { current.current = null; setBusy(false); }
    }
  }
  useEffect(() => {
    if (!active) return;
    void run();
    return () => { current.current?.abort(); current.current = null; };
  }, [active]);
  return { data, busy, error, message, run };
}

type Controller = ReturnType<typeof useTelegramRegistry>;
function Feedback({ state }: { state: Controller }) {
  return <>
    {state.busy && <p role="status">Обновление Telegram…</p>}
    {state.message && <p role="status">{state.message}</p>}
    {state.error && <p role="alert" className="text-destructive">{state.error}</p>}
    <Button type="button" variant="outline" disabled={state.busy} onClick={() => void state.run()}>Обновить список каналов</Button>
  </>;
}

const readiness = { ready: "Доступен", unknown: "Права не подтверждены", error: "Ошибка доступа" };
export function TelegramChannels({ disabled }: { disabled: boolean }) {
  const state = useTelegramRegistry(true);
  const [editing, setEditing] = useState<Channel | null>(null);
  const [topic, setTopic] = useState(false);
  const [hasChat, setHasChat] = useState(false);
  function edit(channel: Channel | null) {
    setEditing(channel); setTopic(channel?.topicId !== undefined); setHasChat(false);
  }
  const replacing = editing && topic !== (editing.topicId !== undefined);
  const [removing, setRemoving] = useState<string | null>(null);
  const blocked = state.busy || disabled || !state.data;
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (blocked) return;
    const form = event.currentTarget;
    const label = form.querySelector<HTMLInputElement>('input[name="channelName"]')!.value.trim();
    const address = form.querySelector<HTMLInputElement>('input[data-address]')!;
    const chatId = address.value.trim();
    const topicId = form.querySelector<HTMLInputElement>('input[name="topicId"]')?.valueAsNumber;
    address.value = "";
    setHasChat(false);
    void state.run(async signal => {
      const response = await saveChannel(editing?.id ?? null, label, chatId, signal, topicId);
      if (!signal.aborted) { form.reset(); edit(null); }
      return response;
    }, "Адресат сохранён.");
  }
  return <section aria-label="Реестр Telegram-каналов" className="grid min-w-0 gap-3 text-sm">
    <h3 className="font-semibold">Каналы и топики Telegram</h3>
    <p>Добавьте бота в закрытый канал с правом публикации или в группу с темами с правом отправки текста и фото. Проверка прав не публикует сообщений и не проверяет саму тему. Для этого отправьте тест выбранному адресату.</p>
    <form key={editing?.id ?? ""} autoComplete="off" onSubmit={submit} className="grid gap-3 sm:grid-cols-2">
      <fieldset disabled={blocked} className="flex flex-wrap gap-3 sm:col-span-2">
        <legend className="font-medium">Тип адресата</legend>
        <label><input type="radio" name="destination" checked={!topic} onChange={() => setTopic(false)} /> Закрытый канал</label>
        <label><input type="radio" name="destination" checked={topic} onChange={() => setTopic(true)} /> Топик группы</label>
      </fieldset>
      <Field label={topic ? "Имя топика" : "Имя канала"}>{control => <Input {...control} name="channelName" defaultValue={editing?.name} required pattern=".*\S.*" disabled={blocked} />}</Field>
      <Field label="Chat ID" hint={editing && !replacing ? `Оставьте пустым, чтобы просто переименовать. Для замены ${editing.maskedChatId} укажите новый числовой адрес и заново выберите его в алгоритмах.` : topic ? "Числовой адрес группы, начинается с -100." : "Числовой адрес канала, не ссылка и не токен."}>
        {control => <Input {...control} data-address="" autoComplete="off" spellCheck={false} required={!editing || !!replacing} pattern="-[1-9][0-9]*" onChange={event => setHasChat(!!event.target.value)} disabled={blocked} />}
      </Field>
      {topic && <Field label="Topic ID" hint="Номер темы, кроме общей. Для замены темы введите также числовой адрес группы.">
        {control => <Input {...control} name="topicId" type="number" min={2} max={2147483647} step={1} required defaultValue={editing?.topicId} disabled={blocked || (!!editing && !replacing && !hasChat)} />}
      </Field>}
      <div className="flex flex-wrap gap-2 sm:col-span-2">
        <Button type="submit" disabled={blocked}>{editing ? "Сохранить адресата" : topic ? "Добавить топик" : "Добавить канал"}</Button>
        {editing && <Button type="button" variant="outline" onClick={() => edit(null)}>Отменить правку</Button>}
      </div>
    </form>
    <div className="flex flex-wrap items-center gap-2"><Feedback state={state} /></div>
    {state.data?.channels.length === 0 && <p>Каналов пока нет.</p>}
    {state.data?.channels.map(channel => <article key={channel.id} aria-label={channel.name} className="grid gap-2 rounded-md border p-3">
      <p className="break-words"><strong>{channel.name}</strong> · {channel.telegramTitle || "Название неизвестно"} · {channel.maskedChatId}{channel.topicId && ` · Топик ${channel.topicId}`}</p>
      <p>{readiness[channel.status]} · Алгоритмов: {channel.algorithmIds.length}</p>
      <div className="flex flex-wrap gap-2">
        <Button type="button" variant="outline" disabled={blocked} onClick={() => { edit(channel); setRemoving(null); }}>Изменить</Button>
        <Button type="button" variant="outline" disabled={blocked} onClick={() => void state.run(signal => channelAction(channel.id, "probe", signal), `Проверка прав: ${channel.name}.`)}>Проверить права</Button>
        <Button type="button" variant="outline" disabled={blocked} onClick={() => void state.run(signal => channelAction(channel.id, "test", signal), `Тест для «${channel.name}» принят сервером. Проверьте ${channel.topicId ? `топик ${channel.topicId}` : "канал"}.`)}>Отправить тест</Button>
        <Button type="button" variant="outline" disabled={blocked} onClick={() => { setRemoving(channel.id); edit(null); }}>Удалить</Button>
      </div>
      {removing === channel.id && <div className="grid gap-2">
        <p>Убрать «{channel.name}» из реестра и всех списков? Затронутые алгоритмы: {channel.algorithmIds.join(", ") || "нет"}. Канал и сообщения в Telegram останутся.</p>
        <div className="flex gap-2"><Button type="button" disabled={blocked} onClick={() => void state.run(signal => channelAction(channel.id, "delete", signal), "Канал удалён из реестра.")}>Подтвердить удаление</Button>
          <Button type="button" variant="outline" onClick={() => setRemoving(null)}>Отмена</Button></div>
      </div>}
    </article>)}
  </section>;
}

export function inheritedChannels(data: Registry | null, algorithmId: string) {
  if (!data) return "Нет данных";
  return channelNames(data, data.routes.find(route => route.algorithmId === algorithmId)?.channelIds ?? []);
}

function channelNames(data: Registry, ids: string[]) {
  return data.channels.filter(channel => ids.includes(channel.id)).map(channel => channel.name).join(", ") || "Не настроено";
}

export interface EffectiveTelegram { state: "unknown" | "inherited" | "custom" | "off"; text: string }
/** Decision 77: the profile override when present, otherwise the algorithm route. */
export function effectiveTelegram(data: Registry | null, algorithmId: string, kind?: ProfileKind, profileId?: number): EffectiveTelegram {
  if (!data) return { state: "unknown", text: "Нет данных" };
  const saved = kind && profileId !== undefined ? data.profileRoutes.find(route => route.kind === kind && route.profileId === profileId) : undefined;
  if (saved && !saved.enabled) return { state: "off", text: "Не отправляется" };
  if (saved) return { state: "custom", text: `${channelNames(data, saved.channelIds)} · свои настройки` };
  return { state: "inherited", text: channelNames(data, data.routes.find(route => route.algorithmId === algorithmId)?.channelIds ?? []) };
}

const defaultImage = (): TelegramImageSettings => ({
  expectancy: true, candles: false, timeframeMode: "fixed", timeframe: "1m", timeframeSource: null,
  visibleIndicators: null, candleCount: 260, deliveryMode: "wait",
});
function emptyRoute(algorithmId: string): Route {
  return { algorithmId, mode: "immediate", channelIds: [], image: defaultImage(), availableIndicators: [] };
}

/** `scope` keeps radio-group names unique when an algorithm block and a
 * profile dialog are mounted in the same document. */
export function ImageSettings({ route, onChange, disabled, scope = route.algorithmId }: {
  route: Route; onChange: (image: TelegramImageSettings) => void; disabled: boolean; scope?: string;
}) {
  const image = route.image;
  const sources = route.availableIndicators.filter(indicator => indicator.canSourceTimeframe);
  const allIds = route.availableIndicators.map(indicator => indicator.id);
  const visible = image.visibleIndicators ?? allIds;
  const setMode = (timeframeMode: "fixed" | "indicator") => onChange({
    ...image, timeframeMode,
    timeframeSource: timeframeMode === "indicator" ? (image.timeframeSource && sources.some(source => source.id === image.timeframeSource) ? image.timeframeSource : sources[0]?.id ?? null) : null,
  });
  const toggleIndicator = (id: string) => {
    const next = visible.includes(id) ? visible.filter(value => value !== id) : [...visible, id];
    onChange({ ...image, visibleIndicators: next.length === allIds.length ? null : next });
  };
  return <section aria-label="Изображения Telegram" className="grid gap-2 border-t border-input/60 pt-3">
    <h4 className="text-center font-semibold">Изображения</h4>
    <div className="flex flex-wrap gap-5">
      <label className="flex items-center gap-2"><Switch checked={image.expectancy} disabled={disabled}
        onCheckedChange={expectancy => onChange({ ...image, expectancy })} />График матожидания</label>
      <label className="flex items-center gap-2"><Switch checked={image.candles} disabled={disabled}
        onCheckedChange={candles => onChange({ ...image, candles })} />Свечной график</label>
    </div>
    <p className="text-muted-foreground">Если выбраны оба изображения, отправляется одна картинка: свечной график сверху, матожидание снизу. Если матожидание недоступно (например, у live-сканирования без исследования), отправится только выбранный свечной график или текст.</p>
    {image.candles && <div className="grid gap-2">
      <fieldset disabled={disabled} className="grid gap-1">
        <legend className="font-medium">Таймфрейм свечного графика</legend>
        <label className="flex items-center gap-2"><input type="radio" name={`telegram-image-tf-${scope}`} checked={image.timeframeMode === "fixed"} onChange={() => setMode("fixed")} />Задать явно</label>
        <label className="flex items-center gap-2"><input type="radio" name={`telegram-image-tf-${scope}`} checked={image.timeframeMode === "indicator"} disabled={!sources.length} onChange={() => setMode("indicator")} />По индикатору{!sources.length && " (нет подходящего индикатора)"}</label>
      </fieldset>
      {image.timeframeMode === "fixed"
        ? <Field label="Таймфрейм">{control => <Select {...control} value={image.timeframe} disabled={disabled}
            onChange={event => onChange({ ...image, timeframe: event.target.value })}>
            {CHART_TIMEFRAMES.map(timeframe => <option key={timeframe} value={timeframe}>{timeframe}</option>)}
          </Select>}</Field>
        : <Field label="Индикатор — источник таймфрейма" hint="Для треугольника берётся период найденной фигуры. Для имбаланса и дивергенции — период активной зоны сетапа.">
            {control => <Select {...control} value={image.timeframeSource ?? ""} disabled={disabled}
              onChange={event => onChange({ ...image, timeframeSource: event.target.value || null })}>
              {sources.map(source => <option key={source.id} value={source.id}>{source.label}</option>)}
              {route.availableIndicators.filter(indicator => !indicator.canSourceTimeframe).map(indicator => <option key={indicator.id} value={indicator.id} disabled>{indicator.label} (нет таймфрейма)</option>)}
            </Select>}
          </Field>}
      <fieldset disabled={disabled} className="grid gap-1">
        <legend className="font-medium">Индикаторы на графике</legend>
        {!route.availableIndicators.length && <p className="text-muted-foreground">У этого алгоритма нет отдельных индикаторов; график покажет только свечи и объёмы.</p>}
        {route.availableIndicators.map(indicator => <label key={indicator.id} className="flex items-center gap-2">
          <Checkbox checked={visible.includes(indicator.id)} onCheckedChange={() => toggleIndicator(indicator.id)} />{indicator.label}
        </label>)}
      </fieldset>
      <Field label="Свечей слева" hint="От 60 до 1000 свечей. Справа всегда остаётся небольшая свободная полоса, как на странице «График».">
        {control => <Input {...control} type="number" min={60} max={1000} step={1} value={image.candleCount} disabled={disabled}
          onChange={event => onChange({ ...image, candleCount: Math.max(60, Math.min(1000, Number(event.target.value) || 260)) })} />}
      </Field>
    </div>}
    <fieldset disabled={disabled} className="grid gap-1">
      <legend className="font-medium">Когда добавлять график</legend>
      <label className="flex items-center gap-2"><input type="radio" name={`telegram-image-delivery-${scope}`} checked={image.deliveryMode === "wait"} onChange={() => onChange({ ...image, deliveryMode: "wait" })} />Ждать подготовки графика</label>
      <label className="flex items-center gap-2"><input type="radio" name={`telegram-image-delivery-${scope}`} checked={image.deliveryMode === "edit"} onChange={() => onChange({ ...image, deliveryMode: "edit" })} />Отправить текст сразу, затем добавить график редактированием</label>
      <p className="text-muted-foreground">Telegram не превращает текстовое сообщение в фото: сначала уходит фото-заглушка с полным текстом в подписи, затем заглушка заменяется графиком. Если посредник не поддерживает редактирование, останется обычное текстовое сообщение.</p>
    </fieldset>
  </section>;
}

function TelegramRouteEditor({ state, algorithmId, route, setDraft, dirty }: {
  state: Controller; algorithmId: string; route: Route; setDraft: (route: Route | null) => void; dirty: boolean;
}) {
  return <>
    <div className="flex flex-wrap gap-3">{state.data?.channels.map(({ id, name, topicId }) => {
      const checked = route.channelIds.includes(id);
      return <label key={id} className="flex items-center gap-2"><Checkbox checked={checked} disabled={state.busy}
        onCheckedChange={() => setDraft({ ...route, channelIds: checked ? route.channelIds.filter(value => value !== id) : [...route.channelIds, id] })} />{name}{topicId && ` · Топик ${topicId}`}</label>;
    })}</div>
    {!state.data?.channels.length && <p>Добавьте каналы в «Настройки → Уведомления».</p>}
    <fieldset disabled={state.busy} className="grid gap-1">
      <legend className="font-medium">Когда отправлять</legend>
      {(["immediate", "confirmed"] as const).map(mode => <label key={mode} className="flex items-center gap-2">
        <input type="radio" name={`telegram-${algorithmId}`} checked={route.mode === mode} onChange={() => setDraft({ ...route, mode })} />
        {mode === "immediate" ? "Сразу после обнаружения сетапа" : "После подтверждения условий входа"}
      </label>)}
    </fieldset>
    <p>Без рекомендации, включая WATCH, сообщение приходит сразу в обоих режимах. При подтверждении запаса времени до входа нет. Если условие цены не выполнено, сообщения не будет.</p>
    <ImageSettings route={route} disabled={state.busy} onChange={image => setDraft({ ...route, image })} />
    <div className="flex flex-wrap items-center gap-2">
      <Button type="button" disabled={!state.data || state.busy || !dirty} onClick={() => {
        void state.run(async signal => {
          const response = await saveRoute(route, signal);
          if (!signal.aborted) setDraft(null);
          return response;
        }, "Настройки Telegram сохранены.");
      }}>Сохранить Telegram</Button>
      <Feedback state={state} />
    </div>
  </>;
}

export function AlgorithmTelegram({ state, algorithmId }: { state: Controller; algorithmId: string }) {
  const saved = state.data?.routes.find(route => route.algorithmId === algorithmId);
  const [draft, setDraft] = useState<Route | null>(null);
  const [open, setOpen] = useState(false);
  const route: Route = draft ?? saved ?? emptyRoute(algorithmId);
  const connected = state.data?.channels.filter(({ id }) => route.channelIds.includes(id))
    .map(({ name, topicId }) => topicId ? `${name} · топик ${topicId}` : name).join(", ") ?? "";
  return <section aria-label="Telegram" className="grid min-w-0 gap-2 rounded-md border p-3 text-sm">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <h4 className="font-semibold">Telegram</h4>
      <Button type="button" variant="outline" size="sm" onClick={() => setOpen(true)}>Настроить Telegram</Button>
    </div>
    <p className="text-sm">{state.data === null ? "Загрузка каналов…" : connected ? <>Подключено: <strong>{connected}</strong></> : "Каналы не подключены — отправка выключена."}</p>
    <p className="text-xs text-muted-foreground">Сетапы отправляются в выбранные каналы и топики. Полные настройки — в окне.</p>
    <Dialog open={open} onOpenChange={(next) => { setOpen(next); if (!next) setDraft(null); }}>
      {open && <DialogContent className="max-w-3xl">
        <DialogHeader><DialogTitle>Telegram · настройки алгоритма</DialogTitle><DialogDescription>Настройки алгоритма по умолчанию для всех его live-профилей, включая постоянные, адаптивные и добавленные вручную. Профиль может переопределить их или отключить отправку кнопкой Telegram в своей строке. Без выбранных каналов отправок нет.</DialogDescription></DialogHeader>
        {state.data ? <TelegramRouteEditor state={state} algorithmId={algorithmId} route={route} setDraft={setDraft} dirty={draft !== null} /> : <p role="status">Загрузка каналов…</p>}
      </DialogContent>}
    </Dialog>
  </section>;
}

const deliveryLabels: Record<string, string> = {
  waiting: "Ожидает подтверждения", pending: "Ожидает отправки", sent: "Отправлено", failed: "Ошибка отправки",
  error: "Ошибка отправки", cancelled: "Отменено", expired: "Срок истёк", price_rejected: "Условие цены не выполнено",
  missing_data: "Нет данных", unknown: "Результат неизвестен",
};
export function TelegramDeliveries({ setupId }: { setupId: number }) {
  const [deliveries, setDeliveries] = useState<Delivery[] | null>(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const current = useRef<AbortController | null>(null);
  useEffect(() => () => current.current?.abort(), []);
  async function load() {
    const controller = new AbortController(); current.current = controller;
    setBusy(true); setError(""); setDeliveries(null);
    try {
      const result = await getDeliveries(setupId, controller.signal);
      if (!controller.signal.aborted) setDeliveries(result);
    } catch (cause) { if (!controller.signal.aborted) setError(telegramError(cause)); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  }
  return <section className="grid gap-2 text-sm">
    <div><Button type="button" variant="outline" disabled={busy} onClick={() => void load()}>{busy ? "Загрузка…" : "Доставка Telegram этого сетапа"}</Button></div>
    {error && <p role="alert">{error}</p>}
    {deliveries?.length === 0 && <p>Нет записей о доставке этого сетапа.</p>}
    {deliveries?.map(({ channelId, name, status }) => <p key={channelId}>{name}: {Object.hasOwn(deliveryLabels, status) ? deliveryLabels[status] : status}</p>)}
  </section>;
}

export interface ProfileTelegramTarget { kind: ProfileKind; id: number; algorithmId: string; title: string }

type TelegramChoice = "inherit" | "custom" | "off";
const choiceLabels: Record<TelegramChoice, string> = { inherit: "Как у алгоритма", custom: "Свои настройки", off: "Не отправлять в Telegram" };

/** Per-profile Telegram route (decision 77). The draft starts from the saved
 * override or, for a first-time override, from the algorithm route. Saving
 * never restarts the profile; pending unsent messages follow the new route. */
export function ProfileTelegramDialog({ target, state, onClose, onSaved }: {
  target: ProfileTelegramTarget; state: Controller; onClose: () => void; onSaved?: () => void;
}) {
  const toast = useToast();
  const saved = state.data?.profileRoutes.find(route => route.kind === target.kind && route.profileId === target.id) ?? null;
  const algorithm = state.data?.routes.find(route => route.algorithmId === target.algorithmId);
  const [choice, setChoice] = useState<TelegramChoice>(() => saved ? (saved.enabled ? "custom" : "off") : "inherit");
  const [draft, setDraft] = useState<Route>(() => saved ?? algorithm ?? emptyRoute(target.algorithmId));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const dirty = choice !== (saved ? (saved.enabled ? "custom" : "off") : "inherit")
    || (saved !== null && (draft.mode !== saved.mode || draft.channelIds.join("\u0000") !== saved.channelIds.join("\u0000") || JSON.stringify(draft.image) !== JSON.stringify(saved.image)));
  async function submit() {
    if (busy || !dirty) return;
    setBusy(true); setError("");
    try {
      if (choice === "inherit") {
        if (saved) await deleteProfileRoute(target.kind, target.id, new AbortController().signal);
      } else {
        await saveProfileRoute(target.kind, target.id, { mode: draft.mode, channelIds: draft.channelIds, image: draft.image, enabled: choice !== "off" }, new AbortController().signal);
      }
      await state.run();
      toast.push("success", choice === "inherit" ? `Профиль «${target.title}» снова наследует настройки алгоритма.` : choice === "off" ? `Telegram отключён для профиля «${target.title}»; сетапы остаются в ленте.` : `Настройки Telegram профиля «${target.title}» сохранены.`);
      onSaved?.();
      onClose();
    } catch (cause) {
      setError(telegramError(cause));
    } finally {
      setBusy(false);
    }
  }
  return <Dialog open onOpenChange={(open) => { if (!open && !busy) onClose(); }}>
    <DialogContent className="max-w-3xl">
      <DialogHeader><DialogTitle>Telegram профиля «{target.title}»</DialogTitle><DialogDescription>По умолчанию профиль использует настройки алгоритма. Свои настройки заменяют их полностью: каналы и топики, момент отправки и изображения. Изменения применяются к новым сетапам без перезапуска профиля; ещё не отправленные сообщения проверяются по новому маршруту.</DialogDescription></DialogHeader>
      <div className="grid gap-4">
        <fieldset disabled={busy || !state.data} className="grid gap-1" aria-label="Источник настроек Telegram">
          <legend className="font-medium">Настройки отправки</legend>
          {(["inherit", "custom", "off"] as const).map(value => <label key={value} className="flex items-center gap-2">
            <input type="radio" name={`telegram-profile-${target.kind}-${target.id}`} checked={choice === value} onChange={() => setChoice(value)} />{choiceLabels[value]}
          </label>)}
          <p className="text-muted-foreground">«Не отправлять в Telegram» оставляет сетапы только в ленте и истории; уже отправленные сообщения не удаляются.</p>
        </fieldset>
        {state.data && choice !== "off" && (choice === "custom" || saved !== null) && <>
          <div className="flex flex-wrap gap-3">{state.data.channels.map(({ id, name, topicId }) => {
            const checked = draft.channelIds.includes(id);
            return <label key={id} className="flex items-center gap-2"><Checkbox checked={checked} disabled={busy}
              onCheckedChange={() => setDraft({ ...draft, channelIds: checked ? draft.channelIds.filter(value => value !== id) : [...draft.channelIds, id] })} />{name}{topicId && ` · Топик ${topicId}`}</label>;
          })}</div>
          {!state.data.channels.length && <p>Добавьте каналы в «Настройки → Уведомления».</p>}
          <fieldset disabled={busy} className="grid gap-1">
            <legend className="font-medium">Когда отправлять</legend>
            {(["immediate", "confirmed"] as const).map(mode => <label key={mode} className="flex items-center gap-2">
              <input type="radio" name={`telegram-profile-mode-${target.kind}-${target.id}`} checked={draft.mode === mode} onChange={() => setDraft({ ...draft, mode })} />
              {mode === "immediate" ? "Сразу после обнаружения сетапа" : "После подтверждения условий входа"}
            </label>)}
          </fieldset>
          <ImageSettings route={draft} scope={`${target.kind}-${target.id}`} disabled={busy} onChange={image => setDraft({ ...draft, image })} />
        </>}
        {choice === "inherit" && saved === null && <p className="text-sm text-muted-foreground">Профиль уже использует настройки алгоритма.</p>}
        {error && <p role="alert" className="text-destructive">{error}</p>}
        <div className="flex justify-end gap-2">
          <Button type="button" variant="outline" disabled={busy} onClick={onClose}>Отмена</Button>
          <Button type="button" disabled={busy || !dirty || !state.data} onClick={() => { void submit(); }}>{busy ? "Сохранение…" : "Сохранить"}</Button>
        </div>
      </div>
    </DialogContent>
  </Dialog>;
}
