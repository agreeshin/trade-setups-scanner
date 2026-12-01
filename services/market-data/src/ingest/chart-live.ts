import { randomUUID } from "node:crypto";
import { validateBar, type KlineBar } from "./bybit.js";

export interface LiveUpdate { bar: KlineBar; confirmed: boolean; sourceAtMs: number }
export interface LiveMinute {
  openAt: number; closeAt: number; open: string; high: string; low: string; close: string;
  volume: string; turnover: string; confirmed: boolean; sourceAtMs: number; receivedAtMs: number;
}
interface View {
  id: number; symbol: string; expiresAt: number; connected: boolean; revision: number;
  closedThrough: number; minutes: Map<number, LiveMinute>;
}
const MINUTE = 60_000;
export const LIVE_VIEW_TTL_MS = 30_000;
export const LIVE_MAX_VIEWS = 64;

function decimal(value: string): bigint {
  const [whole, fraction = ""] = value.split(".");
  return BigInt(whole! + fraction.padEnd(128, "0"));
}

/** Display-only state. No storage/aggregation imports or persistent writer.
 * Owns <=64 leased instruments x10 minute values, <=128 chars per decimal.
 * Active expiry (not lazy TTL) releases forgotten views; close releases timer.
 */
export class ChartLiveHub {
  readonly epoch = randomUUID();
  private readonly views = new Map<number, View>();
  private readonly sweep: ReturnType<typeof setInterval>;
  private active = false;
  constructor(private readonly now: () => number = Date.now) {
    this.sweep = setInterval(() => { this.expire(); }, 1000);
    this.sweep.unref();
  }
  setActive(active: boolean): void {
    this.active = active;
    if (!active) for (const view of this.views.values()) { view.connected = false; view.revision++; }
  }
  has(id: number): boolean { this.expire(); return this.views.has(id); }
  lease(id: number, symbol: string): boolean {
    this.expire();
    const old = this.views.get(id);
    if (old) { old.expiresAt = this.now() + LIVE_VIEW_TTL_MS; return true; }
    if (this.views.size >= LIVE_MAX_VIEWS) return false;
    this.views.set(id, { id, symbol, expiresAt: this.now() + LIVE_VIEW_TTL_MS,
      connected: false, revision: 0, closedThrough: -1, minutes: new Map() });
    return true;
  }
  symbols(): string[] { this.expire(); return [...this.views.values()].map((view) => view.symbol); }
  connection(symbols: readonly string[], connected: boolean): void {
    // ACK alone does not make an old cached candle fresh after reconnect.
    if (connected) return;
    const selected = new Set(symbols);
    for (const view of this.views.values()) if (selected.has(view.symbol) && view.connected !== connected) {
      view.connected = connected; view.revision++;
    }
  }
  update(symbol: string, update: LiveUpdate): boolean {
    const now = this.now(), { bar, confirmed, sourceAtMs } = update;
    validateBar(bar);
    const openAt = bar.openTime.getTime() / 1000;
    if (!Number.isSafeInteger(sourceAtMs) || sourceAtMs < openAt * 1000 || sourceAtMs > now + 5000
      || openAt < 0 || openAt * 1000 > now || openAt * 1000 < Math.floor(now / MINUTE) * MINUTE - 9 * MINUTE
      || (confirmed && (openAt + 60) * 1000 > now)
      || decimal(bar.high) < decimal(bar.low) || decimal(bar.high) < decimal(bar.open) || decimal(bar.high) < decimal(bar.close)
      || decimal(bar.low) > decimal(bar.open) || decimal(bar.low) > decimal(bar.close)) return false;
    for (const view of this.views.values()) if (view.symbol === symbol && view.expiresAt > now) {
      const previous = view.minutes.get(openAt);
      if ((!confirmed && openAt <= view.closedThrough) || previous?.confirmed
        || (!confirmed && view.minutes.size > 0 && openAt < Math.max(...view.minutes.keys()))
        || (previous && (sourceAtMs < previous.sourceAtMs || (sourceAtMs === previous.sourceAtMs && !confirmed)))) return false;
      if (previous && (decimal(bar.open) !== decimal(previous.open)
        || decimal(bar.volume) < decimal(previous.volume) || decimal(bar.quoteTurnover) < decimal(previous.turnover)
        || decimal(bar.high) < decimal(previous.high) || decimal(bar.low) > decimal(previous.low))) return false;
      view.minutes.set(openAt, { openAt, closeAt: openAt + 60, open: bar.open, high: bar.high, low: bar.low,
        close: bar.close, volume: bar.volume, turnover: bar.quoteTurnover, confirmed, sourceAtMs, receivedAtMs: now });
      if (confirmed) view.closedThrough = Math.max(view.closedThrough, openAt);
      view.connected = true; view.revision++;
      this.prune(view);
    }
    return true;
  }
  snapshot(id: number) {
    this.expire();
    const view = this.views.get(id);
    if (view) view.expiresAt = this.now() + LIVE_VIEW_TTL_MS;
    const minutes = view ? [...view.minutes.values()].sort((a, b) => a.openAt - b.openAt).map((row) => ({ ...row })) : [];
    const latest = minutes.at(-1), now = this.now();
    const status = !this.active ? "unavailable" : !latest ? "unavailable"
      : !view?.connected || now - latest.receivedAtMs > 90_000 || latest.openAt * 1000 < Math.floor(now / MINUTE) * MINUTE - MINUTE ? "stale" : "fresh";
    const reason = !this.active ? "ingest_disabled" : !latest ? "waiting_source"
      : !view?.connected ? "source_disconnected" : status === "stale" ? "no_recent_update" : null;
    return { version: 1 as const, instrumentId: id, epoch: this.epoch, revision: String(view?.revision ?? 0),
      status, reason, checkedAtMs: now, minutes };
  }
  diagnostics() { return { views: this.views.size, minutes: [...this.views.values()].reduce((n, view) => n + view.minutes.size, 0) }; }
  expire(): void {
    for (const [id, view] of this.views) {
      if (view.expiresAt <= this.now()) this.views.delete(id);
      else this.prune(view);
    }
  }
  private prune(view: View): void {
    const floor = Math.floor(this.now() / MINUTE) * 60 - 9 * 60;
    for (const at of view.minutes.keys()) if (at < floor) view.minutes.delete(at);
    while (view.minutes.size > 10) view.minutes.delete(Math.min(...view.minutes.keys()));
  }
  close(): void { clearInterval(this.sweep); this.active = false; this.views.clear(); }
}
