export const DEFAULT_TRADE_HORIZON_MINUTES = 10_080;
export const MAX_TRADE_HORIZON_MINUTES = 129_600;

export function parseTradeHorizonMinutes(raw: string): number | null {
  const value = Number(raw);
  if (!raw.trim() || !Number.isSafeInteger(value) || value < 1 || value > MAX_TRADE_HORIZON_MINUTES) return null;
  return value;
}

export function tradeHorizonError(raw: string): string | null {
  return parseTradeHorizonMinutes(raw) === null
    ? `Горизонт сделки: требуется целое число от 1 до ${MAX_TRADE_HORIZON_MINUTES}.`
    : null;
}
