import type { ChartSetupContext } from "../src/lib/chart-setup-context";

export function chartSetupContextFixture(setupId = 41): ChartSetupContext {
  const anchor = 1_796_040_000;
  return { version: 1, setupId, instrument: { instrumentId: 2, exchange: "other", category: "linear", symbol: "ETHUSDT" }, signalAt: anchor - 50 * 300 + 37,
    algorithm: { id: "price_volume_spike", version: "saved-v1", params: { savedThreshold: "0.00007421", enabled: false } },
    view: { status: "available", value: { timeframe: "5m", from: anchor - 60 * 300, to: anchor - 40 * 300 } },
    recommendation: { status: "available", value: { direction: "short", tpPct: "14.0000", note: "<script>saved only</script>" } },
    outcome: { status: "available", value: { status: "tp", closeAt: anchor - 42 * 300 + 13, closePrice: "0.00007421", riskReturn: 2 } },
    causes: { status: "available", value: [{ id: "pivot-1", label: "Сохранённый экстремум", anchorAt: anchor - 52 * 300, availableAt: anchor - 50 * 300, price: "115.12345678", indicator: { id: "pivot-high-ray", version: 1, params: { leftMinutes: 5, rightMinutes: 5 } } }] } };
}
