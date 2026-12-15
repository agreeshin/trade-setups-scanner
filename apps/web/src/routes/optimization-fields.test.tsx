import { useState } from "react";
import { cleanup, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, expect, it, vi } from "vitest";
import { OptimizationFields } from "./optimization-fields";
import { ANALYTICS_BASELINE, ANALYTICS_SEARCH_FIELDS, buildOptimizationSpec, initialDomains, initialScope } from "./optimization-form";
import type { Algorithm } from "./platform-controls";

afterEach(cleanup);

const mode = "Режим выдачи сигнала";
const frames = "Таймфреймы в порядке приоритета";
const modes = ["recognition", "breakout", "retest"];
const algorithm: Algorithm = {
  id: "triangles", version: "1", name: "Треугольники", description: "", enabled: false, studyDirections: ["short", "long"],
  params: { signalMode: "recognition", timeframes: ["15m", "1h"] },
  fields: [
    { key: "signalMode", pointer: "/signalMode", label: mode, unit: "", type: "enum", wireType: "string", options: modes,
      optionLabels: ["Распознавание", "Подтверждённый пробой", "Ретест"], optimization: { enabledByDefault: false, values: modes, maxChoices: 64 } },
    { key: "timeframes", pointer: "/timeframes", label: frames, unit: "", type: "timeframe_list", wireType: "array", ordered: true,
      options: ["1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"], uniqueItems: true, minItems: 1, maxItems: 12,
      optimization: { enabledByDefault: false, values: [["15m", "1h"]], maxChoices: 64 } },
  ],
};

function setup() {
  const submit = vi.fn();
  const scope = { ...initialScope(), from: "2026-10-01T00:00", to: "2026-10-02T00:00", symbols: "ABC" };
  const catalog = [{ id: 1, exchange: "test", category: "linear", symbol: "ABC", status: "Trading" }];
  const analytics = initialDomains(ANALYTICS_SEARCH_FIELDS, { ...ANALYTICS_BASELINE });
  function Form() {
    const [domains, setDomains] = useState(() => initialDomains(algorithm.fields, algorithm.params));
    return <form className="w-80" onSubmit={(event) => {
      event.preventDefault();
      submit(buildOptimizationSpec(algorithm, scope, catalog, domains, analytics));
    }}>
      <OptimizationFields algorithm={algorithm} scope={scope} onScopeChange={vi.fn()} catalog={catalog} ready disabled={false}
        algorithmDomains={domains} onAlgorithmDomainsChange={setDomains} analyticsDomains={analytics} onAnalyticsDomainsChange={vi.fn()} />
      <button type="submit">Проверить</button>
    </form>;
  }
  const { container } = render(<Form />);
  expect(container.textContent).not.toContain("undefined");
  return { user: userEvent.setup(), submit };
}

it("selects a labelled signal mode by keyboard and submits multiple wire values", async () => {
  const { user, submit } = setup();
  const select = screen.getByRole("combobox", { name: `Baseline: ${mode}` });
  expect(select.parentElement?.querySelector('[data-slot="select-value"]')).toHaveTextContent("Распознавание");
  select.focus();
  await user.keyboard("{Enter}{End}{Enter}");
  expect(select).toHaveValue("retest");
  const options = within(screen.getByRole("group", { name: `Значения: ${mode}` }));
  const breakout = options.getByRole("checkbox", { name: "Подтверждённый пробой" });
  expect(breakout).toBeDisabled();
  await user.click(screen.getByLabelText(`Подбирать: ${mode}`));
  await user.click(options.getByRole("button", { name: "Пояснение: Ретест" }));
  expect(screen.getByRole("tooltip")).toHaveTextContent("вернулась к пробитой границе");
  await user.keyboard("{Escape}");
  await user.click(breakout);
  expect(submit).not.toHaveBeenCalled();
  await user.click(screen.getByText("Проверить"));
  expect(submit).toHaveBeenCalledWith(expect.objectContaining({
    algorithmParams: { signalMode: "retest", timeframes: ["15m", "1h"] }, algorithmSearch: { signalMode: ["recognition", "retest"] },
  }));
});

it("edits independent priorities and submits both permutations without implicit submits", async () => {
  const { user, submit } = setup();
  const baseline = `Baseline: ${frames}`;
  const choices = `Значения: ${frames}`;
  const button = (name: string) => screen.getByRole("button", { name });
  expect(button(`${baseline}: 15m выше`)).toBeDisabled();
  button(`${baseline}: 1h выше`).focus();
  await user.keyboard("{Enter}");
  expect(within(screen.getByRole("group", { name: baseline })).getByText("1. 1h")).toBeVisible();
  await user.click(button(`${baseline}: удалить 15m`));
  expect(button(`${baseline}: удалить 1h`)).toBeDisabled();
  await user.click(button(`${baseline}: добавить 15m`));
  await user.click(screen.getByLabelText(`Подбирать: ${frames}`));
  await user.click(button(`Добавить: ${choices}`));
  const second = `${choices}, набор 2`;
  await user.click(button(`${second}: добавить 15m`));
  await user.click(button(`${second}: добавить 1h`));
  await user.click(button(`${second}: 15m ниже`));
  await user.click(button(`${second}: удалить 15m`));
  await user.click(button(`${second}: добавить 15m`));
  await user.click(button(`Добавить: ${choices}`));
  await user.click(button(`Удалить: ${choices}, набор 3`));
  expect(submit).not.toHaveBeenCalled();
  await user.click(screen.getByText("Проверить"));
  expect(submit).toHaveBeenCalledWith(expect.objectContaining({
    algorithmParams: { signalMode: "recognition", timeframes: ["1h", "15m"] },
    algorithmSearch: { timeframes: [["15m", "1h"], ["1h", "15m"]] },
  }));
});
