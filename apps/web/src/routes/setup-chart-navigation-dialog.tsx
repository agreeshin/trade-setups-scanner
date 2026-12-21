import { useEffect, useRef, useState } from "react";
import { useNavigate } from "react-router";
import { Alert } from "../components/ui/alert";
import { Button } from "../components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "../components/ui/dialog";
import { Field } from "../components/ui/field";
import { Select } from "../components/ui/select";
import { CHART_TIMEFRAMES, type ChartTimeframe } from "../lib/chart-api";
import {
  readStoredSetupChartTimeframe,
  resolveSetupChartInstrument,
  setupChartPath,
  setupChartWindow,
  storeSetupChartTimeframe,
  type SetupChartNavigationTarget,
} from "../lib/setup-chart-navigation";
import { useRouteActive } from "./route-active";

type NavigationState = { kind: "idle" } | { kind: "loading" } | { kind: "error"; message: string };

export function SetupChartNavigationDialog({ target, onClose, restoreFocus }: {
  target: SetupChartNavigationTarget;
  onClose: () => void;
  restoreFocus?: () => void;
}) {
  const active = useRouteActive();
  const navigate = useNavigate();
  const [timeframe, setTimeframe] = useState<ChartTimeframe>(() => readStoredSetupChartTimeframe());
  const [state, setState] = useState<NavigationState>({ kind: "idle" });
  const request = useRef<AbortController | null>(null);

  useEffect(() => () => request.current?.abort(), []);

  const close = () => {
    request.current?.abort();
    request.current = null;
    onClose();
  };

  const chooseTimeframe = (next: ChartTimeframe) => {
    setTimeframe(next);
    storeSetupChartTimeframe(next);
  };

  const openChart = async () => {
    if (state.kind === "loading") return;
    const controller = new AbortController();
    request.current = controller;
    setState({ kind: "loading" });
    try {
      const instrument = await resolveSetupChartInstrument(target, controller.signal);
      if (controller.signal.aborted) return;
      void navigate(setupChartPath(instrument.id, timeframe, setupChartWindow(target.atUnix, timeframe)));
    } catch (error) {
      if (controller.signal.aborted) return;
      setState({ kind: "error", message: error instanceof Error ? error.message : "Не удалось открыть график." });
    } finally {
      if (request.current === controller) request.current = null;
    }
  };

  return <Dialog open={active} onOpenChange={(open) => { if (!open) close(); }}>
    <DialogContent className="max-w-md" onCloseAutoFocus={(event) => { event.preventDefault(); if (active) restoreFocus?.(); }}>
      <DialogHeader>
        <DialogTitle>Переход к графику {target.symbol}</DialogTitle>
        <DialogDescription>Выберите таймфрейм. Общая страница «График» откроется с моментом сетапа по центру окна.</DialogDescription>
      </DialogHeader>
      <Field label="Таймфрейм">{(control) => <Select {...control} value={timeframe} onChange={(event) => chooseTimeframe(event.target.value as ChartTimeframe)}>
        {CHART_TIMEFRAMES.map((value) => <option key={value} value={value}>{value}</option>)}
      </Select>}</Field>
      {state.kind === "loading" && <p role="status">Поиск инструмента и подготовка окна…</p>}
      {state.kind === "error" && <Alert role="alert" variant="destructive">{state.message}</Alert>}
      <div className="flex justify-end gap-2">
        <Button type="button" variant="outline" onClick={close}>Отмена</Button>
        <Button type="button" disabled={state.kind === "loading"} onClick={() => { void openChart(); }}>Перейти</Button>
      </div>
    </DialogContent>
  </Dialog>;
}
