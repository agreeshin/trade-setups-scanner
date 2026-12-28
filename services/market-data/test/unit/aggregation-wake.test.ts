import { expect, it, vi } from "vitest";
import { AggregationWorker } from "../../src/aggregation/runtime.js";
import { DEFAULT_AGGREGATION_LIMITS } from "../../src/aggregation/storage.js";

it("coalesces commits racing an empty claim, keeps timer fallback and drops pending wakes on stop", async () => {
  vi.useFakeTimers();
  const worker = new AggregationWorker({} as ConstructorParameters<typeof AggregationWorker>[0],
    DEFAULT_AGGREGATION_LIMITS, undefined, undefined, { liveOnly: true });
  const claim = vi.spyOn(worker as unknown as { claim(): Promise<undefined> }, "claim").mockResolvedValue(undefined);
  try {
    expect(worker.wakeFresh()).toBe(false);
    worker.start();
    expect(worker.wakeFresh()).toBe(true);
    for (let n = 0; n < 848; n++) expect(worker.wakeFresh()).toBe(false);
    expect(claim).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(0);
    expect(claim).toHaveBeenCalledTimes(2);
    expect(worker.wakeFresh()).toBe(false);
    await vi.advanceTimersByTimeAsync(DEFAULT_AGGREGATION_LIMITS.tickMs);
    expect(claim).toHaveBeenCalledTimes(3);
    expect(worker.wakeFresh()).toBe(true);
    expect(claim).toHaveBeenCalledTimes(4);
    await vi.advanceTimersByTimeAsync(0);
    vi.advanceTimersByTime(DEFAULT_AGGREGATION_LIMITS.tickMs);
    expect(worker.wakeFresh()).toBe(true);
    await worker.stop();
    expect(worker.wakeFresh()).toBe(false);
    await vi.advanceTimersByTimeAsync(DEFAULT_AGGREGATION_LIMITS.tickMs);
    expect(claim).toHaveBeenCalledTimes(5);
  } finally {
    await worker.stop();
    vi.useRealTimers();
  }
});
