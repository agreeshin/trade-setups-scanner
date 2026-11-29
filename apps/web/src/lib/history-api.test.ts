import { afterEach, expect, it } from "vitest";
import { clearPendingHistoryCommand, PENDING_HISTORY_COMMAND_KEY, readPendingHistoryCommand, savePendingHistoryCommand } from "./history-api";

const request = { instrumentIds: [1, 2], fromUnix: 0, toUnix: 600, idempotencyKey: "history-test.1" };
afterEach(() => sessionStorage.clear());
it("persists one exact retry body, refuses replacement and clears only the matching ACK", () => {
  savePendingHistoryCommand(request);
  expect(readPendingHistoryCommand()).toEqual(request);
  savePendingHistoryCommand(request);
  expect(() => savePendingHistoryCommand({ ...request, idempotencyKey: "new" })).toThrow(/явно выберите новую/);
  clearPendingHistoryCommand("other-command");
  expect(readPendingHistoryCommand()).toEqual(request);
  clearPendingHistoryCommand(request.idempotencyKey);
  expect(readPendingHistoryCommand()).toBeNull();
});
it("bounds retained IDs and serialized metadata and does not silently discard corrupt pending identity", () => {
  expect(() => savePendingHistoryCommand({ ...request, instrumentIds: Array.from({ length: 1001 }, (_, i) => i + 1) })).toThrow(/повреждена/);
  sessionStorage.setItem(PENDING_HISTORY_COMMAND_KEY, "x".repeat(16385));
  expect(() => readPendingHistoryCommand()).toThrow(/размер/);
  sessionStorage.setItem(PENDING_HISTORY_COMMAND_KEY, "invalid-json");
  expect(() => readPendingHistoryCommand()).toThrow(/повреждена/);
  expect(sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY)).toBe("invalid-json");
  clearPendingHistoryCommand();
  expect(readPendingHistoryCommand()).toBeNull();
});
it("retains at most one bounded 1000-instrument command through repeated confirmation cycles", () => {
  const instrumentIds = Array.from({ length: 1000 }, (_, i) => 2147483647 - i);
  for (let i = 0; i < 20; i++) {
    const command = { ...request, instrumentIds, idempotencyKey: `history-${i}` };
    savePendingHistoryCommand(command);
    expect(sessionStorage.length).toBe(1);
    expect(sessionStorage.getItem(PENDING_HISTORY_COMMAND_KEY)!.length).toBeLessThan(16384);
    clearPendingHistoryCommand(command.idempotencyKey);
    expect(sessionStorage.length).toBe(0);
  }
});
