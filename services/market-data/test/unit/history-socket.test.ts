import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { HistoryAckLost } from "../../src/aggregation/history-owner.js";
import { historySocket } from "../../src/aggregation/history-socket.js";

it("rejects malformed or incomplete replies and recovers after timeout", async () => {
  const dir = await mkdtemp(join(tmpdir(), "history-"));
  const address = join(dir, "socket");
  const max = ((1n << 128n) - 1n).toString();
  const replies = ["123\n", `"${1n << 128n}"\n`, '"true"\n', "null\n", "x".repeat(257), "true", undefined, `"${max}"\n`];
  const server = createServer((socket) => {
    socket.once("data", () => {
      const reply = replies.shift();
      if (reply !== undefined) socket.end(reply);
    });
  });
  try {
    server.listen(address);
    await once(server, "listening");
    const io = historySocket(address, join(dir, "lock"), 300);
    await expect(io.epoch()).rejects.toThrow("Invalid history epoch");
    await expect(io.epoch()).rejects.toThrow("Invalid history epoch");
    await expect(io.reserve("1", 1, 1)).rejects.toThrow("Invalid history decision");
    expect(await io.rotate("1")).toBeUndefined();
    await expect(io.epoch()).rejects.toThrow("Oversized");
    await expect(io.release("1", 1)).rejects.toBeInstanceOf(HistoryAckLost);
    await expect(io.epoch()).rejects.toThrow("timeout");
    expect(await io.epoch()).toBe(max);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(dir, { recursive: true, force: true });
  }
});
