import { spawn } from "node:child_process";
import { once } from "node:events";
import { open } from "node:fs/promises";
import { createConnection } from "node:net";
import { isAbsolute, join } from "node:path";
import { HistoryAckLost, HistoryOwner, type HistoryHandshake } from "./history-owner.js";

export function configuredHistoryOwner(directory: string | undefined) {
  if (!directory) return undefined;
  if (!isAbsolute(directory)) throw new Error("HISTORY_DISPATCH_DIR must be absolute");
  return new HistoryOwner(historySocket(join(directory, "dispatcher.sock"), join(directory, "owner")));
}

function epochId(value: unknown): string {
  if (typeof value !== "string" || !/^(0|[1-9]\d{0,38})$/.test(value) || BigInt(value) >= (1n << 128n)) {
    throw new Error("Invalid history epoch");
  }
  return value;
}

export function historySocket(address: string, lockPath: string, timeoutMs = 3000): HistoryHandshake {
  async function request(...args: unknown[]): Promise<unknown> {
    const socket = createConnection({ path: address });
    const timer = setTimeout(() => socket.destroy(new HistoryAckLost("History request timeout")), timeoutMs);
    try {
      socket.write(JSON.stringify(args) + "\n");
      let reply = "";
      for await (const chunk of socket) {
        if (reply.length + chunk.length > 256) throw new Error("Oversized history reply");
        reply += chunk.toString("latin1");
      }
      if (!reply.endsWith("\n")) throw new HistoryAckLost("Incomplete history reply");
      return JSON.parse(reply);
    } finally {
      clearTimeout(timer);
      socket.destroy();
    }
  }

  async function decision(...args: unknown[]) {
    const reply = await request(...args);
    if (typeof reply !== "boolean") throw new Error("Invalid history decision");
    return reply;
  }

  async function tryLock() {
    const file = await open(lockPath, "r");
    let held = false;
    try {
      // Alpine's BusyBox flock has no -E; util-linux flock also returns 1
      // when the non-blocking lock is already held.
      const child = spawn("flock", ["-n", "3"], { stdio: ["ignore", "ignore", "inherit", file.fd], timeout: timeoutMs });
      const [code] = await once(child, "exit");
      if (code === 1) return undefined;
      if (code !== 0) throw new Error(`History flock failed: ${code}`);
      held = true;
      return () => file.close();
    } finally {
      if (!held) await file.close();
    }
  }

  return {
    epoch: async () => epochId(await request("epoch")),
    rotate: async (epoch) => {
      const value = await request("rotate", epoch);
      return value === null ? undefined : epochId(value);
    },
    tryLock,
    sync: (...args) => decision("sync", ...args),
    reserve: (...args) => decision("reserve", ...args),
    release: (...args) => decision("release", ...args),
  };
}
