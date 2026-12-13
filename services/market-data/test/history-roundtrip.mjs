// Private Unix listener created by the Rust node_history_page_roundtrip test.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { open } from "node:fs/promises";
import { createConnection } from "node:net";
import { HistoryOwner } from "../src/aggregation/history-owner.ts";

async function request(...args) {
  const socket = createConnection(process.argv[3]);
  const timer = setTimeout(() => socket.destroy(new Error("history request timeout")), 3000);
  try {
    socket.write(JSON.stringify(args) + "\n");
    let reply = "";
    for await (const chunk of socket) {
      assert.ok(reply.length + chunk.length <= 256);
      reply += chunk.toString("utf8");
    }
    assert.ok(reply.endsWith("\n"));
    return JSON.parse(reply);
  } finally {
    clearTimeout(timer);
    socket.destroy();
  }
}

let current;
const owner = new HistoryOwner({
  epoch: () => request("epoch"),
  rotate: async (epoch) => {
    current = await request("rotate", epoch);
    return current;
  },
  async tryLock() {
    const file = await open(process.argv[2], "r");
    try {
      const child = spawn("flock", ["-n", "3"], { stdio: ["ignore", "ignore", "inherit", file.fd] });
      const [code] = await once(child, "exit");
      assert.equal(code, 0);
      return () => file.close();
    } catch (error) {
      await file.close();
      throw error;
    }
  },
  sync: (...args) => request("sync", ...args),
  reserve: (...args) => request("reserve", ...args),
  release: (...args) => request("release", ...args),
});

assert.equal(await owner.runPage(133 << 20, async () => {
  assert.equal(await request("epoch"), current);
}), true);
