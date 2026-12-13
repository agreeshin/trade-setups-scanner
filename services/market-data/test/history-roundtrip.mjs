// Private socket pair inherited from the Rust node_history_page_roundtrip test.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { open } from "node:fs/promises";
import { createInterface } from "node:readline";
import { HistoryOwner } from "../src/aggregation/history-owner.ts";

const lines = createInterface({ input: process.stdin });
const replies = lines[Symbol.asyncIterator]();
async function request(...args) {
  process.stdout.write(JSON.stringify(args) + "\n");
  const reply = await replies.next();
  assert.ok(!reply.done);
  return JSON.parse(reply.value);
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

try {
  assert.equal(await owner.runPage(133 << 20, async () => {
    assert.equal(await request("work", current), true);
  }), true);
} finally {
  lines.close();
  process.stdin.destroy();
}
