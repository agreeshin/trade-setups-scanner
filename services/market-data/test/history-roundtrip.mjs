import assert from "node:assert/strict";
import { HistoryOwner } from "../src/aggregation/history-owner.ts";
import { historySocket } from "../src/aggregation/history-socket.ts";

const io = historySocket(process.argv[3], process.argv[2]);
let current;
const owner = new HistoryOwner({
  ...io,
  async rotate(epoch) {
    current = await io.rotate(epoch);
    return current;
  },
});
assert.equal(await owner.runPage(133 << 20, async () => {
  assert.equal(await io.tryLock(), undefined);
  assert.equal(await io.epoch(), current);
}), true);
const unlock = await io.tryLock();
assert.ok(unlock);
await unlock();
