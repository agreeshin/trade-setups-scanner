import { expect, it, vi } from "vitest";
import { HistoryOwner, type HistoryHandshake } from "../../src/aggregation/history-owner.js";

function fixture() {
  const unlock = vi.fn(async () => {});
  const io = {
    epoch: vi.fn<HistoryHandshake["epoch"]>().mockResolvedValue("initial"),
    rotate: vi.fn<HistoryHandshake["rotate"]>().mockResolvedValue("next"),
    tryLock: vi.fn<HistoryHandshake["tryLock"]>().mockResolvedValue(unlock),
    sync: vi.fn<HistoryHandshake["sync"]>().mockResolvedValue(true),
  };
  return { owner: new HistoryOwner(io), io, unlock };
}

it("does not run history on lost rotation, contention or stale sync", async () => {
  const { owner, io, unlock } = fixture();
  const work = vi.fn(async () => {});
  io.rotate.mockRejectedValueOnce(new Error("lost ACK"));
  await expect(owner.run(work)).rejects.toThrow("lost ACK");
  expect(io.tryLock).not.toHaveBeenCalled();
  io.epoch.mockResolvedValue("updated");
  io.tryLock.mockResolvedValueOnce(undefined);
  expect(await owner.run(work)).toBe(false);
  expect(io.rotate).toHaveBeenLastCalledWith("updated");
  expect(io.sync).not.toHaveBeenCalled();
  io.sync.mockResolvedValueOnce(false).mockRejectedValueOnce(new Error("lost sync"));
  expect(await owner.run(work)).toBe(false);
  await expect(owner.run(work)).rejects.toThrow("lost sync");
  expect(unlock).toHaveBeenCalledTimes(2);
  expect(work).not.toHaveBeenCalled();
  expect(await owner.run(work)).toBe(true);
  expect(io.rotate).toHaveBeenCalledBefore(io.tryLock);
  expect(io.tryLock).toHaveBeenCalledBefore(io.sync);
  expect(io.sync).toHaveBeenCalledWith("next", 0, null);
  expect(work).toHaveBeenCalledTimes(1);
});

it("retains ownership across dispatcher restart and a lost reconciliation ACK", async () => {
  const { owner, io, unlock } = fixture();
  await expect(owner.run(async (epoch, reconcile) => {
    expect(epoch).toBe("next");
    expect(await owner.run(async () => {})).toBe(false);
    io.epoch.mockResolvedValue("restarted");
    io.sync.mockRejectedValueOnce(new Error("lost ACK"));
    await expect(reconcile(7, 16 << 20)).rejects.toThrow("lost ACK");
    expect(await reconcile(7, 16 << 20)).toBe("restarted");
    expect(io.sync).toHaveBeenLastCalledWith("restarted", 7, 16 << 20);
    expect(io.rotate).toHaveBeenCalledTimes(1);
    expect(io.tryLock).toHaveBeenCalledTimes(1);
    expect(unlock).not.toHaveBeenCalled();
    throw new Error("worker stopped");
  })).rejects.toThrow("worker stopped");
  expect(unlock).toHaveBeenCalledTimes(1);
});
