import { expect, it, vi } from "vitest";
import { HistoryAckLost, HistoryOwner, type HistoryHandshake } from "../../src/aggregation/history-owner.js";

function fixture() {
  const unlock = vi.fn(async () => {});
  const io = {
    epoch: vi.fn<HistoryHandshake["epoch"]>().mockResolvedValue("initial"),
    rotate: vi.fn<HistoryHandshake["rotate"]>().mockResolvedValue("next"),
    tryLock: vi.fn<HistoryHandshake["tryLock"]>().mockResolvedValue(unlock),
    sync: vi.fn<HistoryHandshake["sync"]>().mockResolvedValue(true),
    reserve: vi.fn<HistoryHandshake["reserve"]>().mockResolvedValue(true),
    release: vi.fn<HistoryHandshake["release"]>().mockResolvedValue(true),
  };
  return { owner: new HistoryOwner(io), io, unlock };
}

it("retries only the lost ACK, not the page, and holds memory until work settles", async () => {
  const { owner, io, unlock } = fixture();
  io.reserve.mockRejectedValueOnce(new HistoryAckLost());
  io.release.mockRejectedValueOnce(new HistoryAckLost());
  const work = vi.fn(async () => {
    expect(await owner.runPage(1, async () => {})).toBe(false);
    expect(io.release).not.toHaveBeenCalled();
    expect(unlock).not.toHaveBeenCalled();
  });
  expect(await owner.runPage(1024, work)).toBe(true);
  expect(work).toHaveBeenCalledTimes(1);
  expect(io.reserve.mock.calls).toEqual([["next", 1, 1024], ["next", 1, 1024]]);
  expect(io.release.mock.calls).toEqual([["next", 1], ["next", 1]]);
  expect(io.release).toHaveBeenCalledBefore(unlock);
});

it("does not start a rejected or unconfirmed page", async () => {
  const { owner, io, unlock } = fixture();
  const work = vi.fn(async () => {});
  io.reserve.mockResolvedValueOnce(false).mockRejectedValue(new HistoryAckLost());
  expect(await owner.runPage(1, work)).toBe(false);
  await expect(owner.runPage(1, work)).rejects.toBeInstanceOf(HistoryAckLost);
  expect(io.reserve).toHaveBeenCalledTimes(3);
  expect(work).not.toHaveBeenCalled();
  expect(io.release).not.toHaveBeenCalled();
  expect(unlock).toHaveBeenCalledTimes(2);
});

it.each([false, true])("reconciles completed work under lock after restart (lost ACK: %s)", async (lost) => {
  const { owner, io, unlock } = fixture();
  const work = vi.fn(async () => {
    io.epoch.mockResolvedValue("restarted");
    if (lost) io.release.mockRejectedValue(new HistoryAckLost());
    else io.release.mockResolvedValue(false);
    io.sync.mockRejectedValueOnce(new HistoryAckLost()).mockImplementation(async () => {
      expect(unlock).not.toHaveBeenCalled();
      return true;
    });
  });
  expect(await owner.runPage(1024, work)).toBe(true);
  expect(io.sync.mock.calls).toEqual([["next", 0, null], ["restarted", 1, null], ["restarted", 1, null]]);
  expect(io.reserve).toHaveBeenCalledTimes(1);
  expect(work).toHaveBeenCalledTimes(1);
  expect(unlock).toHaveBeenCalledTimes(1);
});

it("does not report success when the new dispatcher rejects reconciliation", async () => {
  const { owner, io, unlock } = fixture();
  io.release.mockResolvedValue(false);
  await expect(owner.runPage(1, async () => {
    io.epoch.mockResolvedValue("restarted");
    io.sync.mockResolvedValue(false);
  })).rejects.toThrow("release not confirmed");
  expect(unlock).toHaveBeenCalledTimes(1);
});

it("releases failed work and distinguishes failed cleanup from refused admission", async () => {
  const { owner, io, unlock } = fixture();
  await expect(owner.runPage(1, async () => { throw new Error("cancelled"); })).rejects.toThrow("cancelled");
  expect(io.release).toHaveBeenCalledTimes(1);
  io.epoch.mockResolvedValue("next");
  io.release.mockResolvedValueOnce(false);
  await expect(owner.runPage(1, async () => {})).rejects.toThrow("release not confirmed");
  expect(unlock).toHaveBeenCalledTimes(2);
  const workError = new Error("page failed");
  const releaseError = new Error("release failed");
  io.release.mockRejectedValueOnce(releaseError);
  await expect(owner.runPage(1, async () => { throw workError; }))
    .rejects.toMatchObject({ errors: [workError, releaseError] });
});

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
