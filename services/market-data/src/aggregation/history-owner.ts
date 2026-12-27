export interface HistoryHandshake {
  epoch(): Promise<string>;
  rotate(observed: string): Promise<string | undefined>;
  tryLock(): Promise<(() => Promise<void>) | undefined>;
  sync(epoch: string, sequence: number, activeBytes: number | null): Promise<boolean>;
  reserve(epoch: string, sequence: number, bytes: number): Promise<boolean>;
  release(epoch: string, sequence: number): Promise<boolean>;
}

export class HistoryAckLost extends Error {}

async function confirmed(request: () => Promise<boolean>) {
  try {
    return await request();
  } catch (error) {
    if (!(error instanceof HistoryAckLost)) throw error;
    return request();
  }
}

// Epochs are opaque: the Rust u128 must never round-trip through a JS number.
export class HistoryOwner {
  private busy = false;

  constructor(private readonly io: HistoryHandshake) {}

  get isBusy(): boolean { return this.busy; }

  private async releasePage(epoch: string) {
    try {
      if (await confirmed(() => this.io.release(epoch, 1))) return;
    } catch (error) {
      if (!(error instanceof HistoryAckLost)) throw error;
    }
    // Work has settled and we still hold the lock. A restarted dispatcher
    // starts unknown, so reconcile directly to idle without replaying work.
    const current = await this.io.epoch();
    if (!current || current === epoch || !await confirmed(() => this.io.sync(current, 1, null))) {
      throw new Error("History page release not confirmed");
    }
  }

  // One page per ownership scope: sync starts at zero in a newly fenced epoch.
  async runPage(bytes: number, work: () => Promise<void>): Promise<boolean> {
    if (!Number.isSafeInteger(bytes) || bytes < 1 || bytes > (149 << 20)) {
      throw new RangeError("Invalid history page size");
    }
    let admitted = false;
    await this.run(async (epoch) => {
      admitted = await confirmed(() => this.io.reserve(epoch, 1, bytes));
      if (!admitted) return;
      let failure: { cause: unknown } | undefined;
      try {
        await work();
      } catch (cause) {
        failure = { cause };
      }
      try {
        await this.releasePage(epoch);
      } catch (error) {
        if (failure) throw new AggregateError([failure.cause, error], "History page and release failed", { cause: error });
        throw error;
      }
      if (failure) throw failure.cause;
    });
    return admitted;
  }

  /** One non-blocking admission attempt. Only the history lane awaits this scope. */
  async run(work: (epoch: string, reconcile: (sequence: number, activeBytes: number | null) => Promise<string | undefined>) => Promise<void>): Promise<boolean> {
    if (this.busy) return false;
    this.busy = true;
    try {
      const epoch = await this.io.rotate(await this.io.epoch());
      if (!epoch) return false;
      const unlock = await this.io.tryLock();
      if (!unlock) return false;
      try {
        if (!await this.io.sync(epoch, 0, null)) return false;
        // A surviving worker already owns the lock required for rotation.
        // Reconcile under that lock; never rotate or release it on a lost ACK.
        await work(epoch, async (sequence, activeBytes) => {
          const current = await this.io.epoch();
          return await this.io.sync(current, sequence, activeBytes) ? current : undefined;
        });
        return true;
      } finally {
        await unlock();
      }
    } finally {
      this.busy = false;
    }
  }
}
