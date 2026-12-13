export interface HistoryHandshake {
  epoch(): Promise<string>;
  rotate(observed: string): Promise<string | undefined>;
  tryLock(): Promise<(() => Promise<void>) | undefined>;
  sync(epoch: string, sequence: number, activeBytes: number | null): Promise<boolean>;
}

// Epochs are opaque: the Rust u128 must never round-trip through a JS number.
export class HistoryOwner {
  private busy = false;

  constructor(private readonly io: HistoryHandshake) {}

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
