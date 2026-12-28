/**
 * @qorkv/write-behind-buffer — Write-Behind (Write-Back) Coalescing Buffer
 *
 * Absorbs high-frequency writes (product views, inventory deltas, likes, telemetry)
 * in sub-millisecond memory + QorKV WAL, coalescing multiple updates to the same key
 * and flushing deduplicated batches to PostgreSQL/MySQL on interval or size threshold.
 */

export interface WriteBehindConfig<V> {
  /** Max coalesced keys before triggering an immediate batch flush (default: 100) */
  maxBatchSize?: number;
  /** Flush interval in milliseconds (default: 2000) */
  flushIntervalMs?: number;
  /** Optional merge function when the same key is written multiple times before flush (default: last-write-wins) */
  merge?: (prev: V, next: V) => V;
  /** Batch writer callback to persist coalesced entries to PostgreSQL/MySQL/etc. */
  onFlush: (batch: Array<{ key: string; value: V }>) => Promise<void>;
  /** Optional QorKV REST endpoint to durably mirror pending writes in WAL before flush */
  qorkv?: {
    endpoint: string;
    tenant: string;
    token: string;
    hashKey?: string;
  };
}

export class QorWriteBehindBuffer<V> {
  private readonly cfg: Required<Omit<WriteBehindConfig<V>, "qorkv">> &
    Pick<WriteBehindConfig<V>, "qorkv">;
  private readonly pending = new Map<string, V>();
  private timer: ReturnType<typeof setInterval> | null = null;
  private flushing = false;
  private totalWrites = 0;
  private totalFlushedKeys = 0;

  constructor(config: WriteBehindConfig<V>) {
    this.cfg = {
      maxBatchSize: 100,
      flushIntervalMs: 2000,
      merge: (_prev, next) => next,
      ...config,
    };
  }

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      void this.flush();
    }, this.cfg.flushIntervalMs);
  }

  async stop(): Promise<void> {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    await this.flush();
  }

  get stats() {
    return {
      pendingKeys: this.pending.size,
      totalWrites: this.totalWrites,
      totalFlushedKeys: this.totalFlushedKeys,
      coalescingRatio:
        this.totalFlushedKeys > 0
          ? Number((this.totalWrites / this.totalFlushedKeys).toFixed(2))
          : 1,
    };
  }

  /**
   * Buffers a write in O(1) RAM (and optionally durable QorKV WAL); coalesces duplicates.
   */
  async write(key: string, value: V): Promise<void> {
    this.totalWrites += 1;
    const prev = this.pending.get(key);
    const merged = prev !== undefined ? this.cfg.merge(prev, value) : value;
    this.pending.set(key, merged);

    if (this.cfg.qorkv) {
      const { endpoint, tenant, token, hashKey = "wb:pending" } = this.cfg.qorkv;
      void fetch(`${endpoint.replace(/\/$/, "")}/api/v1/cmd`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-QorKV-Tenant": tenant,
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify(["HSET", hashKey, key, JSON.stringify(merged)]),
      }).catch(() => undefined);
    }

    if (this.pending.size >= this.cfg.maxBatchSize) {
      await this.flush();
    }
  }

  /**
   * Flushes all coalesced entries in a single batch to the backing database.
   */
  async flush(): Promise<number> {
    if (this.flushing || this.pending.size === 0) return 0;
    this.flushing = true;

    const batch: Array<{ key: string; value: V }> = [];
    for (const [key, value] of this.pending.entries()) {
      batch.push({ key, value });
    }
    this.pending.clear();

    try {
      await this.cfg.onFlush(batch);
      this.totalFlushedKeys += batch.length;
      if (this.cfg.qorkv && batch.length > 0) {
        const { endpoint, tenant, token, hashKey = "wb:pending" } = this.cfg.qorkv;
        void fetch(`${endpoint.replace(/\/$/, "")}/api/v1/cmd`, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "X-QorKV-Tenant": tenant,
            Authorization: `Bearer ${token}`,
          },
          body: JSON.stringify(["HDEL", hashKey, ...batch.map((b) => b.key)]),
        }).catch(() => undefined);
      }
      return batch.length;
    } catch (err) {
      // Re-queue failed batch so no writes are lost
      for (const item of batch) {
        const current = this.pending.get(item.key);
        this.pending.set(
          item.key,
          current !== undefined ? this.cfg.merge(item.value, current) : item.value,
        );
      }
      throw err;
    } finally {
      this.flushing = false;
    }
  }
}
