/**
 * @qorkv/singleflight-swr — Zero-Dependency Cache Stampede & SWR Plugin for QorKV
 *
 * Prevents thundering-herd DB overload on hot cache expirations:
 * 1. Coalesces concurrent in-process misses for the same key into 1 origin fetch.
 * 2. Coordinates cross-node refreshes using QorKV's monotonic `QOR.LOCK.ACQUIRE`.
 * 3. Serves stale payloads in <1 ms while refreshing asynchronously (SWR).
 */

export interface SingleflightConfig {
  endpoint: string; // e.g. "http://127.0.0.1:9121"
  tenant: string;
  token: string;
  keyPrefix?: string;
}

export interface SwrOptions {
  /** Freshness window in seconds before background SWR refresh triggers */
  freshTtlSeconds: number;
  /** Total time (seconds) stale value stays servable while refreshing */
  staleTtlSeconds: number;
  /** Distributed lock TTL in milliseconds during origin recomputation */
  lockTtlMs?: number;
}

export interface SwrEnvelope<T> {
  value: T;
  freshUntil: number;
  storedAt: number;
}

export interface SwrResult<T> {
  value: T;
  status: "HIT_FRESH" | "HIT_STALE_REVALIDATING" | "MISS_COMPUTED" | "COALESCED";
  latencyMs: number;
}

export class QorSingleflightSWR {
  private readonly cfg: Required<SingleflightConfig>;
  private readonly inFlight = new Map<string, Promise<unknown>>();

  constructor(config: SingleflightConfig) {
    this.cfg = {
      keyPrefix: "swr:",
      ...config,
    };
  }

  private async cmd<T = unknown>(args: (string | number)[]): Promise<T> {
    const res = await fetch(`${this.cfg.endpoint.replace(/\/$/, "")}/api/v1/cmd`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-QorKV-Tenant": this.cfg.tenant,
        Authorization: `Bearer ${this.cfg.token}`,
      },
      body: JSON.stringify(args),
    });
    if (!res.ok) {
      throw new Error(`QorKV REST error (${res.status}): ${await res.text()}`);
    }
    const data = (await res.json()) as { result: T };
    return data.result;
  }

  /**
   * Fetch key with Singleflight coalescing + Stale-While-Revalidate.
   */
  async getOrCompute<T>(
    key: string,
    compute: () => Promise<T>,
    opts: SwrOptions,
  ): Promise<SwrResult<T>> {
    const started = performance.now();
    const fullKey = `${this.cfg.keyPrefix}${key}`;
    const raw = await this.cmd<string | null>(["GET", fullKey]);

    if (raw) {
      try {
        const env = JSON.parse(raw) as SwrEnvelope<T>;
        const now = Date.now();
        if (now <= env.freshUntil) {
          return {
            value: env.value,
            status: "HIT_FRESH",
            latencyMs: Number((performance.now() - started).toFixed(2)),
          };
        }
        // Stale but still within stale window: return immediately & refresh in background
        void this.revalidateDistributed(fullKey, compute, opts);
        return {
          value: env.value,
          status: "HIT_STALE_REVALIDATING",
          latencyMs: Number((performance.now() - started).toFixed(2)),
        };
      } catch {
        // Corrupt entry: fall through to recompute
      }
    }

    // In-process Singleflight deduplication
    const existing = this.inFlight.get(fullKey) as Promise<T> | undefined;
    if (existing) {
      const value = await existing;
      return {
        value,
        status: "COALESCED",
        latencyMs: Number((performance.now() - started).toFixed(2)),
      };
    }

    const work = this.computeAndStore(fullKey, compute, opts);
    this.inFlight.set(fullKey, work);
    try {
      const value = await work;
      return {
        value,
        status: "MISS_COMPUTED",
        latencyMs: Number((performance.now() - started).toFixed(2)),
      };
    } finally {
      this.inFlight.delete(fullKey);
    }
  }

  private async computeAndStore<T>(
    fullKey: string,
    compute: () => Promise<T>,
    opts: SwrOptions,
  ): Promise<T> {
    const value = await compute();
    const now = Date.now();
    const envelope: SwrEnvelope<T> = {
      value,
      storedAt: now,
      freshUntil: now + opts.freshTtlSeconds * 1000,
    };
    const totalTtl = Math.max(opts.freshTtlSeconds, opts.staleTtlSeconds);
    await this.cmd(["SET", fullKey, JSON.stringify(envelope), "EX", totalTtl]);
    return value;
  }

  private async revalidateDistributed<T>(
    fullKey: string,
    compute: () => Promise<T>,
    opts: SwrOptions,
  ): Promise<void> {
    if (this.inFlight.has(fullKey)) return;
    const lockKey = `lock:${fullKey}`;
    const lockTtlMs = opts.lockTtlMs ?? 5000;
    const acquired = await this.cmd<unknown>([
      "QOR.LOCK.ACQUIRE",
      lockKey,
      String(lockTtlMs),
    ]).catch(() => null);

    if (!acquired) return; // Another cluster node is already refreshing
    const work = this.computeAndStore(fullKey, compute, opts);
    this.inFlight.set(fullKey, work);
    try {
      await work;
    } finally {
      this.inFlight.delete(fullKey);
      await this.cmd(["QOR.LOCK.RELEASE", lockKey]).catch(() => undefined);
    }
  }
}
