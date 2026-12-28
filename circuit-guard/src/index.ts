/**
 * @qorkv/circuit-guard — Distributed Circuit Breaker + Bulkhead + Timeout + Backoff Jitter
 *
 * Prevents cascading failures & retry storms across microservices:
 * 1. Bulkhead Concurrency Pool: isolates slow dependencies so they cannot exhaust shared workers.
 * 2. Distributed 3-State Machine (CLOSED -> OPEN -> HALF_OPEN) coordinated via QorKV `:9121`.
 * 3. Smart Error Classifier: trips ONLY on 5xx / network / timeout errors (ignores 400/404).
 * 4. Timeout + Exponential Backoff with Full Jitter (automatically halted when circuit is OPEN).
 */

export type CircuitState = "CLOSED" | "OPEN" | "HALF_OPEN";

export interface CircuitGuardConfig {
  /** Logical dependency name, e.g. "shipping-api" or "payment-pos" */
  service: string;
  /** Optional QorKV REST endpoint for cross-node distributed circuit state */
  endpoint?: string;
  tenant?: string;
  token?: string;
  /** Consecutive/window 5xx/timeout failures before tripping OPEN (default: 5) */
  failureThreshold?: number;
  /** Cooldown window in seconds before transitioning OPEN -> HALF_OPEN (default: 30) */
  cooldownSeconds?: number;
  /** Successful probes required in HALF_OPEN to return to CLOSED (default: 2) */
  halfOpenSuccesses?: number;
  /** Bulkhead max concurrent in-flight calls for this dependency (default: 10) */
  bulkheadMaxConcurrent?: number;
  /** Per-attempt timeout in milliseconds (default: 3000) */
  timeoutMs?: number;
  /** Max retries with Exponential Backoff + Full Jitter (default: 2) */
  maxRetries?: number;
  /** Base backoff delay in ms (default: 150) */
  baseBackoffMs?: number;
  /** Custom classifier: return true ONLY for server/network/timeout faults (never 400/404) */
  shouldTrip?: (err: unknown) => boolean;
}

export class CircuitOpenError extends Error {
  readonly service: string;
  constructor(service: string) {
    super(`Circuit breaker OPEN for service "${service}" (fail-fast)`);
    this.name = "CircuitOpenError";
    this.service = service;
  }
}

export class BulkheadFullError extends Error {
  readonly service: string;
  constructor(service: string, maxConcurrent: number) {
    super(`Bulkhead pool full for service "${service}" (${maxConcurrent}/${maxConcurrent} active)`);
    this.name = "BulkheadFullError";
    this.service = service;
  }
}

function defaultShouldTrip(err: unknown): boolean {
  if (!err || typeof err !== "object") return true;
  const status = (err as { status?: number; statusCode?: number }).status ??
    (err as { statusCode?: number }).statusCode;
  if (typeof status === "number") {
    // 400/401/403/404/422 are client errors — do NOT trip the circuit breaker
    return status >= 500 || status === 429 || status === 408;
  }
  return true;
}

export class QorCircuitBulkhead {
  private readonly cfg: Required<
    Omit<CircuitGuardConfig, "endpoint" | "tenant" | "token">
  > & Pick<CircuitGuardConfig, "endpoint" | "tenant" | "token">;

  private localState: CircuitState = "CLOSED";
  private localFailures = 0;
  private openedAt = 0;
  private halfOpenProbesOk = 0;
  private activeCount = 0;

  constructor(config: CircuitGuardConfig) {
    this.cfg = {
      failureThreshold: 5,
      cooldownSeconds: 30,
      halfOpenSuccesses: 2,
      bulkheadMaxConcurrent: 10,
      timeoutMs: 3000,
      maxRetries: 2,
      baseBackoffMs: 150,
      shouldTrip: defaultShouldTrip,
      ...config,
    };
  }

  get state(): CircuitState {
    if (
      this.localState === "OPEN" &&
      Date.now() - this.openedAt >= this.cfg.cooldownSeconds * 1000
    ) {
      this.localState = "HALF_OPEN";
      this.halfOpenProbesOk = 0;
    }
    return this.localState;
  }

  get bulkheadUsage(): { active: number; max: number } {
    return { active: this.activeCount, max: this.cfg.bulkheadMaxConcurrent };
  }

  private async qorkvCmd<T = unknown>(args: (string | number)[]): Promise<T | null> {
    if (!this.cfg.endpoint || !this.cfg.tenant || !this.cfg.token) return null;
    try {
      const res = await fetch(`${this.cfg.endpoint.replace(/\/$/, "")}/api/v1/cmd`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-QorKV-Tenant": this.cfg.tenant,
          Authorization: `Bearer ${this.cfg.token}`,
        },
        body: JSON.stringify(args),
      });
      if (!res.ok) return null;
      const data = (await res.json()) as { result: T };
      return data.result;
    } catch {
      return null;
    }
  }

  private async isDistributedOpen(): Promise<boolean> {
    if (this.state === "OPEN") return true;
    const remote = await this.qorkvCmd<string | null>(["GET", `cb:open:${this.cfg.service}`]);
    if (remote === "1") {
      this.localState = "OPEN";
      this.openedAt = Date.now();
      return true;
    }
    return false;
  }

  private async recordSuccess(): Promise<void> {
    this.localFailures = 0;
    if (this.localState === "HALF_OPEN") {
      this.halfOpenProbesOk += 1;
      if (this.halfOpenProbesOk >= this.cfg.halfOpenSuccesses) {
        this.localState = "CLOSED";
        await this.qorkvCmd(["DEL", `cb:open:${this.cfg.service}`]);
        await this.qorkvCmd(["DEL", `cb:fail:${this.cfg.service}`]);
      }
    }
  }

  private async recordFailure(): Promise<void> {
    this.localFailures += 1;
    const remoteFails = await this.qorkvCmd<number>([
      "INCR",
      `cb:fail:${this.cfg.service}`,
    ]);
    await this.qorkvCmd(["EXPIRE", `cb:fail:${this.cfg.service}`, this.cfg.cooldownSeconds * 2]);

    const effectiveFailures = Math.max(this.localFailures, Number(remoteFails ?? 0));
    if (this.localState === "HALF_OPEN" || effectiveFailures >= this.cfg.failureThreshold) {
      this.localState = "OPEN";
      this.openedAt = Date.now();
      await this.qorkvCmd([
        "SET",
        `cb:open:${this.cfg.service}`,
        "1",
        "EX",
        this.cfg.cooldownSeconds,
      ]);
    }
  }

  private runWithTimeout<T>(fn: () => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        const err = new Error(`Timeout after ${this.cfg.timeoutMs}ms on "${this.cfg.service}"`);
        (err as Error & { status: number }).status = 504;
        reject(err);
      }, this.cfg.timeoutMs);

      fn()
        .then((res) => {
          clearTimeout(timer);
          resolve(res);
        })
        .catch((err) => {
          clearTimeout(timer);
          reject(err);
        });
    });
  }

  /**
   * Executes `fn` protected by Bulkhead + Circuit Breaker + Timeout + Full-Jitter Retry.
   * If `fallback` is provided, returns fallback seamlessly on OPEN circuit or Bulkhead full.
   */
  async execute<T>(fn: () => Promise<T>, fallback?: () => Promise<T> | T): Promise<T> {
    if (await this.isDistributedOpen()) {
      if (fallback) return await fallback();
      throw new CircuitOpenError(this.cfg.service);
    }

    if (this.activeCount >= this.cfg.bulkheadMaxConcurrent) {
      if (fallback) return await fallback();
      throw new BulkheadFullError(this.cfg.service, this.cfg.bulkheadMaxConcurrent);
    }

    this.activeCount += 1;
    try {
      let lastErr: unknown;
      for (let attempt = 0; attempt <= this.cfg.maxRetries; attempt++) {
        if (attempt > 0 && this.state === "OPEN") {
          break; // Never cause a retry storm on an OPEN circuit
        }
        try {
          const result = await this.runWithTimeout(fn);
          await this.recordSuccess();
          return result;
        } catch (err) {
          lastErr = err;
          if (!this.cfg.shouldTrip(err)) {
            // 4xx client error: propagate directly without tripping breaker or retrying
            throw err;
          }
          await this.recordFailure();
          if (attempt < this.cfg.maxRetries && this.state !== "OPEN") {
            const cap = this.cfg.baseBackoffMs * Math.pow(2, attempt);
            const jitterMs = Math.floor(Math.random() * cap);
            await new Promise((r) => setTimeout(r, jitterMs));
          }
        }
      }
      if (fallback) return await fallback();
      throw lastErr;
    } finally {
      this.activeCount -= 1;
    }
  }
}
