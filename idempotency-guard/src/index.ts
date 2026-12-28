/**
 * @qorkv/idempotency-guard — Atomic Idempotency-Key Lock & Response Replay for QorKV
 *
 * Eliminates duplicate payments, double orders, and duplicate webhook side-effects:
 * 1. Acquires atomic `SET idem:<key> IN_PROGRESS NX EX <lockTtl>`.
 * 2. Concurrent retries while still executing receive `IdempotencyInProgressError` (HTTP 409).
 * 3. Subsequent retries after completion immediately replay the exact cached response (`replayed: true`).
 * 4. Automatically releases lock on unhandled handler failure so legitimate retries can recover.
 */

export interface IdempotencyConfig {
  endpoint: string;
  tenant: string;
  token: string;
  keyPrefix?: string;
  /** Lock TTL while handler executes (default: 60s) */
  lockTtlSeconds?: number;
  /** Completed response retention TTL (default: 86400s = 24h) */
  resultTtlSeconds?: number;
}

export class IdempotencyInProgressError extends Error {
  readonly status = 409;
  constructor(key: string) {
    super(`Request with Idempotency-Key "${key}" is currently in progress`);
    this.name = "IdempotencyInProgressError";
  }
}

interface StoredRecord<T> {
  status: "IN_PROGRESS" | "COMPLETED";
  response?: T;
  completedAt?: number;
}

export class QorIdempotencyGuard {
  private readonly cfg: Required<IdempotencyConfig>;

  constructor(config: IdempotencyConfig) {
    this.cfg = {
      keyPrefix: "idem:",
      lockTtlSeconds: 60,
      resultTtlSeconds: 86400,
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
   * Executes `handler` at most once for a given `idempotencyKey`.
   */
  async run<T>(
    idempotencyKey: string,
    handler: () => Promise<T>,
  ): Promise<{ response: T; replayed: boolean }> {
    const redisKey = `${this.cfg.keyPrefix}${idempotencyKey}`;
    const inProgressPayload = JSON.stringify({ status: "IN_PROGRESS" } satisfies StoredRecord<T>);

    const acquired = await this.cmd<string | null>([
      "SET",
      redisKey,
      inProgressPayload,
      "NX",
      "EX",
      this.cfg.lockTtlSeconds,
    ]);

    if (acquired !== "OK") {
      const existingRaw = await this.cmd<string | null>(["GET", redisKey]);
      if (existingRaw) {
        const record = JSON.parse(existingRaw) as StoredRecord<T>;
        if (record.status === "COMPLETED") {
          return { response: record.response as T, replayed: true };
        }
        throw new IdempotencyInProgressError(idempotencyKey);
      }
      throw new IdempotencyInProgressError(idempotencyKey);
    }

    try {
      const response = await handler();
      const completedPayload = JSON.stringify({
        status: "COMPLETED",
        response,
        completedAt: Date.now(),
      } satisfies StoredRecord<T>);
      await this.cmd(["SET", redisKey, completedPayload, "EX", this.cfg.resultTtlSeconds]);
      return { response, replayed: false };
    } catch (err) {
      await this.cmd(["DEL", redisKey]).catch(() => undefined);
      throw err;
    }
  }
}
