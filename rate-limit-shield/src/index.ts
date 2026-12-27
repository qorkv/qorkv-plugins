/**
 * @qorkv/rate-limit-shield — Atomic Rate Limiter & Brute-Force Lockout for QorKV
 *
 * Uses QorKV `:9121/api/v1/pipeline` (1 HTTP RTT) for atomic window counters
 * and progressive IP/account lockouts on login, OTP, and checkout endpoints.
 */

export interface RateLimitConfig {
  endpoint: string;
  tenant: string;
  token: string;
  keyPrefix?: string;
}

export interface RateLimitRule {
  /** Max allowed requests inside `windowSeconds` */
  limit: number;
  /** Window duration in seconds */
  windowSeconds: number;
}

export interface RateLimitDecision {
  allowed: boolean;
  remaining: number;
  limit: number;
  resetAfterSeconds: number;
  locked: boolean;
  headers: Record<string, string>;
}

export class QorRateLimitShield {
  private readonly cfg: Required<RateLimitConfig>;

  constructor(config: RateLimitConfig) {
    this.cfg = {
      keyPrefix: "rl:",
      ...config,
    };
  }

  private async pipeline(commands: (string | number)[][]): Promise<unknown[]> {
    const res = await fetch(`${this.cfg.endpoint.replace(/\/$/, "")}/api/v1/pipeline`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-QorKV-Tenant": this.cfg.tenant,
        Authorization: `Bearer ${this.cfg.token}`,
      },
      body: JSON.stringify(commands),
    });
    if (!res.ok) {
      throw new Error(`QorKV pipeline error (${res.status}): ${await res.text()}`);
    }
    const data = (await res.json()) as { results?: Array<{ result: unknown }> };
    return (data.results ?? []).map((r) => r.result);
  }

  /**
   * Checks & increments an atomic fixed-window rate limit counter in 1 RTT.
   */
  async check(subject: string, rule: RateLimitRule): Promise<RateLimitDecision> {
    const bucket = Math.floor(Date.now() / 1000 / rule.windowSeconds);
    const key = `${this.cfg.keyPrefix}${subject}:${bucket}`;
    const lockKey = `${this.cfg.keyPrefix}lock:${subject}`;

    const [lockVal, countRaw] = await this.pipeline([
      ["GET", lockKey],
      ["INCR", key],
      ["EXPIRE", key, rule.windowSeconds + 2],
    ]);

    const locked = Boolean(lockVal);
    const count = Number(countRaw ?? 1);
    const remaining = locked ? 0 : Math.max(0, rule.limit - count);
    const allowed = !locked && count <= rule.limit;
    const resetAfterSeconds =
      rule.windowSeconds - (Math.floor(Date.now() / 1000) % rule.windowSeconds);

    return {
      allowed,
      remaining,
      limit: rule.limit,
      resetAfterSeconds,
      locked,
      headers: {
        "X-RateLimit-Limit": String(rule.limit),
        "X-RateLimit-Remaining": String(remaining),
        "X-RateLimit-Reset": String(resetAfterSeconds),
        ...(allowed ? {} : { "Retry-After": String(resetAfterSeconds) }),
      },
    };
  }

  /**
   * Records a failed auth/OTP attempt; triggers automatic lockout after `maxFailures`.
   */
  async recordFailure(
    subject: string,
    maxFailures = 10,
    windowSeconds = 900,
    lockSeconds = 1800,
  ): Promise<{ failures: number; locked: boolean }> {
    const failKey = `${this.cfg.keyPrefix}fail:${subject}`;
    const lockKey = `${this.cfg.keyPrefix}lock:${subject}`;
    const [failsRaw] = await this.pipeline([
      ["INCR", failKey],
      ["EXPIRE", failKey, windowSeconds],
    ]);
    const failures = Number(failsRaw ?? 1);
    if (failures >= maxFailures) {
      await this.pipeline([["SET", lockKey, "1", "EX", lockSeconds]]);
      return { failures, locked: true };
    }
    return { failures, locked: false };
  }

  /**
   * Clears failed attempts after successful authentication.
   */
  async resetFailures(subject: string): Promise<void> {
    await this.pipeline([
      ["DEL", `${this.cfg.keyPrefix}fail:${subject}`],
      ["DEL", `${this.cfg.keyPrefix}lock:${subject}`],
    ]);
  }
}
