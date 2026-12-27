/**
 * @qorkv/zero-trust-session — JWT Revocation, Replay Nonce Guard & HSETEX OTP Plugin
 *
 * Uses QorKV's native `SET NX EX` and Redis-8 `HSETEX` / `HGETDEL` to provide:
 * 1. One-time replay-attack protection for webhooks & signed API requests (`consumeNonce`).
 * 2. Instant sub-ms JWT revocation / logout-all (`revokeToken` / `isRevoked`).
 * 3. Per-field self-destructing OTP / MFA codes (`issueOtp` / `verifyAndConsumeOtp`).
 */

export interface ZeroTrustSessionConfig {
  endpoint: string;
  tenant: string;
  token: string;
  keyPrefix?: string;
}

export class QorZeroTrustSession {
  private readonly cfg: Required<ZeroTrustSessionConfig>;

  constructor(config: ZeroTrustSessionConfig) {
    this.cfg = {
      keyPrefix: "zts:",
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
   * Consumes a one-time request nonce (prevents HMAC/webhook replay attacks).
   * Returns `true` if fresh (accepted), `false` if already seen (replay blocked).
   */
  async consumeNonce(nonce: string, ttlSeconds = 300): Promise<boolean> {
    const res = await this.cmd<string | null>([
      "SET",
      `${this.cfg.keyPrefix}nonce:${nonce}`,
      "1",
      "NX",
      "EX",
      ttlSeconds,
    ]);
    return res === "OK";
  }

  /**
   * Revokes a JWT `jti` immediately until its natural expiration (`remainingTtlSeconds`).
   */
  async revokeJwt(jti: string, remainingTtlSeconds: number): Promise<void> {
    if (remainingTtlSeconds <= 0) return;
    await this.cmd([
      "SET",
      `${this.cfg.keyPrefix}revoked:${jti}`,
      "1",
      "EX",
      Math.ceil(remainingTtlSeconds),
    ]);
  }

  async isJwtRevoked(jti: string): Promise<boolean> {
    const val = await this.cmd<string | null>(["GET", `${this.cfg.keyPrefix}revoked:${jti}`]);
    return val !== null;
  }

  /**
   * Stores a field-level expiring OTP/MFA code using QorKV's Redis-8 `HSETEX`.
   */
  async issueOtp(userId: string, purpose: string, code: string, ttlSeconds = 120): Promise<void> {
    await this.cmd([
      "HSETEX",
      `${this.cfg.keyPrefix}otp:${userId}`,
      "EX",
      ttlSeconds,
      purpose,
      code,
    ]);
  }

  /**
   * Atomically reads & destroys the OTP via `HGETDEL` (single-use guarantee).
   */
  async verifyAndConsumeOtp(userId: string, purpose: string, candidate: string): Promise<boolean> {
    const stored = await this.cmd<string | null>([
      "HGETDEL",
      `${this.cfg.keyPrefix}otp:${userId}`,
      purpose,
    ]);
    if (!stored || stored.length !== candidate.length) return false;
    // Constant-time string comparison
    let diff = 0;
    for (let i = 0; i < stored.length; i++) {
      diff |= stored.charCodeAt(i) ^ candidate.charCodeAt(i);
    }
    return diff === 0;
  }
}
