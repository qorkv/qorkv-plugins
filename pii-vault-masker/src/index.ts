/**
 * @qorkv/pii-vault-masker — KVKK/GDPR PII Masking & Reversible Tokenization Vault
 *
 * Redacts emails, phone numbers, Turkish T.C. Kimlik numbers, IBANs, and card PANs
 * BEFORE text leaves your infrastructure (LLMs, analytics, logs), optionally storing
 * reversible token mappings with TTL inside QorKV's AES-256-GCM encrypted store.
 */

export interface PiiVaultConfig {
  endpoint?: string;
  tenant?: string;
  token?: string;
  keyPrefix?: string;
  ttlSeconds?: number;
}

export interface MaskResult {
  maskedText: string;
  sessionId: string;
  redactedCount: number;
  tokens: Record<string, string>;
}

const PATTERNS: Array<{ label: string; regex: RegExp }> = [
  {
    label: "IBAN",
    regex: /\bTR\d{2}\s?(?:\d{4}\s?){5}\d{2}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b/g,
  },
  {
    label: "EMAIL",
    regex: /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/g,
  },
  {
    label: "PHONE",
    regex: /(?:\+?90|0)?\s?\(?5\d{2}\)?[\s.-]?\d{3}[\s.-]?\d{2}[\s.-]?\d{2}\b|\+\d{1,3}[\s.-]?\(?\d{2,4}\)?[\s.-]?\d{3,4}[\s.-]?\d{3,4}\b/g,
  },
  {
    label: "CARD",
    regex: /\b(?:\d[ -]*?){13,19}\b/g,
  },
  {
    label: "TCKN",
    regex: /\b[1-9]\d{10}\b/g,
  },
];

function isValidLuhn(digits: string): boolean {
  const clean = digits.replace(/\D/g, "");
  if (clean.length < 13 || clean.length > 19) return false;
  let sum = 0;
  let alt = false;
  for (let i = clean.length - 1; i >= 0; i--) {
    let n = Number(clean[i]);
    if (alt) {
      n *= 2;
      if (n > 9) n -= 9;
    }
    sum += n;
    alt = !alt;
  }
  return sum % 10 === 0;
}

/**
 * Pure local masking & tokenization (works offline or backed by QorKV AES-256-GCM).
 */
export function maskPiiText(input: string, sessionId = crypto.randomUUID()): MaskResult {
  let maskedText = input;
  const tokens: Record<string, string> = {};
  let counter = 0;

  for (const { label, regex } of PATTERNS) {
    maskedText = maskedText.replace(regex, (match) => {
      if (label === "CARD" && !isValidLuhn(match)) {
        return match;
      }
      counter += 1;
      const placeholder = `<PII_${label}_${counter}>`;
      tokens[placeholder] = match;
      return placeholder;
    });
  }

  return {
    maskedText,
    sessionId,
    redactedCount: counter,
    tokens,
  };
}

export function restorePiiText(maskedText: string, tokens: Record<string, string>): string {
  let out = maskedText;
  for (const [placeholder, original] of Object.entries(tokens)) {
    out = out.split(placeholder).join(original);
  }
  return out;
}

export class QorPiiVaultMasker {
  private readonly cfg: PiiVaultConfig;

  constructor(config: PiiVaultConfig = {}) {
    this.cfg = {
      keyPrefix: "pii:",
      ttlSeconds: 900,
      ...config,
    };
  }

  private async cmd<T = unknown>(args: (string | number)[]): Promise<T> {
    if (!this.cfg.endpoint || !this.cfg.tenant || !this.cfg.token) {
      throw new Error("QorPiiVaultMasker requires endpoint, tenant, and token for vault storage.");
    }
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
   * Masks PII and persists reversible token map in QorKV AES-256-GCM store with TTL.
   */
  async tokenizeAndStore(input: string): Promise<MaskResult> {
    const res = maskPiiText(input);
    if (res.redactedCount > 0 && this.cfg.endpoint) {
      await this.cmd([
        "SET",
        `${this.cfg.keyPrefix}${res.sessionId}`,
        JSON.stringify(res.tokens),
        "EX",
        this.cfg.ttlSeconds ?? 900,
      ]);
    }
    return res;
  }

  /**
   * Restores tokens from QorKV vault for authorized internal consumers.
   */
  async detokenize(sessionId: string, maskedText: string): Promise<string> {
    const raw = await this.cmd<string | null>(["GET", `${this.cfg.keyPrefix}${sessionId}`]);
    if (!raw) return maskedText;
    const tokens = JSON.parse(raw) as Record<string, string>;
    return restorePiiText(maskedText, tokens);
  }
}
