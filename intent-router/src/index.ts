/**
 * @qorkv/intent-router — Zero-dependency Semantic Intent Router plugin for QorKV.
 * Routes prompts to tools, agents, or guardrails in sub-millisecond latency without an LLM routing call.
 */

export interface QorKvPluginConfig {
  restUrl: string; // e.g. "http://127.0.0.1:9121"
  tenant: string;
  token: string;
}

export interface IntentDefinition {
  id: string;
  intent: string;
  target: string;
  vector: number[];
  guardrail?: boolean;
  ttlMs?: number;
}

export interface IntentRouteResult {
  matched: boolean;
  intent?: string;
  target?: string;
  guardrail?: boolean;
  latencyMs: number;
}

export class QorIntentRouter {
  constructor(private readonly cfg: QorKvPluginConfig) {}

  private async cmd<T = unknown>(args: string[]): Promise<{ ok: boolean; result?: T; error?: string }> {
    const res = await fetch(`${this.cfg.restUrl.replace(/\/$/, "")}/api/v1/cmd`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-QorKV-Tenant": this.cfg.tenant,
        Authorization: `Bearer ${this.cfg.token}`,
      },
      body: JSON.stringify(args),
    });
    return (await res.json()) as { ok: boolean; result?: T; error?: string };
  }

  /** Registers an intent phrasing embedding and its dispatch target in QorKV semantic memory. */
  async registerIntent(def: IntentDefinition): Promise<boolean> {
    const vecStr = `[${def.vector.join(",")}]`;
    const payload = JSON.stringify({
      intent: def.intent,
      target: def.target,
      guardrail: Boolean(def.guardrail),
    });
    const args = ["QOR.SEMANTIC.SET", `intent:${def.id}`, vecStr, payload];
    if (def.ttlMs && def.ttlMs > 0) {
      args.push("TTL", String(def.ttlMs));
    }
    const res = await this.cmd(args);
    return res.ok;
  }

  /** Classifies a query embedding against registered intents without invoking an LLM. */
  async route(queryVector: number[], minScore = 0.85): Promise<IntentRouteResult> {
    const started = performance.now();
    const vecStr = `[${queryVector.join(",")}]`;
    const res = await this.cmd<string | null>(["QOR.SEMANTIC.GET", vecStr, String(minScore)]);
    const latencyMs = Number((performance.now() - started).toFixed(2));

    if (!res.ok || !res.result) {
      return { matched: false, latencyMs };
    }
    try {
      const parsed = JSON.parse(res.result) as { intent: string; target: string; guardrail?: boolean };
      return {
        matched: true,
        intent: parsed.intent,
        target: parsed.target,
        guardrail: Boolean(parsed.guardrail),
        latencyMs,
      };
    } catch {
      return { matched: true, target: String(res.result), latencyMs };
    }
  }
}
