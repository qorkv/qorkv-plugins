/**
 * @qorkv/agent-playbooks — Versioned FAQs & Progressive Agent Skills backed by QorKV QOR.MEM.*
 * Uses temporal SUPERSEDE provenance so agents never hallucinate outdated procedures.
 */

export interface PlaybookClientConfig {
  restUrl: string;
  tenant: string;
  token: string;
}

export interface PlaybookEntry {
  agentId: string;
  kind: "faq" | "skill";
  title: string;
  preview: string;
  steps: string[];
  tags: string[];
  vector: number[];
}

export class QorAgentPlaybooks {
  constructor(private readonly cfg: PlaybookClientConfig) {}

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

  /** Publishes a validated FAQ or step-by-step Skill into QorKV temporal memory. */
  async publish(entry: PlaybookEntry): Promise<string | null> {
    const payload = JSON.stringify({
      title: entry.title,
      preview: entry.preview,
      steps: entry.steps,
    });
    const res = await this.cmd<string>([
      "QOR.MEM.ADD",
      entry.agentId,
      entry.kind,
      payload,
      "TAGS",
      entry.tags.join(","),
      "VEC",
      `[${entry.vector.join(",")}]`,
    ]);
    return res.ok && res.result ? String(res.result) : null;
  }

  /** Atomically replaces an older playbook version while keeping full audit timeline. */
  async supersede(
    agentId: string,
    previousMemoryId: string,
    updated: Omit<PlaybookEntry, "agentId" | "kind" | "tags">,
  ): Promise<string | null> {
    const payload = JSON.stringify({
      title: updated.title,
      preview: updated.preview,
      steps: updated.steps,
    });
    const res = await this.cmd<string>([
      "QOR.MEM.SUPERSEDE",
      agentId,
      previousMemoryId,
      payload,
      "VEC",
      `[${updated.vector.join(",")}]`,
    ]);
    return res.ok && res.result ? String(res.result) : null;
  }

  /** Semantic discovery: returns active (non-superseded) matching playbooks. */
  async recall(agentId: string, queryVector: number[], limit = 5, tag?: string): Promise<unknown> {
    const args = ["QOR.MEM.RECALL", agentId, `[${queryVector.join(",")}]`, "LIMIT", String(limit)];
    if (tag) {
      args.push("TAG", tag);
    }
    const res = await this.cmd(args);
    return res.result ?? [];
  }

  /** KVKK/GDPR hard erasure of a playbook or customer memory entry. */
  async forget(agentId: string, memoryId: string): Promise<boolean> {
    const res = await this.cmd<number>(["QOR.MEM.FORGET", agentId, memoryId]);
    return res.ok && res.result === 1;
  }
}
