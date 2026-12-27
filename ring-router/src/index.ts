/**
 * @qorkv/ring-router — Consistent Hashing Ring & Weighted Rendezvous (HRW) + Rack/AZ-Aware Router
 * backed by QorKV v2.14+ QOR.RING.* over :9121 Serverless HTTP REST.
 */

export interface RingRouterConfig {
  restUrl: string;
  tenant: string;
  token: string;
  ringName: string;
}

export class QorRingRouter {
  constructor(private readonly cfg: RingRouterConfig) {}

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

  async addNode(
    nodeId: string,
    opts: { weight?: number; vnodes?: number; zone?: string } = {},
  ): Promise<number> {
    const args = ["QOR.RING.ADD", this.cfg.ringName, nodeId];
    if (opts.weight) args.push("WEIGHT", String(opts.weight));
    if (opts.vnodes) args.push("VNODES", String(opts.vnodes));
    if (opts.zone) args.push("ZONE", opts.zone);
    const res = await this.cmd<number>(args);
    return res.result ?? 0;
  }

  async removeNode(nodeId: string): Promise<boolean> {
    const res = await this.cmd<number>(["QOR.RING.REMOVE", this.cfg.ringName, nodeId]);
    return res.ok && res.result === 1;
  }

  async route(
    key: string,
    opts: { replicas?: number; algo?: "RING" | "HRW"; rackAware?: boolean } = {},
  ): Promise<string[]> {
    const args = ["QOR.RING.ROUTE", this.cfg.ringName, key];
    if (opts.replicas) args.push("REPLICAS", String(opts.replicas));
    if (opts.algo) args.push("ALGO", opts.algo);
    if (opts.rackAware) args.push("RACK_AWARE");
    const res = await this.cmd<string[]>(args);
    return Array.isArray(res.result) ? res.result : [];
  }

  async listNodes(): Promise<Array<[string, number, number, string | null]>> {
    const res = await this.cmd<Array<[string, number, number, string | null]>>([
      "QOR.RING.NODES",
      this.cfg.ringName,
    ]);
    return Array.isArray(res.result) ? res.result : [];
  }
}
