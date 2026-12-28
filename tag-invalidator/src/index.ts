/**
 * @qorkv/tag-invalidator — O(1) Generation-Tag (Surrogate-Key) Cache Invalidator
 *
 * Invalidates tens of thousands of cached keys (e.g. an entire e-commerce category
 * or brand) with ONE atomic `INCR` — zero `KEYS *`, zero `SCAN`, zero O(N) `DEL` loops.
 */

export interface TagInvalidatorConfig {
  endpoint: string;
  tenant: string;
  token: string;
  keyPrefix?: string;
}

interface TaggedEnvelope<T> {
  value: T;
  tags: Record<string, number>;
}

export class QorTagInvalidator {
  private readonly cfg: Required<TagInvalidatorConfig>;

  constructor(config: TagInvalidatorConfig) {
    this.cfg = {
      keyPrefix: "tcache:",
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

  private tagKey(tag: string): string {
    return `${this.cfg.keyPrefix}ver:${tag}`;
  }

  /**
   * Stores a value bound to one or more surrogate tags (e.g. ["cat:shoes", "brand:nike"]).
   */
  async setWithTags<T>(key: string, value: T, tags: string[], ttlSeconds = 3600): Promise<void> {
    const tagVersions: Record<string, number> = {};
    if (tags.length > 0) {
      const results = await this.pipeline(tags.map((t) => ["GET", this.tagKey(t)]));
      tags.forEach((t, idx) => {
        tagVersions[t] = Number(results[idx] ?? 0);
      });
    }
    const envelope: TaggedEnvelope<T> = { value, tags: tagVersions };
    await this.pipeline([
      ["SET", `${this.cfg.keyPrefix}k:${key}`, JSON.stringify(envelope), "EX", ttlSeconds],
    ]);
  }

  /**
   * Reads a tagged key; automatically returns `null` if ANY attached tag was invalidated.
   */
  async get<T>(key: string): Promise<T | null> {
    const [raw] = await this.pipeline([["GET", `${this.cfg.keyPrefix}k:${key}`]]);
    if (typeof raw !== "string") return null;

    let env: TaggedEnvelope<T>;
    try {
      env = JSON.parse(raw) as TaggedEnvelope<T>;
    } catch {
      return null;
    }

    const tagEntries = Object.entries(env.tags);
    if (tagEntries.length === 0) return env.value;

    const currentVersions = await this.pipeline(
      tagEntries.map(([tag]) => ["GET", this.tagKey(tag)]),
    );
    for (let i = 0; i < tagEntries.length; i++) {
      const [, savedVer] = tagEntries[i];
      const liveVer = Number(currentVersions[i] ?? 0);
      if (liveVer !== savedVer) {
        return null; // Tag epoch bumped -> instant O(1) invalidation!
      }
    }
    return env.value;
  }

  /**
   * O(1) invalidation of ALL keys carrying `tag` (or multiple tags in 1 RTT).
   */
  async invalidateTags(tags: string[]): Promise<number[]> {
    if (tags.length === 0) return [];
    const results = await this.pipeline(tags.map((t) => ["INCR", this.tagKey(t)]));
    return results.map((r) => Number(r ?? 1));
  }
}
