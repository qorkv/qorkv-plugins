/**
 * @qorkv/load-shedder — Priority-Based Load Shedding & Adaptive Backpressure
 *
 * Keeps critical paths (checkout, auth, payments) alive during flash-sale traffic
 * storms by shedding LOW and NORMAL priority traffic early before queues explode.
 */

export type TrafficPriority = "CRITICAL" | "NORMAL" | "LOW";

export interface LoadShedderConfig {
  /** Hard maximum in-flight requests allowed on this node */
  maxInFlight: number;
  /** Utilization ratio (0..1) above which LOW priority traffic is shed (default: 0.60) */
  shedLowThreshold?: number;
  /** Utilization ratio (0..1) above which NORMAL priority traffic is shed (default: 0.85) */
  shedNormalThreshold?: number;
  /** Target p95 latency in ms; if EMA exceeds this, thresholds tighten automatically */
  targetLatencyMs?: number;
}

export class LoadShedError extends Error {
  readonly status = 503;
  readonly priority: TrafficPriority;
  constructor(priority: TrafficPriority, utilization: number) {
    super(`Load shedder dropped ${priority} request (utilization ${(utilization * 100).toFixed(0)}%)`);
    this.name = "LoadShedError";
    this.priority = priority;
  }
}

export class QorLoadShedder {
  private readonly cfg: Required<LoadShedderConfig>;
  private inFlight = 0;
  private emaLatencyMs = 15;

  constructor(config: LoadShedderConfig) {
    this.cfg = {
      shedLowThreshold: 0.6,
      shedNormalThreshold: 0.85,
      targetLatencyMs: 250,
      ...config,
    };
  }

  get metrics() {
    return {
      inFlight: this.inFlight,
      maxInFlight: this.cfg.maxInFlight,
      utilization: this.inFlight / Math.max(1, this.cfg.maxInFlight),
      emaLatencyMs: Number(this.emaLatencyMs.toFixed(1)),
    };
  }

  canAdmit(priority: TrafficPriority): boolean {
    const util = this.inFlight / Math.max(1, this.cfg.maxInFlight);
    const latencyPressure = this.emaLatencyMs > this.cfg.targetLatencyMs ? 0.15 : 0;
    const effUtil = util + latencyPressure;

    if (this.inFlight >= this.cfg.maxInFlight) return false;
    if (priority === "LOW" && effUtil >= this.cfg.shedLowThreshold) return false;
    if (priority === "NORMAL" && effUtil >= this.cfg.shedNormalThreshold) return false;
    return true;
  }

  async run<T>(priority: TrafficPriority, fn: () => Promise<T>): Promise<T> {
    if (!this.canAdmit(priority)) {
      throw new LoadShedError(priority, this.inFlight / Math.max(1, this.cfg.maxInFlight));
    }
    this.inFlight += 1;
    const started = performance.now();
    try {
      return await fn();
    } finally {
      this.inFlight -= 1;
      const elapsed = performance.now() - started;
      this.emaLatencyMs = this.emaLatencyMs * 0.85 + elapsed * 0.15;
    }
  }
}
