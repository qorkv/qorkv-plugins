/**
 * @qorkv/hedged-requests — Google "Tail at Scale" p99 Tail-Latency Crusher
 *
 * Fires an identical read-only request to a secondary replica (e.g. ranked #2 by
 * QorKV `QOR.RING.ROUTE ... ALGO HRW`) if the primary replica does not answer within
 * `hedgeDelayMs`. The fastest replica wins; slower in-flight requests are aborted.
 */

export interface HedgedOptions {
  /** Wait time in ms before launching the hedged backup request (e.g. p95 latency = 35ms) */
  hedgeDelayMs: number;
  /** Hard timeout across all replicas in ms (default: 2000) */
  timeoutMs?: number;
}

export interface HedgedResult<T> {
  value: T;
  winnerReplica: string;
  hedgedTriggered: boolean;
  latencyMs: number;
}

export async function runHedgedRead<T>(
  replicas: Array<{ id: string; fetch: (signal: AbortSignal) => Promise<T> }>,
  opts: HedgedOptions,
): Promise<HedgedResult<T>> {
  if (replicas.length === 0) {
    throw new Error("runHedgedRead requires at least 1 replica");
  }

  const started = performance.now();
  const timeoutMs = opts.timeoutMs ?? 2000;
  const controllers = replicas.map(() => new AbortController());
  let hedgedTriggered = false;

  const abortAllExcept = (winnerIdx: number) => {
    controllers.forEach((ctrl, idx) => {
      if (idx !== winnerIdx) ctrl.abort();
    });
  };

  return new Promise<HedgedResult<T>>((resolve, reject) => {
    let settled = false;
    let failures = 0;
    let launched = 0;

    const hardTimer = setTimeout(() => {
      if (!settled) {
        settled = true;
        abortAllExcept(-1);
        reject(new Error(`Hedged read timed out after ${timeoutMs}ms`));
      }
    }, timeoutMs);

    let hedgeTimer: ReturnType<typeof setTimeout> | null = null;

    const launch = (idx: number) => {
      if (settled || idx >= replicas.length) return;
      launched += 1;
      const replica = replicas[idx];
      replica
        .fetch(controllers[idx].signal)
        .then((value) => {
          if (settled) return;
          settled = true;
          clearTimeout(hardTimer);
          if (hedgeTimer) clearTimeout(hedgeTimer);
          abortAllExcept(idx);
          resolve({
            value,
            winnerReplica: replica.id,
            hedgedTriggered,
            latencyMs: Number((performance.now() - started).toFixed(2)),
          });
        })
        .catch((err) => {
          if (settled) return;
          failures += 1;
          // If primary failed early and backup hasn't launched yet, launch backup immediately
          if (idx === 0 && replicas.length > 1 && launched === 1) {
            if (hedgeTimer) clearTimeout(hedgeTimer);
            hedgedTriggered = true;
            launch(1);
            return;
          }
          if (failures >= launched && launched >= Math.min(2, replicas.length)) {
            settled = true;
            clearTimeout(hardTimer);
            if (hedgeTimer) clearTimeout(hedgeTimer);
            reject(err);
          }
        });
    };

    // Start primary replica immediately
    launch(0);

    // Schedule hedged backup request if primary exceeds hedgeDelayMs
    if (replicas.length > 1) {
      hedgeTimer = setTimeout(() => {
        if (!settled && launched === 1) {
          hedgedTriggered = true;
          launch(1);
        }
      }, opts.hedgeDelayMs);
    }
  });
}
