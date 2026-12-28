/**
 * @qorkv/saga-orchestrator — Distributed Saga Orchestrator with Automatic Rollback
 *
 * Coordinates multi-service workflows (e.g. Reserve Stock -> Charge Card -> Create Shipment).
 * If any step fails, executes every previously succeeded step's `compensate()` handler in
 * reverse order and persists the full Saga audit state in QorKV WAL/AES-256-GCM.
 */

export interface SagaConfig {
  endpoint?: string;
  tenant?: string;
  token?: string;
  keyPrefix?: string;
  stateTtlSeconds?: number;
}

export interface SagaStep<Ctx> {
  name: string;
  execute: (ctx: Ctx) => Promise<void>;
  compensate: (ctx: Ctx) => Promise<void>;
}

export interface SagaRunResult<Ctx> {
  sagaId: string;
  status: "COMPLETED" | "COMPENSATED" | "COMPENSATION_FAILED";
  completedSteps: string[];
  compensatedSteps: string[];
  failedStep?: string;
  error?: string;
  context: Ctx;
}

export class QorSagaOrchestrator {
  private readonly cfg: SagaConfig;

  constructor(config: SagaConfig = {}) {
    this.cfg = {
      keyPrefix: "saga:",
      stateTtlSeconds: 86400,
      ...config,
    };
  }

  private async persistState(sagaId: string, state: unknown): Promise<void> {
    if (!this.cfg.endpoint || !this.cfg.tenant || !this.cfg.token) return;
    await fetch(`${this.cfg.endpoint.replace(/\/$/, "")}/api/v1/cmd`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-QorKV-Tenant": this.cfg.tenant,
        Authorization: `Bearer ${this.cfg.token}`,
      },
      body: JSON.stringify([
        "SET",
        `${this.cfg.keyPrefix ?? "saga:"}${sagaId}`,
        JSON.stringify(state),
        "EX",
        this.cfg.stateTtlSeconds ?? 86400,
      ]),
    }).catch(() => undefined);
  }

  async run<Ctx>(
    sagaId: string,
    steps: SagaStep<Ctx>[],
    context: Ctx,
  ): Promise<SagaRunResult<Ctx>> {
    const completed: SagaStep<Ctx>[] = [];
    const completedNames: string[] = [];

    for (const step of steps) {
      try {
        await step.execute(context);
        completed.push(step);
        completedNames.push(step.name);
        await this.persistState(sagaId, {
          sagaId,
          status: "IN_PROGRESS",
          completedSteps: completedNames,
        });
      } catch (err) {
        const compensatedSteps: string[] = [];
        let compensationFailed = false;

        // Roll back completed steps strictly in reverse order
        for (let i = completed.length - 1; i >= 0; i--) {
          const prev = completed[i];
          try {
            await prev.compensate(context);
            compensatedSteps.push(prev.name);
          } catch {
            compensationFailed = true;
          }
        }

        const result: SagaRunResult<Ctx> = {
          sagaId,
          status: compensationFailed ? "COMPENSATION_FAILED" : "COMPENSATED",
          completedSteps: completedNames,
          compensatedSteps,
          failedStep: step.name,
          error: err instanceof Error ? err.message : String(err),
          context,
        };
        await this.persistState(sagaId, result);
        return result;
      }
    }

    const result: SagaRunResult<Ctx> = {
      sagaId,
      status: "COMPLETED",
      completedSteps: completedNames,
      compensatedSteps: [],
      context,
    };
    await this.persistState(sagaId, result);
    return result;
  }
}
