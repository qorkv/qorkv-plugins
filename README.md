# QorKV Official Plugins (Apache-2.0 · Zero-Dependency · Zero-Core-Touch)

Ready-to-use modular plugins for **QorKV v2.14+** communicating over `:9121` Serverless HTTP REST (`POST /api/v1/cmd`) without modifying QorKV core:

| Package | Folder | QorKV Primitives | Use Case |
|---|---|---|---|
| `@qorkv/intent-router` | `intent-router/` | `QOR.SEMANTIC.*` | Sub-ms AI prompt classification, tool/agent routing & off-topic guardrails (0 LLM calls) |
| `@qorkv/agent-playbooks` | `agent-playbooks/` | `QOR.MEM.ADD / RECALL / SUPERSEDE / FORGET` | Versioned FAQs, progressive agent skills & KVKK/GDPR hard erasure |
| `@qorkv/ring-router` | `ring-router/` | `QOR.RING.ADD / REMOVE / ROUTE / NODES` | Consistent Hashing Ring + Weighted Rendezvous (HRW) + Rack/AZ-Aware shard routing |

## Quick Usage

```ts
import { QorIntentRouter } from "./intent-router/src/index.ts";
import { QorAgentPlaybooks } from "./agent-playbooks/src/index.ts";
import { QorRingRouter } from "./ring-router/src/index.ts";

const cfg = {
  restUrl: "http://127.0.0.1:9121",
  tenant: "tenant_a",
  token: process.env.QORKV_TOKEN!,
};

const ring = new QorRingRouter({ ...cfg, ringName: "cdn" });
await ring.addNode("edge-eu-1", { weight: 2, zone: "eu-west-1a" });
const targets = await ring.route("user:42", { replicas: 2, algo: "HRW", rackAware: true });
```
