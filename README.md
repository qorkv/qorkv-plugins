# QorKV Official Plugins (Apache-2.0)

Zero-dependency, composable TypeScript plugins built on top of QorKV's `:9121` Serverless REST/Pipeline API and native `QOR.*` / `HSETEX` commands — keeping the Rust core lean while letting teams compose only the pieces they need.

## Packages

| Package | Category | Purpose |
| --- | --- | --- |
| [`@qorkv/intent-router`](./intent-router) | AI Agent | Sub-millisecond semantic intent routing & off-topic guardrails (`QOR.SEMANTIC.*`) |
| [`@qorkv/agent-playbooks`](./agent-playbooks) | AI Agent | Versioned approved agent skills & temporal superseding (`QOR.MEM.*`) |
| [`@qorkv/ring-router`](./ring-router) | Routing | Consistent Hashing Ring + Weighted Rendezvous (HRW) + Rack/AZ awareness (`QOR.RING.*`) |
| [`@qorkv/singleflight-swr`](./singleflight-swr) | Performance | Cache Stampede coalescing (`QOR.LOCK.ACQUIRE`) + Stale-While-Revalidate (SWR) |
| [`@qorkv/rate-limit-shield`](./rate-limit-shield) | Security | 1-RTT atomic rate limiting (`/api/v1/pipeline`) + progressive brute-force lockout |
| [`@qorkv/zero-trust-session`](./zero-trust-session) | Security | One-time replay Nonce guard, instant JWT revocation, and `HSETEX`/`HGETDEL` OTPs |
| [`@qorkv/pii-vault-masker`](./pii-vault-masker) | Security | KVKK/GDPR PII redaction (email, phone, TCKN, IBAN, Luhn PAN) + AES-256-GCM vault |
| [`@qorkv/circuit-guard`](./circuit-guard) | Resilience | Distributed 3-state Circuit Breaker (`Closed/Open/Half-Open`) + Bulkhead pool + Timeout + Jitter Retry |
| [`@qorkv/idempotency-guard`](./idempotency-guard) | Reliability | Atomic `Idempotency-Key` lock (`IN_PROGRESS`) + exact cached response replay for payments & orders |
| [`@qorkv/saga-orchestrator`](./saga-orchestrator) | Resilience | Multi-service Saga orchestrator with automatic reverse compensating transactions persisted in QorKV |
| [`@qorkv/load-shedder`](./load-shedder) | Resilience | Priority-based Load Shedding (`CRITICAL/NORMAL/LOW`) & adaptive latency backpressure |
| [`@qorkv/hedged-requests`](./hedged-requests) | Performance | Google "Tail at Scale" hedged reads across HRW replicas to crush p99 tail latency |
| [`@qorkv/tag-invalidator`](./tag-invalidator) | Performance | O(1) generation-tag (Surrogate-Key) cache invalidation — purge 100K+ keys in 1 `INCR` |
| [`@qorkv/write-behind-buffer`](./write-behind-buffer) | Performance | Write-Behind (Write-Back) coalescing buffer with durable QorKV WAL mirror & batch SQL flush |

## License

Apache-2.0 — 100% open source.
