# Ingestion conventions and dependency boundaries

This file owns module and change conventions under [AGENTS.md](../../AGENTS.md).
Security requirements are in [guardrails.md](guardrails.md).

| Layer | Responsibility |
|---|---|
| `services/` | Transport authentication, lifecycle, composition, normalization and publication |
| `repositories/` | BigQuery SQL, persistence, recovery and storage concurrency |
| `repositories/interfaces.py` | Protocols used by ingestion services |
| `schemas/` | Pydantic raw job, vector and publication contracts |
| `gateway/client.py` | Direct Vertex embedding request and response validation |
| `observability/` | Structured, redacted ingestion diagnostics |
| `config/` | Settings and receiver-only secret lookup |
| `devtools/` | Protected local diagnostics and fixture preview |
| `utils/` | Generic identifiers, time and retry helpers |

Services may compose concrete repositories. Schemas and repositories must not call
model APIs. Keep SQL in repositories. External content is normalized before storage.
The worker must not import development tooling or require receiver credentials.

Use async transport paths and bound or offload synchronous SDK work. Preserve
existing retries, ACK behavior and timeout budgets during unrelated cleanup.
Transport dictionaries derive from validated contracts; partial and uncertain
storage results must not be represented as confirmed writes.

Keep changes scoped and reviewable. Update owning documents when a module,
boundary, schema or behavior changes. Verify behavior with the guarded offline
suite and focused security regressions. Live tests, deployment, migration and
cloud mutations require separate authorization. Source, tests and manifests do
not prove live IAM or data state.
