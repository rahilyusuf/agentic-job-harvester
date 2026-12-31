# AGENTS.md — Agentic Job Harvester

This repository owns job ingestion, normalization, persistence, publication, and
embedding generation. Job intelligence and Google ADK orchestration live elsewhere.

## Instruction hierarchy

Apply platform and developer instructions, then the user's current task, then this
file, then `.agents/rules/`, `ARCHITECTURE.md`, `PROJECT_STRUCTURE.md`, and applicable
skills. Source and tests establish local behavior; deployment evidence establishes
live behavior. Record discrepancies instead of treating prose as runtime evidence.

## Policy ownership

| Owner | Responsibility |
|---|---|
| This file | Instruction precedence and task routing |
| `.agents/rules/guardrails.md` | Ingestion security, privacy, durable data and cost controls |
| `.agents/rules/conventions.md` | Module boundaries and change conventions |
| `.agents/rules/stack.md` | Dependency, configuration and model evidence |
| `ARCHITECTURE.md` | Implemented and unverified architecture and lifecycle contracts |
| `PROJECT_STRUCTURE.md` | Source inventory and entry points |
| `.agents/rules/remediation-backlog.md` | Outstanding gaps; no policy overrides |

`schemas/`, `repositories/interfaces.py`, and `sql/` are executable or intended
contracts. They do not establish live schemas. Keep their owning documents aligned
with authorized behavior changes.

## Working rules

Preserve Apify authentication and provenance checks, normalization, logical job-ID
deduplication, BigQuery writes, Pub/Sub publication and recovery, ledger semantics,
worker retries and ACKs, and logging privacy. The embedding path uses direct Vertex AI
prediction with the existing model, input, dimensions and region. Do not change these
contracts incidentally during cleanup. Terraform files and historical cloud resources
are outside the repository cleanup scope.

Read `.agents/rules/guardrails.md` and `.agents/rules/conventions.md` before changing
implementation. Use the `input-sanitization` skill for external content normalization.
Archived intelligence can be recovered through Git history; do not restore obsolete
agent instructions into the ingestion runtime.
