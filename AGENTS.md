# AGENTS.md

Warren is a message-driven distributed processing framework: self-selecting
workers on a RabbitMQ or Kafka backend, a claim-check data plane (messages
carry references, MongoDB/Redis-backed stores carry payloads), bounded jobs
with a per-item, per-stage status ledger, and a backend-independent retry
system. Published to PyPI as `warren` (Apache-2.0).

## Commands

```bash
uv sync --all-extras                # Dev install from uv.lock (all extras + dev tools)
uv run pytest                       # Tests (no infrastructure needed)
uv run ruff check && uv run ruff format   # Lint + format (config in ruff.toml)
```

The runnable examples need local RabbitMQ + MongoDB + Redis — the README
Quickstart has the docker commands and worker invocations.

## Structure

- `warren/` — the framework: worker base classes, pubsub abstractions, storage
  interfaces. `warren/runtime/` holds the concrete wiring (RabbitMQ/Kafka +
  MongoDB + Redis) behind `RuntimeConfig`.
- `warren/docs/` — design docs per subsystem (routing, workers, retry design,
  RabbitMQ, Kafka, stores).
- `runtime_scripts/` — worker entry points (`start_worker`,
  `start_job_status_worker`, `start_retry_worker`, …).
- `examples/exchanges/{fanout,topic,direct}` — the same synthetic three-stage
  pipeline wired onto each exchange type; `fanout` is the Quickstart.
- `examples/rag/` — a real workload: PDFs → text → chunks → OpenAI embeddings.
- `tests/` — pure-Python test suite; transport parity is tested without a
  broker.

Transport backends and document resolvers are optional extras (`rmq`, `kafka`,
`gcs`, `s3`, `http`); using a missing extra raises `OptionalDependencyError`.

## Conventions

- Python 3.12+, ruff (lint + format), type hints throughout.
- The framework is application-agnostic: workers pass generic dict payloads
  and the framework never assumes a document type or product domain. Don't
  add application-specific logic or docstrings to framework interfaces.
- Adding a worker type is purely additive — no routing changes, no upstream
  modifications.
- Program to abstractions (Protocols/ABCs), inject dependencies, compose over
  inherit, isolate I/O at boundaries.
- Kafka is fanout-only by design for now; `topic`/`direct` fail fast at
  startup (see ROADMAP.md).

## Releasing

Work lands on `main` via PRs. Publishing to PyPI is triggered by a GitHub
Release (not by pushing a tag). Update CHANGELOG.md as part of any
user-visible change.

The package version comes from Git tags via hatch-vcs; do not bump a version
in `pyproject.toml`. Between releases, new work accumulates under
`[Unreleased]` in CHANGELOG.md. To release, move those entries under a dated
`## [X.Y.Z]` heading in a PR, keeping an empty `[Unreleased]` section. Merge
the PR, then create and publish the GitHub Release `vX.Y.Z` on that merge
commit on `main`. The publish workflow checks that every distribution
matches the release tag before uploading.

## Code Review Rules

Lint, formatting and type errors are caught by CI: do not comment on them.

### Correctness and tests

- A behaviour change or bug fix comes with a test that fails without it. Flag a change that weakens, skips or deletes tests to make them pass.
- Flag errors that are swallowed (a broad `except` or an empty `catch`) where the caller needs to know.

### Scope and readability

Look for the typical problems of AI-written code:

- Code that re-implements a helper the repo already has, or duplicates logic within the change.
- An abstraction with one implementation and no second user, a wrapper that only forwards, unused parameters, options or branches, and dead code.
- Changes unrelated to the pull request's description.

### Security

- Message payloads, stored blobs and document references are untrusted. Flag paths, URLs or commands built from them without validation.
- No credentials in code, examples or logs; examples read them from the environment.

### This repo

- The framework stays application-agnostic: application- or domain-specific logic in `warren/` is P1.
- A user-visible change adds an entry under `[Unreleased]` in `CHANGELOG.md`.
