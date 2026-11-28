# Rust service template roadmap

The reusable workflow repository must be implemented first. This roadmap is the persistent task list for the template work; keep it in sync with execution evidence and review outcomes.

## Phase 1 — Shared CI foundation

- [ ] Create `feddericovonwernich/rust-service-workflows` as a public repository.
- [ ] Pin compatible tool/action versions and record quality policy, exception schema, and required checks in its docs.
- [ ] Implement and fixture-test the central quality-gate script; emit machine-readable evidence.
- [ ] Add reusable quality workflow with read-only permissions.
- [ ] Add image build/smoke/scan/SBOM/publish workflow; isolate package-write permission to final job.
- [ ] Configure `main` rules: PR + required CI checks, no required human review, no direct/force pushes.
- [ ] Verify main and branch-dispatch tag behavior and that branch dispatch never updates `main`.

## Phase 2 — Generated service skeleton

- [ ] Pin Rust and crate/tool versions; create the minimal `cargo-generate` manifest and service-name substitutions.
- [ ] Add Axum/Tokio HTTP runtime, liveness/readiness, Figment configuration, OTLP traces/metrics, graceful shutdown, and Utoipa OpenAPI.
- [ ] Add SQLx/PostgreSQL connection, migrations, health integration, and transactional outbox/inbox.
- [ ] Add Lapin/RabbitMQ publisher and consumer with at-least-once delivery, idempotency, retry, dead-letter, recovery, and explicit redrive.
- [ ] Add Protobuf schemas, Buf lint/breaking configuration, `prost-build` integration, and `WIRE_JSON` compatibility checks.
- [ ] Add `oasdiff` HTTP compatibility checks and the selected architecture-linter configuration/script.

## Phase 3 — Factory quality and packaging

- [ ] Add deterministic unit/integration/failure-path tests with Testcontainers for PostgreSQL and RabbitMQ.
- [ ] Prove duplicate-message handling, outbox/inbox atomicity, retry, dead-letter, recovery, and redrive behavior.
- [ ] Add shared quality-workflow caller and pre-commit bootstrap that fetches the central script from `main` on every invocation and fails closed; verify owner approval only for PRs changing `.quality-exceptions.json`.
- [ ] Add OCI Dockerfile and branch/main publication callers; no deployment manifests or orchestration. Enable GitHub template-repository mode after local generation and smoke verification.
- [ ] Generate a standalone fixture service locally and verify format, compile, tests, contracts, architecture, coverage >80%, mutation >=80%, image smoke test, and evidence.
- [ ] Review all machine-readable verification evidence before using this template for business services.

## Completion rule

Do not mark an item complete until its implementation and required verification evidence exist in the repository. Record deviations and rulings in the relevant plan/ledger, not only in chat.
