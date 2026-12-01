# Rust Service Template Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox syntax for tracking.

**Goal:** Build a private `cargo-generate` template that creates a standalone, quality-gated Rust service with PostgreSQL, RabbitMQ, OpenAPI/Protobuf contracts, and hexagonal boundaries.

**Architecture:** Each generated repository is one DDD bounded context and one Cargo package. Domain/application modules contain no infrastructure dependencies; Axum, SQLx, Lapin, and telemetry are adapters composed at startup. Outbox/inbox records and domain writes share PostgreSQL transactions; messaging is at-least-once and consumers are idempotent.

**Tech Stack:** Rust stable, Axum/Tokio, Figment, SQLx/PostgreSQL, Lapin/RabbitMQ, OpenTelemetry OTLP, Utoipa, Protobuf/Buf/prost, cargo-generate, Testcontainers, central GitHub Actions workflows.

**Spec:** `../DESIGN.md`; central quality policy: `https://github.com/feddericovonwernich/rust-service-workflows/blob/main/docs/QUALITY-POLICY.md`.

## Global Constraints

- One standalone repository and one DDD bounded context per service; no shared Cargo workspace or cross-service source dependency.
- Hexagonal architecture: domain/application must not depend on adapters or infrastructure; architecture violations and analyzer failures fail CI/pre-commit.
- PostgreSQL only for v1. SQLx migrations are committed. RabbitMQ uses Lapin.
- Delivery is at least once; consumers are idempotent. Transactional outbox and inbox share a transaction with domain writes. Do not claim exactly-once delivery.
- Retry, dead-letter, recovery, and explicit redrive paths must be tested.
- Figment profiles/environment variables configure runtime; secrets are never committed.
- OpenTelemetry traces and metrics use OTLP and a required configured collector endpoint.
- Utoipa generates OpenAPI. Protobuf + Buf generate Rust message types with prost. Buf compatibility is `WIRE_JSON`; numbers/names are never reused. HTTP/message contracts are backward-compatible by default; breaking changes require a new version/type.
- Coverage is strictly above 80%; mutation score is at least 80%.
- Dependency/image scans fail on HIGH/CRITICAL. Allow MIT, Apache-2.0, BSD-2-Clause, BSD-3-Clause, ISC, Zlib, Unicode-3.0; unknown and strong-copyleft licenses require explicit expiring exceptions. A PR changing `.quality-exceptions.json` requires owner approval on the latest PR head; ordinary code PRs remain automated. Local pre-commit validates schema/expiry only.
- Central reusable workflows are referenced at `@main`; pre-commit fetches the central quality gate from `main` every run and fails closed on fetch failure.
- Images are `ghcr.io/feddericovonwernich/<service-repo>`. Main publishes `main` + SHA; branch dispatch publishes branch slug + SHA and never `main`.
- No UI, business workflow, deployment manifests, orchestration, or cloud deployment configuration.

---

### Task 1: Pin toolchain and create the cargo-generate skeleton

**Files:**
- Create: `cargo-generate.toml`
- Create: `rust-toolchain.toml`
- Create: `Cargo.toml`
- Create: `.gitignore`
- Create: `src/main.rs`
- Modify: `README.md`
- Modify: `docs/DESIGN.md`

**Interfaces:**
- Produces: a generated single-package service with stable service-name substitutions and a committed lockfile; all crate/tool versions are recorded and pinned.

- [x] Select current compatible stable Rust/crate/tool versions for Axum, Tokio, Figment, SQLx, Lapin, OpenTelemetry, Utoipa, prost, Buf, coverage, mutation, architecture, and Testcontainers; record exact pins in manifest/toolchain/config.
- [x] Define the minimal template manifest and service inputs (`service_name`, `service_slug`, `repository_owner`) using `cargo-generate`'s native template variables.
- [x] Add a minimal generated `main` that parses configuration and starts the Tokio runtime; do not add a service framework abstraction.
- [x] Generate a local fixture with service name `inventory-api`; verify names replace consistently and the generated directory is a standalone Cargo package.
- [x] Run `cargo fmt --all -- --check`, `cargo check --locked`, and `cargo test --locked` in the fixture; commit the generated `Cargo.lock`.

---

### Task 2: Add configuration, HTTP health, OpenAPI, telemetry, and shutdown

**Files:**
- Create: `src/config.rs`
- Create: `src/http/health.rs`
- Create: `src/http/mod.rs`
- Create: `src/telemetry.rs`
- Create: `src/startup.rs`
- Create: `tests/config.rs`
- Create: `tests/health.rs`
- Modify: `src/main.rs`
- Modify: `Cargo.toml`

**Interfaces:**
- Consumes: generated package/service inputs from Task 1.
- Produces: `Config::load() -> Result<Config, ConfigError>`, `/health/live`, generated `/openapi.json`, and graceful shutdown on SIGINT/SIGTERM. Task 4 adds dependency-aware `/health/ready`.

- [ ] Write tests for required OTLP endpoint, Figment environment/profile precedence, secret-free error output, and liveness response.
- [ ] Run the targeted tests; confirm they fail before implementation.
- [ ] Implement Figment profiles plus environment overrides; reject missing required collector endpoint without printing secret values.
- [ ] Initialize OpenTelemetry traces/metrics over OTLP; flush and shut down providers during graceful shutdown.
- [ ] Add Utoipa OpenAPI generation and the liveness route; readiness probes are wired when PostgreSQL and RabbitMQ are added in Tasks 3–4.
- [ ] Run `cargo fmt --all -- --check`, `cargo clippy --all-targets --locked -- -D warnings`, and the targeted test files.

---

### Task 3: Add PostgreSQL migrations and transactional outbox/inbox

**Files:**
- Create: `migrations/0001_service_messaging.sql`
- Create: `src/adapters/outbound/postgres/mod.rs`
- Create: `src/adapters/outbound/postgres/outbox.rs`
- Create: `src/adapters/outbound/postgres/inbox.rs`
- Create: `src/application/outbox_dispatch.rs`
- Create: `tests/postgres_messaging.rs`
- Modify: `src/config.rs`
- Modify: `src/startup.rs`
- Modify: `Cargo.toml`

**Interfaces:**
- Consumes: `Config` and startup lifecycle from Task 2.
- Produces: SQLx PostgreSQL pool/migration wiring; `OutboxStore` persists a message in the caller's transaction; inbox claim/commit prevents duplicate business effects within one transaction.

- [ ] Write Testcontainers tests that prove outbox insert rolls back with domain changes, successful transaction persists both, inbox duplicate IDs cause one business effect, and migrations run from a clean database.
- [ ] Run the targeted integration tests; confirm they fail before implementation.
- [ ] Implement migrations and SQLx repositories with constraints for unique message IDs and pending/sent outbox state.
- [ ] Ensure outbox persistence and inbox claim use the caller's `sqlx::Transaction`; never open a separate transaction inside these adapters.
- [ ] Run `cargo test --locked --test postgres_messaging` and inspect the transaction tests' database assertions.

---

### Task 4: Add RabbitMQ adapters and recovery paths

**Files:**
- Create: `src/adapters/outbound/rabbitmq/mod.rs`
- Create: `src/adapters/inbound/messaging/consumer.rs`
- Create: `src/adapters/inbound/messaging/mod.rs`
- Create: `src/application/message_handler.rs`
- Create: `tests/rabbitmq_messaging.rs`
- Modify: `src/application/outbox_dispatch.rs`
- Modify: `src/startup.rs`
- Modify: `Cargo.toml`
- Modify: `src/http/health.rs`
- Modify: `tests/health.rs`

**Interfaces:**
- Consumes: outbox/inbox repositories from Task 3 and message handler port from this task.
- Produces: Lapin publisher confirms, an outbox dispatcher, idempotent consumer flow, bounded retry/dead-letter routing, explicit redrive, and dependency-aware readiness.

- [ ] Write Testcontainers tests for publish confirmation before marking outbox sent, duplicate delivery, transient retry, terminal dead-letter, process recovery, and redrive of a dead-lettered message; add health tests for readiness with both dependencies healthy and each dependency unavailable.
- [ ] Run the targeted integration tests; confirm the expected paths fail before adapter implementation.
- [ ] Implement publisher and consumer adapters; acknowledge a message only after the inbox/domain transaction commits.
- [ ] Wire `/health/ready` to the PostgreSQL pool and RabbitMQ connection; return 503 while either required dependency is unavailable, without exposing credentials.
- [ ] Bound retries and route exhausted messages to a durable dead-letter queue; expose redrive as a separate explicit operation rather than automatic infinite retries.
- [ ] Run `cargo test --locked --test rabbitmq_messaging`; verify redrive does not bypass idempotency and no message is marked sent before broker confirmation.

---

### Task 5: Add contracts and architecture enforcement

**Files:**
- Create: `proto/service/v1/events.proto`
- Create: `buf.yaml`
- Create: `build.rs`
- Create: `src/contracts/mod.rs`
- Create: `arch-lint.toml` — DDD scopes and allowed hexagonal-layer dependencies
- Create: `scripts/check-architecture`
- Create: `scripts/quality-integration`
- Create: `scripts/quality-contracts`
- Create: `scripts/quality-architecture`
- Create: `tests/contracts.rs`
- Modify: `Cargo.toml`
- Modify: `docs/DESIGN.md`

**Interfaces:**
- Consumes: generated Rust package and module layout from prior tasks.
- Produces: generated Protobuf types, OpenAPI and Protobuf compatibility commands, a deterministic architecture check, and three evidence-producing commands required by the central quality gate.

- [ ] Add a Protobuf event schema with reserved-number/name guidance and run Buf lint plus `WIRE_JSON` breaking checks.
- [ ] Generate Rust types with the pinned `prost-build` dependency from `build.rs`; use Buf CLI only for schema lint and backward-compatibility checks. Keep generated output in Cargo's build output and never hand-edit it.
- [ ] Add OpenAPI generation and pinned `oasdiff` compatibility check against the previous published contract fixture.
- [ ] Configure hexagonal module boundaries: domain/application may depend only inward; inbound/outbound adapters may depend on application/domain; domain cannot import SQLx, Lapin, Axum, Figment, or OpenTelemetry.
- [ ] Add a fixture with an intentionally invalid dependency edge and prove `scripts/check-architecture` fails; verify the clean generated service passes.
- [ ] Run Buf lint/breaking checks, OpenAPI diff tests, and architecture script against clean and invalid fixtures.
- [ ] Add the central gate report commands. `quality-integration` verifies the successful `target/quality/unit_tests.log` includes at least one passing test in each Testcontainers target (`postgres_messaging`, `rabbitmq_messaging`) without rerunning tests; `quality-contracts` runs Buf lint/`WIRE_JSON` breaking and `oasdiff`; `quality-architecture` runs `check-architecture`. Each writes its `target/quality/<name>.json` report with `status: "passed"`, a non-empty summary, and non-empty relative artifact paths inside the service checkout; no artifact may resolve to its report.

---

### Task 6: Wire central quality/pre-commit workflows and package the service

**Files:**
- Create: `.githooks/pre-commit`
- Create: `.github/workflows/quality.yml`
- Create: `.github/workflows/publish-image.yml`
- Create: `Dockerfile`
- Create: `.dockerignore`
- Create: `scripts/verify-template`
- Modify: `README.md`
- Modify: `cargo-generate.toml`

**Interfaces:**
- Consumes: public central workflow repository and all checks from Tasks 1–5.
- Produces: thin workflow callers at `@main`; pre-commit shallow-clones the full central repository at `main` and runs its quality gate with the adjacent schema and central deny policy; PR CI verifies owner approval only when `.quality-exceptions.json` changes; generated repository builds a smoke-testable OCI image.

- [ ] Add PR caller for central `quality.yml` only; require the central quality status check and PR-only `main` rules for generated services; only exception-file changes require owner approval, and PR jobs receive no package-write permission.
- [ ] Configure caller `publish-image.yml` with `push` on `main` and `workflow_dispatch`; manual dispatch builds the branch selected in GitHub's ref picker. The central publisher derives event/ref/SHA exclusively from the caller GitHub context; do not pass caller-controlled source identity inputs. Only a main push may publish the `main` alias; dispatch tags remain branch-specific plus SHA.
- [ ] Implement pre-commit bootstrap with `git clone --depth 1 --branch main https://github.com/feddericovonwernich/rust-service-workflows.git` into a fresh temporary directory on every invocation; run `scripts/quality-gate` from that checkout against the service root and a temporary evidence path, clean up on exit, and fail closed on clone or gate errors. No stale local fallback. Locally validate exception schema/expiry; GitHub approval verification runs only in PR CI.
- [ ] Add a multi-stage OCI Dockerfile that builds the locked release binary and runs as a non-root user; include no deployment configuration.
- [ ] Generate a fresh fixture service locally and run `scripts/verify-template`: format, check/build, clippy, unit/integration tests, contract checks, architecture, coverage >80%, mutation >=80%, SBOM/security checks, image build, and smoke test.
- [ ] Run `cargo fmt --all -- --check`, `cargo check --locked`, `cargo build --locked --release`, `cargo clippy --all-targets --locked -- -D warnings`, and `cargo test --locked` on the generated fixture.
- [ ] After the generated fixture service passes locally, dispatch from a disposable branch and verify GHCR receives only `branch-<slug>-<full-sha>` plus `sha-<full-sha>`; confirm no `main` alias is moved and retain the evidence artifact.
- [ ] Verify failed central fetch stops pre-commit and a successful fetch runs the same central gate used by CI.
- [ ] After the local fixture passes generation and smoke verification, enable GitHub template-repository mode; keep the repository private.
- [ ] Update `docs/ROADMAP.md` only when verification evidence exists; do not publish a business-service image.
