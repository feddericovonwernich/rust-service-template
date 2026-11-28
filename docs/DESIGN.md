# Rust service template design

## Purpose and status

This private repository provides a `cargo-generate` template for standalone Rust microservices. The template is infrastructure only; business workflows and bounded-context behavior are defined after the parallel workflow/UI audit. The approved choices below are locked for the first generated service template. Exact compatible crate/tool versions are pinned before implementation.

## Repository and service boundaries

- One GitHub repository per service; each repository represents one DDD bounded context.
- No shared Cargo workspace and no direct source-code dependency across bounded contexts.
- Services communicate asynchronously through RabbitMQ messages; HTTP is for synchronous requests and health/API access.
- Template generation uses `cargo-generate`; creating a remote service repository is a separate operation.

## Runtime and persistence

- Rust stable toolchain, pinned in `rust-toolchain.toml`; generated repositories commit `Cargo.lock`.
- Axum and Tokio for HTTP/runtime.
- PostgreSQL only for v1, accessed with SQLx and migrations.
- RabbitMQ via Lapin. Delivery is at least once; consumers are idempotent.
- Transactional outbox and inbox records share the same PostgreSQL transaction as domain writes.
- Retry, dead-letter, recovery, and explicit redrive paths are part of the service template. No exactly-once delivery claim.

## Architecture

Use hexagonal architecture with explicit domain, application, inbound adapter, outbound adapter, and bootstrap/composition-root boundaries. Domain logic must not depend on adapters or infrastructure. The generated service contains `scripts/check-architecture`, backed by pinned `arch-lint` and a checked-in `arch-lint.toml` DDD/layering policy; the central quality gate runs it. Dependency violations and analyzer errors fail CI and pre-commit.

## HTTP, contracts, configuration, observability

- Figment profiles/environment variables configure service settings; secrets are supplied through environment/runtime injection, never committed.
- Liveness and readiness endpoints; readiness checks required dependencies without exposing secrets.
- OpenTelemetry traces and metrics exported over OTLP to a configured collector endpoint.
- Utoipa generates OpenAPI from Axum handlers/types; `oasdiff` checks published HTTP contract compatibility.
- Protobuf plus Buf define asynchronous message contracts; generate Rust types using the pinned prost toolchain. Buf uses `WIRE_JSON` compatibility checks. Field numbers/names are never reused.
- HTTP and message contracts are backward-compatible by default; additive optional fields are allowed. Breaking changes require a new version/type.

## Quality and artifact policy

The public central workflows repository is `feddericovonwernich/rust-service-workflows`; template callers use reusable workflow references at `@main`. The local pre-commit hook fetches the central quality-gate script from `main` on every invocation and fails closed if unavailable. See that repository's `docs/QUALITY-POLICY.md` for the single quality/security policy.

Required quality includes format, check/build, clippy, tests, Testcontainers, coverage strictly above 80%, mutation score at least 80%, contract checks, dependency checks, architecture checks, and machine-readable evidence. Dependency/image scans fail on HIGH/CRITICAL; license allowlist is MIT, Apache-2.0, BSD-2-Clause, BSD-3-Clause, ISC, Zlib, and Unicode-3.0, with explicit expiring exceptions. A service PR changing `.quality-exceptions.json` requires repository-owner approval on the latest PR head, verified by central CI; ordinary code PRs remain automated. Local pre-commit validates exception fields/expiry but cannot verify remote review state. Service `main` must require PRs and the central quality check, with direct/force pushes disabled.

Image identity is `ghcr.io/feddericovonwernich/<service-repo>`. Main publishes `main` and `sha-<full-sha>`. Manual dispatch on any selected branch publishes `branch-<slug>-<full-sha>` and `sha-<full-sha>`, never `main`. Branch-dispatch images are unreviewed development artifacts.

## Exclusions

No UI/microfrontend, business-service workflow, deployment manifest, orchestration, cloud deployment, or production topology is included.
