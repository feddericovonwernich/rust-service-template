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
- Utoipa generates OpenAPI from Axum handlers/types; pinned `oasdiff` checks compatibility against the previous published fixture.
- Protobuf plus Buf define asynchronous message contracts; generate Rust types using the pinned prost toolchain. Buf uses `WIRE_JSON` compatibility checks. Field numbers/names are never reused. Message transport carries opaque `Vec<u8>` payloads (`BYTEA` in PostgreSQL) so Protobuf wire bytes are never interpreted as UTF-8.
- HTTP and message contracts are backward-compatible by default; additive optional fields are allowed. Breaking changes require a new version/type.

## Pinned versions

All versions below were current stable releases on 2026-11-28. Where crates.io declares a `rust_version`, it is no higher than the pinned Rust 1.100.0 toolchain; Figment and cargo-generate declare no MSRV. Separately, the generated fixture verifies its active Figment/Tokio dependencies with that toolchain.

| Component | Exact pin | Primary source |
| --- | --- | --- |
| Rust | 1.100.0 | [Rust release](https://blog.rust-lang.org/2026/11/12/Rust-1.100.0/) |
| Axum | 0.8.9 | [crates.io](https://crates.io/crates/axum/0.8.9) |
| Tokio | 1.54.1 | [crates.io](https://crates.io/crates/tokio/1.54.1) |
| Figment | 0.10.19 | [crates.io](https://crates.io/crates/figment/0.10.19) |
| SQLx | 0.9.1 | [crates.io](https://crates.io/crates/sqlx/0.9.1) |
| Lapin | 4.13.0 | [crates.io](https://crates.io/crates/lapin/4.13.0) |
| OpenTelemetry | 0.33.1 | [crates.io](https://crates.io/crates/opentelemetry/0.33.1) |
| Utoipa | 6.0.0 | [crates.io](https://crates.io/crates/utoipa/6.0.0) |
| prost and prost-build | 0.14.6 | [crates.io](https://crates.io/crates/prost/0.14.6) |
| Testcontainers | 0.28.0 | [crates.io](https://crates.io/crates/testcontainers/0.28.0) |
| cargo-generate | 0.26.0 | [crates.io](https://crates.io/crates/cargo-generate/0.26.0) |
| Buf | 1.75.0 | [release](https://github.com/bufbuild/buf/releases/tag/v1.75.0) |
| arch-lint | 0.11.0 | [crates.io](https://crates.io/crates/arch-lint/0.11.0) |
| oasdiff | 1.41.0 | [release](https://github.com/oasdiff/oasdiff/releases/tag/v1.41.0) |

`cargo-llvm-cov` [0.9.2](https://github.com/taiki-e/cargo-llvm-cov/releases/tag/v0.9.2) and `cargo-mutants` [27.1.0](https://github.com/sourcefrog/cargo-mutants/releases/tag/v27.1.0) are pinned to their upstream releases; `cargo-mutants` is used only by the manually triggered mutation workflow.


## Quality and artifact policy

The public central workflows repository is `feddericovonwernich/rust-service-workflows`; template callers use reusable workflow references at `@main`. The local pre-commit hook shallow-clones the public central repository from `main` on every invocation and runs the gate from that checkout so its JSON Schema and central deny policy are present. The hook fails closed if the clone or gate fails. See that repository's `docs/QUALITY-POLICY.md` for the single quality/security policy.

Required fast-gate quality includes format, check/build, clippy, tests, Testcontainers, coverage strictly above 80%, contract checks, dependency checks, architecture checks, and machine-readable evidence. The separate manually triggered mutation workflow requires a production mutation score of at least 80%; its results are not part of PR or pre-commit evidence. Dependency/image scans fail on HIGH/CRITICAL; license allowlist is MIT, Apache-2.0, BSD-2-Clause, BSD-3-Clause, ISC, Zlib, and Unicode-3.0, with explicit expiring exceptions. A service PR changing `.quality-exceptions.json` requires repository-owner approval on the latest PR head, verified by central CI; ordinary code PRs remain automated. Local pre-commit validates exception fields/expiry but cannot verify remote review state. Service `main` must require PRs and the central quality check, with direct/force pushes disabled.

Image identity is `ghcr.io/feddericovonwernich/<service-repo>`. Main publishes `main` and `sha-<full-sha>`. Manual dispatch on any selected branch publishes `branch-<slug>-<full-sha>` and `sha-<full-sha>`, never `main`. Branch-dispatch images are unreviewed development artifacts.

## Exclusions

No UI/microfrontend, business-service workflow, deployment manifest, orchestration, cloud deployment, or production topology is included.
