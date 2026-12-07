# Agent guide

This guide is authored in the `cargo-generate` template and copied into generated service repositories. Use the checkout-specific orientation and only the task sections relevant to the assigned work; it does not require every agent to perform every activity.

## If working on the template source

- Template architecture and conventions: [`docs/DESIGN.md`](docs/DESIGN.md).
- Generation instructions are in [`README.md`](README.md); placeholders are defined in [`cargo-generate.toml`](cargo-generate.toml). Generate a service before working on service-specific behavior.
- Keep the template business-neutral. Do not invent domain workflows, contracts, or no-op handlers to make an example appear complete.
- For changes that affect generated output, generate a fresh service fixture and verify the rendered files; use `tests/template-packaging.sh` for packaging behavior and `scripts/verify-template` for full gate and image smoke verification.

## If working on a generated service

- The service is one bounded context and one standalone Cargo package. Follow its `docs/DESIGN.md`; do not add shared source dependencies between services.
- Read service requirements, message/API contracts, and relevant existing decisions before changing behavior.
- Central quality/security policy: [`service-workflows/docs/QUALITY-POLICY.md`](https://github.com/feddericovonwernich/service-workflows/blob/main/docs/QUALITY-POLICY.md).

## Service orientation

- [`src/main.rs`](src/main.rs) and [`src/startup.rs`](src/startup.rs) start the service. [`src/config.rs`](src/config.rs) defines configuration, including required `SERVICE_DATABASE_URL`, `SERVICE_RABBITMQ_URL`, `SERVICE_RABBITMQ_MANAGEMENT_URL`, and `SERVICE_OTLP_ENDPOINT` variables.
- Default startup runs HTTP and outbox delivery, not a message consumer. To consume, provide a real handler and unit-of-work factory to `serve_with_consumer`; see [`src/application/message_handler.rs`](src/application/message_handler.rs) and [`src/adapters/inbound/messaging/consumer.rs`](src/adapters/inbound/messaging/consumer.rs).
- The PostgreSQL [`inbox`](src/adapters/outbound/postgres/inbox.rs) and [`outbox`](src/adapters/outbound/postgres/outbox.rs) support idempotency and transactional delivery. The [RabbitMQ adapter](src/adapters/outbound/rabbitmq/mod.rs) defines retry, dead-letter, and redrive behavior. Delivery is at least once, not exactly once.
- RabbitMQ event bindings, service identities, retry policy prerequisites, and the explicit legacy cutover are described in [`README.md`](README.md#messaging-operations).
- Database migrations are in [`migrations/`](migrations/); message definitions are in [`proto/`](proto/). OpenAPI and Protobuf compatibility baselines are in [`tests/fixtures/`](tests/fixtures/); run [`scripts/quality-contracts`](scripts/quality-contracts) for contract checks.
- PR checks and image publication call central workflows from [`.github/workflows/`](.github/workflows/). Main publishes to GHCR; manual dispatch publishes branch- and SHA-tagged images. See [`README.md`](README.md) and the [central policy](https://github.com/feddericovonwernich/service-workflows/blob/main/docs/QUALITY-POLICY.md) for details.
- The central repository pins its quality-tools image in [`scripts/quality-tools-image`](https://github.com/feddericovonwernich/service-workflows/blob/main/scripts/quality-tools-image); the image's registry path may differ from the repository name.

## When planning or designing

- Read the relevant design, code, message/API contracts, and existing decisions before proposing a change.
- Put service behavior and acceptance scenarios in `docs/use-cases/` when the task calls for documenting them.
- Put durable architecture decisions in `docs/decisions/` as short ADRs. Record the context, decision, and consequences; routine implementation choices do not need an ADR.
- Keep plans traceable to the user request and identify open assumptions; do not silently decide business behavior.

## When implementing

- Follow existing module boundaries and conventions; keep domain/application code independent of Axum, SQLx, Lapin, Figment, and telemetry adapters.
- For behavior changes, use the relevant acceptance scenario or clarify it if absent or ambiguous. Test the behavior before relying on implementation details.
- Prefer Testcontainers integration tests for service-boundary behavior: HTTP or message input through the real adapter and persistence/broker effects. Use unit tests for isolated domain/application decisions and fast edge cases; do not mock infrastructure to claim the boundary was exercised.
- Cover relevant failure semantics, such as transaction rollback, duplicate delivery, retry, dead-letter, and recovery. Do not add irrelevant scenarios just to increase coverage.
- Cross-service journeys belong in a system-level test harness that can run the participating services; a single service's tests cannot establish end-to-end workflow correctness.
- Keep secrets out of source and test output. Do not weaken quality thresholds or suppress failures to make a gate pass.

## When doing QA or review

- Assess the requested behavior against its acceptance scenarios and service/API/message boundaries. Look for missing success, failure, idempotency, retry, and recovery cases where they apply.
- When evaluating or adding service-boundary tests, follow the integration-test guidance in “When implementing.”
- Prefer observed test and gate evidence over code-reading assumptions. Report the exact command, result, uncovered risks, and any checks not run.
- Do not change implementation or write documentation unless the task asks for it.

## When documenting

- Update the closest existing document; use `docs/use-cases/` for service behavior and `docs/decisions/` for durable architecture decisions.
- Keep documentation user- and maintainer-facing. Avoid session logs, duplicate policy, and implementation details that can be read directly from code.

## Verification

For a generated service, use the pinned toolchain and run the checks relevant to the change. The central quality gate and local pre-commit hook are authoritative; do not replace them with a partial local command and call the gate passed.

Enable the local hook with `git config core.hooksPath .githooks`. Run `scripts/check-architecture` for boundary checks; service-boundary integration tests are in `tests/postgres_messaging.rs` and `tests/rabbitmq_messaging.rs` and require Docker. CI mutation testing runs through the manually dispatched mutation workflow, not the PR gate or hook.

For template-source changes, run `bash tests/template-packaging.sh` when generation or packaging behavior could be affected. For a full generated-fixture verification, use `scripts/verify-template`; it runs the central gate and image smoke checks and may require Docker and the central workflow repository to be available.

In reports, distinguish checks actually run from checks inferred or not run. Never claim a check passed without its output.
