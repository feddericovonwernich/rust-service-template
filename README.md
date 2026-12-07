# rust-service-template
cargo-generate template for Rust microservices

Private `cargo-generate` template for standalone Rust microservices, one repository per DDD bounded context.

## Generate a service

Install the pinned generator, then provide every template value explicitly:

```sh
cargo install --locked cargo-generate@0.26.0
cargo generate --path /path/to/rust-service-template --name inventory-api \
  --define service_name=inventory-api \
  --define service_slug=inventory-api \
  --define repository_owner=feddericovonwernich
```

The checkout is directly buildable as `rust-template` with `cargo build --locked`. The generated directory is a standalone Cargo package with personalized package metadata, lockfile, and default messaging identity.

## Messaging operations

Set `SERVICE_IDENTITY` to a stable, unique identity of 1–214 lowercase ASCII letters or digits, optionally separated by single hyphens (the generated service slug is the default). Set `SERVICE_EVENT_BINDINGS` to comma-separated RabbitMQ topic patterns this service consumes. Event types cannot contain `*` or `#`; bindings may use them as wildcards. Replicas share `service.<identity>.messages`; other services need different identities and their own bindings. Producers publish persistent Protobuf bytes to the durable `service.events` topic exchange. Deploy all required bindings before publishing: mandatory routing detects no subscribers, not a missing subscriber when another exists.

Changing bindings requires coordinating all replicas: quiesce mixed-version replicas and remove stale `service.events` bindings before starting the new configuration. Startup checks for incompatible bindings before adding any and never removes them automatically. RabbitMQ does not provide an atomic check-and-bind, so concurrent starts for one identity must use identical binding sets; serialize starts during subscription changes.

Set `SERVICE_RABBITMQ_MANAGEMENT_URL` to the broker management API origin including credentials. It is a secret; management access must remain available, and its user needs monitoring permission to see the AMQP connection. The service uses a random connection name to confirm management sees the same live connection and vhost; this detects configuration mistakes, not a malicious broker. Before starting and before each retry, it verifies the retry queue's effective policy specifies `dead-letter-strategy=at-least-once`, `overflow=reject-publish`, and `dead-letter-exchange=""`; the `stream_queue` feature flag must be enabled. Provision that policy for `service.<identity>.messages.retry` before starting. The retry queue is quorum and returns expired messages to the service's primary queue.

Quiesce old producers and consumers before upgrading the former fixed `service.messages` topology. Explicitly resolve all legacy primary, retry, dead-letter and pending outbox messages, and establish the intended new bindings before resuming. This template does not migrate populated legacy state automatically; that migration has not been tested. Confirmed publishes, retries and redrives can duplicate deliveries; the inbox and domain effects commit together before acknowledgement.

## Quality and image workflows

Generated repositories include a pre-commit hook. Enable it after generation:

```sh
git config core.hooksPath .githooks
```

Pull requests call the central quality workflow with read-only contents and pull-request permissions. The central workflow checks owner approval only when `.quality-exceptions.json` changes. The image publisher runs for `main` pushes and manual dispatches; it receives no caller-controlled source identity inputs, so a dispatch publishes only its selected branch and SHA tags.

Mutation testing is not part of pull-request or pre-commit checks. To assess a revision, select the service branch in Actions and manually run `mutation`; it uses the pinned `cargo-mutants` version and enforces the 80% production-score threshold.

Before using a generated repository, configure its `main` ruleset to require pull requests and these central checks, while disabling direct and force pushes:

- `central-ci / shell`
- `central-ci / quality-gate`
- `central-ci / workflow-security`

Run the local template verifier with:

```sh
scripts/verify-template
```

It runs the central quality gate on the template checkout, builds its image, scans it with Trivy, produces an SPDX SBOM with Syft, and checks readiness against PostgreSQL and RabbitMQ.


## Project documents

- [`docs/DESIGN.md`](docs/DESIGN.md) — approved architecture and service conventions.

The template uses the public reusable workflows in [`feddericovonwernich/service-workflows`](https://github.com/feddericovonwernich/service-workflows). Business workflows and UI are out of scope.
