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

The generated directory is a standalone Cargo package; use its committed lockfile for Cargo commands.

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

It generates a fresh fixture, runs the central quality gate, builds the image, scans it with Trivy, produces an SPDX SBOM with Syft, and checks that the image remains running.


## Project documents

- [`docs/DESIGN.md`](docs/DESIGN.md) — approved architecture and service conventions.
- [`docs/superpowers/plans/2026-11-28-rust-service-template.md`](docs/superpowers/plans/2026-11-28-rust-service-template.md) — task-by-task implementation plan.
- [`docs/ROADMAP.md`](docs/ROADMAP.md) — persistent task list and completion criteria.

The template uses the public reusable workflows in [`feddericovonwernich/rust-service-workflows`](https://github.com/feddericovonwernich/rust-service-workflows). This repository is scaffolding only; business workflows and UI are out of scope.
