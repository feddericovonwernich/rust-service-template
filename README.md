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


## Project documents

- [`docs/DESIGN.md`](docs/DESIGN.md) — approved architecture and service conventions.
- [`docs/superpowers/plans/2026-11-28-rust-service-template.md`](docs/superpowers/plans/2026-11-28-rust-service-template.md) — task-by-task implementation plan.
- [`docs/ROADMAP.md`](docs/ROADMAP.md) — persistent task list and completion criteria.

The template uses the public reusable workflows in [`feddericovonwernich/rust-service-workflows`](https://github.com/feddericovonwernich/rust-service-workflows). This repository is scaffolding only; business workflows and UI are out of scope.
