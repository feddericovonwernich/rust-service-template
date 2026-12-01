FROM rust:1.100.0-bookworm AS build

WORKDIR /service
COPY . .
RUN cargo build --locked --release

FROM debian:bookworm-slim

RUN useradd --system --create-home --uid 10001 service
COPY --from=build /service/target/release/{{ service_slug }} /usr/local/bin/service

USER service
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/service"]
