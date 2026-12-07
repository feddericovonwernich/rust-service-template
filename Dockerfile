# {% capture dockerfile %}

FROM rust:1.100.0-bookworm AS build

WORKDIR /service
COPY . .
RUN cargo build --locked --release

FROM debian:bookworm-slim

RUN apt-get update \
 && apt-get install --yes --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --uid 10001 service
COPY --from=build /service/target/release/rust-template /usr/local/bin/service
COPY WEBPKI-ROOT-CERTS-LICENSE.txt /usr/share/licenses/webpki-root-certs/CDLA-Permissive-2.0.txt

USER service
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/service"]

# {% endcapture %}{{ dockerfile | replace: '/target/release/rust-template ', '/target/release/SERVICE_SLUG ' | replace: 'SERVICE_SLUG', service_slug }}
