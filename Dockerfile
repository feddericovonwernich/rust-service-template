# {% capture dockerfile %}

FROM rust:1.100.0-bookworm AS build

WORKDIR /service
COPY . .
RUN cargo build --locked --release

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:46bae1955087b0be4992274c775bbc94896c664fad4a45c0ab0cbbb6d4cf47ea
COPY --from=build /service/target/release/rust-template /usr/local/bin/service
COPY WEBPKI-ROOT-CERTS-LICENSE.txt /usr/share/licenses/webpki-root-certs/CDLA-Permissive-2.0.txt

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/service"]

# {% endcapture %}{{ dockerfile | replace: '/target/release/rust-template ', '/target/release/SERVICE_SLUG ' | replace: 'SERVICE_SLUG', service_slug }}
