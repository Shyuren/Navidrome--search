FROM rust:1.90-bookworm AS build
WORKDIR /src
COPY rust/ ./rust/
COPY app/*aliases.json ./app/
WORKDIR /src/rust
RUN cargo build --release --locked --bin sonara

FROM debian:bookworm-slim AS certificates
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates

FROM debian:bookworm-slim
COPY --from=certificates /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /src/rust/target/release/sonara /usr/local/bin/sonara
COPY app/*aliases.json /usr/local/share/sonara/dictionaries/
RUN groupadd -g 10001 sonara && useradd -u 10001 -g sonara -M -s /usr/sbin/nologin sonara \
    && install -d -o 10001 -g 10001 -m 0750 /data \
    && ln -s sonara /usr/local/bin/navidrome-search
ENV SONARA_LISTEN_ADDR=0.0.0.0:4534 SONARA_STATE_DIR=/data/state
USER 10001:10001
EXPOSE 4534
HEALTHCHECK --interval=30s --timeout=3s --start-period=30s --retries=3 CMD ["sonara", "--health"]
ENTRYPOINT ["/usr/local/bin/sonara"]
