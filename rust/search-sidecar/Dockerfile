# Build context: rust/search-sidecar. Pin both tags with @sha256:<digest> at release.
FROM rust:1.90.0-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --bins

FROM debian:bookworm-slim
COPY --from=build /build/target/release/search-sidecar /build/target/release/importer /usr/local/bin/
# Mount writable data and socket directories owned by this UID/GID.
USER 65532:65532
ENTRYPOINT ["search-sidecar"]
CMD ["serve"]
