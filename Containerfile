# Builds a static musl binary and ships it alone: no shell, no package
# manager, nothing to patch but the binary and the CA bundle.
FROM docker.io/library/rust:1.100-alpine AS build
RUN apk add --no-cache build-base cmake perl ca-certificates
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked \
 && cp target/release/matrix-alert-threads /matrix-alert-threads

FROM scratch
# TLS verification reads the system CA bundle; scratch has none of its own.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /matrix-alert-threads /matrix-alert-threads
# Numeric, so `runAsNonRoot` can verify it without an /etc/passwd.
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/matrix-alert-threads"]
CMD ["--config", "/etc/matrix-alert-threads/config.toml"]
