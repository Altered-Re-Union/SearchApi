## Multi-stage build for Cloud Run.
##
## Example:
##   docker build -t uniques-http-api .

# Pinned to Rust 1.100 (workspace rust-version, edition 2024). Bump this image,
# docker/dev/Dockerfile, CI and `rust-version` together.
# Optionally pin `@sha256:...` digests when hardening release builds.
FROM rust:1.100-bookworm AS builder

WORKDIR /app

# Copy workspace manifest and crates (index-core is a path dependency).
COPY Cargo.toml Cargo.lock ./
COPY index-core/ ./index-core/
COPY cli-indexer/ ./cli-indexer/
COPY uniques-http-api/ ./uniques-http-api/

RUN cargo build --release --locked -p uniques-http-api

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin app

ENV APP_ENV=production
ENV CONFIG_DIR=/app/config
ENV PORT=8080

WORKDIR /app

COPY --from=builder /app/target/release/uniques-http-api /app/uniques-http-api
# deployment/production.toml is optional (not versioned): the pattern makes COPY accept its absence.
COPY uniques-http-api/config/default.toml deploymen[t]/production.toml /app/config/

# Keep `/app` owned by `root:root` (read/exec for `app`) and expose a dedicated writable cache
# directory for `INDEX__HTTP__CACHE_DIR`.
RUN chmod 0755 /app /app/config /app/uniques-http-api \
  && chmod 0644 /app/config/* \
  && mkdir -p /var/cache/uniques-http-api \
  && chown app:app /var/cache/uniques-http-api

USER app

EXPOSE 8080

ENTRYPOINT ["/app/uniques-http-api"]
