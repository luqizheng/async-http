# NOTE: no "syntax=docker/dockerfile:1" line on purpose – pulling the custom
# frontend stalls on slow registry mirrors, and the built-in frontend already
# supports everything used here (multi-stage, COPY --from).
FROM rust:1-slim AS build

# cc/ar for the bundled SQLite in rusqlite
RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY static ./static
RUN cargo build --release --locked

# ---- runtime stage ---------------------------------------------------------
FROM debian:bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --create-home --shell /usr/sbin/nologin async \
 && mkdir /data && chown async:async /data

COPY --from=build /app/target/release/async-http /usr/local/bin/async-http

ENV ASYNC_HTTP_BIND=0.0.0.0 \
    ASYNC_HTTP_PORT=1831 \
    ASYNC_HTTP_DATA_DIR=/data \
    RUST_LOG=info

VOLUME /data
USER async
EXPOSE 1831
ENTRYPOINT ["/usr/local/bin/async-http"]
