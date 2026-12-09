# Runtime environment variables expected in Kubernetes:
#   HOST=0.0.0.0                                     (set below)
#   PORT=3000                                        (set below)
#   REDIS_URL=redis://<host>:6379/?protocol=resp3    (required in cluster)
#   ADMIN_PASSWORD=<uuid>                            (required in release builds)
# Health probes:
#   Liveness:  GET /healthz
#   Readiness: GET /readyz

# Build image
FROM docker.io/library/rust:1-bookworm AS builder

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends brotli zstd parallel

COPY --from=docker.io/denoland/deno:bin /deno /usr/local/bin/deno

COPY . .

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo build --release --locked && \
    cp /app/target/release/pubcrawl /app/pubcrawl

RUN --mount=type=cache,target=/app/node_modules \
    --mount=type=cache,target=/root/.cache/deno \
    mkdir -p static/css && deno task dev && make compress

# Runtime image
FROM gcr.io/distroless/cc-debian12:nonroot

WORKDIR /app

ENV HOST=0.0.0.0 \
    PORT=3000

COPY --from=builder --chown=nonroot:nonroot /app/pubcrawl /app/pubcrawl
COPY --from=builder --chown=nonroot:nonroot /app/static /app/static

EXPOSE 3000

USER nonroot:nonroot
STOPSIGNAL SIGTERM

ENTRYPOINT ["/app/pubcrawl"]
