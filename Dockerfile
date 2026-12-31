FROM node:22-alpine AS web-builder
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

FROM rust:1-bookworm AS rust-builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --bins

FROM debian:bookworm-slim
RUN useradd --system --uid 65532 --no-create-home --shell /usr/sbin/nologin watchdog
WORKDIR /app
COPY --from=rust-builder /src/target/release/watchdog-server /usr/local/bin/watchdog-server
COPY --from=rust-builder /src/target/release/watchdog-cli /usr/local/bin/watchdog-cli
COPY --from=web-builder /web/dist /app/web/dist

ENV WATCHDOG_HTTP_ADDR=0.0.0.0:8080
ENV WATCHDOG_STATIC_DIR=/app/web/dist
ENV WATCHDOG_DEMO_MODE=false
EXPOSE 8080
USER 65532:65532

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD ["/usr/local/bin/watchdog-cli", "health", "--addr", "http://127.0.0.1:8080"]

ENTRYPOINT ["/usr/local/bin/watchdog-server"]
