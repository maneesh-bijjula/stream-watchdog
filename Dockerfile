FROM rust:1-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
RUN cargo build --release --locked --bins

FROM debian:bookworm-slim

RUN useradd --system --uid 65532 --no-create-home --shell /usr/sbin/nologin watchdog
WORKDIR /app
COPY --from=builder /src/target/release/watchdog-server /usr/local/bin/watchdog-server
COPY --from=builder /src/target/release/watchdog-cli /usr/local/bin/watchdog-cli

ENV WATCHDOG_HTTP_ADDR=0.0.0.0:8080
ENV WATCHDOG_DEMO_MODE=false
EXPOSE 8080
USER 65532:65532

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD ["/usr/local/bin/watchdog-cli", "health", "--addr", "http://127.0.0.1:8080"]

ENTRYPOINT ["/usr/local/bin/watchdog-server"]
