FROM golang:1.24-bookworm AS go-toolchain

FROM rust:1.85-bookworm AS builder
COPY --from=go-toolchain /usr/local/go /usr/local/go
ENV PATH="/usr/local/go/bin:${PATH}"

WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY go2rtc ./go2rtc

RUN cargo test --release
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    ffmpeg \
    tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /data
COPY --from=builder /src/target/release/petli_mock_cloud /usr/local/bin/catbro-server

# 1984: go2rtc API/UI, 8554: go2rtc RTSP (for Frigate), 8555: go2rtc WebRTC, 8088: local voice clip HTTP server
EXPOSE 1984 8554 8555/tcp 8555/udp 8088

ENTRYPOINT ["/usr/local/bin/catbro-server"]
