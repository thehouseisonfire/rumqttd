FROM rust:alpine AS builder
RUN apk add build-base cmake perl
WORKDIR /usr/src/rumqtt
COPY . .
RUN cargo build --locked --release -p rumqttd-next

FROM alpine:latest
COPY --from=builder /usr/src/rumqtt/target/release/rumqttd /usr/local/bin/rumqttd
ENV RUST_LOG="info"
ENTRYPOINT ["rumqttd"]
