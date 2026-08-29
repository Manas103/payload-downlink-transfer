FROM rust:1.83-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/payload-downlink /usr/local/bin/payload-downlink
ENTRYPOINT ["/usr/local/bin/payload-downlink"]
CMD ["recv", "--listen", "0.0.0.0:9330", "--data-dir", "/data"]
