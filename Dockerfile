FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
COPY --from=build /src/target/release/caz /usr/local/bin/caz
RUN mkdir /data && chown 65534:65534 /data
USER 65534:65534
EXPOSE 6379
ENTRYPOINT ["caz", "--bind", "0.0.0.0"]
