# syntax=docker/dockerfile:1
FROM rust:1-slim-trixie AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/target \
    cargo build --release --locked --bin async-scheduler && find target/release -maxdepth 1 -name async-scheduler -exec cp {} /async-scheduler \;

FROM gcr.io/distroless/cc-debian13:nonroot
LABEL org.opencontainers.image.title="async-scheduler" org.opencontainers.image.licenses="MIT"
COPY --from=build /async-scheduler /async-scheduler
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["/async-scheduler", "--healthcheck"]
ENTRYPOINT ["/async-scheduler"]
