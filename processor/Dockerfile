# Builds the Rust processor. The build context is the project root, because
# the build needs proto/vehicle_data.proto as well as processor/.

# Stage 1: compile.
FROM rust:1.97-bookworm AS build
# The Kafka client wraps a C library that is compiled from source, which needs
# cmake and a C++ compiler.
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make
WORKDIR /src
COPY proto ./proto
COPY processor ./processor
WORKDIR /src/processor
# The cache mounts keep downloaded crates and compiled dependencies between
# builds, so only the first build is slow.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/processor/target \
    cargo build --release && cp target/release/processor /usr/local/bin/processor

# Stage 2: a small image with just the binary.
FROM debian:bookworm-slim
COPY --from=build /usr/local/bin/processor /usr/local/bin/processor
CMD ["processor"]
