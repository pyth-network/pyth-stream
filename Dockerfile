# The rust version itself is not so important as we install a fixed
# nightly version. We use the latest stable version to get the latest
# updates and dependencies.
FROM rust:1.82.0 AS build

# Install OS packages
RUN apt-get update && apt-get install -y \
    build-essential curl clang libssl-dev protobuf-compiler

# Set default toolchain
RUN rustup default nightly-2024-10-15

# Build
WORKDIR /app
COPY . .

RUN --mount=type=cache,target=/root/.cargo/registry cargo build --release

FROM rust:1.82.0

# Copy artifacts from other images
COPY --from=build /app/target/release/* /usr/local/bin/
