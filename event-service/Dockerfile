FROM rust:latest

# Install protoc (Protocol Buffers compiler) and cargo-watch
RUN apt-get update && \
    apt-get install -y protobuf-compiler && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* && \
    cargo install cargo-watch

WORKDIR /workspace

# Copy workspace Cargo.toml
COPY Cargo.toml ./

# Copy proto files (will be mounted as volume in docker-compose, but copy for initial build)
COPY proto ./proto

# Copy Cargo files
COPY event-service/Cargo.toml event-service/Cargo.lock* ./event-service/
COPY event-service/build.rs ./event-service/

# Copy source code (will be mounted as volume in docker-compose)
COPY event-service/src ./event-service/src

# Build dependencies first (for faster rebuilds)
RUN cd event-service && cargo build || true

# Default command (will be overridden by docker-compose for hot-reloading)
CMD ["cargo", "watch", "-x", "run"]

