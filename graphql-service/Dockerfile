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
COPY graphql-service/Cargo.toml graphql-service/Cargo.lock* ./graphql-service/
COPY graphql-service/build.rs ./graphql-service/

# Copy source code (will be mounted as volume in docker-compose)
COPY graphql-service/src ./graphql-service/src

# Build dependencies first (for faster rebuilds)
RUN cd graphql-service && cargo build || true

# Default command (will be overridden by docker-compose for hot-reloading)
CMD ["cargo", "watch", "-x", "run"]

