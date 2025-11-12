# open-brighton

A Rust microservices workspace with GraphQL and event-driven architecture.

## Requirements

- **Docker** and **Docker Compose** - For running all services together
- **Rust toolchain** (optional, for local development) - Rust 1.75 or later
  - Install from [rustup.rs](https://rustup.rs/)

## Getting Started

### Using Docker Compose (Recommended)

1. Clone the repository:
   ```bash
   git clone <repository-url>
   cd open-brighton
   ```

2. Start all services:
   ```bash
   docker-compose up
   ```

   This will start:
   - Redis on port 6379
   - event-service (gRPC) on port 50051
   - graphql-service (HTTP) on port 8000
   - nginx (reverse proxy) on port 80

3. Access the GraphQL Playground:
   - Open your browser to http://localhost/playground
   - Or make GraphQL requests to http://localhost/graphql

4. The services support hot-reloading - code changes will automatically rebuild and restart the services.

### Running Services Locally

For faster iteration during development, you can run services individually:

1. **Start Redis** (required for event-service):
   ```bash
   docker run -d -p 6379:6379 redis:7-alpine
   ```

2. **Run event-service**:
   ```bash
   cd event-service
   cargo run
   ```

3. **Run graphql-service** (in another terminal):
   ```bash
   cd graphql-service
   EVENT_SERVICE_URL=http://127.0.0.1:50051 cargo run
   ```

## Commands

### Docker Compose Commands

- `docker-compose up` - Start all services
- `docker-compose up -d` - Start all services in detached mode
- `docker-compose up <service>` - Start a specific service (e.g., `docker-compose up redis`)
- `docker-compose down` - Stop all services
- `docker-compose logs -f <service>` - View logs for a specific service
- `docker-compose restart <service>` - Restart a specific service

### Cargo Commands

- `cargo build` - Build all services in the workspace
- `cargo build -p <service>` - Build a specific service (e.g., `cargo build -p event-service`)
- `cargo test` - Run all tests
- `cargo test -p <service>` - Run tests for a specific service
- `cargo clippy` - Run linter
- `cargo fmt` - Format code

### Individual Service Commands

**event-service:**
```bash
cd event-service
cargo run
```

**graphql-service:**
```bash
cd graphql-service
EVENT_SERVICE_URL=http://127.0.0.1:50051 cargo run
```

## Architecture

### Services

- **event-service**: gRPC server that handles event publishing and subscription via Redis pub/sub
- **graphql-service**: GraphQL API server with query, mutation, and subscription support
- **nginx**: Reverse proxy routing requests to graphql-service
- **redis**: Message broker for event pub/sub

### GraphQL API

**Queries:**
- `whoami`: Returns the current user and publishes a test event
- `node(id: ID!)`: Relay Node interface query

**Subscriptions:**
- `events(filter: String)`: Subscribe to events from event-service
  - `filter`: Wildcard pattern (e.g., `"*"` for all events, `"User.*"` for User events)

**Example Query:**
```graphql
query WhoAmI {
  whoami {
    id
  }
}
```

**Example Subscription:**
```graphql
subscription {
  events(filter: "*") {
    id
    eventType
    payload
    timestamp
  }
}
```

## Development

### Hot Reloading

Services in Docker Compose use `cargo-watch` to automatically rebuild and restart on code changes. Source code is mounted as volumes, so changes are immediately reflected.

### Environment Variables

**event-service:**
- `REDIS_URL`: Redis connection URL (default: `redis://127.0.0.1:6379`)
- `EVENT_SERVICE_ADDR`: gRPC server address (default: `0.0.0.0:50051`)
- `RUST_LOG`: Log level (default: `info`)

**graphql-service:**
- `EVENT_SERVICE_URL`: event-service gRPC URL (default: `http://127.0.0.1:50051`)
- `GRAPHQL_SERVICE_ADDR`: HTTP server address (default: `0.0.0.0:8000`)
- `RUST_LOG`: Log level (default: `info`)

### Testing

Run tests for all services:
```bash
cargo test --workspace
```

Run tests for a specific service:
```bash
cargo test -p event-service
cargo test -p graphql-service
```

## Project Structure

```
open-brighton/
├── Cargo.toml              # Workspace configuration
├── docker-compose.yml      # Docker Compose configuration
├── proto/                  # Protocol buffer definitions
│   └── event.proto
├── event-service/          # gRPC event service
│   ├── Cargo.toml
│   ├── Dockerfile
│   ├── build.rs
│   └── src/
│       └── main.rs
├── graphql-service/        # GraphQL API service
│   ├── Cargo.toml
│   ├── Dockerfile
│   ├── build.rs
│   └── src/
│       └── main.rs
└── nginx/                  # Nginx configuration
    └── nginx.conf
```

