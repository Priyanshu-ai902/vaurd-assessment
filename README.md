# Food Delivery Order Monitor

An event-driven backend system that monitors real-time food-delivery order lifecycles. It processes events emitted by a random generator through a Redis Streams transport layer, stores consistent state in PostgreSQL, and serves the latest order records via a clean HTTP/JSON REST API.

---

## Architecture Overview

```
                      +-------------------+
                      |  Event Generator  |
                      |  (cmd/generator)  |
                      +---------+---------+
                                |
                                | XADD (Redis Stream)
                                v
                      +-------------------+
                      |   Redis Stream    |
                      |  ("order_events") |
                      +---------+---------+
                                |
                                | XREADGROUP (Consumer Workers)
                                v
                      +-------------------+
                      |  Backend Service  |
                      |   (cmd/backend)   |
                      +---------+---------+
                                |
                                | pgx Transaction + Advisory Lock
                                v
                      +-------------------+
                      |    PostgreSQL     |
                      |   ("orders" DB)   |
                      +-------------------+
                                ^
                                | Query HTTP /orders
                                |
                         [API client/curl]
```

For a detailed explanation of design trade-offs, out-of-order event handling, concurrency control, and scalability, see [DESIGN.md](DESIGN.md). For details about API schemas and example calls, see [API.md](API.md).

---

## Prerequisites

- **Docker** and **Docker Compose** installed.
- **Go 1.22+** (if building or running tests locally without Docker).

---

## Quick Start (Docker Compose)

The easiest way to run the entire stack (PostgreSQL, Redis, Backend, Generator) is with Docker Compose. This executes database migrations on startup and initializes the stream processing:

```bash
# Build and boot up all services
docker-compose up --build
```

Once running, you can query the API immediately:

```bash
# Get the list of all orders
curl http://localhost:8080/orders

# Get a specific order
curl http://localhost:8080/orders/<order-uuid-from-above>

# Health check
curl http://localhost:8080/healthz
```

---

## Configuration

Both the Backend and Generator are configurable via environment variables in the `docker-compose.yml` file:

| Environment Variable | Service | Default Value | Description |
|---|---|---|---|
| `PORT` | Backend | `8080` | HTTP API Port |
| `DATABASE_URL` | Backend | `postgres://postgres:postgres@db:5432/postgres?sslmode=disable` | Postgres connection string |
| `REDIS_URL` | Backend / Generator | `redis://redis:6379` | Redis connection string |
| `STREAM_NAME` | Backend / Generator | `order_events` | Redis stream name used for events |
| `GROUP_NAME` | Backend | `backend_monitors` | Redis stream consumer group name |
| `CONSUMER_CONCURRENCY` | Backend | `3` | Number of concurrent consumer workers in the backend instance |
| `EVENTS_PER_SECOND` | Generator | `2.0` | Event emission rate limit (EPS) |

### Changing Event Production Rate

To speed up or slow down the simulated order lifecycle, adjust the `EVENTS_PER_SECOND` environment variable under the `generator` service in `docker-compose.yml`, then rebuild/restart:

```yaml
  generator:
    environment:
      - EVENTS_PER_SECOND=5.0 # Increase rate to 5 events/sec
```

---

## Local Development (Without Docker Compose)

You can run individual components locally during development. Ensure you have a Postgres and Redis server running on localhost.

### 1. Database Schema SETUP

The backend service executes migrations automatically on start using the script embedded in the code. To configure local connection settings:

```bash
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"
export REDIS_URL="redis://localhost:6379"
```

### 2. Run the Backend Service

```bash
go run ./cmd/backend
```

### 3. Run the Event Generator

```bash
go run ./cmd/generator
```

---

## Running Tests

Unit tests are included for the state machine logic, the API handlers, and the PostgreSQL store layer:

```bash
# Run all unit tests
go test -v ./...
```

*Note: The store integration tests specifically require the `TEST_DATABASE_URL` environment variable to be set. If `TEST_DATABASE_URL` is unset, the integration tests will skip gracefully (even if `DATABASE_URL` is set and Postgres is reachable).*

**Example setting the environment variable and running tests:**
- **Linux/macOS (bash):**
  ```bash
  TEST_DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable" go test -v ./...
  ```
- **Windows (PowerShell):**
  ```powershell
  $env:TEST_DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"; go test -v ./...
  ```
