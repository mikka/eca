# eca

`eca` is a cloud-native Go service that processes the Enron Email 2015 dataset.
The service reads email messages from an extracted directory or a `.tar.gz` archive.
It exposes an HTTP API to start ingestion, check progress, and get the 10 top senders.

## Features

* Reads an extracted mailbox directory or a `.tar.gz` archive.
* Uses a bounded worker pool to parse emails and deduplicate duplicate copies across folders.
* Supports both in-memory storage (default) and Redis storage (`ECA_STORE_TYPE=redis`).
* Uses Redis Sorted Sets and fenced Lua scripts with expiring lock leases to prevent stale locks and split-brain writes.
* Exposes `/healthz`, `/readyz`, and Prometheus `/metrics` endpoints.
* Writes structured JSON logs to standard output.
* Stops gracefully on `SIGINT` and `SIGTERM`.

## Run Locally

### Run with In-Memory Store

1. Check that Go is installed.
2. Download the dataset archive with `make fetch-data`, or put the extracted dataset in `./data/maildir`.
3. Run the service:

```bash
go run ./cmd/eca
```

To run directly against the downloaded `.tar.gz` archive:

```bash
ECA_DATA_PATH=./data/enron_mail_20150507.tar.gz make run
```

### Run with Docker Compose and Redis

Use Docker Compose to start `eca` with a persistent Redis 7 container:

```bash
docker compose up -d --build
```

Check service readiness and start ingestion:

```bash
curl -s http://localhost:8080/readyz
curl -i -X POST http://localhost:8080/start
```

Stop the stack and keep Redis data:

```bash
docker compose down
```

Stop the stack and remove the Redis volume:

```bash
docker compose down -v
```

### Run with Make

Run `make help` to list all build, test, Docker Compose, and `kind` targets:

```bash
make help
make check
make run
make compose-up
make kind-up
```

## Configuration

Set these environment variables before you start the service:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ECA_ADDR` | `:8080` | HTTP address for the server. |
| `ECA_DATA_PATH` | `./data/maildir` | Path to a directory or `.tar.gz` archive. |
| `ECA_STORE_TYPE` | `memory` | Storage backend: `memory` or `redis`. |
| `ECA_REDIS_ADDR` | `localhost:6379` | Redis address when `ECA_STORE_TYPE` is `redis`. |
| `ECA_REDIS_PASSWORD` | empty | Optional Redis password. |
| `ECA_REDIS_DB` | `0` | Redis database index. |
| `ECA_REDIS_KEY_PREFIX` | `eca` | Prefix for all Redis keys. |
| `ECA_REDIS_LOCK_TTL` | `30s` | Expiration duration for the active run lock lease. |
| `ECA_WORKERS` | Logical processor count | Number of worker goroutines. |
| `ECA_BATCH_SIZE` | `500` | Number of messages per storage batch. |
| `ECA_LOG_LEVEL` | `info` | Log level: `debug`, `info`, `warn`, or `error`. |
| `ECA_SHUTDOWN_TIMEOUT` | `10s` | Maximum wait duration during server shutdown. |

## HTTP API

### Start Ingestion

Send a `POST` request to `/start`:

```bash
curl -i -X POST http://localhost:8080/start
```

* If no run is active, the service starts ingestion and returns HTTP `202`.
* If a run is active, the service returns HTTP `409`.
* If a previous run finished, the service clears old counts and starts a new run.

### Check Status

Send a `GET` request to `/status`:

```bash
curl -s http://localhost:8080/status
```

Response fields:

* `finished`: `true` if the run completed without fatal errors; `false` otherwise.
* `state`: `idle`, `running`, `completed`, or `failed`.
* `total_messages`: Number of unique valid email messages processed.
* `duplicate_messages`: Number of duplicate email copies skipped.
* `failed_messages`: Number of unreadable files or files without a `From` header.
* `started_at`: UTC start timestamp or `null`.
* `finished_at`: UTC finish timestamp or `null`.
* `error`: Error message if the run failed.

### Get Top Senders

Send a `GET` request to `/top-senders`:

```bash
curl -s http://localhost:8080/top-senders
```

The endpoint returns up to 10 senders sorted by count descending, then sender address ascending.

### Operational Endpoints

* `GET /healthz`: Returns HTTP `200` while the process runs.
* `GET /readyz`: Returns HTTP `200` if the data source and store are ready and the server is not in shutdown.
* `GET /metrics`: Returns Prometheus text metrics (`version=0.0.4`).

## Deduplication

The Enron Email 2015 dataset stores duplicate copies of the same email across folders such as `sent`, `sent_items`, `_sent_mail`, `all_documents`, `discussion_threads`, and recipient `inbox`.

The JavaMail exporter assigned a unique `Message-ID` header to every exported file (`517,401` unique values across `517,401` files).
Because `Message-ID` deduplication removes zero duplicates in this dataset, `eca` deduplicates by content fingerprint instead:

* The parser computes a 128-bit `SHA-256` hash over normalized `From`, `Date`, `Subject`, and line-ending-normalized body bytes.
* Folder-specific headers (`Message-ID`, `X-Folder`, `X-Origin`, and `X-FileName`) do not affect the fingerprint.
* `MemoryStore` tracks seen fingerprints in a map, and `RedisStore` deduplicates atomically in a Redis Set (`<prefix>:seen`) via a Lua script.
* `GET /status` reports unique messages in `total_messages` and skipped copies in `duplicate_messages`.

## Limitations and Trade-Offs

* **No Mid-Run Checkpoints:** If the service crashes during ingestion, the Redis lock lease expires after `ECA_REDIS_LOCK_TTL`.
  `GET /status` then reports `failed`, and the next `POST /start` clears prior keys and starts again from zero.
  Full ingestion of all 517,401 files completes in roughly 24 seconds, and `.tar.gz` streams do not support random seeks.
  A full restart keeps counts exact and avoids checkpoint complexity.
  For much larger datasets, split mailboxes into partitions in a durable queue with per-partition checkpoints.

## Architecture

Each package has one responsibility:

* `cmd/eca`: Loads settings, connects components, and manages graceful shutdown.
* `internal/config`: Reads and validates environment variables.
* `internal/email`: Extracts the normalized `From` address and computes a content fingerprint from an email stream.
* `internal/source`: Streams entries from a directory (`DirSource`) or `.tar.gz` archive (`TarGzSource`).
* `internal/store`: Stores run status and sender counts in memory (`MemoryStore`).
* `internal/store/redis`: Stores run status, lock leases, and sender counts in Redis (`Store`).
* `internal/ingest`: Runs the worker pool and batches counts to storage.
* `internal/httpapi`: Serves HTTP routes, JSON responses, middleware, and probes.
* `internal/metrics`: Tracks ingestion, HTTP, and Go runtime metrics.

## Container and Kubernetes Deployment

Build the container image:

```bash
docker build -t eca:latest .
```

Run the container with the in-memory store:

```bash
docker run --rm -p 8080:8080 -v "$(pwd)/data:/data:ro" eca:latest
```

Apply the Kubernetes manifests in `deploy/k8s/`:

```bash
kubectl apply -f deploy/k8s/configmap.yaml
kubectl apply -f deploy/k8s/deployment.yaml
kubectl apply -f deploy/k8s/service.yaml
```

To use Redis in Kubernetes:

1. Apply `deploy/k8s/redis.yaml`.
2. Set `ECA_STORE_TYPE: "redis"` in `deploy/k8s/configmap.yaml`.
3. Restart the `eca` deployment.

Ensure a `PersistentVolumeClaim` named `enron-dataset-pvc` exists in the target namespace.

## Tests

Run all unit tests with the race detector:

```bash
go test -race -v ./...
go vet ./...
```

Run the live Redis integration test against a running Redis instance:

```bash
ECA_TEST_REDIS_ADDR=127.0.0.1:6379 go test -race -v ./internal/store/redis
```
