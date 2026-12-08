# eca

`eca` is a cloud-native Go service that processes the Enron Email 2015 dataset.
The service reads email messages from an extracted directory or a `.tar.gz` archive.
It exposes an HTTP API to start ingestion, check progress, and get the 10 top senders.

## Features

* Reads an extracted mailbox directory or a `.tar.gz` archive.
* Uses a bounded worker pool to scan only email headers.
* Stores run state and sender counts in memory with zero external dependencies.
* Supports a future external database through small storage interfaces.
* Exposes `/healthz`, `/readyz`, and Prometheus `/metrics` endpoints.
* Writes structured JSON logs to standard output.
* Stops gracefully on `SIGINT` and `SIGTERM`.

## Run Locally

1. Check that Go is installed.
2. Put the extracted dataset in `./data/maildir` or point `ECA_DATA_PATH` to a `.tar.gz` file.
3. Run the service:

```bash
go run ./cmd/eca
```

To build and run a binary:

```bash
go build -o bin/eca ./cmd/eca
ECA_DATA_PATH=./data/maildir ./bin/eca
```

## Configuration

Set these environment variables before you start the service:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ECA_ADDR` | `:8080` | HTTP address for the server. |
| `ECA_DATA_PATH` | `./data/maildir` | Path to a directory or `.tar.gz` archive. |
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
* `total_messages`: Number of valid email messages processed.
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
* `GET /readyz`: Returns HTTP `200` if the data source is readable and the server is not in shutdown.
* `GET /metrics`: Returns Prometheus text metrics (`version=0.0.4`).

## Architecture

Each package has one responsibility:

* `cmd/eca`: Loads settings, connects components, and manages graceful shutdown.
* `internal/config`: Reads and validates environment variables.
* `internal/email`: Extracts and normalizes the `From` address from an email stream.
* `internal/source`: Streams entries from a directory (`DirSource`) or `.tar.gz` archive (`TarGzSource`).
* `internal/store`: Stores run status and sender counts in memory (`MemoryStore`).
* `internal/ingest`: Runs the worker pool and batches counts to storage.
* `internal/httpapi`: Serves HTTP routes, JSON responses, middleware, and probes.
* `internal/metrics`: Tracks ingestion, HTTP, and Go runtime metrics.

### Add an External Database Later

The `internal/ingest` package depends only on the `RunRepository` and `SenderRepository` interfaces.
To add PostgreSQL or Redis later:

1. Create a new package under `internal/store` that implements those two interfaces.
2. Replace `store.NewMemoryStore()` in `cmd/eca/main.go`.

No changes are necessary in `internal/ingest` or `internal/httpapi`.

## Container and Kubernetes Deployment

Build the container image:

```bash
docker build -t eca:latest .
```

Run the container with a local dataset volume:

```bash
docker run --rm -p 8080:8080 -v "$(pwd)/data:/data:ro" eca:latest
```

Apply the Kubernetes manifests in `deploy/k8s/`:

```bash
kubectl apply -f deploy/k8s/configmap.yaml
kubectl apply -f deploy/k8s/deployment.yaml
kubectl apply -f deploy/k8s/service.yaml
```

Ensure a `PersistentVolumeClaim` named `enron-dataset-pvc` exists in the target namespace.

## Tests

Run all tests with the race detector:

```bash
go test -race -v ./...
go vet ./...
```
