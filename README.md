# Stage 3: Building and Evaluating a Distributed Search Cluster

**Big Data — Grado en Ciencia e Ingeniería de Datos (ULPGC)**  
**Group:** TheSeekerOfDarkness

## Demonstration Video

- **Title:** `[Stage 3] Search Engine Project – TheSeekerOfDarkness (ULPGC)`
- **YouTube Link (Unlisted):** `<ADD_YOUTUBE_UNLISTED_URL_HERE>`

---

## Overview & Compared Architectures

Stage 3 evolves our Stage 2 single-host microservices into a **single unified interchangeable Java 17 worker** (`worker-1.0.0.jar`) deployed across physical cluster machines behind **Consul + Consul Template + NGINX**, comparing two distinct distributed index architectures under identical workloads and controlled node failures:

| Dimension | Design A (`design-a`): Complete Local SQLite Copies | Design B (`design-b`): Hazelcast Distributed In-Memory Index |
| --- | --- | --- |
| **Index Storage** | Versioned complete local SQLite snapshot (`index-v{N}.db`) per `search` worker | Partitioned Hazelcast 5.5.0 `IMap`s (`documents`, `books`, `inverted_index`) across cluster RAM (`backupCount=1` or `2`) |
| **Coordination & Queueing** | RabbitMQ durable queues (`crawl.tasks`, `index.tasks`) + ephemeral Consul Session crawl claims (`10s` TTL, auto-deleted on crash) + Consul Session Lock for Snapshot Publisher | Hazelcast `IQueue` (`crawl_queue`, `index_queue`), `IMap.putIfAbsent` claims (released on error/crash), `TaskLease` + `MembershipListener` failover reaper |
| **Document / Snapshot Store** | MinIO object store (`datalake`, `index-deltas`, `snapshots`) | In-memory Hazelcast `IMap`s (no external broker or object store) |
| **Update Visibility Rule** | Indexers write `deltas/{id}.json`; elected Snapshot Publisher merges via transaction + `VACUUM INTO`, uploads `index-v{N}.db`, notifies `index.published`; Search replicas verify SHA-256 and swap atomically | Indexer updates `inverted_index` via atomic `AddBookToPostingProcessor` (`EntryProcessor`), increments `published_version`, and writes `books.put(bookId, meta)` **last** |
| **Search Execution** | 100% local SQLite read on serving worker (`0` cross-node hops) | Distributed `IMap.getAll(terms)` + local intersection + `books.getAll(ids)` |
| **Remaining Dependencies** | RabbitMQ, MinIO, Consul, NGINX | Consul, NGINX |

### Interchangeable Workers

Every node runs the identical `worker` binary/image (`DESIGN_MODE=design-a|design-b`) and can assume any subset of `ingest`, `index`, and `search` via `WORKER_ROLES` or live HTTP reassignment (`POST /internal/roles`), without source changes.

### Tokenization, Query Semantics & Incremental Indexing

- **Tokenization (`com.example.common.text.Tokenizer`):** Splits text on contiguous Unicode alphanumeric characters (`Character.isLetterOrDigit`) and lowercases each token. No stop-word removal or stemming is applied. Both indexing and search share this exact tokenizer.
- **Query & Filter Semantics:** Multi-term queries (`q`) perform exact **AND** intersection over distinct query terms. Optional `author` (case-insensitive substring), `language` (exact ISO-639-1 code), and `year` (exact integer) filters are applied; results are sorted deterministically by `book_id ASC` and paginated (`limit` 1–100, `offset` ≥ 0). In Design A, `countMatches` and `queryPage` execute within a single SQLite read transaction; in Design B, `QueryMatcher` computes both over one consistent map lookup.
- **Ingestion Guards:** `BookSplitter` rejects missing/inverted Project Gutenberg markers and empty body content (HTTP `422`), and `GutenbergDownloader` enforces an actively cancelled complete-body HTTP deadline via `sendAsync` + watchdog stream close (HTTP `504` on stalled bodies).
- **Incremental Indexing vs. Snapshot Publication:** Unlike Stage 2's periodic full-corpus reindexing, Stage 3 workers index each document incrementally:
  - **Design A** indexers emit per-book `IndexDelta` objects to MinIO (`deltas/{id}.json`). The elected Snapshot Publisher merges only unapplied deltas inside one SQLite transaction, runs `VACUUM INTO` to build a clean versioned snapshot `index-v{N}.db`, and broadcasts `index.published`. Note that while delta merging is incremental, snapshot materialization and distribution still transfer the full SQLite file (measuring how publication delay grows with corpus size is part of the benchmark).
  - **Design B** indexers update `inverted_index` incrementally via partition-atomic `AddBookToPostingProcessor` (`EntryProcessor`), increment `published_version`, and commit `books.put(bookId, meta)` last so partial writes are never visible. (Posting updates are additive for immutable Gutenberg books; replacing a book's text with fewer terms is a documented Design B limitation.)
- **Matched Resource Budgets:** Both Design A and Design B workers default to `-Xms512m -Xmx1536m` and configure Jetty's `QueuedThreadPool` from `SEARCH_THREADS`.

### Discovery, Readiness & Public API Isolation

- Workers with `search` enabled self-register `search-service` in Consul with a `2s` readiness probe against `GET /internal/ready` (`200` only when `search` is active, not draining, and the local SQLite snapshot—including initial catch-up if remote snapshots exist—or Hazelcast cluster state is verified healthy).
- **Consul Template** watches passing instances and reloads **NGINX** automatically.
- **Public Route:** `GET /api/v1/search` → translated internally to `GET /search`, propagating `X-Request-Id` and returning `X-Served-By`, `X-Index-Version`, and `X-Gateway-Upstream`.
- **Internal Isolation:** All `/internal/*` and direct `/search` endpoints return `404` on the public gateway. Full contract is in [`openapi.yaml`](openapi.yaml).

---

## Prerequisites & Tool Versions

| Component | Version | Purpose |
| --- | --- | --- |
| Java JDK | `17` (`eclipse-temurin:17`) | Build & run `common` and `worker` modules |
| Apache Maven | `3.9+` | Multi-module build & `maven-shade-plugin` `3.5.1` |
| Python | `3.10+` (stdlib only) | Corpus mirror, benchmark, discovery, matrix, chaos, integrity scripts |
| Javalin / Gson / SQLite JDBC | `6.1.3` / `2.11.0` / `3.46.0.0` | Worker HTTP server, JSON, local SQLite engine |
| Hazelcast | `5.5.0` (optional `management-center:5.5`) | Design B distributed memory, `EntryProcessor`, `IExecutorService` |
| RabbitMQ / `amqp-client` | `3.13-management` / `5.21.0` | Design A durable work queues & fanout notifications |
| MinIO / `minio` SDK | `cgr.dev/chainguard/minio:latest` / `8.5.12` | Design A object storage for books, deltas, and SQLite snapshots |
| Consul / Consul Template / NGINX | `1.19` / `0.39.1` / `1.27-alpine` | Service discovery, readiness checks, dynamic reverse proxy |
| Docker & Docker Compose | Engine `24+` / Compose v2 (optional) | Containerized lab deployment (native JAR scripts also provided) |

---

## Repository Structure

```text
stage_3/
├── pom.xml                               # Parent Maven POM (Java 17)
├── common/                               # Shared models, Tokenizer, HeaderParser, BookSplitter, Checksums, StructuredLogger
├── worker/                               # Unified interchangeable worker (Design A & Design B) + Dockerfile
├── deployments/
│   ├── gateway/                          # Consul, Consul Template, NGINX configs (Docker & run_gateway.sh)
│   ├── design-a/                         # Local smoke compose, lab infra/worker compose, .env.lab.example, run_worker.sh
│   └── design-b/                         # Local smoke compose, lab worker compose, .env.lab.example, run_worker.sh
├── scripts/
│   ├── corpus_server.py                  # Deterministic HTTP mirror of the 106-book datalake/
│   ├── verify_equivalence.py             # Golden query capture & Design A vs. Design B equivalence gate
│   ├── sample_resources.py               # Per-node CPU, RAM, network & process sampler
│   ├── benchmark_runner.py               # Paired ingest/index/freshness/search benchmark runner with run IDs
│   ├── node_task_matrix.py               # Role-rotation interchangeability test & Markdown matrix generator
│   ├── trace_discovery.py                # Join / unready / recover propagation & isolation tracer
│   ├── chaos_runner.py                   # Controlled 1/2/3-node fault injector & availability timeline
│   └── verify_integrity.py               # Document SHA-256, index version, and query integrity auditor
├── benchmarks/
│   ├── queries.json                      # 24 paired benchmark & equivalence queries
│   ├── runs/                             # Generated per-run raw logs, summaries, and manifest.csv
│   └── stage3/                           # Lightweight quick-check search/corpus scripts
├── control/downloaded_books_time_based.txt
├── datalake/                             # 106-book corpus (YYYYMMDD/HH/*.txt)
├── openapi.yaml                          # Stage 3 public & internal API specification
└── ingestion-service/, indexing-service/, search-service/  # Still Stage 2 reference
```

---

## Build & Unit/Integration Tests

```bash
mvn package
```

This builds `worker/target/worker-1.0.0.jar` and runs all unit and integration tests across `common` (text processing, query matching, checksums, downloader retries) and `worker` (dynamic role switching, Consul registration, Design A snapshot failover, and 3-node Design B Hazelcast crash takeover).

---

## Deploying on 3 Physical Lab Machines (`PC1`, `PC2`, `PC3`)

> **Required LAN Ports:**
>
> - **Gateway / Infra (`PC1`):** `8080` (public NGINX Search API), `8500` (Consul), `8900` (`corpus_server.py`), plus for Design A: `5672` (RabbitMQ), `9000` (MinIO).
> - **Workers (`PC1`, `PC2`, `PC3`):** `7000` (worker HTTP + `/internal/ready`), plus for Design B: `5701` (Hazelcast TCP/IP; add `5702` if running a second worker process on one machine).

### 0. Start Deterministic Corpus Mirror (on `PC1`)

```bash
python3 scripts/corpus_server.py --host 0.0.0.0 --port 8900
```

### Option 1: Docker Compose on Lab Machines

**Design A:**

1. On `PC1` (Infra + Gateway):

   ```bash
   INFRA_IP=<PC1-IP> docker compose -f deployments/design-a/docker-compose.lab-infra.yml up -d
   ```

2. On `PC1`, `PC2`, and `PC3` (Workers — copy `deployments/design-a/.env.lab.example` to `.env`, set unique `WORKER_ID`, `HOST_NAME`, `HOST_IP`, and `<PC1-IP>`):

   ```bash
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file .env up -d --build
   ```

**Design B:**

1. On `PC1` (Gateway + Consul):

   ```bash
   CONSUL_BIND_IP=<PC1-IP> CONSUL_HTTP_ADDR=<PC1-IP>:8500 docker compose -f deployments/gateway/docker-compose.lab.yml up -d
   ```

2. On `PC1`, `PC2`, and `PC3` (Workers — copy `deployments/design-b/.env.lab.example` to `.env`, set `HAZELCAST_MEMBERS=<PC1-IP>:5701,<PC2-IP>:5701,<PC3-IP>:5701` and `HAZELCAST_BACKUP_COUNT=1` or `2`):

   ```bash
   docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file .env up -d --build
   ```

### Option 2: Native Java 17 Scripts (without Docker)

```bash
# On PC1 (Consul + Consul Template + NGINX):
CONSUL_BIND_IP=<PC1-IP> CONSUL_HTTP_ADDR=<PC1-IP>:8500 NGINX_PORT=8080 ./deployments/gateway/run_gateway.sh

# On each worker host (Design A or Design B):
WORKER_ID=pc1-w1 HOST_NAME=pc1 HOST_IP=<PC1-IP> PORT=7000 \
  CONSUL_URL=http://<PC1-IP>:8500 GUTENBERG_URL_TEMPLATE=http://<PC1-IP>:8900/books/%d \
  ./deployments/design-b/run_worker.sh
```

> **Clean Baseline Between Runs:**
>
> - **Design A:** `docker compose -f deployments/design-a/docker-compose.lab-infra.yml down -v` and clear `data/` on workers before restarting.
> - **Design B:** restart worker processes/containers so in-memory `IMap`s and `IQueue`s start empty.

### Local Single-Machine Smoke Test (Functional Verification Only)

For quick local testing on one computer (not valid as multi-host evaluation):

```bash
python3 scripts/corpus_server.py --host 0.0.0.0 --port 8900 &
docker compose -f deployments/design-a/docker-compose.local.yml up -d --build
# or:
docker compose -f deployments/design-b/docker-compose.local.yml up -d --build
```

---

## Reproducing Stage 3 Experiments & Verification

1. **Interchangeable Workers (`node_task_matrix.py`):**

   ```bash
   python3 scripts/node_task_matrix.py \
     --workers http://<PC1-IP>:7000,http://<PC2-IP>:7000,http://<PC3-IP>:7000 \
     --gateway-url http://<PC1-IP>:8080 \
     --consul-url http://<PC1-IP>:8500 \
     --source-url-template http://<PC1-IP>:8900/books/%d
   ```

2. **Discovery, Readiness & Public API Isolation (`trace_discovery.py`):**

   ```bash
   python3 scripts/trace_discovery.py \
     --gateway-url http://<PC1-IP>:8080 \
     --consul-url http://<PC1-IP>:8500 \
     --target-worker http://<PC2-IP>:7000

   # Or start PC3's worker fresh to capture cold boot + Consul join propagation:
   python3 scripts/trace_discovery.py \
     --gateway-url http://<PC1-IP>:8080 \
     --consul-url http://<PC1-IP>:8500 \
     --target-worker http://<PC3-IP>:7000 \
     --join-from-stopped
   ```

3. **Paired Benchmark & Per-Node Resource Sampling (`sample_resources.py` + `benchmark_runner.py`):**

   Comparable scaling matrix (matched baseline + 3 scaling configurations):
   - `2hosts-baseline` (`--scaling-type baseline --physical-hosts 2`)
   - `3hosts-host-scaling` (`--scaling-type host-scaling --physical-hosts 3`)
   - `2hosts-2procs-process-scaling` (`--scaling-type process-scaling --physical-hosts 2`)
   - `3hosts-2procs-process-scaling` (`--scaling-type process-scaling --physical-hosts 3`)

   ```bash
   # On each lab PC during the run (automatically uses /proc+ps on Linux or docker stats on Windows):
   python3 scripts/sample_resources.py --run-id <RUN_ID> --host-label pc1

   # From client/coordinator machine:
   python3 scripts/benchmark_runner.py \
     --design design-a --config-label 2hosts-baseline --scaling-type baseline --physical-hosts 2 \
     --gateway-url http://<PC1-IP>:8080 \
     --workers http://<PC1-IP>:7000,http://<PC2-IP>:7000 \
     --corpus-size 100 --freshness-trials 3 \
     --source-url-template http://<PC1-IP>:8900/books/%d \
     --run-id <RUN_ID>

   # Corpus-size scaling sweep (same query mix & freshness trials at 25, 50, and 100 books):
   python3 scripts/benchmark_runner.py \
     --design design-a --config-label 3hosts-corpus-sweep --scaling-type host-scaling --physical-hosts 3 \
     --gateway-url http://<PC1-IP>:8080 \
     --workers http://<PC1-IP>:7000,http://<PC2-IP>:7000,http://<PC3-IP>:7000 \
     --corpus-sweep 25,50,100 --freshness-trials 2 \
     --source-url-template http://<PC1-IP>:8900/books/%d \
     --run-id <RUN_ID>_sweep
   ```

4. **Design B Partition Placement & Distributed Executor Evidence (Sec. 3.2):**

   ```bash
   curl -s http://<PC1-IP>:7000/internal/cluster/partitions | python3 -m json.tool
   curl -s -X POST http://<PC1-IP>:7000/internal/cluster/exec-demo \
     -H 'Content-Type: application/json' -d '{"payload":"stage3-demo"}' | python3 -m json.tool
   ```

5. **Query Equivalence Gate (`verify_equivalence.py`):**

   ```bash
   python3 scripts/verify_equivalence.py capture --url http://<PC1-IP>:8080 --label design-a --out benchmarks/runs/golden_design_a.json
   python3 scripts/verify_equivalence.py compare --url http://<PC1-IP>:8080 --label design-b --golden benchmarks/runs/golden_design_a.json
   ```

6. **Chaos / Node-Loss & Data Integrity (`chaos_runner.py` + `verify_integrity.py`):**

   ```bash
   python3 scripts/chaos_runner.py \
     --design design-b --scenario 1node-loss --concurrent-losses 1 --fault-type container-kill \
     --affected-hosts "PC2 (worker-2)" \
     --gateway-url http://<PC1-IP>:8080 --consul-url http://<PC1-IP>:8500 \
     --surviving-workers http://<PC1-IP>:7000,http://<PC3-IP>:7000 \
     --all-workers http://<PC1-IP>:7000,http://<PC2-IP>:7000,http://<PC3-IP>:7000 \
     --golden benchmarks/runs/golden_design_a.json \
     --active-book-ids 15092,18200 --source-url-template http://<PC1-IP>:8900/books/%d
   ```

---

## Run ID to Report Figures Mapping

All benchmark, discovery, matrix, and chaos runs store raw evidence under `benchmarks/runs/<run_id>/` and are indexed in `benchmarks/runs/manifest.csv`. Populate the mapping below after completing the lab runs:

| Report Section / Figure | Run ID(s) | Artifact Path(s) |
| --- | --- | --- |
| Node-by-Task Matrix (Sec. 2.2) | `<run_id>` | `benchmarks/runs/<run_id>/node_task_matrix.md` |
| Discovery & Routing Trace (Sec. 3.3) | `<run_id_a>`, `<run_id_b>` | `benchmarks/runs/<run_id>/discovery_trace.json` |
| Query Equivalence Check (Sec. 4.1) | `golden_design_a` vs. `design_b` | `benchmarks/runs/golden_design_a.json` |
| Paired Throughput, Latency & Freshness (Sec. 4.2) | `<run_id_a_*>` vs. `<run_id_b_*>` | `benchmarks/runs/<run_id>/summary.json`, `benchmarks/runs/manifest.csv` |
| Per-Node Resource Usage (Sec. 4.2) | `<run_id>` | `benchmarks/runs/<run_id>/resources_*_summary.json` |
| Chaos & Data Integrity (Sec. 5) | `<chaos_run_id_*>` | `benchmarks/runs/<run_id>/chaos_summary.json` |
