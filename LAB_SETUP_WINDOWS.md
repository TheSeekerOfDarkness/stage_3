# Stage 3 Windows Lab Setup & Benchmark Runbook

Operational guide for running the **Stage 3 Distributed Search Cluster** across **3 Windows PCs** connected over Ethernet using Docker Desktop.

- **Master (`PC1`)**: `10.22.146.70` — runs infrastructure/gateway, corpus mirror (`8900`), benchmark scripts, and worker `pc1-w1` (plus optional `pc1-w2` for 2-process scaling).
- **Slaves (`PC2`, `PC3`)**: Windows PCs on the same `10.22.146.0/24` subnet — run worker containers (`pc2-w1`, `pc3-w1`, plus optional `pc2-w2`, `pc3-w2`).

---

## 1. Windows Docker Desktop Adaptations Applied

The original lab compose files assumed Linux `network_mode: host`. The following fixes were applied so Docker Desktop on Windows works cleanly across the Ethernet LAN:

1. **Published Ports Instead of `network_mode: host`**:
   - `deployments/design-a/docker-compose.lab-infra.yml`
   - `deployments/design-a/docker-compose.lab-worker.yml`
   - `deployments/gateway/docker-compose.lab.yml`
   - `deployments/design-b/docker-compose.lab-worker.yml`
   - Both worker compose files tag the shared image `stage3-worker:latest` (and both gateway compose files tag `stage3-gateway:latest`), so switching between Design A and Design B does not require rebuilding.
2. **MinIO Image Registry**:
   - `minio/minio:RELEASE.2024-10-02T17-50-41Z` was removed from Docker Hub (`pull access denied`).
   - Updated `deployments/design-a/docker-compose.lab-infra.yml` to use `cgr.dev/chainguard/minio:latest` with `user: "0:0"`.
3. **Windows CRLF Line Endings in Gateway Image**:
   - Updated `deployments/gateway/Dockerfile` to strip `\r` from `entrypoint.sh`, `nginx.conf`, and `search-gateway.ctmpl` during image build.
4. **Hazelcast Bridge-Container Binding Fix (Design B)**:
   - Updated `worker/src/main/java/com/example/worker/designb/HazelcastConfigBuilder.java`: when `HAZELCAST_PUBLIC_ADDRESS` is set (e.g., `10.22.146.70:5701`), Hazelcast binds to the container's bridge interface instead of forcing `hazelcast.local.localAddress` to `HOST_IP`, while advertising `HAZELCAST_PUBLIC_ADDRESS` to peers.
5. **Master `.env` Files Created**:
   - Design A: `deployments/design-a/.env.infra`, `deployments/design-a/.env.master`, `deployments/design-a/.env.master-w2`
   - Design B: `deployments/gateway/.env.master`, `deployments/design-b/.env.master`, `deployments/design-b/.env.master-w2`

> **Important for Slaves:** Make sure `PC2` and `PC3` pull/sync these repository updates (especially `docker-compose.lab-worker.yml` and `HazelcastConfigBuilder.java`) before building their worker containers.

---

## 2. Required Ports & Windows Firewall

| Machine | Ports (TCP) | Services |
| --- | --- | --- |
| **Master (`PC1` - `10.22.146.70`)** | `8080`, `8500`, `8300`, `8900`, `5672`, `15672`, `9000`, `9001`, `7000`, `7001`, `5701`, `5702` | NGINX Gateway, Consul, Corpus Mirror, RabbitMQ, MinIO, Workers (`w1`/`w2`), Hazelcast |
| **Slaves (`PC2`, `PC3`)** | `7000`, `7001`, `5701`, `5702` | Workers (`w1`/`w2`), Hazelcast (`w1`/`w2`) |

On any Windows machine where Windows Firewall is enabled, run PowerShell **as Administrator** to allow the cluster ports:

```powershell
# On Slaves (PC2 / PC3):
New-NetFirewallRule -DisplayName "Stage3 Worker Ports" -Direction Inbound -Protocol TCP -LocalPort 7000,7001,5701,5702 -Action Allow

# On Master (PC1) if firewall is ever re-enabled:
New-NetFirewallRule -DisplayName "Stage3 Master Ports" -Direction Inbound -Protocol TCP -LocalPort 8080,8500,8300,8900,5672,15672,9000,9001,7000,7001,5701,5702 -Action Allow
```

Check a machine's Ethernet IPv4 address:

```powershell
ipconfig | findstr /i "IPv4"
```

---

## 3. Master Setup (`PC1` — `10.22.146.70`)

### 3.1 Corpus Mirror (keep running for all benchmarks)

```powershell
python scripts/corpus_server.py --host 0.0.0.0 --port 8900
```

Verify:

```powershell
Invoke-RestMethod http://10.22.146.70:8900/health
# Expected: {"status": "ok", "book_count": 106}
```

### 3.2 Start Design A on Master

```powershell
# 1. Start infrastructure (Consul, NGINX Gateway, RabbitMQ, MinIO)
docker compose -f deployments/design-a/docker-compose.lab-infra.yml --env-file deployments/design-a/.env.infra up -d --build

# 2. Start Master Worker 1 (pc1-w1 on port 7000)
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master up -d --build
```

Optional — start **Master Worker 2** (`pc1-w2` on port `7001`) for 2-workers-per-host process scaling:

```powershell
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master-w2 up -d
```

Stop Master Worker 2:

```powershell
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master-w2 down
```

---

## 4. Slave PC Setup (`PC2` & `PC3` — Windows)

### 4.1 Design A Slave Setup

1. Create `deployments/design-a/.env.slave` on the slave PC (replace `<PC2-IP>` with the slave's `10.22.146.x` IP, and change `pc2` to `pc3` on the second slave):

   ```env
   COMPOSE_PROJECT_NAME=designa-pc2-w1
   WORKER_ID=pc2-w1
   HOST_NAME=pc2
   HOST_IP=<PC2-IP>
   PORT=7000
   WORKER_ROLES=ingest,index,search
   CRAWL_THREADS=2
   INDEX_THREADS=2
   SEARCH_THREADS=8

   CONSUL_URL=http://10.22.146.70:8500
   RABBITMQ_HOST=10.22.146.70
   RABBITMQ_PORT=5672
   RABBITMQ_USER=guest
   RABBITMQ_PASS=guest
   MINIO_ENDPOINT=http://10.22.146.70:9000
   MINIO_ACCESS_KEY=minioadmin
   MINIO_SECRET_KEY=minioadmin
   PUBLISH_INTERVAL_MS=1000
   MIN_REQUIRED_INDEX_VERSION=0

   GUTENBERG_URL_TEMPLATE=http://10.22.146.70:8900/books/%d
   JAVA_OPTS=-Xms512m -Xmx1536m
   ```

2. Build and start the slave worker:

   ```powershell
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.slave up -d --build
   ```

3. Optional — 2nd worker on the same slave (`deployments/design-a/.env.slave-w2` with `COMPOSE_PROJECT_NAME=designa-pc2-w2`, `WORKER_ID=pc2-w2`, `PORT=7001`):

   ```powershell
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.slave-w2 up -d
   ```

### 4.2 Design B Slave Setup

1. Create `deployments/design-b/.env.slave` on each slave PC (fill in the real `<PC2-IP>` and `<PC3-IP>`, and change `pc2` to `pc3` on the second slave):

   ```env
   COMPOSE_PROJECT_NAME=designb-pc2-w1
   WORKER_ID=pc2-w1
   HOST_NAME=pc2
   HOST_IP=<PC2-IP>
   PORT=7000
   WORKER_ROLES=ingest,index,search
   CRAWL_THREADS=2
   INDEX_THREADS=2
   SEARCH_THREADS=8

   CONSUL_URL=http://10.22.146.70:8500

   HAZELCAST_CLUSTER_NAME=search-cluster
   HAZELCAST_PORT=5701
   HAZELCAST_JOIN_MODE=tcpip
   HAZELCAST_MEMBERS=10.22.146.70:5701,<PC2-IP>:5701,<PC3-IP>:5701
   HAZELCAST_PUBLIC_ADDRESS=<PC2-IP>:5701
   HAZELCAST_BACKUP_COUNT=1
   MIN_REQUIRED_INDEX_VERSION=0

   GUTENBERG_URL_TEMPLATE=http://10.22.146.70:8900/books/%d
   JAVA_OPTS=-Xms512m -Xmx1536m --add-modules java.se --add-exports java.base/jdk.internal.ref=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.management/sun.management=ALL-UNNAMED --add-opens jdk.management/com.sun.management.internal=ALL-UNNAMED
   ```

2. Start the Design B slave worker (reuses `stage3-worker:latest` if already built):

   ```powershell
   docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.slave up -d
   ```

3. For 2-workers-per-host scaling in Design B, create `.env.slave-w2` with `PORT=7001`, `HAZELCAST_PORT=5702`, `HAZELCAST_PUBLIC_ADDRESS=<PC2-IP>:5702`, and include all `:5701` and `:5702` endpoints in `HAZELCAST_MEMBERS` across every participating worker.

---

## 5. Verification Checklist

Run these from Master (`PC1`) once the slaves are up:

```powershell
# 1. Check all passing workers registered in Consul
Invoke-RestMethod "http://10.22.146.70:8500/v1/health/service/search-service?passing=true" |
  ForEach-Object { "$($_.Service.ID) -> $($_.Service.Address):$($_.Service.Port)" }

# 2. Check NGINX rendered upstream servers
docker exec designa_lab_gateway cat /etc/nginx/conf.d/default.conf
# (In Design B, replace designa_lab_gateway with search_nginx_gateway)

# 3. Test public search route and headers
$r = Invoke-WebRequest -Uri "http://10.22.146.70:8080/api/v1/search?q=alice" -UseBasicParsing
"$($r.StatusCode) | X-Served-By=$($r.Headers['X-Served-By']) | X-Gateway-Upstream=$($r.Headers['X-Gateway-Upstream']) | X-Index-Version=$($r.Headers['X-Index-Version'])"

# 4. Verify internal endpoints are blocked (must return 404)
try { Invoke-WebRequest -Uri "http://10.22.146.70:8080/internal/health" -UseBasicParsing } catch { $_.Exception.Response.StatusCode.value__ }

# 5. Design B only: verify Hazelcast cluster membership & partitions
Invoke-RestMethod http://10.22.146.70:7000/internal/cluster/partitions | ConvertTo-Json -Depth 5
```

---

## 6. Clean Baseline Reset & Switching Designs

### Reset Design A to a Clean Baseline Between Runs

1. On **Slaves (`PC2`, `PC3`)**:
   ```powershell
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.slave down
   Remove-Item -Recurse -Force data\* -ErrorAction SilentlyContinue
   ```
2. On **Master (`PC1`)**:
   ```powershell
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master down
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master-w2 down 2>$null
   docker compose -f deployments/design-a/docker-compose.lab-infra.yml --env-file deployments/design-a/.env.infra down -v
   Remove-Item -Recurse -Force data\* -ErrorAction SilentlyContinue

   # Restart clean
   docker compose -f deployments/design-a/docker-compose.lab-infra.yml --env-file deployments/design-a/.env.infra up -d
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master up -d
   ```
3. Restart slave workers on `PC2` and `PC3`.

### Switch Master from Design A to Design B

1. Stop Design A workers on all PCs and stop Design A infra on Master:
   ```powershell
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master down
   docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master-w2 down 2>$null
   docker compose -f deployments/design-a/docker-compose.lab-infra.yml --env-file deployments/design-a/.env.infra down -v
   ```
2. Update `<PC2-IP>` and `<PC3-IP>` inside `deployments/design-b/.env.master` (and `.env.master-w2` if using 2 workers/host).
3. Start Gateway + Consul and Master Design B worker:
   ```powershell
   docker compose -f deployments/gateway/docker-compose.lab.yml --env-file deployments/gateway/.env.master up -d
   docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.master up -d
   ```
4. Start Design B workers on `PC2` and `PC3`.

### Reset Design B to a Clean Baseline Between Runs

Restart all Design B worker containers across `PC1`, `PC2`, and `PC3` so all in-memory Hazelcast `IMap`s and `IQueue`s start empty:

```powershell
# On each host:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.master restart
# (Use .env.slave on PC2/PC3)
```

---

## 7. Benchmark Commands (PowerShell on Master)

Replace `<PC2-IP>` and `<PC3-IP>` with your two slave IPs, and `<RUN_ID>` with a unique label (e.g., `design-a-3hosts-run1`).

### 1. Node-by-Task Interchangeability Matrix
```powershell
python scripts/node_task_matrix.py `
  --workers http://10.22.146.70:7000,http://<PC2-IP>:7000,http://<PC3-IP>:7000 `
  --gateway-url http://10.22.146.70:8080 `
  --consul-url http://10.22.146.70:8500 `
  --source-url-template http://10.22.146.70:8900/books/%d
```

### 2. Discovery, Readiness & Public API Isolation Trace
```powershell
python scripts/trace_discovery.py `
  --gateway-url http://10.22.146.70:8080 `
  --consul-url http://10.22.146.70:8500 `
  --target-worker http://<PC2-IP>:7000
```

### 3. Paired Benchmarks & Resource Sampling
Start resource sampling on each participating PC during each benchmark run (on Windows it automatically collects per-container CPU, RAM, and Network I/O via `docker stats` and aggregates them in `resources_<host>_summary.json`):
```powershell
python scripts/sample_resources.py --run-id <RUN_ID> --host-label pc1
```

Run the benchmark from Master (adjust `--design`, `--config-label`, `--scaling-type` [`baseline`, `host-scaling`, `process-scaling`], `--physical-hosts`, and `--workers` for each of the 4 configurations: `2hosts-baseline`, `3hosts-host-scaling`, `2hosts-2procs-process-scaling`, `3hosts-2procs-process-scaling`):
```powershell
python scripts/benchmark_runner.py `
  --design design-a `
  --config-label 3hosts-host-scaling `
  --scaling-type host-scaling `
  --physical-hosts 3 `
  --gateway-url http://10.22.146.70:8080 `
  --workers http://10.22.146.70:7000,http://<PC2-IP>:7000,http://<PC3-IP>:7000 `
  --corpus-size 100 `
  --freshness-trials 3 `
  --source-url-template http://10.22.146.70:8900/books/%d `
  --run-id <RUN_ID>
```

To evaluate Search latency and publication delay across progressively larger indexes (e.g., 25, 50, and 100 books with the exact same query mix), pass `--corpus-sweep`:
```powershell
python scripts/benchmark_runner.py `
  --design design-a `
  --config-label 3hosts-corpus-sweep `
  --scaling-type host-scaling `
  --physical-hosts 3 `
  --gateway-url http://10.22.146.70:8080 `
  --workers http://10.22.146.70:7000,http://<PC2-IP>:7000,http://<PC3-IP>:7000 `
  --corpus-sweep 25,50,100 `
  --freshness-trials 2 `
  --source-url-template http://10.22.146.70:8900/books/%d `
  --run-id <RUN_ID>_sweep
```

### 4. Query Equivalence Gate (Design A vs. Design B)
```powershell
# After Design A corpus load:
python scripts/verify_equivalence.py capture --url http://10.22.146.70:8080 --label design-a --out benchmarks/runs/golden_design_a.json

# After Design B corpus load:
python scripts/verify_equivalence.py compare --url http://10.22.146.70:8080 --label design-b --golden benchmarks/runs/golden_design_a.json
```

### 5. Chaos / Node-Loss & Integrity Verification
```powershell
python scripts/chaos_runner.py `
  --design design-b `
  --scenario 1node-loss `
  --concurrent-losses 1 `
  --fault-type container-kill `
  --affected-hosts "PC2 (pc2-w1)" `
  --gateway-url http://10.22.146.70:8080 `
  --consul-url http://10.22.146.70:8500 `
  --surviving-workers http://10.22.146.70:7000,http://<PC3-IP>:7000 `
  --all-workers http://10.22.146.70:7000,http://<PC2-IP>:7000,http://<PC3-IP>:7000 `
  --golden benchmarks/runs/golden_design_a.json `
  --active-book-ids 15092,18200 `
  --source-url-template http://10.22.146.70:8900/books/%d
```
