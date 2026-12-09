# Stage 3 Windows Lab Setup & Terminal Playbook (EN / ES)

**EN:** Copy-paste terminal guide for running **Design A** and **Design B** across **3 Windows PCs** (`PC1`, `PC2`, `PC3`) with Docker Desktop. All scripts, `.env` files, and ports are already configured — you only enter the 3 LAN IPs once.  
**ES:** Guía de terminal lista para copiar y pegar para ejecutar **Diseño A** y **Diseño B** en **3 PCs con Windows** (`PC1`, `PC2`, `PC3`) y Docker Desktop. Todo ya está configurado; solo hay que introducir las 3 IPs de red local una vez.

| PC | Role / Rol | Containers / Contenedores |
| --- | --- | --- |
| **PC1 (Master)** | Infra + Gateway + Corpus Mirror + Benchmarks + Worker 1 (`w1`, optional `w2`) | `consul`, `nginx-gateway`, `rabbitmq`/`minio` (Design A), `pc1-w1`, (`pc1-w2`) |
| **PC2 (Slave 1)** | Worker 1 (`w1`, optional `w2`) | `pc2-w1`, (`pc2-w2`) |
| **PC3 (Slave 2)** | Worker 1 (`w1`, optional `w2`) | `pc3-w1`, (`pc3-w2`) |

---

## Step 0: Firewall (Once) & Find IPs / Paso 0: Firewall (una vez) e IPs

**EN:** Run once in **Administrator PowerShell** if Windows Firewall blocks traffic.  
**ES:** Ejecutar una vez en **PowerShell como Administrador** si el Firewall de Windows bloquea el tráfico.

```powershell
# PC1 (Master) — Run in Admin PowerShell / Ejecutar en PowerShell Admin:
New-NetFirewallRule -DisplayName "Stage3 Master Ports" -Direction Inbound -Protocol TCP -LocalPort 8080,8500,8300,8900,5672,15672,9000,9001,7000,7001,5701,5702 -Action Allow
```

```powershell
# PC2 and PC3 (Slaves) — Run in Admin PowerShell / Ejecutar en PowerShell Admin:
New-NetFirewallRule -DisplayName "Stage3 Worker Ports" -Direction Inbound -Protocol TCP -LocalPort 7000,7001,5701,5702 -Action Allow
```

**EN:** On **ALL 3 PCs**, print the Ethernet IPv4 address.  
**ES:** En **los 3 PCs**, ver la dirección IPv4 Ethernet.

```powershell
ipconfig | findstr /i "IPv4"
```

---

## Step 1: Sync Repo & Set IPs (ALL 3 PCs) / Paso 1: Actualizar repo y configurar IPs (los 3 PCs)

**EN:** Open PowerShell inside `stage_3` on **PC1, PC2, and PC3**. Replace the 3 IPs once below and run this block in **every terminal** you open (all later commands reuse `$PC1`, `$PC2`, `$PC3`).  
**ES:** Abre PowerShell dentro de `stage_3` en **PC1, PC2 y PC3**. Sustituye las 3 IPs abajo y ejecuta este bloque en **cada terminal** que abras (todos los comandos siguientes reutilizan `$PC1`, `$PC2`, `$PC3`).

```powershell
git pull
$PC1 = "10.22.146.70"   # PC1 IP / IP de PC1
$PC2 = "10.22.146.71"   # PC2 IP / IP de PC2
$PC3 = "10.22.146.72"   # PC3 IP / IP de PC3
python scripts/set_lab_ips.py --pc1 $PC1 --pc2 $PC2 --pc3 $PC3
```

---

## Step 2: Start Corpus Mirror on PC1 / Paso 2: Iniciar espejo del corpus en PC1

**EN:** Keep this running in **PC1 Terminal 1** during all Design A & Design B runs.  
**ES:** Déjalo abierto en **PC1 Terminal 1** durante todas las pruebas de Diseño A y Diseño B.

```powershell
# PC1 (Terminal 1):
python scripts/corpus_server.py --host 0.0.0.0 --port 8900
```

**EN:** Quick check from **PC1 Terminal 2** (`{"status": "ok", "book_count": 106}`).  
**ES:** Comprobación rápida desde **PC1 Terminal 2** (`{"status": "ok", "book_count": 106}`).

```powershell
Invoke-RestMethod "http://${PC1}:8900/health"
```

---

## Step 3: Design A — Start Containers & Verify / Paso 3: Diseño A — Arrancar y verificar

> **EN:** Leave `PC3` stopped for now if you want to test `--join-from-stopped` in Step 4.2 first; otherwise start all 3 PCs.  
> **ES:** Deja `PC3` apagado de momento si quieres medir `--join-from-stopped` primero en el Paso 4.2; si no, arranca los 3 PCs.

```powershell
# PC1 (Terminal 2): Build & start Infra + Master Worker 1
docker compose -f deployments/design-a/docker-compose.lab-infra.yml --env-file deployments/design-a/.env.infra up -d --build
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master up -d --build
```

```powershell
# PC2: Build & start Slave Worker 1
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2 up -d --build
```

```powershell
# PC3: Build & start Slave Worker 1 (or wait until Step 4.2 --join-from-stopped)
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc3 up -d --build
```

**EN:** Verify on **PC1** once workers are up (all passing workers in Consul, NGINX upstream, public `200`, blocked `/internal/health` = `404`).  
**ES:** Verifica en **PC1** cuando estén arrancados (workers passing en Consul, upstream NGINX, ruta pública `200`, `/internal/health` bloqueado = `404`).

```powershell
# PC1 (Verification / Verificación):
Invoke-RestMethod "http://${PC1}:8500/v1/health/service/search-service?passing=true" | ForEach-Object { "$($_.Service.ID) -> $($_.Service.Address):$($_.Service.Port)" }
docker exec designa_lab_gateway cat /etc/nginx/conf.d/default.conf
$r = Invoke-WebRequest -Uri "http://${PC1}:8080/api/v1/search?q=alice" -UseBasicParsing
"$($r.StatusCode) | X-Served-By=$($r.Headers['X-Served-By']) | X-Gateway-Upstream=$($r.Headers['X-Gateway-Upstream']) | X-Index-Version=$($r.Headers['X-Index-Version'])"
try { Invoke-WebRequest -Uri "http://${PC1}:8080/internal/health" -UseBasicParsing } catch { $_.Exception.Response.StatusCode.value__ }
```

---

## Step 4: Design A — Benchmarks & Chaos / Paso 4: Diseño A — Benchmarks y Caos

### 4.1 Discovery Trace (`trace_discovery.py`) / Traza de descubrimiento

**EN:** First run with `PC3` still stopped (or stop it with `down`) to measure cold boot + Consul join; then run standard drain/resume trace on `PC2`.  
**ES:** Primero con `PC3` apagado (o páralo con `down`) para medir arranque en frío + entrada en Consul; luego la traza normal sobre `PC2`.

```powershell
# PC1 — Cold join trace (when prompted, run PC3 `up -d --build` and press ENTER):
# PC1 — Traza desde apagado (cuando lo pida, lanza `up -d --build` en PC3 y pulsa ENTER):
python scripts/trace_discovery.py `
  --gateway-url "http://${PC1}:8080" `
  --consul-url "http://${PC1}:8500" `
  --target-worker "http://${PC3}:7000" `
  --join-from-stopped

# PC1 — Standard drain / leave / recover trace on PC2 (with PC1, PC2, PC3 running):
# PC1 — Traza normal de salida/recuperación en PC2 (con PC1, PC2 y PC3 activos):
python scripts/trace_discovery.py `
  --gateway-url "http://${PC1}:8080" `
  --consul-url "http://${PC1}:8500" `
  --target-worker "http://${PC2}:7000"
```

### 4.2 Node-by-Task Matrix (`node_task_matrix.py`) / Matriz nodo × tarea

**EN:** Proves every worker on all 3 PCs can run `ingest`, `index`, and `search`.  
**ES:** Demuestra que cada worker de los 3 PCs ejecuta `ingest`, `index` y `search`.

```powershell
# PC1:
python scripts/node_task_matrix.py `
  --workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --gateway-url "http://${PC1}:8080" `
  --consul-url "http://${PC1}:8500" `
  --source-url-template "http://${PC1}:8900/books/%d"
```

### 4.3 Clean Reset Helper (Design A) / Reinicio limpio entre ejecuciones (Diseño A)

**EN:** Run on all active PCs before each independent benchmark run so MinIO, RabbitMQ, and local SQLite start empty.  
**ES:** Ejecútalo en los PCs activos antes de cada benchmark independiente para empezar con MinIO, RabbitMQ y SQLite vacíos.

```powershell
# On PC2 / En PC2:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2 down
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2-w2 down 2>$null
Remove-Item -Recurse -Force data\* -ErrorAction SilentlyContinue
```

```powershell
# On PC3 / En PC3:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc3 down
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc3-w2 down 2>$null
Remove-Item -Recurse -Force data\* -ErrorAction SilentlyContinue
```

```powershell
# On PC1 / En PC1:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master down
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master-w2 down 2>$null
docker compose -f deployments/design-a/docker-compose.lab-infra.yml --env-file deployments/design-a/.env.infra down -v
Remove-Item -Recurse -Force data\* -ErrorAction SilentlyContinue
docker compose -f deployments/design-a/docker-compose.lab-infra.yml --env-file deployments/design-a/.env.infra up -d
```

**EN:** Then bring back up only the worker containers needed for the next config below.  
**ES:** Después vuelve a levantar solo los workers necesarios para la siguiente configuración.

### 4.4 Resource Sampler (Run During Every Benchmark) / Muestreo de recursos (en cada benchmark)

**EN:** Before pressing ENTER on `benchmark_runner.py` in **PC1**, start `sample_resources.py` on **each active PC** using the exact same `$RUN` ID. Press `Ctrl+C` on every PC right after the benchmark finishes.  
**ES:** Antes de lanzar `benchmark_runner.py` en **PC1**, arranca `sample_resources.py` en **cada PC activo** con el mismo `$RUN`. Pulsa `Ctrl+C` en cada PC justo al terminar el benchmark.

```powershell
# PC1 (use matching RUN ID / usar el mismo RUN ID):
$RUN = "design-a-2hosts-baseline"
python scripts/sample_resources.py --run-id $RUN --host-label pc1

# PC2:
$RUN = "design-a-2hosts-baseline"
python scripts/sample_resources.py --run-id $RUN --host-label pc2

# PC3 (when PC3 participates / cuando participe PC3):
$RUN = "design-a-3hosts-host-scaling"
python scripts/sample_resources.py --run-id $RUN --host-label pc3
```

### 4.5 Four Scaling Configurations + Corpus Sweep / 4 configuraciones + barrido de corpus

#### Config 1 — `2hosts-baseline` (`PC1 w1` + `PC2 w1`; `PC3` stopped / `PC3` apagado)

```powershell
# Start workers / Arrancar workers (after Step 4.3 clean reset):
# PC1:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master up -d
# PC2:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2 up -d

# PC1 (Benchmark):
$RUN = "design-a-2hosts-baseline"
python scripts/benchmark_runner.py `
  --design design-a --config-label 2hosts-baseline --scaling-type baseline --physical-hosts 2 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC2}:7000" `
  --corpus-size 100 --freshness-trials 3 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN
```

#### Config 2 — `3hosts-host-scaling` (`PC1 w1` + `PC2 w1` + `PC3 w1`)

**EN:** Also capture golden query results right after Config 2 finishes (while all 100 books are indexed).  
**ES:** Guarda también los resultados golden justo al terminar la Config 2 (con los 100 libros indexados).

```powershell
# Start workers / Arrancar workers (after Step 4.3 clean reset):
# PC1:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master up -d
# PC2:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2 up -d
# PC3:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc3 up -d

# PC1 (Benchmark):
$RUN = "design-a-3hosts-host-scaling"
python scripts/benchmark_runner.py `
  --design design-a --config-label 3hosts-host-scaling --scaling-type host-scaling --physical-hosts 3 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --corpus-size 100 --freshness-trials 3 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN

# PC1 — Capture Golden Equivalence baseline / Guardar baseline Golden de equivalencia:
python scripts/verify_equivalence.py capture --url "http://${PC1}:8080" --label design-a --out benchmarks/runs/golden_design_a.json
```

#### Config 2b — Corpus Sweep `25,50,100` / Barrido de tamaño `25,50,100` (`PC1 w1` + `PC2 w1` + `PC3 w1`)

```powershell
# After Step 4.3 clean reset + PC1/PC2/PC3 w1 started:
# PC1 (Sweep Benchmark):
$RUN = "design-a-3hosts-corpus-sweep"
python scripts/benchmark_runner.py `
  --design design-a --config-label 3hosts-corpus-sweep --scaling-type host-scaling --physical-hosts 3 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --corpus-sweep 25,50,100 --freshness-trials 2 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN
```

#### Config 3 — `2hosts-2procs` (`PC1 w1+w2` + `PC2 w1+w2`; `PC3` stopped / `PC3` apagado)

```powershell
# Start workers / Arrancar workers (after Step 4.3 clean reset):
# PC1:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master up -d
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master-w2 up -d
# PC2:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2 up -d
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2-w2 up -d

# PC1 (Benchmark):
$RUN = "design-a-2hosts-2procs"
python scripts/benchmark_runner.py `
  --design design-a --config-label 2hosts-2procs-process-scaling --scaling-type process-scaling --physical-hosts 2 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC1}:7001,http://${PC2}:7000,http://${PC2}:7001" `
  --corpus-size 100 --freshness-trials 3 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN
```

#### Config 4 — `3hosts-2procs` (`PC1 w1+w2` + `PC2 w1+w2` + `PC3 w1+w2`)

```powershell
# Start workers / Arrancar workers (after Step 4.3 clean reset):
# PC1:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master up -d
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.master-w2 up -d
# PC2:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2 up -d
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc2-w2 up -d
# PC3:
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc3 up -d
docker compose -f deployments/design-a/docker-compose.lab-worker.yml --env-file deployments/design-a/.env.pc3-w2 up -d

# PC1 (Benchmark):
$RUN = "design-a-3hosts-2procs"
python scripts/benchmark_runner.py `
  --design design-a --config-label 3hosts-2procs-process-scaling --scaling-type process-scaling --physical-hosts 3 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC1}:7001,http://${PC2}:7000,http://${PC2}:7001,http://${PC3}:7000,http://${PC3}:7001" `
  --corpus-size 100 --freshness-trials 3 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN
```

### 4.6 Design A Chaos Tests / Pruebas de caos (Diseño A)

**EN:** Start with 3 healthy `w1` workers (`PC1 w1`, `PC2 w1`, `PC3 w1`) and the corpus loaded. When `chaos_runner.py` pauses and prompts you: run the kill command on the slave PC(s) and press ENTER; when it prompts to restore, run `docker start` and press ENTER.  
**ES:** Parte con los 3 `w1` sanos y el corpus cargado. Cuando `chaos_runner.py` pause y te avise: ejecuta `docker kill` en el/los PC(s) indicados y pulsa ENTER; cuando pida restaurar, ejecuta `docker start` y pulsa ENTER.

```powershell
# PC1 — Scenario 1: 1-node loss (PC2) / Pérdida de 1 nodo (PC2)
python scripts/chaos_runner.py `
  --design design-a --scenario 1node-loss --concurrent-losses 1 --fault-type container-kill `
  --affected-hosts "PC2 (pc2-w1)" `
  --gateway-url "http://${PC1}:8080" --consul-url "http://${PC1}:8500" `
  --surviving-workers "http://${PC1}:7000,http://${PC3}:7000" `
  --all-workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --golden benchmarks/runs/golden_design_a.json `
  --active-book-ids 15092,18200 --source-url-template "http://${PC1}:8900/books/%d"

# On PC2 during fault / En PC2 cuando pida el fallo:
docker kill pc2-w1
# On PC2 on restore / En PC2 cuando pida restaurar:
docker start pc2-w1
```

```powershell
# PC1 — Scenario 2: 2-node concurrent loss (PC2 + PC3) / Pérdida simultánea de 2 nodos
python scripts/chaos_runner.py `
  --design design-a --scenario 2node-loss --concurrent-losses 2 --fault-type container-kill `
  --affected-hosts "PC2 (pc2-w1), PC3 (pc3-w1)" `
  --gateway-url "http://${PC1}:8080" --consul-url "http://${PC1}:8500" `
  --surviving-workers "http://${PC1}:7000" `
  --all-workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --golden benchmarks/runs/golden_design_a.json `
  --active-book-ids 15092,18200 --source-url-template "http://${PC1}:8900/books/%d"

# On PC2 & PC3 during fault / En PC2 y PC3 cuando pida el fallo:
docker kill pc2-w1   # (PC2)
docker kill pc3-w1   # (PC3)
# On PC2 & PC3 on restore / En PC2 y PC3 cuando pida restaurar:
docker start pc2-w1  # (PC2)
docker start pc3-w1  # (PC3)
```

---

## Step 5: Switch Design A → Design B / Paso 5: Cambiar de Diseño A a Diseño B

**EN:** Run the Design A clean reset (Step 4.3) on **PC2, PC3, and PC1** (`down -v` + `Remove-Item data\*`), but **do not** bring Design A back up. Then start Design B (**no `--build` needed for workers** because `stage3-worker:latest` is shared).  
**ES:** Ejecuta la limpieza del Paso 4.3 en **PC2, PC3 y PC1** (`down -v` + `Remove-Item data\*`), pero **no** vuelvas a levantar Diseño A. Luego arranca Diseño B (**no hace falta `--build`** en los workers porque comparten la imagen `stage3-worker:latest`).

```powershell
# PC1: Start Gateway + Master Design B Worker 1
docker compose -f deployments/gateway/docker-compose.lab.yml --env-file deployments/gateway/.env.master up -d --build
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.master up -d
```

```powershell
# PC2: Start Design B Slave Worker 1
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc2 up -d
```

```powershell
# PC3: Start Design B Slave Worker 1 (or hold off if running --join-from-stopped first)
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3 up -d
```

**EN:** Verify on **PC1** (`member_count: 3`, `cluster_safe: true`, Consul 3 passing workers, plus distributed executor evidence).  
**ES:** Verifica en **PC1** (`member_count: 3`, `cluster_safe: true`, 3 workers passing en Consul y prueba de ejecución distribuida).

```powershell
# PC1 (Verification / Verificación):
Invoke-RestMethod "http://${PC1}:8500/v1/health/service/search-service?passing=true" | ForEach-Object { "$($_.Service.ID) -> $($_.Service.Address):$($_.Service.Port)" }
Invoke-RestMethod "http://${PC1}:7000/internal/cluster/partitions" | ConvertTo-Json -Depth 5
Invoke-RestMethod -Method Post -Uri "http://${PC1}:7000/internal/cluster/exec-demo" -ContentType "application/json" -Body '{"payload":"stage3-demo"}' | ConvertTo-Json -Depth 5
```

---

## Step 6: Design B — Benchmarks & Chaos / Paso 6: Diseño B — Benchmarks y Caos

### 6.1 Discovery Trace & Matrix / Traza de descubrimiento y matriz

```powershell
# PC1 — Discovery (drain/resume on PC2; add --join-from-stopped on PC3 if testing from stopped):
python scripts/trace_discovery.py --gateway-url "http://${PC1}:8080" --consul-url "http://${PC1}:8500" --target-worker "http://${PC2}:7000"

# PC1 — Node-by-task matrix:
python scripts/node_task_matrix.py `
  --workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --gateway-url "http://${PC1}:8080" `
  --consul-url "http://${PC1}:8500" `
  --source-url-template "http://${PC1}:8900/books/%d"
```

### 6.2 Clean Reset Helper (Design B) / Reinicio limpio entre ejecuciones (Diseño B)

**EN:** Restart all active Design B worker containers so in-memory Hazelcast `IMap`s and `IQueue`s start empty.  
**ES:** Reinicia todos los contenedores worker activos de Diseño B para vaciar los `IMap`s e `IQueue`s en memoria de Hazelcast.

```powershell
# On PC1 / En PC1:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.master restart
# On PC2 / En PC2:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc2 restart
# On PC3 / En PC3:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3 restart
```

### 6.3 Four Scaling Configurations + Corpus Sweep / 4 configuraciones + barrido de corpus

> **EN:** Remember to run `sample_resources.py --run-id $RUN --host-label pc1|pc2|pc3` on each active PC during every run (stop with `Ctrl+C` right after).  
> **ES:** Recuerda ejecutar `sample_resources.py --run-id $RUN --host-label pc1|pc2|pc3` en cada PC activo durante cada prueba (`Ctrl+C` al terminar).

#### Config 1 — `2hosts-baseline` (`PC1 w1` + `PC2 w1`; stop `PC3` with `down` / apagar `PC3` con `down`)

```powershell
# PC3 (stop temporarily / parar temporalmente):
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3 down

# PC1 & PC2: run Step 6.2 restart, start sample_resources.py, then on PC1:
$RUN = "design-b-2hosts-baseline"
python scripts/benchmark_runner.py `
  --design design-b --config-label 2hosts-baseline --scaling-type baseline --physical-hosts 2 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC2}:7000" `
  --corpus-size 100 --freshness-trials 3 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN
```

#### Config 2 — `3hosts-host-scaling` (`PC1 w1` + `PC2 w1` + `PC3 w1`) + Equivalence Check / Equivalencia

```powershell
# Bring PC3 back up / Volver a arrancar PC3, then restart all 3 workers (Step 6.2):
# PC3:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3 up -d

# PC1 (Benchmark):
$RUN = "design-b-3hosts-host-scaling"
python scripts/benchmark_runner.py `
  --design design-b --config-label 3hosts-host-scaling --scaling-type host-scaling --physical-hosts 3 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --corpus-size 100 --freshness-trials 3 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN

# PC1 — Verify query equivalence against Design A / Verificar equivalencia frente a Diseño A:
python scripts/verify_equivalence.py compare --url "http://${PC1}:8080" --label design-b --golden benchmarks/runs/golden_design_a.json
```

#### Config 2b — Corpus Sweep `25,50,100` / Barrido `25,50,100` (`PC1 w1` + `PC2 w1` + `PC3 w1`)

```powershell
# Restart all 3 workers first (Step 6.2), then on PC1:
$RUN = "design-b-3hosts-corpus-sweep"
python scripts/benchmark_runner.py `
  --design design-b --config-label 3hosts-corpus-sweep --scaling-type host-scaling --physical-hosts 3 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --corpus-sweep 25,50,100 --freshness-trials 2 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN
```

#### Config 3 & Config 4 — 2 Processes per Host / 2 procesos por PC (`2hosts-2procs` & `3hosts-2procs`)

**EN:** First run `--include-w2-members` on **PC1, PC2, PC3** so `w1` and `w2` both know about ports `5701` and `5702`, then recreate containers cleanly.  
**ES:** Primero ejecuta `--include-w2-members` en **PC1, PC2 y PC3** para que `w1` y `w2` conozcan los puertos `5701` y `5702`, y recrea los contenedores.

```powershell
# ALL 3 PCs / En los 3 PCs:
python scripts/set_lab_ips.py --pc1 $PC1 --pc2 $PC2 --pc3 $PC3 --include-w2-members
```

```powershell
# Config 3 (2hosts-2procs): stop PC3 completely (`down`), start w1+w2 on PC1 and PC2:
# PC3:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3 down
# PC1:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.master up -d --force-recreate
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.master-w2 up -d --force-recreate
# PC2:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc2 up -d --force-recreate
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc2-w2 up -d --force-recreate

# PC1 (Benchmark Config 3):
$RUN = "design-b-2hosts-2procs"
python scripts/benchmark_runner.py `
  --design design-b --config-label 2hosts-2procs-process-scaling --scaling-type process-scaling --physical-hosts 2 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC1}:7001,http://${PC2}:7000,http://${PC2}:7001" `
  --corpus-size 100 --freshness-trials 3 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN
```

```powershell
# Config 4 (3hosts-2procs): restart PC1 w1+w2 and PC2 w1+w2 (`restart`), bring up PC3 w1+w2:
# PC1 & PC2: restart .env.master, .env.master-w2, .env.pc2, .env.pc2-w2
# PC3:
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3 up -d --force-recreate
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3-w2 up -d --force-recreate

# PC1 (Benchmark Config 4):
$RUN = "design-b-3hosts-2procs"
python scripts/benchmark_runner.py `
  --design design-b --config-label 3hosts-2procs-process-scaling --scaling-type process-scaling --physical-hosts 3 `
  --gateway-url "http://${PC1}:8080" `
  --workers "http://${PC1}:7000,http://${PC1}:7001,http://${PC2}:7000,http://${PC2}:7001,http://${PC3}:7000,http://${PC3}:7001" `
  --corpus-size 100 --freshness-trials 3 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id $RUN
```

**EN:** After Config 4, remove the `w2` containers and reset `.env` back to 3-node mode before Chaos tests:  
**ES:** Tras la Config 4, para los contenedores `w2` y restaura los `.env` a modo de 3 nodos antes del caos:

```powershell
# ALL 3 PCs (stop w2 and restore clean 3-node member list):
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.master-w2 down 2>$null   # PC1
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc2-w2 down 2>$null      # PC2
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3-w2 down 2>$null      # PC3
python scripts/set_lab_ips.py --pc1 $PC1 --pc2 $PC2 --pc3 $PC3
# Then recreate w1 (`up -d --force-recreate`) on PC1, PC2, PC3 and load corpus once before Step 6.4.
```

### 6.4 Design B Chaos Tests / Pruebas de caos (Diseño B)

**EN:** Ensure the 3 `w1` containers (`PC1`, `PC2`, `PC3`) have the 100 books loaded (`benchmark_runner.py ... --corpus-size 100` or your previous load). Kill/start the slave containers when prompted.  
**ES:** Asegúrate de tener los 3 `w1` con los 100 libros cargados. Mata y arranca los contenedores slave cuando el script te lo pida.

```powershell
# PC1 — Scenario 1: 1-node loss (backupCount=1, PC2) / Pérdida de 1 nodo:
python scripts/chaos_runner.py `
  --design design-b --scenario 1node-loss --concurrent-losses 1 --fault-type container-kill `
  --affected-hosts "PC2 (pc2-w1)" `
  --gateway-url "http://${PC1}:8080" --consul-url "http://${PC1}:8500" `
  --surviving-workers "http://${PC1}:7000,http://${PC3}:7000" `
  --all-workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --golden benchmarks/runs/golden_design_a.json `
  --active-book-ids 15092,18200 --source-url-template "http://${PC1}:8900/books/%d"
# Wait prompt -> PC2: `docker kill pc2-w1` -> Restore prompt -> PC2: `docker start pc2-w1`

# PC1 — Scenario 2a: 2-node concurrent loss LIMIT TEST (backupCount=1, PC2 + PC3) / Prueba límite:
python scripts/chaos_runner.py `
  --design design-b --scenario 2node-loss-b1 --concurrent-losses 2 --fault-type container-kill --limit-test `
  --affected-hosts "PC2 (pc2-w1), PC3 (pc3-w1)" `
  --gateway-url "http://${PC1}:8080" --consul-url "http://${PC1}:8500" `
  --surviving-workers "http://${PC1}:7000" `
  --all-workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --golden benchmarks/runs/golden_design_a.json `
  --active-book-ids 15092,18200 --source-url-template "http://${PC1}:8900/books/%d"
# Wait prompt -> PC2 `docker kill pc2-w1` + PC3 `docker kill pc3-w1` -> Restore -> `docker start` both
```

**EN:** Scenario 2b — Switch to `HAZELCAST_BACKUP_COUNT=2`, reload corpus, and repeat 2-node concurrent loss (zero data loss expected).  
**ES:** Escenario 2b — Cambiar a `HAZELCAST_BACKUP_COUNT=2`, recargar corpus y repetir caída de 2 nodos (0 pérdida de datos esperada).

```powershell
# ALL 3 PCs: switch to backupCount=2 & recreate w1 / cambiar a backupCount=2 y recrear w1:
python scripts/set_lab_ips.py --pc1 $PC1 --pc2 $PC2 --pc3 $PC3 --backup-count 2
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.master up -d --force-recreate   # PC1
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc2 up -d --force-recreate      # PC2
docker compose -f deployments/design-b/docker-compose.lab-worker.yml --env-file deployments/design-b/.env.pc3 up -d --force-recreate      # PC3

# PC1: quick corpus load before chaos (skip freshness/search loops) / carga rápida del corpus antes del caos:
python scripts/benchmark_runner.py `
  --design design-b --config-label 3hosts-b2-preload --scaling-type host-scaling --physical-hosts 3 `
  --gateway-url "http://${PC1}:8080" --workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --corpus-size 100 --freshness-trials 0 --concurrency 1 --warmup-seconds 1 --window-seconds 2 --repetitions 1 `
  --source-url-template "http://${PC1}:8900/books/%d" --run-id design-b-b2-preload

# PC1 — Scenario 2b: 2-node concurrent loss (backupCount=2) / Pérdida de 2 nodos (backupCount=2):
python scripts/chaos_runner.py `
  --design design-b --scenario 2node-loss-b2 --concurrent-losses 2 --fault-type container-kill `
  --affected-hosts "PC2 (pc2-w1), PC3 (pc3-w1)" `
  --gateway-url "http://${PC1}:8080" --consul-url "http://${PC1}:8500" `
  --surviving-workers "http://${PC1}:7000" `
  --all-workers "http://${PC1}:7000,http://${PC2}:7000,http://${PC3}:7000" `
  --golden benchmarks/runs/golden_design_a.json `
  --active-book-ids 15092,18200 --source-url-template "http://${PC1}:8900/books/%d"
```

---

## Step 7: Collect All Results on PC1 / Paso 7: Recopilar resultados en PC1

**EN:** Copy `benchmarks/runs/<run_id>/resources_pc2*` and `resources_pc3*` from `PC2`/`PC3` into `PC1`'s `benchmarks/runs/<run_id>/` folders, verify `benchmarks/runs/manifest.csv`, then commit & push everything.  
**ES:** Copia `benchmarks/runs/<run_id>/resources_pc2*` y `resources_pc3*` desde `PC2`/`PC3` a las carpetas correspondientes en `PC1`, revisa `benchmarks/runs/manifest.csv` y haz `git commit` + `git push`.
