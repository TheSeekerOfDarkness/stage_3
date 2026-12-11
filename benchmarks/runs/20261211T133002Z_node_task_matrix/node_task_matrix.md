### Application Workers (Node-by-Task Matrix)

| Worker ID | Host | Design | Ingest Evidence (`task_id` / `book_id`) | Index Evidence (`task_id` / `book_id`) | Search Evidence (`request_id` / `X-Served-By`) |
|---|---|---|---|---|---|
| `pc1-w1` | `pc1` (10.22.146.67) | `design-a` | `crawl-5b4b7f226cdb` (book `1342`, downloaded) | `index-af4da6b47256` (book `1342`, delta_written) | `20261211T133002Z_node_task_matrix-search-pc1-w1` (`pc1-w1@pc1`, v0, matches=0) |
| `pc2-w1` | `pc2` (10.22.146.86) | `design-a` | `crawl-50b58847b7f2` (book `11`, downloaded) | `index-bb24718d1523` (book `11`, delta_written) | `20261211T133002Z_node_task_matrix-search-pc2-w1` (`pc2-w1@pc2`, v0, matches=0) |
| `pc3-w1` | `pc3` (10.22.146.68) | `design-a` | `crawl-99b2fe5f146c` (book `84`, downloaded) | `index-98affd4448a5` (book `84`, delta_written) | `20261211T133002Z_node_task_matrix-search-pc3-w1` (`pc3-w1@pc3`, v1, matches=3) |

### Supporting Infrastructure (Non-Worker Components)

| Component | Role | Endpoint / Transport |
|---|---|---|
| `NGINX + Consul Template` | Public Search Gateway (GET /api/v1/search -> /search; blocks /internal/*) | `http://10.22.146.67:8080` |
| `Consul` | Service registry, 2s /internal/ready checks & KV/session publisher lock | `http://10.22.146.67:8500` |
| `RabbitMQ` | Durable work queues (crawl.tasks, index.tasks) & index.published fanout | `amqp://infra-host:5672` |
| `MinIO` | Object store for books (datalake), index-deltas, and SQLite snapshots | `http://infra-host:9000` |
