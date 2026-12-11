### Application Workers (Node-by-Task Matrix)

| Worker ID | Host | Design | Ingest Evidence (`task_id` / `book_id`) | Index Evidence (`task_id` / `book_id`) | Search Evidence (`request_id` / `X-Served-By`) |
|---|---|---|---|---|---|
| `pc1-w1` | `pc1` (10.22.146.67) | `design-b` | `crawl-a1a72cd4b2e6` (book `1342`, downloaded) | `index-906c2f32e783` (book `1342`, indexed) | `20261211T143549Z_node_task_matrix-search-pc1-w1` (`pc1-w1@pc1`, v1, matches=1) |
| `pc2-w1` | `pc2` (10.22.146.86) | `design-b` | `crawl-d5ff6927eeba` (book `11`, downloaded) | `index-c3961d9bc889` (book `11`, indexed) | `20261211T143549Z_node_task_matrix-search-pc2-w1` (`pc2-w1@pc2`, v2, matches=2) |
| `pc3-w1` | `pc3` (10.22.146.68) | `design-b` | `crawl-50858b426305` (book `84`, downloaded) | `index-ed6bfa972579` (book `84`, indexed) | `20261211T143549Z_node_task_matrix-search-pc3-w1` (`pc3-w1@pc3`, v3, matches=3) |

### Supporting Infrastructure (Non-Worker Components)

| Component | Role | Endpoint / Transport |
|---|---|---|
| `NGINX + Consul Template` | Public Search Gateway (GET /api/v1/search -> /search; blocks /internal/*) | `http://10.22.146.67:8080` |
| `Consul` | Service registry, 2s /internal/ready checks | `http://10.22.146.67:8500` |
| `Embedded Hazelcast 5.5.0` | In-process cluster mesh inside workers (no external broker/object store required) | `cluster TCP/IP :5701` |
