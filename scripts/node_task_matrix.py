#!/usr/bin/env python3
"""Demonstrate interchangeable workers by rotating ingest/index/search roles and recording evidence."""

import argparse
import json
from pathlib import Path
import sys
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.parse
import urllib.request


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BOOK_IDS = REPO_ROOT / "control" / "downloaded_books_time_based.txt"
DEFAULT_RUNS_DIR = REPO_ROOT / "benchmarks" / "runs"


def http_request(
    url: str,
    method: str = "GET",
    payload: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: float = 15.0,
) -> Tuple[int, Dict[str, str], Dict[str, Any]]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if payload is not None:
        req.add_header("Content-Type", "application/json")
    if headers:
        for k, v in headers.items():
            req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            body = json.loads(resp.read().decode("utf-8"))
            return resp.status, resp_headers, body
    except urllib.error.HTTPError as exc:
        resp_headers = {k.lower(): v for k, v in exc.headers.items()}
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = {"raw": raw}
        return exc.code, resp_headers, body


def load_book_ids(path: Path) -> List[int]:
    ids: List[int] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and line.isdigit():
            ids.append(int(line))
    return ids


def wait_until_ready(worker_url: str, timeout_s: float = 15.0) -> Tuple[bool, Dict[str, Any]]:
    deadline = time.monotonic() + timeout_s
    last_body: Dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            status, _, body = http_request(f"{worker_url}/internal/ready", timeout=5.0)
            last_body = body
            if status == 200 and body.get("ready") is True:
                return True, body
        except Exception as exc:
            last_body = {"error": str(exc)}
        time.sleep(0.25)
    return False, last_body


def build_supporting_infrastructure(
    rows: List[Dict[str, Any]],
    gateway_url: Optional[str],
    consul_url: Optional[str],
) -> List[Dict[str, str]]:
    designs = sorted({str(r.get("design_mode", "")) for r in rows if r.get("design_mode")})
    infra: List[Dict[str, str]] = [
        {
            "component": "NGINX + Consul Template",
            "role": "Public Search Gateway (GET /api/v1/search -> /search; blocks /internal/*)",
            "endpoint": gateway_url.rstrip("/") if gateway_url else "gateway:8080 (not passed)",
        },
        {
            "component": "Consul",
            "role": "Service registry, 2s /internal/ready checks"
            + (" & KV/session publisher lock" if "design-a" in designs else ""),
            "endpoint": consul_url.rstrip("/") if consul_url else "consul:8500 (not passed)",
        },
    ]
    if "design-a" in designs:
        infra.extend(
            [
                {
                    "component": "RabbitMQ",
                    "role": "Durable work queues (crawl.tasks, index.tasks) & index.published fanout",
                    "endpoint": "amqp://infra-host:5672",
                },
                {
                    "component": "MinIO",
                    "role": "Object store for books (datalake), index-deltas, and SQLite snapshots",
                    "endpoint": "http://infra-host:9000",
                },
            ]
        )
    if "design-b" in designs:
        infra.append(
            {
                "component": "Embedded Hazelcast 5.5.0",
                "role": "In-process cluster mesh inside workers (no external broker/object store required)",
                "endpoint": "cluster TCP/IP :5701",
            }
        )
    return infra


def render_markdown_table(
    rows: List[Dict[str, Any]],
    supporting_infra: Optional[List[Dict[str, str]]] = None,
) -> str:
    lines = [
        "### Application Workers (Node-by-Task Matrix)",
        "",
        "| Worker ID | Host | Design | Ingest Evidence (`task_id` / `book_id`) | Index Evidence (`task_id` / `book_id`) | Search Evidence (`request_id` / `X-Served-By`) |",
        "|---|---|---|---|---|---|",
    ]
    for row in rows:
        ing = row.get("ingest", {})
        idx = row.get("index", {})
        srch = row.get("search", {})
        ing_cell = (
            f"`{ing.get('task_id', 'ERR')}` (book `{ing.get('book_id', '-')}`, {ing.get('status', 'err')})"
            if ing.get("ok")
            else f"FAILED: {ing.get('error', 'unknown')}"
        )
        idx_cell = (
            f"`{idx.get('task_id', 'ERR')}` (book `{idx.get('book_id', '-')}`, {idx.get('status', 'err')})"
            if idx.get("ok")
            else f"FAILED: {idx.get('error', 'unknown')}"
        )
        srch_cell = (
            f"`{srch.get('request_id', 'ERR')}` (`{srch.get('served_by', '-')}`, v{srch.get('index_version', '?')}, matches={srch.get('total_matches', 0)})"
            if srch.get("ok")
            else f"FAILED: {srch.get('error', 'unknown')}"
        )
        lines.append(
            f"| `{row.get('worker_id', '?')}` | `{row.get('host', '?')}` ({row.get('host_ip', '?')}) | `{row.get('design_mode', '?')}` | {ing_cell} | {idx_cell} | {srch_cell} |"
        )
    if supporting_infra:
        lines.extend(
            [
                "",
                "### Supporting Infrastructure (Non-Worker Components)",
                "",
                "| Component | Role | Endpoint / Transport |",
                "|---|---|---|",
            ]
        )
        for item in supporting_infra:
            lines.append(
                f"| `{item['component']}` | {item['role']} | `{item['endpoint']}` |"
            )
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify and document interchangeable worker roles across cluster nodes.")
    parser.add_argument("--workers", required=True, help="Comma-separated internal worker URLs")
    parser.add_argument("--gateway-url", default=None, help="Optional public gateway URL for routed sanity check")
    parser.add_argument("--consul-url", default=None, help="Optional Consul HTTP URL recorded in supporting infrastructure")
    parser.add_argument("--book-ids", default=None, help="Optional comma-separated book IDs (one per worker)")
    parser.add_argument("--book-ids-file", type=Path, default=DEFAULT_BOOK_IDS)
    parser.add_argument("--source-url-template", default=None, help="Optional book mirror template (e.g. http://<ip>:8900/books/%%d)")
    parser.add_argument("--query", default="the", help="Search query used to verify search execution (default: the)")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_RUNS_DIR)
    args = parser.parse_args()

    worker_urls = [w.strip().rstrip("/") for w in args.workers.split(",") if w.strip()]
    if not worker_urls:
        print("At least one worker URL is required", file=sys.stderr)
        return 1

    if args.book_ids:
        book_ids = [int(x.strip()) for x in args.book_ids.split(",") if x.strip()]
    else:
        book_ids = load_book_ids(args.book_ids_file)[: len(worker_urls)]

    if len(book_ids) < len(worker_urls):
        print(f"Need at least {len(worker_urls)} book IDs, got {len(book_ids)}", file=sys.stderr)
        return 1

    ts_tag = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    run_id = args.run_id or f"{ts_tag}_node_task_matrix"
    run_dir = args.out_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    initial_states: Dict[str, Dict[str, Any]] = {}
    for url in worker_urls:
        status, _, info = http_request(f"{url}/internal/info", timeout=10.0)
        if status != 200:
            print(f"Failed to query {url}/internal/info: HTTP {status}", file=sys.stderr)
            return 1
        initial_states[url] = info

    matrix_rows: List[Dict[str, Any]] = []
    all_passed = True

    try:
        for idx, url in enumerate(worker_urls):
            info = initial_states[url]
            worker_id = info.get("worker_id", url)
            host = info.get("host", "unknown")
            host_ip = info.get("host_ip", "unknown")
            design_mode = info.get("design_mode", "unknown")
            book_id = book_ids[idx]

            row: Dict[str, Any] = {
                "url": url,
                "worker_id": worker_id,
                "host": host,
                "host_ip": host_ip,
                "design_mode": design_mode,
                "original_roles": info.get("roles", []),
            }

            # 1. Ingest role
            try:
                st, _, role_resp = http_request(
                    f"{url}/internal/roles", method="POST", payload={"roles": ["ingest"]}
                )
                if st != 200:
                    raise RuntimeError(f"role update failed: HTTP {st} {role_resp}")
                ing_payload: Dict[str, Any] = {"run_id": run_id}
                if args.source_url_template:
                    ing_payload["source_url"] = (
                        args.source_url_template % book_id
                        if "%d" in args.source_url_template
                        else f"{args.source_url_template}/{book_id}"
                    )
                st_ing, _, ing_resp = http_request(
                    f"{url}/internal/ingest/{book_id}", method="POST", payload=ing_payload, timeout=30.0
                )
                if st_ing != 200:
                    raise RuntimeError(f"ingest failed: HTTP {st_ing} {ing_resp}")
                row["ingest"] = {
                    "ok": True,
                    "book_id": book_id,
                    "task_id": ing_resp.get("task_id"),
                    "status": ing_resp.get("status"),
                    "doc_sha256": ing_resp.get("doc_sha256"),
                    "worker_id": ing_resp.get("worker_id", worker_id),
                    "host": host,
                }
            except Exception as exc:
                all_passed = False
                row["ingest"] = {"ok": False, "book_id": book_id, "error": str(exc)}

            # 2. Index role
            try:
                st, _, role_resp = http_request(
                    f"{url}/internal/roles", method="POST", payload={"roles": ["index"]}
                )
                if st != 200:
                    raise RuntimeError(f"role update failed: HTTP {st} {role_resp}")
                st_idx, _, idx_resp = http_request(
                    f"{url}/internal/index/{book_id}", method="POST", payload={"run_id": run_id}, timeout=60.0
                )
                if st_idx != 200:
                    raise RuntimeError(f"index failed: HTTP {st_idx} {idx_resp}")
                row["index"] = {
                    "ok": True,
                    "book_id": book_id,
                    "task_id": idx_resp.get("task_id"),
                    "status": idx_resp.get("status"),
                    "worker_id": idx_resp.get("worker_id", worker_id),
                    "host": host,
                }
            except Exception as exc:
                all_passed = False
                row["index"] = {"ok": False, "book_id": book_id, "error": str(exc)}

            # 3. Search role
            try:
                st, _, role_resp = http_request(
                    f"{url}/internal/roles", method="POST", payload={"roles": ["search"]}
                )
                if st != 200:
                    raise RuntimeError(f"role update failed: HTTP {st} {role_resp}")
                ready_ok, ready_body = wait_until_ready(url, timeout_s=15.0)
                if not ready_ok:
                    raise RuntimeError(f"worker did not become ready: {ready_body}")

                req_id = f"{run_id}-search-{worker_id}"
                qs = urllib.parse.urlencode({"q": args.query, "limit": 5})
                st_s, hdrs, s_body = http_request(
                    f"{url}/search?{qs}",
                    headers={"X-Request-Id": req_id},
                    timeout=15.0,
                )
                if st_s != 200:
                    raise RuntimeError(f"search failed: HTTP {st_s} {s_body}")
                row["search"] = {
                    "ok": True,
                    "request_id": hdrs.get("x-request-id", req_id),
                    "served_by": hdrs.get("x-served-by"),
                    "index_version": hdrs.get("x-index-version"),
                    "total_matches": s_body.get("total_matches", 0),
                    "query": args.query,
                    "host": host,
                }
            except Exception as exc:
                all_passed = False
                row["search"] = {"ok": False, "error": str(exc)}

            matrix_rows.append(row)
    finally:
        for url, info in initial_states.items():
            orig_roles = info.get("roles", ["ingest", "index", "search"])
            try:
                http_request(f"{url}/internal/roles", method="POST", payload={"roles": orig_roles}, timeout=5.0)
            except Exception:
                pass

    gateway_check = None
    if args.gateway_url:
        gw_req_id = f"{run_id}-gateway-check"
        qs = urllib.parse.urlencode({"q": args.query, "limit": 5})
        try:
            st_gw, hdrs_gw, body_gw = http_request(
                f"{args.gateway_url.rstrip('/')}/api/v1/search?{qs}",
                headers={"X-Request-Id": gw_req_id},
                timeout=10.0,
            )
            gateway_check = {
                "ok": st_gw == 200,
                "status": st_gw,
                "request_id": hdrs_gw.get("x-request-id", gw_req_id),
                "served_by": hdrs_gw.get("x-served-by"),
                "upstream": hdrs_gw.get("x-gateway-upstream"),
                "total_matches": body_gw.get("total_matches"),
            }
        except Exception as exc:
            gateway_check = {"ok": False, "error": str(exc)}

    supporting_infra = build_supporting_infrastructure(matrix_rows, args.gateway_url, args.consul_url)
    markdown = render_markdown_table(matrix_rows, supporting_infra)
    output_json = {
        "run_id": run_id,
        "timestamp_utc": ts_tag,
        "all_passed": all_passed,
        "workers": matrix_rows,
        "supporting_infrastructure": supporting_infra,
        "gateway_check": gateway_check,
    }
    (run_dir / "node_task_matrix.json").write_text(json.dumps(output_json, indent=2), encoding="utf-8")
    (run_dir / "node_task_matrix.md").write_text(markdown, encoding="utf-8")

    print(markdown)
    print(f"Saved evidence -> {run_dir}")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
