#!/usr/bin/env python3
"""Inject controlled node failures under load and record availability vs. integrity separately."""

import argparse
import json
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Optional
import urllib.error
import urllib.parse
import urllib.request

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import verify_integrity  # noqa: E402


REPO_ROOT = SCRIPTS_DIR.parent
DEFAULT_QUERIES = REPO_ROOT / "benchmarks" / "queries.json"
DEFAULT_DATALAKE = REPO_ROOT / "datalake"
DEFAULT_RUNS_DIR = REPO_ROOT / "benchmarks" / "runs"


def http_json(
    url: str,
    method: str = "GET",
    payload: Optional[Dict[str, Any]] = None,
    timeout: float = 10.0,
) -> Dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if payload is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def is_timeout_exception(exc: Exception) -> bool:
    if isinstance(exc, (TimeoutError, socket.timeout)):
        return True
    if isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, (TimeoutError, socket.timeout)):
        return True
    return "timed out" in str(exc).lower()


def percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, int(len(sorted_vals) * pct))
    return sorted_vals[idx]


def summarize_stage(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not records:
        return {"total_requests": 0}
    ok_recs = [r for r in records if r["status"] == 200]
    latencies = sorted(r["latency_ms"] for r in ok_recs)
    served_by: Dict[str, int] = {}
    for r in ok_recs:
        sb = r.get("served_by") or "unknown"
        served_by[sb] = served_by.get(sb, 0) + 1
    span_s = max(1.0, (records[-1]["ts_ms"] - records[0]["ts_ms"]) / 1000.0)
    return {
        "total_requests": len(records),
        "requests_ok": len(ok_recs),
        "http_errors": sum(1 for r in records if r["status"] != 200 and not r["is_timeout"]),
        "timeouts": sum(1 for r in records if r["is_timeout"]),
        "stale_or_incomplete": sum(1 for r in records if r.get("stale_or_incomplete")),
        "qps": round(len(ok_recs) / span_s, 2),
        "mean_ms": round(sum(latencies) / len(latencies), 2) if latencies else 0.0,
        "p95_ms": round(percentile(latencies, 0.95), 2),
        "max_ms": round(latencies[-1], 2) if latencies else 0.0,
        "served_by": served_by,
    }


def compute_outage_metrics(
    records: List[Dict[str, Any]],
    fault_start_ms: int,
    restore_start_ms: int,
) -> Dict[str, Any]:
    post_fault = [r for r in records if r["ts_ms"] >= fault_start_ms]
    buckets: Dict[int, Dict[str, int]] = {}
    for r in post_fault:
        sec = int((r["ts_ms"] - fault_start_ms) // 1000)
        b = buckets.setdefault(sec, {"ok": 0, "fail": 0})
        if r["status"] == 200:
            b["ok"] += 1
        else:
            b["fail"] += 1

    outage_secs = sorted(sec for sec, b in buckets.items() if b["ok"] == 0 and b["fail"] > 0)
    total_fail = sum(1 for r in post_fault if r["status"] != 200)
    total_stale = sum(1 for r in post_fault if r.get("stale_or_incomplete"))

    recovery_time_s = 0.0
    if outage_secs:
        last_outage_ms = fault_start_ms + (outage_secs[-1] + 1) * 1000
        recovered_recs = [
            r for r in post_fault if r["ts_ms"] >= last_outage_ms and r["status"] == 200
        ]
        if recovered_recs:
            recovery_time_s = round(max(0.0, (recovered_recs[0]["ts_ms"] - restore_start_ms) / 1000.0), 2)
        else:
            recovery_time_s = -1.0

    return {
        "continuously_available": len(outage_secs) == 0 and total_fail == 0,
        "outage_seconds": len(outage_secs),
        "outage_bucket_offsets_s": outage_secs,
        "post_fault_errors_and_timeouts": total_fail,
        "post_fault_stale_responses": total_stale,
        "recovery_time_after_restore_s": recovery_time_s,
    }


def trigger_action(cmd: Optional[str], prompt_msg: str) -> None:
    if cmd:
        print(f"[chaos] Executing: {cmd}")
        subprocess.run(cmd, shell=True, check=False)
    else:
        input(f"\n>>> {prompt_msg} Press ENTER when done... ")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run controlled fault-tolerance chaos experiment under live load.")
    parser.add_argument("--design", required=True, choices=["design-a", "design-b"])
    parser.add_argument("--scenario", required=True, help="Scenario name (e.g. 1node-loss, 2node-loss)")
    parser.add_argument("--concurrent-losses", type=int, default=1)
    parser.add_argument("--fault-type", default="process-stop")
    parser.add_argument("--limit-test", action="store_true", help="Mark run as beyond declared fault tolerance")
    parser.add_argument("--affected-hosts", required=True, help="Description of killed/disconnected host(s) and roles")
    parser.add_argument("--gateway-url", required=True)
    parser.add_argument("--consul-url", required=True)
    parser.add_argument("--surviving-workers", required=True, help="Comma-separated URLs of surviving workers")
    parser.add_argument("--all-workers", default=None, help="Comma-separated URLs of all workers (default: surviving)")
    parser.add_argument("--queries", type=Path, default=DEFAULT_QUERIES)
    parser.add_argument("--golden", type=Path, default=None, help="Optional golden query JSON to detect stale answers")
    parser.add_argument("--active-book-ids", default=None, help="Comma-separated book IDs to ingest/index across fault")
    parser.add_argument("--source-url-template", default=None)
    parser.add_argument("--datalake", type=Path, default=DEFAULT_DATALAKE)
    parser.add_argument("--baseline-seconds", type=int, default=15)
    parser.add_argument("--fault-seconds", type=int, default=25)
    parser.add_argument("--recovery-seconds", type=int, default=25)
    parser.add_argument("--search-concurrency", type=int, default=4)
    parser.add_argument("--timeout", type=float, default=5.0)
    parser.add_argument("--fault-cmd", default=None)
    parser.add_argument("--restore-cmd", default=None)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_RUNS_DIR)
    args = parser.parse_args()

    ts_tag = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    run_id = args.run_id or f"{ts_tag}_chaos_{args.design}_{args.scenario}"
    run_dir = args.out_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    surviving_urls = [w.strip().rstrip("/") for w in args.surviving_workers.split(",") if w.strip()]
    all_urls = (
        [w.strip().rstrip("/") for w in args.all_workers.split(",") if w.strip()]
        if args.all_workers
        else surviving_urls
    )
    queries = json.loads(args.queries.read_text(encoding="utf-8"))["queries"]
    golden_expected: Dict[str, int] = {}
    if args.golden and args.golden.exists():
        golden_data = json.loads(args.golden.read_text(encoding="utf-8"))
        for qid, resp in golden_data.get("responses", {}).items():
            if "total_matches" in resp:
                golden_expected[qid] = int(resp["total_matches"])

    active_books: List[int] = []
    if args.active_book_ids:
        active_books = [int(x.strip()) for x in args.active_book_ids.split(",") if x.strip()]

    print(f"[{run_id}] Capturing pre-fault integrity baseline...")
    pre_integrity = verify_integrity.audit_cluster(all_urls, datalake_dir=args.datalake)
    baseline_book_ids = sorted(set(pre_integrity.get("expected_book_ids", [])) | set(active_books))

    stop_event = threading.Event()
    stage_lock = threading.Lock()
    current_stage = {"name": "baseline"}
    req_records: List[Dict[str, Any]] = []
    req_lock = threading.Lock()
    clean_gw = args.gateway_url.rstrip("/")

    req_fh = (run_dir / "chaos_requests.jsonl").open("w", encoding="utf-8")
    consul_fh = (run_dir / "consul_timeline.jsonl").open("w", encoding="utf-8")

    def get_stage() -> str:
        with stage_lock:
            return current_stage["name"]

    def set_stage(name: str) -> None:
        with stage_lock:
            current_stage["name"] = name

    def search_worker(tid: int) -> None:
        seq = 0
        q_idx = tid
        while not stop_event.is_set():
            q = queries[q_idx % len(queries)]
            q_idx += 1
            seq += 1
            qid = q["id"]
            req_id = f"{run_id}-t{tid}-{seq}"
            qs = urllib.parse.urlencode(q["params"])
            url = f"{clean_gw}/api/v1/search?{qs}"

            stage = get_stage()
            t0 = time.perf_counter()
            status = 0
            is_to = False
            served_by = None
            idx_ver = None
            total_matches = None
            stale = False
            err_msg = ""

            try:
                req = urllib.request.Request(url, method="GET")
                req.add_header("X-Request-Id", req_id)
                with urllib.request.urlopen(req, timeout=args.timeout) as resp:
                    status = resp.status
                    body = json.loads(resp.read().decode("utf-8"))
                    served_by = resp.headers.get("X-Served-By")
                    idx_ver = resp.headers.get("X-Index-Version")
                    total_matches = body.get("total_matches")
                    if qid in golden_expected and total_matches is not None:
                        if int(total_matches) < golden_expected[qid]:
                            stale = True
            except urllib.error.HTTPError as exc:
                status = exc.code
                err_msg = f"HTTP {exc.code}"
            except Exception as exc:
                is_to = is_timeout_exception(exc)
                err_msg = str(exc)

            rec = {
                "ts_ms": int(time.time() * 1000),
                "stage": stage,
                "request_id": req_id,
                "query_id": qid,
                "status": status,
                "is_timeout": is_to,
                "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "served_by": served_by,
                "index_version": idx_ver,
                "total_matches": total_matches,
                "stale_or_incomplete": stale,
                "error": err_msg,
            }
            with req_lock:
                req_records.append(rec)
                req_fh.write(json.dumps(rec) + "\n")

    def consul_poller() -> None:
        consul_base = args.consul_url.rstrip("/")
        while not stop_event.is_set():
            passing_ids: List[str] = []
            total_reg = 0
            try:
                entries = http_json(f"{consul_base}/v1/health/service/search-service", timeout=3.0)
                if isinstance(entries, list):
                    total_reg = len(entries)
                    for entry in entries:
                        sid = entry.get("Service", {}).get("ID")
                        checks = entry.get("Checks", [])
                        if sid and checks and all(c.get("Status") == "passing" for c in checks):
                            passing_ids.append(sid)
            except Exception:
                pass
            line = {
                "ts_ms": int(time.time() * 1000),
                "stage": get_stage(),
                "passing_service_ids": sorted(passing_ids),
                "total_registered": total_reg,
            }
            consul_fh.write(json.dumps(line) + "\n")
            consul_fh.flush()
            stop_event.wait(0.5)

    threads: List[threading.Thread] = []
    during_fault_integrity: Optional[Dict[str, Any]] = None
    fault_start_ms = 0
    restore_start_ms = 0

    try:
        poller = threading.Thread(target=consul_poller, daemon=True)
        poller.start()
        threads.append(poller)

        for tid in range(args.search_concurrency):
            t = threading.Thread(target=search_worker, args=(tid,), daemon=True)
            t.start()
            threads.append(t)

        print(f"[{run_id}] Baseline load for {args.baseline_seconds}s...")
        time.sleep(args.baseline_seconds)

        if active_books:
            batch_payload: Dict[str, Any] = {"book_ids": active_books, "run_id": run_id}
            if args.source_url_template:
                batch_payload["source_url_template"] = args.source_url_template
            http_json(
                f"{surviving_urls[0]}/internal/tasks/crawl/batch",
                method="POST",
                payload=batch_payload,
                timeout=15.0,
            )
            print(f"[{run_id}] Queued active ingest/index books during fault window: {active_books}")

        set_stage("fault")
        fault_start_ms = int(time.time() * 1000)
        trigger_action(
            args.fault_cmd,
            f"Inject fault NOW on [{args.affected_hosts}] ({args.fault_type}, {args.concurrent_losses} node(s)).",
        )
        print(f"[{run_id}] Observing fault window for {args.fault_seconds}s...")
        time.sleep(max(1, args.fault_seconds - 2))
        during_fault_integrity = verify_integrity.audit_cluster(
            surviving_urls,
            expected_book_ids=pre_integrity.get("expected_book_ids"),
            datalake_dir=args.datalake,
        )
        time.sleep(2)

        set_stage("recovery")
        restore_start_ms = int(time.time() * 1000)
        trigger_action(
            args.restore_cmd,
            f"Restore node(s) [{args.affected_hosts}] NOW.",
        )
        print(f"[{run_id}] Observing recovery window for {args.recovery_seconds}s...")
        time.sleep(args.recovery_seconds)
    finally:
        stop_event.set()
        for t in threads:
            t.join(timeout=5.0)
        req_fh.close()
        consul_fh.close()

    print(f"[{run_id}] Auditing post-recovery integrity across all workers...")
    post_recovery_integrity = verify_integrity.audit_cluster(
        all_urls,
        expected_book_ids=baseline_book_ids if baseline_book_ids else None,
        datalake_dir=args.datalake,
        gateway_url=args.gateway_url,
        golden_path=args.golden,
    )

    by_stage = {
        "baseline": summarize_stage([r for r in req_records if r["stage"] == "baseline"]),
        "fault": summarize_stage([r for r in req_records if r["stage"] == "fault"]),
        "recovery": summarize_stage([r for r in req_records if r["stage"] == "recovery"]),
    }
    availability = compute_outage_metrics(req_records, fault_start_ms, restore_start_ms)

    summary = {
        "run_id": run_id,
        "timestamp_utc": ts_tag,
        "design": args.design,
        "scenario": args.scenario,
        "concurrent_node_losses": args.concurrent_losses,
        "fault_type": args.fault_type,
        "limit_test": args.limit_test,
        "affected_hosts": args.affected_hosts,
        "fault_start_ms": fault_start_ms,
        "restore_start_ms": restore_start_ms,
        "availability": availability,
        "by_stage": by_stage,
        "data_integrity": {
            "pre_fault": pre_integrity,
            "during_fault_surviving": during_fault_integrity,
            "post_recovery": post_recovery_integrity,
            "no_observed_data_loss": post_recovery_integrity.get("no_observed_data_loss", False),
        },
    }
    (run_dir / "chaos_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(
        json.dumps(
            {
                "run_id": run_id,
                "continuously_available": availability["continuously_available"],
                "outage_seconds": availability["outage_seconds"],
                "recovery_time_after_restore_s": availability["recovery_time_after_restore_s"],
                "no_observed_data_loss": summary["data_integrity"]["no_observed_data_loss"],
                "summary_file": str(run_dir / "chaos_summary.json"),
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
