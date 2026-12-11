#!/usr/bin/env python3
"""Paired cluster benchmark runner recording ingestion, indexing, freshness, and search metrics."""

import argparse
import csv
import json
import os
from pathlib import Path
import socket
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple
import urllib.error
import urllib.parse
import urllib.request


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BOOK_IDS = REPO_ROOT / "control" / "downloaded_books_time_based.txt"
DEFAULT_DATALAKE = REPO_ROOT / "datalake"
DEFAULT_QUERIES = REPO_ROOT / "benchmarks" / "queries.json"
DEFAULT_RUNS_DIR = REPO_ROOT / "benchmarks" / "runs"

FRESHNESS_STOPWORDS = {
    "chapter",
    "project",
    "gutenberg",
    "ebook",
    "edition",
    "contents",
    "introduction",
    "preface",
    "section",
    "volume",
    "produced",
    "copyright",
}


def http_json(url: str, method: str = "GET", payload: Optional[Dict[str, Any]] = None, timeout: float = 15.0) -> Tuple[int, Dict[str, str], Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if payload is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        headers = {k.lower(): v for k, v in resp.headers.items()}
        body = json.loads(resp.read().decode("utf-8"))
        return resp.status, headers, body


def load_book_ids(path: Path) -> List[int]:
    ids: List[int] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and line.isdigit():
            ids.append(int(line))
    return ids


def find_datalake_body(datalake_dir: Path, book_id: int) -> Optional[Path]:
    target = f"{book_id}.body.txt"
    for root, _, files in os.walk(datalake_dir):
        if target in files:
            return Path(root) / target
    return None


def tokenize_distinct(text: str) -> Set[str]:
    tokens: Set[str] = set()
    word: List[str] = []
    for ch in text:
        if ch.isalnum():
            word.append(ch.lower())
        elif word:
            tokens.add("".join(word))
            word.clear()
    if word:
        tokens.add("".join(word))
    return tokens


def count_corpus_postings(datalake_dir: Path, book_ids: List[int]) -> int:
    total = 0
    for bid in book_ids:
        body_path = find_datalake_body(datalake_dir, bid)
        if body_path and body_path.exists():
            total += len(tokenize_distinct(body_path.read_text(encoding="utf-8", errors="replace")))
    return total


def pick_freshness_token(datalake_dir: Path, book_id: int) -> str:
    body_path = find_datalake_body(datalake_dir, book_id)
    if body_path is None or not body_path.exists():
        return "chapter"
    snippet = body_path.read_text(encoding="utf-8", errors="replace")[:12000]
    counts: Dict[str, int] = {}
    word: List[str] = []
    for ch in snippet:
        if ch.isalnum():
            word.append(ch.lower())
        elif word:
            tok = "".join(word)
            word.clear()
            if len(tok) >= 7 and tok.isalpha() and tok not in FRESHNESS_STOPWORDS:
                counts[tok] = counts.get(tok, 0) + 1
    if not counts:
        tokens = sorted(tokenize_distinct(snippet))
        return tokens[0] if tokens else "the"
    # Choose the least-frequent long token so the book fits cleanly inside limit=100
    best = min(counts.items(), key=lambda item: (item[1], -len(item[0]), item[0]))
    return best[0]


def collect_worker_metadata(worker_urls: List[str]) -> List[Dict[str, Any]]:
    infos: List[Dict[str, Any]] = []
    for base in worker_urls:
        clean = base.rstrip("/")
        entry: Dict[str, Any] = {"url": clean}
        try:
            _, _, info = http_json(f"{clean}/internal/info", timeout=10.0)
            entry["info"] = info
        except Exception as exc:
            entry["info_error"] = str(exc)
        try:
            _, _, diag = http_json(f"{clean}/internal/cluster/partitions", timeout=10.0)
            entry["cluster"] = diag
        except Exception as exc:
            entry["cluster_error"] = str(exc)
        infos.append(entry)
    return infos


def run_ingest_and_index(
    worker_urls: List[str],
    worker_infos: List[Dict[str, Any]],
    book_ids: List[int],
    datalake_dir: Path,
    run_id: str,
    source_url_template: Optional[str],
    timeout_seconds: int = 600,
    expected_total_books: Optional[int] = None,
) -> Dict[str, Any]:
    total_postings = count_corpus_postings(datalake_dir, book_ids)
    target_total = expected_total_books if expected_total_books is not None else len(book_ids)
    search_workers = [
        w["url"] for w in worker_infos if "search" in w.get("info", {}).get("roles", [])
    ] or worker_urls

    payload: Dict[str, Any] = {"book_ids": book_ids, "run_id": run_id}
    if source_url_template:
        payload["source_url_template"] = source_url_template

    target_worker = worker_urls[0].rstrip("/")
    t_start = time.monotonic()
    _, _, batch_resp = http_json(f"{target_worker}/internal/tasks/crawl/batch", method="POST", payload=payload, timeout=180.0)

    ingest_done_t: Optional[float] = None
    index_done_t: Optional[float] = None
    last_snapshot: Dict[str, Any] = {}

    while (time.monotonic() - t_start) < timeout_seconds:
        doc_counts: List[int] = []
        search_indexed_counts: List[int] = []
        per_worker: Dict[str, Any] = {}

        for url in worker_urls:
            clean = url.rstrip("/")
            try:
                _, _, integ = http_json(f"{clean}/internal/integrity", timeout=10.0)
                doc_counts.append(int(integ.get("document_count", 0)))
                idx_count = int(integ.get("indexed_book_count", 0))
                if clean in search_workers:
                    search_indexed_counts.append(idx_count)
                per_worker[clean] = {
                    "document_count": integ.get("document_count", 0),
                    "indexed_book_count": idx_count,
                    "index_version": integ.get("index_version", 0),
                }
            except Exception as exc:
                per_worker[clean] = {"error": str(exc)}

        last_snapshot = per_worker
        now = time.monotonic()
        if ingest_done_t is None and doc_counts and max(doc_counts) >= target_total:
            ingest_done_t = now
        if (
            index_done_t is None
            and len(search_indexed_counts) == len(search_workers)
            and search_indexed_counts
            and min(search_indexed_counts) >= target_total
        ):
            index_done_t = now
            if ingest_done_t is None:
                ingest_done_t = now
            break
        time.sleep(0.5)

    ingest_s = round((ingest_done_t - t_start), 3) if ingest_done_t else None
    index_s = round((index_done_t - t_start), 3) if index_done_t else None

    return {
        "book_count": len(book_ids),
        "target_total_books": target_total,
        "total_distinct_postings": total_postings,
        "queued_count": batch_resp.get("count", len(book_ids)),
        "completed": index_done_t is not None,
        "ingest_elapsed_s": ingest_s,
        "ingest_docs_per_s": round(len(book_ids) / ingest_s, 3) if ingest_s and ingest_s > 0 else None,
        "index_elapsed_s": index_s,
        "index_docs_per_s": round(len(book_ids) / index_s, 3) if index_s and index_s > 0 else None,
        "index_postings_per_s": round(total_postings / index_s, 1) if index_s and index_s > 0 else None,
        "final_worker_state": last_snapshot,
    }


def search_contains_book(base_url: str, search_path: str, token: str, book_id: int, timeout: float = 5.0) -> bool:
    qs = urllib.parse.urlencode({"q": token, "limit": 100})
    _, _, body = http_json(f"{base_url.rstrip('/')}{search_path}?{qs}", timeout=timeout)
    for item in body.get("results", []):
        if item.get("book_id") == book_id:
            return True
    return False


def run_freshness_trials(
    gateway_url: str,
    worker_infos: List[Dict[str, Any]],
    datalake_dir: Path,
    trial_book_ids: List[int],
    run_id: str,
    source_url_template: Optional[str],
) -> Dict[str, Any]:
    ingest_workers = [w["url"] for w in worker_infos if "ingest" in w.get("info", {}).get("roles", [])]
    index_workers = [w["url"] for w in worker_infos if "index" in w.get("info", {}).get("roles", [])]
    search_workers = [w["url"] for w in worker_infos if "search" in w.get("info", {}).get("roles", [])]
    if not ingest_workers or not index_workers or not search_workers:
        return {"skipped": True, "reason": "missing_required_role_workers"}

    trials: List[Dict[str, Any]] = []
    for idx, book_id in enumerate(trial_book_ids):
        in_url = ingest_workers[idx % len(ingest_workers)]
        ix_url = index_workers[idx % len(index_workers)]
        token = pick_freshness_token(datalake_dir, book_id)

        ingest_body: Dict[str, Any] = {"run_id": f"{run_id}-fresh"}
        if source_url_template:
            ingest_body["source_url"] = (
                source_url_template % book_id if "%d" in source_url_template else f"{source_url_template}/{book_id}"
            )
        http_json(f"{in_url}/internal/ingest/{book_id}", method="POST", payload=ingest_body, timeout=30.0)
        http_json(f"{ix_url}/internal/index/{book_id}", method="POST", payload={"run_id": f"{run_id}-fresh"}, timeout=60.0)
        t_done = time.perf_counter()

        gw_ms: Optional[float] = None
        all_ms: Optional[float] = None
        seen_backends: Set[str] = set()
        deadline = t_done + 30.0

        while time.perf_counter() < deadline:
            if gw_ms is None:
                try:
                    if search_contains_book(gateway_url, "/api/v1/search", token, book_id):
                        gw_ms = round((time.perf_counter() - t_done) * 1000.0, 2)
                except Exception:
                    pass

            for sw in search_workers:
                if sw in seen_backends:
                    continue
                try:
                    if search_contains_book(sw, "/search", token, book_id):
                        seen_backends.add(sw)
                except Exception:
                    pass

            if len(seen_backends) == len(search_workers):
                all_ms = round((time.perf_counter() - t_done) * 1000.0, 2)
                if gw_ms is not None:
                    break
            time.sleep(0.05)

        trials.append(
            {
                "book_id": book_id,
                "probe_token": token,
                "ingest_worker": in_url,
                "index_worker": ix_url,
                "gateway_freshness_ms": gw_ms,
                "all_backends_freshness_ms": all_ms,
                "backends_seen": len(seen_backends),
                "backends_total": len(search_workers),
            }
        )

    gw_vals = sorted(t["gateway_freshness_ms"] for t in trials if t["gateway_freshness_ms"] is not None)
    all_vals = sorted(t["all_backends_freshness_ms"] for t in trials if t["all_backends_freshness_ms"] is not None)
    return {
        "trial_count": len(trials),
        "trials": trials,
        "gateway_mean_ms": round(sum(gw_vals) / len(gw_vals), 2) if gw_vals else None,
        "gateway_max_ms": max(gw_vals) if gw_vals else None,
        "all_backends_mean_ms": round(sum(all_vals) / len(all_vals), 2) if all_vals else None,
        "all_backends_max_ms": max(all_vals) if all_vals else None,
    }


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


def run_search_phase(
    gateway_url: str,
    queries: List[Dict[str, Any]],
    concurrency: int,
    duration_s: int,
    timeout_s: float,
    run_id: str,
    repetition: int,
    raw_fh: Optional[Any],
    raw_lock: Optional[threading.Lock],
    record: bool,
) -> Dict[str, Any]:
    clean_gw = gateway_url.rstrip("/")
    end_mono = time.monotonic() + duration_s
    thread_results: List[Dict[str, Any]] = []

    def worker_fn(tid: int, out_dict: Dict[str, Any]) -> None:
        latencies: List[float] = []
        served_by: Dict[str, int] = {}
        ok = 0
        http_err = 0
        timeouts = 0
        seq = 0
        q_idx = tid

        while time.monotonic() < end_mono:
            q = queries[q_idx % len(queries)]
            q_idx += 1
            seq += 1
            req_id = f"{run_id}-c{concurrency}-r{repetition}-t{tid}-{seq}"
            qs = urllib.parse.urlencode(q["params"])
            url = f"{clean_gw}/api/v1/search?{qs}"

            t0 = time.perf_counter()
            status = 0
            err_msg = ""
            is_to = False
            served = "unknown"
            idx_ver = None

            try:
                req = urllib.request.Request(url, method="GET")
                req.add_header("X-Request-Id", req_id)
                with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                    status = resp.status
                    resp.read()
                    served = resp.headers.get("X-Served-By", "unknown")
                    idx_ver = resp.headers.get("X-Index-Version")
                lat_ms = (time.perf_counter() - t0) * 1000.0
                ok += 1
                latencies.append(lat_ms)
                served_by[served] = served_by.get(served, 0) + 1
            except urllib.error.HTTPError as exc:
                lat_ms = (time.perf_counter() - t0) * 1000.0
                status = exc.code
                err_msg = f"HTTP {exc.code}"
                http_err += 1
            except Exception as exc:
                lat_ms = (time.perf_counter() - t0) * 1000.0
                is_to = is_timeout_exception(exc)
                err_msg = str(exc)
                if is_to:
                    timeouts += 1
                else:
                    http_err += 1

            if record and raw_fh is not None and raw_lock is not None:
                line = json.dumps(
                    {
                        "ts_ms": int(time.time() * 1000),
                        "run_id": run_id,
                        "concurrency": concurrency,
                        "repetition": repetition,
                        "query_id": q["id"],
                        "request_id": req_id,
                        "status": status,
                        "is_timeout": is_to,
                        "error": err_msg,
                        "latency_ms": round(lat_ms, 3),
                        "served_by": served,
                        "index_version": idx_ver,
                    }
                )
                with raw_lock:
                    raw_fh.write(line + "\n")

        out_dict["latencies"] = latencies
        out_dict["served_by"] = served_by
        out_dict["ok"] = ok
        out_dict["http_errors"] = http_err
        out_dict["timeouts"] = timeouts

    threads: List[threading.Thread] = []
    for tid in range(concurrency):
        res: Dict[str, Any] = {}
        thread_results.append(res)
        t = threading.Thread(target=worker_fn, args=(tid, res))
        threads.append(t)
        t.start()
    for t in threads:
        t.join()

    all_lat: List[float] = []
    served_total: Dict[str, int] = {}
    ok_total = 0
    err_total = 0
    to_total = 0
    for r in thread_results:
        all_lat.extend(r["latencies"])
        ok_total += r["ok"]
        err_total += r["http_errors"]
        to_total += r["timeouts"]
        for k, v in r["served_by"].items():
            served_total[k] = served_total.get(k, 0) + v

    all_lat.sort()
    return {
        "concurrency": concurrency,
        "repetition": repetition,
        "window_seconds": duration_s,
        "requests_ok": ok_total,
        "http_errors": err_total,
        "timeouts": to_total,
        "qps": round(ok_total / max(1, duration_s), 2),
        "mean_ms": round(sum(all_lat) / len(all_lat), 2) if all_lat else 0.0,
        "p50_ms": round(percentile(all_lat, 0.50), 2),
        "p95_ms": round(percentile(all_lat, 0.95), 2),
        "max_ms": round(all_lat[-1], 2) if all_lat else 0.0,
        "served_by": served_total,
    }


def append_manifest(runs_dir: Path, summary: Dict[str, Any], summary_path: Path) -> None:
    manifest_path = runs_dir / "manifest.csv"
    write_header = not manifest_path.exists()
    with manifest_path.open("a", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        if write_header:
            writer.writerow(
                [
                    "run_id",
                    "timestamp_utc",
                    "design",
                    "config_label",
                    "scaling_type",
                    "physical_hosts",
                    "worker_count",
                    "ingest_docs_per_s",
                    "index_docs_per_s",
                    "index_postings_per_s",
                    "freshness_gw_mean_ms",
                    "max_qps",
                    "summary_path",
                ]
            )
        ingest_info = summary.get("ingest_index") or {}
        fresh_info = summary.get("freshness") or {}
        levels = summary.get("search", {}).get("by_concurrency", [])
        max_qps = max((lvl.get("mean_qps", 0.0) for lvl in levels), default=0.0)
        writer.writerow(
            [
                summary["run_id"],
                summary["timestamp_utc"],
                summary["design"],
                summary["config_label"],
                summary["scaling_type"],
                summary["physical_hosts"],
                summary["worker_count"],
                ingest_info.get("ingest_docs_per_s", ""),
                ingest_info.get("index_docs_per_s", ""),
                ingest_info.get("index_postings_per_s", ""),
                fresh_info.get("gateway_mean_ms", ""),
                max_qps,
                str(summary_path),
            ]
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Run paired Stage 3 cluster benchmarks with run-ID artifacts.")
    parser.add_argument("--design", required=True, choices=["design-a", "design-b"])
    parser.add_argument("--config-label", required=True, help="Configuration label (e.g. 3hosts-baseline)")
    parser.add_argument(
        "--scaling-type",
        default="host-scaling",
        choices=["baseline", "host-scaling", "process-scaling", "host", "process"],
    )
    parser.add_argument("--physical-hosts", type=int, required=True, help="Number of distinct physical computers")
    parser.add_argument("--gateway-url", required=True, help="Public NGINX gateway base URL (e.g. http://192.168.1.100:8080)")
    parser.add_argument("--workers", required=True, help="Comma-separated internal worker URLs")
    parser.add_argument("--book-ids-file", type=Path, default=DEFAULT_BOOK_IDS)
    parser.add_argument("--datalake", type=Path, default=DEFAULT_DATALAKE)
    parser.add_argument("--corpus-size", type=int, default=50)
    parser.add_argument(
        "--corpus-sweep",
        default=None,
        help="Optional comma-separated progressive corpus sizes (e.g. 25,50,100) to evaluate Search & Freshness growth",
    )
    parser.add_argument("--skip-ingest", action="store_true")
    parser.add_argument("--freshness-trials", type=int, default=3)
    parser.add_argument("--source-url-template", default=None)
    parser.add_argument("--queries", type=Path, default=DEFAULT_QUERIES)
    parser.add_argument("--concurrency", default="1,4,8,16")
    parser.add_argument("--warmup-seconds", type=int, default=5)
    parser.add_argument("--window-seconds", type=int, default=20)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_RUNS_DIR)
    args = parser.parse_args()
    scaling_aliases = {"host": "host-scaling", "process": "process-scaling"}
    args.scaling_type = scaling_aliases.get(args.scaling_type, args.scaling_type)

    ts_tag = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    run_id = args.run_id or f"{ts_tag}_{args.design}_{args.config_label}"
    run_dir = args.out_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    worker_urls = [w.strip().rstrip("/") for w in args.workers.split(",") if w.strip()]
    all_book_ids = load_book_ids(args.book_ids_file)
    queries = json.loads(args.queries.read_text(encoding="utf-8"))["queries"]
    concurrency_levels = [int(c.strip()) for c in args.concurrency.split(",") if c.strip()]

    sweep_targets: List[int] = []
    if args.corpus_sweep:
        sweep_targets = sorted({int(x.strip()) for x in args.corpus_sweep.split(",") if x.strip() and int(x.strip()) > 0})
    corpus_ids = all_book_ids[: (sweep_targets[-1] if sweep_targets else args.corpus_size)]
    freshness_pool = all_book_ids[len(corpus_ids) :]
    freshness_ids = freshness_pool[: max(0, args.freshness_trials)]

    worker_infos = collect_worker_metadata(worker_urls)
    cluster_meta = {
        "run_id": run_id,
        "timestamp_utc": ts_tag,
        "design": args.design,
        "config_label": args.config_label,
        "scaling_type": args.scaling_type,
        "physical_hosts": args.physical_hosts,
        "worker_count": len(worker_urls),
        "gateway_url": args.gateway_url.rstrip("/"),
        "controls": {
            "corpus_size": len(corpus_ids),
            "corpus_sweep": sweep_targets,
            "freshness_trials": len(freshness_ids),
            "query_count": len(queries),
            "concurrency_levels": concurrency_levels,
            "warmup_seconds": args.warmup_seconds,
            "window_seconds": args.window_seconds,
            "repetitions": args.repetitions,
            "timeout_seconds": args.timeout,
        },
        "workers": worker_infos,
    }
    (run_dir / "cluster_metadata.json").write_text(json.dumps(cluster_meta, indent=2), encoding="utf-8")

    def execute_search_matrix(phase_run_id: str, raw_file: Path) -> Dict[str, Any]:
        raw_lock = threading.Lock()
        rep_records: List[Dict[str, Any]] = []
        by_concurrency: List[Dict[str, Any]] = []
        with raw_file.open("w", encoding="utf-8") as raw_fh:
            for c in concurrency_levels:
                if args.warmup_seconds > 0:
                    print(f"[{phase_run_id}] Warmup c={c} for {args.warmup_seconds}s...")
                    run_search_phase(
                        args.gateway_url, queries, c, args.warmup_seconds, args.timeout, phase_run_id, 0, None, None, False
                    )
                level_reps: List[Dict[str, Any]] = []
                for rep in range(1, args.repetitions + 1):
                    stats = run_search_phase(
                        args.gateway_url, queries, c, args.window_seconds, args.timeout, phase_run_id, rep, raw_fh, raw_lock, True
                    )
                    rep_records.append(stats)
                    level_reps.append(stats)
                    print(
                        f"[{phase_run_id}] c={c} rep={rep}: qps={stats['qps']} mean={stats['mean_ms']}ms "
                        f"p95={stats['p95_ms']}ms max={stats['max_ms']}ms err={stats['http_errors']} to={stats['timeouts']}"
                    )
                by_concurrency.append(
                    {
                        "concurrency": c,
                        "repetitions": len(level_reps),
                        "mean_qps": round(sum(r["qps"] for r in level_reps) / len(level_reps), 2),
                        "mean_latency_ms": round(sum(r["mean_ms"] for r in level_reps) / len(level_reps), 2),
                        "mean_p95_ms": round(sum(r["p95_ms"] for r in level_reps) / len(level_reps), 2),
                        "worst_max_ms": max(r["max_ms"] for r in level_reps),
                        "total_ok": sum(r["requests_ok"] for r in level_reps),
                        "total_http_errors": sum(r["http_errors"] for r in level_reps),
                        "total_timeouts": sum(r["timeouts"] for r in level_reps),
                    }
                )
        return {"repetitions": rep_records, "by_concurrency": by_concurrency}

    if sweep_targets:
        sweep_results: List[Dict[str, Any]] = []
        loaded_so_far = 0
        fresh_cursor = 0
        extra_fresh_books = 0
        last_ingest_result = None
        last_freshness_result = None
        last_search_summary = {"repetitions": [], "by_concurrency": []}

        for target_n in sweep_targets:
            step_ids = all_book_ids[loaded_so_far:target_n]
            step_tag = f"{run_id}_n{target_n}"
            step_ingest = None
            if step_ids and not args.skip_ingest:
                expected_total = target_n + extra_fresh_books
                print(
                    f"[{step_tag}] Incrementally loading books [{loaded_so_far}..{target_n}] "
                    f"({len(step_ids)} new, total target={expected_total})..."
                )
                step_ingest = run_ingest_and_index(
                    worker_urls,
                    worker_infos,
                    step_ids,
                    args.datalake,
                    step_tag,
                    args.source_url_template,
                    expected_total_books=expected_total,
                )
                last_ingest_result = step_ingest
            loaded_so_far = target_n

            step_freshness = None
            if args.freshness_trials > 0 and fresh_cursor < len(freshness_pool):
                trial_slice = freshness_pool[fresh_cursor : fresh_cursor + args.freshness_trials]
                fresh_cursor += len(trial_slice)
                if trial_slice:
                    print(f"[{step_tag}] Freshness trials at corpus N={target_n}: {trial_slice}")
                    step_freshness = run_freshness_trials(
                        args.gateway_url, worker_infos, args.datalake, trial_slice, step_tag, args.source_url_template
                    )
                    last_freshness_result = step_freshness
                    extra_fresh_books += len(trial_slice)

            step_search = execute_search_matrix(step_tag, run_dir / f"search_raw_n{target_n}.jsonl")
            last_search_summary = step_search
            sweep_results.append(
                {
                    "corpus_size": target_n,
                    "incremental_ingest_index": step_ingest,
                    "freshness": step_freshness,
                    "search": step_search,
                }
            )

        (run_dir / "corpus_sweep.json").write_text(json.dumps(sweep_results, indent=2), encoding="utf-8")
        ingest_index_result = last_ingest_result
        freshness_result = last_freshness_result
        search_summary = last_search_summary
    else:
        sweep_results = []
        ingest_index_result = None
        if not args.skip_ingest:
            print(f"[{run_id}] Loading and indexing {len(corpus_ids)} books...")
            ingest_index_result = run_ingest_and_index(
                worker_urls, worker_infos, corpus_ids, args.datalake, run_id, args.source_url_template
            )
            (run_dir / "ingest_index.json").write_text(json.dumps(ingest_index_result, indent=2), encoding="utf-8")
            print(
                f"[{run_id}] Ingest={ingest_index_result['ingest_docs_per_s']} docs/s, "
                f"Index={ingest_index_result['index_docs_per_s']} docs/s ({ingest_index_result['index_postings_per_s']} postings/s)"
            )

        freshness_result = None
        if freshness_ids:
            print(f"[{run_id}] Running {len(freshness_ids)} index freshness trial(s)...")
            freshness_result = run_freshness_trials(
                args.gateway_url, worker_infos, args.datalake, freshness_ids, run_id, args.source_url_template
            )
            (run_dir / "freshness.json").write_text(json.dumps(freshness_result, indent=2), encoding="utf-8")
            print(
                f"[{run_id}] Freshness gateway mean={freshness_result.get('gateway_mean_ms')} ms, "
                f"all backends mean={freshness_result.get('all_backends_mean_ms')} ms"
            )

        search_summary = execute_search_matrix(run_id, run_dir / "search_raw.jsonl")

    (run_dir / "search_summary.json").write_text(json.dumps(search_summary, indent=2), encoding="utf-8")

    summary = {
        "run_id": run_id,
        "timestamp_utc": ts_tag,
        "design": args.design,
        "config_label": args.config_label,
        "scaling_type": args.scaling_type,
        "physical_hosts": args.physical_hosts,
        "worker_count": len(worker_urls),
        "ingest_index": ingest_index_result,
        "freshness": freshness_result,
        "search": search_summary,
        "corpus_sweep": sweep_results if sweep_results else None,
    }
    summary_path = run_dir / "summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    append_manifest(args.out_dir, summary, summary_path)
    print(f"[{run_id}] Saved full benchmark artifacts -> {run_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
