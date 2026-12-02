#!/usr/bin/env python3
"""Audit document checksums, index completeness, versions, and golden query integrity."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, List, Optional, Set, Tuple
import urllib.error
import urllib.request

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import verify_equivalence  # noqa: E402


REPO_ROOT = SCRIPTS_DIR.parent
DEFAULT_BOOK_IDS = REPO_ROOT / "control" / "downloaded_books_time_based.txt"
DEFAULT_DATALAKE = REPO_ROOT / "datalake"


def http_get_json(url: str, timeout: float = 10.0) -> Tuple[int, Any]:
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except Exception:
            return exc.code, {"raw": raw}


def document_sha256(header: str, body: str) -> str:
    safe_header = (header or "").strip()
    safe_body = (body or "").strip()
    digest = hashlib.sha256()
    digest.update(safe_header.encode("utf-8"))
    digest.update(b"\n---\n")
    digest.update(safe_body.encode("utf-8"))
    return digest.hexdigest()


def compute_expected_datalake_checksums(datalake_dir: Path, book_ids: Set[int]) -> Dict[int, str]:
    checksums: Dict[int, str] = {}
    if not datalake_dir.exists() or not book_ids:
        return checksums
    wanted = {f"{bid}.body.txt": bid for bid in book_ids}
    for root, _, files in os.walk(datalake_dir):
        root_path = Path(root)
        for fname in files:
            bid = wanted.get(fname)
            if bid is None:
                continue
            header_path = root_path / f"{bid}.header.txt"
            body_path = root_path / fname
            if header_path.exists() and body_path.exists():
                header = header_path.read_text(encoding="utf-8", errors="replace")
                body = body_path.read_text(encoding="utf-8", errors="replace")
                checksums[bid] = document_sha256(header, body)
    return checksums


def load_book_ids(path: Path) -> List[int]:
    ids: List[int] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and line.isdigit():
            ids.append(int(line))
    return ids


def audit_cluster(
    worker_urls: List[str],
    expected_book_ids: Optional[List[int]] = None,
    datalake_dir: Path = DEFAULT_DATALAKE,
    gateway_url: Optional[str] = None,
    golden_path: Optional[Path] = None,
) -> Dict[str, Any]:
    worker_reports: List[Dict[str, Any]] = []
    observed_doc_ids: Set[int] = set()
    observed_idx_ids: Set[int] = set()
    max_version = 0

    for raw_url in worker_urls:
        url = raw_url.rstrip("/")
        entry: Dict[str, Any] = {"url": url, "reachable": False}
        try:
            st_i, info = http_get_json(f"{url}/internal/info", timeout=8.0)
            st_g, integ = http_get_json(f"{url}/internal/integrity", timeout=10.0)
            if st_i == 200 and st_g == 200:
                entry["reachable"] = True
                entry["worker_id"] = integ.get("worker_id", info.get("worker_id"))
                entry["roles"] = info.get("roles", [])
                entry["index_version"] = int(integ.get("index_version", 0))
                max_version = max(max_version, entry["index_version"])

                raw_checksums = integ.get("document_checksums", {})
                doc_checksums = {int(k): str(v) for k, v in raw_checksums.items()}
                raw_idx_ids = [int(x) for x in integ.get("indexed_book_ids", [])]
                idx_set = set(raw_idx_ids)

                observed_doc_ids.update(doc_checksums.keys())
                observed_idx_ids.update(idx_set)

                entry["document_count"] = len(doc_checksums)
                entry["indexed_book_count"] = len(raw_idx_ids)
                entry["duplicate_indexed_ids"] = len(raw_idx_ids) != len(idx_set)
                entry["_doc_checksums"] = doc_checksums
                entry["_indexed_set"] = idx_set
            else:
                entry["error"] = f"HTTP info={st_i}, integrity={st_g}"
        except Exception as exc:
            entry["error"] = str(exc)
        worker_reports.append(entry)

    target_ids = sorted(set(expected_book_ids)) if expected_book_ids else sorted(observed_doc_ids | observed_idx_ids)
    ground_truth_shas = compute_expected_datalake_checksums(datalake_dir, set(target_ids))

    any_unreachable = False
    any_missing_docs = False
    any_checksum_mismatch = False
    any_missing_indexed = False
    any_duplicates = False
    stale_workers: List[str] = []

    for entry in worker_reports:
        if not entry.get("reachable"):
            any_unreachable = True
            continue
        doc_map: Dict[int, str] = entry.pop("_doc_checksums", {})
        idx_set: Set[int] = entry.pop("_indexed_set", set())
        roles: List[str] = entry.get("roles", [])

        missing_docs = [bid for bid in target_ids if bid not in doc_map]
        sha_mismatches = []
        for bid, actual_sha in doc_map.items():
            expected_sha = ground_truth_shas.get(bid)
            if expected_sha and actual_sha != expected_sha:
                sha_mismatches.append({"book_id": bid, "expected": expected_sha, "actual": actual_sha})

        missing_indexed: List[int] = []
        if "search" in roles or not roles:
            missing_indexed = [bid for bid in target_ids if bid not in idx_set]
            if max_version > 0 and entry["index_version"] < max_version:
                stale_workers.append(str(entry.get("worker_id", entry["url"])))

        entry["missing_documents"] = missing_docs
        entry["checksum_mismatches"] = sha_mismatches
        entry["missing_indexed_books"] = missing_indexed
        entry["stale"] = str(entry.get("worker_id", entry["url"])) in stale_workers

        if missing_docs:
            any_missing_docs = True
        if sha_mismatches:
            any_checksum_mismatch = True
        if missing_indexed:
            any_missing_indexed = True
        if entry.get("duplicate_indexed_ids"):
            any_duplicates = True

    query_integrity = None
    query_ok = True
    if gateway_url and golden_path:
        golden = json.loads(golden_path.read_text(encoding="utf-8"))
        queries = [
            {"id": qid, "category": item.get("category", ""), "params": item["params"]}
            for qid, item in golden.get("responses", {}).items()
        ]
        actual_suite = verify_equivalence.run_suite(gateway_url, "/api/v1/search", queries, "integrity-check")
        query_ok, query_report = verify_equivalence.compare_suites(golden, actual_suite)
        query_integrity = query_report

    no_loss = (
        not any_unreachable
        and not any_missing_docs
        and not any_checksum_mismatch
        and not any_missing_indexed
        and not any_duplicates
        and not stale_workers
        and query_ok
    )

    return {
        "ts_ms": int(time.time() * 1000),
        "expected_book_count": len(target_ids),
        "expected_book_ids": target_ids,
        "max_index_version": max_version,
        "no_observed_data_loss": no_loss,
        "any_unreachable_worker": any_unreachable,
        "any_missing_documents": any_missing_docs,
        "any_checksum_mismatch": any_checksum_mismatch,
        "any_missing_indexed_books": any_missing_indexed,
        "any_duplicate_indexed_ids": any_duplicates,
        "stale_workers": stale_workers,
        "workers": worker_reports,
        "query_integrity": query_integrity,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify document checksums, index completeness, and query results.")
    parser.add_argument("--workers", required=True, help="Comma-separated internal worker URLs")
    parser.add_argument("--expected-book-ids", default=None, help="Optional comma-separated expected book IDs")
    parser.add_argument("--book-ids-file", type=Path, default=DEFAULT_BOOK_IDS)
    parser.add_argument("--count", type=int, default=0, help="Expected book count from --book-ids-file (0 = auto union)")
    parser.add_argument("--datalake", type=Path, default=DEFAULT_DATALAKE)
    parser.add_argument("--gateway-url", default=None, help="Optional public gateway URL for query-level audit")
    parser.add_argument("--golden", type=Path, default=None, help="Optional golden JSON from verify_equivalence.py capture")
    parser.add_argument("--out", type=Path, default=None, help="Optional JSON output report path")
    args = parser.parse_args()

    worker_urls = [w.strip().rstrip("/") for w in args.workers.split(",") if w.strip()]
    expected_ids: Optional[List[int]] = None
    if args.expected_book_ids:
        expected_ids = [int(x.strip()) for x in args.expected_book_ids.split(",") if x.strip()]
    elif args.count > 0:
        expected_ids = load_book_ids(args.book_ids_file)[: args.count]

    report = audit_cluster(
        worker_urls=worker_urls,
        expected_book_ids=expected_ids,
        datalake_dir=args.datalake,
        gateway_url=args.gateway_url,
        golden_path=args.golden,
    )
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(json.dumps(report, indent=2))
    return 0 if report["no_observed_data_loss"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
