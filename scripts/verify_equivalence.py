#!/usr/bin/env python3
"""Verify query equivalence across Design A and Design B against a curated query suite."""

import argparse
import json
from pathlib import Path
import sys
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.parse
import urllib.request


DEFAULT_QUERIES_PATH = Path(__file__).resolve().parent.parent / "benchmarks" / "queries.json"


def load_queries(path: Path) -> List[Dict[str, Any]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict) and isinstance(data.get("queries"), list):
        return data["queries"]
    raise ValueError(f"Invalid queries JSON format in {path}")


def normalize_results(results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    normalized = []
    for item in results:
        normalized.append(
            {
                "book_id": item.get("book_id"),
                "title": item.get("title"),
                "author": item.get("author"),
                "language": item.get("language"),
                "year": item.get("year"),
            }
        )
    return normalized


def execute_query(base_url: str, search_path: str, params: Dict[str, Any], timeout: float = 15.0) -> Dict[str, Any]:
    clean_base = base_url.rstrip("/")
    clean_path = search_path if search_path.startswith("/") else "/" + search_path
    qs = urllib.parse.urlencode(params)
    url = f"{clean_base}{clean_path}?{qs}"
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
        body = json.loads(raw)
        return {
            "status": resp.status,
            "index_version": resp.headers.get("X-Index-Version"),
            "served_by": resp.headers.get("X-Served-By"),
            "total_matches": body.get("total_matches", 0),
            "results": body.get("results", []),
            "normalized_results": normalize_results(body.get("results", [])),
        }


def run_suite(base_url: str, search_path: str, queries: List[Dict[str, Any]], label: str) -> Dict[str, Any]:
    responses: Dict[str, Any] = {}
    errors: List[Dict[str, Any]] = []
    for q in queries:
        qid = q["id"]
        try:
            res = execute_query(base_url, search_path, q["params"])
            responses[qid] = {
                "id": qid,
                "category": q.get("category", ""),
                "params": q["params"],
                **res,
            }
        except Exception as exc:
            errors.append({"id": qid, "params": q["params"], "error": str(exc)})
            responses[qid] = {
                "id": qid,
                "category": q.get("category", ""),
                "params": q["params"],
                "error": str(exc),
            }
    return {
        "label": label,
        "url": base_url,
        "search_path": search_path,
        "captured_at_ms": int(time.time() * 1000),
        "query_count": len(queries),
        "error_count": len(errors),
        "responses": responses,
    }


def compare_suites(baseline: Dict[str, Any], target: Dict[str, Any]) -> Tuple[bool, Dict[str, Any]]:
    base_responses = baseline.get("responses", {})
    targ_responses = target.get("responses", {})

    mismatches: List[Dict[str, Any]] = []
    passed = 0

    for qid, expected in base_responses.items():
        actual = targ_responses.get(qid)
        if actual is None:
            mismatches.append({"id": qid, "reason": "missing_in_target"})
            continue
        if "error" in expected or "error" in actual:
            mismatches.append(
                {
                    "id": qid,
                    "reason": "request_error",
                    "expected_error": expected.get("error"),
                    "actual_error": actual.get("error"),
                }
            )
            continue
        if expected.get("total_matches") != actual.get("total_matches"):
            mismatches.append(
                {
                    "id": qid,
                    "reason": "total_matches_mismatch",
                    "expected_total_matches": expected.get("total_matches"),
                    "actual_total_matches": actual.get("total_matches"),
                }
            )
            continue
        if expected.get("normalized_results") != actual.get("normalized_results"):
            mismatches.append(
                {
                    "id": qid,
                    "reason": "results_mismatch",
                    "expected_book_ids": [r.get("book_id") for r in expected.get("normalized_results", [])],
                    "actual_book_ids": [r.get("book_id") for r in actual.get("normalized_results", [])],
                }
            )
            continue
        passed += 1

    report = {
        "equivalent": len(mismatches) == 0 and len(base_responses) > 0,
        "baseline_label": baseline.get("label"),
        "target_label": target.get("label"),
        "total_queries": len(base_responses),
        "passed": passed,
        "failed": len(mismatches),
        "mismatches": mismatches,
    }
    return report["equivalent"], report


def write_json_optional(path: Optional[Path], data: Dict[str, Any]) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Capture and compare paired search query equivalence.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    cap = subparsers.add_parser("capture", help="Capture golden responses from a running cluster")
    cap.add_argument("--url", required=True, help="Base URL (e.g. http://192.168.1.100:8080)")
    cap.add_argument("--path", default="/api/v1/search", help="Search path (default: /api/v1/search)")
    cap.add_argument("--queries", type=Path, default=DEFAULT_QUERIES_PATH, help="Path to queries.json")
    cap.add_argument("--label", default="baseline", help="Label for baseline run")
    cap.add_argument("--out", type=Path, required=True, help="Output golden JSON path")

    cmp_p = subparsers.add_parser("compare", help="Compare a running cluster against a saved golden JSON")
    cmp_p.add_argument("--url", required=True, help="Target cluster base URL")
    cmp_p.add_argument("--path", default="/api/v1/search", help="Search path (default: /api/v1/search)")
    cmp_p.add_argument("--golden", type=Path, required=True, help="Golden baseline JSON path")
    cmp_p.add_argument("--label", default="target", help="Label for target run")
    cmp_p.add_argument("--out", type=Path, default=None, help="Optional comparison report JSON path")

    diff_p = subparsers.add_parser("diff", help="Live side-by-side comparison of two running clusters")
    diff_p.add_argument("--url-a", required=True, help="Cluster A base URL")
    diff_p.add_argument("--url-b", required=True, help="Cluster B base URL")
    diff_p.add_argument("--path", default="/api/v1/search", help="Search path (default: /api/v1/search)")
    diff_p.add_argument("--queries", type=Path, default=DEFAULT_QUERIES_PATH, help="Path to queries.json")
    diff_p.add_argument("--out", type=Path, default=None, help="Optional comparison report JSON path")

    args = parser.parse_args()

    if args.command == "capture":
        queries = load_queries(args.queries)
        captured = run_suite(args.url, args.path, queries, args.label)
        write_json_optional(args.out, captured)
        print(f"Captured {captured['query_count']} queries ({captured['error_count']} errors) -> {args.out}")
        return 0 if captured["error_count"] == 0 else 1

    if args.command == "compare":
        golden = json.loads(args.golden.read_text(encoding="utf-8"))
        queries = [
            {"id": qid, "category": item.get("category", ""), "params": item["params"]}
            for qid, item in golden.get("responses", {}).items()
        ]
        target = run_suite(args.url, args.path, queries, args.label)
        ok, report = compare_suites(golden, target)
        write_json_optional(args.out, report)
        print(json.dumps(report, indent=2))
        return 0 if ok else 1

    if args.command == "diff":
        queries = load_queries(args.queries)
        suite_a = run_suite(args.url_a, args.path, queries, "cluster-a")
        suite_b = run_suite(args.url_b, args.path, queries, "cluster-b")
        ok, report = compare_suites(suite_a, suite_b)
        write_json_optional(args.out, report)
        print(json.dumps(report, indent=2))
        return 0 if ok else 1

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
