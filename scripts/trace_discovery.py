#!/usr/bin/env python3
"""Trace Consul + NGINX automatic discovery, readiness transitions, and API isolation."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.parse
import urllib.request


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RUNS_DIR = REPO_ROOT / "benchmarks" / "runs"


def http_request(
    url: str,
    method: str = "GET",
    payload: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: float = 10.0,
) -> Tuple[int, Dict[str, str], Any]:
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
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                body = json.loads(raw)
            except Exception:
                body = {"raw": raw}
            return resp.status, resp_headers, body
    except urllib.error.HTTPError as exc:
        resp_headers = {k.lower(): v for k, v in exc.headers.items()}
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = {"raw": raw}
        return exc.code, resp_headers, body


def get_consul_membership(consul_url: str, service_name: str) -> Dict[str, Dict[str, Any]]:
    url = f"{consul_url.rstrip('/')}/v1/health/service/{urllib.parse.quote(service_name)}"
    status, _, entries = http_request(url, timeout=5.0)
    if status != 200 or not isinstance(entries, list):
        return {}
    membership: Dict[str, Dict[str, Any]] = {}
    for entry in entries:
        svc = entry.get("Service", {})
        checks = entry.get("Checks", [])
        sid = svc.get("ID")
        if not sid:
            continue
        statuses = [c.get("Status", "unknown") for c in checks]
        passing = bool(statuses) and all(s == "passing" for s in statuses)
        membership[sid] = {
            "service_id": sid,
            "address": svc.get("Address"),
            "port": svc.get("Port"),
            "tags": svc.get("Tags", []),
            "check_statuses": statuses,
            "passing": passing,
        }
    return membership


def send_gateway_burst(
    gateway_url: str,
    query: str,
    burst: int,
    run_id: str,
    phase_tag: str,
) -> List[Dict[str, Any]]:
    clean_gw = gateway_url.rstrip("/")
    qs = urllib.parse.urlencode({"q": query, "limit": 5})
    records: List[Dict[str, Any]] = []
    for i in range(burst):
        req_id = f"{run_id}-{phase_tag}-{i + 1}"
        t0 = time.perf_counter()
        try:
            status, hdrs, body = http_request(
                f"{clean_gw}/api/v1/search?{qs}",
                headers={"X-Request-Id": req_id},
                timeout=8.0,
            )
            records.append(
                {
                    "ts_ms": int(time.time() * 1000),
                    "request_id": hdrs.get("x-request-id", req_id),
                    "status": status,
                    "served_by": hdrs.get("x-served-by"),
                    "upstream": hdrs.get("x-gateway-upstream"),
                    "index_version": hdrs.get("x-index-version"),
                    "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    "error": body.get("error") if status >= 400 else None,
                }
            )
        except Exception as exc:
            records.append(
                {
                    "ts_ms": int(time.time() * 1000),
                    "request_id": req_id,
                    "status": 0,
                    "error": str(exc),
                    "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                }
            )
    return records


def verify_public_isolation(gateway_url: str) -> Dict[str, Any]:
    clean_gw = gateway_url.rstrip("/")
    blocked_paths = ["/internal/ready", "/internal/health", "/internal/info", "/search?q=test"]
    checks: List[Dict[str, Any]] = []
    all_blocked = True
    for path in blocked_paths:
        status, _, _ = http_request(f"{clean_gw}{path}", timeout=5.0)
        ok = status == 404
        if not ok:
            all_blocked = False
        checks.append({"path": path, "status": status, "blocked_404": ok})
    return {"all_blocked": all_blocked, "checks": checks}


def log_event(events_fh: Any, event: str, data: Dict[str, Any]) -> None:
    record = {"ts_ms": int(time.time() * 1000), "event": event, **data}
    events_fh.write(json.dumps(record) + "\n")
    events_fh.flush()


def main() -> int:
    parser = argparse.ArgumentParser(description="Trace Consul discovery, readiness checks, and NGINX routing updates.")
    parser.add_argument("--gateway-url", required=True, help="Public NGINX gateway URL (e.g. http://192.168.1.100:8080)")
    parser.add_argument("--consul-url", required=True, help="Consul HTTP API URL (e.g. http://192.168.1.100:8500)")
    parser.add_argument("--target-worker", required=True, help="Target worker internal URL (e.g. http://192.168.1.102:7000)")
    parser.add_argument("--service-name", default="search-service")
    parser.add_argument("--mode", default="drain", choices=["drain", "role-toggle"])
    parser.add_argument("--join-from-stopped", action="store_true", help="Target worker is initially stopped/absent from Consul; wait for startup and measure fresh join propagation")
    parser.add_argument("--start-cmd", default=None, help="Optional shell command to launch the stopped target worker when --join-from-stopped is set")
    parser.add_argument("--query", default="love")
    parser.add_argument("--burst", type=int, default=12)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_RUNS_DIR)
    args = parser.parse_args()

    target_url = args.target_worker.rstrip("/")
    worker_id = "pending"
    host = "pending"
    original_roles: Optional[List[str]] = None
    service_id = "pending"
    expected_served_by = "pending"

    if not args.join_from_stopped:
        st_info, _, info = http_request(f"{target_url}/internal/info", timeout=10.0)
        if st_info != 200:
            print(f"Cannot query target worker {target_url}/internal/info: HTTP {st_info}", file=sys.stderr)
            return 1
        worker_id = info["worker_id"]
        host = info["host"]
        original_roles = info.get("roles", ["ingest", "index", "search"])
        service_id = f"search-{worker_id}"
        expected_served_by = f"{worker_id}@{host}"

    ts_tag = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    run_id = args.run_id or f"{ts_tag}_discovery_trace"
    run_dir = args.out_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    events_path = run_dir / "discovery_events.jsonl"

    trace: Dict[str, Any] = {
        "run_id": run_id,
        "timestamp_utc": ts_tag,
        "target_worker": target_url,
        "worker_id": worker_id,
        "service_id": service_id,
        "expected_served_by": expected_served_by,
        "mode": args.mode,
        "join_from_stopped": args.join_from_stopped,
    }

    all_passed = True
    try:
        with events_path.open("w", encoding="utf-8") as events_fh:
            isolation = verify_public_isolation(args.gateway_url)
            trace["public_api_isolation"] = isolation
            log_event(events_fh, "public_api_isolation", isolation)
            if not isolation["all_blocked"]:
                all_passed = False

            # Transition 1: Join / Healthy Baseline
            worker_boot_ms = None
            if args.join_from_stopped:
                baseline_membership = get_consul_membership(args.consul_url, args.service_name)
                log_event(events_fh, "baseline_consul_membership", {"membership": baseline_membership})
                if args.start_cmd:
                    subprocess.Popen(args.start_cmd, shell=True)
                    log_event(events_fh, "start_cmd_launched", {"start_cmd": args.start_cmd})
                else:
                    input(f"\n>>> Start the new worker at {target_url} now and press ENTER immediately... ")

                t_join_start = time.perf_counter()
                deadline = t_join_start + args.timeout
                while time.perf_counter() < deadline:
                    try:
                        st_info, _, info = http_request(f"{target_url}/internal/info", timeout=3.0)
                        if st_info == 200 and "worker_id" in info:
                            worker_boot_ms = round((time.perf_counter() - t_join_start) * 1000.0, 1)
                            worker_id = info["worker_id"]
                            host = info["host"]
                            original_roles = info.get("roles", ["ingest", "index", "search"])
                            service_id = f"search-{worker_id}"
                            expected_served_by = f"{worker_id}@{host}"
                            trace["worker_id"] = worker_id
                            trace["service_id"] = service_id
                            trace["expected_served_by"] = expected_served_by
                            log_event(
                                events_fh,
                                "worker_booted",
                                {"worker_boot_ms": worker_boot_ms, "worker_id": worker_id, "host": host},
                            )
                            break
                    except Exception:
                        pass
                    time.sleep(0.25)

                if original_roles is None:
                    trace["join"] = {
                        "passed": False,
                        "worker_boot_ms": None,
                        "consul_join_ms": None,
                        "gateway_join_ms": None,
                        "error": "Target worker /internal/info did not become reachable before timeout",
                    }
                    all_passed = False
                    trace["all_passed"] = False
                    (run_dir / "discovery_trace.json").write_text(json.dumps(trace, indent=2), encoding="utf-8")
                    print(json.dumps({"run_id": run_id, "all_passed": False, "error": trace["join"]["error"]}, indent=2))
                    return 1
            else:
                # Ensure target is detached before Transition 1 so join measures a real propagation delay
                pre_membership = get_consul_membership(args.consul_url, args.service_name)
                pre_entry = pre_membership.get(service_id)
                if pre_entry and pre_entry.get("passing"):
                    if args.mode == "drain":
                        http_request(f"{target_url}/internal/drain", method="POST", payload={})
                    else:
                        reduced = [r for r in original_roles if r != "search"]
                        http_request(f"{target_url}/internal/roles", method="POST", payload={"roles": reduced})
                    log_event(events_fh, "pre_join_detached", {"mode": args.mode})
                    detach_deadline = time.perf_counter() + args.timeout
                    while time.perf_counter() < detach_deadline:
                        m = get_consul_membership(args.consul_url, args.service_name)
                        e = m.get(service_id)
                        if e is None or not e.get("passing"):
                            burst = send_gateway_burst(args.gateway_url, args.query, args.burst, run_id, "prejoin-detach")
                            if not any(r.get("served_by") == expected_served_by for r in burst):
                                break
                        time.sleep(0.25)

                t_join_start = time.perf_counter()
                if "search" not in original_roles or args.mode == "role-toggle":
                    http_request(
                        f"{target_url}/internal/roles",
                        method="POST",
                        payload={"roles": sorted(set(original_roles) | {"search"})},
                    )
                if args.mode == "drain":
                    http_request(f"{target_url}/internal/resume", method="POST", payload={})
                log_event(events_fh, "join_triggered", {"mode": args.mode})
                deadline = t_join_start + args.timeout

            consul_join_ms = None
            gw_join_ms = None
            join_burst: List[Dict[str, Any]] = []
            while time.perf_counter() < deadline:
                membership = get_consul_membership(args.consul_url, args.service_name)
                entry = membership.get(service_id)
                if consul_join_ms is None and entry and entry.get("passing"):
                    consul_join_ms = round((time.perf_counter() - t_join_start) * 1000.0, 1)
                    log_event(events_fh, "consul_joined_passing", {"membership": membership})
                if consul_join_ms is not None:
                    join_burst = send_gateway_burst(args.gateway_url, args.query, args.burst, run_id, "join")
                    if any(r.get("served_by") == expected_served_by and r.get("status") == 200 for r in join_burst):
                        gw_join_ms = round((time.perf_counter() - t_join_start) * 1000.0, 1)
                        log_event(events_fh, "gateway_join_verified", {"burst": join_burst})
                        break
                time.sleep(0.25)

            trace["join"] = {
                "passed": consul_join_ms is not None and gw_join_ms is not None,
                "worker_boot_ms": worker_boot_ms,
                "consul_join_ms": consul_join_ms,
                "gateway_join_ms": gw_join_ms,
                "consul_membership": get_consul_membership(args.consul_url, args.service_name),
                "sample_requests": join_burst,
            }
            if not trace["join"]["passed"]:
                all_passed = False

            # Transition 2: Leave / Unready
            t_leave_start = time.perf_counter()
            if args.mode == "drain":
                http_request(f"{target_url}/internal/drain", method="POST", payload={})
            else:
                reduced = [r for r in original_roles if r != "search"]
                http_request(f"{target_url}/internal/roles", method="POST", payload={"roles": reduced})
            log_event(events_fh, "leave_triggered", {"mode": args.mode})

            consul_leave_ms = None
            gw_leave_ms = None
            leave_burst: List[Dict[str, Any]] = []
            deadline = t_leave_start + args.timeout
            while time.perf_counter() < deadline:
                membership = get_consul_membership(args.consul_url, args.service_name)
                entry = membership.get(service_id)
                is_removed_or_unready = entry is None or not entry.get("passing")
                if consul_leave_ms is None and is_removed_or_unready:
                    consul_leave_ms = round((time.perf_counter() - t_leave_start) * 1000.0, 1)
                    log_event(events_fh, "consul_left_or_unready", {"membership": membership})
                if consul_leave_ms is not None:
                    leave_burst = send_gateway_burst(args.gateway_url, args.query, args.burst, run_id, "leave")
                    if not any(r.get("served_by") == expected_served_by for r in leave_burst):
                        gw_leave_ms = round((time.perf_counter() - t_leave_start) * 1000.0, 1)
                        log_event(events_fh, "gateway_leave_verified", {"burst": leave_burst})
                        break
                time.sleep(0.25)

            trace["leave"] = {
                "passed": consul_leave_ms is not None and gw_leave_ms is not None,
                "consul_leave_ms": consul_leave_ms,
                "gateway_leave_ms": gw_leave_ms,
                "consul_membership": get_consul_membership(args.consul_url, args.service_name),
                "sample_requests": leave_burst,
            }
            if not trace["leave"]["passed"]:
                all_passed = False

            # Transition 3: Recover / Re-join
            t_recover_start = time.perf_counter()
            if args.mode == "drain":
                http_request(f"{target_url}/internal/resume", method="POST", payload={})
            else:
                restored = sorted(set(original_roles) | {"search"})
                http_request(f"{target_url}/internal/roles", method="POST", payload={"roles": restored})
            log_event(events_fh, "recover_triggered", {"mode": args.mode})

            consul_recover_ms = None
            gw_recover_ms = None
            recover_burst: List[Dict[str, Any]] = []
            deadline = t_recover_start + args.timeout
            while time.perf_counter() < deadline:
                membership = get_consul_membership(args.consul_url, args.service_name)
                entry = membership.get(service_id)
                if consul_recover_ms is None and entry and entry.get("passing"):
                    consul_recover_ms = round((time.perf_counter() - t_recover_start) * 1000.0, 1)
                    log_event(events_fh, "consul_recovered_passing", {"membership": membership})
                if consul_recover_ms is not None:
                    recover_burst = send_gateway_burst(args.gateway_url, args.query, args.burst, run_id, "recover")
                    if any(r.get("served_by") == expected_served_by and r.get("status") == 200 for r in recover_burst):
                        gw_recover_ms = round((time.perf_counter() - t_recover_start) * 1000.0, 1)
                        log_event(events_fh, "gateway_recover_verified", {"burst": recover_burst})
                        break
                time.sleep(0.25)

            trace["recover"] = {
                "passed": consul_recover_ms is not None and gw_recover_ms is not None,
                "consul_recover_ms": consul_recover_ms,
                "gateway_recover_ms": gw_recover_ms,
                "consul_membership": get_consul_membership(args.consul_url, args.service_name),
                "sample_requests": recover_burst,
            }
            if not trace["recover"]["passed"]:
                all_passed = False
    finally:
        try:
            if original_roles is not None:
                http_request(f"{target_url}/internal/roles", method="POST", payload={"roles": original_roles}, timeout=5.0)
                http_request(f"{target_url}/internal/resume", method="POST", payload={}, timeout=5.0)
        except Exception:
            pass

    trace["all_passed"] = all_passed
    (run_dir / "discovery_trace.json").write_text(json.dumps(trace, indent=2), encoding="utf-8")

    summary = {
        "run_id": run_id,
        "all_passed": all_passed,
        "public_api_isolated": trace["public_api_isolation"]["all_blocked"],
        "join_ms": trace["join"]["gateway_join_ms"],
        "leave_ms": trace["leave"]["gateway_leave_ms"],
        "recover_ms": trace["recover"]["gateway_recover_ms"],
        "trace_file": str(run_dir / "discovery_trace.json"),
    }
    print(json.dumps(summary, indent=2))
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
