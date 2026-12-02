#!/usr/bin/env python3
"""Sample per-node CPU, RAM, network I/O, and worker/infra process usage to JSONL."""

import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import time
from typing import Any, Dict, List, Optional, Tuple


RELEVANT_KEYWORDS = ("java", "nginx", "consul", "beam", "rabbitmq", "minio", "python")
STOP_REQUESTED = False


def _handle_signal(signum: int, frame: Any) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True


def read_proc_stat() -> Optional[Tuple[int, int]]:
    stat_path = Path("/proc/stat")
    if not stat_path.exists():
        return None
    line = stat_path.read_text(encoding="utf-8").splitlines()[0]
    parts = line.split()
    if parts[0] != "cpu":
        return None
    values = [int(v) for v in parts[1:]]
    idle = values[3] + (values[4] if len(values) > 4 else 0)
    total = sum(values)
    return total - idle, total


def read_proc_meminfo() -> Optional[Dict[str, float]]:
    mem_path = Path("/proc/meminfo")
    if not mem_path.exists():
        return None
    kv: Dict[str, int] = {}
    for line in mem_path.read_text(encoding="utf-8").splitlines():
        if ":" not in line:
            continue
        k, v = line.split(":", 1)
        num = v.strip().split()[0]
        if num.isdigit():
            kv[k.strip()] = int(num)
    total_kb = kv.get("MemTotal", 0)
    avail_kb = kv.get("MemAvailable", kv.get("MemFree", 0))
    used_kb = max(0, total_kb - avail_kb)
    return {
        "ram_total_mb": round(total_kb / 1024.0, 2),
        "ram_used_mb": round(used_kb / 1024.0, 2),
        "ram_pct": round((used_kb / total_kb) * 100.0, 2) if total_kb > 0 else 0.0,
    }


def read_proc_net_dev() -> Optional[Tuple[int, int]]:
    net_path = Path("/proc/net/dev")
    if not net_path.exists():
        return None
    rx_total = 0
    tx_total = 0
    for line in net_path.read_text(encoding="utf-8").splitlines()[2:]:
        if ":" not in line:
            continue
        iface, data = line.split(":", 1)
        if iface.strip() == "lo":
            continue
        cols = data.split()
        if len(cols) >= 9:
            rx_total += int(cols[0])
            tx_total += int(cols[8])
    return rx_total, tx_total


def sample_processes() -> List[Dict[str, Any]]:
    my_pid = os.getpid()
    try:
        out = subprocess.check_output(
            ["ps", "-eo", "pid,pcpu,rss,comm,args"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=3,
        )
    except Exception:
        return []

    procs: List[Dict[str, Any]] = []
    for line in out.splitlines()[1:]:
        parts = line.strip().split(None, 4)
        if len(parts) < 4:
            continue
        try:
            pid = int(parts[0])
            cpu = float(parts[1].replace(",", "."))
            rss_kb = int(parts[2])
        except ValueError:
            continue
        if pid == my_pid:
            continue
        comm = parts[3]
        args = parts[4] if len(parts) > 4 else comm
        haystack = f"{comm} {args}".lower()
        if not any(kw in haystack for kw in RELEVANT_KEYWORDS):
            continue
        if "sample_resources.py" in haystack:
            continue
        procs.append(
            {
                "pid": pid,
                "cpu_pct": round(cpu, 2),
                "rss_mb": round(rss_kb / 1024.0, 2),
                "comm": os.path.basename(comm),
                "cmd": args[:160],
            }
        )
    return procs


def sample_docker(docker_filter: Optional[str]) -> List[Dict[str, Any]]:
    if shutil.which("docker") is None:
        return []
    try:
        out = subprocess.check_output(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
    except Exception:
        return []

    containers: List[Dict[str, Any]] = []
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        name = str(obj.get("Name", ""))
        if docker_filter and docker_filter not in name:
            continue
        containers.append(
            {
                "name": name,
                "cpu_perc": obj.get("CPUPerc"),
                "mem_usage": obj.get("MemUsage"),
                "mem_perc": obj.get("MemPerc"),
                "net_io": obj.get("NetIO"),
            }
        )
    return containers


def summarize_samples(samples: List[Dict[str, Any]], run_id: str, host: str) -> Dict[str, Any]:
    if not samples:
        return {"run_id": run_id, "host": host, "sample_count": 0}
    cpus = [s["cpu_pct"] for s in samples if s.get("cpu_pct") is not None]
    rams = [s["ram_used_mb"] for s in samples if s.get("ram_used_mb") is not None]
    proc_rss = [s.get("process_rss_total_mb", 0.0) for s in samples]
    rx_rates = [s["net_rx_kb_s"] for s in samples if s.get("net_rx_kb_s") is not None]
    tx_rates = [s["net_tx_kb_s"] for s in samples if s.get("net_tx_kb_s") is not None]
    return {
        "run_id": run_id,
        "host": host,
        "sample_count": len(samples),
        "start_ts_ms": samples[0]["ts_ms"],
        "end_ts_ms": samples[-1]["ts_ms"],
        "mean_cpu_pct": round(sum(cpus) / len(cpus), 2) if cpus else None,
        "max_cpu_pct": round(max(cpus), 2) if cpus else None,
        "mean_ram_used_mb": round(sum(rams) / len(rams), 2) if rams else None,
        "max_ram_used_mb": round(max(rams), 2) if rams else None,
        "peak_process_rss_mb": round(max(proc_rss), 2) if proc_rss else 0.0,
        "mean_net_rx_kb_s": round(sum(rx_rates) / len(rx_rates), 2) if rx_rates else None,
        "mean_net_tx_kb_s": round(sum(tx_rates) / len(tx_rates), 2) if tx_rates else None,
    }


def main() -> int:
    repo_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description="Sample host and service resource usage during a benchmark run.")
    parser.add_argument("--run-id", required=True, help="Run identifier matching benchmark_runner.py")
    parser.add_argument("--host-label", default=socket.gethostname(), help="Host identifier label")
    parser.add_argument("--interval", type=float, default=1.0, help="Sampling interval in seconds (default: 1.0)")
    parser.add_argument("--duration", type=float, default=0.0, help="Duration in seconds (0 = until Ctrl-C/SIGTERM)")
    parser.add_argument("--out", type=Path, default=None, help="Output JSONL path")
    parser.add_argument("--docker-filter", default=None, help="Optional container-name filter for docker stats")
    args = parser.parse_args()

    out_path = args.out or (repo_root / "benchmarks" / "runs" / args.run_id / f"resources_{args.host_label}.jsonl")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path = out_path.with_name(out_path.stem + "_summary.json")

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    prev_stat = read_proc_stat()
    prev_net = read_proc_net_dev()
    prev_ts = time.monotonic()
    start_ts = prev_ts
    samples: List[Dict[str, Any]] = []

    with out_path.open("w", encoding="utf-8") as fh:
        while not STOP_REQUESTED:
            time.sleep(max(0.1, args.interval))
            now_mono = time.monotonic()
            dt = max(1e-6, now_mono - prev_ts)

            procs = sample_processes()
            proc_cpu_sum = round(sum(p["cpu_pct"] for p in procs), 2)
            proc_rss_sum = round(sum(p["rss_mb"] for p in procs), 2)

            cpu_pct: Optional[float] = None
            cur_stat = read_proc_stat()
            if cur_stat is not None and prev_stat is not None:
                d_busy = cur_stat[0] - prev_stat[0]
                d_total = cur_stat[1] - prev_stat[1]
                cpu_pct = round((d_busy / d_total) * 100.0, 2) if d_total > 0 else 0.0
            prev_stat = cur_stat

            mem_info = read_proc_meminfo()
            net_rx_kb_s: Optional[float] = None
            net_tx_kb_s: Optional[float] = None
            cur_net = read_proc_net_dev()
            if cur_net is not None and prev_net is not None:
                net_rx_kb_s = round(max(0, cur_net[0] - prev_net[0]) / dt / 1024.0, 2)
                net_tx_kb_s = round(max(0, cur_net[1] - prev_net[1]) / dt / 1024.0, 2)
            prev_net = cur_net
            prev_ts = now_mono

            record: Dict[str, Any] = {
                "ts_ms": int(time.time() * 1000),
                "run_id": args.run_id,
                "host": args.host_label,
                "cpu_pct": cpu_pct if cpu_pct is not None else proc_cpu_sum,
                "cpu_source": "proc_stat" if cpu_pct is not None else "ps_sum",
                "ram_total_mb": mem_info["ram_total_mb"] if mem_info else None,
                "ram_used_mb": mem_info["ram_used_mb"] if mem_info else proc_rss_sum,
                "ram_pct": mem_info["ram_pct"] if mem_info else None,
                "net_rx_kb_s": net_rx_kb_s,
                "net_tx_kb_s": net_tx_kb_s,
                "process_cpu_total_pct": proc_cpu_sum,
                "process_rss_total_mb": proc_rss_sum,
                "processes": procs,
            }
            if args.docker_filter is not None:
                record["docker_stats"] = sample_docker(args.docker_filter)

            fh.write(json.dumps(record) + "\n")
            fh.flush()
            samples.append(record)

            if args.duration > 0 and (now_mono - start_ts) >= args.duration:
                break

    summary = summarize_samples(samples, args.run_id, args.host_label)
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
