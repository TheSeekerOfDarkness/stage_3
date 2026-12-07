#!/usr/bin/env python3
"""Sample per-node CPU, RAM, network I/O, and per-process/container usage to JSONL (Linux & Windows)."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import time
from typing import Any, Dict, List, Optional, Tuple


RELEVANT_KEYWORDS = ("java", "nginx", "consul", "beam", "rabbitmq", "minio", "python")
STOP_REQUESTED = False

SIZE_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([a-zA-Z]+)?\s*$")
UNIT_TO_BYTES = {
    "": 1.0,
    "b": 1.0,
    "kb": 1_000.0,
    "kib": 1024.0,
    "mb": 1_000_000.0,
    "mib": 1024.0 ** 2,
    "gb": 1_000_000_000.0,
    "gib": 1024.0 ** 3,
    "tb": 1_000_000_000_000.0,
    "tib": 1024.0 ** 4,
}


def _handle_signal(signum: int, frame: Any) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True


def parse_pct(raw: Any) -> Optional[float]:
    if raw is None:
        return None
    text = str(raw).strip().rstrip("%").replace(",", ".")
    try:
        return round(float(text), 2)
    except ValueError:
        return None


def parse_size_bytes(raw: Any) -> Optional[float]:
    if raw is None:
        return None
    m = SIZE_RE.match(str(raw).strip())
    if not m:
        return None
    val = float(m.group(1))
    unit = (m.group(2) or "b").lower()
    factor = UNIT_TO_BYTES.get(unit)
    if factor is None:
        return None
    return val * factor


def parse_pair(raw: Any) -> Tuple[Optional[float], Optional[float]]:
    if not raw or "/" not in str(raw):
        return None, None
    left, right = str(raw).split("/", 1)
    return parse_size_bytes(left), parse_size_bytes(right)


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


def sample_windows_host_mem_cpu() -> Optional[Dict[str, float]]:
    if os.name != "nt":
        return None
    ps_cmd = (
        "$os = Get-CimInstance Win32_OperatingSystem; "
        "$cpu = (Get-CimInstance Win32_Processor | Measure-Object -Property LoadPercentage -Average).Average; "
        "$totalMb = [math]::Round($os.TotalVisibleMemorySize / 1024.0, 2); "
        "$freeMb = [math]::Round($os.FreePhysicalMemory / 1024.0, 2); "
        "$usedMb = [math]::Round($totalMb - $freeMb, 2); "
        "@{cpu_pct=[double]$cpu; ram_total_mb=$totalMb; ram_used_mb=$usedMb} | ConvertTo-Json -Compress"
    )
    try:
        out = subprocess.check_output(
            ["powershell", "-NoProfile", "-Command", ps_cmd],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=5,
        ).strip()
        if not out:
            return None
        parsed = json.loads(out)
        total_mb = float(parsed.get("ram_total_mb", 0.0))
        used_mb = float(parsed.get("ram_used_mb", 0.0))
        return {
            "cpu_pct": round(float(parsed.get("cpu_pct", 0.0)), 2),
            "ram_total_mb": round(total_mb, 2),
            "ram_used_mb": round(used_mb, 2),
            "ram_pct": round((used_mb / total_mb) * 100.0, 2) if total_mb > 0 else 0.0,
        }
    except Exception:
        return None


def sample_processes() -> List[Dict[str, Any]]:
    if os.name == "nt":
        return []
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


def sample_docker(
    docker_filter: Optional[str],
    prev_net_by_container: Dict[str, Tuple[float, float]],
    dt: float,
) -> List[Dict[str, Any]]:
    if shutil.which("docker") is None:
        return []
    try:
        out = subprocess.check_output(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=8,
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

        cpu_pct = parse_pct(obj.get("CPUPerc"))
        mem_used_b, mem_limit_b = parse_pair(obj.get("MemUsage"))
        mem_used_mb = round(mem_used_b / (1024.0 ** 2), 2) if mem_used_b is not None else None
        mem_limit_mb = round(mem_limit_b / (1024.0 ** 2), 2) if mem_limit_b is not None else None
        mem_pct = parse_pct(obj.get("MemPerc"))
        rx_b, tx_b = parse_pair(obj.get("NetIO"))

        rx_kb_s: Optional[float] = None
        tx_kb_s: Optional[float] = None
        if rx_b is not None and tx_b is not None:
            prev = prev_net_by_container.get(name)
            if prev is not None and dt > 0:
                rx_kb_s = round(max(0.0, rx_b - prev[0]) / dt / 1024.0, 2)
                tx_kb_s = round(max(0.0, tx_b - prev[1]) / dt / 1024.0, 2)
            prev_net_by_container[name] = (rx_b, tx_b)

        containers.append(
            {
                "name": name,
                "cpu_perc": obj.get("CPUPerc"),
                "cpu_pct": cpu_pct,
                "mem_usage": obj.get("MemUsage"),
                "mem_used_mb": mem_used_mb,
                "mem_limit_mb": mem_limit_mb,
                "mem_perc": obj.get("MemPerc"),
                "mem_pct": mem_pct,
                "net_io": obj.get("NetIO"),
                "net_rx_bytes": round(rx_b, 1) if rx_b is not None else None,
                "net_tx_bytes": round(tx_b, 1) if tx_b is not None else None,
                "net_rx_kb_s": rx_kb_s,
                "net_tx_kb_s": tx_kb_s,
            }
        )
    return containers


def summarize_containers(samples: List[Dict[str, Any]]) -> Dict[str, Any]:
    buckets: Dict[str, Dict[str, Any]] = {}
    for sample in samples:
        for c in sample.get("docker_stats") or []:
            name = c.get("name") or "unknown"
            b = buckets.setdefault(
                name,
                {"cpus": [], "mems": [], "rx_rates": [], "tx_rates": [], "rx_bytes": [], "tx_bytes": []},
            )
            if c.get("cpu_pct") is not None:
                b["cpus"].append(c["cpu_pct"])
            if c.get("mem_used_mb") is not None:
                b["mems"].append(c["mem_used_mb"])
            if c.get("net_rx_kb_s") is not None:
                b["rx_rates"].append(c["net_rx_kb_s"])
            if c.get("net_tx_kb_s") is not None:
                b["tx_rates"].append(c["net_tx_kb_s"])
            if c.get("net_rx_bytes") is not None:
                b["rx_bytes"].append(c["net_rx_bytes"])
            if c.get("net_tx_bytes") is not None:
                b["tx_bytes"].append(c["net_tx_bytes"])

    out: Dict[str, Any] = {}
    for name, b in sorted(buckets.items()):
        total_rx_mb = (
            round(max(0.0, b["rx_bytes"][-1] - b["rx_bytes"][0]) / (1024.0 ** 2), 3)
            if len(b["rx_bytes"]) >= 2
            else None
        )
        total_tx_mb = (
            round(max(0.0, b["tx_bytes"][-1] - b["tx_bytes"][0]) / (1024.0 ** 2), 3)
            if len(b["tx_bytes"]) >= 2
            else None
        )
        out[name] = {
            "samples": max(len(b["cpus"]), len(b["mems"])),
            "mean_cpu_pct": round(sum(b["cpus"]) / len(b["cpus"]), 2) if b["cpus"] else None,
            "max_cpu_pct": round(max(b["cpus"]), 2) if b["cpus"] else None,
            "mean_mem_mb": round(sum(b["mems"]) / len(b["mems"]), 2) if b["mems"] else None,
            "max_mem_mb": round(max(b["mems"]), 2) if b["mems"] else None,
            "mean_net_rx_kb_s": round(sum(b["rx_rates"]) / len(b["rx_rates"]), 2) if b["rx_rates"] else None,
            "mean_net_tx_kb_s": round(sum(b["tx_rates"]) / len(b["tx_rates"]), 2) if b["tx_rates"] else None,
            "delta_net_rx_mb": total_rx_mb,
            "delta_net_tx_mb": total_tx_mb,
        }
    return out


def summarize_processes(samples: List[Dict[str, Any]]) -> Dict[str, Any]:
    buckets: Dict[str, Dict[str, List[float]]] = {}
    for sample in samples:
        for p in sample.get("processes") or []:
            key = f"{p.get('comm', 'proc')}:{p.get('pid', 0)}"
            b = buckets.setdefault(key, {"cpus": [], "rss": []})
            b["cpus"].append(float(p.get("cpu_pct", 0.0)))
            b["rss"].append(float(p.get("rss_mb", 0.0)))
    out: Dict[str, Any] = {}
    for key, b in sorted(buckets.items()):
        out[key] = {
            "samples": len(b["cpus"]),
            "mean_cpu_pct": round(sum(b["cpus"]) / len(b["cpus"]), 2) if b["cpus"] else 0.0,
            "max_cpu_pct": round(max(b["cpus"]), 2) if b["cpus"] else 0.0,
            "mean_rss_mb": round(sum(b["rss"]) / len(b["rss"]), 2) if b["rss"] else 0.0,
            "max_rss_mb": round(max(b["rss"]), 2) if b["rss"] else 0.0,
        }
    return out


def summarize_samples(samples: List[Dict[str, Any]], run_id: str, host: str) -> Dict[str, Any]:
    if not samples:
        return {"run_id": run_id, "host": host, "sample_count": 0}
    cpus = [s["cpu_pct"] for s in samples if s.get("cpu_pct") is not None]
    rams = [s["ram_used_mb"] for s in samples if s.get("ram_used_mb") is not None]
    proc_rss = [s.get("process_rss_total_mb", 0.0) for s in samples]
    rx_rates = [s["net_rx_kb_s"] for s in samples if s.get("net_rx_kb_s") is not None]
    tx_rates = [s["net_tx_kb_s"] for s in samples if s.get("net_tx_kb_s") is not None]
    summary: Dict[str, Any] = {
        "run_id": run_id,
        "host": host,
        "sample_count": len(samples),
        "start_ts_ms": samples[0]["ts_ms"],
        "end_ts_ms": samples[-1]["ts_ms"],
        "cpu_source": samples[-1].get("cpu_source"),
        "mean_cpu_pct": round(sum(cpus) / len(cpus), 2) if cpus else None,
        "max_cpu_pct": round(max(cpus), 2) if cpus else None,
        "mean_ram_used_mb": round(sum(rams) / len(rams), 2) if rams else None,
        "max_ram_used_mb": round(max(rams), 2) if rams else None,
        "peak_process_rss_mb": round(max(proc_rss), 2) if proc_rss else 0.0,
        "mean_net_rx_kb_s": round(sum(rx_rates) / len(rx_rates), 2) if rx_rates else None,
        "mean_net_tx_kb_s": round(sum(tx_rates) / len(tx_rates), 2) if tx_rates else None,
    }
    per_container = summarize_containers(samples)
    if per_container:
        summary["per_container"] = per_container
    per_process = summarize_processes(samples)
    if per_process:
        summary["per_process"] = per_process
    return summary


def main() -> int:
    repo_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description="Sample host and service resource usage during a benchmark run.")
    parser.add_argument("--run-id", required=True, help="Run identifier matching benchmark_runner.py")
    parser.add_argument("--host-label", default=socket.gethostname(), help="Host identifier label")
    parser.add_argument("--interval", type=float, default=1.0, help="Sampling interval in seconds (default: 1.0)")
    parser.add_argument("--duration", type=float, default=0.0, help="Duration in seconds (0 = until Ctrl-C/SIGTERM)")
    parser.add_argument("--out", type=Path, default=None, help="Output JSONL path")
    parser.add_argument(
        "--docker-filter",
        default=None,
        help="Optional container-name substring filter for docker stats (empty string = all containers)",
    )
    parser.add_argument(
        "--no-docker",
        action="store_true",
        help="Disable automatic docker stats collection on Windows/non-Linux hosts",
    )
    args = parser.parse_args()

    out_path = args.out or (repo_root / "benchmarks" / "runs" / args.run_id / f"resources_{args.host_label}.jsonl")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path = out_path.with_name(out_path.stem + "_summary.json")

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    prev_stat = read_proc_stat()
    prev_net = read_proc_net_dev()
    has_proc = prev_stat is not None
    collect_docker = (not args.no_docker) and (
        args.docker_filter is not None or not has_proc
    )
    prev_docker_net: Dict[str, Tuple[float, float]] = {}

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
            cpu_source = "ps_sum"
            cur_stat = read_proc_stat()
            if cur_stat is not None and prev_stat is not None:
                d_busy = cur_stat[0] - prev_stat[0]
                d_total = cur_stat[1] - prev_stat[1]
                cpu_pct = round((d_busy / d_total) * 100.0, 2) if d_total > 0 else 0.0
                cpu_source = "proc_stat"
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

            docker_stats: List[Dict[str, Any]] = []
            if collect_docker:
                docker_stats = sample_docker(args.docker_filter, prev_docker_net, dt)

            docker_cpu_sum = round(
                sum(c["cpu_pct"] for c in docker_stats if c.get("cpu_pct") is not None), 2
            )
            docker_mem_sum = round(
                sum(c["mem_used_mb"] for c in docker_stats if c.get("mem_used_mb") is not None), 2
            )
            docker_rx_vals = [c["net_rx_kb_s"] for c in docker_stats if c.get("net_rx_kb_s") is not None]
            docker_tx_vals = [c["net_tx_kb_s"] for c in docker_stats if c.get("net_tx_kb_s") is not None]

            win_host = None
            if not has_proc and not docker_stats:
                win_host = sample_windows_host_mem_cpu()

            if cpu_pct is None:
                if docker_stats:
                    cpu_pct = docker_cpu_sum
                    cpu_source = "docker_stats"
                elif win_host is not None:
                    cpu_pct = win_host["cpu_pct"]
                    cpu_source = "windows_cim"
                else:
                    cpu_pct = proc_cpu_sum

            ram_total_mb = mem_info["ram_total_mb"] if mem_info else (win_host["ram_total_mb"] if win_host else None)
            if mem_info:
                ram_used_mb = mem_info["ram_used_mb"]
                ram_pct = mem_info["ram_pct"]
            elif docker_stats:
                ram_used_mb = docker_mem_sum
                ram_pct = None
            elif win_host:
                ram_used_mb = win_host["ram_used_mb"]
                ram_pct = win_host["ram_pct"]
            else:
                ram_used_mb = proc_rss_sum
                ram_pct = None

            if net_rx_kb_s is None and docker_rx_vals:
                net_rx_kb_s = round(sum(docker_rx_vals), 2)
            if net_tx_kb_s is None and docker_tx_vals:
                net_tx_kb_s = round(sum(docker_tx_vals), 2)

            effective_rss_sum = docker_mem_sum if (not procs and docker_stats) else proc_rss_sum

            record: Dict[str, Any] = {
                "ts_ms": int(time.time() * 1000),
                "run_id": args.run_id,
                "host": args.host_label,
                "cpu_pct": cpu_pct,
                "cpu_source": cpu_source,
                "ram_total_mb": ram_total_mb,
                "ram_used_mb": ram_used_mb,
                "ram_pct": ram_pct,
                "net_rx_kb_s": net_rx_kb_s,
                "net_tx_kb_s": net_tx_kb_s,
                "process_cpu_total_pct": docker_cpu_sum if (not procs and docker_stats) else proc_cpu_sum,
                "process_rss_total_mb": effective_rss_sum,
                "processes": procs,
            }
            if collect_docker:
                record["docker_stats"] = docker_stats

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
