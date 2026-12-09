#!/usr/bin/env python3
"""Update LAN IP addresses across all 14 Design A / Design B / Gateway .env files."""

import argparse
from pathlib import Path
import sys
from typing import Dict, List, Optional, Tuple


REPO_ROOT = Path(__file__).resolve().parent.parent


def update_env_file(path: Path, updates: Dict[str, str], dry_run: bool) -> Tuple[bool, List[str]]:
    if not path.exists():
        raise FileNotFoundError(f"Missing expected env file: {path}")

    original_lines = path.read_text(encoding="utf-8").splitlines()
    new_lines: List[str] = []
    seen_keys = set()
    changed_entries: List[str] = []

    for line in original_lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in line:
            new_lines.append(line)
            continue
        key, old_val = line.split("=", 1)
        clean_key = key.strip()
        if clean_key in updates:
            new_val = updates[clean_key]
            seen_keys.add(clean_key)
            if old_val != new_val:
                changed_entries.append(f"{clean_key}: {old_val} -> {new_val}")
            new_lines.append(f"{clean_key}={new_val}")
        else:
            new_lines.append(line)

    for key, val in updates.items():
        if key not in seen_keys:
            new_lines.append(f"{key}={val}")
            changed_entries.append(f"{key}: <added> -> {val}")

    if changed_entries and not dry_run:
        path.write_text("\n".join(new_lines) + "\n", encoding="utf-8", newline="\n")

    return bool(changed_entries), changed_entries


def build_target_specs(
    pc1: str,
    pc2: str,
    pc3: str,
    backup_count: Optional[int],
    include_w2_members: bool,
) -> List[Tuple[Path, Dict[str, str]]]:
    pc1 = pc1.strip()
    pc2 = pc2.strip()
    pc3 = pc3.strip()

    members_w1 = f"{pc1}:5701,{pc2}:5701,{pc3}:5701"
    members_w2 = f"{pc1}:5701,{pc1}:5702,{pc2}:5701,{pc2}:5702,{pc3}:5701,{pc3}:5702"
    active_w1_members = members_w2 if include_w2_members else members_w1

    consul_url = f"http://{pc1}:8500"
    minio_url = f"http://{pc1}:9000"
    corpus_tpl = f"http://{pc1}:8900/books/%d"

    specs: List[Tuple[Path, Dict[str, str]]] = [
        (REPO_ROOT / "deployments" / "design-a" / ".env.infra", {"INFRA_IP": pc1}),
        (REPO_ROOT / "deployments" / "gateway" / ".env.master", {"CONSUL_BIND_IP": pc1}),
    ]

    host_specs = [
        ("master", pc1, "5701", "7000", False),
        ("master-w2", pc1, "5702", "7001", True),
        ("pc2", pc2, "5701", "7000", False),
        ("pc2-w2", pc2, "5702", "7001", True),
        ("pc3", pc3, "5701", "7000", False),
        ("pc3-w2", pc3, "5702", "7001", True),
    ]

    for suffix, host_ip, hz_port, _, is_w2 in host_specs:
        specs.append(
            (
                REPO_ROOT / "deployments" / "design-a" / f".env.{suffix}",
                {
                    "HOST_IP": host_ip,
                    "CONSUL_URL": consul_url,
                    "RABBITMQ_HOST": pc1,
                    "MINIO_ENDPOINT": minio_url,
                    "GUTENBERG_URL_TEMPLATE": corpus_tpl,
                },
            )
        )

        hz_updates: Dict[str, str] = {
            "HOST_IP": host_ip,
            "CONSUL_URL": consul_url,
            "HAZELCAST_MEMBERS": members_w2 if is_w2 else active_w1_members,
            "HAZELCAST_PUBLIC_ADDRESS": f"{host_ip}:{hz_port}",
            "GUTENBERG_URL_TEMPLATE": corpus_tpl,
        }
        if backup_count is not None:
            hz_updates["HAZELCAST_BACKUP_COUNT"] = str(backup_count)
        specs.append((REPO_ROOT / "deployments" / "design-b" / f".env.{suffix}", hz_updates))

    return specs


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Configure PC1 (Master), PC2, and PC3 LAN IPs across all 14 lab .env files."
    )
    parser.add_argument("--pc1", required=True, help="Master PC1 LAN IP address (e.g. 10.22.146.70)")
    parser.add_argument("--pc2", required=True, help="Slave PC2 LAN IP address (e.g. 10.22.146.71)")
    parser.add_argument("--pc3", required=True, help="Slave PC3 LAN IP address (e.g. 10.22.146.72)")
    parser.add_argument(
        "--backup-count",
        type=int,
        choices=[0, 1, 2],
        default=None,
        help="Optional HAZELCAST_BACKUP_COUNT to set across all Design B .env files",
    )
    parser.add_argument(
        "--include-w2-members",
        action="store_true",
        help="Include :5702 worker-2 addresses inside Design B w1 HAZELCAST_MEMBERS too (for process scaling)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Preview changes without modifying files")
    args = parser.parse_args()

    specs = build_target_specs(
        pc1=args.pc1,
        pc2=args.pc2,
        pc3=args.pc3,
        backup_count=args.backup_count,
        include_w2_members=args.include_w2_members,
    )

    mode_label = "DRY RUN" if args.dry_run else "UPDATED"
    print(f"[{mode_label}] PC1={args.pc1}, PC2={args.pc2}, PC3={args.pc3}")
    updated_count = 0
    for path, updates in specs:
        changed, entries = update_env_file(path, updates, dry_run=args.dry_run)
        rel = path.relative_to(REPO_ROOT)
        if changed:
            updated_count += 1
            print(f"  * {rel} ({len(entries)} change(s))")
            for item in entries:
                print(f"      - {item}")
        else:
            print(f"  = {rel} (already up to date)")

    print(f"Done: {updated_count}/{len(specs)} files {'would change' if args.dry_run else 'updated'}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
