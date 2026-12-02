#!/usr/bin/env python3
"""Deterministic local HTTP mirror serving datalake books with Gutenberg delimiters."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import sys
from typing import Dict, List, Tuple


START_MARKER_FMT = "*** START OF THE PROJECT GUTENBERG EBOOK {} ***"
END_MARKER_FMT = "*** END OF THE PROJECT GUTENBERG EBOOK {} ***"
BOOK_PATH_RE = re.compile(r"^/books/(\d+)(?:\.txt)?/?$")


def scan_datalake(datalake_dir: Path) -> Tuple[Dict[int, Tuple[Path, Path]], List[int], List[int]]:
    books: Dict[int, Tuple[Path, Path]] = {}
    missing_headers: List[int] = []
    empty_bodies: List[int] = []

    if not datalake_dir.exists():
        return books, missing_headers, empty_bodies

    for root, _, files in os.walk(datalake_dir):
        root_path = Path(root)
        for filename in sorted(files):
            if not filename.endswith(".body.txt"):
                continue
            prefix = filename[: -len(".body.txt")]
            if not prefix.isdigit():
                continue
            book_id = int(prefix)
            body_path = root_path / filename
            header_path = root_path / f"{book_id}.header.txt"
            if not header_path.exists():
                missing_headers.append(book_id)
                continue
            if body_path.stat().st_size == 0:
                empty_bodies.append(book_id)
                continue
            books[book_id] = (header_path, body_path)

    return books, sorted(missing_headers), sorted(empty_bodies)


def render_gutenberg_text(book_id: int, header_path: Path, body_path: Path) -> bytes:
    header = header_path.read_text(encoding="utf-8", errors="replace").strip()
    body = body_path.read_text(encoding="utf-8", errors="replace").strip()
    text = (
        f"{header}\n\n"
        f"{START_MARKER_FMT.format(book_id)}\n"
        f"{body}\n"
        f"{END_MARKER_FMT.format(book_id)}\n"
    )
    return text.encode("utf-8")


class ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def make_handler(books: Dict[int, Tuple[Path, Path]]):
    sorted_ids = sorted(books.keys())

    class CorpusHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/health":
                self._send_json(200, {"status": "ok", "book_count": len(books)})
                return
            if path == "/books":
                self._send_json(200, {"count": len(sorted_ids), "book_ids": sorted_ids})
                return

            match = BOOK_PATH_RE.match(path)
            if not match:
                self._send_json(404, {"error": "not_found"})
                return

            book_id = int(match.group(1))
            pair = books.get(book_id)
            if pair is None:
                self._send_json(404, {"error": "book_not_found", "book_id": book_id})
                return

            payload = render_gutenberg_text(book_id, pair[0], pair[1])
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def _send_json(self, status: int, body: dict) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args) -> None:
            return

    return CorpusHandler


def main() -> int:
    default_datalake = Path(__file__).resolve().parent.parent / "datalake"
    parser = argparse.ArgumentParser(description="Serve datalake books over HTTP for deterministic cluster runs.")
    parser.add_argument("--datalake", type=Path, default=default_datalake, help="Path to datalake directory")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8900, help="Listen port (default: 8900)")
    parser.add_argument("--check-only", action="store_true", help="Validate datalake pairs and exit without serving")
    args = parser.parse_args()

    books, missing_headers, empty_bodies = scan_datalake(args.datalake)
    summary = {
        "status": "ok" if books and not missing_headers and not empty_bodies else "error",
        "datalake": str(args.datalake),
        "book_count": len(books),
        "missing_headers": missing_headers,
        "empty_bodies": empty_bodies,
        "sample_ids": sorted(books.keys())[:10],
    }

    if args.check_only:
        print(json.dumps(summary, indent=2))
        return 0 if summary["status"] == "ok" else 1

    if not books:
        print(json.dumps(summary, indent=2), file=sys.stderr)
        return 1

    server = ReusableThreadingHTTPServer((args.host, args.port), make_handler(books))
    display_host = "127.0.0.1" if args.host == "0.0.0.0" else args.host
    print(f"Serving {len(books)} books from {args.datalake} on http://{args.host}:{args.port}")
    print(f"GUTENBERG_URL_TEMPLATE=http://{display_host}:{args.port}/books/%d")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
