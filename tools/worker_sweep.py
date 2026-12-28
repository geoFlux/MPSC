#!/usr/bin/env python3
"""Worker-count sweep: find a defensible default pool size.

N_JOBS URLs through a local fixture (LATENCY_MS latency each, ~2 KB html)
at W workers; measures wall time, throughput, and per-job elapsed_ms
percentiles. BP_RING_CAP is set >= batch so ring backpressure does not
confound worker scaling (a full ring parks workers on send — that is a
separate dimension).

Usage: python tools/worker_sweep.py
"""

import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVER = os.path.join(ROOT, "target", "debug", "mpsc-mcp.exe")
N_JOBS = 200
LATENCY_MS = 25
WORKERS = [1, 2, 4, 8, 16, 32, 64]
# Ring cap: 512 by default (window >= batch, isolates worker scaling);
# pass a number as argv[1] to see where the window binds instead.
RING_CAP = int(sys.argv[1]) if len(sys.argv) > 1 else 512

BODY = (
    b"<html><head><title>Fixture</title></head><body><p>SITE-%d the "
    b"answer sits here.</p><p>" + b"padding text. " * 120 + b"</p></body></html>"
)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        try:
            n = int(self.path.rsplit("-", 1)[-1])
        except ValueError:
            n = 0
        time.sleep(LATENCY_MS / 1000.0)
        body = BODY % n
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class Mcp:
    """Minimal newline-delimited JSON-RPC client for the server."""

    def __init__(self, proc):
        self.p = proc
        self.id = 0

    def call(self, method, params=None):
        self.id += 1
        msg = {"jsonrpc": "2.0", "id": self.id, "method": method, "params": params or {}}
        self.p.stdin.write((json.dumps(msg) + "\n").encode())
        self.p.stdin.flush()
        while True:
            line = self.p.stdout.readline()
            if not line:
                raise RuntimeError("server died")
            r = json.loads(line)
            if r.get("id") == self.id:
                return r

    def tool(self, name, args):
        r = self.call("tools/call", {"name": name, "arguments": args})
        return json.loads(r["result"]["content"][0]["text"])


def pct(xs, p):
    xs = sorted(xs)
    i = max(0, min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1)))))
    return xs[i]


def cleanup_db(db):
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(db + suffix)
        except OSError:
            pass


def run_sweep(w):
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    db = os.path.join(os.environ["TEMP"], f"sweep-{w}-{RING_CAP}-{os.getpid()}.db")
    env = dict(os.environ, BP_DB=db, BP_RING_CAP=str(RING_CAP))
    proc = subprocess.Popen(
        [SERVER],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env=env,
    )
    mcp = Mcp(proc)
    mcp.call(
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "sweep", "version": "0"},
        },
    )
    urls = [f"http://127.0.0.1:{port}/job-{i}" for i in range(N_JOBS)]

    t0 = time.perf_counter()
    rep = mcp.tool("enqueue_downloads", {"urls": urls, "workers": w})
    elapsed = []
    drained = 0
    while drained < N_JOBS:
        poll = mcp.tool("poll_completed", {"max_items": 50, "wait_ms": 1000})
        drained += poll["drained"]
        for it in poll["items"]:
            elapsed.append(it["elapsed_ms"])
    wall = time.perf_counter() - t0

    try:
        proc.stdin.close()
        proc.wait(timeout=10)
    except Exception:
        proc.kill()
    srv.shutdown()
    cleanup_db(db)
    return wall, elapsed, rep["workers"]


def main():
    if not os.path.exists(SERVER):
        print(f"missing {SERVER} — run cargo build first")
        return 1
    print(f"{N_JOBS} jobs, {LATENCY_MS} ms fixture latency, ring cap {RING_CAP}")
    print(f"{'W':>4} {'wall s':>8} {'jobs/s':>8} {'p50 ms':>7} {'p95 ms':>7} {'max ms':>7}  rep.workers")
    for w in WORKERS:
        wall, elapsed, rw = run_sweep(w)
        print(
            f"{w:>4} {wall:>8.2f} {N_JOBS / wall:>8.1f} "
            f"{pct(elapsed, 50):>7} {pct(elapsed, 95):>7} {max(elapsed):>7}  {rw}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())