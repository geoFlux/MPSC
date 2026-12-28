#!/usr/bin/env python3
"""Head-to-head bench driver: same fixture server, same URL sets, same poll
pattern as examples/bench.rs -- but driven over stdio against ANY mpsc-mcp
binary (mine or a counterpart's), so two implementations can be measured
under identical conditions.

Usage:
  python head2head.py <binary> <label> KEY=VALUE [KEY=VALUE ...]

  KEY=VALUE pairs are environment overrides, e.g.
      BP_WORKERS=10 BP_RING_CAP=32 BP_DB=C:/.../db
      MPSC_WORKERS=10 MPSC_RING_CAPACITY=32 MPSC_DB_PATH=...
  Fixture base: set H2H_BASE (default http://127.0.0.1:18099).

Bench 1: 40 URLs, deterministic delays (200 + (i*397) % 2300) ms, K=10,
         poll max_items=20 wait 1500 until all drained.
Bench 2: 39 mixed-delay pages + /target (1200 ms, carries THE-ANSWER) at
         index 27; poll max_items=10 wait 700; cancel on first hit.
"""
import json
import os
import subprocess
import sys
import time

BASE = os.environ.get("H2H_BASE", "http://127.0.0.1:18099")


class Driver:
    def __init__(self, binary, label, env_extra):
        self.label = label
        env = dict(os.environ)
        env.update(env_extra)
        self.p = subprocess.Popen(
            [binary],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=env,
        )
        self.next_id = 1

    def rpc(self, method, params):
        rid = self.next_id
        self.next_id += 1
        req = {"jsonrpc": "2.0", "id": rid, "method": method, "params": params}
        self.p.stdin.write(json.dumps(req).encode() + b"\n")
        self.p.stdin.flush()
        line = self.p.stdout.readline()
        resp = json.loads(line.decode())
        if "error" in resp:
            raise RuntimeError(f"rpc error: {resp['error']}")
        return resp["result"]

    def tool(self, name, args):
        res = self.rpc("tools/call", {"name": name, "arguments": args})
        return json.loads(res["content"][0]["text"])

    def close(self):
        try:
            self.p.stdin.close()
        except Exception:
            pass
        try:
            self.p.wait(timeout=5)
        except Exception:
            self.p.kill()


def delays(n):
    return [200 + ((i * 397) % 2300) for i in range(n)]


def run(binary, label, env_extra):
    n, workers = 40, 10
    dl = delays(n)
    serial_ms = sum(dl)
    urls = [f"{BASE}/slow/{d}" for d in dl]

    d = Driver(binary, label, env_extra)
    init = d.rpc("initialize", {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "head2head", "version": "1"}})
    pv = init.get("protocolVersion", "?")
    tools = [t["name"] for t in d.rpc("tools/list", {}).get("tools", [])]

    t0 = time.perf_counter()
    d.tool("enqueue_downloads", {"urls": urls})
    got, batches, first_ms = 0, 0, 0
    while got < n:
        poll = d.tool("poll_completed", {"max_items": 20, "wait_ms": 1500})
        items = poll.get("items", [])
        if items:
            batches += 1
            if first_ms == 0:
                first_ms = (time.perf_counter() - t0) * 1000
            got += len(items)
        if time.perf_counter() - t0 > 120:
            break
    wall = time.perf_counter() - t0

    print(f"== {label}: BENCH 1 throughput (n={n}, workers={workers}, debug build) ==")
    print(f"protocolVersion echoed : {pv}")
    print(f"tools/list             : {', '.join(tools)}")
    print(f"delays                 : {serial_ms} ms total (min {min(dl)} / max {max(dl)})")
    print(f"serial baseline        : {serial_ms/1000:.1f} s")
    print(f"pipeline wall          : {wall:.2f} s")
    print(f"speedup                : {serial_ms/1000/wall:.1f}x")
    print(f"first result           : {first_ms:.0f} ms after enqueue")
    print(f"drain batches          : {batches} (max_items=20, wait 1500 ms)")
    print(f"drained                : {got}/{n}")

    # ------------------------------------------------- bench 2: early exit
    target_idx = 27
    urls2, dl2 = [], []
    for i in range(n):
        if i == target_idx:
            urls2.append(f"{BASE}/target")
            dl2.append(1200)
        else:
            dly = 300 + ((i * 271) % 2200)
            urls2.append(f"{BASE}/slow/{dly}")
            dl2.append(dly)
    serial_to_target = sum(dl2[: target_idx + 1])

    d2 = Driver(binary, label, env_extra)
    d2.rpc("initialize", {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "head2head", "version": "1"}})
    t1 = time.perf_counter()
    d2.tool("enqueue_downloads", {"urls": urls2})
    answer_ms = None
    cancel = {}
    completed_at_cancel = 0
    while True:
        poll = d2.tool("poll_completed", {"max_items": 10, "wait_ms": 700})
        items = poll.get("items", [])
        hit = any("THE-ANSWER" in (i.get("digest") or "") for i in items)
        if hit:
            answer_ms = (time.perf_counter() - t1) * 1000
            completed_at_cancel = poll.get("completed_total", 0)
            cancel = d2.tool("cancel_queue", {"reason": "answer found at index 27"})
            break
        if time.perf_counter() - t1 > 60:
            break

    print()
    print(f"== {label}: BENCH 2 early exit (target at index {target_idx}/{n}, 1200 ms) ==")
    print(f"serial baseline        : {serial_to_target/1000:.1f} s to reach index {target_idx}")
    if answer_ms:
        print(f"answer at              : {answer_ms/1000:.2f} s")
        print(f"speedup                : {serial_to_target/1000/(answer_ms/1000):.1f}x")
    else:
        print("answer at              : TIMEOUT")
    print(f"completed at cancel    : {completed_at_cancel}")
    if cancel:
        keys = [k for k in ("cancelled_in_flight", "backlog_dropped", "flushed_from_ring",
                            "flushed_ring_items", "remaining_in_flight", "status") if k in cancel]
        print(f"cancel report          : " + ", ".join(f"{k}={cancel[k]}" for k in keys))
    d2.close()
    d.close()


if __name__ == "__main__":
    binary = sys.argv[1]
    label = sys.argv[2]
    env_extra = {}
    for tok in sys.argv[3:]:
        k, _, v = tok.partition("=")
        env_extra[k] = v
    run(binary, label, env_extra)