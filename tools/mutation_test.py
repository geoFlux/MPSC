#!/usr/bin/env python3
"""Mutation-test the mpsc-mcp suite.

SQLite's testing doc leans on mutation testing: break the code on purpose,
run the suite, and check that something fails. A mutation that survives is
a hole in the suite; survivors get documented in TESTS.md.

Each mutation: patch exactly one source site, run the fast integration
binaries (lib unit + anomaly + boundaries + http_fetch + spec_conformance),
restore, record KILLED/SURVIVED and which tests caught it.

Usage:  python tools/mutation_test.py   (from the mpsc-mcp root or anywhere)
"""

import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

TEST_CMD = [
    "cargo", "test", "--no-fail-fast",
    "--lib",
    "--test", "anomaly",
    "--test", "boundaries",
    "--test", "http_fetch",
    "--test", "spec_conformance",
]

# (name, relpath, old, new, expected occurrences)
MUTATIONS = [
    ("M1  queued.fetch_sub(1→0) on claim", "src/pipeline.rs",
     "self.counters.queued.fetch_sub(1, Ordering::SeqCst);",
     "self.counters.queued.fetch_sub(0, Ordering::SeqCst);", 1),
    ("M2  old_token.cancel() removed", "src/pipeline.rs",
     "old_token.cancel();", "", 1),
    ("M3  pop_front→pop_back (LIFO backlog)", "src/pipeline.rs",
     "b.pop_front()", "b.pop_back()", 1),
    ("M4  buffered.fetch_sub(1→0) on drain", "src/pipeline.rs",
     "self.counters.buffered.fetch_sub(1, Ordering::SeqCst);",
     "self.counters.buffered.fetch_sub(0, Ordering::SeqCst);", 2),
    ("M5  is_cancelled()→false in claim loop", "src/pipeline.rs",
     "token.is_cancelled()", "false", 2),
    ("M6  digest word rule: space>0", "src/fetch.rs",
     "if space > max_chars / 2 {", "if space > 0 {", 1),
    ("M7  content-type gate: always strip", "src/fetch.rs",
     'content_type.contains("html")', "true", 1),
    ("M8  body cap: > cap → >= cap", "src/fetch.rs",
     "buf.len() as u64 + chunk.len() as u64 > cap",
     "buf.len() as u64 + chunk.len() as u64 >= cap", 1),
    ("M9  INSERT OR REPLACE → INSERT", "src/store.rs",
     "INSERT OR REPLACE INTO payloads", "INSERT INTO payloads", 1),
    ("M10 cancel flushed counter → 0", "src/pipeline.rs",
     "flushed += 1;", "flushed += 0;", 1),
]


def read(p: Path) -> str:
    return p.read_text(encoding="utf-8")


def write(p: Path, s: str) -> None:
    p.write_text(s, encoding="utf-8", newline="")


def apply_mutation(path: Path, old: str, new: str, count: int):
    """Return (mutated_source, None) or (None, error). CRLF-aware."""
    src = read(path)
    if src.count(old) == count:
        return src.replace(old, new), None
    old_c, new_c = old.replace("\n", "\r\n"), new.replace("\n", "\r\n")
    if src.count(old_c) == count:
        return src.replace(old_c, new_c), None
    return None, f"expected {count} occurrence(s), found {src.count(old)} (crlf {src.count(old_c)})"


def run_tests():
    t0 = time.time()
    r = subprocess.run(TEST_CMD, cwd=ROOT, capture_output=True,
                       text=True, errors="replace")
    out = (r.stdout or "") + (r.stderr or "")
    return r.returncode, out, time.time() - t0


def failing_tests(out: str):
    """Test names that reported FAILED, in order, deduped."""
    seen, res = set(), []
    for line in out.splitlines():
        ls = line.strip()
        if ls.startswith("test ") and ls.endswith("FAILED") and "test result" not in ls:
            name = ls[len("test "):].rsplit(" ", 1)[0].strip()
            if name not in seen:
                seen.add(name)
                res.append(name)
    return res


def main():
    results = []
    for name, rel, old, new, count in MUTATIONS:
        path = ROOT / rel
        orig = read(path)
        mutated, err = apply_mutation(path, old, new, count)
        if err:
            results.append((name, "BAD-MUTATION", err))
            print(f"{name}: BAD — {err}", flush=True)
            continue
        write(path, mutated)
        try:
            rc, out, dt = run_tests()
        finally:
            write(path, orig)
        status = "KILLED" if rc != 0 else "SURVIVED"
        fails = failing_tests(out)
        results.append((name, status, fails))
        print(f"{name}: {status} ({dt:.1f}s) by={fails[:5]}", flush=True)

    print("\n=== mutation summary ===")
    killed = sum(1 for _, s, _ in results if s == "KILLED")
    for name, status, extra in results:
        if isinstance(extra, list) and extra:
            print(f"{status:13} {name}   [{', '.join(extra[:5])}]")
        else:
            print(f"{status:13} {name}   {extra}")
    print(f"\n{killed}/{len(results)} killed")
    return 0 if killed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())