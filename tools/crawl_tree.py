#!/usr/bin/env python3
"""§6 real-world crawl — orchestrator-driven expansion, N levels deep.

A live demonstration of the dynamic task tree (spec §6) driven through the
mpsc-mcp stdio MCP server. The driver is the orchestrator; per wave it:

  1. enqueue_downloads(wave, on_error=continue, dedupe=true,
     max_depth=MAX_DEPTH, max_children=CAP) — the §6 pipeline does the
     bounded, deduped, parallel download. The seen-set persists across
     waves (configure_crawl does not reset it; only spawn_crawl/cancel do),
     so a plain enqueue re-enqueued into the same generation dedupes.
  2. poll_until(when=drained) + poll_completed — drain the wave.
  3. fetch each page's raw HTML itself and pull its <a href> links (the
     pipeline's payload is HTML->text via strip_html, so hrefs do not
     survive into get_payload), filtered to the seed's domain + seen-set.

Depth is tracked wave by wave (0..MAX_DEPTH); wave MAX_DEPTH is fetched but
not expanded. The pipeline is the download engine + the crawl record; the
driver owns discovery and the tree.

Usage: python tools/crawl_tree.py [SEED] [MAX_DEPTH]
"""

import json
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError, URLError
from urllib.parse import urldefrag, urljoin, urlparse
from urllib.request import Request, urlopen

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVER = os.path.join(ROOT, "target", "debug", "mpsc-mcp.exe")
OUT_DIR = os.path.join(ROOT, "tools", "crawl-out")

SEED = (
    sys.argv[1]
    if len(sys.argv) > 1
    else "https://alexwang.ai/posts/reasoning-as-pathfinding/"
)
MAX_DEPTH = int(sys.argv[2]) if len(sys.argv) > 2 else 3

WORKERS = 16             # pipeline pool (the §6 download engine)
DISCOVERY_THREADS = 6    # raw-HTML link discovery, run after each drain
RING_CAP = 64            # headroom over a wave (backpressure still works)
MAX_CHILDREN = 1000      # pipeline budget: total children across the crawl
MAX_WAVE = 200           # driver safety cap on new URLs per wave
FETCH_TIMEOUT = 20
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# ---------------------------------------------------------------- MCP client

class Mcp:
    """Minimal newline-delimited JSON-RPC client (same shape as worker_sweep)."""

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


# ------------------------------------------------------------- link helpers

# href may be quoted or bare — minified Hugo emits unquoted attrs (href=/path),
# so a quotes-required pattern silently skips almost every link on the site.
HREF_RE = re.compile(r"""<a\s[^>]*?href\s*=\s*["']?([^\s>"']+)["']?""", re.I)


def hosts_of(seed):
    h = urlparse(seed).netloc.lower()
    if not h:
        return set()
    return {h, "www." + h} if not h.startswith("www.") else {h, h[4:]}


def normalize(url, base):
    """Resolve + clean a candidate link; None if not http(s)."""
    try:
        u = urljoin(base, url.strip())
    except ValueError:
        return None
    u, _ = urldefrag(u)  # strip #fragment
    p = urlparse(u)
    if p.scheme not in ("http", "https") or not p.netloc:
        return None
    path = p.path or "/"
    return f"{p.scheme}://{p.netloc.lower()}{path}" + (f"?{p.query}" if p.query else "")


def in_domain(url, hosts):
    return urlparse(url).netloc.lower() in hosts


def extract_links(html, base, hosts):
    """Return (internal_links, n_external) in document order, de-duplicated."""
    internal, external = [], set()
    for m in HREF_RE.finditer(html or ""):
        href = m.group(1)
        if href.lower().startswith(("mailto:", "javascript:", "tel:", "data:")):
            continue
        n = normalize(href, base)
        if not n:
            continue
        if in_domain(n, hosts):
            if n not in internal:
                internal.append(n)
        else:
            external.add(n)
    return internal, len(external)


def http_get(url):
    """Raw fetch for link discovery. Tolerates HTTP errors (reads the body)."""
    req = Request(url, headers={"User-Agent": UA, "Accept": "text/html,*/*"})
    try:
        with urlopen(req, timeout=FETCH_TIMEOUT) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except HTTPError as e:
        try:
            return e.code, e.read().decode("utf-8", "replace")
        except Exception:
            return e.code, ""
    except (URLError, TimeoutError, OSError):
        return 0, ""


# -------------------------------------------------------------------- driver

def drain(mcp):
    """Drain the current generation: poll_until(drained), sweeping stragglers."""
    items = {}
    for _ in range(60):
        pu = mcp.tool("poll_until", {"when": "drained", "max_items": 500, "wait_ms": 60000})
        for it in pu.get("items", []):
            items[it["url"]] = it
        if pu.get("remaining_in_flight", 1) == 0 and pu.get("buffered_in_ring", 1) == 0:
            pc = mcp.tool("poll_completed", {"max_items": 500, "wait_ms": 500})
            for it in pc.get("items", []):
                items[it["url"]] = it
            break
    return items


def discover(wave, tree, seen, depth):
    """Raw-HTML link discovery for one wave; returns the next frontier."""
    external_total = 0
    with ThreadPoolExecutor(DISCOVERY_THREADS) as ex:
        disc = list(
            ex.map(lambda u: (u,) + extract_links(http_get(u)[1], u, HOSTS), wave)
        )
    new = []
    for url, links, n_ext in disc:
        external_total += n_ext
        if url in tree:
            tree[url]["nlinks"] = len(links)
            tree[url]["links"] = links
        for l in links:
            if l not in seen:
                seen.add(l)
                tree[l] = {
                    "depth": depth + 1, "parent": url, "status": None,
                    "http": None, "bytes": None, "nlinks": None, "links": [],
                }
                new.append(l)
    capped = len(new) > MAX_WAVE
    if capped:
        new = new[:MAX_WAVE]
    return new, external_total, capped


def cleanup_db(db):
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(db + suffix)
        except OSError:
            pass


def main():
    global HOSTS
    if not os.path.exists(SERVER):
        print(f"missing {SERVER} — run cargo build first")
        return 1
    HOSTS = hosts_of(SEED)
    os.makedirs(OUT_DIR, exist_ok=True)
    db = os.path.join(os.environ["TEMP"], f"crawl-tree-{os.getpid()}.db")
    env = dict(
        os.environ,
        BP_DB=db,
        BP_RING_CAP=str(RING_CAP),
        BP_WORKERS=str(WORKERS),
        BP_USER_AGENT=UA,
        BP_FETCH_TIMEOUT_S=str(FETCH_TIMEOUT),
    )
    proc = subprocess.Popen(
        [SERVER], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, env=env,
    )
    mcp = Mcp(proc)
    mcp.call("initialize", {
        "protocolVersion": "2024-11-05", "capabilities": {},
        "clientInfo": {"name": "crawl-tree", "version": "0"},
    })

    seed_n = normalize(SEED, SEED) or SEED
    tree = {seed_n: {"depth": 0, "parent": None, "status": None, "http": None,
                     "bytes": None, "nlinks": None, "links": []}}
    seen = {seed_n}
    frontier = [seed_n]
    wave_stats = []
    external_seen = 0
    t0 = time.perf_counter()

    print(f"§6 crawl  seed={seed_n}  max_depth={MAX_DEPTH}  hosts={sorted(HOSTS)}")

    for depth in range(MAX_DEPTH + 1):
        wave = frontier
        if not wave:
            break
        print(f"\n== wave {depth}: {len(wave)} url(s) ==")
        rep = mcp.tool("enqueue_downloads", {
            "urls": wave, "on_error": "continue", "dedupe": True,
            "max_depth": MAX_DEPTH, "max_children": MAX_CHILDREN,
            "workers": WORKERS,
        })
        items = drain(mcp)
        ok = err = 0
        for url, it in items.items():
            st, hs = it.get("status"), it.get("http_status")
            if url in tree:
                tree[url]["status"] = st
                tree[url]["http"] = hs
                tree[url]["bytes"] = it.get("bytes")
            ok += st == "ok"
            err += st != "ok"
        line = f"   drained {len(items)} (ok {ok} / err {err})"
        new, n_ext, capped = [], 0, False
        if depth < MAX_DEPTH:
            new, n_ext, capped = discover(wave, tree, seen, depth)
            external_seen += n_ext
            line += f"  links found, {len(new)} new" + (" (capped)" if capped else "")
        else:
            line += "  (leaf wave — fetched, not expanded)"
        wave_stats.append({
            "depth": depth, "enqueued": len(wave), "queued": rep.get("queued"),
            "workers": rep.get("workers"), "drained": len(items), "ok": ok,
            "err": err, "new": len(new), "external_links_seen": n_ext,
        })
        print(line)
        frontier = new

    wall = time.perf_counter() - t0
    try:
        proc.stdin.close()
        proc.wait(timeout=10)
    except Exception:
        proc.kill()

    # ------------------------------------------------------------- report
    by_depth = {}
    for u, n in tree.items():
        by_depth.setdefault(n["depth"], []).append(u)
    total = len(tree)
    ok_total = sum(1 for n in tree.values() if n["status"] == "ok")
    err_total = sum(1 for n in tree.values() if n["status"] not in (None, "ok"))

    print("\n" + "=" * 60)
    print(f"crawl complete in {wall:.1f}s — {total} page(s)")
    for d in sorted(by_depth):
        nodes = by_depth[d]
        oks = sum(1 for u in nodes if tree[u]["status"] == "ok")
        print(f"  depth {d}: {len(nodes):>4} page(s)  ({oks} ok)")
    print(f"  totals: ok {ok_total} / err-or-non2xx {err_total}  "
          f"external links seen {external_seen} (not expanded)")

    # JSON
    payload = {
        "seed": seed_n, "max_depth": MAX_DEPTH, "hosts": sorted(HOSTS),
        "wall_s": round(wall, 1), "workers": WORKERS, "ring_cap": RING_CAP,
        "totals": {"pages": total, "ok": ok_total, "err": err_total,
                   "external_links_seen": external_seen},
        "waves": wave_stats,
        "by_depth": {str(d): sorted(us) for d, us in by_depth.items()},
        "tree": tree,
    }
    json_path = os.path.join(OUT_DIR, "crawl_tree.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)

    # Markdown: nested tree (DFS, indent by depth) + wave table
    children = {}
    for u, n in tree.items():
        children.setdefault(n["parent"], []).append(u)
    md = ["# §6 crawl tree", "",
          f"- **seed:** {seed_n}", f"- **max depth:** {MAX_DEPTH}",
          f"- **domain:** {', '.join(sorted(HOSTS))}",
          f"- **pages:** {total} (ok {ok_total}, err/non-2xx {err_total})",
          f"- **wall:** {wall:.1f}s · {WORKERS} workers · ring {RING_CAP}",
          f"- **external links seen:** {external_seen} (not expanded)", "",
          "## Waves", "",
          "| depth | enqueued | drained | ok | err | new |",
          "|---:|---:|---:|---:|---:|---:|"]
    for w in wave_stats:
        md.append(f"| {w['depth']} | {w['enqueued']} | {w['drained']} "
                  f"| {w['ok']} | {w['err']} | {w['new']} |")
    md += ["", "## Tree", "", "```"]

    # DFS from the seed (siblings sorted by url for stable output)
    def walk(u, indent):
        n = tree[u]
        st = n["status"] or "?"
        nl = n["nlinks"]
        nl_s = f"  ({nl} links)" if nl is not None else ""
        md.append(f"{'  ' * indent}[{st}] {u}{nl_s}")
        for c in sorted(children.get(u, [])):
            walk(c, indent + 1)

    walk(seed_n, 0)
    md += ["```", ""]
    md_path = os.path.join(OUT_DIR, "crawl_tree.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write("\n".join(md))

    print(f"\nwrote {json_path}")
    print(f"wrote {md_path}")
    cleanup_db(db)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())