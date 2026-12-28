"""Fixture HTTP server for mpsc-mcp benchmarking and manual tests.

Routes:
  /slow/<ms>   sleep <ms> ms, then 200 text/html with MARKER-<ms> + padding
  /plain       200 text/plain
  /404         404
  /target      200 text/html containing THE-ANSWER (early-exit demo)
  /big         3 MB text/plain
  anything else 200 text/plain "root"

Usage:  python tools/fixture_server.py [port]        (default 18099)
"""
import http.server
import re
import socketserver
import sys
import time

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 18099


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # keep stderr quiet
        pass

    def _send(self, status, ctype, body: bytes):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        m = re.match(r"^/slow/(\d+)$", path)
        if m:
            ms = int(m.group(1))
            time.sleep(ms / 1000.0)
            body = (
                f"<html><head><title>Fixture {ms}</title></head><body>"
                f"<p>MARKER-{ms} the quick answer sits here.</p>"
                f"<p>{'padding text. ' * 120}</p></body></html>"
            ).encode()
            self._send(200, "text/html; charset=utf-8", body)
        elif path == "/plain":
            self._send(200, "text/plain", b"PLAINTEXT-OK marker")
        elif path == "/404":
            self._send(404, "text/html", b"<html>nope</html>")
        elif path == "/target":
            body = (
                "<html><head><title>The Target Page</title></head><body>"
                "<p>THE-ANSWER: the corpus spine runs through Tricorn.</p>"
                f"<p>{'filler. ' * 200}</p></body></html>"
            ).encode()
            self._send(200, "text/html; charset=utf-8", body)
        elif path == "/big":
            self._send(200, "text/plain", b"x" * (3 * 1024 * 1024))
        else:
            self._send(200, "text/plain", b"root")


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    with Server(("127.0.0.1", PORT), Handler) as httpd:
        print(f"fixture server on 127.0.0.1:{PORT}", flush=True)
        httpd.serve_forever()