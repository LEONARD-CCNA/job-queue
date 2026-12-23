"""A small page that shows the queue, for this computer only."""

from __future__ import annotations

import html
import json
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from urllib.parse import parse_qs, urlsplit

from jobq.queue import Queue

STATES = ("waiting", "running", "dead", "done", "cancelled")


def make_server(queue: Queue, port: int) -> ThreadingHTTPServer:
    page = (files("jobq") / "dashboard.html").read_text(encoding="utf-8")

    class Handler(BaseHTTPRequestHandler):
        server_version = "jobq"

        def log_message(self, format: str, *args: object) -> None:
            pass

        def _send(self, status: int, body: str, kind: str) -> None:
            data = body.encode()
            self.send_response(status)
            self.send_header("Content-Type", f"{kind}; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; frame-ancestors 'none'",
            )
            self.end_headers()
            self.wfile.write(data)

        def _ours(self) -> bool:
            """
            Refuses requests under another name. Otherwise a web page could point its own address at this computer and
            read the queue through the visitor's browser.
            """
            host = (self.headers.get("Host") or "").rpartition(":")[0]
            if host in ("localhost", "127.0.0.1"):
                return True
            self._send(HTTPStatus.FORBIDDEN, "Open this as localhost.", "text/plain")
            return False

        def do_GET(self) -> None:
            if not self._ours():
                return
            url = urlsplit(self.path)
            if url.path == "/":
                self._send(HTTPStatus.OK, page.replace("{{path}}", html.escape(queue.path)), "text/html")
            elif url.path == "/jobs":
                state = parse_qs(url.query).get("state", [""])[0]
                jobs = queue.list(state if state in STATES else None, 100)
                shown = [
                    {
                        "id": j.id,
                        "task": j.task,
                        "args": describe(j.args),
                        "state": j.state,
                        "tries": j.tries,
                        "error": j.error,
                        "result": None if j.result is None else json.dumps(j.result)[:200],
                        "when": datetime.fromtimestamp(j.finished or j.started or j.run_at).strftime("%d %b %H:%M:%S"),
                        "took": round(j.finished - j.started, 2) if j.finished and j.started else None,
                    }
                    for j in jobs
                ]
                self._send(HTTPStatus.OK, json.dumps({"counts": queue.counts(), "jobs": shown}), "application/json")
            else:
                self._send(HTTPStatus.NOT_FOUND, "Nothing here.", "text/plain")

        def do_POST(self) -> None:
            if not self._ours():
                return
            # Another site can make a browser send a plain form here, but not this header.
            if self.headers.get("X-Jobq") != "1":
                self._send(HTTPStatus.FORBIDDEN, "Use the page.", "text/plain")
                return
            _, action, number = [*self.path.split("/"), "", ""][:3]
            if action not in ("retry", "cancel") or not number.isascii() or not number.isdigit():
                self._send(HTTPStatus.NOT_FOUND, "Nothing here.", "text/plain")
                return
            ok = queue.retry(int(number)) if action == "retry" else queue.cancel(int(number))
            self._send(HTTPStatus.OK if ok else HTTPStatus.CONFLICT, json.dumps({"ok": ok}), "application/json")

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def describe(args: list[object]) -> str:
    """Arguments the way they'd be written in a call."""
    if len(args) == 2 and isinstance(args[0], list) and isinstance(args[1], dict):
        return ", ".join(
            [
                *(json.dumps(a, ensure_ascii=False) for a in args[0]),
                *(f"{k}={json.dumps(v, ensure_ascii=False)}" for k, v in args[1].items()),
            ]
        )[:300]
    return json.dumps(args, ensure_ascii=False)[:300]
