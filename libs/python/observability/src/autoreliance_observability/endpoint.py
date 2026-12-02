"""GET /metrics in the Prometheus text format on the internal management port (default 9464; design "Observability").
Not routed by the gateway and not part of the OpenAPI contracts. Other paths are 404, other methods 405. Pre-scrape
hooks (consumer lag sampling) run before each scrape; a failing hook is logged and the scrape still answers."""
from __future__ import annotations

import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Iterable

from .metrics import CONTENT_TYPE, PlatformMetrics

DEFAULT_PORT = 9464
LOG = logging.getLogger(__name__)


class MetricsEndpoint:
    def __init__(self, metrics: PlatformMetrics, host: str = "0.0.0.0", port: int = DEFAULT_PORT,
                 before_scrape: Iterable[Callable[[], None]] = ()):
        hooks = list(before_scrape)

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802 - http.server API
                if self.path.split("?", 1)[0] != "/metrics":
                    self.send_error(404)
                    return
                for hook in hooks:
                    try:
                        hook()
                    except Exception as e:  # noqa: BLE001 - a failing hook must not break the scrape
                        LOG.warning("pre-scrape hook failed: %s", e)
                body = metrics.scrape()
                self.send_response(200)
                self.send_header("Content-Type", CONTENT_TYPE)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _not_allowed(self):
                self.send_response(405)
                self.send_header("Allow", "GET")
                self.send_header("Content-Length", "0")
                self.end_headers()

            do_POST = do_PUT = do_DELETE = do_PATCH = _not_allowed

            def log_message(self, fmt, *args):
                pass

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, name="metrics-endpoint", daemon=True)
        self._thread.start()

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
