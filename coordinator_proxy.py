"""Local HTTP entry point for the two PostgreSQL-backed coordinators."""
from contextlib import closing
from http.client import HTTPConnection, HTTPException
from http.server import ThreadingHTTPServer
from itertools import cycle
import os
from threading import Event, Lock, Thread
from urllib.parse import urlsplit

from compute_api import MAX_BATCH_REQUEST
from protocol import Handler

REQUEST_HEADERS = ("Authorization", "Content-Type", "Content-Length")
RESPONSE_HEADERS = ("Content-Type", "Content-Length", "Cache-Control", "Retry-After")


class Upstreams:
    def __init__(self, addresses):
        self.addresses = addresses
        self.order = cycle(addresses)
        self.ready = set()
        self.lock = Lock()

    def refresh(self):
        ready = set()
        for address in self.addresses:
            try:
                with closing(HTTPConnection(address, timeout=0.5)) as connection:
                    connection.request("GET", "/ready")
                    with connection.getresponse() as response:
                        if response.status == 200:
                            ready.add(address)
            except (OSError, HTTPException):
                continue
        with self.lock:
            self.ready = ready

    def choose(self):
        with self.lock:
            for _ in self.addresses:
                address = next(self.order)
                if address in self.ready:
                    return address
        return None


def handler(upstreams):
    class Proxy(Handler):
        def setup(self):
            self.request.settimeout(10)
            super().setup()

        def do_GET(self):
            self.forward()

        def do_POST(self):
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                return self.reply({"error": "Invalid Content-Length"}, 400)
            if not 0 <= length <= MAX_BATCH_REQUEST or self.headers.get("Transfer-Encoding"):
                return self.reply({"error": "Unsupported request framing"}, 413)
            body = self.rfile.read(length)
            if len(body) != length:
                return self.reply({"error": "Incomplete request"}, 400)
            self.forward(body)

        def forward(self, body=None):
            if self.path == "/ready":
                ready = bool(upstreams.choose())
                return self.reply({"ready": ready}, 200 if ready else 503)
            if not self.path.startswith("/") or self.path.startswith("//") or urlsplit(self.path).netloc:
                return self.reply({"error": "Invalid request target"}, 400)
            address = upstreams.choose()
            if address is None:
                return self.reply({"error": "No ready coordinator"}, 503, retry_after=1)
            headers = {name: self.headers[name] for name in REQUEST_HEADERS if name in self.headers}
            with closing(HTTPConnection(address, timeout=5)) as connection:
                try:
                    connection.request(self.command, self.path, body=body, headers=headers)
                    reply = connection.getresponse()
                except (OSError, HTTPException):
                    # An upstream might have committed. Close this connection
                    # so the caller's own operation-specific retry policy runs.
                    self.close_connection = True
                    return
                with reply:
                    self.send_response(reply.status)
                    for name in RESPONSE_HEADERS:
                        if name in reply.headers:
                            self.send_header(name, reply.headers[name])
                    self.end_headers()
                    try:
                        while chunk := reply.read1(65536):
                            self.wfile.write(chunk)
                    except (OSError, HTTPException):
                        self.close_connection = True

    return Proxy


def main():
    upstreams = Upstreams(tuple(os.environ["SPAREGRID_UPSTREAMS"].split(",")))
    upstreams.refresh()
    stop = Event()

    def monitor():
        while not stop.wait(0.25):
            upstreams.refresh()

    thread = Thread(target=monitor, daemon=True)
    thread.start()
    try:
        with ThreadingHTTPServer((os.getenv("BIND", "127.0.0.1"), int(os.getenv("PORT", "8099"))),
                                 handler(upstreams)) as server:
            server.serve_forever()
    finally:
        stop.set()
        thread.join()


if __name__ == "__main__":
    main()
