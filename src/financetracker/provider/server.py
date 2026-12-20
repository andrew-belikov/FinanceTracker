"""Private HTTP listener. Do not log request lines, headers or exception text."""

from contextlib import closing
from functools import partial
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket
import sys
from uuid import uuid4

from financetracker.common.logging_setup import configure_logging, get_logger
from .protocol import ROOT, request
from .source import connect, read


class Handler(BaseHTTPRequestHandler):
    timeout = 3

    def log_message(self, *args):
        return

    def __getattr__(self, name):
        if name.startswith("do_"):
            return self.respond
        raise AttributeError(name)

    def respond(self):
        status, body, rid, method = request(
            self.headers,
            self.path,
            self.command,
            self.rfile,
            self.server.bearer,
            self.server.key,
            self.server.load,
        )
        get_logger(__name__).info(
            "provider_request", "Provider request", dict(method=method, status=status), request_id=rid
        )
        self.send_response_only(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Server(ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        return


def secret(name):
    value = (Path("/run/secrets") / name).read_bytes().strip()
    if len(value) < 32 or not value.isascii() or not value.isalnum():
        raise ValueError
    return value


def main():
    try:
        configure_logging()
        bearer = secret("bearer")
        password = secret("password").decode()
        key = secret("references")
        address = socket.gethostbyname("ft-provider-listener")
        if sys.argv[1:] == ["--healthcheck"]:
            with closing(HTTPConnection(address, 8080, timeout=2)) as http:
                http.request(
                    "POST",
                    ROOT + "capabilities",
                    b"{}",
                    {
                        "Content-Type": "application/json",
                        "Authorization": "Bearer " + bearer.decode(),
                        "X-Request-ID": str(uuid4()),
                    },
                )
                if http.getresponse().status != 200:
                    return 1
            with closing(connect(password)) as conn, conn.cursor() as cur:
                cur.execute("SELECT snapshot_at FROM portfolio_snapshots LIMIT 0")
            return 0
        with Server((address, 8080), Handler) as server:
            server.bearer, server.key, server.load = bearer, key, partial(read, password)
            server.serve_forever()
    except Exception:
        return 1


if __name__ == "__main__":
    sys.exit(main())
