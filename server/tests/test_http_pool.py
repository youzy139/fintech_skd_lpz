import asyncio
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from app.services.http_pool import AsyncPooledHttpClient, PooledHttpClient


def test_pooled_http_client_replaces_closed_keepalive_before_mutation():
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        connections = 0

        def do_PUT(self):
            Handler.connections += 1
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            body = b'{"ok":true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()
            self.close_connection = True

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/workspace"
        client = PooledHttpClient(max_idle_seconds=30)
        for attempt in range(2):
            if attempt:
                time.sleep(0.05)
            status, headers, payload = client.request(
                "PUT", url, headers={"Content-Type": "application/json"},
                body=b'{"search":"probe"}', timeout=2)
            assert status == 200
            assert headers.get("Content-Type") == "application/json"
            assert payload == b'{"ok":true}'
        assert Handler.connections == 2
    finally:
        server.shutdown()
        server.server_close()


def test_async_pooled_http_client_reuses_connection():
    async def exercise():
        accepted = 0

        async def handle(reader, writer):
            nonlocal accepted
            accepted += 1
            try:
                while True:
                    line = await reader.readline()
                    if not line:
                        return
                    while True:
                        header = await reader.readline()
                        if header in {b"\r\n", b"\n", b""}:
                            break
                    body = b'{"ok":true}'
                    writer.write(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                        b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body)
                    await writer.drain()
            except (ConnectionError, asyncio.IncompleteReadError):
                pass
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except (ConnectionError, OSError):
                    pass

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = AsyncPooledHttpClient()
        try:
            for path in ("/a", "/b"):
                status, headers, payload = await client.request(
                    "GET", f"http://127.0.0.1:{port}{path}", headers={"Accept": "application/json"}, timeout=2)
                assert status == 200
                assert headers.get("Content-Type") == "application/json"
                assert payload == b'{"ok":true}'
            assert accepted == 1
        finally:
            await client.aclose()
            server.close()

    asyncio.run(exercise())
