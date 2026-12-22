import asyncio

from app.services.http_pool import AsyncPooledHttpClient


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
