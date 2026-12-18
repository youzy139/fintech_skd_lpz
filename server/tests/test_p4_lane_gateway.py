from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from http.client import HTTPMessage
from io import BytesIO
from pathlib import Path
import re
from types import SimpleNamespace

import pytest
from websockets.datastructures import Headers

from benchmarks import p4_gateway


BASE = "http://gateway:8080"
RUN = "13abcdef" * 4


@pytest.mark.parametrize("lane", [-1, 8, True, False, 1.0, "1", None])
def test_reject_invalid_lane(lane):
    with pytest.raises(ValueError):
        p4_gateway.lane_url(BASE, lane)


@pytest.mark.parametrize("base", [
    "http://driver:8100", "http://127.0.0.1:5174", BASE + "/", BASE + "/lane/8",
    BASE + "/lane/00", BASE + "/lane/0/", BASE + "/lane/0?lane=1",
])
def test_bad_entry_rejected_before_http_or_websocket(monkeypatch, base):
    def unexpected(*args, **kwargs):
        pytest.fail("invalid private route was opened")

    monkeypatch.setattr(p4_gateway.urllib.request, "build_opener", unexpected)
    monkeypatch.setattr(p4_gateway.websockets, "connect", unexpected)
    with pytest.raises(ValueError):
        p4_gateway.lane_url(base, 1)
    with pytest.raises(ValueError):
        p4_gateway.page(base, RUN, "FINAL")

    async def exercise():
        with pytest.raises(ValueError):
            async with p4_gateway.connect(base, f"/ingest/{RUN}"):
                pytest.fail("invalid WebSocket route")

    asyncio.run(exercise())


@pytest.mark.parametrize("lane", [None, *range(8)])
def test_private_gateway_port_and_shutdown(monkeypatch, lane):
    class Server:
        def __init__(self, config):
            assert config.host == "0.0.0.0" and config.port == (8001 if lane is None else 8100 + lane)
            self.started, self.should_exit = True, False

        async def serve(self):
            await asyncio.sleep(0)
            assert self.should_exit

    monkeypatch.setattr(p4_gateway.uvicorn, "Server", Server)

    async def exercise():
        kwargs = {} if lane is None else {"port": 8100 + lane}
        async with p4_gateway.gateway({}, {}, **kwargs):
            pass

    asyncio.run(exercise())


@pytest.mark.parametrize("port", [True, None, 8001.0, "8100", 5174, 8080, 8099, 8108])
def test_invalid_port_never_creates_driver(monkeypatch, port):
    monkeypatch.setattr(p4_gateway, "create_app", lambda services: pytest.fail("unexpected driver"))

    async def exercise():
        with pytest.raises(ValueError):
            async with p4_gateway.gateway({}, {}, port=port):
                pytest.fail("invalid driver started")

    asyncio.run(exercise())


@pytest.mark.parametrize("lane,entries,lanes,ok", [
    (None, 1, [], True), (None, 1, ["0"], False), (0, 1, ["0"], True), (7, 1, ["7"], True),
    (2, 1, [], False), (2, 1, ["3"], False), (2, 1, ["2", "2"], False),
    (2, 0, ["2"], False), (2, 2, ["2"], False),
])
def test_http_and_ws_enforce_same_lane_on_every_response(monkeypatch, lane, entries, lanes, ok):
    base = BASE if lane is None else p4_gateway.lane_url(BASE, lane)
    headers, handshake = HTTPMessage(), Headers()
    for collection in (headers, handshake):
        for _ in range(entries):
            collection["x-marketlens-entry"] = "p4-nginx-v1"
        for value in lanes:
            collection["x-marketlens-lane"] = value

    def http(url, timeout):
        assert timeout == 10
        assert url == f"{base}/results/{RUN}?kind=PREVIEW&after=73&limit=100"
        body = BytesIO(b'{"items":[]}')
        body.headers = headers
        return body

    path = f"/ws/{RUN}?kind=PREVIEW&after=73"

    @asynccontextmanager
    async def ws(url, **kwargs):
        assert url == "ws" + base[4:] + path and kwargs["proxy"] is None
        yield SimpleNamespace(response=SimpleNamespace(headers=handshake))

    monkeypatch.setattr(p4_gateway.urllib.request, "build_opener", lambda *_: SimpleNamespace(open=http))
    monkeypatch.setattr(p4_gateway.websockets, "connect", ws)

    async def subscribe():
        async with p4_gateway.connect(base, path):
            assert ok

    if ok:
        assert p4_gateway.page(base, RUN, "PREVIEW", 73) == {"items": []}
        asyncio.run(subscribe())
    else:
        with pytest.raises(RuntimeError, match="Nginx"):
            p4_gateway.page(base, RUN, "PREVIEW", 73)
        with pytest.raises(RuntimeError, match="Nginx"):
            asyncio.run(subscribe())


def test_nginx_lane_path_whitelist_and_unprefixed_upstream():
    path = Path(__file__).resolve().parents[2] / "deploy" / "p4-nginx.conf"
    conf = path.read_text(encoding="utf-8")
    pattern, = re.findall(r'location ~ "(\^/lane/[^"]+)"', conf)
    route = re.compile(pattern.replace("(?<", "(?P<"))
    for i in range(8):
        assert p4_gateway.lane_url(BASE, i) == f"{BASE}/lane/{i}"
        for endpoint in ("ws", "ingest", "results"):
            target = f"/{endpoint}/{RUN}"
            match = route.fullmatch(f"/lane/{i}{target}")
            assert match.groupdict() == dict(lane_no=str(i), lane_path=target)
    for invalid in (f"8/ws/{RUN}", f"00/ws/{RUN}", f"1/api/{RUN}", f"2/ws/{RUN.upper()}",
                    f"0/ws/{RUN}d", f"4/results/{RUN}/more", "3/health"):
        assert not route.fullmatch("/lane/" + invalid)
    assert "set $target driver:810$lane_no;" in conf
    assert "proxy_pass http://$target$lane_path$is_args$args;" in conf
    assert "set $target driver:8001;" in conf
    assert re.findall(r"listen (\d+);", conf) == ["8080"]
