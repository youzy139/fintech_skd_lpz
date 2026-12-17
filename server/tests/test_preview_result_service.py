import asyncio
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest
from fastapi.testclient import TestClient
from fastapi.websockets import WebSocketDisconnect

from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import (
    LeaseBusy,
    LeaseLost,
    PreviewResultService,
    create_app,
    final_digest,
)


RUN = "a" * 32
CONTRACT = "c" * 64


def quote(seq, **changes):
    row = dict(seq=seq, run_id=RUN, day="2025-01-02", code=f"asset-{seq}", revision=1,
               value=10.0, features=dict(market_return=0.1, momentum=0.2, volatility=0.3,
                                         trend=None, sample_count=seq, correlation=None),
               state={"label": "test"}, alerts=[], input_offset=seq,
               source_digest=sha256(str(seq).encode()).hexdigest())
    row.update(changes)
    return row


def service(tmp_path: Path):
    journal = Journal(tmp_path / "preview.db", RUN, CONTRACT, create=True)
    result = PreviewResultService(journal, RUN, CONTRACT, lease_ttl_ms=10)
    return journal, result


def test_lease_fences_writes_and_persists_cursor(tmp_path):
    journal, result = service(tmp_path)
    try:
        lease = result.acquire("writer", now_ms=100)
        with pytest.raises(LeaseBusy):
            result.acquire("other", now_ms=105)
        assert result.append_preview("writer", lease.epoch, [quote(1)], now_ms=105) == 1
        page = result.read(after=0, limit=1)
        assert page.next_cursor == 1 and page.done and page.items[0]["kind"] == "PREVIEW"
        with pytest.raises(LeaseLost):
            result.append_preview("writer", lease.epoch, [quote(2)], now_ms=111)
        takeover = result.acquire("other", now_ms=111)
        with pytest.raises(LeaseLost):
            result.append_preview("writer", lease.epoch, [quote(2)], now_ms=112)
        assert result.append_preview("other", takeover.epoch, [quote(2)], now_ms=112) == 1
    finally:
        result.close()
        journal.close()


def test_final_is_explicit_and_monotonic_across_reopen(tmp_path):
    path = tmp_path / "preview.db"
    journal = Journal(path, RUN, CONTRACT, create=True)
    result = PreviewResultService(journal, RUN, CONTRACT, lease_ttl_ms=100)
    lease = result.acquire("writer", now_ms=100)
    rows = [quote(1), quote(2)]
    result.append_preview("writer", lease.epoch, rows, now_ms=101)
    assert result.read_final().items == []
    digest = result.finalize("writer", lease.epoch, final_digest(rows), count=2, now_ms=102)
    assert digest == final_digest(rows)
    final = result.read_final(limit=1)
    assert [item["seq"] for item in final.items] == [1]
    assert final.items[0]["source_seq"] == 2 and final.items[0]["payload"] == rows[-1]
    assert final.next_cursor == 1 and final.done
    assert result.finalize("writer", lease.epoch, digest, count=2, now_ms=103) == digest
    with pytest.raises(ValueError, match="conflicting"):
        result.finalize("writer", lease.epoch, "d" * 64, count=2, now_ms=104)
    result.close()
    journal.close()

    reopened_journal = Journal(path, RUN, CONTRACT, create=False)
    reopened = PreviewResultService(reopened_journal, RUN, CONTRACT, lease_ttl_ms=100)
    try:
        assert reopened.read_final() == final
        assert reopened.read_final(after=1).items == []
        lease2 = reopened.acquire("new", now_ms=200)
        with pytest.raises(RuntimeError, match="finalized"):
            reopened.append_preview("new", lease2.epoch, [quote(3)], now_ms=201)
    finally:
        reopened.close()
        reopened_journal.close()


def test_subscribe_first_fills_reconnect_cursor_and_final_stops(tmp_path):
    journal, result = service(tmp_path)
    lease = result.acquire("writer", now_ms=100)
    result.append_preview("writer", lease.epoch, [quote(1), quote(2)], now_ms=101)

    async def collect():
        stream = result.subscribe(after=1, kind="PREVIEW")
        first = await stream.__anext__()
        await stream.aclose()
        return first

    first = asyncio.run(collect())
    assert first["seq"] == 2 and first["kind"] == "PREVIEW"
    result.finalize("writer", lease.epoch, final_digest(journal.read()), count=2, now_ms=102)

    async def collect_final():
        return [item async for item in result.subscribe(after=0, kind="FINAL")]

    items = asyncio.run(collect_final())
    assert [(item["seq"], item["source_seq"]) for item in items] == [(1, 2)]
    result.close()
    journal.close()


def test_contract_binding_and_invalid_cursor_fail_closed(tmp_path):
    journal, result = service(tmp_path)
    try:
        with pytest.raises(ValueError):
            PreviewResultService(journal, RUN, "d" * 64)
        with pytest.raises(ValueError, match="cursor"):
            result.read(after=1)
        with pytest.raises(ValueError):
            result.acquire("", now_ms=1)
    finally:
        result.close()
        journal.close()


@pytest.fixture
def running(tmp_path):
    journal, result = service(tmp_path)
    try:
        yield result, result.acquire("writer", now_ms=100)
    finally:
        result.close()
        journal.close()


def test_busy_reopen_does_not_fence_live_lease_and_released_epoch_persists(tmp_path, running):
    old, lease = running
    journal = Journal(tmp_path / "preview.db", RUN, CONTRACT, create=False)
    with PreviewResultService(journal, RUN, CONTRACT, lease_ttl_ms=10) as peer:
        with pytest.raises(LeaseBusy):
            peer.acquire("other", now_ms=101)
        with pytest.raises(LeaseLost):
            peer.renew("writer", lease.epoch, now_ms=101)
        assert old.renew("writer", lease.epoch, now_ms=102).expires_at_ms == 112
        old.append_preview("writer", lease.epoch, [quote(1)], now_ms=110)
        with pytest.raises(LeaseBusy):
            peer.acquire("other", now_ms=111)
        current = peer.acquire("writer", now_ms=112)
        assert current.epoch > lease.epoch
        with pytest.raises(LeaseLost):
            old.append_preview("writer", lease.epoch, [quote(2)], now_ms=113)
        with pytest.raises(LeaseLost):
            old.release("writer", current.epoch, now_ms=113)
        with pytest.raises(LeaseLost):
            old.finalize("writer", lease.epoch, final_digest([quote(1)]), count=1, now_ms=113)
        assert peer.append_preview("writer", current.epoch, [quote(1), quote(2)], now_ms=113) == 1
        assert old.read() == peer.read()
        peer.release("writer", current.epoch, now_ms=114)
        with pytest.raises(LeaseLost):
            peer.renew("writer", current.epoch, now_ms=115)
    journal.close()
    reopened = Journal(tmp_path / "preview.db", RUN, CONTRACT, create=False)
    with PreviewResultService(reopened, RUN, CONTRACT) as service:
        replacement = service.acquire("new", now_ms=116)
        assert replacement.epoch == current.epoch + 1
        with pytest.raises(RuntimeError, match="lease"):
            reopened.commit([quote(3)])
    reopened.close()


def test_invalid_proofs_and_conflicting_updates_cannot_publish(running):
    result, lease = running
    rows = [quote(1), quote(2, code="asset-1", revision=2)]
    for invalid in (quote(2, kind="FINAL"), quote(2, day="2025-01-03"), quote(2, input_offset=1)):
        with pytest.raises(ValueError):
            result.append_preview("writer", lease.epoch, [rows[0], invalid], now_ms=101)
        assert result.read().items == []
    for count, proof in ((0, final_digest([])), (True, final_digest([]))):
        with pytest.raises(ValueError):
            result.finalize("writer", lease.epoch, proof, count=count, now_ms=102)
    assert result.append_preview("writer", lease.epoch, rows, now_ms=103) == 2
    assert result.append_preview("writer", lease.epoch, rows, now_ms=103) == 0
    with pytest.raises(ValueError, match="conflicting"):
        result.append_preview("writer", lease.epoch, [quote(1, value=99)], now_ms=103)
    for count, proof in ((2, final_digest(rows[:1])), (1, final_digest(rows)), (2, None)):
        with pytest.raises(ValueError):
            result.finalize("writer", lease.epoch, proof, count=count, now_ms=104)
        assert result.read_final().items == []
    with pytest.raises(RuntimeError):
        result.journal.commit([quote(3)])
    assert [x["payload"] for x in result.read().items] == rows


def test_expiry_during_write_rolls_back_both_progress_and_page_index(running, monkeypatch):
    service, lease = running
    ticks = iter([109, 110])
    monkeypatch.setattr(service, "_now", lambda _: next(ticks))
    with pytest.raises(LeaseLost):
        service.append_preview("writer", lease.epoch, [quote(1)])
    assert service.journal.read() == []
    assert service.journal._db.execute("SELECT COUNT(*) FROM service_checks").fetchone() == (0,)


def test_cursor_page_verifies_only_requested_rows_and_fails_closed_on_damage(running, monkeypatch):
    service, lease = running
    rows = [quote(i) for i in range(1, 150)]
    service.append_preview("writer", lease.epoch, rows, now_ms=102)
    monkeypatch.setattr(service.journal, "_verified", lambda *a, **k: pytest.fail("full scan"))
    assert [r["payload"] for r in service.read(after=146, limit=2).items] == rows[146:148]
    service.journal._db.execute("UPDATE previews SET revision=7 WHERE seq=147")
    with pytest.raises(ValueError, match="damaged"):
        service.read(after=146, limit=2)
    with TestClient(create_app({RUN: service})) as client:
        assert client.get(f"/results/{RUN}?after=146").status_code == 503


def test_http_and_ws_use_bounded_kind_specific_cursors(running):
    service, lease = running
    rows = [quote(i) for i in range(1, 131)]
    service.append_preview("writer", lease.epoch, rows[:65], now_ms=101)
    path = f"/results/{RUN}"
    with TestClient(create_app({RUN: service})) as client:
        for query in ("after=66", "kind=FINAL&after=1", "limit=101", "limit=0", "after=-1", "kind=final"):
            response = client.get(f"{path}?{query}")
            assert response.status_code == 422
            assert response.json()["error"]["request_id"] == response.headers["X-Request-ID"]
        assert client.get(f"/results/{'b' * 32}").status_code == 404
        assert client.post(path, json={}).status_code == 405
        assert client.get(f"{path}?kind=FINAL").json()["items"] == []
        page = client.get(f"{path}?after=62&limit=2").json()
        assert not page["done"] and page["next_cursor"] == 64
        with client.websocket_connect(f"/ws/{RUN}?kind=PREVIEW&after=62") as socket:
            assert [socket.receive_json() for _ in range(2)] == page["items"]
        with client.websocket_connect(f"/ws/{RUN}?after=64") as previews, \
                client.websocket_connect(f"/ws/{RUN}?kind=FINAL") as final:
            assert previews.receive_json()["seq"] == 65
            service.append_preview("writer", lease.epoch, rows[65:], now_ms=102)
            assert [previews.receive_json()["seq"] for _ in range(65)] == list(range(66, 131))
            digest = final_digest(rows)
            service.finalize("writer", lease.epoch, digest, count=len(rows), now_ms=103)
            item = final.receive_json()
            assert item["kind"] == "FINAL" and item["seq"] == 1 and item["source_seq"] == 130
            assert item["payload"] == rows[-1] and item["final_digest"] == digest
            assert client.get(f"{path}?kind=FINAL").json()["items"] == [item]
            for socket in (previews, final):
                with pytest.raises(WebSocketDisconnect) as stopped:
                    socket.receive_json()
                assert stopped.value.code == 1000
        for connection in (f"/ws/{RUN}?after=131", f"/ws/{RUN}?kind=OTHER", f"/ws/{'c' * 32}"):
            with client.websocket_connect(connection) as invalid:
                with pytest.raises(WebSocketDisconnect) as stopped:
                    invalid.receive_json()
                assert stopped.value.code == 1008
    assert not service._waiters


def test_disconnect_while_idle_cancels_pending_subscription(running):
    service, _ = running
    with TestClient(create_app({RUN: service})) as client:
        with client.websocket_connect(f"/ws/{RUN}") as socket:
            socket.close()
    assert not service._waiters


def test_attaching_to_existing_prefix_verifies_final_seal_on_restart(tmp_path):
    path = tmp_path / "attached.db"
    journal = Journal(path, RUN, CONTRACT, create=True)
    rows = [quote(1), quote(2)]
    journal.commit(rows)
    with PreviewResultService(journal, RUN, CONTRACT) as service:
        assert service.read().items[-1]["payload"] == rows[-1]
        lease = service.acquire("writer", now_ms=0)
        service.finalize("writer", lease.epoch, final_digest(rows), count=2, now_ms=100)
        journal._db.execute("UPDATE service_state SET final_digest=?", ("a" * 64,))
    journal.close()
    reopened = Journal(path, RUN, CONTRACT, create=False)
    try:
        with pytest.raises(ValueError, match="final result"):
            PreviewResultService(reopened, RUN, CONTRACT)
    finally:
        reopened.close()


@pytest.mark.parametrize("operation", ["append", "seal"])
def test_writer_crash_before_commit_does_not_expose_partial_batch_or_seal(tmp_path, running, operation):
    service, lease = running
    service.append_preview("writer", lease.epoch, [quote(1)], now_ms=101)
    child = """
import json, os, sys
from pathlib import Path
from benchmarks.preview_journal import Journal
from benchmarks.preview_result_service import PreviewResultService, final_digest
path, run, contract, action = sys.argv[1:]
journal = Journal(Path(path), run, contract, create=False)
result = PreviewResultService(journal, run, contract, lease_ttl_ms=10)
lease = result.acquire("child", now_ms=110)
proof = final_digest(journal.read())
journal._db.set_trace_callback(lambda sql: os._exit(91) if sql == 'COMMIT' else None)
if action == 'append':
    result.append_preview("child", lease.epoch, json.load(sys.stdin), now_ms=111)
else:
    result.finalize("child", lease.epoch, proof, count=1, now_ms=111)
"""
    env = {k: v for k, v in os.environ.items() if not k.startswith("COV_CORE_") and k != "COVERAGE_PROCESS_START"}
    proc = subprocess.run(
        [sys.executable, "-B", "-c", child, str(tmp_path / "preview.db"), RUN, CONTRACT, operation],
        env=env, cwd=Path(__file__).resolve().parents[1], input=json.dumps([quote(2), quote(3)]), text=True, timeout=20,
    )
    assert proc.returncode == 91
    assert service.journal.read() == [quote(1)]
    assert service.read_final().items == []
    with pytest.raises(LeaseBusy):
        service.acquire("new", now_ms=119)
    new = service.acquire("new", now_ms=120)
    assert new.epoch == lease.epoch + 2
    assert service.append_preview("new", new.epoch, [quote(2), quote(3)], now_ms=121) == 2
    service.finalize("new", new.epoch, final_digest(service.journal.read()), count=3, now_ms=122)
    assert service.read_final().items[0]["source_seq"] == 3


def test_damaged_page_index_blocks_finalization(running):
    service, lease = running
    rows = [quote(1), quote(2)]
    service.append_preview("writer", lease.epoch, rows, now_ms=101)
    service.journal._db.execute("UPDATE service_checks SET digest=zeroblob(32) WHERE seq=1")
    with pytest.raises(ValueError, match="page index"):
        service.finalize("writer", lease.epoch, final_digest(rows), count=2, now_ms=102)
    assert service.read_final().items == []
