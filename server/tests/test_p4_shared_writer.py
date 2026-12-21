from __future__ import annotations

from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import json
import sqlite3

import pytest

from benchmarks import p4_shared_writer as shared
from benchmarks.p4_shared_replay import replay
from benchmarks.preview_result_service import LeaseBusy, LeaseLost
from benchmarks.preview_stream import _encode
from test_p4_decision import CONTRACT, evidence


@pytest.fixture(scope="module")
def workload():
    seed, plan, facts, windows = evidence(8)
    lanes, packets = [], []
    for run in ("1" * 32, "2" * 32, "3" * 32):
        lane = shared.Lane(dict(seed, run_id=run), CONTRACT, [dict(q, run_id=run) for q in plan])
        digest = sha256(_encode(lane.seed)).digest()
        rows = []
        for q, f, raw in zip(lane.plan, facts, windows, strict=True):
            digest = sha256(digest + _encode(q)).digest()
            payload = _encode(dict(f, run_id=run, source_digest=digest.hex()))
            rows.append(shared.Packet(run, q["seq"], payload, _encode(dict(json.loads(raw), run_id=run))))
        lanes.append(lane)
        packets.append(rows)
    return lanes, packets


def test_shared_wal_prefixes_and_per_lane_credit(tmp_path, workload):
    lanes, (a, b, c) = workload
    with closing(shared.SharedWriter(tmp_path / "s", lanes, create=True, cross=True,
                                    capacity=3, max_rows=3)) as w:
        lease = w.acquire()
        assert w.db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert w.db.execute("PRAGMA synchronous").fetchone() == (2,)
        assert w.offer(lease, a[1])
        with pytest.raises(BufferError):
            w.offer(lease, a[3])
        assert w.flush(lease) is None
        for p in (b[1], b[0], c[0], c[1]):
            assert w.offer(lease, p)
        group = w.flush(lease)
        assert group.ready == 4
        assert {run: [p[0] for p in rows] for run, rows in group.receipts.items()} == {
            b[0].run: [1, 2], c[0].run: [1]}
        with pytest.raises(ValueError, match="outstanding"):
            w.release(lease)
        assert w.offer(lease, a[0])
        assert w.flush(lease).ready == 3
        assert w.flush(lease) is None
        w.release(lease)


def test_byte_limit_does_not_starve_skipped_lane(tmp_path, workload):
    lanes, (a, b, c) = workload
    large = replace(b[0], window=b[0].window + b" " * (a[0].size + c[0].size))
    with closing(shared.SharedWriter(tmp_path / "s", lanes, create=True, cross=True, max_bytes=large.size)) as w:
        lease = w.acquire()
        with pytest.raises(ValueError, match="oversized"):
            w.offer(lease, replace(large, window=large.window + b" "))
        for p in (a[0], large, c[0]):
            w.offer(lease, p)
        group = w.flush(lease)
        assert group.size == a[0].size + c[0].size
        assert group.ready == 3
        w.offer(lease, a[1])
        assert w.flush(lease).size == large.size
        assert w.flush(lease).size == a[1].size


def test_one_row_budget_does_not_starve_other_lanes(tmp_path, workload):
    lanes, packets = workload
    with closing(shared.SharedWriter(tmp_path / "s", lanes, create=True, cross=True,
                                    max_bytes=max(p.size for rows in packets for p in rows))) as w:
        lease = w.acquire()
        for rows in packets:
            for packet in rows:
                w.offer(lease, packet)
        for lane in lanes:
            assert list(w.flush(lease).receipts) == [lane.run]


def test_conflicting_pending_and_persisted_replay(tmp_path, workload):
    lanes, (a, *_) = workload
    with closing(shared.SharedWriter(tmp_path / "s", lanes, create=True, cross=True)) as w:
        lease = w.acquire()
        packet = a[0]
        altered = replace(packet, payload=_encode(dict(json.loads(packet.payload), extra=1)))
        assert w.offer(lease, packet)
        for state in ("pending", "durable"):
            assert not w.offer(lease, packet)
            with pytest.raises(ValueError, match="conflicting"):
                w.offer(lease, altered)
            if state == "pending":
                w.flush(lease)
        assert w.flush(lease) is None
        assert w.db.execute("SELECT COUNT(*) FROM outbox").fetchone() == (1,)


@pytest.mark.parametrize("fault", ["disk", "window", "partition", "horizon", "digest", "expired"])
def test_multi_lane_atomic_rollback(tmp_path, workload, monkeypatch, fault):
    lanes, (a, b, _) = workload
    with closing(shared.SharedWriter(tmp_path / "s", lanes, create=True, cross=True)) as w:
        lease = w.acquire()
        p = b[0]
        if fault == "disk":
            w.db.execute(f"""CREATE TRIGGER lost BEFORE INSERT ON outbox WHEN NEW.run='{p.run}'
                          BEGIN SELECT RAISE(ABORT, 'simulated disk error'); END""")
        elif fault == "window":
            p = replace(p, window=b[1].window)
        elif fault == "expired":
            ticks = iter((lease.expires_at_ms - 1, lease.expires_at_ms))
            monkeypatch.setattr(shared, "_now", lambda: next(ticks))
        else:
            f = json.loads(p.payload)
            if fault == "horizon":
                f["state"]["trained_through"] = f["day"]
            elif fault == "digest":
                f["source_digest"] = "f" * 64
            else:
                f["kafka_partition"] += 1
            p = replace(p, payload=_encode(f))
        w.offer(lease, a[0])
        w.offer(lease, p)
        with pytest.raises(sqlite3.IntegrityError if fault == "disk" else ValueError):
            w.flush(lease)
        assert all(c.seq == 0 for c, _ in w.state.values())
        assert w.db.execute("SELECT MAX(seq) FROM lanes").fetchone() == (0,)
        for table in ("facts", "outbox"):
            assert w.db.execute(f"SELECT COUNT(*) FROM {table}").fetchone() == (0,)
        if fault == "disk":
            w.db.execute("DROP TRIGGER lost")
            assert len(w.flush(lease).receipts) == 2


def test_fenced_takeover_after_lost_ack(tmp_path, workload, monkeypatch):
    lanes, (a, b, _) = workload
    path = tmp_path / "s"
    with (closing(shared.SharedWriter(path, lanes, create=True, cross=True)) as old,
          closing(shared.SharedWriter(path, lanes, create=False, cross=True)) as new):
        lease = old.acquire()
        renewed = old.renew(lease)
        with pytest.raises(LeaseBusy):
            new.acquire()
        old.offer(lease, a[0])
        old.offer(lease, b[0])
        monkeypatch.setattr(old, "_receipts", lambda *a: iter(()))
        with pytest.raises(ValueError, match="receipts differ"):
            old.flush(lease)
        monkeypatch.setattr(shared, "_now", lambda: renewed.expires_at_ms)
        fresh = new.acquire()
        assert fresh.epoch == lease.epoch + 1
        with pytest.raises(LeaseLost):
            old.flush(lease)
        with pytest.raises(LeaseLost):
            new.offer(lease, a[1])
        for p in (a, b):
            assert not new.offer(fresh, p[0])
            assert new.offer(fresh, p[1])
        assert all(rows[0][2] == 2 for rows in new.flush(fresh).receipts.values())
        new.release(fresh)


@pytest.mark.parametrize("sql", ["DELETE FROM outbox", "UPDATE lanes SET seq=4", "DELETE FROM facts",
                                 "UPDATE outbox SET position=998", "UPDATE facts SET digest=x'00'"])
def test_damaged_prefix_rejected_on_reopen(tmp_path, workload, sql):
    lanes, (a, b, _) = workload
    path = tmp_path / "s"
    with closing(shared.SharedWriter(path, lanes, create=True, cross=True)) as w:
        lease = w.acquire()
        w.offer(lease, a[0])
        w.offer(lease, b[0])
        w.flush(lease)
        w.release(lease)
        w.db.execute("PRAGMA foreign_keys=OFF")
        w.db.execute(sql)
    with closing(shared.SharedWriter(path, lanes, create=False, cross=True)) as w:
        with pytest.raises(ValueError):
            w.acquire()


def test_replay_counts_and_persisted_results(tmp_path, workload):
    lanes, packets = workload
    timeline = [(2.0, p) for batch in packets for p in batch]
    single = replay(tmp_path / "a.sqlite", lanes, timeline, False)
    cross = replay(tmp_path / "b.sqlite", lanes, timeline, True)
    assert single["groups"] == 3
    assert cross["groups"] == cross["cross_groups"] == 1
    assert single["rows"] == cross["rows"] == 24
    assert single["restored"] == cross["restored"]
