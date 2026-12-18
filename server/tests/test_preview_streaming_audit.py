from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import json
from threading import Event
from types import SimpleNamespace
from weakref import WeakValueDictionary

import pytest

from benchmarks import preview_journal
from benchmarks.preview_journal import Journal, _encode
from benchmarks.preview_result_service import LeaseLost, PreviewResultService, final_digest
from test_preview_result_service import CONTRACT, RUN, quote


def test_reopen_attach_audit_and_seal_retain_only_a_constant_number_of_payloads(tmp_path, monkeypatch):
    path = tmp_path / "prefix.db"
    rows = [quote(i) for i in range(1, 513)]
    with closing(Journal(path, RUN, CONTRACT, create=True)) as journal:
        journal.commit(rows)

    class Payload(dict):
        pass

    live = WeakValueDictionary()

    def decode(raw):
        row = Payload(json.loads(raw))
        live[id(row)] = row
        assert len(live) <= 4
        return row

    with monkeypatch.context() as patch:
        patch.setattr(preview_journal, "json", SimpleNamespace(loads=decode, dumps=json.dumps))
        with closing(Journal(path, RUN, CONTRACT, create=False)) as journal, \
                PreviewResultService(journal, RUN, CONTRACT) as service:
            lease = service.acquire("worker", now_ms=1)
            proof = final_digest(journal.iter_verified())
            assert proof == sha256(b"\n".join(_encode(row, RUN) for row in rows)).hexdigest()
            service.finalize("worker", lease.epoch, proof, count=len(rows), now_ms=2)
        with closing(Journal(path, RUN, CONTRACT, create=False)) as journal, \
                PreviewResultService(journal, RUN, CONTRACT) as service:
            assert service.read_final().items[0]["final_digest"] == proof

    with closing(Journal(path, RUN, CONTRACT, create=False)) as journal:
        assert journal.read() == list(journal.iter_verified()) == rows
        with journal._transaction():
            assert journal._verified(takeover=True, indexed=True) == rows


def test_audit_uses_a_stable_snapshot_without_blocking_lease_or_appends(tmp_path):
    with closing(Journal(tmp_path / "preview.db", RUN, CONTRACT, create=True)) as journal, \
            PreviewResultService(journal, RUN, CONTRACT, lease_ttl_ms=10) as service:
        lease = service.acquire("worker", now_ms=0)
        service.append_preview("worker", lease.epoch, [quote(1), quote(2)], now_ms=1)
        reading, resume = Event(), Event()

        def audit():
            with closing(journal.iter_verified()) as stream:
                first = next(stream)
                reading.set()
                assert resume.wait(5)
                return [first, *stream]

        with ThreadPoolExecutor(max_workers=1) as executor:
            snapshot = executor.submit(audit)
            try:
                assert reading.wait(5)
                service.renew("worker", lease.epoch, now_ms=9)
                service.append_preview("worker", lease.epoch, [quote(3)], now_ms=11)
            finally:
                resume.set()
            assert snapshot.result(timeout=5) == [quote(1), quote(2)]
        assert list(journal.iter_verified()) == [quote(1), quote(2), quote(3)]


@pytest.mark.parametrize("damage", [
    "UPDATE service_checks SET digest=zeroblob(32) WHERE seq=2",
    "DELETE FROM service_checks WHERE seq=2",
    "UPDATE progress SET offset=7",
    "UPDATE progress SET digest=zeroblob(32)",
    "UPDATE previews SET code='changed' WHERE seq=2",
])
def test_late_damage_rejects_audit_and_seal_even_after_valid_first_row(tmp_path, damage):
    path = tmp_path / "preview.db"
    with closing(Journal(path, RUN, CONTRACT, create=True)) as journal, \
            PreviewResultService(journal, RUN, CONTRACT) as service:
        lease = service.acquire("worker", now_ms=0)
        rows = [quote(1), quote(2)]
        service.append_preview("worker", lease.epoch, rows, now_ms=1)
        journal._db.execute(damage)
        with closing(journal.iter_verified()) as stream:
            assert next(stream) == rows[0]
            with pytest.raises(ValueError, match="damaged"):
                list(stream)
        with pytest.raises(ValueError, match="damaged"):
            service.finalize("worker", lease.epoch, final_digest(rows), count=2, now_ms=2)
        assert journal._db.execute("SELECT final_seq FROM service_state").fetchone() == (0,)
    with pytest.raises(ValueError, match="damaged"):
        Journal(path, RUN, CONTRACT, create=False)


def test_revision_regression_is_rejected_even_for_a_consistent_hash_chain(tmp_path):
    with closing(Journal(tmp_path / "preview.db", RUN, CONTRACT, create=True)) as journal:
        rows = [quote(1, revision=2), quote(2), quote(3, code="asset-1", revision=3)]
        journal.commit(rows)
        rows[-1]["revision"] = 1
        journal._db.execute("UPDATE previews SET revision=1,payload=? WHERE seq=3", (_encode(rows[-1], RUN),))
        digest = journal._binding
        for row in rows:
            digest = sha256(digest + _encode(row, RUN)).digest()
        journal._db.execute("UPDATE progress SET digest=?", (digest,))
        with pytest.raises(ValueError, match="sequence"):
            list(journal.iter_verified())


def test_failed_attachment_leaves_standalone_prefix_and_schema_unchanged(tmp_path):
    with closing(Journal(tmp_path / "preview.db", RUN, CONTRACT, create=True)) as journal:
        rows = [quote(1), quote(2, day="2025-01-03")]
        journal.commit(rows)
        with pytest.raises(ValueError, match="mixed trading days"):
            PreviewResultService(journal, RUN, CONTRACT)
        assert not journal._managed()
        assert journal.read() == rows
        assert journal.commit([quote(3)]) == 1


def test_expiry_during_streaming_finalization_rolls_back_the_seal(tmp_path, monkeypatch):
    with closing(Journal(tmp_path / "preview.db", RUN, CONTRACT, create=True)) as journal, \
            PreviewResultService(journal, RUN, CONTRACT, lease_ttl_ms=10) as service:
        lease = service.acquire("worker", now_ms=0)
        service.append_preview("worker", lease.epoch, [quote(1)], now_ms=1)
        ticks = iter([9, 10])
        monkeypatch.setattr(service, "_now", lambda _: next(ticks))
        with pytest.raises(LeaseLost):
            service.finalize("worker", lease.epoch, final_digest([quote(1)]), count=1)
        assert service.read_final().items == []
