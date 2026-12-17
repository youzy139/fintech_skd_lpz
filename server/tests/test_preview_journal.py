from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from benchmarks.preview_journal import Journal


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


def test_ordered_wal_batches_and_partial_retry(tmp_path):
    path = tmp_path / "preview.db"
    rows = [quote(1), quote(2), quote(3, code="asset-1", revision=3, value=-13.1, input_offset=8)]
    with closing(Journal(path, RUN, CONTRACT, create=True)) as log:
        assert log._db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert log._db.execute("PRAGMA synchronous").fetchone() == (2,)
        assert log.commit([]) == 0
        assert log.commit(rows[:2]) == 2
        assert log.commit(rows[1:]) == 1
        assert log.commit([dict(reversed(list(r.items()))) for r in rows]) == 0
        assert log.read() == rows
    with closing(Journal(path, RUN, CONTRACT, create=False)) as log:
        assert log.read() == rows
        assert log.commit(rows) == 0
        assert log.commit([quote(4, day="2025-01-03", code="asset-1", input_offset=9)]) == 1


def test_create_and_binding_fail_closed_before_takeover(tmp_path):
    path = tmp_path / "preview.db"
    with pytest.raises(FileNotFoundError):
        Journal(path, RUN, CONTRACT, create=False)
    with closing(Journal(path, RUN, CONTRACT, create=True)) as log:
        with pytest.raises(FileExistsError):
            Journal(path, RUN, CONTRACT, create=True)
        for run, contract in (("b" * 32, CONTRACT), (RUN, "d" * 64), ("bad", CONTRACT), (RUN, "")):
            with pytest.raises(ValueError):
                Journal(path, run, contract, create=False)
        assert log.commit([quote(1)]) == 1


@pytest.mark.parametrize("bad", [
    dict(seq=4), dict(seq=True), dict(run_id="b" * 32), dict(day="20250201"), dict(code=""),
    dict(code="asset-1", revision=2), dict(code="asset-1", revision=1), dict(input_offset=2),
    dict(value=float("nan")), dict(value=True), dict(source_digest="wrong"), dict(features={}),
    dict(features={**quote(1)["features"], "sample_count": 3.0}), dict(alerts={}),
])
def test_rejected_batch_leaves_no_partial_rows(tmp_path, bad):
    with closing(Journal(tmp_path / "preview.db", RUN, CONTRACT, create=True)) as log:
        first = quote(1, revision=2)
        assert log.commit([first]) == 1
        with pytest.raises(ValueError):
            log.commit([quote(2), {**quote(3), **bad}])
        assert log.read() == [first]
        assert log.commit([quote(2)]) == 1


@pytest.mark.parametrize("changes", [dict(value=10), dict(unknown=1), dict(source_digest="f" * 64),
                                     dict(state={"label": "changed"}), dict(alerts=[{"id": "new"}])])
def test_same_sequence_must_replay_exact_payload(tmp_path, changes):
    with closing(Journal(tmp_path / "preview.db", RUN, CONTRACT, create=True)) as log:
        log.commit([quote(1)])
        with pytest.raises(ValueError, match="conflicting"):
            log.commit([quote(1, **changes)])
        assert log.read() == [quote(1)]


@pytest.mark.parametrize("statement", [
    "UPDATE previews SET revision=7 WHERE seq=2",
    "DELETE FROM previews WHERE seq=2",
    "UPDATE progress SET offset=100",
    "UPDATE progress SET digest=zeroblob(32)",
    "UPDATE previews SET payload=CAST(REPLACE(CAST(payload AS TEXT), 'asset-2', 'mutated') AS BLOB) WHERE seq=2",
])
def test_reopening_detects_tampered_or_truncated_prefix(tmp_path, statement):
    path = tmp_path / "preview.db"
    with closing(Journal(path, RUN, CONTRACT, create=True)) as log:
        log.commit([quote(1), quote(2)])
    with closing(sqlite3.connect(path)) as db:
        db.execute(statement)
        db.commit()
    with pytest.raises(ValueError):
        Journal(path, RUN, CONTRACT, create=False)


@pytest.mark.parametrize("before_commit", [True, False])
def test_process_exit_fences_old_writer_and_recovers_whole_batch(tmp_path, before_commit):
    path = tmp_path / "preview.db"
    child = """
import json, os, sys
from pathlib import Path
from benchmarks.preview_journal import Journal
path, run, contract, before = sys.argv[1:]
log = Journal(Path(path), run, contract, create=False)
if before == 'yes':
    log._db.set_trace_callback(lambda sql: os._exit(91) if sql == 'COMMIT' else None)
log.commit(json.loads(sys.stdin.read()))
os._exit(92)
"""
    env = {k: v for k, v in os.environ.items() if not k.startswith("COV_CORE_") and k != "COVERAGE_PROCESS_START"}
    batch = [quote(2), quote(3)]
    with closing(Journal(path, RUN, CONTRACT, create=True)) as old:
        old.commit([quote(1)])
        result = subprocess.run(
            [sys.executable, "-B", "-c", child, str(path), RUN, CONTRACT, "yes" if before_commit else "no"],
            env=env, cwd=Path(__file__).resolve().parents[1], input=json.dumps(batch), text=True, timeout=15,
        )
        assert result.returncode == (91 if before_commit else 92)
        with pytest.raises(RuntimeError, match="superseded"):
            old.commit(batch)
    with closing(Journal(path, RUN, CONTRACT, create=False)) as replacement:
        assert replacement.read() == ([quote(1)] if before_commit else [quote(1), *batch])
        assert replacement.commit(batch) == (2 if before_commit else 0)
        assert replacement.read() == [quote(1), *batch]
