from __future__ import annotations

from contextlib import closing
from datetime import date, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from server.benchmarks.confirmation_store import Ledger


RUNS = {run: [(date(year, 4, 12) + timedelta(days=i)).isoformat() for i in range(16)]
        for run, year in (("a", 2020), ("b", 2018))}


def message(run="a", index=0, **changes):
    day = RUNS[run][index]
    start = (date.fromisoformat(day) - date(1970, 1, 1)).days * 86400000
    data = dict(session_id="rt-resident-v1", run_id=run, event_time=day,
                window_start=start, window_end=start + 86400000)
    return json.dumps(data | changes).encode()


def test_independent_delivery_positions_and_plan_recovery(tmp_path):
    path = tmp_path / "ledger.db"
    plan = {run: list(days) for run, days in RUNS.items()}
    with closing(Ledger(path, plan)) as ledger:
        plan["a"].reverse()
        assert ledger.receipts() == []
        assert ledger.position("a", "out") == 0
        initial = ledger.record("a", "out", 2, message())
        assert initial == {"run": "a", "kind": "out", "day": RUNS["a"][0], "offset": 2,
                           "digest": sha256(message()).hexdigest(), "conflict": False}
        assert ledger.position("a", "candidate") == ledger.position("b", "out") == 0
        assert ledger.record("a", "out", 2, message()) == initial
        assert ledger.record("a", "out", 4, message()) == initial
        second = ledger.record("a", "out", 7, message(index=1))
        candidate = ledger.record("a", "candidate", 0, message())
        other = ledger.record("b", "out", 0, message("b"))
    with closing(Ledger(path, dict(reversed(RUNS.items())))) as restored:
        assert restored.position("a", "out") == 8
        assert restored.position("a", "candidate") == restored.position("b", "out") == 1
        assert restored.position("b", "candidate") == 0
        assert restored.record("a", "out", 4, message()) == initial
        assert restored.position("a", "out") == 8
        assert restored.receipts() == [initial, second, candidate, other]


@pytest.mark.parametrize("order", [("candidate", "out"), ("out", "candidate")])
def test_only_official_output_confirms_and_cross_topic_conflict_is_counted_once(tmp_path, order):
    path = tmp_path / "ledger.db"
    values = {"out": message(), "candidate": message() + b" "}
    with closing(Ledger(path, RUNS)) as ledger:
        first, second = order
        receipt = ledger.record("a", first, 0, values[first])
        assert not receipt["conflict"]
        peer = ledger.record("a", second, 0, values[second])
        assert peer["conflict"]
        assert ledger.record("a", second, 0, values[second]) == peer
        for kind in order:
            with pytest.raises(ValueError):
                ledger.record("a", kind, 1, message(changed=True))
            assert ledger.position("a", kind) == 1
    with closing(Ledger(path, RUNS)) as restored:
        rows = restored.receipts()
        assert rows == [receipt, peer]
        assert sum(row["conflict"] for row in rows) == 1
        assert [row["digest"] for row in rows if row["kind"] == "out"] == [sha256(values["out"]).hexdigest()]


@pytest.mark.parametrize("change", [
    {"session_id": "foreign"}, {"run_id": "b"}, {"event_time": "2020-04-28"},
    {"window_start": 0}, {"window_end": -1}, {"window_end": None},
])
def test_bad_envelope_does_not_advance(tmp_path, change):
    with closing(Ledger(tmp_path / "ledger.db", RUNS)) as ledger:
        with pytest.raises(ValueError):
            ledger.record("a", "out", 0, message(**change))
        assert ledger.receipts() == []
        assert ledger.position("a", "out") == 0


def test_rejects_reordering_unknown_offset_and_bad_records(tmp_path):
    with closing(Ledger(tmp_path / "ledger.db", RUNS)) as ledger:
        first = ledger.record("a", "out", 2, message())
        for args in (("a", "out", 3, message(index=2)), ("a", "candidate", 0, message(index=1)),
                     ("a", "out", 1, message()), ("a", "out", 2, message(index=1)),
                     ("x", "out", 1, message()), ("a", "late", 1, message()),
                     ("a", "out", 4, b"not-json"), ("a", "out", -1, message())):
            with pytest.raises(ValueError):
                ledger.record(*args)
        assert ledger.receipts() == [first]
        assert ledger.position("a", "out") == 3
        assert ledger.position("a", "candidate") == 0


def test_failed_transaction_leaves_no_partial_receipt_or_cursor_after_restart(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(Ledger(path, RUNS)) as ledger:
        prior = ledger.record("a", "candidate", 0, message())

        def interrupt():
            with closing(sqlite3.connect(path)) as reader:
                assert reader.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1
            raise RuntimeError("interrupted before commit")

        with pytest.raises(RuntimeError, match="interrupted"):
            ledger.record("a", "out", 3, message(), before_commit=interrupt)
        with pytest.raises(RuntimeError, match="interrupted"):
            ledger.record("a", "candidate", 9, message(), before_commit=interrupt)
    with closing(Ledger(path, RUNS)) as restored:
        assert restored.receipts() == [prior]
        assert restored.position("a", "candidate") == 1
        assert restored.position("a", "out") == 0
        restored.record("a", "out", 3, message())
        assert restored.position("a", "out") == 4


def test_recovery_rejects_plan_changes_and_detects_byte_corruption(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(Ledger(path, RUNS)) as ledger:
        ledger.record("a", "out", 0, message())
    for plan in ({"a": RUNS["a"]}, RUNS | {"a": RUNS["a"][1:]}, {"a": RUNS["a"][::-1]}):
        with pytest.raises(ValueError):
            Ledger(path, plan)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT value FROM receipts").fetchone()[0] == message()
        db.execute("UPDATE receipts SET value=?", (message(changed=True),))
        db.commit()
    with pytest.raises(ValueError, match="corrupt"):
        Ledger(path, RUNS)


def test_exit_before_sqlite_commit_replays_the_first_unconfirmed_day(tmp_path):
    path = tmp_path / "ledger.db"
    with closing(Ledger(path, RUNS)) as ledger:
        first = ledger.record("a", "out", 0, message())
    script = """
from pathlib import Path
import json, os, sys
from server.benchmarks.confirmation_store import Ledger
db = Ledger(Path(sys.argv[1]), json.loads(sys.argv[2]))
db.record('a', 'out', 3, sys.argv[3].encode(), before_commit=lambda: os._exit(77))
"""
    env = {key: value for key, value in os.environ.items()
           if not key.startswith("COV_CORE_") and key != "COVERAGE_PROCESS_START"}
    result = subprocess.run([sys.executable, "-B", "-c", script, str(path), json.dumps(RUNS), message(index=1).decode()],
                            cwd=Path(__file__).resolve().parents[2], env=env, timeout=15, check=False)
    assert result.returncode == 77
    with closing(Ledger(path, RUNS)) as ledger:
        assert ledger.receipts() == [first]
        assert ledger.position("a", "out") == 1
        ledger.record("a", "out", 3, message(index=1))
        assert ledger.position("a", "out") == 4
        assert len(ledger.receipts()) == 2
