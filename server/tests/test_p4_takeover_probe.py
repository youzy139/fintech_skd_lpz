"""The recovery probe must not take over an ambiguous or sealed prefix."""
from contextlib import closing
import sqlite3
from time import time_ns

import pytest

from benchmarks.p4_takeover_probe import pending


@pytest.mark.parametrize("epoch,final,count", [(1, 0, 15), (2, 0, 15), (1, 15, 15), (1, 0, 16), (1, 0, 14)])
def test_takeover_checks_original_epoch_before_opening_writer(tmp_path, epoch, final, count):
    journal = tmp_path / "pending.sqlite"
    with closing(sqlite3.connect(journal, isolation_level=None)) as db:
        db.execute("CREATE TABLE service_state(id,epoch,expires,final_seq)")
        db.execute("INSERT INTO service_state VALUES(1,?,?,?)", (epoch, time_ns() // 1_000_000 + 60000, final))
        db.execute("CREATE TABLE decision_outbox(seq INTEGER PRIMARY KEY)")
        db.executemany("INSERT INTO decision_outbox VALUES(?)", [(i,) for i in range(1, count + 1)])
        if (epoch, final, count) == (1, 0, 15):
            assert pending(journal, 15) > 0
            db.execute("UPDATE service_state SET expires=0")
            assert pending(journal, 15) < 0
        else:
            with pytest.raises(ValueError, match="unexpected durable prefix"):
                pending(journal, 15)
        assert db.execute("SELECT count(*) FROM decision_outbox").fetchone() == (count,)
