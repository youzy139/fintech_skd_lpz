from contextlib import closing
import os
from pathlib import Path
import sqlite3

import pytest

from server.benchmarks.authority_store import Authority, DecisionReader
from server.benchmarks.shard_store import ShardGroup, initialize_shards


A, B = "a" * 32, "b" * 32
PLANS = {A: ["2020-04-12", "2020-04-13"], B: ["2018-04-12", "2018-04-13"]}
CONTRACT = "original-contract"


def shard(root, run):
    return root / f"authority-{run}.sqlite"


def commit(db, run, epoch, index=0, **options):
    return db.commit(run, "owner", epoch, PLANS[run][index], index, b"window",
                     {"business_digest": str(index)}, {"day": index}, **options)


def test_independent_write_locks_rollback_and_read_only_cursor(tmp_path):
    initialize_shards(tmp_path, PLANS, CONTRACT)
    with (closing(ShardGroup(tmp_path, PLANS, CONTRACT)) as group,
          closing(ShardGroup(tmp_path, PLANS, CONTRACT, readonly=True)) as reader):
        assert isinstance(group[A], Authority) and isinstance(reader[A], DecisionReader)
        a, b = (group[run].acquire(run, "owner") for run in PLANS)
        group[B]._db.execute("PRAGMA busy_timeout=0")

        def interrupt():
            assert reader.read(A) == []
            first = commit(group[B], B, b)
            assert reader.read(B) == [first]
            raise RuntimeError("rollback only A")

        with pytest.raises(RuntimeError, match="only A"):
            commit(group[A], A, a, before_commit=interrupt)
        assert group.position(A) == 0 and group.position(B) == 1
        assert group.history(A) == [] and reader.read(A) == []
        first = commit(group[A], A, a)
        assert first["contract"] == CONTRACT
        assert reader.read(A) == [first]
        with pytest.raises(sqlite3.OperationalError):
            reader[A]._db.execute("CREATE TABLE unexpected(id INTEGER)")
        with pytest.raises(ValueError, match="unknown run"):
            reader[A].read(B)
        with pytest.raises(ValueError, match="unknown run"):
            group[A].position(B)
        with pytest.raises(ValueError, match="unknown run"):
            group.history("f" * 32)
        with pytest.raises(ValueError, match="read-only"):
            group.read(A)
    with (closing(ShardGroup(tmp_path, dict(reversed(PLANS.items())), CONTRACT)) as reopened,
          closing(ShardGroup(tmp_path, PLANS, CONTRACT, readonly=True)) as reader):
        assert reopened.history(A) == [first | {"raw": b"window"}]
        assert commit(reopened[A], A, a) == first
        second = commit(reopened[A], A, a, 1)
        assert reader.read(A, limit=1) == [first]
        assert reader.read(A, after=1) == [second]
        assert reader.read(B, after=1) == []


@pytest.mark.parametrize("run", ["x" * 32, "A" * 32, "a" * 31, "a" * 33, "../escape", A + "\n"])
def test_invalid_names_never_create_files(tmp_path, run):
    with pytest.raises(ValueError):
        initialize_shards(tmp_path, {A: PLANS[A], run: PLANS[B]}, CONTRACT)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("name", ["authority.sqlite", f"authority-{B}.sqlite", "authority-other.sqlite",
                                  "authority.sqlite-journal", "shards.json"])
def test_fresh_initialization_rejects_old_or_partial_layout(tmp_path, name):
    existing = tmp_path / name
    existing.write_bytes(b"preserve")
    with pytest.raises(ValueError):
        initialize_shards(tmp_path, PLANS, CONTRACT)
    assert list(tmp_path.iterdir()) == [existing] and existing.read_bytes() == b"preserve"


@pytest.mark.parametrize("readonly", [False, True])
@pytest.mark.parametrize("change", ["missing", "empty", "swap", "foreign", "manifest", "mixed", "days", "contract"])
def test_reconnect_fails_closed_without_reinitializing_shards(tmp_path, change, readonly):
    initialize_shards(tmp_path, PLANS, CONTRACT)
    plans, contract = PLANS, CONTRACT
    path = shard(tmp_path, B)
    if change == "missing":
        path.rename(tmp_path / "saved")
    elif change == "empty":
        path.write_bytes(b"")
    elif change == "swap":
        path.write_bytes(shard(tmp_path, A).read_bytes())
    elif change == "foreign":
        other = tmp_path / "other"
        other.mkdir()
        initialize_shards(other, PLANS, CONTRACT)
        path.write_bytes(shard(other, B).read_bytes())
    elif change == "manifest":
        (tmp_path / "shards.json").rename(tmp_path / "saved")
    elif change == "mixed":
        (tmp_path / "authority.sqlite").touch()
    elif change == "days":
        plans = {**PLANS, B: PLANS[B][:1]}
    else:
        contract = "other"
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()}
    with pytest.raises(ValueError):
        ShardGroup(tmp_path, plans, contract, readonly=readonly)
    with pytest.raises(ValueError):
        initialize_shards(tmp_path, plans, contract)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()} == before


def test_links_rejected_before_open(tmp_path, monkeypatch):
    # Windows developer mode is not required to exercise the rejection path.
    path = shard(tmp_path, A)
    initialize_shards(tmp_path, PLANS, CONTRACT)
    original = Path.is_symlink
    monkeypatch.setattr(Path, "is_symlink", lambda p: p == path or original(p))
    with pytest.raises(ValueError, match="symlink"):
        ShardGroup(tmp_path, PLANS, CONTRACT)
    with pytest.raises(ValueError):
        initialize_shards(tmp_path, PLANS, CONTRACT)


def test_hard_link_to_another_archive_is_not_a_private_shard(tmp_path):
    initialize_shards(tmp_path, PLANS, CONTRACT)
    os.link(shard(tmp_path, A), tmp_path / "alias")
    with pytest.raises(ValueError, match="linked"):
        ShardGroup(tmp_path, PLANS, CONTRACT)
