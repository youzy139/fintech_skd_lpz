"""One fenced SQLite journal per run of the isolated resident benchmark."""
from __future__ import annotations

from contextlib import ExitStack, closing
from concurrent.futures import ThreadPoolExecutor
import asyncio
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
from uuid import uuid4

from .authority_store import Authority, DecisionReader, canonical
from .confirmation_store import _validate_plan


def _layout(root, plans, contract, *, fresh):
    days = _validate_plan(plans)
    if not all(re.fullmatch("[a-f0-9]{32}", run) for run in days):
        raise ValueError("invalid shard run ID")
    if not isinstance(contract, str) or not contract:
        raise ValueError("missing contract")
    root = Path(root).absolute()
    if not root.is_dir() or root != root.resolve(strict=True):
        raise ValueError("expected a local shard directory")
    manifest = root / "shards.json"
    paths = {run: root / f"authority-{run}.sqlite" for run in days}
    expected = set(paths.values()) | {manifest}
    # Recovery may find a hot rollback journal. Let SQLite recover that journal,
    # but never accept leftovers from an unrelated or unsharded run.
    journals = {p.with_name(p.name + "-journal") for p in paths.values()}
    for entry in root.iterdir():
        if entry.is_symlink():
            raise ValueError("symlink in shard directory")
        name = entry.name.casefold()
        if name == "shards.json" or (name.startswith("authority") and ".sqlite" in name):
            if fresh or entry not in expected | journals:
                raise ValueError("existing or mixed shard layout")
    if not fresh and any(not p.is_file() or p.stat().st_nlink != 1 for p in expected):
        raise ValueError("missing or linked shard")
    return manifest, paths, sha256(canonical([contract, days])).hexdigest()


def initialize_shards(root: Path, plans: dict[str, list[str]], contract: str) -> None:
    """Publish the manifest last. Never reuse a partial or previously opened set."""
    manifest, paths, binding = _layout(root, plans, contract, fresh=True)
    identity = canonical(dict(batch=uuid4().hex, binding=binding))
    for run, path in paths.items():
        with path.open("xb"):
            pass
        with closing(Authority(path, {run: plans[run]}, contract)) as store, store._db as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE shard_identity(id INTEGER PRIMARY KEY CHECK(id=1), identity BLOB NOT NULL)")
            db.execute("INSERT INTO shard_identity VALUES(1, ?)", (identity,))
    with manifest.open("xb") as stream:
        stream.write(identity)


class _ExistingAuthority(Authority):
    """Use SQLite mode=rw to forbid create-on-open, including during recovery."""

    def __init__(self, path, plans, contract):
        self._plans, self._contract = _validate_plan(plans), contract
        self._db = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        try:
            with self._db as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA foreign_keys=ON")
                db.execute("BEGIN IMMEDIATE")
                stored = db.execute("SELECT binding FROM authority WHERE id=1").fetchone()
                if not stored or stored[0] != canonical([contract, self._plans]):
                    raise ValueError("run plan or contract changed")
                self._verify()
        except BaseException:
            self.close()
            raise


class ShardGroup:
    def __init__(self, root: Path, plans: dict[str, list[str]], contract: str, *, readonly=False, only=None):
        manifest, paths, binding = _layout(root, plans, contract, fresh=False)
        if only is not None:
            paths = {only: paths[only]}
        identity = manifest.read_bytes()
        data = json.loads(identity)
        if (not isinstance(data, dict) or not isinstance(data.get("batch"), str)
                or not re.fullmatch("[a-f0-9]{32}", data["batch"])
                or identity != canonical(dict(batch=data["batch"], binding=binding))):
            raise ValueError("shard plan or contract changed")
        self._stores = {}
        self._readonly = readonly
        factory = DecisionReader if readonly else _ExistingAuthority
        with ExitStack() as stack:
            for run, path in paths.items():
                try:
                    store = factory(path, {run: plans[run]}, contract)
                    stack.callback(store.close)
                    row = store._db.execute("SELECT identity FROM shard_identity WHERE id=1").fetchone()
                    if not row or row[0] != identity:
                        raise ValueError("shard belongs to a different batch")
                except sqlite3.DatabaseError as error:
                    raise ValueError("invalid or unavailable shard") from error
                self._stores[run] = store
            self._stack = stack.pop_all()

    def __getitem__(self, run):
        if run not in self._stores:
            raise ValueError("unknown run")
        return self._stores[run]

    def position(self, run):
        return self[run].position(run)

    def history(self, run):
        return self[run].history(run)

    def read(self, run, after=0, limit=64):
        if not self._readonly:
            raise ValueError("subscription requires a read-only group")
        return self[run].read(run, after=after, limit=limit)

    def close(self):
        self._stack.close()


class JournalOwner:
    """One connection on one thread. The writer, heartbeat and sender await each call."""
    def __init__(self, root, plans, contract, run):
        self.args = root, plans, contract
        self.run = run
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="journal")
        self.group = None

    def _open(self):
        self.group = ShardGroup(*self.args, only=self.run)

    def _close(self):
        if self.group:
            self.group.close()

    async def __aenter__(self):
        try:
            await asyncio.wrap_future(self.executor.submit(self._open))
        except BaseException:
            await self.__aexit__()
            raise
        return self

    async def __aexit__(self, *exc):
        try:
            await asyncio.shield(asyncio.wrap_future(self.executor.submit(self._close)))
        finally:
            self.executor.shutdown(wait=True)

    async def call(self, method, *args, **kwargs):
        if not args or args[0] != self.run:
            raise ValueError("journal owner mismatch")
        def invoke():
            db = self.group[self.run]
            result = getattr(db, method)(*args, **kwargs)
            return result, getattr(db, "lock_ms", None)
        return await asyncio.wrap_future(self.executor.submit(invoke))
