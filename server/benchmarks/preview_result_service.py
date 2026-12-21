"""Lease-fenced result service for one day per run, isolated from production replay."""
from __future__ import annotations

import asyncio
from contextlib import aclosing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
import json
import sqlite3
from threading import Lock
from time import time_ns
from typing import AsyncIterator, Iterable, Literal

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

from app.core.observability import RequestMetrics, build_request_middleware, install_error_handlers
from .journal_lane import JournalLane
from .p4_audit_metrics import checking, database_timing, pending
from .preview_journal import Journal, _encode, _hex


def _digest_bytes(rows: Iterable[bytes]) -> tuple[int, str]:
    digest = sha256()
    count = 0
    for raw in rows:
        if count:
            digest.update(b"\n")
        digest.update(raw)
        count += 1
    return count, digest.hexdigest()


def final_digest(rows: Iterable[dict]) -> str:
    """Digest the canonical, ordered facts independently of transport envelopes."""
    return _digest_bytes(
        json.dumps(row, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() for row in rows
    )[1]


@dataclass(frozen=True)
class Lease:
    owner: str
    epoch: int
    expires_at_ms: int


@dataclass(frozen=True)
class ResultPage:
    items: list[dict]
    next_cursor: int
    done: bool


class LeaseBusy(ValueError):
    """Another owner still holds an unexpired service lease."""


class LeaseLost(ValueError):
    """The caller no longer owns the current lease."""


class InvalidCursor(ValueError):
    """Invalid kind, limit or cursor for the selected stream."""


class PreviewResultService:
    """Persist the lease, preview facts, cursor and final seal in the same SQLite WAL.

    The caller owns the Journal lifetime. Opening a managed Journal verifies its
    prefix but cannot steal its lease. Each run is restricted to one trading day.
    """

    def __init__(self, journal: Journal, run: str, contract: str, *, lease_ttl_ms: int = 5000,
                 lane: JournalLane | None = None):
        if not isinstance(journal, Journal) or not _hex(run, 32) or not _hex(contract):
            raise ValueError("invalid result service binding")
        if type(lease_ttl_ms) is not int or lease_ttl_ms <= 0:
            raise ValueError("invalid lease ttl")
        if journal._run != run or journal._binding != sha256(f"preview-v1:{run}:{contract}".encode()).digest():
            raise ValueError("journal and result service binding differ")
        self.journal = journal
        self.run = run
        self.contract = contract
        self.lease_ttl_ms = lease_ttl_ms
        self._closed = False
        self.lane = lane
        self._notifications = Lock()
        self._waiters: set[asyncio.Future] = set()
        with journal._transaction(write=True) as db:
            managed = journal._managed()
            if not managed:
                db.execute("""CREATE TABLE service_state(
                    id INTEGER PRIMARY KEY CHECK(id=1), owner TEXT, epoch INTEGER NOT NULL,
                    expires INTEGER NOT NULL, final_seq INTEGER NOT NULL, final_digest TEXT,
                    CHECK(epoch >= 0 AND ((owner IS NULL AND expires=0) OR
                        (owner IS NOT NULL AND length(owner)>0 AND epoch>0 AND expires>0))),
                    CHECK((final_seq=0 AND final_digest IS NULL) OR
                        (final_seq>0 AND final_digest IS NOT NULL AND length(final_digest)=64)))""")
                db.execute("INSERT INTO service_state VALUES(1,NULL,0,0,0,NULL)")
                db.execute("CREATE TABLE service_checks(seq INTEGER PRIMARY KEY, digest BLOB NOT NULL)")
                db.execute("PRAGMA user_version=1")
            _, _, _, count, digest = self._state(db)
            # On attachment the schema and all newly built checks roll back
            # together if the prefix, day or final progress proves invalid.
            actual = _digest_bytes(self._audit(db, takeover=managed, indexed=managed))
            if count and actual != (count, digest):
                raise ValueError("final result state does not match Journal")

    def _audit(self, db, *, takeover=False, indexed=True):
        day = None
        for row, raw, chain in self.journal._scan(db, takeover=takeover, indexed=indexed):
            self._validate_day((row,), day)
            day = row["day"]
            if not indexed:
                db.execute("INSERT INTO service_checks VALUES(?,?)", (row["seq"], chain))
            # _scan already checked that raw is exactly the canonical encoding.
            yield raw

    @staticmethod
    def _validate_day(rows, day=None):
        for row in rows:
            if not isinstance(row, dict) or "kind" in row or (day is not None and row.get("day") != day):
                raise ValueError("invalid PREVIEW row or mixed trading days")
            day = row.get("day")

    @staticmethod
    def _state(db):
        state = db.execute("SELECT owner,epoch,expires,final_seq,final_digest FROM service_state WHERE id=1").fetchone()
        if state is None:
            raise ValueError("missing result service state")
        return state

    @staticmethod
    def _now(now_ms):
        if now_ms is None:
            return time_ns() // 1_000_000
        if type(now_ms) is not int or now_ms < 0:
            raise ValueError("invalid lease clock")
        return now_ms

    def _ensure_open(self):
        if self._closed:
            raise RuntimeError("result service closed")

    def acquire(self, owner: str, *, now_ms: int | None = None) -> Lease:
        if not isinstance(owner, str) or not owner.strip() or len(owner) > 256:
            raise ValueError("invalid lease owner")
        with self.journal._transaction(write=True) as db:
            self._ensure_open()
            self.journal._progress(takeover=True)
            _, epoch, expires, _, _ = self._state(db)
            now = self._now(now_ms)
            if expires > now:
                raise LeaseBusy("result lease busy")
            lease = Lease(owner, epoch + 1, now + self.lease_ttl_ms)
            db.execute("UPDATE progress SET owner=? WHERE id=1", (self.journal._owner,))
            db.execute("UPDATE service_state SET owner=?, epoch=?, expires=? WHERE id=1",
                       (owner, lease.epoch, lease.expires_at_ms))
        return lease

    @contextmanager
    def _writer(self, owner, epoch, now_ms):
        with self.journal._transaction(write=True) as db:
            self._ensure_open()
            current, term, expires, count, digest = self._state(db)
            handle = db.execute("SELECT owner FROM progress WHERE id=1").fetchone()
            now = self._now(now_ms)
            if (type(epoch) is not int or term != epoch or current != owner or expires <= now
                    or handle != (self.journal._owner,)):
                raise LeaseLost("result lease lost")
            yield db, now, count, digest
            # A long verification must not publish after the lease expires.
            if expires <= self._now(now_ms):
                raise LeaseLost("result lease expired during write")

    def renew(self, owner: str, epoch: int, *, now_ms: int | None = None) -> Lease:
        with self._writer(owner, epoch, now_ms) as (db, now, _, _):
            expires = now + self.lease_ttl_ms
            db.execute("UPDATE service_state SET expires=? WHERE id=1", (expires,))
        return Lease(owner, epoch, expires)

    def release(self, owner: str, epoch: int, *, now_ms: int | None = None) -> None:
        with self._writer(owner, epoch, now_ms) as (db, *_):
            db.execute("UPDATE service_state SET owner=NULL, expires=0 WHERE id=1")

    def append_preview(self, owner: str, epoch: int, rows: list[dict], *, now_ms: int | None = None) -> int:
        if not isinstance(rows, list):
            raise ValueError("preview rows must be a list")
        with self._writer(owner, epoch, now_ms) as (db, _, count, _):
            if count:
                raise RuntimeError("results finalized")
            if rows:
                day = db.execute("SELECT day FROM previews WHERE seq=1").fetchone()
                self._validate_day(rows, day[0] if day else None)
            added = self.journal._append(rows, indexed=True)
        if added:
            self._notify()
        return added

    def finalize(self, owner: str, epoch: int, digest: str, *, count: int, now_ms: int | None = None) -> str:
        """Trusted driver supplies the audited prefix after all external barriers.

        Only the last snapshot is a daily result. There is no HTTP/WS write path.
        """
        if type(count) is not int or count < 1 or not _hex(digest):
            raise ValueError("invalid final proof")
        with self._writer(owner, epoch, now_ms) as (db, _, sealed, proof):
            if sealed and (sealed != count or proof != digest):
                raise ValueError("conflicting final result")
            if _digest_bytes(self._audit(db)) != (count, digest):
                raise ValueError("final proof does not match Journal")
            if not sealed:
                db.execute("UPDATE service_state SET final_seq=?,final_digest=? WHERE id=1", (count, digest))
        self._notify()
        return digest

    def _rows(self, db, after, size):
        """Verify just the requested segment of the hash chain, including its anchor."""
        timing = checking()
        chain = self.journal._binding
        if after:
            previous = db.execute("SELECT digest FROM service_checks WHERE seq=?", (after,)).fetchone()
            if previous is None:
                raise ValueError("missing journal anchor")
            chain = previous[0]
        rows = []
        for seq, day, code, revision, raw, checksum in db.execute(
                """SELECT p.seq,p.day,p.code,p.revision,p.payload,c.digest
                   FROM previews p JOIN service_checks c ON c.seq=p.seq
                   WHERE p.seq>? ORDER BY p.seq LIMIT ?""", (after, size)):
            if timing:
                before = timing.now()
            chain = sha256(chain + raw).digest()
            row = json.loads(raw)
            if (chain != checksum or seq != after + len(rows) + 1 or _encode(row, self.run) != raw
                    or (seq, day, code, revision) != (row["seq"], row["day"], row["code"], row["revision"])):
                raise ValueError("damaged result page")
            rows.append(row)
            if timing:
                timing.elapsed("page_check", before)
        if len(rows) != size:
            raise ValueError("missing result page")
        return rows

    def _page(self, after, limit, kind):
        if (kind not in ("PREVIEW", "FINAL") or type(after) is not int or after < 0
                or type(limit) is not int or not 1 <= limit <= 100):
            raise InvalidCursor("invalid result cursor, kind or limit")
        with self.journal._transaction() as db:
            self._ensure_open()
            total, _, tail = self.journal._progress(takeover=True)
            _, _, _, sealed, digest = self._state(db)
            if sealed and (total != sealed or not _hex(digest)):
                raise ValueError("damaged final result")
            if total and db.execute("SELECT digest FROM service_checks WHERE seq=?", (total,)).fetchone() != (tail,):
                raise ValueError("damaged journal tail")
            final = kind == "FINAL"
            end = int(bool(sealed)) if final else total
            if after > end:
                raise InvalidCursor("result cursor beyond end")
            size = min(end - after, limit)
            rows = self._rows(db, total - 1 if final else after, size) if size else []
        items = [dict(kind=kind, run_id=self.run, contract=self.contract, source_seq=row["seq"],
                      seq=1 if final else row["seq"], payload=row, **({"final_digest": digest} if final else {}))
                 for row in rows]
        cursor = after + size
        return ResultPage(items, cursor, cursor == end), bool(sealed)

    def read(self, *, after: int = 0, limit: int = 64, kind: str = "PREVIEW") -> ResultPage:
        if kind == "PREVIEW" and type(after) is int and (timing := pending(self.run, after)):
            with database_timing(timing):
                return self._page(after, limit, kind)[0]
        return self._page(after, limit, kind)[0]

    def read_preview(self, *, after: int = 0, limit: int = 64) -> ResultPage:
        return self.read(after=after, limit=limit)

    def read_final(self, *, after: int = 0, limit: int = 64) -> ResultPage:
        return self.read(after=after, limit=limit, kind="FINAL")

    def _notify(self):
        def wake(future):
            if not future.done():
                future.set_result(None)

        with self._notifications:
            for waiter in self._waiters:
                loop = waiter.get_loop()
                if not loop.is_closed():
                    loop.call_soon_threadsafe(wake, waiter)
            self._waiters.clear()

    async def subscribe(self, *, after: int = 0, kind: str = "PREVIEW", limit: int = 64) -> AsyncIterator[dict]:
        """Cursor catch-up and live delivery use the same bounded query."""
        while True:
            waiter = asyncio.get_running_loop().create_future()
            try:
                # Subscribe before reading to avoid losing a commit between query and wait.
                with self._notifications:
                    if self._closed:
                        return
                    self._waiters.add(waiter)
                # Never hold either the notification lock or the SQLite lock across await.
                if self.lane is None:
                    page, sealed = self._page(after, limit, kind)
                else:
                    page, sealed = await self.lane.read(self._page, after, limit, kind)
                for item in page.items:
                    after = item["seq"]
                    yield item
                if not page.done:
                    continue
                if sealed:
                    return
                try:
                    await asyncio.wait_for(waiter, 0.5)  # Also observe a replacement writer in another process.
                except TimeoutError:
                    pass
            finally:
                with self._notifications:
                    self._waiters.discard(waiter)

    def close(self) -> None:
        with self.journal._lock, self._notifications:
            self._closed = True
        self._notify()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()


def create_app(services: dict[str, PreviewResultService]) -> FastAPI:
    """Read-only benchmark adapter. Bind exclusively on the private benchmark network."""
    app = FastAPI(openapi_url=None)
    install_error_handlers(app)
    app.middleware("http")(build_request_middleware(RequestMetrics(), {}, "preview-results"))

    @app.get("/results/{run}")
    async def results(run: str, kind: Literal["PREVIEW", "COMMITTED", "FINAL"] = "PREVIEW",
                      after: int = Query(0, ge=0), limit: int = Query(64, ge=1, le=100), compact: bool = False):
        service = services.get(run)
        if not service or service.run != run:
            raise HTTPException(404, "未找到该实时运行")
        try:
            if service.lane is not None:
                result = await service.lane.read(service.read, after=after, limit=limit, kind=kind)
            else:
                result = service.read(after=after, limit=limit, kind=kind)
            if compact:
                # Durable payloads are already JSON values. Avoid a second recursive
                # dataclass conversion without changing pagination or the projection.
                return JSONResponse(dict(items=result.items, next_cursor=result.next_cursor, done=result.done))
            return result
        except InvalidCursor:
            raise HTTPException(422, "结果游标超出当前范围") from None
        except (ValueError, RuntimeError, sqlite3.Error, asyncio.QueueFull):
            raise HTTPException(503, "实时结果暂不可用") from None

    @app.websocket("/ws/{run}")
    async def updates(socket: WebSocket, run: str, kind: str = "PREVIEW", after: int = 0):
        service = services.get(run)
        await socket.accept()
        if not service or service.run != run:
            await socket.close(1008)
            return

        async def deliver():
            timer = getattr(service, "delivery_clock", None) if kind == "COMMITTED" else None
            async with aclosing(service.subscribe(after=after, kind=kind)) as stream:
                async for item in stream:
                    async with asyncio.timeout(5):
                        if timer is not None:
                            timer.sending(item["seq"])
                        await socket.send_json(item)

        sender = asyncio.create_task(deliver())
        receiver = asyncio.create_task(socket.receive())
        try:
            done, _ = await asyncio.wait((sender, receiver), return_when=asyncio.FIRST_COMPLETED)
            if receiver in done:
                if receiver.result()["type"] != "websocket.disconnect":
                    await socket.close(1008)
                return
            sender.result()
            await socket.close()
        except InvalidCursor:
            await socket.close(1008)
        except (TimeoutError, asyncio.QueueFull):
            await socket.close(1013)
        except WebSocketDisconnect:
            pass
        except (ValueError, RuntimeError, sqlite3.Error):
            await socket.close(1011)
        finally:
            sender.cancel()
            receiver.cancel()
            await asyncio.gather(sender, receiver, return_exceptions=True)

    return app
