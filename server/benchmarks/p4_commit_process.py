"""Single-flight local IPC to the sole business writer. Never accepts remote pickle."""
from __future__ import annotations

from contextlib import ExitStack, closing, contextmanager, nullcontext
import multiprocessing as mp
import os
from time import perf_counter as clock, process_time
from uuid import uuid4

from .preview_result_service import InvalidCursor, ResultPage
from .model_ipc import BatchChannel, make_slot
from .p4_decision import Cursor, DecisionLedger, DecisionReader
from .p4_direct_delivery import DirectDelivery, Provisional, checked_tail
from .p4_samples import _percentiles, _scratch
from .preview_journal import Journal
from .preview_model_process import _memory, _pack_bootstrap, _unpack_bootstrap


_TIMINGS = ("sqlite_begin_ms", "journal_outbox_full_ms", "outbox_ms", "full_commit_ms")


def _write_profile(db, groups):
    if not groups or db.execute("SELECT count(*) FROM timings").fetchone() != (groups,):
        raise ValueError("incomplete FULL transaction profile")
    return {name: dict(_percentiles(db, i, groups), n=groups,
                       mean=db.execute(f"SELECT avg(v{i}) FROM timings").fetchone()[0])
            for i, name in enumerate(_TIMINGS)}


def _serve(pipe, slot, path, contract, bootstrap, create, duplicate_at, direct_delivery, seal_pipeline=False,
           writer_group=None, credit=None):
    seed, plan = _unpack_bootstrap(bootstrap)
    run = seed["run_id"]
    fence = None
    if credit is not None:
        from .p4_receipt_pipeline import Fence
        fence = Fence(credit)
    with (pipe, credit if credit is not None else nullcontext(),
          closing(Journal(path, run, contract, create=create)) as journal,
          closing(_scratch()) if seal_pipeline else nullcontext() as profile,
          DecisionLedger(journal, contract, seed, plan, create=create, duplicate_at=duplicate_at,
                         seal_pipeline=seal_pipeline, writer_group=writer_group, receipt_fence=fence) as service):
        if profile is not None:
            profile.execute("CREATE TABLE timings(v0 REAL,v1 REAL,v2 REAL,v3 REAL)")
        lease = service.acquire(uuid4().hex)
        channel = BatchChannel(pipe, slot)
        channel.send(("ready", os.getpid(), run, contract, lease, service.cursor.seq))
        groups = 0
        while True:
            command, args = channel.recv()
            if fence is not None and command in ("finalize", "close"):
                fence.wait()
            if command == "close":
                service.release(lease.owner, lease.epoch)
                extra = (dict(write_profile=_write_profile(profile, groups), seal_mode=service.seal_mode)
                         if profile is not None else {})
                if service.snapshot_root is not None:
                    extra["snapshot_root"] = service.snapshot_root
                channel.send(("closed", dict(cpu_s=process_time(), peak_rss_kib=_memory(), groups=groups,
                                             rows=service.cursor.seq, positions=service.cursor.positions, **extra)))
                return
            if command == "decide":
                begin = clock()
                added = service.decide(lease, *args)
                result = added, begin, clock()
                if fence is not None:
                    result = service.last_commit
                    result[1]["started"] = begin
                elif direct_delivery:
                    # Read actual persisted receipts, only after FULL commit.
                    # The extra query and IPC stay in the post-durability interval.
                    end = service.cursor.seq
                    proofs = journal._db.execute(
                        "SELECT * FROM decision_outbox WHERE seq>? AND seq<=? ORDER BY seq",
                        (end - added, end)).fetchall()
                    result = (*result, proofs)
                if writer_group:
                    service.last_group.update(started=begin, durable=result[2], receipts_read=clock())
                    result = result, service.last_group
                groups += 1
            elif command == "prepare":
                from .p4_source_ready import prepare_writer
                result = prepare_writer(service, lease)
            elif command == "renew":
                result = service.renew(lease.owner, lease.epoch)
            elif command == "open_snapshot":
                result = service.open_snapshot(lease.owner, lease.epoch, *args)
            elif command == "finalize_snapshot":
                result = service.finalize_snapshot(lease.owner, lease.epoch, *args)
            elif command == "finalize":
                digest, count = args
                if count != len(plan):
                    raise ValueError("cannot finalize a partial decision stream")
                result = service.finalize(lease.owner, lease.epoch, digest, count=count)
            else:
                raise ValueError("unknown decision operation")
            channel.send((command, result))
            if command == "decide" and profile is not None:
                # A separate, file-backed scratch database. Keep this out of
                # the FULL transaction and send the acknowledgement first.
                profile.execute("INSERT INTO timings VALUES (?,?,?,?)", service.last_profile)


class DeliveryLane:
    """Reader finishes before authority teardown. The RPC channel remains single-flight."""

    def __init__(self, writer, reader):
        if reader is writer:
            raise ValueError("separate delivery requires two lanes")
        self.call = writer.call
        self.read = reader.read


class _Reader(DecisionReader):
    receipts = None
    _direct = None
    _early = None
    writer_group = None
    _snapshot = _verified_snapshot = None

    def provisional(self, facts):
        if self._early is None:
            raise RuntimeError("provisional delivery disabled")
        self._early.put(facts)

    def close(self):
        if self._early is not None:
            self._early.close()
        super().close()

    def subscribe(self, *, after=0, kind="PREVIEW", limit=64):
        if kind == "PROVISIONAL" and self._early is not None:
            return self._early.subscribe(after, limit)
        if self._direct is not None and kind in ("PREVIEW", "COMMITTED"):
            return self._direct.subscribe(self, after, kind, limit)
        return super().subscribe(after=after, kind=kind, limit=limit)

    def _page(self, after, limit, kind):
        if not isinstance(self.lane, DeliveryLane):
            return super()._page(after, limit, kind)
        # SQLite may already contain a later commit while its IPC receipt is
        # in flight. Never expose a revision beyond the acknowledged prefix.
        with self._notifications:
            bound, sealed = self._published
        if (kind not in ("PREVIEW", "COMMITTED", "FINAL") or type(after) is not int
                or type(limit) is not int or not 1 <= limit <= 100):
            raise InvalidCursor("invalid result cursor")
        end = int(sealed) if kind == "FINAL" else bound
        if not 0 <= after <= end:
            raise InvalidCursor("cursor beyond acknowledged result")
        if after == end:
            self._ensure_open()
            return ResultPage([], after, True), sealed
        size = min(limit, end - after)
        page, closed = super()._page(after, size, kind)
        if page.next_cursor != after + size or sealed and not closed:
            raise ValueError("acknowledged prefix unavailable")
        return ResultPage(page.items, page.next_cursor, page.next_cursor == end), sealed


    def _call(self, command, *args):
        self._channel.send((command, args))
        if not self._pipe.poll(30):
            raise TimeoutError("decision writer timeout")
        response, result = self._channel.recv()
        if response != command:
            raise ValueError("wrong decision reply")
        return result

    def renew(self, owner, epoch):
        self._check_lease(owner, epoch)
        if self.receipts is not None:
            self.receipts.require_healthy()
        return self._call("renew")

    def _check_lease(self, owner, epoch):
        if (owner, epoch) != (self.lease.owner, self.lease.epoch) or type(epoch) is not int:
            raise ValueError("wrong decision lease")

    def append_verified(self, owner, epoch, facts, windows):
        self._check_lease(owner, epoch)
        if self.receipts is not None:
            return self.receipts.append(facts, windows)
        result = self._call("decide", facts, windows)
        if self.writer_group:
            result, profile = result
            profile["reply"] = clock()
            if (profile["mode"] != self.writer_group or profile["first"] != facts[0]["seq"]
                    or profile["epoch"] != epoch or profile["rows"] != len(facts)
                    or result[:3] != (len(facts), profile["started"], profile["durable"])):
                raise ValueError("writer trace does not match the committed group")
        if self._direct is not None:
            added, begin, durable, proofs = result
            rows = checked_tail(self.run, self.contract, epoch, facts, proofs)
            result = added, begin, durable
        if isinstance(self.lane, DeliveryLane):
            with self._notifications:
                previous, sealed = self._published
                if (sealed or type(result[0]) is not int or result[0] != len(facts)
                        or facts[0]["seq"] != previous + 1 or facts[-1]["seq"] != previous + len(facts)):
                    raise ValueError("unexpected delivery range")
                if self._direct is not None:
                    if any(row[0] != seq for seq, row in enumerate(rows, previous + 1)):
                        raise ValueError("noncontiguous delivery receipts")
                    self._direct.rows.extend(rows)
                if self.writer_group:
                    profile["publishing"] = clock()
                if (timer := getattr(self, "delivery_clock", None)) is not None:
                    timer.publish(previous + 1, facts[-1]["seq"])
                self._published = facts[-1]["seq"], False
        self._notify()
        if self.writer_group:
            profile["notified"] = clock()
            self.last_group = profile
        return result

    def open_snapshot(self, owner, epoch, digest, count):
        self.renew(owner, epoch)
        self._snapshot = self._call("open_snapshot", digest, count)
        return self._snapshot

    def snapshot_cursor(self, binding):
        if binding is None or binding != self._snapshot:
            raise ValueError("missing writer snapshot")
        return Cursor(*self._snapshot_plan)

    def confirm_snapshot(self, binding, directory, root):
        # Only after the synchronous read-only scan returned all rows. No IPC on
        # the scan thread: renewals and FINAL still run on the writer lane.
        if binding is None or binding != self._snapshot or self._verified_snapshot is not None:
            raise ValueError("unexpected snapshot confirmation")
        self._verified_snapshot = directory, root

    def finalize(self, owner, epoch, digest, *, count):
        self._check_lease(owner, epoch)
        if self.receipts is not None:
            self.receipts.drain()
            if self._published != (count, False):
                raise ValueError("unpublished FULL prefix")
        if self._snapshot is not None:
            if self._verified_snapshot is None:
                raise ValueError("incomplete snapshot confirmation")
            result = self._call("finalize_snapshot", digest, count, *self._verified_snapshot)
        else:
            result = self._call("finalize", digest, count)
        if result != digest:
            raise ValueError("decision seal mismatch")
        if isinstance(self.lane, DeliveryLane):
            with self._notifications:
                self._published = count, True
        self._notify()
        return result


@contextmanager
def authority(path, contract, seed, plan, *, create, start, end, duplicate_at, lane, stage,
              direct_delivery=False, provisional=False, seal_pipeline=False):
    """Run only under JournalLane, which serializes and settles all RPCs before teardown."""
    if type(direct_delivery) is not bool or direct_delivery and not isinstance(lane, DeliveryLane):
        raise ValueError("direct delivery requires a separate reader")
    if type(provisional) is not bool or provisional and not direct_delivery:
        raise ValueError("provisional results require direct delivery")
    if type(seal_pipeline) is not bool:
        raise ValueError("invalid seal pipeline")
    writer_group = os.environ.get("MARKETLENS_P4_WRITER_GROUP")
    mode = os.getenv("MARKETLENS_P4_RECEIPTS")
    if mode is not None and (mode not in ("serial", "pipeline") or writer_group is not None
                             or not direct_delivery or provisional or seal_pipeline):
        raise ValueError("invalid independent receipt experiment")
    if writer_group is not None and (writer_group not in ("trace", "prepare") or not direct_delivery
                                     or provisional or seal_pipeline):
        raise ValueError("writer experiment requires direct delivery without provisional or seal pipeline")
    before = clock()
    run = seed["run_id"]
    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    slot = make_slot(ctx, "shm")
    channel = BatchChannel(parent, slot)
    bootstrap = _pack_bootstrap(ctx, seed, plan)
    receive, send = ctx.Pipe(duplex=False) if mode is not None else (None, None)
    process = ctx.Process(target=_serve, name="decision-" + run[:8], daemon=True,
                          args=(child, slot, path, contract, bootstrap, create, duplicate_at, direct_delivery,
                                seal_pipeline, writer_group, receive))
    stats = stage["decision_worker"] = dict(restored_rows=start, direct_delivery=direct_delivery,
                                             provisional=provisional)
    try:
        process.start()
        child.close()
        if receive is not None:
            receive.close()
        stats.update(pid=process.pid)
        if not parent.poll(45):
            raise TimeoutError("decision writer startup")
        kind, pid, bound, version, lease, cursor = channel.recv()
        if (kind, pid, bound, version, cursor) != ("ready", process.pid, run, contract, start):
            raise ValueError("unexpected decision handshake")
        stats.update(epoch=lease.epoch, startup_ms=(clock() - before) * 1000)
        with (closing(Journal(path, run, contract, create=False)) as journal,
              _Reader(journal, run, contract, lane=lane) as service, ExitStack() as tasks):
            journal._db.execute("PRAGMA query_only=ON")
            service._channel, service._pipe, service.lease = channel, parent, lease
            service._snapshot_plan = seed, plan, duplicate_at
            service._published = cursor, False
            if writer_group:
                service.writer_group = stats["writer_group"] = writer_group
            if direct_delivery:
                service._direct = DirectDelivery()
                stats["delivery_rows"] = service._direct.counts
            if mode is not None:
                from .p4_receipt_pipeline import Receipts
                service.receipts = tasks.enter_context(Receipts(service, send, mode, stats))
            if provisional:
                service._early = Provisional(run, contract, lease.epoch, plan, start, end)
            stats["split_delivery"] = isinstance(lane, DeliveryLane)
            yield service, lease
        channel.send(("close", ()))
        if not parent.poll(15):
            raise TimeoutError("decision writer shutdown")
        closed, proof = channel.recv()
        stats.update(proof)
        process.join(5)
        if closed != "closed" or proof["rows"] != end or process.exitcode != 0:
            raise RuntimeError("incomplete decision worker proof")
    finally:
        if receive is not None:
            receive.close()
            send.close()
        child.close()
        parent.close()
        if process.pid is not None:
            if process.is_alive():
                process.terminate()
                process.join(3)
                if process.is_alive():
                    process.kill()
                    process.join(3)
            stats.update(exitcode=process.exitcode)
        process.close()
