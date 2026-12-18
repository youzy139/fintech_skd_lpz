"""Single-flight local IPC to the sole business writer. Never accepts remote pickle."""
from __future__ import annotations

from contextlib import closing, contextmanager
import multiprocessing as mp
import os
from time import perf_counter as clock, process_time
from uuid import uuid4

from .preview_result_service import InvalidCursor, ResultPage
from .model_ipc import BatchChannel, make_slot
from .p4_decision import DecisionLedger, DecisionReader
from .preview_journal import Journal
from .preview_model_process import _memory, _pack_bootstrap, _unpack_bootstrap


def _serve(pipe, slot, path, contract, bootstrap, create, duplicate_at):
    seed, plan = _unpack_bootstrap(bootstrap)
    run = seed["run_id"]
    with (pipe, closing(Journal(path, run, contract, create=create)) as journal,
          DecisionLedger(journal, contract, seed, plan, create=create, duplicate_at=duplicate_at) as service):
        lease = service.acquire(uuid4().hex)
        channel = BatchChannel(pipe, slot)
        channel.send(("ready", os.getpid(), run, contract, lease, service.cursor.seq))
        groups = 0
        while True:
            command, args = channel.recv()
            if command == "close":
                service.release(lease.owner, lease.epoch)
                channel.send(("closed", dict(cpu_s=process_time(), peak_rss_kib=_memory(), groups=groups,
                                             rows=service.cursor.seq, positions=service.cursor.positions)))
                return
            if command == "decide":
                begin = clock()
                added = service.decide(lease, *args)
                result = added, begin, clock()
                groups += 1
            elif command == "renew":
                result = service.renew(lease.owner, lease.epoch)
            elif command == "finalize":
                digest, count = args
                if count != len(plan):
                    raise ValueError("cannot finalize a partial decision stream")
                result = service.finalize(lease.owner, lease.epoch, digest, count=count)
            else:
                raise ValueError("unknown decision operation")
            channel.send((command, result))


class DeliveryLane:
    """Reader finishes before authority teardown. The RPC channel remains single-flight."""

    def __init__(self, writer, reader):
        if reader is writer:
            raise ValueError("separate delivery requires two lanes")
        self.call = writer.call
        self.read = reader.read


class _Reader(DecisionReader):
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
        return self._call("renew")

    def _check_lease(self, owner, epoch):
        if (owner, epoch) != (self.lease.owner, self.lease.epoch) or type(epoch) is not int:
            raise ValueError("wrong decision lease")

    def append_verified(self, owner, epoch, facts, windows):
        self._check_lease(owner, epoch)
        result = self._call("decide", facts, windows)
        if isinstance(self.lane, DeliveryLane):
            with self._notifications:
                previous, sealed = self._published
                if (sealed or type(result[0]) is not int or result[0] != len(facts)
                        or facts[0]["seq"] != previous + 1 or facts[-1]["seq"] != previous + len(facts)):
                    raise ValueError("unexpected delivery range")
                self._published = facts[-1]["seq"], False
        self._notify()
        return result

    def finalize(self, owner, epoch, digest, *, count):
        self._check_lease(owner, epoch)
        result = self._call("finalize", digest, count)
        if result != digest:
            raise ValueError("decision seal mismatch")
        if isinstance(self.lane, DeliveryLane):
            with self._notifications:
                self._published = count, True
        self._notify()
        return result


@contextmanager
def authority(path, contract, seed, plan, *, create, start, end, duplicate_at, lane, stage):
    """Run only under JournalLane, which serializes and settles all RPCs before teardown."""
    before = clock()
    run = seed["run_id"]
    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    slot = make_slot(ctx, "shm")
    channel = BatchChannel(parent, slot)
    bootstrap = _pack_bootstrap(ctx, seed, plan)
    process = ctx.Process(target=_serve, name="decision-" + run[:8], daemon=True,
                          args=(child, slot, path, contract, bootstrap, create, duplicate_at))
    stats = stage["decision_worker"] = dict(restored_rows=start)
    try:
        process.start()
        child.close()
        stats.update(pid=process.pid)
        if not parent.poll(45):
            raise TimeoutError("decision writer startup")
        kind, pid, bound, version, lease, cursor = channel.recv()
        if (kind, pid, bound, version, cursor) != ("ready", process.pid, run, contract, start):
            raise ValueError("unexpected decision handshake")
        stats.update(epoch=lease.epoch, startup_ms=(clock() - before) * 1000)
        with (closing(Journal(path, run, contract, create=False)) as journal,
              _Reader(journal, run, contract, lane=lane) as service):
            journal._db.execute("PRAGMA query_only=ON")
            service._channel, service._pipe, service.lease = channel, parent, lease
            service._published = cursor, False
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
