"""Delivery receipts, collected at the Nginx WS client, never at the writer.

Each projection owns a continuous payload digest and one open page. Completed
pages are spooled, not kept in memory. The Savepoint probe starts a fresh
auditor and rechecks the entire prefix, including any incomplete last page.
"""
from __future__ import annotations

from contextlib import ExitStack
from hashlib import sha256
import json
import os
from tempfile import TemporaryFile
from time import perf_counter as clock

from websockets.exceptions import ConnectionClosed

from .p4_audit_process import PAGE
from .p4_decision import _receipt as outbox_receipt
from .p4_gateway import connect
from .p4_seal import _receipt
from .p4_stream_trace import snapshot_root
from .preview_stream import _encode


class _Projection:
    def __init__(self, stack, parts):
        self.pages = stack.enter_context(TemporaryFile())
        self.parts = parts
        self.digest = sha256()
        self.counts = [0] * parts
        self.offsets = [0] * parts
        self.cursor = 0
        self._reset()

    def _reset(self):
        self.first = self.cursor + 1
        self.segment = sha256()
        self.receipts = sha256()
        self.ranges = [[0, 0, 0] for _ in range(self.parts)]

    def _page(self):
        return dict(first=self.first, last=self.cursor, rows=self.cursor - self.first + 1,
                    positions=self.ranges, segment_sha256=self.segment.hexdigest(),
                    digest=self.digest.hexdigest(), outbox_sha256=self.receipts.hexdigest())

    def advance(self, payload, raw, receipt=None):
        part, offset = payload["kafka_partition"], payload["kafka_offset"]
        if (type(part) is not int or not 0 <= part < self.parts
                or type(offset) is not int or offset <= self.offsets[part]):
            raise ValueError("nonmonotone delivery position")
        if self.cursor:
            self.digest.update(b"\n")
        self.digest.update(raw)
        self.cursor += 1
        if self.cursor > self.first:
            self.segment.update(b"\n")
        self.segment.update(raw)
        if receipt is not None:
            # Fixed-width checked receipt binds event_id, writer epoch and payload.
            self.receipts.update(bytes.fromhex(receipt))
        self.counts[part] += 1
        self.offsets[part] = offset
        span = self.ranges[part]
        span[0] = span[0] or offset
        span[1] = offset
        span[2] += 1
        if self.cursor % PAGE == 0:
            self.pages.write(_encode(self._page()) + b"\n")
            self._reset()

    def segments(self):
        self.pages.seek(0)
        for line in self.pages:
            yield json.loads(line)
        if self.first <= self.cursor:
            # A new epoch may append to this very page. Don't reset it here.
            yield self._page()


class _Resumable:
    """Reconnect only the affected durable subscription, never the producer."""
    def __init__(self, socket, resources, base, run, kind, progress):
        self.socket, self.resources, self.base = socket, resources, base
        self.run, self.kind, self.progress = run, kind, progress

    async def recv(self):
        while True:
            try:
                return await self.socket.recv()
            except ConnectionClosed as exc:
                code = exc.rcvd.code if exc.rcvd else 1006
                events = self.progress["reconnects"]
                # Refuse application errors (in particular 1008, 1011, 1013).
                if code not in (1001, 1006) or len(events) >= 2:
                    raise
                after = self.progress["cursor"]
                event = dict(after=after, code=code, lost_at=clock())
                events.append(event)
                path = f"/ws/{self.run}?kind={self.kind}&after={after}"
                self.socket = await self.resources.enter_async_context(connect(self.base, path))
                event["connected_at"] = clock()


class DeliveryProof:
    """Owned by one run. Both sockets run on the same client event loop."""

    def __init__(self, stack, run, contract, parts, *, wal=False, once=False):
        self.run, self.contract = run, contract
        self.wal = wal
        if once and not wal:
            raise ValueError("single scan requires WAL verification")
        self.once, self.binding = once, None
        self.streams = {kind: _Projection(stack, parts) for kind in ("PREVIEW", "COMMITTED")}
        self.epoch = self.confirmed = 0

    def begin(self, stage, start, end):
        if (start != self.confirmed or start >= end or stage["epoch"] <= self.epoch
                or any(s.cursor != start for s in self.streams.values())):
            raise ValueError("unconfirmed delivery prefix")
        self.previous = self.epoch
        self.epoch, self.end = stage["epoch"], end
        self.info = stage["stream_proof"] = dict(
            rows=end, start=start, matched=False,
            streams={kind: dict(cursor=start, duplicates=0, out_of_order=0, gaps=[], reconnects=[])
                     for kind in self.streams})

    def resumable(self, kind, socket, resources, base):
        return _Resumable(socket, resources, base, self.run, kind, self.info["streams"][kind])

    async def fence(self, service, lease, stage, proof):
        """Pin the final writer only after audit exit and before opening the WAL snapshot."""
        before = clock()
        if (not self.once or self.binding is not None or stage["stream_proof"] is not self.info
                or not stage.get("savepoint") or "seal_start" not in stage
                or stage["checkpoints"]["failed"] or not stage["checkpoints"]["completed"]
                or stage["input_target"] != stage["input_committed"] or proof["exitcode"] != 0
                or proof["rows"] != self.end or proof["digest"] != self.streams["PREVIEW"].digest.hexdigest()):
            raise ValueError("incomplete snapshot barriers")
        self.binding = await service.lane.call(
            service.open_snapshot, lease.owner, lease.epoch, proof["digest"], self.end)
        binding = json.loads(self.binding)
        if (binding["run"] != self.run or binding["contract"] != self.contract or binding["epoch"] != self.epoch
                or binding["count"] != self.end or binding["digest"] != proof["digest"]
                or dict(enumerate(binding["targets"])) != stage["input_target"]):
            raise ValueError("writer boundary differs from audit or Kafka offsets")
        self.info["fence"] = dict(binding=binding, open_ms=(clock() - before) * 1000)

    def expect(self, kind, item):
        state = self.info["streams"][kind]
        seq, expected = item["seq"], state["cursor"] + 1
        if type(seq) is not int or type(item["source_seq"]) is not int or type(item["payload"]["seq"]) is not int:
            raise ValueError("invalid delivery cursor")
        if seq != expected or seq > self.end:
            if seq < expected:
                state["duplicates"] += 1
            else:
                state["out_of_order"] += 1
                if seq > expected:
                    state["gaps"].append([expected, seq - 1])
            raise ValueError("discontinuous WebSocket stream")

    def accept(self, kind, item, raw):
        # Called only after the usual identity and outbox checks at the WS client.
        state, stream = self.info["streams"][kind], self.streams[kind]
        if (item["seq"] != stream.cursor + 1 or item["seq"] > self.end or item["run_id"] != self.run
                or item["contract"] != self.contract or item["kind"] != kind
                or kind == "COMMITTED" and item["commit_epoch"] != self.epoch):
            raise ValueError("wrong delivery identity")
        stream.advance(item["payload"], raw, item["receipt"] if kind == "COMMITTED" else None)
        state["cursor"] = stream.cursor
        events = state["reconnects"]
        if events and events[-1]["after"] == stream.cursor - 1:
            events[-1].update(first_seq=stream.cursor, resumed_at=clock())

    def seal(self, root, stage, proof, end, cancelled):
        """Build a candidate proof after Flink barriers, before the HTTP control."""
        before = clock()
        preview, committed = self.streams.values()
        audit = stage["incremental"]
        name = f"{self.run}.{self.epoch}"
        pages = (end + PAGE - 1) // PAGE
        if (self.info is not stage["stream_proof"] or self.epoch != stage["epoch"] or end != self.end
                or "decision_worker" not in stage or not stage.get("savepoint")
                or not stage["input_target"] or stage["input_target"] != stage["input_committed"]
                or preview.cursor != end or committed.cursor != end
                or preview.offsets != committed.offsets or preview.counts != committed.counts
                or "partition_quotes" in stage and stage["partition_quotes"] != dict(enumerate(preview.counts))
                or audit["progress_file"] != name + ".audit.jsonl"
                or any(p["rows"] != end or p["pages"] != pages or p["digest"] != preview.digest.hexdigest()
                       for p in (audit, proof))
                or proof["exitcode"] != 0 or proof["pid"] <= 0 or proof["pid"] == os.getpid()):
            raise ValueError("unconfirmed WebSocket or audit stream")
        path = root / (name + ".delivery.jsonl")
        self.info.update(manifest=path.name, pages=pages)
        manifest, prefixes = sha256(), sha256()
        if self.binding is not None:
            self.receipts = sha256()
        with (root / audit["progress_file"]).open("rb") as trace, path.open("xb") as output:
            for stop, live, durable in zip(range(PAGE, end + PAGE, PAGE),
                                           preview.segments(), committed.segments(), strict=True):
                if cancelled is not None and cancelled.is_set():
                    raise InterruptedError("stream proof cancelled")
                stop = min(stop, end)
                live.pop("outbox_sha256")
                outbox = durable.pop("outbox_sha256")
                if live != durable or live["last"] != stop:
                    raise ValueError("PREVIEW differs from COMMITTED")
                receipt = _receipt(trace, self.run, self.contract, self.epoch, proof["pid"], stop, end, live["digest"])
                if self.binding is not None:
                    self.receipts.update(receipt)
                prefixes.update(bytes.fromhex(live["digest"]))
                data = _encode(dict(**live, run=self.run, contract=self.contract, epoch=self.epoch,
                                    outbox_sha256=outbox, audit_sha256=sha256(receipt).hexdigest())) + b"\n"
                output.write(data)
                manifest.update(data)
            if trace.read(1):
                raise ValueError("unexpected scalar receipt tail")
            output.flush()
            os.fsync(output.fileno())
        for kind, stream in self.streams.items():
            self.info["streams"][kind].update(digest=stream.digest.hexdigest(),
                                              partition_counts=stream.counts.copy(),
                                              partition_offsets=stream.offsets.copy())
        self.info.update(manifest_sha256=manifest.hexdigest(), prefixes_sha256=prefixes.hexdigest(),
                         digest=preview.digest.hexdigest(), proof_ms=(clock() - before) * 1000)

    def compare(self, digest, prefixes, control_ms):
        # The control is still mandatory. Each prefix was independently rebuilt
        # from a verified WAL snapshot and compared row-for-row to both HTTP pages.
        if digest != self.info["digest"] or prefixes != self.info["prefixes_sha256"]:
            raise ValueError("stream proof differs from HTTP/WAL control")
        self.info.update(matched=True, control_ms=control_ms)
        self.confirmed = self.end

    def reconcile_wal(self, root, service, spool, stage, proof, started, cancelled):
        """Replace only the two post-barrier HTTP projections. Retain every row."""
        before = clock()
        business = sha256()
        start = self.info["start"]
        if (self.once and "seal_start" in stage) != (self.binding is not None):
            raise ValueError("missing or premature writer snapshot")
        cursor = service.snapshot_cursor(self.binding) if self.binding is not None else None
        day = cursor.plan[0]["day"] if cursor is not None else None
        if (service.run != self.run or service.contract != self.contract
                or stage["incremental"]["replayed"] != start
                or stage["checkpoints"]["failed"] or not stage["checkpoints"]["completed"]
                or set(stage["input_target"]) != set(range(self.streams["PREVIEW"].parts))
                or any(stage["input_target"][i] <= pos
                       for i, pos in enumerate(self.streams["PREVIEW"].offsets))):
            raise ValueError("invalid WAL verification boundary")
        with ExitStack() as stack:
            wal = _Projection(stack, self.streams["PREVIEW"].parts)
            with service.journal.verified_snapshot() as (db, rows):
                owner, term, expires, sealed, _ = service._state(db)
                if (term != self.epoch or owner != service.lease.owner or term != service.lease.epoch
                        or expires <= service._now(None) or sealed):
                    raise ValueError("stale or sealed WAL snapshot")
                receipts = db.execute("SELECT seq,event_id,epoch,partition_id,source_offset,receipt "
                                      "FROM decision_outbox ORDER BY seq")
                groups = None
                if getattr(service, "receipts", None) is not None:
                    from .p4_receipt_pipeline import transaction_ids
                    groups = transaction_ids(db, self.run, self.contract)
                for seq, ((last, raw, chain), receipt) in enumerate(zip(rows, receipts, strict=True), 1):
                    if cancelled is not None and cancelled.is_set():
                        raise InterruptedError("WAL verification cancelled")
                    if cursor is not None:
                        # Preserve the writer's usual FINAL source, horizon and
                        # cross-language feature checks in this same WAL pass.
                        service._validate_day((last,), day)
                        cursor.advance(last)
                    epoch = self.previous if seq <= start else self.epoch
                    if (seq > self.end or receipt != outbox_receipt(self.run, self.contract, last, epoch)
                            or any(type(receipt[i]) is not int for i in (0, 2, 3, 4))
                            or spool.positions[seq] != (receipt[3], receipt[4])
                            or sha256(raw).digest() != spool.visible[seq - 1]):
                        raise ValueError("WAL, outbox, source or PREVIEW mismatch")
                    item = dict(kind="COMMITTED", run_id=self.run, contract=self.contract, seq=seq,
                                source_seq=seq, payload=last, event_id=receipt[1], commit_epoch=epoch,
                                receipt=receipt[5].hex())
                    if groups is not None:
                        number, term, txid = next(groups)
                        if (number, term) != (seq, epoch):
                            raise ValueError("WAL receipt transaction mismatch")
                        item["transaction_id"] = txid
                    if sha256(_encode(item)).digest() != spool.decisions[seq - 1]:
                        raise ValueError("WAL outbox differs from COMMITTED WebSocket")
                    wal.advance(last, raw, item["receipt"])
                    if seq > 1:
                        business.update(b"\n")
                    business.update(_encode({k: last[k] for k in ("day", "seq", "code", "features", "state", "alerts")}))
                if groups is not None and next(groups, None) is not None:
                    raise ValueError("unexpected FULL transaction tail")
            if wal.cursor != self.end or wal.digest.hexdigest() != self.info["digest"]:
                raise ValueError("WAL digest differs from delivery and scalar audit")
            manifest, prefixes = sha256(), sha256()
            with (root / self.info["manifest"]).open("rb") as trace:
                for page in wal.segments():
                    line = trace.readline(4096)
                    if not line.endswith(b"\n"):
                        raise ValueError("truncated WAL segment manifest")
                    recorded = json.loads(line)
                    if any(recorded[k] != value for k, value in page.items()):
                        raise ValueError("WAL segment differs from delivery")
                    manifest.update(line)
                    prefixes.update(bytes.fromhex(page["digest"]))
                if (trace.read(1) or manifest.hexdigest() != self.info["manifest_sha256"]
                        or prefixes.hexdigest() != self.info["prefixes_sha256"]):
                    raise ValueError("WAL segment manifest mismatch")
        if cancelled is not None and cancelled.is_set():
            raise InterruptedError("WAL verification cancelled")
        if cursor is not None:
            binding = json.loads(self.binding)
            if (binding["chain"] != chain.hex() or binding["source"] != cursor.digest.hex()
                    or binding["positions"] != cursor.positions or binding["count"] != cursor.seq
                    or binding["digest"] != wal.digest.hexdigest() or binding != self.info["fence"]["binding"]
                    or dict(enumerate(binding["targets"])) != stage["input_target"]
                    or stage["input_target"] != stage["input_committed"]):
                raise ValueError("verified WAL differs from the writer fence")
            root_digest = snapshot_root(self.binding, manifest.hexdigest(), self.receipts.hexdigest())
            service.confirm_snapshot(self.binding, root, root_digest)
            self.info["fence"]["root"] = root_digest
        finished = clock()
        audit = stage["incremental"]
        audit["recheck_ms"] = (finished - started) * 1000
        digest = wal.digest.hexdigest()
        self.info.update(matched=True, wal_ms=(finished - before) * 1000, wal_digest=digest,
                         wal_rows=wal.cursor, wal_business_sha256=business.hexdigest())
        self.confirmed = self.end
        stage.update(audit_worker=proof, audit_digest=digest, http_audit_ms=0.,
                     segmented_audit_ms=(finished - audit["started_at"]) * 1000)
        return digest, business.hexdigest(), last
