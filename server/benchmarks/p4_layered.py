"""Offline, single-day protocol experiment. Never a Kafka or P4 acknowledgement."""
from __future__ import annotations

from contextlib import closing
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import timedelta
from hashlib import sha256
import json
import math
import sqlite3
from uuid import uuid4

from market_core.domain.replay import AssetObservation, ReplayDayInput
from .asset_ticks import partition_for
from .p4_partitioned import QuotePlan
from .preview_journal import _hex
from .preview_stream import _encode, prepare


@dataclass(frozen=True)
class Policy:
    period_ms: int = 200
    max_rows: int = 1024
    max_pending: int = 4096
    move_threshold: float = 0.02  # Research signal only. Not a domain alert.
    risk_escape: bool = False
    event_ledger: bool = False

    def __post_init__(self):
        if (any(type(x) is not int for x in (self.period_ms, self.max_rows, self.max_pending))
                or not 200 <= self.period_ms <= 500 or not 1 <= self.max_rows <= self.max_pending <= 8192
                or type(self.move_threshold) is not float or not 0 < self.move_threshold < math.inf
                or type(self.risk_escape) is not bool or type(self.event_ledger) is not bool
                or (self.event_ledger and not self.risk_escape)):
            raise ValueError("invalid layered policy")


class Experiment:
    """The plan acts as an independent, replayable source for a local experiment."""

    def __init__(self, catalog, config, day, run, count, policy=Policy()):
        if not _hex(run, 32) or type(count) is not int:
            raise ValueError("invalid run or count")
        seed, base, self.engine = prepare(catalog, config, day, run)
        self.policy = policy
        self.plan = QuotePlan(base, count)
        self.parts = 7
        self.prior = seed["history"][-1]["prices"]
        self.lag = seed["history"][0]["prices"]
        history = catalog.input_version(day - timedelta(days=1))
        options = asdict(policy)
        # Keep prior offline journals readable under the original policy only.
        schema = "layered-risk-v1" if options.pop("risk_escape") else "layered-v1"
        if options.pop("event_ledger"):
            schema = "layered-event-ledger-v1"
        self.contract = sha256(_encode([
            schema, seed, history, config["model"], config["alerts"],
            options, count, self.parts,
        ])).hexdigest()

    def records(self):
        # Simulated seven-partition input, with one seed at offset zero per partition.
        offsets = [0] * self.parts
        for quote in self.plan:
            part = partition_for(quote["code"], self.parts)
            offsets[part] += 1
            yield quote, part, offsets[part]

    def light(self, quote):
        code, value = quote["code"], quote["value"]
        previous, lag = self.prior.get(code), self.lag.get(code)
        log_return = math.log(value / previous) if previous and previous > 0 and value > 0 else None
        return dict(log_return=log_return, momentum_60=value / lag - 1 if lag else None,
                    move=log_return is not None and abs(log_return) >= self.policy.move_threshold)


@dataclass
class _AssetRisk:
    """Day-to-date extrema and last observation in source revision order."""

    seen: bool = False
    previous: float | None = None
    sign: int = 0
    low: float | None = None
    high: float | None = None
    low_seq: int | None = None
    high_seq: int | None = None

    def update(self, seq: int, value: float | None, threshold: float) -> dict:
        events = []
        previous = self.previous
        # Adding an asset changes the cross section even for a zero return.
        if not self.seen:
            events.append("COVERAGE_CHANGE")
        if value is None:
            if not self.seen or previous is not None:
                events.append("NO_LOG_RETURN")
        else:
            if self.seen and previous is None:
                events.append("RETURN_RESTORED")
            was_outside = previous is not None and abs(previous) >= threshold
            if (abs(value) >= threshold) != was_outside:
                events.append("THRESHOLD_EXIT" if was_outside else "THRESHOLD_ENTER")
            sign = (value > 0) - (value < 0)
            if sign and self.sign and sign != self.sign:
                events.append("SIGN_FLIP")
            self.sign = sign or self.sign
            if previous is not None and abs(value - previous) >= threshold:
                events.append("REVISION_JUMP")
            prior_range = 0 if self.low is None else self.high - self.low
            if self.low is None or value < self.low:
                self.low, self.low_seq = value, seq
            if self.high is None or value > self.high:
                self.high, self.high_seq = value, seq
            if prior_range < threshold <= self.high - self.low:
                events.append("RANGE_CROSSING")
        self.previous, self.seen = value, True
        return dict(events=events, previous=previous, low=self.low, high=self.high,
                    low_seq=self.low_seq, high_seq=self.high_seq)


class _Prefix:
    """Only one latest price per observed asset, no history of prior intraday versions."""

    def __init__(self, exp):
        self.seq = self.cut = self.clock = 0
        self.offsets = [0] * exp.parts
        self.latest = {}
        self.risks = {}
        self.dirty = set()
        self.chain = bytes.fromhex(exp.contract)
        self.event_chain = sha256(b"events\0" + self.chain).digest()
        self.active = []
        self.last_result = None

    def observe(self, model, record, light):
        """Unknown model boundaries require a full observation, even on a quiet revision."""
        quote, part, offset = record
        self.last_result = _identify(model, self.latest)
        result = json.loads(self.last_result)
        active = [(a["rule"], a["rule_version"]) for a in result["alerts"]]
        edges = [["clear", *key] for key in self.active if key not in active]
        edges.extend(["enter", *key] for key in active if key not in self.active)
        self.active = active
        # Keep one immutable envelope per input, including observations with no hits.
        body = _encode(dict(quote=quote, partition=part, offset=offset, input_chain=self.chain.hex(),
                            light=json.loads(light), model_version=result["model_version"],
                            model_sha256=sha256(self.last_result).hexdigest(),
                            alerts=result["alerts"], transitions=edges))
        self.event_chain = sha256(self.event_chain + body).digest()
        return self.seq, body, self.event_chain

    def freeze(self, reason):
        # Freeze the exact as-of input before any newer quotes can enter the model.
        raw = _encode(dict(first=self.cut + 1, end=self.seq, reason=reason, start_ms=self.start,
                           offsets=self.offsets, dirty=sorted(self.dirty), assets=self.latest,
                           chain=self.chain.hex()))
        self.cut = self.seq
        self.dirty.clear()
        return self.cut, raw

    def tick(self, policy, now):
        if type(now) is not int or not self.clock <= now < 2**63:
            raise ValueError("invalid processing clock")
        self.clock = now
        if self.dirty and now - self.start >= policy.period_ms:
            return self.freeze("deadline")

    def append(self, exp, quote, part, offset):
        code = quote["code"]
        if (quote["seq"] != self.seq + 1 or partition_for(code, exp.parts) != part
                or self.offsets[part] + 1 != offset or quote["revision"] != self.latest.get(code, [0])[0] + 1):
            raise ValueError("non-contiguous source")
        if not self.dirty:
            self.start = self.clock
        self.seq += 1
        self.dirty.add(code)
        self.latest[code] = [quote["revision"], quote["value"]]
        self.offsets[part] = offset
        light = exp.light(quote)
        events = []
        if exp.policy.risk_escape:
            risk = self.risks.setdefault(code, _AssetRisk())
            light["risk"] = risk.update(self.seq, light["log_return"], exp.policy.move_threshold)
            events = light["risk"]["events"]
        light = _encode(light)
        source = _encode([quote, part, offset])
        self.chain = sha256(self.chain + _encode(self.clock) + source + light).digest()
        row = (self.seq, self.clock, source, light, self.chain)
        # A single cut captures all simultaneous signals, including at day end.
        if events:
            return row, self.freeze("risk"), events
        if self.seq == len(exp.plan):
            return row, self.freeze("end"), events
        if self.seq - self.cut == exp.policy.max_rows:
            return row, self.freeze("capacity"), events
        return row, None, events


def _identify(model, assets):
    batch = ReplayDayInput(model.day, tuple(AssetObservation(code, model.day, assets[code][1])
                                            for code in sorted(assets)))
    result = model.preview(batch)
    if (not result.state or result.state["trained_through"] >= model.day.isoformat()
            or result.observed_assets != tuple(sorted(assets))):
        raise ValueError("invalid version horizon or coverage")
    return _encode(dict(features=result.features, state=result.state, alerts=result.alerts,
                        model_version=result.model_version))


def _create_event_ledger(db):
    db.execute("""CREATE TABLE event_ledger(
                seq INTEGER PRIMARY KEY CHECK(seq>0), body BLOB NOT NULL,
                chain BLOB NOT NULL CHECK(length(chain)=32))""")
    for table in ("event_ledger", "risk_events"):
        for operation in ("UPDATE", "DELETE"):
            db.execute(f"""CREATE TRIGGER guard_{table}_{operation} BEFORE {operation} ON {table}
                        BEGIN SELECT RAISE(ABORT, 'append-only risk ledger'); END""")
        # SQLite REPLACE may silently delete conflicting rows without firing DELETE triggers.
        conflict = "seq=NEW.seq"
        if table == "risk_events":
            conflict += " AND (ordinal=NEW.ordinal OR kind=NEW.kind)"
        db.execute(f"""CREATE TRIGGER guard_{table}_INSERT BEFORE INSERT ON {table}
                    WHEN EXISTS(SELECT 1 FROM {table} WHERE {conflict})
                    BEGIN SELECT RAISE(ABORT, 'append-only risk ledger'); END""")


class Versions:
    """FULL input journal, immutable cut queue and ordered version publication.

    One coordinator. Model computation runs outside the SQLite write transaction.
    Reopening checks the complete prefix before fencing the prior coordinator.
    """

    def __init__(self, path, exp, *, create):
        self.exp = exp
        self.owner = uuid4().hex
        self.model = deepcopy(exp.engine)
        self.model_calls = 0
        if create:
            with path.open("xb"):
                pass
        self.db = db = sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, isolation_level=None)
        try:
            mode = db.execute("PRAGMA journal_mode=WAL" if create else "PRAGMA journal_mode").fetchone()
            if mode != ("wal",):
                raise ValueError("layered journal requires WAL")
            db.execute("PRAGMA synchronous=FULL")
            with db:
                db.execute("BEGIN IMMEDIATE")
                if create:
                    db.execute("""CREATE TABLE head(id INTEGER PRIMARY KEY CHECK(id=1), contract TEXT,
                                owner TEXT, seq INTEGER, clock INTEGER, chain BLOB, published INTEGER)""")
                    db.execute("""CREATE TABLE inputs(seq INTEGER PRIMARY KEY, clock INTEGER, source BLOB,
                                light BLOB, chain BLOB)""")
                    db.execute("CREATE TABLE cuts(stop INTEGER PRIMARY KEY, manifest BLOB, result BLOB)")
                    if exp.policy.risk_escape:
                        db.execute("""CREATE TABLE risk_events(
                                    seq INTEGER NOT NULL, ordinal INTEGER NOT NULL, kind TEXT NOT NULL,
                                    PRIMARY KEY(seq,ordinal), UNIQUE(seq,kind)) WITHOUT ROWID""")
                    if exp.policy.event_ledger:
                        _create_event_ledger(db)
                    db.execute("INSERT INTO head VALUES(1,?,?,0,0,?,0)",
                               (exp.contract, self.owner, bytes.fromhex(exp.contract)))
                self.prefix, self.published, _, self.pending = self._check(db, exp)
                db.execute("UPDATE head SET owner=?", (self.owner,))
        except BaseException:
            db.close()
            raise

    def close(self):
        self.db.close()

    def _begin(self):
        self.db.execute("BEGIN IMMEDIATE")
        owner = self.db.execute("SELECT owner FROM head").fetchone()
        if owner != (self.owner,):
            raise RuntimeError("superseded coordinator")

    def accept(self, group, now_ms):
        """Append a bounded burst. Call with [] for an idle deadline tick."""
        if not isinstance(group, list) or len(group) > self.exp.policy.max_rows:
            raise ValueError("oversized burst")
        exp, db = self.exp, self.db
        prefix = deepcopy(self.prefix)
        rows, signals, observations, cuts, pending = {}, [], [], [], {}

        def schedule(cut):
            if cut:
                cuts.append(cut)
                # A deadline may freeze the prior burst before the next record arrives.
                pending[cut[0]] = sha256(cut[1]).digest(), prefix.last_result

        # Stage one bounded burst outside the write lock. Recheck ownership at commit.
        schedule(prefix.tick(exp.policy, now_ms))
        for record in group:
            quote, part, offset = record
            seq = quote["seq"]
            if (type(seq) is not int or not 1 <= seq <= len(exp.plan)
                    or type(part) is not int or type(offset) is not int
                    or _encode(quote) != _encode(exp.plan[seq - 1])):
                raise ValueError("source mismatch")
            if seq <= prefix.seq:
                stored = ((rows[seq][2],) if seq in rows else
                          db.execute("SELECT source FROM inputs WHERE seq=?", (seq,)).fetchone())
                if stored != (_encode([quote, part, offset]),):
                    raise ValueError("conflicting redelivery")
                continue
            if prefix.seq - self.published >= exp.policy.max_pending:
                raise BufferError("version backlog full")
            row, cut, events = prefix.append(exp, *record)
            rows[seq] = row
            signals.extend((seq, ordinal, kind) for ordinal, kind in enumerate(events))
            if exp.policy.event_ledger:
                observations.append(prefix.observe(self.model, record, row[3]))
                self.model_calls += 1
            schedule(cut)
        with db:
            self._begin()
            db.executemany("INSERT INTO inputs VALUES(?,?,?,?,?)", rows.values())
            if signals:
                db.executemany("INSERT INTO risk_events VALUES(?,?,?)", signals)
            if observations:
                db.executemany("INSERT INTO event_ledger VALUES(?,?,?)", observations)
            db.executemany("INSERT INTO cuts(stop,manifest) VALUES(?,?)", cuts)
            db.execute("UPDATE head SET seq=?,clock=?,chain=?", (prefix.seq, prefix.clock, prefix.chain))
        added = prefix.seq - self.prefix.seq
        self.prefix = prefix
        self.pending.update(pending)
        return added

    def publish_one(self):
        row = self.db.execute("SELECT stop,manifest FROM cuts WHERE stop>? ORDER BY stop LIMIT 1",
                              (self.published,)).fetchone()
        if row is None:
            if self.pending:
                raise ValueError("missing version")
            return None
        stop, raw = row
        saved = self.pending.get(stop)
        if saved is None or saved[0] != sha256(raw).digest():
            raise ValueError("corrupted version")
        cut = json.loads(raw)
        if cut["first"] != self.published + 1 or cut["end"] != stop:
            raise ValueError("version gap")
        if self.exp.policy.event_ledger:
            result = saved[1]
        else:
            result = _identify(self.model, cut["assets"])
            self.model_calls += 1
        with self.db as db:
            self._begin()
            if db.execute("UPDATE cuts SET result=? WHERE stop=? AND manifest=? AND result IS NULL",
                          (result, stop, raw)).rowcount != 1:
                raise ValueError("version changed")
            db.execute("UPDATE head SET published=?", (stop,))
        self.published = stop
        del self.pending[stop]
        return dict(cut, result=json.loads(result))

    @staticmethod
    def audit(path, exp):
        """An external worker opens a read-only snapshot and checks every input."""
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            prefix, published, count, _ = Versions._check(db, exp)
            if published != len(exp.plan):
                raise ValueError("incomplete version coverage")
            proof = dict(inputs=prefix.seq, versions=count, offsets=prefix.offsets,
                         chain=prefix.chain.hex(), contract=exp.contract)
            if exp.policy.event_ledger:
                proof.update(event_receipts=prefix.seq, event_chain=prefix.event_chain.hex())
            return proof

    @staticmethod
    def _check(db, exp):
        """Replay the source in order with a fresh model, never the writer's cursor."""
        contract, seq, clock, chain, published = db.execute(
            "SELECT contract,seq,clock,chain,published FROM head").fetchone()
        if (contract != exp.contract or not 0 <= published <= seq <= len(exp.plan)
                or seq - published > exp.policy.max_pending):
            raise ValueError("layered contract changed")
        prefix = _Prefix(exp)
        model = deepcopy(exp.engine)
        records = exp.records()
        cuts = iter(db.execute("SELECT stop,manifest,result FROM cuts ORDER BY stop"))
        signals = iter(db.execute("SELECT seq,ordinal,kind FROM risk_events ORDER BY seq,ordinal")
                       if exp.policy.risk_escape else ())
        observations = iter(db.execute("SELECT seq,body,chain FROM event_ledger ORDER BY seq")
                            if exp.policy.event_ledger else ())
        count = verified = 0
        pending = {}

        def verify(cut):
            nonlocal count, verified
            if cut is None:
                return
            saved = next(cuts, None)
            if not saved or saved[:2] != cut:
                raise ValueError("invalid version manifest")
            if cut[0] <= published:
                result = prefix.last_result if exp.policy.event_ledger else _identify(model, prefix.latest)
                if result != saved[2]:
                    raise ValueError("invalid version result")
                verified = cut[0]
                count += 1
            elif saved[2] is not None:
                raise ValueError("unpublished result")
            else:
                pending[cut[0]] = sha256(cut[1]).digest(), prefix.last_result

        for actual in db.execute("SELECT seq,clock,source,light,chain FROM inputs ORDER BY seq"):
            verify(prefix.tick(exp.policy, actual[1]))
            record = next(records, None)
            if not record:
                raise ValueError("extra input")
            expected, cut, events = prefix.append(exp, *record)
            if actual != expected:
                raise ValueError("invalid journal row")
            if exp.policy.event_ledger and next(observations, None) != prefix.observe(model, record, actual[3]):
                raise ValueError("invalid risk observation")
            for ordinal, kind in enumerate(events):
                if next(signals, None) != (prefix.seq, ordinal, kind):
                    raise ValueError("invalid risk event")
            verify(cut)
        verify(prefix.tick(exp.policy, clock))
        if next(signals, None):
            raise ValueError("extra risk event")
        if next(observations, None):
            raise ValueError("extra risk observation")
        if next(cuts, None) or (prefix.seq, prefix.chain, verified) != (seq, chain, published):
            raise ValueError("invalid layered progress")
        return prefix, published, count, pending
