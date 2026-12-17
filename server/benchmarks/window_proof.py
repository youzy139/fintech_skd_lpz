"""Reconstruct attainable day-window watermarks from one isolated, contiguous input partition."""
from __future__ import annotations

from datetime import date
from hashlib import sha256
import json
import math

DAY = 86_400_000
SESSION = "rt-resident-v1"
DATA = "market.replay.day.v1"
CONTROL = "market.replay.control.v1"
TELEMETRY = {"window_emitted_ms", "watermark_ms", "feature_start_ms", "feature_end_ms",
             "feature_ns", "previous_snapshot"}


class NeedInput(Exception):
    """The independent reader has not yet observed enough input to decide."""


def _unique(pairs):
    record = dict(pairs)
    if len(record) != len(pairs):
        raise ValueError("duplicate JSON key")
    return record


def _parse(value):
    if not isinstance(value, bytes):
        raise ValueError("expected Kafka bytes")
    raw = json.loads(value.decode("utf-8"), object_pairs_hook=_unique)
    if not isinstance(raw, dict):
        raise ValueError("expected an event object")
    return raw


def _digest(raw):
    body = {k: v for k, v in raw.items() if k not in TELEMETRY}
    return sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def business_digest(value: bytes) -> str:
    return _digest(_parse(value))


def _midnight(day):
    if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
        raise ValueError("expected an ISO day")
    return (date.fromisoformat(day) - date(1970, 1, 1)).days * DAY


def _observations(raw, day):
    payload = raw.get("payload")
    rows = payload.get("observations") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError("missing observations")
    codes = set()
    for item in rows:
        if not isinstance(item, dict):
            raise ValueError("invalid observation")
        code, price = item.get("code"), item.get("value")
        if (not isinstance(code, str) or not code or code in codes or item.get("event_date") != day
                or type(price) not in (int, float) or not -math.inf < price < math.inf):
            raise ValueError("duplicate asset or invalid observation")
        codes.add(code)
    return rows


class WindowProof:
    def __init__(self, run: str, days: list[str], contract: str):
        if not isinstance(run, str) or not run or not isinstance(contract, str) or not contract:
            raise ValueError("missing run or contract")
        self.plan = {day: _midnight(day) for day in days}
        if not days or sorted(self.plan) != list(days):
            raise ValueError("expected strictly increasing days")
        self.run, self.contract = run, contract
        self._events = {}
        self._prefix = sha256()
        self._hashes = []
        self._watermarks = {}
        self._terminal = False
        self._possible = {start - 2 * DAY - 1 for start in self.plan.values()}
        self._possible.add(max(self.plan.values()) + DAY - 1)

    def _identity(self, raw):
        day = raw.get("event_time")
        control = raw.get("event_type") == CONTROL
        suffix = "end-of-input" if control else day
        if (type(raw.get("schema_version")) is not int or raw["schema_version"] != 1
                or raw.get("event_type") not in (CONTROL, DATA) or raw.get("session_id") != SESSION
                or raw.get("run_id") != self.run or not isinstance(day, str) or day not in self.plan
                or raw.get("event_id") != f"{SESSION}:{self.run}:{suffix}"
                or not isinstance(raw.get("source"), str) or not isinstance(raw.get("replay_time"), str)):
            raise ValueError("unexpected event identity")
        return day

    def ingest(self, offset: int, value: bytes):
        if type(offset) is not int or offset != len(self._hashes):
            raise ValueError("missing or repeated input offset")
        raw = _parse(value)
        # Hash every partition record, but filter foreign runs before timestamp assignment.
        if raw.get("session_id") == SESSION and raw.get("run_id") == self.run:
            day = self._identity(raw)
            rows = _observations(raw, day)
            stamp = self.plan[day]
            if raw["event_type"] == CONTROL:
                if rows or day != max(self.plan) or self._events.keys() != self.plan.keys():
                    raise ValueError("invalid or premature end of input")
                stamp += 3 * DAY
                self._terminal = True
            else:
                # Deduplication keeps the first record for the run/date identity.
                self._events.setdefault(day, (offset, raw))
            watermark = stamp - 2 * DAY - 1
            if not self._watermarks or watermark > max(self._watermarks):
                self._watermarks[watermark] = offset
        self._prefix.update(offset.to_bytes(8, "big") + len(value).to_bytes(8, "big") + value)
        self._hashes.append(self._prefix.hexdigest())

    def prove(self, value: bytes) -> dict:
        raw = _parse(value)
        day = self._identity(raw)
        rows = _observations(raw, day)
        start = self.plan[day]
        expected = dict(window_start=start, window_end=start + DAY, asset_count=len(rows), input_records=len(rows))
        if (raw["event_type"] != DATA or any(type(raw.get(k)) is not int or raw[k] != v
                                             for k, v in expected.items())):
            raise ValueError("incorrect window or asset count")
        watermark = raw.get("watermark_ms")
        if type(watermark) is not int or watermark < start + DAY - 1 or watermark not in self._possible:
            raise ValueError("watermark cannot close this window")
        if watermark not in self._watermarks:
            if self._terminal or self._watermarks and watermark < max(self._watermarks):
                raise ValueError("watermark unsupported by this partition")
            raise NeedInput(day)
        required = [d for d in self.plan if d <= day]
        if any(d not in self._events for d in required):
            if self._terminal or watermark < max(self._watermarks):
                raise ValueError("incomplete input before watermark")
            raise NeedInput(day)
        prefix = max(self._watermarks[watermark], *(self._events[d][0] for d in required))
        if any(w > watermark and i < prefix for w, i in self._watermarks.items()):
            raise ValueError("required event arrived after watermark was superseded")
        offset, original = self._events[day]
        for key in ("schema_version", "event_type", "event_id", "session_id", "run_id", "event_time",
                    "replay_time", "source"):
            if raw[key] != original[key]:
                raise ValueError("altered event")
        ordered = sorted(original["payload"]["observations"], key=lambda row: row["code"])
        if rows != ordered:
            raise ValueError("unexpected assets, order or values")
        return dict(contract=self.contract, run=self.run, day=day, business_digest=_digest(raw),
                    input_offset=prefix, event_offset=offset, input_digest=self._hashes[prefix],
                    watermark_ms=watermark, window_start=start, window_end=start + DAY)
