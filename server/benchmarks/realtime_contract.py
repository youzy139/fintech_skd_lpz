"""Executable design for one isolated input batch, with no broker or commit authority."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from math import isfinite
from struct import pack

from market_core.domain.replay import AssetObservation, ReplayDayInput

from .asset_ticks import partition_for


@dataclass(frozen=True)
class BatchKey:
    session: str
    run: str
    contract: str
    sequence: int
    day: date


@dataclass(frozen=True)
class Quote:
    code: str
    revision: int
    value: float
    # Epoch microseconds, absent for a daily file with no source timestamp.
    source_us: int | None = None

    def canonical(self) -> bytes:
        if type(self.revision) is not int or not 0 < self.revision < 2**63:
            raise ValueError("invalid source revision")
        if type(self.value) is not float or not isfinite(self.value):
            raise ValueError("expected a finite binary64 value")
        stamp = self.source_us
        if stamp is not None and (type(stamp) is not int or not 0 <= stamp < 2**63):
            raise ValueError("invalid source time")
        code = self.code.encode("utf-8")
        return pack(">I", len(code)) + code + pack(">qqd", self.revision, -1 if stamp is None else stamp, self.value)


@dataclass(frozen=True)
class Seal:
    partition: int
    count: int
    digest: str
    last_offset: int | None


class BatchAssembly:
    """Bounded reference reducer. A complete input still has to pass the Flink window."""

    def __init__(self, key: BatchKey, codes: tuple[str, ...], partitions: int, *, max_records: int):
        if not key.session or not key.run or not key.contract or key.sequence < 0:
            raise ValueError("invalid batch identity")
        if not codes or not all(codes) or len(set(codes)) != len(codes):
            raise ValueError("invalid asset universe")
        if partitions <= 0 or max_records <= 0:
            raise ValueError("invalid input limits")
        self.key = key
        self._routing = {code: partition_for(code, partitions) for code in codes}
        self._limit = max_records
        self._seen: list[dict[tuple[str, int], tuple[int, bytes]]] = [{} for _ in range(partitions)]
        self._cutoff_us = -1
        self._latest: dict[str, Quote] = {}
        self._offsets = [-1] * partitions
        self._seals: dict[int, Seal] = {}
        self._failed = False

    def _check(self) -> None:
        if self._failed:
            raise ValueError("batch invalidated")

    def append(self, key: BatchKey, partition: int, offset: int, event: Quote | Seal, *, as_of_us: int) -> None:
        self._check()
        if key != self.key:
            raise ValueError("wrong batch")
        try:
            if type(as_of_us) is not int or as_of_us < 0 or as_of_us < self._cutoff_us:
                raise ValueError("invalid observation cutoff")
            if type(partition) is not int or not 0 <= partition < len(self._seen):
                raise ValueError("unexpected partition")
            if type(offset) is not int or offset <= self._offsets[partition]:
                raise ValueError("partition offset did not advance")
            if isinstance(event, Seal):
                self._seal(partition, event)
            elif isinstance(event, Quote):
                self._quote(partition, offset, event, as_of_us)
            else:
                raise ValueError("unknown record")
            self._cutoff_us = as_of_us
            self._offsets[partition] = offset
        except ValueError:
            self._failed = True
            raise

    def _quote(self, partition: int, offset: int, quote: Quote, as_of_us: int) -> None:
        if partition in self._seals:
            raise ValueError("quote after partition seal")
        if self._routing.get(quote.code) != partition:
            raise ValueError("unknown or misrouted asset")
        raw = quote.canonical()
        if quote.source_us is not None and quote.source_us > as_of_us:
            raise ValueError("future quote")
        seen = self._seen[partition]
        identity = (quote.code, quote.revision)
        if identity in seen:
            if seen[identity][1] != raw:
                raise ValueError("conflicting revision")
            return
        if len(seen) >= self._limit:
            raise ValueError("partition record limit reached")
        seen[identity] = offset, raw
        current = self._latest.get(quote.code)
        if current is None or quote.revision > current.revision:
            self._latest[quote.code] = quote

    def _seal(self, partition: int, seal: Seal) -> None:
        if (type(seal.partition) is not int or type(seal.count) is not int
                or (seal.last_offset is not None and type(seal.last_offset) is not int)):
            raise ValueError("invalid partition seal")
        expected = self._seals.get(partition)
        if expected is None:
            seen = self._seen[partition]
            digest = sha256()
            # Restored maps may enumerate in a different order on the JVM.
            for _, raw in sorted(seen.values()):
                digest.update(raw)
            last = self._offsets[partition] if seen else None
            expected = Seal(partition, len(seen), digest.hexdigest(), last)
        if seal != expected:
            raise ValueError("partition seal mismatch")
        self._seals[partition] = seal

    def snapshot(self) -> ReplayDayInput:
        self._check()
        observations = tuple(
            AssetObservation(code, self.key.day, self._latest[code].value)
            for code in self._routing if code in self._latest
        )
        return ReplayDayInput(self.key.day, observations)

    def assembled(self) -> ReplayDayInput | None:
        self._check()
        if len(self._seals) != len(self._seen):
            return None
        return self.snapshot()
