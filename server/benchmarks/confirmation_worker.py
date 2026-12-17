"""Independent read-committed receipt writer for the isolated resident benchmark."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import re
import signal

from aiokafka import AIOKafkaConsumer, TopicPartition

from .confirmation_store import Ledger


def load_runs(directory: Path, *, allow_journal=False) -> dict:
    parent = directory.parent
    mounted = allow_journal and parent == Path("/journal") and parent.is_mount()
    if (not directory.is_absolute() or directory != directory.resolve(strict=True)
            or (parent != Path("/results") and not mounted) or not re.fullmatch(r"txn-[a-f0-9]{32}", directory.name)):
        raise ValueError("expected an isolated resident benchmark directory")
    manifest = directory / "runs.json"
    if (manifest.is_symlink() or (directory / "contract.txt").is_symlink()
            or any(p.is_symlink() for p in directory.glob("*.sqlite*"))):
        raise ValueError("benchmark manifest and ledger must be local files")
    runs = json.loads(manifest.read_text(encoding="utf-8"))
    if not isinstance(runs, dict) or len(runs) != 2 or not all(re.fullmatch("[a-f0-9]{32}", key) for key in runs):
        raise ValueError("expected two isolated run IDs")
    return runs


def emit(**message):
    print(json.dumps(message, allow_nan=False), flush=True)


def exit_before_commit():
    os._exit(81)


async def consume(consumer, ledger, runs, stop, crash):
    partitions = {TopicPartition(f"marketlens.resident.{run}.{kind}", 0): (run, kind)
                  for run in runs for kind in ("out", "candidate")}
    starts = await consumer.beginning_offsets(list(partitions))
    ends = await consumer.end_offsets(list(partitions))
    # Assign and seek without yielding. The background fetcher has no reset policy.
    consumer.assign(list(partitions))
    for partition, (run, kind) in partitions.items():
        cursor = ledger.position(run, kind)
        if not starts[partition] <= cursor <= ends[partition]:
            raise ValueError(f"ledger cursor {cursor} outside retained range for {partition.topic}")
        # Kafka control records can leave gaps. Only actual message offsets advance the ledger.
        consumer.seek(partition, cursor)
    for receipt in ledger.receipts():
        emit(receipt=receipt, replayed=True)
    emit(ready=True)
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=100)
        for partition, messages in batches.items():
            run, kind = partitions[partition]
            for message in messages:
                before = exit_before_commit if kind == "out" and crash == "before" else None
                receipt = ledger.record(run, kind, message.offset, message.value, before_commit=before)
                if kind == "out" and crash == "after":
                    os._exit(82)
                emit(receipt=receipt, replayed=False)


async def main(directory: Path, crash: str | None):
    runs = load_runs(directory)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stop.set)
    ledger = Ledger(directory / "ledger.sqlite", runs)
    try:
        consumer = AIOKafkaConsumer(bootstrap_servers="kafka:9092", group_id=None, enable_auto_commit=False,
                                    isolation_level="read_committed", auto_offset_reset="none", fetch_max_wait_ms=25)
        try:
            await consumer.start()
            await consume(consumer, ledger, runs, stop, crash)
        finally:
            await consumer.stop()
    finally:
        ledger.close()
        loop.remove_signal_handler(signal.SIGTERM)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--crash", choices=("before", "after"))
    args = parser.parse_args()
    asyncio.run(main(args.directory, args.crash))
