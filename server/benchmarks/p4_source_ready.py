"""Startup evidence for a fresh isolated partitioned run. No business inputs here."""
from __future__ import annotations

import asyncio
from math import isfinite
from time import perf_counter as clock
from urllib.parse import quote


def valid_config(config):
    return (config.get("source_commit") == "wake" and config.get("isolation") == "process"
            and config.get("limit") == 16 and config.get("max_wait_ms") == 0
            and config.get("kafka_batch") == config.get("burst") == 8
            and config.get("kafka_inflight") == 1 and config.get("interval_ms") == 16
            and all(config.get(k) is True for k in ("prime", "business_commit", "vector", "direct_delivery",
                                                    "source_pipeline", "stagger", "incremental_audit"))
            and not any(config.get(k) for k in ("warmup", "restore", "seal_pipeline", "provisional",
                                                "trace_join", "ready_prefix")))


def _leaders(metadata, expected):
    leaders = {}
    for topic in metadata:
        name = topic["topic"]
        if topic["error_code"] or name not in expected or name in leaders:
            return None
        parts = {}
        for part in topic["partitions"]:
            p, leader = part["partition"], part["leader"]
            if (part["error_code"] or leader < 0 or leader not in part["isr"]
                    or set(part["isr"]) != set(part["replicas"]) or p in parts):
                return None
            parts[p] = leader
        if set(parts) != set(range(expected[name])):
            return None
        leaders[name] = [parts[i] for i in range(len(parts))]
    return leaders if leaders.keys() == expected.keys() else None


async def _broker(client, proof):
    topics = {t: len(client.parts) if k == "in" else 1 for k, t in client.topics.items()}
    polls = 0
    while True:
        polls += 1
        leaders = _leaders(await client.admin.describe_topics(list(topics)), topics)
        if leaders is not None:
            proof.update(leaders={k: leaders[t] for k, t in client.topics.items()},
                         metadata_polls=polls, isr_at=clock())
            return
        await asyncio.sleep(0.05)


async def running_tasks(client, proof):
    path = "/jobs/" + client.job

    async def get(suffix=""):
        return await asyncio.to_thread(client.manager._request_sync, path + suffix)

    polls = 0
    while True:
        polls += 1
        info = await get()
        if info["state"] != "RUNNING":
            raise RuntimeError("job stopped before admission")
        vertices = info["vertices"]
        if vertices and all(v["status"] == "RUNNING" and v["tasks"].get("RUNNING") == v["parallelism"]
                            for v in vertices):
            break
        await asyncio.sleep(0.05)
    vertex, = [v for v in vertices if "partitioned-incremental-aggregate" in v["name"]]
    if vertex["parallelism"] != 1 or not any(v["parallelism"] == 2 for v in vertices):
        raise ValueError("unexpected partitioned job")
    proof.update(tasks_at=clock(), task_polls=polls, running=sum(v["parallelism"] for v in vertices))
    return vertex["id"]


async def _tasks(client, proof):
    vertex = await running_tasks(client, proof)
    path = "/jobs/" + client.job

    async def get(suffix):
        return await asyncio.to_thread(client.manager._request_sync, path + suffix)

    metrics = "/vertices/" + vertex + "/subtasks/0/metrics"
    name = None
    polls = 0
    while True:
        polls += 1
        if name is None:
            ids = [v["id"] for v in await get(metrics) if v["id"].endswith("partitionedSeedsReady")]
            if ids:
                name, = ids
        if name:
            values = await get(metrics + "?get=" + quote(name, safe=""))
            if values:
                row, = values
                count = int(row["value"])
                if row["id"] != name or not 0 <= count <= len(client.parts):
                    raise ValueError("invalid partition seed counter")
                if count == len(client.parts):
                    proof.update(seeds=count, source_polls=polls, seeds_at=clock())
                    return
        await asyncio.sleep(0.1)


def prepare_writer(service, lease):
    """Compile the hot statements inside an unobservable savepoint. No cursor advances."""
    if service.cursor.seq or service.manifest is not None:
        raise ValueError("readiness needs an empty unsealed stream")
    with service._writer(lease.owner, lease.epoch, None) as (db, now, sealed, _):
        if (sealed or service.journal._progress()[0] or db.execute("PRAGMA synchronous").fetchone() != (2,)
                or db.execute("PRAGMA journal_mode").fetchone() != ("wal",)):
            raise ValueError("unexpected writer durability or progress")
        db.execute("SAVEPOINT bootstrap")
        db.execute("INSERT INTO previews VALUES(?,?,?,?,?)", (1, service.seed["day"], "bootstrap", 1, b""))
        db.execute("INSERT INTO service_checks VALUES(?,?)", (1, b""))
        db.execute("INSERT INTO decision_outbox VALUES(?,?,?,?,?,?)", (1, "bootstrap", lease.epoch, 0, 1, b""))
        db.execute("ROLLBACK TO bootstrap")
        db.execute("RELEASE bootstrap")
        if any(db.execute("SELECT 1 FROM " + table + " LIMIT 1").fetchone()
               for table in ("previews", "service_checks", "decision_outbox")):
            raise ValueError("nonempty writer after initialization")
        # Only a real lease renewal survives the transaction.
        db.execute("UPDATE service_state SET expires=? WHERE id=1", (now + service.lease_ttl_ms,))
    return lease.epoch


async def admit(client, service, stage, base, warm_readers):
    if client.targets != dict.fromkeys(client.parts, 1) or client.read != client.targets or client.positions:
        raise ValueError("only freshly primed seeds may enter admission")
    proof = stage["admission"] = {"start": clock()}
    async with asyncio.timeout(30):
        async with asyncio.TaskGroup() as group:
            group.create_task(_broker(client, proof))
            group.create_task(_tasks(client, proof))
            epoch = await service.lane.call(service._call, "prepare")
            if epoch != stage["epoch"]:
                raise ValueError("unexpected writer term")
            proof.update(writer_at=clock(), writer_epoch=epoch)
            await asyncio.to_thread(warm_readers, base, client.run, stage)
            proof.update(readers_at=clock())
    proof["ready_at"] = clock()


def valid_proof(phase):
    proof = phase.get("admission")
    if not isinstance(proof, dict) or any(k.startswith("seed_ready_") for k in phase):
        return False
    times = ("start", "isr_at", "tasks_at", "seeds_at", "writer_at", "readers_at", "ready_at", "sockets_at")
    stamps = [proof.get(k) for k in times] + [phase.get("send_epoch"), phase.get("seed_prime_at")]
    if not all(type(t) in (float, int) and isfinite(t) and t >= 0 for t in stamps):
        return False
    leaders = proof.get("leaders")
    return (phase["seed_prime_at"] <= proof["start"] <= min(stamps[1:6])
            and max(stamps[1:6]) <= proof["ready_at"] <= proof["sockets_at"] <= phase["send_epoch"]
            and proof["tasks_at"] <= proof["seeds_at"] and proof["writer_at"] <= proof["readers_at"]
            and all(type(proof.get(k)) is int and proof[k] > 0
                    for k in ("writer_epoch", "running", "seeds", "metadata_polls", "task_polls", "source_polls"))
            and proof["seeds"] == 7 and proof["running"] >= 3 and proof["writer_epoch"] == phase.get("epoch")
            and isinstance(leaders, dict) and set(leaders) == {"in", "out", "preview"}
            and all(isinstance(v, list) and len(v) == (7 if k == "in" else 1)
                    and all(type(leader) is int and leader >= 0 for leader in v) for k, v in leaders.items()))
