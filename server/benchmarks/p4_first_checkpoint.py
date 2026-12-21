"""Deployment evidence for the first native checkpoint in an isolated P4 job."""
from __future__ import annotations

import asyncio
from pathlib import Path
from time import time_ns
from uuid import uuid4


GATE = Path("/opt/flink/checkpoints/p4-deployment")


def prepare(stage, mode):
    token = uuid4().hex
    directory = GATE / token
    directory.mkdir()
    directory.chmod(0o777)  # SourceReader and driver are different UIDs on this private volume.
    stage["first_checkpoint_deployment"] = dict(mode=mode, token=token)
    return token


def reader_readiness(directory, count, expected):
    readers = []
    covered = {}
    for index in range(count):
        try:
            at, *lines = (directory / f"reader-{index}").read_text(encoding="utf-8").splitlines()
        except FileNotFoundError:
            return None
        offsets = {}
        for line in lines:
            fields = line.split()
            if len(fields) == 3:
                topic, partition, raw_offset = fields
                part, offset = f"{topic}:{int(partition)}", int(raw_offset)
            else:
                part, offset = map(int, fields)
            if isinstance(part, int) and part not in expected:
                candidates = [key for key in expected if isinstance(key, str) and key.endswith(f":{part}")]
                if len(candidates) == 1:
                    part = candidates[0]
            if part in covered or part in offsets or expected.get(part) != offset:
                raise ValueError("Unexpected or duplicate initial SourceReader offset")
            offsets[part] = offset
        if not offsets or int(at) <= 0:
            raise ValueError("Empty SourceReader readiness")
        covered.update(offsets)
        readers.append(dict(subtask=index, ready_ms=int(at), offsets=offsets))
    return readers if covered == expected else None


def healthy_topics(metadata, expected):
    return {topic["topic"] for topic in metadata} == expected.keys() and all(
        not topic["error_code"]
        and {part["partition"] for part in topic["partitions"]} == set(range(expected[topic["topic"]]))
        and all(
            not part["error_code"] and part["leader"] >= 0
            and part["leader"] in part["isr"] and set(part["isr"]) == set(part["replicas"])
            and not part.get("offline_replicas")
            for part in topic["partitions"]
        )
        for topic in metadata
    )


async def _rest(client, suffix=""):
    return await asyncio.to_thread(client.manager._request_sync, f"/jobs/{client.job}{suffix}")


async def _vertices(client, details):
    vertices = details["vertices"]
    if (details["state"] in {"FAILED", "CANCELED", "FINISHED", "RESTARTING", "FAILING"}
            or details["timestamps"].get("RESTARTING", 0)):
        raise RuntimeError(f"Job changed state during deployment: {details['state']}")
    if (details["state"] != "RUNNING" or not vertices
            or any(v["tasks"]["RUNNING"] != v["parallelism"] for v in vertices)):
        return None
    evidence = await asyncio.gather(*(
        _rest(client, f"/vertices/{vertex['id']}/subtasktimes") for vertex in vertices
    ))
    for vertex, times in zip(vertices, evidence, strict=True):
        subtasks = times["subtasks"]
        if (len(subtasks) != vertex["parallelism"]
                or any(row["timestamps"]["RUNNING"] <= 0 for row in subtasks)):
            return None
    return evidence


def _checkpoints(state):
    if state["counts"]["failed"]:
        raise RuntimeError("Checkpoint failed during deployment")
    return sorted((entry for entry in state["history"] if not entry["is_savepoint"]), key=lambda e: e["id"])


async def observe(client, stage, expected, cohort):
    """Wait for every job in the cohort, then release native checkpoint scheduling."""
    proof = stage["first_checkpoint_deployment"]
    topics = {client.topics["in"]: len(client.parts), client.topics["preview"]: 1, client.topics["out"]: 1}
    expected = {f"{client.topics['in']}:{part}": offset for part, offset in expected.items()}
    if (diagnostic := getattr(client, "diagnostic", None)) is not None:
        topics.update({diagnostic.topics["in"]: len(diagnostic.parts), diagnostic.topics["preview"]: 1,
                       diagnostic.topics["out"]: 1})
        expected.update({f"{diagnostic.topics['in']}:{part}": 0 for part in diagnostic.parts})
    base = GATE / proof["token"]
    async with asyncio.timeout(90):
        while True:
            details = await _rest(client)
            proof["last_job_state"] = details["state"]
            proof["last_vertex_states"] = {v["name"]: v["status"] for v in details["vertices"]}
            vertices = await _vertices(client, details)
            readers = reader_readiness(base, 2, expected)
            if vertices and readers:
                metadata = await client.admin.describe_topics(list(topics))
                proof["kafka"] = metadata
                if healthy_topics(metadata, topics):
                    break
            await asyncio.sleep(0.20)
        proof.update(job_running_ms=details["timestamps"]["RUNNING"], vertices=vertices, readers=readers)
        proof["slowest_sink_running_ms"] = max(
            task["timestamps"]["RUNNING"] for vertex in vertices if "Sink" in vertex["name"]
            for task in vertex["subtasks"]
        )
        proof["all_evidence_ms"] = time_ns() // 1_000_000
        await cohort.wait()
        current = await _rest(client)
        if (await _vertices(client, current) is None
                or current["timestamps"]["RUNNING"] != proof["job_running_ms"]):
            raise RuntimeError("Execution changed before deployment gate release")
        config = await _rest(client, "/checkpoints/config")
        proof["checkpoint_config"] = config
        if config["interval"] != 5000 or config["tolerable_failed_checkpoints"] != 0:
            raise RuntimeError("Unexpected checkpoint interval or failure tolerance")
        before = await _rest(client, "/checkpoints")
        proof["before_release"] = before
        if _checkpoints(before):
            raise RuntimeError("Checkpoint triggered before deployment gate release")
        proof["release_ms"] = time_ns() // 1_000_000
        with (GATE / "released" / client.job).open("x", encoding="utf-8") as ticket:
            ticket.write(proof["token"])
        while True:
            state = await _rest(client, "/checkpoints")
            proof["last_checkpoint_state"] = state
            history = _checkpoints(state)
            if history:
                first = history[0]
                proof["first"] = first
                if first["trigger_timestamp"] < proof["release_ms"]:
                    raise RuntimeError("First Checkpoint predates deployment release")
                if first["status"] == "COMPLETED":
                    if first["num_acknowledged_subtasks"] != sum(len(v["subtasks"]) for v in vertices):
                        raise RuntimeError("Initial Checkpoint missing subtask acknowledgements")
                    return
            await asyncio.sleep(0.20)
