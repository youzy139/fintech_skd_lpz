"""One isolated market's 16-record first-execution probe per live benchmark lane."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path
from time import perf_counter as clock
from uuid import uuid4

import pandas as pd

from app.services.replay import ReplayDataCatalog
from .p4_gateway import Stream
from .p4_incremental_audit import IncrementalAudit
from .p4_partitioned import Partitioned, workload
from .p4_samples import SampleStore
from .p4_spool import Spool
from .preview_commit import _verify_prefix
from .preview_stream import _encode, prepare
from .realtime_features import check_drained


ROWS = 16


def diagnostic_plan(catalog, config, day):
    # The day under test never supplies an observed price to the diagnostic catalog.
    # Keep the historic market shape and ordering under a disjoint asset namespace.
    history = []
    cutoff = pd.Timestamp(day)
    for asset in catalog.series:
        frame = asset.frame[asset.frame["date"] < cutoff].copy()
        if frame.empty:
            continue
        sample = frame.iloc[[-1]].copy()
        sample["date"] = cutoff
        sample["value"] = sample["value"] * 1.0001
        history.append(replace(asset, meta=replace(asset.meta, code="diag." + asset.meta.code),
                               frame=pd.concat([frame, sample], ignore_index=True)))
    private = ReplayDataCatalog(history)
    run = "d1a6" + uuid4().hex[4:]
    seed, raw, engine = prepare(private, config, day, run)
    seed["partitions"] = list(range(7))
    if len(raw) < ROWS:
        raise ValueError("diagnostic market requires sixteen assets")
    quotes = [dict(quote, event_type="diagnostic", event_id=f"{run}:{quote['seq']}")
              for quote in workload(raw[:ROWS], ROWS)]
    version = private.input_version(day - timedelta(days=1))
    contract = sha256(_encode([seed, version, config["model"], config["alerts"]])).hexdigest()
    return seed, quotes, engine, contract


class _Model:
    def __init__(self, service, seed):
        self.service, self.seed = service, seed
        self.fallback_count = 0

    async def infer(self, inputs):
        facts, begin, end, self.fallback_count = await self.service.infer_diagnostic(
            inputs, self.seed["run_id"], self.seed["day"])
        return facts, begin, end


class DiagnosticProbe:
    def __init__(self, plan, config, business_client, root, lane, stage):
        self.seed, self.quotes, self.engine, self.contract = plan
        self.reference = deepcopy(self.engine)
        self.config, self.root, self.lane, self.stage = config, root, lane, stage
        self.run = self.seed["run_id"]
        self.path = Path("/journal") / f"{self.run}.sqlite"
        self.client = Partitioned(self.seed, config.buffer_ms)
        self.business_client = business_client
        business_client.diagnostic = self.client
        business_client.manager.settings["diagnostic_run"] = self.run
        stage.update(run=self.run, mode=config.diagnostic_probe, contract=self.contract,
                     topics=self.client.topics.copy(), planned=ROWS if config.diagnostic_probe == "probe" else 0)
        self.latest = None

    async def open(self, stack):
        await self.client.open(stack, split=self.config.source_pipeline, shared=self.business_client)
        self.spool = stack.enter_context(Spool(self.client.parts))
        self.client.audit, self.client.positions = self.spool.audit, self.spool.positions

    def writer_args(self):
        return self.path, self.contract, self.seed, self.quotes

    async def exercise(self, service, streams, model, policy, barrier):
        from .p4_realtime import STAGES, audit_stream

        stage, client = self.stage, self.client
        lease = service.lease
        stage.update(epoch=lease.epoch, phase_start=clock())
        rows = await service.lane.call(service.prefix)
        prefix = _verify_prefix(self.reference, self.seed, [], rows)
        auditor = IncrementalAudit(self.root, self.config.base_url, self.contract, self.reference, self.seed,
                                   self.quotes, 0, ROWS, stage, lane=self.lane, runs=self.config.runs,
                                   audit_cache=self.config.audit_cache, delta=self.config.audit_delta)
        with SampleStore(ROWS) as samples:
            stream = streams[self.run] = Stream(client, service, lease, policy, self.quotes, samples, 0, ROWS,
                                               prefix, _Model(model, self.seed), self.config,
                                               lane=self.lane, spool=self.spool)
            stream.diagnostic = True
            stream.credit_trace = stage["first_credit"] = dict(mode="diagnostic")
            complete = False
            try:
                async with (asyncio.timeout(40), auditor.running() as online,
                            client.fetching(self.config.fetch)):
                    stream.online_audit = online
                    with (self.root / f"{self.run}.jsonl").open("x", buffering=1) as trace:
                        await stream.exchange(self.config.base_url, barrier, stage, trace)
                    stream.finish_samples()
                    if stream.released != ROWS or any(r["batch"] != ROWS for r in samples.rows()):
                        raise ValueError("diagnostic batch or both client acknowledgements incomplete")
                    await client.verify_source()
                    online.mark_seal()
                    proof = await online.drain()
                    digest, _, _ = await asyncio.to_thread(
                        audit_stream, self.config.base_url, service, self.spool, self.reference,
                        self.seed, self.quotes, ROWS, stage, None, self.config.audit, proof)
                    if stage.get("audit_digest") != digest or proof["digest"] != digest:
                        raise ValueError("diagnostic audit proof differs from persisted rows")
                    rows = await service.lane.call(service.prefix)
                    if len(rows) != ROWS:
                        raise ValueError("diagnostic durable receipt is incomplete")
                    self.latest = rows[-1]["features"]
                    stage.update(acknowledged_at=clock(), matched=ROWS, result_sha256=digest,
                                 model_pid=model.process.pid)
                    complete = True
            finally:
                streams.pop(self.run, None)
                stage["sample_archive"] = samples.archive(
                    self.root / f"{self.run}.diagnostic.samples.jsonl", STAGES, complete=complete, batch_limit=ROWS)
                exact = {
                    "run": self.run, "event_type": "diagnostic",
                    "source": {part: [(None if key is None else key.hex(), raw.decode())
                                      for key, raw in client.audit[part]] for part in client.parts},
                    "quick": [json.loads(raw) for raw in self.spool.preview],
                    "transactional": [json.loads(raw) for raw in self.spool.committed],
                }
                (self.root / f"{self.run}.diagnostic-source.json").write_bytes(_encode(exact))

    async def seal(self):
        # Seal after the timed business window. The per-record transactional copies
        # and the independent audit have already completed before admission.
        if self.latest is None:
            await self.client.verify_source()
            return
        client = self.client
        await client.seal(self.stage, None)
        async with asyncio.timeout(30):
            quick, settled = await asyncio.gather(*(client.consumer.getone(p) for p in client.outputs))
        if quick.value != settled.value or quick.offset != ROWS or settled.offset < ROWS:
            raise ValueError("diagnostic transaction seal differs from its fast seal")
        self.stage["seal"] = client.marker(settled.value, self.latest, False)
        await client.verify_source()
        offsets = await client.admin.list_consumer_group_offsets(client.input_group)
        self.stage["input_committed"] = {tp.partition: offsets[tp].offset for tp in client.inputs}
        if self.stage["input_committed"] != client.targets:
            raise ValueError("diagnostic seal has no committed input position")
        source = await check_drained(client.source_consumer, client.inputs)
        outputs = await check_drained(client.consumer, client.outputs)
        self.stage["tails"] = source | outputs
