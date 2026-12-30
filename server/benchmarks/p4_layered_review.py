"""Offline comparison on a real close panel with simulated timing and positions."""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from copy import deepcopy
from datetime import date, datetime, timezone
from hashlib import sha256
from itertools import islice
import json
import multiprocessing
import os
from pathlib import Path
from time import process_time
from uuid import uuid4

from app.services.replay import ReplayDataCatalog
from market_core.ingestion.assets import AssetRepository
from .p4_layered import Experiment, Policy, Versions
from .preview_commit import _append
from .preview_stream import _encode


def _verify(path, exp):
    return os.getpid(), Versions.audit(path, exp)


class _AlertStream:
    """A repeated rule at a later revision is a different model observation."""

    def __init__(self):
        self.counts = Counter()
        self.digest = sha256()
        self.active = []
        self.edges = Counter()
        self.edge_digest = sha256()
        self.first_edges = []

    def add(self, quote, model, alerts, *, recorded_edges=None):
        identity = [quote["run_id"], quote["day"], quote["seq"], quote["code"], quote["revision"], model]
        for ordinal, alert in enumerate(alerts):
            self.counts[alert["rule"]] += 1
            self.digest.update(_encode([*identity, ordinal, alert]) + b"\n")
        # Also report observed rule transitions separately from repeated hits.
        active = [(alert["rule"], alert["rule_version"]) for alert in alerts]
        expected_edges = []
        for edge, before, after in (("clear", self.active, active), ("enter", active, self.active)):
            for rule, version in before:
                if (rule, version) in after:
                    continue
                expected_edges.append([edge, rule, version])
                self.edges[edge] += 1
                self.edge_digest.update(_encode([*identity, edge, rule, version]) + b"\n")
                if len(self.first_edges) < 8:
                    self.first_edges.append(dict(seq=quote["seq"], edge=edge, rule=rule))
        if recorded_edges is not None and expected_edges != recorded_edges:
            raise ValueError("recorded risk transitions disagree with observations")
        self.active = active

    def report(self):
        edges = dict(entered=self.edges["enter"], cleared=self.edges["clear"],
                     ordered_sha256=self.edge_digest.hexdigest(), first=self.first_edges)
        return dict(count=self.counts.total(), rules=dict(self.counts), ordered_sha256=self.digest.hexdigest(),
                    transitions=edges)


def compare(exp, db):
    """Quantify lost intraversion signals using every scalar snapshot as control."""
    reference, arrived = deepcopy(exp.engine), {}
    quotes = iter(exp.plan)
    changed = alert_changes = missing = endpoints = 0
    scalar, published = _AlertStream(), _AlertStream()
    observed = _AlertStream()
    receipts = iter(db.execute("SELECT seq,body FROM event_ledger ORDER BY seq")
                    if exp.policy.event_ledger else ())
    omitted_examples = []
    risk_cuts = 0
    for end, manifest, result in db.execute("SELECT stop,manifest,result FROM cuts ORDER BY stop"):
        risk_cuts += json.loads(manifest)["reason"] == "risk"
        version = json.loads(result)
        actual_rules = {alert["rule"] for alert in version["alerts"]}
        for quote in quotes:
            ref = reference.preview(_append(arrived, quote))
            if not ref.state:
                raise ValueError("scalar control has no state")
            scalar.add(quote, ref.model_version, ref.alerts)
            if exp.policy.event_ledger or quote["seq"] == end:
                expected = _encode(dict(features=ref.features, state=ref.state, alerts=ref.alerts,
                                        model_version=ref.model_version))
            if exp.policy.event_ledger:
                saved = next(receipts, None)
                if not saved or saved[0] != quote["seq"]:
                    raise ValueError("risk observation gap")
                body = json.loads(saved[1])
                if (_encode(body["quote"]) != _encode(quote) or body["model_version"] != ref.model_version
                        or body["model_sha256"] != sha256(expected).hexdigest()
                        or not isinstance(body["transitions"], list)):
                    raise ValueError("risk observation identity changed")
                observed.add(body["quote"], body["model_version"], body["alerts"],
                             recorded_edges=body["transitions"])
            if quote["seq"] == end:
                if expected != result:
                    raise ValueError("version disagrees with scalar endpoint")
                published.add(quote, version["model_version"], version["alerts"])
                endpoints += 1
                break
            # Even an identical rule at a later endpoint cannot recover this event.
            if ref.alerts and len(omitted_examples) < 8:
                omitted_examples.append(dict(seq=quote["seq"], code=quote["code"], revision=quote["revision"],
                                             rules=[item["rule"] for item in ref.alerts], endpoint=end))
            rules = {alert["rule"] for alert in ref.alerts}
            changed += ref.state["label"] != version["state"]["label"]
            alert_changes += rules != actual_rules
            missing += bool(rules - actual_rules)
        else:
            raise ValueError("unreachable version endpoint")
    if next(quotes, None):
        raise ValueError("uncovered source suffix")
    if next(receipts, None):
        raise ValueError("extra risk observation")
    signals = dict(db.execute("SELECT kind,COUNT(*) FROM risk_events GROUP BY kind")) if exp.policy.risk_escape else {}
    control, emitted = scalar.report(), published.report()
    # Keep endpoint-only metrics comparable to earlier experiments even in ledger mode.
    actual = observed.report() if exp.policy.event_ledger else emitted
    hits_match = all(control[k] == actual[k] for k in ("count", "rules", "ordered_sha256"))
    edges_match = control["transitions"] == actual["transitions"]
    if exp.policy.event_ledger and not (hits_match and edges_match):
        raise ValueError("risk ledger differs from scalar control")
    return dict(endpoints=endpoints, endpoints_match=True,
                risk_source="event_ledger" if exp.policy.event_ledger else "published_versions",
                actual_alerts=actual, risk_hits_match=hits_match, risk_transitions_match=edges_match,
                risk_complete=hits_match and edges_match,
                label_differences=changed, rule_set_differences=alert_changes,
                rows_with_omitted_rules=missing, risk_events=signals, risk_cuts=risk_cuts,
                scalar_alerts=control, published_alerts=emitted, events_match=control == emitted,
                transitions_match=control["transitions"] == emitted["transitions"],
                omitted_alerts=control["count"] - emitted["count"], omitted_examples=omitted_examples)


def review(path, exp):
    records = exp.records()
    now = 0
    start = process_time()
    with closing(Versions(path, exp, create=True)) as ledger:
        size = min(8, exp.policy.max_rows)
        while group := list(islice(records, size)):
            ledger.accept(group, now)
            while ledger.publish_one() is not None:
                pass
            now += 16
        writer_cpu = process_time() - start
        start = process_time()
        control = compare(exp, ledger.db)
        if ledger.model_calls != (len(exp.plan) if exp.policy.event_ledger else control["endpoints"]):
            raise ValueError("unexpected writer model call count")
        scalar_cpu = process_time() - start
    with ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("spawn")) as pool:
        pid, proof = pool.submit(_verify, path, exp).result(timeout=120)
    if pid == os.getpid() or control["endpoints"] != proof["versions"]:
        raise ValueError("audit worker mismatch")
    return dict(day=str(exp.engine.day), inputs_per_burst=size, simulated_interval_ms=16,
                risk_escape=exp.policy.risk_escape, move_threshold=exp.policy.move_threshold,
                period_ms=exp.policy.period_ms, writer_cpu_s=writer_cpu, writer_model_calls=ledger.model_calls,
                scalar_comparison_cpu_s=scalar_cpu, audit_pid=pid, **control, **proof)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", default=256, type=int)
    parser.add_argument("--period-ms", default=200, type=int)
    parser.add_argument("--risk-escape", action="store_true",
                        help="Also run the risk-triggered policy against the same single-day source")
    parser.add_argument("--event-ledger", action="store_true",
                        help="Compare both prior policies and a per-revision risk ledger with scalar fallback")
    parser.add_argument("--data", type=Path, default=Path("competition-data"))
    args = parser.parse_args()
    server = Path(__file__).resolve().parents[1]
    root = server / "data" / ("layered-" + uuid4().hex)
    root.mkdir(exist_ok=False)
    print(root, flush=True)
    report = dict(complete=False, start=datetime.now(timezone.utc).isoformat(), pid=os.getpid(),
                  scope="offline-version-protocol-simulated-positions", days=[])
    try:
        config = json.loads((server / "config.example.json").read_text(encoding="utf-8"))
        repo = AssetRepository(args.data)
        catalog = ReplayDataCatalog([repo.load(m) for m in repo.catalog()])
        for day in (date(2020, 4, 15), date(2020, 4, 16)):
            run = uuid4().hex
            variants = ["periodic"]
            if args.risk_escape or args.event_ledger:
                variants.append("risk")
            if args.event_ledger:
                variants.append("ledger")
            for variant in variants:
                policy = Policy(period_ms=args.period_ms, risk_escape=variant != "periodic",
                                event_ledger=variant == "ledger")
                exp = Experiment(catalog, config, day, run, args.rows, policy)
                suffix = "" if variant == "periodic" else "-" + variant
                result = review(root / f"{day}{suffix}.sqlite", exp)
                if policy.risk_escape and result["scalar_alerts"] != report["days"][-1]["scalar_alerts"]:
                    raise ValueError("paired scalar controls disagree")
                report["days"].append(result)
        report["all_alerts_match"] = all(item["events_match"] for item in report["days"])
        report["all_endpoints_match"] = all(item["endpoints_match"] for item in report["days"])
        if args.event_ledger:
            ledgers = [item for item in report["days"] if item["risk_source"] == "event_ledger"]
            report["all_ledgers_match"] = len(ledgers) == 2 and all(item["risk_complete"] for item in ledgers)
        report["complete"] = True
    except BaseException as error:
        report["error"] = type(error).__name__
        raise
    finally:
        report["end"] = datetime.now(timezone.utc).isoformat()
        with (root / "report.json").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, allow_nan=False)
        print(json.dumps(report, allow_nan=False), flush=True)


if __name__ == "__main__":
    main()
