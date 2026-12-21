from contextlib import closing
import json
import math
import sqlite3

import pytest

from benchmarks.p4_layered import Experiment, Policy, Versions, _AssetRisk
from benchmarks.p4_layered_review import compare
from test_incremental_engine import SETTINGS, _catalog
from test_replay import ALERT_SETTINGS


@pytest.fixture(scope="module")
def experiment():
    catalog = _catalog()
    return Experiment(catalog, dict(model=SETTINGS, alerts=ALERT_SETTINGS), catalog.dates[158],
                      "b" * 32, 14, Policy(max_rows=4, max_pending=8))


@pytest.mark.parametrize("kwargs", [
    {"period_ms": 199}, {"period_ms": 501}, {"max_rows": True}, {"max_rows": 0},
    {"max_rows": 5, "max_pending": 4}, {"move_threshold": math.nan}, {"risk_escape": 1},
    {"event_ledger": True}, {"risk_escape": True, "event_ledger": 1},
])
def test_invalid_policy(kwargs):
    with pytest.raises(ValueError):
        Policy(**kwargs)


def test_each_version_equals_the_full_scalar_endpoint_and_every_input_is_audited(tmp_path, experiment):
    path, exp = tmp_path / "day.sqlite", experiment
    rows = list(exp.records())
    with closing(Versions(path, exp, create=True)) as ledger:
        assert ledger.db.execute("PRAGMA synchronous").fetchone() == (2,)
        assert ledger.accept(rows[:2], 0) == 2
        # The simulated event times arrive out of order within this burst.
        assert rows[0][0]["event_time"] > rows[1][0]["event_time"]
        assert ledger.accept(rows[:2], 199) == 0
        assert ledger.publish_one() is None
        assert ledger.accept(rows[2:6], 200) == 4
        assert ledger.accept(rows[6:8], 205) == 2
        with pytest.raises(BufferError):
            ledger.accept(rows[8:9], 206)
        early = ledger.publish_one()
        assert (early["first"], early["end"], early["reason"]) == (1, 2, "deadline")
        assert len(early["assets"]) == len(early["dirty"]) == 2
        assert sum(early["offsets"]) == 2
        assert early["result"]["state"]["trained_through"] < str(exp.engine.day)
        assert ledger.publish_one()["reason"] == "capacity"
        ledger.accept([], 405)
        assert ledger.publish_one()["end"] == 8
        ledger.accept(rows[8:12], 406)
        ledger.accept(rows[12:], 407)
        assert ledger.publish_one()["end"] == 12
        last = ledger.publish_one()
        assert last["reason"] == "end" and last["end"] == 14
        assert ledger.publish_one() is None
        assert ledger.accept(rows[:1], 408) == 0
        assert compare(exp, ledger.db)["endpoints"] == 5
        assert exp.engine._model._train is None
        proof = Versions.audit(path, exp)
        assert proof["inputs"] == 14 and proof["versions"] == 5
        assert sum(proof["offsets"]) == 14 and 0 in proof["offsets"]
        assert last["chain"] == proof["chain"]


def test_crash_pending_cuts_restore_exact_inputs_and_fence_old_coordinator(tmp_path, experiment):
    path, exp = tmp_path / "recover.sqlite", experiment
    data = list(exp.records())
    with closing(Versions(path, exp, create=True)) as first:
        first.accept(data[:4], 0)
        first.publish_one()
        first.accept(data[4:8], 10)
        first.accept(data[8:10], 20)
        with pytest.raises(ValueError, match="incomplete"):
            Versions.audit(path, exp)
        with closing(Versions(path, exp, create=False)) as second:
            with pytest.raises(RuntimeError, match="superseded"):
                first.accept(data[10:11], 21)
            with pytest.raises(RuntimeError, match="superseded"):
                first.publish_one()
            assert second.accept(data[6:10], 22) == 0
            assert second.publish_one()["end"] == 8
            second.accept(data[10:14], 250)
            assert second.publish_one()["end"] == 10
            assert second.publish_one()["end"] == 14
            assert compare(exp, second.db)["endpoints"] == 4
    with closing(Versions(path, exp, create=False)) as restored:
        assert restored.publish_one() is None
        assert Versions.audit(path, exp)["inputs"] == 14
    with pytest.raises(FileExistsError):
        Versions(path, exp, create=True)


def _shocks(moves, count, risk_escape, *, event_ledger=False):
    catalog = _catalog()
    day = catalog.dates[155]
    for asset in catalog.series:
        if asset.meta.code in moves:
            prices = asset.frame
            prior = prices.loc[prices.date.dt.date < day, "value"].iloc[-1]
            prices.loc[prices.date.dt.date == day, "value"] = prior * math.exp(moves[asset.meta.code])
    return Experiment(catalog, dict(model=SETTINGS, alerts=ALERT_SETTINGS), day, "d" * 32, count,
                      Policy(risk_escape=risk_escape, event_ledger=event_ledger))


def test_identical_version_endpoint_can_still_omit_transient_regime_alerts(tmp_path):
    # Opposite synthetic shocks cancel within one processing-time interval.
    moves = {"A": 0.035, "B": -0.035, "C": 0.0}
    exp = _shocks(moves, 3, False)
    path = tmp_path / "transient.sqlite"
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.accept(list(exp.records()), 0)
        assert ledger.publish_one()["result"]["alerts"] == []
        assert Versions.audit(path, exp)["versions"] == 1
        control = compare(exp, ledger.db)
        assert control["rows_with_omitted_rules"] == 2
        assert control["label_differences"] == 2
        assert control["omitted_alerts"] == 2
        assert [event["seq"] for event in control["omitted_examples"]] == [1, 2]
        assert not control["transitions_match"]
    exp = _shocks(moves, 3, True)
    path = tmp_path / "escaped.sqlite"
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.accept(list(exp.records()), 0)
        assert [ledger.publish_one()["end"] for _ in range(3)] == [1, 2, 3]
        assert Versions.audit(path, exp)["versions"] == 3
        report = compare(exp, ledger.db)
        assert report["risk_events"] == {"THRESHOLD_ENTER": 2, "COVERAGE_CHANGE": 3}
        assert report["published_alerts"] == control["scalar_alerts"]
        assert report["published_alerts"]["rules"] == {"REGIME_CHANGE": 2}
        assert report["events_match"] and report["transitions_match"] and not report["omitted_alerts"]
        assert report["published_alerts"]["transitions"]["first"] == [
            {"seq": 1, "edge": "enter", "rule": "REGIME_CHANGE"},
            {"seq": 3, "edge": "clear", "rule": "REGIME_CHANGE"},
        ]


def test_small_sign_preserving_revisions_can_cross_model_boundary(tmp_path):
    # Each second revision is only -0.04%, the third restores the original price.
    exp = _shocks(dict.fromkeys("ABC", 0.0108), 9, True)
    path = tmp_path / "boundary.sqlite"
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.accept(list(exp.records()), 0)
        assert [ledger.publish_one()["end"] for _ in range(4)] == [1, 2, 3, 9]
        assert Versions.audit(path, exp)["versions"] == 4
        report = compare(exp, ledger.db)
        assert report["risk_events"] == {"COVERAGE_CHANGE": 3}
        assert not report["events_match"] and report["omitted_alerts"] == 5
        assert [event["seq"] for event in report["omitted_examples"]] == [4, 5, 6, 7, 8]
        assert report["scalar_alerts"]["rules"] == {"REGIME_CHANGE": 7}
        assert report["published_alerts"]["rules"] == {"REGIME_CHANGE": 2}
        assert not report["transitions_match"]
        assert [e["seq"] for e in report["scalar_alerts"]["transitions"]["first"]] == [1, 3, 4, 9]
        assert [e["seq"] for e in report["published_alerts"]["transitions"]["first"]] == [1, 3]


def test_continuous_alert_hits_are_not_distinct_rule_transitions(tmp_path):
    exp = _shocks(dict.fromkeys("ABC", 0.002), 9, True)
    with closing(Versions(tmp_path / "steady.sqlite", exp, create=True)) as ledger:
        ledger.accept(list(exp.records()), 0)
        while ledger.publish_one() is not None:
            pass
        report = compare(exp, ledger.db)
        assert report["rows_with_omitted_rules"] == 0
        assert report["omitted_alerts"] == 5 and not report["events_match"]
        assert report["transitions_match"]
        assert report["scalar_alerts"]["transitions"]["entered"] == 1
        assert report["scalar_alerts"]["transitions"]["cleared"] == 0


@pytest.mark.parametrize("moves,count,expected_ignored,edges", [
    ({"A": 0.035, "B": -0.035, "C": 0.0}, 3, 0, [1, 3]),
    (dict.fromkeys("ABC", 0.0108), 9, 5, [1, 3, 4, 9]),
])
def test_event_ledger_preserves_transient_hits_before_publication_and_after_recovery(
        tmp_path, moves, count, expected_ignored, edges):
    exp = _shocks(moves, count, True, event_ledger=True)
    path = tmp_path / "ledger.sqlite"
    rows = list(exp.records())
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.accept(rows[:-1], 0)
        before = ledger.db.execute("SELECT COUNT(*) FROM event_ledger").fetchone()
        assert before == (count - 1,) and ledger.published == 0
        ledger.publish_one()
        first_calls = ledger.model_calls
    with closing(Versions(path, exp, create=False)) as ledger:
        assert ledger.accept(rows + rows[-1:], 10) == 1
        assert ledger.accept(rows, 11) == 0
        while ledger.publish_one() is not None:
            pass
        report = compare(exp, ledger.db)
        assert report["endpoints_match"] and report["omitted_alerts"] == expected_ignored
        assert report["events_match"] == (expected_ignored == 0)
        assert report["risk_complete"] and report["risk_source"] == "event_ledger"
        assert report["scalar_alerts"] == report["actual_alerts"]
        assert first_calls + ledger.model_calls == count
        receipts = [json.loads(row[0]) for row in ledger.db.execute("SELECT body FROM event_ledger ORDER BY seq")]
        assert [item["quote"] for item in receipts] == [q for q, _, _ in rows]
        assert [item["quote"]["seq"] for item in receipts if item["transitions"]] == edges
        assert not receipts[-1]["alerts"] and receipts[-1]["transitions"][0][0] == "clear"
        proof = Versions.audit(path, exp)
        assert proof["event_receipts"] == count
        assert proof["event_chain"] == ledger.prefix.event_chain.hex()
    with pytest.raises(ValueError, match="contract"):
        Versions(path, _shocks(moves, count, True), create=False)


@pytest.mark.parametrize("move,kind", [(0.0002, "SIGN_FLIP"), (0.0202, "THRESHOLD")])
def test_repeated_reversals_and_threshold_oscillation_preserve_every_crossing(tmp_path, move, kind):
    exp = _shocks(dict.fromkeys("ABC", move), 72, True, event_ledger=True)
    path = tmp_path / "oscillations.sqlite"
    records = list(exp.records())
    with closing(Versions(path, exp, create=True)) as ledger:
        for i in range(0, len(records), 8):
            ledger.accept(records[i:i + 8], i * 2)
            while ledger.publish_one() is not None:
                pass
        expected, prior = [], {}
        for quote, _, _ in records:
            code = quote["code"]
            value = math.log(quote["value"] / exp.prior[code])
            if kind == "SIGN_FLIP" and prior.get(code, 0) * value < 0:
                expected.append((quote["seq"], kind))
            if kind == "THRESHOLD" and ((abs(prior.get(code, 0)) >= 0.02) != (abs(value) >= 0.02)):
                expected.append((quote["seq"], "THRESHOLD_ENTER" if abs(value) >= 0.02 else "THRESHOLD_EXIT"))
            prior[code] = value
        envelopes = ledger.db.execute("SELECT seq,body FROM event_ledger ORDER BY seq")
        actual = [(seq, name) for seq, body in envelopes
                  for name in json.loads(body)["light"]["risk"]["events"] if name.startswith(kind)]
        assert actual == expected and len(actual) >= 18
        report = compare(exp, ledger.db)
        assert report["risk_complete"] and report["endpoints_match"]
        assert ledger.model_calls == Versions.audit(path, exp)["event_receipts"] == 72


def test_quiet_deadline_recovers_exact_prior_observation_without_second_model_call(tmp_path, monkeypatch):
    exp = _shocks(dict.fromkeys("ABC", 0.0108), 9, True, event_ledger=True)
    path = tmp_path / "deadline.sqlite"
    rows = list(exp.records())
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.accept(rows[:5], 0)
        assert ledger.prefix.cut == 3 and ledger.prefix.seq == 5
    with closing(Versions(path, exp, create=False)) as ledger:
        ledger.accept(rows[5:], 201)
        # Endpoints at 1, 2, 3, 5 and 9. Do not recalculate a newer snapshot at publication.
        with monkeypatch.context() as patch:
            patch.setattr(ledger.model, "preview", lambda row: pytest.fail("duplicate model call"))
            assert [ledger.publish_one()["end"] for _ in range(5)] == [1, 2, 3, 5, 9]
        assert compare(exp, ledger.db)["endpoints"] == 5
    assert Versions.audit(path, exp)["event_receipts"] == 9


def test_failed_observation_write_rolls_back_input_signals_progress_and_ledger(tmp_path):
    exp = _shocks(dict.fromkeys("ABC", 0.0108), 9, True, event_ledger=True)
    path = tmp_path / "rollback.sqlite"
    rows = list(exp.records())
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.db.execute("""CREATE TRIGGER fail BEFORE INSERT ON event_ledger WHEN NEW.seq=2
                          BEGIN SELECT RAISE(ABORT, 'failed write'); END""")
        with pytest.raises(sqlite3.IntegrityError, match="failed write"):
            ledger.accept(rows, 1)
        for table in ("inputs", "risk_events", "event_ledger", "cuts"):
            assert ledger.db.execute(f"SELECT COUNT(*) FROM {table}").fetchone() == (0,)
        assert ledger.prefix.seq == 0 and not ledger.pending
        ledger.db.execute("DROP TRIGGER fail")
        assert ledger.accept(rows, 2) == 9
        while ledger.publish_one() is not None:
            pass
    assert Versions.audit(path, exp)["event_receipts"] == 9


@pytest.mark.parametrize("op,damage", [
    ("DELETE", "DELETE FROM event_ledger WHERE seq=4"),
    ("UPDATE", "UPDATE event_ledger SET body=x'00' WHERE seq=4"),
    ("INSERT", "INSERT OR REPLACE INTO event_ledger SELECT 4,body,chain FROM event_ledger WHERE seq=5"),
])
def test_append_only_and_independent_detection_of_tampered_quiet_revision(tmp_path, op, damage):
    exp = _shocks(dict.fromkeys("ABC", 0.0108), 9, True, event_ledger=True)
    path = tmp_path / "tamper.sqlite"
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.accept(list(exp.records()), 0)
        while ledger.publish_one() is not None:
            pass
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            ledger.db.execute(damage)
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            ledger.db.execute("INSERT OR REPLACE INTO risk_events VALUES(1,1,'COVERAGE_CHANGE')")
        # Simulate external damage bypassing SQL guards.
        ledger.db.execute(f"DROP TRIGGER guard_event_ledger_{op}")
        ledger.db.execute(damage)
    with pytest.raises(ValueError, match="risk observation"):
        Versions.audit(path, exp)
    with pytest.raises(ValueError, match="risk observation"):
        Versions(path, exp, create=False)


def test_event_order_extrema_zero_crossings_and_missing_returns():
    state = _AssetRisk()
    assert state.update(1, 0.02, 0.02)["events"] == ["COVERAGE_CHANGE", "THRESHOLD_ENTER"]
    moved = state.update(2, -0.04, 0.02)
    assert moved["events"] == ["SIGN_FLIP", "REVISION_JUMP", "RANGE_CROSSING"]
    assert (moved["low"], moved["high"], moved["low_seq"], moved["high_seq"]) == (-0.04, 0.02, 2, 1)
    assert state.update(3, -0.04, 0.02)["events"] == []
    assert state.update(4, 0, 0.02)["events"] == ["THRESHOLD_EXIT", "REVISION_JUMP"]
    assert state.update(5, 0.01, 0.02)["events"] == ["SIGN_FLIP"]
    assert state.update(6, None, 0.02)["events"] == ["NO_LOG_RETURN"]
    assert state.update(7, None, 0.02)["events"] == []
    assert state.update(8, 0.01, 0.02)["events"] == ["RETURN_RESTORED"]


@pytest.mark.parametrize("move,expected", [
    (0.0202, ["THRESHOLD_EXIT"] * 3 + ["THRESHOLD_ENTER"] * 3),
    (0.0002, ["SIGN_FLIP"] * 6),
])
def test_escape_and_rapid_recovery_in_same_burst_survive_crash_and_redelivery(tmp_path, move, expected):
    exp = _shocks(dict.fromkeys("ABC", move), 9, True)
    path = tmp_path / "rapid.sqlite"
    data = list(exp.records())
    with closing(Versions(path, exp, create=True)) as ledger:
        with pytest.raises(ValueError):
            ledger.accept([data[0], data[3]], 0)
        assert ledger.db.execute("SELECT COUNT(*) FROM risk_events").fetchone() == (0,)
        ledger.accept(data[:4], 0)
        assert ledger.publish_one()["end"] == 1
    with closing(Versions(path, exp, create=False)) as ledger:
        assert ledger.accept(data, 1) == 5
        assert ledger.accept(data, 1) == 0
        events = list(ledger.db.execute("SELECT seq,kind FROM risk_events WHERE seq>3 ORDER BY seq,ordinal"))
        assert events == list(zip(range(4, 10), expected))
        for seq in range(2, 10):
            cut = ledger.publish_one()
            assert cut["reason"] == "risk" and cut["end"] == seq
        assert ledger.publish_one() is None
        assert compare(exp, ledger.db)["events_match"]
        assert Versions.audit(path, exp)["versions"] == 9
    with pytest.raises(ValueError, match="contract"):
        Versions(path, _shocks(dict.fromkeys("ABC", move), 9, False), create=False)


@pytest.mark.parametrize("damage", [
    "DELETE FROM risk_events WHERE seq=1",
    "UPDATE risk_events SET ordinal=100 WHERE seq=1 AND ordinal=0",
    "UPDATE risk_events SET kind='FAKE' WHERE seq=1",
    "INSERT INTO risk_events VALUES(4,0,'FAKE')",
])
def test_recovery_and_audit_reject_missing_reordered_or_forged_risk_events(tmp_path, damage):
    exp = _shocks(dict.fromkeys("ABC", 0.0), 3, True)
    path = tmp_path / "corrupt.sqlite"
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.accept(list(exp.records()), 0)
        while ledger.publish_one() is not None:
            pass
        ledger.db.execute(damage)
    with pytest.raises(ValueError, match="risk event"):
        Versions(path, exp, create=False)
    with pytest.raises(ValueError, match="risk event"):
        Versions.audit(path, exp)


def test_manifest_corruption_cannot_be_published(tmp_path, experiment):
    with closing(Versions(tmp_path / "day.sqlite", experiment, create=True)) as ledger:
        ledger.accept(list(experiment.records())[:4], 0)
        ledger.db.execute("UPDATE cuts SET manifest=x'00'")
        with pytest.raises(ValueError, match="corrupted"):
            ledger.publish_one()
        assert ledger.published == 0
        assert ledger.db.execute("SELECT result FROM cuts").fetchone() == (None,)


def test_invalid_revisions_offsets_and_nonfinite_values_roll_back_the_entire_burst(tmp_path, experiment):
    exp = experiment
    data = list(exp.records())
    q, p, offset = data[1]
    with closing(Versions(tmp_path / "bad.sqlite", exp, create=True)) as ledger:
        for bad in ((q, p, offset + 1), (q, p + 1, offset), (dict(q, revision=2), p, offset),
                    (dict(q, value=math.nan), p, offset), (dict(q, value=math.inf), p, offset),
                    (dict(q, day="2030-01-01"), p, offset), data[2]):
            with pytest.raises(ValueError):
                ledger.accept([data[0], bad], 0)
            assert ledger.prefix.seq == ledger.db.execute("SELECT COUNT(*) FROM inputs").fetchone()[0] == 0
        ledger.accept(data[:2], 30)
        with pytest.raises(ValueError, match="redelivery"):
            ledger.accept([(q, p, offset + 1)], 31)
        with pytest.raises(ValueError, match="clock"):
            ledger.accept([], 29)
        with pytest.raises(ValueError, match="oversized"):
            ledger.accept(data[:5], 33)
        assert exp.light(dict(q, value=0))["log_return"] is None
        assert exp.light(dict(q, value=-13.1))["move"] is False
        assert exp.light(dict(q, value=2 * exp.prior[q["code"]]))["move"] is True
        raw = ledger.db.execute("SELECT light FROM inputs WHERE seq=2").fetchone()[0]
        assert json.loads(raw) == exp.light(q)


@pytest.mark.parametrize("damage", [
    "UPDATE inputs SET source=x'00' WHERE seq=3",
    "UPDATE inputs SET light=x'00' WHERE seq=4",
    "DELETE FROM inputs WHERE seq=2",
    "UPDATE cuts SET manifest=x'00' WHERE stop=4",
    "UPDATE cuts SET result=x'00' WHERE stop=4",
    "UPDATE head SET chain=x'00'",
    "UPDATE head SET published=0",
])
def test_recovery_and_audit_refuse_tampered_history(tmp_path, experiment, damage):
    path, exp = tmp_path / "bad.sqlite", experiment
    with closing(Versions(path, exp, create=True)) as ledger:
        ledger.accept(list(exp.records())[:4], 0)
        ledger.publish_one()
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(damage)
    with pytest.raises(ValueError):
        Versions(path, exp, create=False)
    with pytest.raises(ValueError):
        Versions.audit(path, exp)
