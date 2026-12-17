from __future__ import annotations

from datetime import date, timedelta
import json

import pytest

from server.benchmarks.window_proof import DAY, SESSION, NeedInput, WindowProof, business_digest

RUN = "d" * 32
DAYS = [(date(1970, 1, 1) + timedelta(days=d)).isoformat() for d in range(8)]


def encode(obj):
    return json.dumps(obj).encode()


def day(i, control=False, run=RUN):
    identity = "end-of-input" if control else DAYS[i]
    rows = [] if control else [dict(code=c, event_date=DAYS[i], value=1.25 + i) for c in ("B", "A")]
    return dict(schema_version=1, event_type="market.replay.control.v1" if control else "market.replay.day.v1",
                event_id=f"{SESSION}:{run}:{identity}", session_id=SESSION, run_id=run, event_time=DAYS[i],
                replay_time="2026-01-01T01:00:00Z", source="source", payload=dict(observations=rows))


def output(i, watermark):
    event = day(i)
    event["payload"]["observations"].reverse()
    return dict(event, window_start=i * DAY, window_end=(i + 1) * DAY, asset_count=2, input_records=2,
                watermark_ms=watermark, feature_ns=4, feature_start_ms=4, feature_end_ms=6, previous_snapshot=1,
                window_emitted_ms=3, shadow_features={})


def stream():
    return [day(7, True, "foreign"), *(day(i) for i in [0, 1, 3, 2, 4, 4, 5, 6, 7, 0]), day(7, True)]


def proof(n=12):
    state = WindowProof(RUN, DAYS, "contract")
    for offset, item in enumerate(stream()[:n]):
        state.ingest(offset, encode(item))
    return state


def test_foreign_control_cannot_close_window_and_delayed_input_can_supply_it():
    state = proof(3)
    value = encode(output(0, DAY - 1))
    with pytest.raises(NeedInput):
        state.prove(value)
    state.ingest(3, encode(day(3)))
    receipt = state.prove(value)
    assert receipt["event_offset"] == 1 and receipt["input_offset"] == 3
    assert receipt["window_end"] == DAY and receipt["watermark_ms"] == DAY - 1
    assert receipt["run"] == RUN and receipt["day"] == DAYS[0] and receipt["contract"] == "contract"
    assert proof().prove(value) == receipt


def test_first_duplicate_wins_late_copy_cannot_replace_prefix_and_terminal_closes_last_three():
    prefix = proof(10)
    restored = proof()
    for i in range(5):
        value = encode(output(i, 5 * DAY - 1))
        a = prefix.prove(value)
        assert restored.prove(value) == a
        assert a["event_offset"] == [1, 2, 4, 3, 5][i]
        assert a["input_offset"] == 9
    for i in range(5, 8):
        value = encode(output(i, 8 * DAY - 1))
        with pytest.raises(NeedInput):
            prefix.prove(value)
        assert restored.prove(value)["input_offset"] == 11


def test_hash_binds_raw_prefix_and_business_but_ignores_operator_telemetry():
    obj = output(0, DAY - 1)
    digest = business_digest(encode(obj))
    measured = dict(obj, window_emitted_ms=30, feature_start_ms=40, feature_end_ms=50,
                    watermark_ms=2 * DAY - 1, feature_ns=10, previous_snapshot=8)
    assert digest == business_digest(encode(measured))
    assert digest != business_digest(encode(dict(obj, shadow_features={"return": 0.1})))
    state = WindowProof(RUN, DAYS, "contract")
    for offset, item in enumerate(stream()[:4]):
        state.ingest(offset, encode(item) + b" ")
    receipt = state.prove(encode(obj))
    assert digest == receipt["business_digest"]
    assert proof().prove(encode(obj))["input_digest"] != receipt["input_digest"]


@pytest.mark.parametrize("mutation", [dict(session_id="other"), dict(run_id="foreign"), dict(event_id="wrong"),
                                      dict(asset_count=3), dict(input_records=True), dict(source="other"),
                                      dict(watermark_ms=DAY - 2), dict(watermark_ms=7 * DAY - 1),
                                      dict(window_start=1), dict(window_end=2 * DAY), dict(event_time=DAYS[3])])
def test_invalid_window_rejected(mutation):
    with pytest.raises(ValueError):
        proof().prove(encode(output(0, DAY - 1) | mutation))


@pytest.mark.parametrize("mutation", ["value", "order", "duplicate", "cross_day", "nonfinite"])
def test_invalid_observation_rejected(mutation):
    obj = output(0, DAY - 1)
    rows = obj["payload"]["observations"]
    if mutation == "value":
        rows[0]["value"] += 1
    elif mutation == "order":
        rows.reverse()
    elif mutation == "duplicate":
        rows[0]["code"] = rows[1]["code"]
    elif mutation == "cross_day":
        rows[0]["event_date"] = DAYS[1]
    else:
        rows[0]["value"] = float("nan")
    with pytest.raises(ValueError):
        proof().prove(encode(obj))


def test_impossible_watermark_and_incomplete_terminal_and_offset_gap_rejected():
    state = proof(3)
    with pytest.raises(ValueError):
        state.ingest(4, encode(day(4)))
    with pytest.raises(ValueError):
        state.ingest(3, encode(day(7, True)))
    state.ingest(3, encode(day(4)))
    with pytest.raises(ValueError, match="unsupported"):
        state.prove(encode(output(0, DAY - 1)))
