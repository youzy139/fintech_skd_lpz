from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from benchmarks import p4_cpu as cpu
from benchmarks.p4_cpu_review import analyze


@pytest.mark.parametrize("reserved", (0, 4, 6))
def test_static_groups_and_executor_reuse(monkeypatch, reserved):
    online, audit = cpu.groups(reserved)
    assert online | audit == set(range(4, 24))
    assert (not online & audit) == bool(reserved)
    assert len(audit) == (reserved or 20)
    mask = {0: online}
    monkeypatch.setattr(cpu.os, "sched_getaffinity", mask.__getitem__, raising=False)
    monkeypatch.setattr(cpu.os, "sched_setaffinity", mask.__setitem__, raising=False)
    monkeypatch.setenv(cpu._POLICY, str(reserved))
    target = SimpleNamespace(stage={})

    @cpu.audit_reader
    def reader(self):
        assert mask[0] == audit
        raise InterruptedError

    with pytest.raises(InterruptedError):
        reader(target)
    assert mask[0] == online
    record = target.stage["cpu_reader"]
    assert record["cpus"] == sorted(audit)
    assert record["end"] >= record["start"]


def test_no_implicit_pinning_and_fail_closed(monkeypatch):
    monkeypatch.delenv(cpu._POLICY, raising=False)
    cpu.pin_auditor()
    assert cpu.audit_reader(lambda _: 3)(None) == 3
    for wrong in (False, -1, 7, 24):
        with pytest.raises(ValueError):
            cpu.groups(wrong)
    online, _ = cpu.groups(4)
    monkeypatch.setattr(cpu.os, "sched_getaffinity", lambda _: online, raising=False)
    monkeypatch.setattr(cpu.os, "sched_setaffinity", lambda *args: None, raising=False)
    monkeypatch.setenv(cpu._POLICY, "4")
    with pytest.raises(RuntimeError, match="truncated"):
        cpu.audit_reader(lambda _: None)(None)
    monkeypatch.setattr(cpu.Path, "iterdir", lambda _: [SimpleNamespace(name="1")])
    with pytest.raises(RuntimeError, match="inherit"):
        cpu.pin_auditor()


def _evidence():
    online, audit = map(sorted, cpu.groups(4))
    phase = dict(send_epoch=10., cpu_reader=dict(pid=10, tid=11, cpus=audit, start=8., end=16.),
                 decision_worker=dict(pid=12, exitcode=0), model_worker=dict(pid=13, exitcode=0),
                 audit_worker=dict(pid=14, exitcode=0))
    lane = dict(lane_worker=dict(pid=10), phases=[phase])
    report = dict(complete=True, config=dict(restore=False, seconds=4), lanes=[lane])
    rows = []
    for second in range(4):
        tasks = [[pid, tid, audit if tid in (11, 14) else online, "R", second * 100000000,
                  second * 500000, second] for pid, tid in ((10, 10), (10, 11), (12, 12), (13, 13), (14, 14))]
        rows.append(dict(at=10.1 + second, cpuset="4-23", quota="max 100000", tasks=tasks,
                         cpu=dict(usage_usec=second * 500000, throttled_usec=0, nr_throttled=0),
                         ticks={f"cpu{i}": [second, 0, 0, 3 * second, 0, 0, 0, 0] for i in range(24)}))
    return report, rows


def test_scheduler_time_by_role(tmp_path):
    report, rows = _evidence()
    path = tmp_path / "samples"
    path.write_text("\n".join(map(json.dumps, rows)))
    result = analyze(report, path, 4)
    assert result["workers"] == 4 and result["readers"] == 1
    assert result["vm_busy_cores"] == {"platform": 1, "online": 4, "audit": 1}
    assert result["roles"]["audit"]["task_cores"] == pytest.approx(.2)
    assert result["roles"]["online"]["wait_ms_per_s"] == pytest.approx(1.5)


@pytest.mark.parametrize("fault", ("worker", "reader", "model", "writer", "partial", "quota", "gap"))
def test_mask_leak_or_incomplete_measurement_is_rejected(tmp_path, fault):
    report, rows = _evidence()
    if fault in ("worker", "reader", "model", "writer"):
        idx = dict(worker=4, reader=1, model=3, writer=2)[fault]
        rows[1]["tasks"][idx][2] = list(cpu.DRIVER)
    elif fault == "partial":
        for sample in rows:
            sample["tasks"].pop()
    elif fault == "quota":
        rows[0]["quota"] = "100000 100000"
    else:
        rows.pop(1)
        rows.pop(1)
    path = tmp_path / "samples"
    path.write_text("\n".join(map(json.dumps, rows)))
    with pytest.raises(ValueError):
        analyze(report, path, 4)
