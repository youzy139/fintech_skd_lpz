import json

import pytest

from benchmarks.p4_ladder import main, step, summarize


def make_report(mode=None, *, seconds=60, delay=90, lag=lambda i: 0, runs=None, model=None):
    interval, burst = 250, 2
    config = dict(interval_ms=interval, burst=burst, seconds=seconds, restore=False, base_url="http://gateway:8080")
    if mode:
        config["journal"] = mode
    if runs is not None:
        config["runs"] = runs
    if model is not None:
        config["model"] = model
    n = (seconds * 1000 // interval + 2) * burst
    lanes = []
    for index in range(config.get("runs", 2)):
        day = f"2020-04-{15 + index % 2}"
        run = str(index + 1) * 30 + str(int(bool(mode))) + str((None, "thread", "pipe", "shm").index(model))
        samples = []
        for i in range(n):
            sent = 50000 + ((i // burst) * interval + lag(i)) / 1000
            samples.append(dict(seq=i + 1, sent=sent, schedule_lag_ms=lag(i),
                                durable=sent + .005, visible=sent + delay / 1000,
                                input_to_visible_ms=delay, transaction_ms=5000))
        targets = {"0": n + 2, "1": 2}
        topic = f"marketlens.rt.{run}.inc-partitioned-"
        tails = {topic + "in": n + 2, topic + "in:1": 2, topic + "preview": n + 1, topic + "out": n + 14}
        phase = dict(checkpoints=dict(failed=0, completed=12), savepoint="saved",
                     input_target=targets, input_committed=targets.copy(), partition_quotes={"0": n, "1": 0},
                     matched=n, backlog_max=burst, backlog_final=0, final_checkpoint_ms=900,
                     tails=tails, scalar_audit_ms=11)
        if model in ("pipe", "shm"):
            phase["model_worker"] = dict(mode=model, pid=index + 1, batches=n // burst,
                                         input_bytes=n * 20, result_bytes=n * 100, exitcode=0)
        seal = dict(kind="final", complete=True, run_id=run, day=day, partition_count=2, accepted_quotes=n,
                    duplicates=0, late=0)
        lanes.append(dict(samples=samples, phases=[phase], run=run, day=day, history="prefix",
                          planned=n, verified=n, final_sha256=run * 2, final_from_first_ms=70000, seal=seal,
                          input_sha256=str(index % 2) * 64, result_sha256="f" * 64))
    total = n * len(lanes)
    return dict(config=config, lanes=lanes, complete=True, failed_or_unverified=0, error_rate=0,
                checkpoint_ms=5000, sent=total, visible=total, verified=total,
                code={"driver.py": "a" * 64}, base="version", jar_sha256="b" * 64)


def test_memory_pipeline_rejects_wrong_peak_and_schedule():
    report = make_report()
    report["config"].update(kafka_batch=2, kafka_inflight=2)
    for lane in report["lanes"]:
        lane["phases"][0].update(send_epoch=50000, ingress_groups=lane["planned"] // 2,
                                 offset_ms=0, peak_inflight_groups=2)
    assert step(report)["status"] == "following"
    phase = report["lanes"][1]["phases"][0]
    phase["peak_inflight_groups"] = 3
    assert step(report)["status"] == "incomplete"
    phase.update(peak_inflight_groups=2, send_epoch=49999)
    assert step(report)["status"] == "incomplete"


def test_aggregates_legacy_runs_and_separates_latency_from_load_following():
    report = make_report()
    result = step(report)
    assert result["status"] == "following" and result["latency_ok"]
    assert result["journal"] == "inline" and result["model"] == "thread" and result["run_count"] == 2
    assert result["target_per_s"] == result["arrival_per_s"] == 16
    assert result["visible_per_s"] == pytest.approx(report["sent"] / 60.34)
    assert result["backlog_max"] == 4 and result["backlog_final"] == 0
    assert result["runs"][0]["backlog_max"] == 2
    assert result["under_100_fraction"] == 1 and result["error_rate"] == 0
    slower = step(make_report("worker", delay=100))
    assert slower["follows"] and not slower["latency_ok"]
    assert slower["under_100_fraction"] == 0 and slower["p99_ms"] == 100


def test_backpressure_can_extend_input_but_cannot_turn_a_short_run_into_a_pass():
    result = step(make_report(seconds=59, lag=lambda i: i * 5))
    assert result["overlap_s"] > 60 and result["status"] == "incomplete"
    result = step(make_report(lag=lambda i: i * 5))
    assert result["latency_ok"] and result["status"] == "overloaded"
    assert result["lag_growth_ms"] > 250 and result["planned_to_visible_p95_ms"] > 100
    assert result["visible_per_s"] < result["target_per_s"] * .98


def test_end_of_schedule_cannot_hide_behind_good_average():
    result = step(make_report(lag=lambda i: 260 if i >= 482 else 0))
    assert result["visible_per_s"] > result["target_per_s"] * .98 and result["lag_p95_ms"] == 0
    assert result["last_second_max_lag_ms"] == result["lag_max_ms"] == 260
    assert result["status"] == "overloaded"


@pytest.mark.parametrize("fault", ["single", "seal", "offset", "checkpoint", "savepoint", "lag", "tail",
                                   "backlog", "short", "gap", "post_failure"])
def test_incomplete_or_unverified_reports_cannot_pass(fault):
    report = make_report()
    lane = report["lanes"][0]
    stage = lane["phases"][0]
    if fault == "single":
        report["lanes"].pop()
    elif fault == "offset":
        stage["input_committed"]["1"] = 0
    elif fault == "tail":
        stage["tails"][next(k for k in stage["tails"] if k.endswith("in:1"))] = 1
    elif fault == "seal":
        lane["seal"]["accepted_quotes"] -= 1
    elif fault == "checkpoint":
        stage["checkpoints"]["failed"] = 1
    elif fault == "savepoint":
        del stage["savepoint"]
    elif fault == "lag":
        lane["samples"][-1]["schedule_lag_ms"] = 55
    elif fault == "backlog":
        stage["backlog_final"] = 1
    elif fault == "short":
        for row in lane["samples"]:
            for key in ("sent", "visible", "durable"):
                row[key] += 1
    elif fault == "gap":
        lane["samples"][2]["seq"] = 1
    else:
        report.update(complete=False, error="ExceptionGroup")
        lane.pop("verified")
        lane["samples"][-1].pop("visible")
    result = step(report)
    assert result["status"] == "incomplete" and not result["follows"] and not result["latency_ok"]
    if fault == "post_failure":
        assert result["backlog_final"] == 1 and result["error_rate"] == .5


def test_recovery_is_never_accepted_as_sustained():
    assert step({"config": {"restore": True}, "complete": True})["status"] == "excluded_recovery"


@pytest.mark.parametrize(("count", "model"), [(2, "thread"), (4, "pipe"), (8, "shm")])
def test_every_lane_contributes_one_initial_burst_and_shared_duration(count, model):
    report = make_report(runs=count, model=model)
    for i, lane in enumerate(report["lanes"]):
        lane["day"] = lane["seal"]["day"] = f"2021-05-{10 + i % 2}"
    result = step(report)
    assert result["run_count"] == len(result["runs"]) == count and result["model"] == model
    assert result["status"] == "following" and result["overlap_s"] == 60.25
    assert result["planned"] == result["visible"] == result["verified"] == count * 484
    assert result["target_per_s"] == result["arrival_per_s"] == 8 * count
    assert result["visible_per_s"] == pytest.approx(484 * count / 60.34)
    assert result["backlog_max"] == 2 * count


@pytest.mark.parametrize(("key", "value"), [("runs", 2.0), ("runs", 1), ("runs", 6), ("model", "other")])
def test_rejects_unrecognized_ladder_configuration(key, value):
    report = make_report()
    report["config"][key] = value
    with pytest.raises(ValueError):
        step(report)


@pytest.mark.parametrize("fault", ["count", "duplicate", "day_order", "overlap", "terminal"])
def test_multi_run_requires_all_lanes_and_common_window(fault):
    report = make_report(runs=8, model="pipe")
    lanes = report["lanes"]
    if fault == "count":
        report["config"]["runs"] = 4
    elif fault == "duplicate":
        lanes[-1] = lanes[1]
    elif fault == "day_order":
        lanes[-1], lanes[-2] = lanes[-2], lanes[-1]
    elif fault == "overlap":
        for row in lanes[-1]["samples"]:
            for key in ("sent", "visible", "durable"):
                row[key] += .5
    else:
        lanes[-1]["phases"][0]["input_committed"]["1"] -= 1
    result = step(report)
    assert result["status"] == "incomplete" and not result["latency_ok"] and not result["follows"]
    if fault == "overlap":
        assert result["overlap_s"] == 59.75 and all(run["follows"] for run in result["runs"])


@pytest.mark.parametrize("change", [dict(pid=1), dict(exitcode=-1), dict(mode="pipe"),
                                    dict(input_bytes=0), dict(result_bytes=None), dict(batches=1)])
def test_process_capacity_requires_distinct_workers_and_clean_exit(change):
    report = make_report(runs=4, model="shm")
    report["lanes"][-1]["phases"][0]["model_worker"].update(change)
    assert step(report)["status"] == "incomplete"


def test_combined_p95_cannot_hide_a_slow_lane():
    report = make_report(runs=8)
    for row in report["lanes"][-1]["samples"][-40:]:
        row["visible"] += .025
        row["input_to_visible_ms"] += 25
    result = step(report)
    assert result["p95_ms"] == 90 and result["runs"][-1]["p95_ms"] == 115
    assert result["follows"] and not result["latency_ok"]


def write(tmp_path, **reports):
    paths = []
    for name, report in reports.items():
        path = tmp_path / (name + ".json")
        path.write_text(json.dumps(report), encoding="utf-8")
        paths.append(path)
    return paths


def test_only_business_digest_is_compared_and_conflicts_fail_cli(tmp_path, capsys):
    left, right = make_report(), make_report("worker")
    assert left["lanes"][0]["final_sha256"] != right["lanes"][0]["final_sha256"]
    report = summarize(write(tmp_path, left=left, right=right))
    assert report["compared_groups"] == 2 and not report["conflicts"] and not report["p4_closed"]
    right["lanes"][0]["result_sha256"] = "e" * 64
    with pytest.raises(SystemExit) as failure:
        main([str(path) for path in write(tmp_path, reference=left, other=right)])
    assert failure.value.code == 2
    conflict = json.loads(capsys.readouterr().out)
    assert conflict["conflicts"][0]["error"] == "result_sha256 mismatch"
    assert conflict["steps"][0]["runs"][0]["comparison"] == "conflict"


@pytest.mark.parametrize("mismatch", ["missing", "input", "history", "code", "jar", "policy"])
def test_incompatible_runs_do_not_generate_comparisons(tmp_path, mismatch):
    left, right = make_report(), make_report("worker")
    for lane in right["lanes"]:
        lane["result_sha256"] = "e" * 64
        if mismatch == "missing":
            del lane["result_sha256"]
        if mismatch == "input":
            lane["input_sha256"] = "d" * 64
        if mismatch == "history":
            lane["history"] = "other prefix"
    if mismatch == "code":
        right["code"]["driver.py"] = "c" * 64
    if mismatch == "jar":
        right["jar_sha256"] = "c" * 64
    if mismatch == "policy":
        right["config"]["fetch"] = "ordered"
    report = summarize(write(tmp_path, left=left, right=right))
    assert report["compared_groups"] == 0 and not report["conflicts"]


def test_distinct_policies_have_independent_control_groups(tmp_path):
    report = summarize(write(tmp_path, legacy=make_report(), thread=make_report("worker", runs=2, model="thread"),
                             pipe=make_report("inline", runs=2, model="pipe"), shm=make_report(model="shm")))
    assert not report["conflicts"] and report["repeat_compared_groups"] == 0
    assert report["model_compared_groups"] == report["compared_groups"] == 2
    legacy, worker, pipe, shm = [s["runs"][0] for s in report["steps"]]
    assert legacy["comparison"] == worker["comparison"] == "matched"
    assert pipe["comparison"] == shm["comparison"] == worker["model_comparison"] == "unpaired"
    assert legacy["model_comparison"] == pipe["model_comparison"] == shm["model_comparison"] == "matched"


@pytest.mark.parametrize("mode", ["model", "repeat"])
def test_conflict_for_process_transport_or_same_day_repeat_fails_cli(tmp_path, capsys, mode):
    reports = {"shm": make_report(runs=4, model="shm")}
    if mode == "model":
        reports["pipe"] = make_report(runs=4, model="pipe")
        reports["shm"]["lanes"][0]["result_sha256"] = "e" * 64
    reports["shm"]["lanes"][2]["result_sha256"] = "e" * 64
    with pytest.raises(SystemExit) as failure:
        main([str(p) for p in write(tmp_path, **reports)])
    assert failure.value.code == 2
    report = json.loads(capsys.readouterr().out)
    assert report["repeat_compared_groups"] == len(reports) * 2
    assert report["model_compared_groups"] == (2 if mode == "model" else 0)
    conflict, = report["conflicts"]
    assert conflict["dimension"] == mode and len(conflict["runs"]) == 2 * len(reports)
    runs = report["steps"][0]["runs"]
    assert runs[0][mode + "_comparison"] == runs[2][mode + "_comparison"] == "conflict"
    assert runs[1][mode + "_comparison"] == runs[3][mode + "_comparison"] == "matched"


@pytest.mark.parametrize("mismatch", ["journal", "count", "code", "input", "missing", "incomplete"])
def test_model_comparison_does_not_cross_incompatible_inputs_or_policies(tmp_path, mismatch):
    left = make_report(runs=2, model="thread")
    right = make_report(runs=4 if mismatch == "count" else 2, model="pipe")
    for lane in right["lanes"]:
        lane["result_sha256"] = "e" * 64
        if mismatch == "input":
            lane["input_sha256"] = "d" * 64
        if mismatch == "missing":
            del lane["result_sha256"]
    if mismatch == "journal":
        right["config"]["journal"] = "worker"
    if mismatch == "code":
        right["code"]["driver.py"] = "f" * 64
    if mismatch == "incomplete":
        right["complete"] = False
    report = summarize(write(tmp_path, left=left, right=right))
    assert report["model_compared_groups"] == report["compared_groups"] == 0 and not report["conflicts"]
    if mismatch == "missing":
        assert report["steps"][1]["runs"][0]["model_comparison"] == "missing_provenance_or_digest"
