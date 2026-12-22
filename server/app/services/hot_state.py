"""Formal feature-service hot state trigger worker, decisions and async outbox."""
from __future__ import annotations

from copy import copy
from dataclasses import asdict
from datetime import date, datetime, timezone
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import queue
import secrets
import sqlite3
import threading
from time import monotonic

import pandas as pd

from market_core.models.alerts import alert_rule_version, generate_latest_alerts, normalize_rule_settings

FEATURES = {"market_return", "volatility", "momentum", "trend", "correlation", "sample_count"}
LOGGER = logging.getLogger("marketlens.hot_state")


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def trigger_channel(run: str) -> str:
    return f"marketlens:feature-visible:{run}:state-triggers"


def decision_channel(run: str) -> str:
    return f"marketlens:feature-visible:{run}:state-decisions"


def validate_hot_trigger(item: dict) -> None:
    expected = {"schema_version", "run_id", "day", "kind", "state_version", "feature_seq", "features"}
    if not isinstance(item, dict) or set(item) != expected:
        raise ValueError("invalid hot state trigger schema")
    if (item["schema_version"] != 1 or not isinstance(item["run_id"], str) or len(item["run_id"]) != 32
            or item["kind"] != "state_trigger" or type(item["state_version"]) is not int
            or item["state_version"] < 1 or type(item["feature_seq"]) is not int or item["feature_seq"] < 1):
        raise ValueError("invalid hot state trigger identity")
    try:
        date.fromisoformat(item["day"])
    except (TypeError, ValueError) as error:
        raise ValueError("invalid hot state trigger day") from error
    features = item["features"]
    if not isinstance(features, dict) or set(features) != FEATURES:
        raise ValueError("invalid hot state trigger features")
    if type(features["sample_count"]) is not int or features["sample_count"] < 0:
        raise ValueError("invalid hot state sample count")
    for name in FEATURES - {"sample_count"}:
        value = features[name]
        if type(value) not in (int, float) or not (value == value and abs(value) != float("inf")):
            raise ValueError(f"non-finite hot feature {name}")


class DecisionStore:
    """Bounded asynchronous SQLite WAL writer with a transactional outbox."""

    def __init__(self, path: Path, max_queue: int = 256):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("""CREATE TABLE IF NOT EXISTS decisions(
            decision_key TEXT PRIMARY KEY, run_id TEXT NOT NULL, day TEXT NOT NULL,
            state_version INTEGER NOT NULL, feature_seq INTEGER NOT NULL,
            feature_sha256 TEXT NOT NULL, rule_version TEXT NOT NULL,
            state_json TEXT NOT NULL, alerts_json TEXT NOT NULL, payload BLOB NOT NULL,
            committed_at TEXT NOT NULL)""")
        self._db.execute("""CREATE TABLE IF NOT EXISTS outbox(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, decision_key TEXT NOT NULL UNIQUE,
            payload BLOB NOT NULL, created_at TEXT NOT NULL)""")
        self._queue: queue.Queue = queue.Queue(maxsize=max_queue)
        self._pending: dict[str, threading.Event] = {}
        self._done: dict[str, tuple[float, str]] = {}
        self._lock = threading.Lock()
        self._error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, name="marketlens-state-writer", daemon=True)
        self._thread.start()

    @staticmethod
    def key(decision: dict) -> str:
        return f"{decision['run_id']}:{decision['day']}:{decision['state_version']}"

    def submit(self, decision: dict) -> str:
        raw = canonical(decision)
        key = self.key(decision)
        pending = threading.Event()
        with self._lock:
            self._pending[key] = pending
        self._queue.put((key, decision, raw, pending))
        return key

    def _run(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                self._queue.task_done()
                return
            key, decision, raw, pending = item
            try:
                if self._error is not None:
                    raise self._error
                self._db.execute("BEGIN IMMEDIATE")
                existing = self._db.execute(
                    "SELECT payload FROM decisions WHERE decision_key=?", (key,)).fetchone()
                if existing is not None:
                    if bytes(existing[0]) != raw:
                        raise ValueError("conflicting decision for one state version")
                else:
                    created = datetime.now(timezone.utc).isoformat()
                    self._db.execute(
                        """INSERT INTO decisions(decision_key,run_id,day,state_version,feature_seq,
                           feature_sha256,rule_version,state_json,alerts_json,payload,committed_at)
                           VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                        (key, decision["run_id"], decision["day"], decision["state_version"],
                         decision["feature_seq"], decision["feature_sha256"], decision["rule_version"],
                         canonical(decision["state"]), canonical(decision["alerts"]), raw, created))
                    self._db.execute(
                        "INSERT INTO outbox(decision_key,payload,created_at) VALUES(?,?,?)",
                        (key, raw, created))
                self._db.execute("COMMIT")
                self._done[key] = (monotonic(), sha256(raw).hexdigest())
            except BaseException as exc:
                try:
                    self._db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                self._error = self._error or exc
            finally:
                pending.set()
                self._queue.task_done()

    def wait_for(self, key: str, timeout: float = 30.0) -> float:
        pending = self._pending.get(key)
        if pending is None:
            raise KeyError(key)
        if not pending.wait(timeout):
            raise TimeoutError(f"decision persistence timed out: {key}")
        if self._error is not None:
            raise self._error
        return self._done[key][0]

    def flush(self) -> None:
        self._queue.join()
        if self._error is not None:
            raise self._error

    def read_rows(self) -> dict:
        db = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            decisions = db.execute(
                "SELECT decision_key,payload FROM decisions ORDER BY day,state_version").fetchall()
            outbox = db.execute("SELECT decision_key,payload FROM outbox ORDER BY seq").fetchall()
        finally:
            db.close()
        return dict(decisions=[(key, bytes(raw)) for key, raw in decisions],
                    outbox=[(key, bytes(raw)) for key, raw in outbox])

    def close(self) -> None:
        self._queue.put(None)
        self._thread.join(timeout=30)
        if self._thread.is_alive():
            raise TimeoutError("decision writer did not stop")
        self._db.close()


class HotStateEngine:
    """Apply closed-day hot features to the formal walk-forward history."""

    def __init__(self, features: pd.DataFrame, session, states: list[dict],
                 alert_settings: dict, rule_version: str | None = None):
        if features is None or features.empty or session is None or not states:
            raise ValueError("hot state requires formal feature/state history")
        self.features = features.copy()
        self.session = copy(session)
        self.states = list(states)
        self.alert_settings = normalize_rule_settings(alert_settings)
        self.rule_version = rule_version or alert_rule_version(self.alert_settings)
        self._applied: dict[tuple[str, int], dict] = {}
        self._day_versions: dict[str, int] = {}

    @classmethod
    def from_service(cls, service) -> "HotStateEngine":
        return cls(getattr(service, "features", None), getattr(service, "state_session", None),
                   list(getattr(service, "states", [])),
                   service.rule_manager.current()["settings"],
                   getattr(service, "alert_rule_version", None))

    def apply(self, trigger: dict) -> dict:
        validate_hot_trigger(trigger)
        key = (trigger["day"], trigger["state_version"])
        if key in self._applied:
            return dict(self._applied[key], duplicate=True)
        if trigger["day"] in self._day_versions:
            raise ValueError("closed day already has a different state version")
        stamp = pd.Timestamp(date.fromisoformat(trigger["day"]))
        if stamp <= self.features.index[-1]:
            raise ValueError("hot state day must follow formal feature history")
        row = dict(trigger["features"])
        row["sample_count"] = int(row["sample_count"])
        current = pd.DataFrame([row], index=pd.DatetimeIndex([stamp], name="date"),
                               columns=self.features.columns)
        combined = pd.concat([self.features, current])
        started = monotonic()
        state = self.session.predict_latest(combined)
        state_ready = monotonic()
        if state is None or state["trained_through"] >= trigger["day"]:
            raise ValueError("state was not available after the closed window")
        settings = self.alert_settings
        alerts = [asdict(item) for item in generate_latest_alerts(
            [*self.states, state],
            settings["volatility_quantile"], settings["correlation_quantile"],
            settings["minimum_history"], settings["regime_change_enabled"],
            rule_version=self.rule_version,
        )]
        alerts_ready = monotonic()
        self.features = combined
        self.states.append(state)
        self._day_versions[trigger["day"]] = trigger["state_version"]
        decision = {
            "schema_version": 1, "kind": "state_decision", "run_id": trigger["run_id"],
            "day": trigger["day"], "state_version": trigger["state_version"],
            "feature_seq": trigger["feature_seq"],
            "feature_sha256": sha256(canonical(trigger["features"])).hexdigest(),
            "rule_version": self.rule_version, "state": state, "alerts": alerts,
        }
        self._applied[key] = decision
        return dict(decision, duplicate=False, timing={
            "received_monotonic": started, "state_ready_monotonic": state_ready,
            "alerts_ready_monotonic": alerts_ready,
            "state_compute_ms": (state_ready - started) * 1000,
            "alerts_compute_ms": (alerts_ready - state_ready) * 1000,
        })


class HotStateRuntime:
    """Daemon worker mounted in feature-service; consumes triggers and publishes decisions."""

    def __init__(self, service, config=None, *, engine=None, store=None, redis_client=None, pattern=None):
        self.engine = engine or HotStateEngine.from_service(service)
        if store is None:
            if config is None or not hasattr(config, "database_path"):
                raise ValueError("hot state runtime requires database path")
            store = DecisionStore(config.database_path.with_name("hot_state_decisions.sqlite3"))
        self.store = store
        if redis_client is None:
            if config is None or not hasattr(config, "redis"):
                raise ValueError("hot state runtime requires redis config")
            import redis
            settings = config.redis
            redis_client = redis.Redis(host=settings["host"], port=int(settings["port"]),
                                       db=int(settings.get("db", 0)),
                                       password=settings.get("password") or None,
                                       socket_connect_timeout=2, socket_timeout=2, retry=None)
        self.redis = redis_client
        self.pattern = pattern or os.getenv("HOT_STATE_TRIGGER_PATTERN", "marketlens:feature-visible:*:state-triggers")
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._pubsub = None
        self._count = 0
        self._error: str | None = None
        self.leader_election = os.getenv("HOT_STATE_LEADER_ELECTION", "false").lower() in {"1", "true"}
        self.leader_key = os.getenv("HOT_STATE_LEADER_KEY", "marketlens:hot-state:leader")
        self._leader_token = secrets.token_hex(16)
        self._leader = not self.leader_election
        self._leader_renewed = 0.0
        self._leader_retry = 0.0

    def _acquire_leadership(self) -> bool:
        return bool(self.redis.set(self.leader_key, self._leader_token, nx=True, px=5000))

    def _renew_leadership(self) -> bool:
        script = ("if redis.call('get',KEYS[1])==ARGV[1] then "
                  "return redis.call('pexpire',KEYS[1],ARGV[2]) else return 0 end")
        return bool(self.redis.eval(script, 1, self.leader_key, self._leader_token, 5000))

    def _release_leadership(self) -> None:
        script = ("if redis.call('get',KEYS[1])==ARGV[1] then "
                  "return redis.call('del',KEYS[1]) else return 0 end")
        try:
            self.redis.eval(script, 1, self.leader_key, self._leader_token)
        except Exception:
            pass

    def handle_trigger(self, raw: bytes | str) -> dict:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        item = json.loads(raw)
        result = self.engine.apply(item)
        duplicate = result.pop("duplicate")
        timing = result.pop("timing", None) or {
            "duplicated": True, "received_monotonic": monotonic(),
            "state_ready_monotonic": monotonic(), "alerts_ready_monotonic": monotonic(),
            "state_compute_ms": 0.0, "alerts_compute_ms": 0.0,
        }
        self.store.submit(result)
        published = {**result, "timing": {**timing, "duplicated": duplicate}}
        self.redis.publish(decision_channel(item["run_id"]), canonical(published))
        self._count += 1
        return published

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                if self.leader_election and not self._leader:
                    now = monotonic()
                    if now < self._leader_retry:
                        self._stop.wait(min(0.25, self._leader_retry - now))
                        continue
                    if self._acquire_leadership():
                        self._leader = True
                        self._leader_renewed = now
                    else:
                        self._leader_retry = now + 0.5
                        self._stop.wait(0.5)
                        continue
                if self.leader_election and monotonic() - self._leader_renewed >= 1.0:
                    if not self._renew_leadership():
                        self._leader = False
                        self._leader_retry = monotonic() + 0.2
                        if self._pubsub is not None:
                            try:
                                self._pubsub.close()
                            except Exception:
                                pass
                            self._pubsub = None
                        continue
                    self._leader_renewed = monotonic()
                if self._pubsub is None:
                    self._pubsub = self.redis.pubsub(ignore_subscribe_messages=True)
                    self._pubsub.psubscribe(self.pattern)
                message = self._pubsub.get_message(timeout=0.2 if self.leader_election else 0.5)
                if message and message.get("type") == "pmessage":
                    self.handle_trigger(message["data"])
            except Exception as exc:
                self._error = f"{type(exc).__name__}: {exc}"
                LOGGER.warning("hot_state_trigger_failed error_type=%s", type(exc).__name__)
                self._stop.wait(1.0)
                if self._pubsub is not None:
                    try:
                        self._pubsub.close()
                    except Exception:
                        pass
                    self._pubsub = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="marketlens-hot-state", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=10)
        if self._pubsub is not None:
            try:
                self._pubsub.close()
            except Exception:
                pass
        if self.leader_election and self._leader:
            self._release_leadership()
        try:
            self.redis.close()
        except Exception:
            pass
        self.store.close()

    def decisions(self, limit: int = 100) -> list[dict]:
        rows = self.store.read_rows()["decisions"]
        return [json.loads(raw) for _, raw in rows[-limit:]]

    def status(self) -> dict:
        return {"enabled": True, "pattern": self.pattern, "handled": self._count,
                "error": self._error, "leader": self._leader,
                "leader_election": self.leader_election}
