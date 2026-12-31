"""A run inside its own process: builds the model, applies the server's commands to it
and reports what it does."""

import math
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from desflow.blueprint.models import read_instant
from desflow.builder.context import SimulationContext, parts_of
from desflow.core.environment import in_zone, resolve_zone
from desflow.core.observer import RunObserver
from desflow.core.registry import ParamChange, ParamRejected
from desflow.core.sinks import lost_text
from desflow.loading import load_context
from desflow.models.split import split_text
from desflow.server.child import protocol
from desflow.server.child.evaluated import Evaluated
from desflow.server.child.link import Link
from desflow.server.child.movements import Movements

# How many changes of each of these sources are stored; later ones are only counted,
# because a model can change its own parameters thousands of times in a second
STORED_CHANGES = 1000
_LIMITED = ("model", "ingress")
# The sources that the database takes
_SOURCES = (*_LIMITED, "user", "scenario", "schedule")


class RecordsLost(RuntimeError):
    """The run ended, and a sink did not write every record."""


class HostedRun:
    """One run of a model for the server.

    Args:
        spec: What to run: `folder`, `entry`, `params` as a list of pairs in the order
            they are applied, `until`, `factor`, `seed`, `logical_start_time`,
            `go_live_at`, `now`, `scheduled_for`, `source`, `actor` and `reason`, and
            `evaluation` for a run that an AI agent is tested on.
        link: The child's end of the pipe.
    """

    def __init__(self, spec: Dict[str, Any], link: Link):
        self._spec = spec
        self._link = link
        self._context: Optional[SimulationContext] = None
        # Held while the simulation or the writer changes the three below
        self._lock = threading.Lock()
        self._history = protocol.History(10.0)
        self._movements = Movements()
        self._changed: Dict[str, Any] = {}
        # The changed keys of mapping variables that did not change as a whole: the new
        # value of each in a list, which is empty for a removed key
        self._entries: Dict[str, Dict[str, List[Any]]] = {}
        self._stored = dict.fromkeys(_LIMITED, 0)
        self._not_stored = 0
        self._events = 0
        self._telemetry = 0
        self._last_step: Optional[float] = None
        self._evaluated: Optional[Evaluated] = None

    def run(self) -> None:
        """Builds the model and runs it to its end."""
        spec = self._spec
        now = datetime.fromisoformat(spec["now"])
        context = load_context(spec["folder"], spec["entry"], now=now)
        for name in ("logical_start_time", "go_live_at"):
            if spec[name] is not None:
                moment = read_instant(spec[name], name, context.timezone, now)
                setattr(context, name, moment)
        if spec["scheduled_for"] is not None and context.logical_start_time is None:
            context.logical_start_time = in_zone(
                datetime.fromisoformat(spec["scheduled_for"]),
                resolve_zone(context.timezone),
            )
        if spec["factor"] is not None:
            context.factor = spec["factor"]
        parts = parts_of(context)
        split = split_text(parts.defaults.split)
        if split is not None:
            print(
                f"The model is split ({split}). The server runs it as one.", flush=True
            )
        parts.defaults.repeat_hint = "Start it again with this seed to repeat it."
        parts.defaults.observer = RunObserver(
            on_record=self._on_record,
            before_step=self._before_step,
            while_waiting=self._while_waiting,
            on_close=self._on_close,
            on_visit=self._movements.on_visit,
            on_level=self._movements.on_level,
        )
        self._history = protocol.History(parts.sinks.stats_interval)
        if spec["evaluation"] is not None:
            self._evaluated = Evaluated(context, spec["evaluation"])
        context.on_change.append(self._on_change)
        self._movements.start = context.warmup or 0.0
        self._context = context
        self._link.report = self._report
        self._link.close_state = self._close_state
        context.start(
            until=spec["until"],
            seed=spec["seed"],
            ingress=self._evaluated is None,
            overrides={path: _given(path, value) for path, value in spec["params"]},
            source=spec["source"],
            actor=spec["actor"],
            reason=spec["reason"],
        )
        self._movements.start = context.env.now + (context.warmup or 0.0)
        registry = context.env.registry
        assert context.sampler is not None  # the start made it
        self._last_step = time.time()
        self._link.send(
            {
                "type": "status",
                "sim_id": context.sim_id,
                "seed": context.sampler.seed,
                "values": {p: registry.get(p).value for p in registry.paths()},
            }
        )
        try:
            if self._evaluated is None:
                context.finish()
            else:
                self._wait_for_agent(self._evaluated)
                context.close()
        finally:
            document = self._movements.document(context.env.now)
            # Processes written in Python alone have no entity to follow
            if document["entities"]:
                self._link.send({"type": "movements", "movements": document})
        lost = context.env.lost_records
        if self._evaluated is None and lost:
            raise RecordsLost(lost_text(lost))

    def _wait_for_agent(self, run: Evaluated) -> None:
        """Lets the simulation stand still but for what the server asks, one command
        after the other, until it asks for the end. A command that a worker sends twice
        is carried out once, by its number."""
        done = 0
        self._observed(done, run)
        while True:
            command = self._link.next_command(0.5)
            self._last_step = time.time()
            if command is None:
                continue
            if command["type"] == "set":
                self._apply(command)
            elif command["number"] > done:
                done = command["number"]
                if command["type"] == "finish":
                    measure = command["measure"]
                    measured = None if measure is None else run.measure(measure)
                    self._observed(done, run, measured=measured)
                    return
                run.advance(command["seconds"])
                self._observed(done, run)

    def _observed(self, number: int, run: Evaluated, **more: Any) -> None:
        """Sends what the agent may see, once a command has been carried out."""
        data = run.observation()
        self._link.send({"type": "observation", "number": number, "data": data, **more})

    # Called by the simulation, in its own thread

    def _on_record(self, record: Dict[str, Any]) -> None:
        kind = record["stream_type"]
        if kind == "telemetry":
            self._telemetry += 1
            with self._lock:
                self._history.add(record["path_id"], record["sim_ts"], record["value"])
        elif kind == "event":
            self._events += 1
        if self._evaluated is not None:
            self._evaluated.take(record)
        self._link.offer(record)

    def _before_step(self) -> None:
        self._last_step = time.time()
        # An evaluation takes its commands between two steps of its clock
        while self._evaluated is None and self._link.commands:
            self._apply(self._link.commands.popleft())

    def _while_waiting(self) -> bool:
        self._last_step = time.time()
        return bool(self._link.commands)

    def _on_close(self) -> None:
        self._link.closing = True

    def _on_change(self, change: ParamChange) -> None:
        path, key, old, new = change.path, change.key, change.old, change.new
        with self._lock:
            if key is None or path in self._changed:
                self._changed[path] = new
                self._entries.pop(path, None)
            else:
                entry = [new[key]] if key in new else []
                self._entries.setdefault(path, {})[key] = entry
        removed = key is not None and key not in new
        if key is not None:
            old, new = old.get(key), new.get(key)
        source, actor = change.source or "model", change.actor
        if source not in _SOURCES:
            # A model can give any name; the server keeps it as who made the change
            source, actor = "model", actor or source
        message = {
            "applied_at": time.time(),
            "sim_ts": change.at,
            "path": path,
            "key": key,
            "removed": removed,
            "old": old,
            "new": new,
            "source": source,
            "actor": actor,
            "reason": change.reason,
        }
        if source in _LIMITED:
            if self._stored[source] >= STORED_CHANGES:
                self._not_stored += 1
                self._link.offer({"stream_type": "change", **message})
                return
            self._stored[source] += 1
        self._link.send({"type": "change", "change": message})

    def _apply(self, command: Dict[str, Any]) -> None:
        """Applies one value of a live change and answers with what was stored."""
        path = command["path"]
        answer = {"type": "answer", "command_id": command["command_id"], "path": path}
        assert self._context is not None  # commands wait until the run has started
        try:
            change = self._context.env.registry.change(
                path,
                _given(path, command["value"]),
                source="user",
                actor=command["actor"],
                reason=command["reason"],
            )
        except ParamRejected as exc:
            # Its caller may have been told already that the change was pending
            print(f"Refused {path}: {exc}", flush=True)
            self._link.send({**answer, "rejected": str(exc)})
            return
        applied = {
            "old": change.old,
            "requested": change.requested,
            "new": change.new,
            "sim_ts": change.at,
        }
        self._link.send({**answer, "applied": applied})

    # Called by the pipe's writer thread

    def _report(self) -> List[Dict[str, Any]]:
        if self._last_step is None or self._context is None:
            return []
        with self._lock:
            changed, self._changed = self._changed, {}
            entries, self._entries = self._entries, {}
            news = self._history.unsent()
        progress = {
            "type": "progress",
            "sim_ts": self._context.env.now,
            "last_step_at": self._last_step,
            "values": changed,
            "entries": entries,
            "changes_not_stored": self._not_stored,
            "events": self._events,
            "telemetry": self._telemetry,
            "dropped": self._link.dropped,
        }
        return [progress, *([{"type": "history", **news}] if news else [])]

    def _close_state(self) -> Optional[Tuple[int, float]]:
        """The batches the sinks still have to write, and the close's limit."""
        env = self._context and parts_of(self._context).run.env
        if env is None:
            return None
        providers = getattr(env, "_egress_sinks", [])
        waiting = sum(run.batches.qsize() for run in providers)
        waiting += sum(
            getattr(run.sink.provider, "active_tasks", 0) for run in providers
        )
        stall = getattr(env, "egress_drain_stall_seconds", 30.0)
        return waiting, protocol.close_limit(len(providers), stall)


def _given(path: str, value: Any) -> Any:
    """A value as the registry takes it: null is no limit, which is None for a queue
    limit and infinity for a capacity."""
    if value is None and path.rpartition(".")[2] in ("current_cap", "max_cap"):
        return math.inf
    return value


def inspect_model(folder: str, entry: str) -> Dict[str, Any]:
    """What the server stores about a version: how it runs, its parameters and its
    explanation. It runs none of the model's processes.

    Args:
        folder: The version's local folder.
        entry: Its entry file.
    """
    from desflow.builder.context import scratch_registry
    from desflow.core.registry import is_settable, value_kind
    from desflow.explain.render import to_json

    context = load_context(Path(folder), entry)
    registry = scratch_registry(context)
    paths = []
    for path in registry.paths():
        if not is_settable(registry, path):
            continue
        kind = value_kind(registry, path)
        value = protocol.json_value(registry.get(path).value)
        paths.append(
            {
                "path": path,
                "value": value,
                "type": kind.type,
                "nullable": kind.nullable,
            }
        )
    defaults = parts_of(context).defaults
    until = defaults.until
    if until is not None and math.isinf(until):
        until = None
    try:
        explained = protocol.decode(to_json(context.analyze()).encode())
    except Exception as exc:  # a model `explain` cannot describe still runs
        print(f"No graph: {type(exc).__name__}: {exc}")
        explained = None
    return {
        "sim_id": context.sim_id,
        "factor": context.factor,
        "until_seconds": until,
        "registry_paths": paths,
        "explain": explained,
        "pattern": defaults.pattern,
        "evaluation": defaults.evaluation,
    }
