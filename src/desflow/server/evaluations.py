"""The evaluations of AI agents: a run with a hidden fault that an agent looks at, changes
and says what is wrong with. The tools of `/evaluations/{id}/mcp` call `call`."""

import asyncio
import hashlib
import logging
import secrets
import time
import uuid
from datetime import timedelta
from typing import Any, Awaitable, Callable, Dict, List, Mapping, NamedTuple, Optional

import orjson

from desflow.blueprint.agent_blocks import NO_FAULT
from desflow.server import (
    domain,
    evaluation_tables,
    readings,
    repositories,
    schemas,
    scoring,
    services,
)
from desflow.server.config import DEFAULT_PASSWORD, Settings
from desflow.server.context import Server
from desflow.server.db import utc_now
from desflow.server.errors import Conflict, Invalid, NotFound, ServerError
from desflow.server.mcp.limits import check_range, check_step, limits_of
from desflow.server.views import run_key

# How often the evaluations that nobody ends are looked for, in seconds
SETTLE_EVERY = 5.0
# How long a call waits for the simulation, before the agent has to ask again
WAIT = 20.0
logger = logging.getLogger(__name__)

_LOOK_EVERY = 0.05
# How long one step of a simulation may take, in seconds
_LONGEST_STEP = 1800.0
_LARGEST_SEED = 2**31
_ENDED = "the evaluation has ended, so it takes no more calls"

Tool = Callable[["Asked"], Awaitable[Any]]


class Asked:
    """One call of the agent, while it is carried out.

    Attributes:
        server: The server.
        row: The evaluation, as `evaluation_tables.get` gives it.
        deadline: How long the call may wait, on the clock of `time.monotonic`.
        seen: What the agent sees now.
    """

    def __init__(self, server: Server, row: Dict[str, Any], deadline: float):
        self.server = server
        self.deadline = deadline
        self.row = row
        self.seen: Dict[str, Any] = (
            orjson.loads(row["observation"]) if row["observation"] else {}
        )

    @property
    def pattern(self) -> Optional[schemas.Pattern]:
        """The `pattern` block of the simulation, or None."""
        block = self.row["pattern"]
        return schemas.Pattern(**block) if block else None

    def shown(self, path: str) -> Any:
        """The value of a parameter as the agent knows it: its own last one, or the one
        of the start. The present one would show the fault.

        Args:
            path: The parameter's path.
        """
        if path in self.row["held"]:
            return self.row["held"][path]
        return next(
            one["value"] for one in self.row["registry_paths"] if one["path"] == path
        )

    @property
    def calls_left(self) -> int:
        """How many calls the agent has after this one."""
        return max(0, self.row["block"]["max_calls"] - self.row["calls"] - 1)


async def start(
    server: Server, request: schemas.EvaluationRequest
) -> schemas.EvaluationStarted:
    """Plants a fault, or none, in a new run that then waits for the agent.

    Args:
        server: The server.
        request: What to evaluate.

    Raises:
        NotFound: If there is no such simulation or version.
        Conflict: If the simulation is deleted or its version is still being read.
        Invalid: If the version cannot run or has no `evaluation` block.
    """
    token = secrets.token_urlsafe(32)
    seed = (
        request.seed if request.seed is not None else secrets.randbelow(_LARGEST_SEED)
    )
    async with server.database.write() as work:
        version = await services.usable_version(
            work.connection, request.simulation, request.version
        )
        block = version["evaluation"]
        if block is None:
            raise Invalid(
                f"version {version['version']} of {request.simulation!r} has no "
                "evaluation block, which says what can go wrong in it"
            )
        fault = scoring.planted(block, seed)
        run = {
            "run_id": str(uuid.uuid4()),
            "simulation": request.simulation,
            "version": version["version"],
            "status": "queued",
            "params": {},
            "until_seconds": block["until"],
            "factor": 0.0,
            "seed": seed,
            "started_by": domain.EVALUATION,
            "actor": request.actor,
            "reason": request.reason,
            "one_at_a_time": False,
            "created_at": utc_now(),
            "changes_not_stored": 0,
        }
        await repositories.add_run(work.connection, run)
        await evaluation_tables.add(
            work.connection,
            {
                "run_id": run["run_id"],
                "token_hash": _hash(token),
                "fault": fault.fault,
                "fault_at": fault.at,
                "status": "open",
                "held": {},
                "step_not_seen": False,
                "asked": 0,
                "seen": 0,
                "calls": 0,
            },
        )
        await server.executor.submit(work)
    return schemas.EvaluationStarted(
        evaluation_id=str(run["run_id"]),
        seed=seed,
        path=f"/evaluations/{run['run_id']}/mcp",
        token=token,
        warning=_warning(server.settings),
    )


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _warning(settings: Settings) -> Optional[str]:
    """What an agent on this machine could do beside its tools, or None."""
    if settings.auth == "none":
        reason = "the server needs no login"
    elif settings.password == DEFAULT_PASSWORD:
        reason = "the server has the default password"
    else:
        return None
    return (
        f"{reason}, so an agent that can send requests to it can read the fault from "
        "the API"
    )


async def token_opens(server: Server, evaluation_id: str, token: str) -> bool:
    """Whether a token is the one of an evaluation.

    Args:
        server: The server.
        evaluation_id: The evaluation.
        token: The token.
    """
    try:
        key = run_key(evaluation_id)
    except NotFound:
        return False
    async with server.database.read() as connection:
        row = await evaluation_tables.get(connection, key)
    return row is not None and secrets.compare_digest(row["token_hash"], _hash(token))


async def call(
    server: Server,
    evaluation_id: str,
    tool: str,
    arguments: Mapping[str, Any],
    work: Tool,
    waits: bool = True,
) -> Dict[str, Any]:
    """Carries out a call of the agent, and keeps it with its answer. The calls of one
    evaluation take turns.

    Args:
        server: The server.
        evaluation_id: The evaluation.
        tool: The name of the tool.
        arguments: What the agent gave.
        work: What the tool does.
        waits: Whether it needs the simulation to stand still first.

    Returns:
        Dict[str, Any]: The answer. When the simulation is still busy after `WAIT`, its
            `status` says so, and the call does not count.

    Raises:
        ServerError: If the evaluation has ended, or the tool refuses the call.
    """
    # A client that gives up must not leave a call that took effect and is not kept
    task = asyncio.create_task(
        _call(server, run_key(evaluation_id), tool, arguments, work, waits)
    )
    server.evaluation_calls.add(task)
    task.add_done_callback(server.evaluation_calls.discard)
    task.add_done_callback(lambda done: done.cancelled() or done.exception())
    return await asyncio.shield(task)


async def _call(
    server: Server,
    run_id: str,
    tool: str,
    arguments: Mapping[str, Any],
    work: Tool,
    waits: bool,
) -> Dict[str, Any]:
    async with server.evaluation_turns.turn(run_id):
        deadline = time.monotonic() + WAIT
        row = await _read(server, run_id)
        if row["status"] != "open" or evaluation_tables.has_ended(row):
            raise Conflict(_ENDED)
        refusal: Optional[ServerError] = None
        answer: Any = None
        if waits:
            row = await _settled(server, run_id, deadline)
        busy = waits and _is_busy(row)
        not_seen = busy and row["step_not_seen"]
        if not busy:
            try:
                asked = Asked(server, row, deadline)
                # The agent was told to call `advance` again to wait for that step
                again = tool == "advance" and row["step_not_seen"]
                answer = progress(asked) if again else await work(asked)
            except ServerError as exc:
                refusal = exc
            if isinstance(answer, _Busy):
                busy = not_seen = True
        if busy:
            answer = {"status": _busy_text(row)}
        if not waits or refusal is not None:
            not_seen = row["step_not_seen"]
        kept = _Kept(tool, arguments, answer, refusal, busy, not_seen)
        await _keep(server, run_id, kept)
    if refusal is not None:
        raise refusal
    return answer


class _Busy:
    """What `advance` gives when the simulation has not reached the time yet."""


class _Kept(NamedTuple):
    """What is stored of a call: whether the simulation was still busy, and whether the
    agent has yet to see the end of the step that it asked for."""

    tool: str
    arguments: Mapping[str, Any]
    answer: Any
    refusal: Optional[ServerError]
    busy: bool
    not_seen: bool


def _is_busy(row: Mapping[str, Any]) -> bool:
    return row["observation"] is None or row["asked"] > row["seen"]


def _busy_text(row: Mapping[str, Any]) -> str:
    return (
        "the simulation has not started yet; call advance again to wait for it"
        if row["observation"] is None
        else "still advancing; call advance again to wait for it"
    )


async def _read(server: Server, run_id: str) -> Dict[str, Any]:
    async with server.database.read() as connection:
        row = await evaluation_tables.get(connection, run_id)
    if row is None:
        raise NotFound(f"there is no evaluation {run_id!r}")
    return row


async def _settled(server: Server, run_id: str, deadline: float) -> Dict[str, Any]:
    """The evaluation once its simulation stands still, or as it is at the deadline."""
    looks = 0
    while True:
        # The whole row can be hundreds of kilobytes, so it is read once, at the end
        async with server.database.read() as connection:
            now = await evaluation_tables.standing(connection, run_id)
        if now is None:
            raise NotFound(f"there is no evaluation {run_id!r}")
        if evaluation_tables.has_ended(now):
            raise Conflict(_ENDED)
        if not _is_busy(now) or time.monotonic() >= deadline:
            return await _read(server, run_id)
        # Most steps end within a second
        looks += 1
        await asyncio.sleep(_LOOK_EVERY if looks < 20 else 5 * _LOOK_EVERY)


async def _keep(server: Server, run_id: str, call: _Kept) -> None:
    """Stores a call, and ends the evaluation when it was the last one."""
    now = utc_now()
    async with server.database.write() as work:
        row = await evaluation_tables.get(work.connection, run_id)
        if row is None:
            return
        values: Dict[str, Any] = {"last_call_at": now, "step_not_seen": call.not_seen}
        if not call.busy:
            values["calls"] = row["calls"] + 1
            await evaluation_tables.add_call(
                work.connection,
                {
                    "run_id": run_id,
                    "called_at": now,
                    "tool": call.tool,
                    "arguments": dict(call.arguments),
                    "answer": str(call.refusal)
                    if call.refusal
                    else orjson.dumps(call.answer).decode(),
                    "refused": call.refusal is not None,
                },
            )
        await evaluation_tables.update(work.connection, run_id, values)
        used = values.get("calls", 0) >= row["block"]["max_calls"]
        if used and row["status"] == "open":
            await _end(server, work, row, "expired")


async def _end(server: Server, work: Any, row: Mapping[str, Any], status: str) -> None:
    """Ends an evaluation without an answer, and its run."""
    values = {"status": status, "ended_at": utc_now()}
    if status == "expired":
        values["score"] = 0.0
    await evaluation_tables.update(work.connection, row["run_id"], values)
    run = await repositories.get_run(work.connection, row["run_id"], lock=True)
    if run is not None and run["status"] not in domain.ENDED:
        await services.end_run(server, work, run)


async def settle(server: Server) -> None:
    """Ends the evaluations whose agent has been silent for too long, and makes those
    void whose run has ended by itself, because the agent did not cause that.

    Args:
        server: The server.
    """
    async with server.database.read() as connection:
        rows = await evaluation_tables.unfinished(connection)
    for run_id in server.evaluation_steps.keys() - {row["run_id"] for row in rows}:
        del server.evaluation_steps[run_id]
    if not rows:
        return
    async with server.database.write() as work:
        # Read again, now that nothing else writes
        for row in await evaluation_tables.unfinished(work.connection):
            if evaluation_tables.has_ended(row):
                await _end(server, work, row, "void")
            elif _is_stuck(server, row):
                logger.warning(
                    "Run %s: its simulation did not come to the end of a step in %d "
                    "minutes, so the evaluation is void.",
                    row["run_id"],
                    _LONGEST_STEP / 60,
                )
                await _end(server, work, row, "void")
            elif server.evaluation_turns.is_taken(row["run_id"]):
                continue  # the agent is not silent: a call of it is going on
            elif row["status"] == "open" and not _is_busy(row):
                heard = max(filter(None, (row["last_call_at"], row["started_at"])))
                if utc_now() - heard > timedelta(seconds=row["block"]["idle"]):
                    await _end(server, work, row, "expired")


def _is_stuck(server: Server, row: Mapping[str, Any]) -> bool:
    """Whether a running simulation has worked on one step for longer than any should
    take, such as one that a fault has put into a loop without simulated time."""
    steps, run_id = server.evaluation_steps, row["run_id"]
    if row["status"] != "open" or row["run_status"] != "running" or not _is_busy(row):
        steps.pop(run_id, None)
        return False
    asked, since = steps.get(run_id, (None, 0.0))
    if asked != row["asked"]:
        steps[run_id] = row["asked"], time.monotonic()
        return False
    return time.monotonic() - since > _LONGEST_STEP


# What the tools do


async def advance(asked: Asked, seconds: float) -> Any:
    """Runs the simulation on, and waits until it stands still again.

    Args:
        asked: The call.
        seconds: How long, in seconds of simulation time.
    """
    await _command(asked, {"type": "advance", "seconds": seconds})
    row = await _settled(asked.server, asked.row["run_id"], asked.deadline)
    if _is_busy(row):
        return _Busy()
    return progress(Asked(asked.server, row, asked.deadline))


def progress(asked: Asked) -> Dict[str, Any]:
    """Where the simulation stands, and what else the agent may do.

    Args:
        asked: The call.
    """
    seen = asked.seen
    return {
        "status": "ended" if seen["ended"] else "waiting for you",
        "sim_ts": seen["sim_ts"],
        "until": seen["until"],
        "calls_left": asked.calls_left,
        "readings": seen["readings"],
    }


async def _command(asked: Asked, command: Dict[str, Any], **values: Any) -> None:
    """Gives the run its next command, and stores what goes with it."""
    row = asked.row
    number = row["asked"] + 1
    async with asked.server.database.write() as work:
        await evaluation_tables.update(
            work.connection, row["run_id"], {"asked": number, **values}
        )
        await asked.server.executor.command(
            work, row["run_id"], {**command, "number": number}
        )


def task(asked: Asked) -> Dict[str, Any]:
    """What the agent is told to do.

    Args:
        asked: The call.
    """
    block, pattern = asked.row["block"], asked.pattern
    return {
        "task": block["task"],
        "simulation": pattern.description if pattern else "",
        "possible_faults": [*sorted(block["faults"]), NO_FAULT],
        "until": block["until"],
        "goal": block["goal"],
        "calls_left": asked.calls_left,
    }


def parameters(asked: Asked) -> List[Dict[str, Any]]:
    """The parameters that the agent may change, with the values it knows.

    Args:
        asked: The call.
    """
    pattern = asked.pattern
    adjustable = pattern.adjustable if pattern else {}
    return [
        _parameter(asked, path, limits) for path, limits in sorted(adjustable.items())
    ]


def parameter(asked: Asked, path: str) -> Dict[str, Any]:
    """One of them.

    Args:
        asked: The call.
        path: Its path.

    Raises:
        Invalid: If the agent may not change it.
    """
    return _parameter(asked, path, limits_of(asked.pattern, path))


def _parameter(asked: Asked, path: str, limits: schemas.Limits) -> Dict[str, Any]:
    named = readings.parameter(path, asked.row["sim_id"], None)
    return {
        "path": path,
        "label": named.label,
        "unit": limits.unit or named.unit,
        "value": asked.shown(path),
        "min": limits.min,
        "max": limits.max,
        "max_step": limits.max_step,
    }


async def set_parameter(
    asked: Asked, path: str, value: Any, reason: Optional[str]
) -> Dict[str, Any]:
    """Changes a parameter at the time at which the simulation stands. No answer says
    what the value was, because a fault may have changed it.

    Args:
        asked: The call.
        path: The parameter's path.
        value: Its new value.
        reason: Why, for the log.

    Raises:
        Invalid: If the value is outside the limits, or the model refuses it.
    """
    limits = limits_of(asked.pattern, path)
    check_range(path, value, limits)
    held = asked.shown(path)
    value = domain.check_params(asked.row["registry_paths"], {path: value})[path]
    check_step(path, held, value, limits)
    server, run_id = asked.server, asked.row["run_id"]
    answer = await server.executor.change(
        run_id, [(path, value)], "the agent", reason, WAIT
    )
    if answer["rejected"]:
        # The reason can hold a value that the fault has changed
        raise Invalid(f"the model does not take {value!r} for {path}")
    if answer["ended"]:
        raise Conflict("the simulation did not answer; look at it again")
    # A run that has not answered yet still makes the change, so the next step
    # counts from it
    async with server.database.write() as work:
        held_now = {**asked.row["held"], path: value}
        await evaluation_tables.update(work.connection, run_id, {"held": held_now})
    if answer["pending"]:
        raise Conflict("the simulation did not answer; look at it again")
    return {"path": path, "value": value, "sim_ts": asked.seen["sim_ts"]}


async def submit(asked: Asked, fault: str, began_at: Optional[float]) -> Dict[str, Any]:
    """Takes the answer, which ends the agent's access. The run then goes on to its end
    when the goal has to be measured.

    Args:
        asked: The call.
        fault: What is wrong, or `none`.
        began_at: The simulation time at which it began.

    Raises:
        Invalid: If the fault is not one of the possible ones.
    """
    row, seen = asked.row, asked.seen
    names = [*sorted(row["block"]["faults"]), NO_FAULT]
    if fault not in names:
        raise Invalid(f"fault is one of {', '.join(names)}, got {fault!r}")
    answer = {"fault": fault, "began_at": began_at, "sim_ts": seen["sim_ts"]}
    values: Dict[str, Any] = {"answer": answer, "status": "answered"}
    measure = None
    if scoring.needs_goal(row["block"], row["fault"], answer):
        measure = row["block"]["goal"]["measure"]
    else:
        planted = scoring.Planted(row["fault"], row["fault_at"])
        clock = seen["start"], seen["until"]
        points, parts = scoring.score(row["block"], planted, answer, clock, None)
        values.update(score=points, parts=parts, ended_at=utc_now())
    await _command(asked, {"type": "finish", "measure": measure}, **values)
    return {"status": "answered"}
