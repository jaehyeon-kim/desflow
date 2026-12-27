"""The routes of the runs."""

import asyncio
import time
from datetime import datetime
from typing import Annotated, Any, AsyncIterator, List, Literal, Optional

from fastapi import APIRouter, Depends, Header, Query, Response
from fastapi.responses import PlainTextResponse, StreamingResponse

from desflow.server import auth, schemas, services, views
from desflow.server.auth import get_server
from desflow.server.child import protocol
from desflow.server.context import Server
from desflow.server.errors import Invalid

router = APIRouter(prefix="/runs", tags=["runs"])
Running = Annotated[Server, Depends(get_server)]
Format = Literal["json", "csv"]

RECORD_TYPES = ("event", "telemetry", "label")
STREAM_TYPES = (*RECORD_TYPES, "change", "status")
_LOOK_EVERY = 0.2
# A line this often keeps a proxy from closing a stream with nothing to send
_ALIVE_EVERY = 15.0


@router.post("", status_code=201)
async def start_run(
    server: Running, request: schemas.RunRequest, response: Response
) -> schemas.RunStarted:
    """Starts a run. A `request_key` that was used before gives the run it started,
    with the status 200, so a caller can safely send its request again."""
    request.actor = auth.actor(server.settings, request.actor)
    run, new = await services.start_run(server, request, "api")
    if not new:
        response.status_code = 200
    return run


@router.get("")
async def list_runs(
    server: Running,
    simulation: Optional[str] = None,
    status: Optional[str] = None,
    schedule_id: Optional[int] = None,
    ended_after: Optional[datetime] = None,
    limit: Annotated[int, Query(ge=1, le=views.MAX_RUNS_LISTED)] = 50,
    before: Optional[str] = None,
) -> List[schemas.RunSummary]:
    """Runs, newest first. `status` is one status or several, such as `failed,lost`, and
    `active` stands for every one of a run that has not ended. `ended_after` leaves out
    the runs that ended before it or have not ended, and `before` is the last run of the
    page before."""
    return await views.list_runs(
        server, simulation, status, schedule_id, limit, before, ended_after
    )


@router.get("/{run_id}")
async def get_run(server: Running, run_id: str) -> schemas.RunDetail:
    """Everything about a run, with its current values while it is active."""
    return await views.get_run(server, run_id)


@router.post("/{run_id}/stop")
async def stop_run(
    server: Running, run_id: str, response: Response
) -> schemas.RunStatus:
    """Stops a run once its sinks have written their records, or cancels one that is
    still queued. The status is 202 while the run stops, and 200 for a cancelled one."""
    run = await services.stop_run(server, run_id)
    response.status_code = 202 if run.status == "stopping" else 200
    return run


@router.patch("/{run_id}/params")
async def change_params(
    server: Running, run_id: str, request: schemas.ParamsRequest, response: Response
) -> schemas.ParamsResult:
    """Changes parameters of a run while it runs. The status is 202 when the run has
    not answered for each value in time."""
    request.actor = auth.actor(server.settings, request.actor)
    result = await services.change_params(server, run_id, request)
    if result.pending:
        response.status_code = 202
    return result


@router.get("/{run_id}/changes")
async def get_changes(server: Running, run_id: str) -> List[schemas.ParamChange]:
    """The parameter changes a run applied, oldest first."""
    return await views.get_changes(server, run_id)


@router.get("/{run_id}/graph")
async def get_run_graph(server: Running, run_id: str) -> schemas.RunGraph:
    """The model as a graph, each part with its present parameters, readings and state,
    during the run and after it."""
    return await views.get_run_graph(server, run_id)


@router.get("/{run_id}/telemetry", response_model=schemas.TelemetryHistory)
async def get_telemetry(
    server: Running,
    run_id: str,
    path_id: Annotated[Optional[List[str]], Query()] = None,
    format: Format = "json",
) -> Any:
    """The telemetry over the whole run, shortened, during the run and after it."""
    history = await views.get_history(server, run_id, path_id)
    return _csv(views.history_csv(history)) if format == "csv" else history


@router.get("/{run_id}/movements")
async def get_movements(server: Running, run_id: str) -> schemas.Movements:
    """The way of every entity through a run that has ended, with each wait and service,
    and each change of the resources, stores and containers. The record of a long run ends
    after 10,000 tasks or 50,000 changes."""
    return await views.get_movements(server, run_id)


@router.get("/{run_id}/records", response_model=List[schemas.LiveRecord])
async def get_records(
    server: Running,
    run_id: str,
    types: str = ",".join(RECORD_TYPES),
    limit: Annotated[int, Query(ge=1)] = 5000,
    format: Format = "json",
) -> Any:
    """The newest records the server holds of a run, which are a sample: the run's
    sinks have them all."""
    kinds = _types(types, RECORD_TYPES)
    records = await views.get_records(server, run_id, kinds, limit)
    return _csv(views.records_csv(records)) if format == "csv" else records


@router.get("/{run_id}/log", response_class=PlainTextResponse)
async def get_log(
    server: Running, run_id: str, tail: Annotated[int, Query(ge=1)] = 200
) -> str:
    """The last lines of what the run printed and logged."""
    return await views.get_log(server, run_id, tail)


@router.get(
    "/{run_id}/stream",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def stream(
    server: Running,
    run_id: str,
    types: str = ",".join(STREAM_TYPES),
    last_event_id: Annotated[Optional[int], Header()] = None,
) -> StreamingResponse:
    """A run's records, changes and statuses as server-sent events, from the oldest
    the server holds or from the one after `Last-Event-ID`. It ends with the run."""
    kinds = _types(types, STREAM_TYPES)
    await views.run_row(server, run_id)
    return StreamingResponse(
        _events(server, run_id, kinds, last_event_id or 0),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


async def _events(
    server: Server, run_id: str, kinds: List[str], number: int
) -> AsyncIterator[bytes]:
    quiet_since = time.monotonic()
    while True:
        row = await views.run_row(server, run_id)
        live = await server.executor.live(row["run_id"])
        if live is not None:
            break
        if row["status"] != "queued":
            # Its records have been freed, or it was cancelled in the queue
            if "status" in kinds:
                data = {"status": row["status"], "error": row["error"]}
                yield _event(number + 1, "status", data)
            return
        yield b": waiting for the run to start\n\n"
        await asyncio.sleep(1.0)
    while True:
        # Read first: what is added before the end is then still sent
        found = await server.executor.live(row["run_id"])
        live = found or live
        ended, newest = found is None or live.ended, live.last_number
        for item in live.since(number, kinds):
            yield _event(*item)
            newest = max(newest, item[0])
            quiet_since = time.monotonic()
        number = newest
        if ended:
            return
        if time.monotonic() - quiet_since > _ALIVE_EVERY:
            quiet_since = time.monotonic()
            yield b": no new records\n\n"
        await asyncio.sleep(_LOOK_EVERY)


def _event(number: int, kind: str, data: Any) -> bytes:
    head = f"id: {number}\nevent: {kind}\ndata: ".encode()
    return head + protocol.encode(data) + b"\n\n"


def _types(text: str, allowed: "tuple[str, ...]") -> List[str]:
    kinds = [kind.strip() for kind in text.split(",") if kind.strip()]
    unknown = [kind for kind in kinds if kind not in allowed]
    if unknown or not kinds:
        raise Invalid(f"types is one or more of {', '.join(allowed)}, got {text!r}")
    return kinds


def _csv(text: str) -> Response:
    return Response(text, media_type="text/csv; charset=utf-8")
