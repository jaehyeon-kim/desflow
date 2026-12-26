"""The routes of the evaluations of AI agents."""

from typing import Annotated, List, Optional

from fastapi import APIRouter, Depends, Query

from desflow.server import auth, evaluations, schemas, views
from desflow.server.auth import get_server
from desflow.server.context import Server

router = APIRouter(prefix="/evaluations", tags=["evaluations"])
Running = Annotated[Server, Depends(get_server)]


@router.post("", status_code=201)
async def start_evaluation(
    server: Running, request: schemas.EvaluationRequest
) -> schemas.EvaluationStarted:
    """Starts a run in which a fault is planted, or none, as the `evaluation` block of
    the simulation says. The run waits for an agent that calls the tools at `path` with
    the `token`."""
    request.actor = auth.actor(server.settings, request.actor)
    return await evaluations.start(server, request)


@router.get("")
async def list_evaluations(
    server: Running,
    simulation: Optional[str] = None,
    limit: Annotated[int, Query(ge=1, le=views.MAX_RUNS_LISTED)] = 50,
) -> List[schemas.EvaluationSummary]:
    """Evaluations, newest first, with their scores."""
    return await views.list_evaluations(server, simulation, limit)


@router.get("/{evaluation_id}")
async def get_evaluation(
    server: Running, evaluation_id: str
) -> schemas.EvaluationDetail:
    """An evaluation: the planted fault, the answer, the score with its parts, and every
    call the agent made."""
    return await views.get_evaluation(server, evaluation_id)
