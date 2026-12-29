import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated

from asyncpg import PostgresError
from fastapi import APIRouter, Depends, Header, HTTPException, Path, Query, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, computed_field
from sqlalchemy import ColumnElement, Select, case, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from backend.models import Event, Project, Prompt, Session
from backend.project_identity import identify_file
from backend.providers.adapter import EventDetails, EventKind, PromptLink, Provider, ResultStatus, WorkState

_MAX_ID = 2**63 - 1
_POLL_SECONDS = 0.25
_BATCH_SIZE = 100
_HEARTBEAT_SECONDS = 10
_LOGGER = logging.getLogger(__name__)
SessionId = Annotated[int, Path(ge=1, le=_MAX_ID)]
PromptFilter = Annotated[int | None, Query(ge=1, le=_MAX_ID)]

router = APIRouter(prefix="/sessions", tags=["Oturumlar"])


class SessionSummary(BaseModel):
    id: int
    provider: Provider
    project_id: int | None
    project_name: str | None
    parent_session_id: int | None
    state: WorkState


class PromptSummary(BaseModel):
    id: int
    session_id: int
    text: str | None
    state: WorkState


class SessionEvent(BaseModel):
    id: int
    session_id: int
    prompt_id: int | None
    prompt_link: PromptLink
    kind: EventKind
    occurred_at: datetime | None
    source_stream: str
    source_position: int
    source_item_index: int
    source_event_index: int
    call_ref: str | None
    result_status: ResultStatus | None
    details: EventDetails

    @computed_field
    @property
    def file_identity(self) -> str | None:
        if self.kind == "file_activity":
            return identify_file(self.details.file_path, self.details.cwd)
        return None


async def _connection(request: Request, response: Response) -> AsyncIterator[AsyncConnection]:
    response.headers["Cache-Control"] = "no-store"
    engine: AsyncEngine = request.app.state.database_engine
    try:
        async with engine.connect() as connection:
            yield connection
    except (OSError, PostgresError, SQLAlchemyError):
        raise HTTPException(status_code=503, detail="Veritabanına bağlanılamadı.") from None


DatabaseConnection = Annotated[AsyncConnection, Depends(_connection)]


async def _require_session(connection: AsyncConnection, session_id: int) -> None:
    if await connection.scalar(select(Session.id).where(Session.id == session_id)) is None:
        raise HTTPException(status_code=404, detail="Oturum bulunamadı.")


async def _require_event_scope(
    connection: AsyncConnection, session_id: int, prompt_id: int | None
) -> None:
    await _require_session(connection, session_id)
    if prompt_id is not None:
        prompt = await connection.scalar(
            select(Prompt.id).where(Prompt.session_id == session_id, Prompt.id == prompt_id)
        )
        if prompt is None:
            raise HTTPException(status_code=404, detail="Bu oturumda prompt bulunamadı.")


def _scoped_events(statement: Select, session_id: int, prompt_id: int | None) -> Select:
    statement = statement.where(Event.session_id == session_id)
    if prompt_id is not None:
        statement = statement.where(Event.prompt_id == prompt_id)
    return statement


def _prompt_state() -> ColumnElement[str]:
    state = Event.details["state"].as_string()
    latest = (
        select(case((state.in_(("running", "waiting", "completed")), state), else_="unknown"))
        .where(
            Event.session_id == Prompt.session_id,
            Event.prompt_id == Prompt.id,
            Event.source_stream == Prompt.source_stream,
            Event.kind == "prompt_state_changed",
        )
        .order_by(Event.source_position.desc(), Event.source_item_index.desc(), Event.source_event_index.desc())
        .limit(1)
        .scalar_subquery()
    )
    return func.coalesce(latest, "unknown")


@router.get("")
async def list_sessions(connection: DatabaseConnection) -> list[SessionSummary]:
    prompt_states = select(Prompt.session_id, _prompt_state().label("state")).subquery()
    state = prompt_states.c.state
    session_states = (
        select(
            prompt_states.c.session_id,
            case(
                (func.bool_or(state == "running"), "running"),
                (func.bool_or(state == "waiting"), "waiting"),
                (func.bool_and(state == "completed"), "completed"),
                else_="unknown",
            ).label("state"),
        )
        .group_by(prompt_states.c.session_id)
        .subquery()
    )
    rows = await connection.execute(
        select(
            Session.id,
            Session.provider,
            Session.project_id,
            Project.display_name.label("project_name"),
            Session.parent_session_id,
            func.coalesce(session_states.c.state, "unknown").label("state"),
        )
        .outerjoin(Project, Session.project_id == Project.id)
        .outerjoin(session_states, Session.id == session_states.c.session_id)
        .order_by(Session.id.desc())
    )
    return [SessionSummary(**row) for row in rows.mappings()]


@router.get("/{session_id}/prompts")
async def list_prompts(session_id: SessionId, connection: DatabaseConnection) -> list[PromptSummary]:
    await _require_session(connection, session_id)
    rows = await connection.execute(
        select(Prompt.id, Prompt.session_id, Prompt.text, _prompt_state().label("state"))
        .where(Prompt.session_id == session_id)
        .order_by(Prompt.source_stream, Prompt.source_position, Prompt.source_item_index, Prompt.id)
    )
    return [PromptSummary(**row) for row in rows.mappings()]


@router.get("/{session_id}/events")
async def list_events(
    session_id: SessionId,
    connection: DatabaseConnection,
    prompt_id: PromptFilter = None,
) -> list[SessionEvent]:
    await _require_event_scope(connection, session_id, prompt_id)
    statement = _scoped_events(select(Event.__table__), session_id, prompt_id)
    rows = await connection.execute(statement.order_by(
        Event.source_stream, Event.source_position, Event.source_item_index, Event.source_event_index, Event.id,
    ))
    return [SessionEvent(**row) for row in rows.mappings()]


@dataclass(frozen=True, slots=True)
class _EventSubscription:
    session_id: int
    prompt_id: int | None
    after_id: int


async def _open_event_subscription(
    session_id: SessionId,
    connection: Annotated[AsyncConnection, Depends(_connection, scope="function")],
    prompt_id: PromptFilter = None,
    after_id: Annotated[int | None, Query(ge=0, le=_MAX_ID)] = None,
    last_event_id: Annotated[int | None, Header(alias="Last-Event-ID", ge=0, le=_MAX_ID)] = None,
) -> _EventSubscription:
    await _require_event_scope(connection, session_id, prompt_id)
    if last_event_id is not None:
        after_id = last_event_id
    if after_id is None:
        last_event = _scoped_events(select(func.max(Event.id)), session_id, prompt_id)
        after_id = (await connection.scalar(last_event)) or 0
    return _EventSubscription(session_id, prompt_id, after_id)


async def _event_stream(engine: AsyncEngine, subscription: _EventSubscription) -> AsyncIterator[str]:
    cursor = subscription.after_id
    statement = _scoped_events(select(Event.__table__), subscription.session_id, subscription.prompt_id)
    statement = statement.order_by(Event.id).limit(_BATCH_SIZE)
    database_unavailable = False
    loop = asyncio.get_running_loop()
    heartbeat_at = loop.time() + _HEARTBEAT_SECONDS
    yield ": connected\n\n"

    while True:
        delay = _POLL_SECONDS
        try:
            async with engine.connect() as connection:
                result = await connection.execute(statement.where(Event.id > cursor))
                rows = result.mappings().all()
        except (OSError, PostgresError, SQLAlchemyError):
            if not database_unavailable:
                _LOGGER.warning("Canlı olaylar veritabanından okunamadı.")
                database_unavailable = True
            rows = ()
            delay = 1
        else:
            database_unavailable = False

        for row in rows:
            event = SessionEvent(**row)
            cursor = event.id
            yield f"id: {cursor}\nevent: session_event\ndata: {event.model_dump_json()}\n\n"

        now = loop.time()
        if now >= heartbeat_at:
            yield ": keepalive\n\n"
            heartbeat_at = now + _HEARTBEAT_SECONDS
        if len(rows) < _BATCH_SIZE:
            await asyncio.sleep(delay)


@router.get(
    "/{session_id}/events/stream",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def stream_events(
    request: Request,
    subscription: Annotated[_EventSubscription, Depends(_open_event_subscription)],
) -> StreamingResponse:
    engine: AsyncEngine = request.app.state.database_engine
    return StreamingResponse(
        _event_stream(engine, subscription),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )
