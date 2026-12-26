from collections.abc import AsyncIterator
from datetime import datetime
from typing import Annotated

from asyncpg import PostgresError
from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from backend.models import Event, Project, Prompt, Session
from backend.providers.adapter import EventDetails, EventKind, PromptLink, Provider, ResultStatus

_MAX_ID = 2**63 - 1
SessionId = Annotated[int, Path(ge=1, le=_MAX_ID)]

router = APIRouter(prefix="/sessions", tags=["Oturumlar"])


class SessionSummary(BaseModel):
    id: int
    provider: Provider
    project_id: int | None
    project_name: str | None
    parent_session_id: int | None


class PromptSummary(BaseModel):
    id: int
    session_id: int
    text: str | None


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


@router.get("")
async def list_sessions(connection: DatabaseConnection) -> list[SessionSummary]:
    rows = await connection.execute(
        select(
            Session.id,
            Session.provider,
            Session.project_id,
            Project.display_name.label("project_name"),
            Session.parent_session_id,
        )
        .outerjoin(Project, Session.project_id == Project.id)
        .order_by(Session.id.desc())
    )
    return [SessionSummary(**row) for row in rows.mappings()]


@router.get("/{session_id}/prompts")
async def list_prompts(session_id: SessionId, connection: DatabaseConnection) -> list[PromptSummary]:
    await _require_session(connection, session_id)
    rows = await connection.execute(
        select(Prompt.id, Prompt.session_id, Prompt.text)
        .where(Prompt.session_id == session_id)
        .order_by(Prompt.source_stream, Prompt.source_position, Prompt.source_item_index, Prompt.id)
    )
    return [PromptSummary(**row) for row in rows.mappings()]


@router.get("/{session_id}/events")
async def list_events(
    session_id: SessionId,
    connection: DatabaseConnection,
    prompt_id: Annotated[int | None, Query(ge=1, le=_MAX_ID)] = None,
) -> list[SessionEvent]:
    await _require_session(connection, session_id)
    statement = select(Event.__table__).where(Event.session_id == session_id)
    if prompt_id is not None:
        prompt = await connection.scalar(
            select(Prompt.id).where(Prompt.session_id == session_id, Prompt.id == prompt_id)
        )
        if prompt is None:
            raise HTTPException(status_code=404, detail="Bu oturumda prompt bulunamadı.")
        statement = statement.where(Event.prompt_id == prompt_id)
    rows = await connection.execute(statement.order_by(
        Event.source_stream, Event.source_position, Event.source_item_index, Event.source_event_index, Event.id,
    ))
    return [SessionEvent(**row) for row in rows.mappings()]
