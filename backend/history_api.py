import asyncio
from contextlib import closing
from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, StrictBool
from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncConnection

from backend.database import api_connection
from backend.ingestion import HISTORY_WRITE_LOCK, IngestionError, read_source_records
from backend.local_api import require_local_request
from backend.models import Event, HistoryClear, IngestionCheckpoint, InitialHistoryImport, Project, Prompt, Session
from backend.providers.discovery import discover_transcripts

router = APIRouter(prefix="/history", tags=["Geçmiş"], dependencies=[Depends(require_local_request)])
DatabaseConnection = Annotated[AsyncConnection, Depends(api_connection)]
_HISTORY_TABLES = (Event, Prompt, IngestionCheckpoint, Session, Project)


class HistoryStorage(BaseModel):
    allocated_bytes: int
    sessions: int
    prompts: int
    events: int


class ClearHistoryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    confirm: StrictBool


class ClearHistoryResult(BaseModel):
    deleted_sessions: int
    deleted_prompts: int
    deleted_events: int


def _source_boundaries() -> dict[str, dict[str, int]]:
    positions: dict[str, dict[str, int]] = {}
    for transcript in discover_transcripts():
        last = -1
        try:
            with closing(read_source_records(transcript)) as records:
                for record in records:
                    last = record.source.source_position
        except (IngestionError, OSError):
            continue
        positions.setdefault(transcript.provider, {})[transcript.source_stream] = last + 1
    return positions


def _remember_boundary(positions: dict[str, dict[str, int]], provider: str, stream: str, position: int) -> None:
    streams = positions.setdefault(provider, {})
    streams[stream] = max(streams.get(stream, 0), position)


@router.get("/storage")
async def history_storage(connection: DatabaseConnection) -> HistoryStorage:
    allocated = sum(func.pg_total_relation_size(func.to_regclass(table.__tablename__)) for table in _HISTORY_TABLES)
    result = await connection.execute(select(
        allocated.label("allocated_bytes"),
        select(func.count()).select_from(Session).scalar_subquery().label("sessions"),
        select(func.count()).select_from(Prompt).scalar_subquery().label("prompts"),
        select(func.count()).select_from(Event).scalar_subquery().label("events"),
    ))
    return HistoryStorage(**result.mappings().one())


@router.post("/clear")
async def clear_history(body: ClearHistoryRequest, connection: DatabaseConnection) -> ClearHistoryResult:
    if not body.confirm:
        raise HTTPException(status_code=422, detail="Geçmişi temizlemek için onay gerekiyor.")
    async with connection.begin():
        await connection.execute(select(func.pg_advisory_xact_lock(HISTORY_WRITE_LOCK)))
        cleared_at = datetime.now(UTC)
        positions = await connection.scalar(select(HistoryClear.positions).where(HistoryClear.id == 1)) or {}
        for provider, streams in (await asyncio.to_thread(_source_boundaries)).items():
            for stream, position in streams.items():
                _remember_boundary(positions, provider, stream, position)
        checkpoints = await connection.execute(
            select(Session.provider, IngestionCheckpoint.source_stream, IngestionCheckpoint.next_position)
            .join(Session, Session.id == IngestionCheckpoint.session_id)
        )
        for provider, stream, position in checkpoints:
            _remember_boundary(positions, provider, stream, position)

        boundary = insert(HistoryClear).values(id=1, cleared_at=cleared_at, positions=positions)
        await connection.execute(boundary.on_conflict_do_update(
            index_elements=[HistoryClear.id],
            set_={"cleared_at": boundary.excluded.cleared_at, "positions": boundary.excluded.positions},
        ))
        scan = insert(InitialHistoryImport).values(id=1, imported_sessions=0, scanned_through=cleared_at)
        await connection.execute(scan.on_conflict_do_update(
            index_elements=[InitialHistoryImport.id],
            set_={"scanned_through": func.greatest(InitialHistoryImport.scanned_through, scan.excluded.scanned_through)},
        ))
        deleted = {}
        for table in _HISTORY_TABLES:
            result = await connection.execute(delete(table))
            deleted[table] = result.rowcount
    return ClearHistoryResult(
        deleted_sessions=deleted[Session], deleted_prompts=deleted[Prompt], deleted_events=deleted[Event],
    )
