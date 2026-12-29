import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime, timedelta
from threading import Event
from typing import Literal

from asyncpg import PostgresError
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from backend.ingestion import IngestionError, ingest_transcript, read_source_records
from backend.models import IngestionCheckpoint, InitialHistoryImport, Session
from backend.providers.adapter import NormalizedEvent, NormalizedSession, SessionReference
from backend.providers.claude import ClaudeAdapter
from backend.providers.codex import CodexAdapter
from backend.providers.discovery import Transcript, discover_transcripts

_LOGGER = logging.getLogger(__name__)
_HISTORY_BATCH_SIZE = 100


class HistoryImportProgress(BaseModel):
    status: Literal["scanning", "importing", "completed", "failed"] = "scanning"
    eligible_sessions: int = 0
    imported_sessions: int = 0
    failed_files: int = 0


def _scan_transcript(
    transcript: Transcript,
    cutoff: datetime,
    now: datetime,
    known: dict[SessionReference, dict[str, int]],
    stopping: Event,
) -> frozenset[SessionReference]:
    adapter = CodexAdapter() if transcript.provider == "codex" else ClaudeAdapter()
    sessions = set()
    seen = set()
    last_position = -1
    for record in read_source_records(transcript):
        if stopping.is_set():
            return frozenset()
        last_position = record.source.source_position
        for output in adapter.normalize(record):
            if isinstance(output, NormalizedSession):
                seen.add(output.session)
            if output.session not in known and isinstance(output, NormalizedEvent) and output.occurred_at is not None:
                if cutoff <= output.occurred_at <= now:
                    sessions.add(output.session)
    for session in seen:
        if session in known and last_position >= known[session].get(transcript.source_stream, 0):
            sessions.add(session)
    return frozenset(sessions)


async def _import_history(
    engine: AsyncEngine,
    progress: HistoryImportProgress,
    stopping: Event,
    batch_slot: Callable[[], AbstractAsyncContextManager[None]],
) -> None:
    try:
        now = datetime.now(UTC)
        async with engine.connect() as connection:
            previous = (await connection.execute(
                select(InitialHistoryImport.scanned_through).where(InitialHistoryImport.id == 1)
            )).one_or_none()
            known: dict[SessionReference, dict[str, int]] = {}
            if previous is not None:
                rows = await connection.execute(
                    select(Session.provider, Session.provider_session_id,
                           IngestionCheckpoint.source_stream, IngestionCheckpoint.next_position)
                    .outerjoin(IngestionCheckpoint, IngestionCheckpoint.session_id == Session.id)
                )
                for provider, session_id, stream, position in rows:
                    checkpoints = known.setdefault(SessionReference(provider, session_id), {})
                    if stream is not None:
                        checkpoints[stream] = position
        previous_boundary = previous.scanned_through if previous is not None else None
        cutoff = previous_boundary if previous_boundary is not None else now - timedelta(hours=72)
        candidates = []
        eligible = set()
        for transcript in await asyncio.to_thread(discover_transcripts):
            try:
                sessions = await asyncio.to_thread(_scan_transcript, transcript, cutoff, now, known, stopping)
            except (IngestionError, OSError):
                progress.failed_files += 1
                continue
            if sessions:
                candidates.append((transcript, sessions))
                eligible.update(sessions)
                progress.eligible_sessions = len(eligible)

        progress.status = "importing"
        pending_streams = {session: 0 for session in eligible}
        for _, sessions in candidates:
            for session in sessions:
                pending_streams[session] += 1
        for transcript, sessions in candidates:
            try:
                result = await ingest_transcript(
                    engine, transcript, selected_sessions=sessions,
                    batch_size=_HISTORY_BATCH_SIZE, batch_slot=batch_slot,
                )
            except IngestionError:
                progress.failed_files += 1
                continue
            if result.sessions != len(sessions):
                progress.failed_files += 1
                continue
            for session in sessions:
                pending_streams[session] -= 1
                if pending_streams[session] == 0:
                    progress.imported_sessions += 1

        if progress.failed_files:
            progress.status = "failed"
            return
        async with engine.begin() as connection:
            statement = insert(InitialHistoryImport).values(
                id=1, imported_sessions=progress.imported_sessions, scanned_through=now,
            )
            await connection.execute(statement.on_conflict_do_update(
                index_elements=[InitialHistoryImport.id],
                set_={"scanned_through": statement.excluded.scanned_through},
                where=(InitialHistoryImport.scanned_through.is_(None)
                       | (InitialHistoryImport.scanned_through < statement.excluded.scanned_through)),
            ))
        progress.status = "completed"
    except (OSError, PostgresError, SQLAlchemyError):
        progress.status = "failed"
        _LOGGER.warning("Açılışta kayıt aktarımı tamamlanamadı.")


@asynccontextmanager
async def import_recent_history(
    engine: AsyncEngine, batch_slot: Callable[[], AbstractAsyncContextManager[None]]
) -> AsyncIterator[HistoryImportProgress]:
    progress = HistoryImportProgress()
    stopping = Event()
    task = asyncio.create_task(_import_history(engine, progress, stopping, batch_slot))
    try:
        yield progress
    finally:
        stopping.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
