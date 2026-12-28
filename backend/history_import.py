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
from backend.models import InitialHistoryImport
from backend.providers.adapter import NormalizedEvent, SessionReference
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


def _recent_sessions(
    transcript: Transcript, cutoff: datetime, now: datetime, stopping: Event
) -> frozenset[SessionReference]:
    adapter = CodexAdapter() if transcript.provider == "codex" else ClaudeAdapter()
    sessions = set()
    for record in read_source_records(transcript):
        if stopping.is_set():
            return frozenset()
        for output in adapter.normalize(record):
            if isinstance(output, NormalizedEvent) and output.occurred_at is not None:
                if cutoff <= output.occurred_at <= now:
                    sessions.add(output.session)
    return frozenset(sessions)


async def _import_history(
    engine: AsyncEngine,
    progress: HistoryImportProgress,
    stopping: Event,
    batch_slot: Callable[[], AbstractAsyncContextManager[None]],
) -> None:
    try:
        async with engine.connect() as connection:
            completed = await connection.scalar(
                select(InitialHistoryImport.imported_sessions).where(InitialHistoryImport.id == 1)
            )
        if completed is not None:
            progress.eligible_sessions = progress.imported_sessions = completed
            progress.status = "completed"
            return

        now = datetime.now(UTC)
        cutoff = now - timedelta(hours=72)
        candidates = []
        eligible = set()
        for transcript in await asyncio.to_thread(discover_transcripts):
            try:
                sessions = await asyncio.to_thread(_recent_sessions, transcript, cutoff, now, stopping)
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
            await connection.execute(
                insert(InitialHistoryImport)
                .values(id=1, imported_sessions=progress.imported_sessions)
                .on_conflict_do_nothing()
            )
        progress.status = "completed"
    except (OSError, PostgresError, SQLAlchemyError):
        progress.status = "failed"
        _LOGGER.warning("İlk geçmiş aktarımı tamamlanamadı.")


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
