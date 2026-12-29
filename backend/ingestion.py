import json
import os
from collections.abc import Callable, Generator
from contextlib import AbstractAsyncContextManager, closing, contextmanager, nullcontext
from dataclasses import asdict, dataclass
from itertools import batched, islice
from typing import BinaryIO

from asyncpg import PostgresError
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import InterfaceError, OperationalError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from backend.models import Event, HistoryClear, IngestionCheckpoint, Project, Prompt, Session
from backend.project_identity import ProjectIdentity, identify_project
from backend.providers.adapter import (
    NormalizedEvent,
    NormalizedPrompt,
    NormalizedRecord,
    NormalizedSession,
    ProviderAdapter,
    SessionReference,
    SourcePosition,
    SourceRecord,
)
from backend.providers.claude import ClaudeAdapter
from backend.providers._records import record_timestamp
from backend.providers.codex import CodexAdapter
from backend.providers.discovery import Transcript


class IngestionError(Exception):
    """Kayıt içeriğini ifşa etmeden veri alımı hatasını bildirir."""


class IngestionUnavailable(IngestionError):
    """Yerel dosya veya bağlantı geçici olarak kullanılamadığında bildirilir."""


HISTORY_WRITE_LOCK = 4_415_001


@dataclass(frozen=True, slots=True)
class IngestionResult:
    records_read: int
    sessions: int
    prompts: int
    events_inserted: int


@contextmanager
def _open_transcript(transcript: Transcript) -> Generator[tuple[BinaryIO, int | None], None, None]:
    if transcript.path.suffix == ".jsonl":
        with transcript.path.open("rb") as stream:
            yield stream, os.fstat(stream.fileno()).st_size
        return
    if transcript.provider != "codex" or not transcript.path.name.endswith(".jsonl.zst"):
        raise IngestionError("Bu transkript biçimi desteklenmiyor.")

    try:
        from compression import zstd
    except ImportError:
        from backports import zstd

    try:
        with zstd.open(transcript.path, "rb") as stream:
            yield stream, None
    except (EOFError, zstd.ZstdError):
        raise IngestionError("Sıkıştırılmış transkript tamamlanamadı.") from None


def read_source_records(transcript: Transcript) -> Generator[SourceRecord, None, None]:
    """Dosyanın açıldığı anda var olan tamamlanmış JSONL satırlarını okur."""
    with _open_transcript(transcript) as (stream, size):
        previous_position = -1
        for line_index, line in enumerate(stream):
            if not line.endswith(b"\n") or (size is not None and stream.tell() > size):
                break
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
            except (ValueError, RecursionError):
                raise IngestionError(f"{line_index + 1}. satır geçerli JSON içermiyor.") from None
            if not isinstance(payload, dict):
                raise IngestionError(f"{line_index + 1}. satır bir JSON nesnesi içermiyor.")

            ordinal = payload.get("ordinal") if transcript.provider == "codex" else None
            position = ordinal if type(ordinal) is int and ordinal >= 0 else line_index
            if position <= previous_position:
                raise IngestionError(f"{line_index + 1}. satırın kaynak konumu sırayı bozuyor.")
            previous_position = position
            yield SourceRecord(SourcePosition(transcript.source_stream, position), payload)


class _TranscriptWriter:
    def __init__(self, connection: AsyncConnection, *, history_cleared: bool = False) -> None:
        self.connection = connection
        self.history_cleared = history_cleared
        self.sessions: dict[SessionReference, int] = {}
        self.prompts: dict[tuple[int, SourcePosition], int] = {}
        self.prompts_processed = 0
        self.events_inserted = 0

    async def _find_session_id(self, session: SessionReference) -> int | None:
        return await self.connection.scalar(
            select(Session.id).where(
                Session.provider == session.provider,
                Session.provider_session_id == session.provider_session_id,
            )
        )

    async def has_session(self, session: SessionReference) -> bool:
        return await self._find_session_id(session) is not None

    async def read_checkpoint(self, session: SessionReference, source_stream: str) -> int:
        position = await self.connection.scalar(
            select(IngestionCheckpoint.next_position).where(
                IngestionCheckpoint.session_id == self.sessions[session],
                IngestionCheckpoint.source_stream == source_stream,
            )
        )
        return position if position is not None else 0

    async def advance_checkpoint(self, session: SessionReference, source_stream: str, position: int) -> None:
        statement = insert(IngestionCheckpoint).values(
            session_id=self.sessions[session], source_stream=source_stream, next_position=position,
        )
        await self.connection.execute(statement.on_conflict_do_update(
            index_elements=[IngestionCheckpoint.session_id, IngestionCheckpoint.source_stream],
            set_={"next_position": statement.excluded.next_position},
            where=IngestionCheckpoint.next_position < statement.excluded.next_position,
        ))

    async def write(self, record: NormalizedRecord) -> None:
        if isinstance(record, NormalizedSession):
            self.sessions[record.session] = await self._write_session(record)
            return
        session_id = self.sessions.get(record.session)
        if session_id is None:
            raise IngestionError("Ortak kayıt için oturum bilgisi bulunamadı.")
        if isinstance(record, NormalizedPrompt):
            key = (session_id, record.source)
            if key not in self.prompts:
                self.prompts[key] = await self._write_prompt(session_id, record)
                self.prompts_processed += 1
        else:
            await self._write_event(session_id, record)

    async def _write_session(self, record: NormalizedSession) -> int:
        project = identify_project(record.initial_cwd)
        project_id = await self._get_project_id(project) if project is not None else None
        parent_id = None
        parent = record.parent_session
        if parent is not None and parent != record.session and parent.provider == record.session.provider:
            if not self.history_cleared:
                await self.connection.execute(
                    insert(Session)
                    .values(provider=parent.provider, provider_session_id=parent.provider_session_id)
                    .on_conflict_do_nothing(constraint="uq_sessions_source_id")
                )
            parent_id = await self._find_session_id(parent)

        # Oturum satırı transaction boyunca prompt konumlarını eşzamanlı yazımlara karşı korur.
        statement = insert(Session).values(
            provider=record.session.provider,
            provider_session_id=record.session.provider_session_id,
            project_id=project_id,
            parent_session_id=parent_id,
        )
        return (await self.connection.execute(
            statement.on_conflict_do_update(
                constraint="uq_sessions_source_id",
                set_={
                    "project_id": func.coalesce(Session.project_id, statement.excluded.project_id),
                    "parent_session_id": func.coalesce(Session.parent_session_id, statement.excluded.parent_session_id),
                },
            ).returning(Session.id)
        )).scalar_one()

    async def _get_project_id(self, project: ProjectIdentity) -> int:
        result = await self.connection.execute(
            insert(Project)
            .values(normalized_cwd=project.normalized_cwd, display_name=project.display_name)
            .on_conflict_do_nothing(constraint="uq_projects_cwd")
            .returning(Project.id)
        )
        project_id = result.scalar_one_or_none()
        if project_id is not None:
            return project_id
        return (await self.connection.execute(
            select(Project.id).where(Project.normalized_cwd == project.normalized_cwd)
        )).scalar_one()

    async def _find_prompt_id(self, session_id: int, source: SourcePosition) -> int | None:
        return await self.connection.scalar(
            select(Prompt.id).where(
                Prompt.session_id == session_id,
                Prompt.source_stream == source.source_stream,
                Prompt.source_position == source.source_position,
                Prompt.source_item_index == source.source_item_index,
            ).order_by(Prompt.id).limit(1)
        )

    async def _write_prompt(self, session_id: int, prompt: NormalizedPrompt) -> int:
        source = prompt.source
        prompt_id = await self._find_prompt_id(session_id, source)
        if prompt_id is not None:
            return prompt_id
        return (await self.connection.execute(
            insert(Prompt).values(
                session_id=session_id,
                text=prompt.text,
                source_stream=source.source_stream,
                source_position=source.source_position,
                source_item_index=source.source_item_index,
            ).returning(Prompt.id)
        )).scalar_one()

    async def _write_event(self, session_id: int, event: NormalizedEvent) -> None:
        prompt_id = None
        if event.prompt_source is not None:
            key = (session_id, event.prompt_source)
            prompt_id = self.prompts.get(key)
            if prompt_id is None:
                prompt_id = await self._find_prompt_id(session_id, event.prompt_source)
                if prompt_id is not None:
                    self.prompts[key] = prompt_id
            if prompt_id is None:
                if self.history_cleared:
                    return
                raise IngestionError("Olayın bağlı olduğu prompt kaydı bulunamadı.")
        source = event.source
        result = await self.connection.execute(
            insert(Event).values(
                session_id=session_id,
                prompt_id=prompt_id,
                prompt_link=event.prompt_link,
                kind=event.kind,
                occurred_at=event.occurred_at,
                source_stream=source.source_stream,
                source_position=source.source_position,
                source_item_index=source.source_item_index,
                source_event_index=event.source_event_index,
                call_ref=event.call_ref,
                result_status=event.result_status,
                details={key: value for key, value in asdict(event.details).items() if value is not None},
            ).on_conflict_do_nothing(constraint="uq_events_source_event").returning(Event.id)
        )
        self.events_inserted += int(result.scalar_one_or_none() is not None)


async def ingest_transcript(
    engine: AsyncEngine,
    transcript: Transcript,
    *,
    max_records: int | None = None,
    selected_sessions: frozenset[SessionReference] | None = None,
    batch_size: int | None = None,
    batch_slot: Callable[[], AbstractAsyncContextManager[None]] = nullcontext,
) -> IngestionResult:
    """Bağlamı yeniden kurar ve checkpoint'ten itibaren yeni kayıtları aktarır."""
    adapter: ProviderAdapter = CodexAdapter() if transcript.provider == "codex" else ClaudeAdapter()
    records_read = 0
    next_position = 0
    metadata: dict[SessionReference, NormalizedSession] = {}
    prompts_processed = events_inserted = 0
    source_stream = transcript.source_stream
    try:
        with closing(read_source_records(transcript)) as records:
            limited = islice(records, max_records)
            batches = (limited,) if batch_size is None else batched(limited, batch_size)
            for batch in batches:
                async with batch_slot(), engine.begin() as connection:
                    await connection.execute(select(func.pg_advisory_xact_lock_shared(HISTORY_WRITE_LOCK)))
                    clearance = (await connection.execute(
                        select(HistoryClear.cleared_at,
                               HistoryClear.positions[transcript.provider][source_stream].as_string().label("position"))
                        .where(HistoryClear.id == 1)
                    )).one_or_none()
                    boundary = int(clearance.position) if clearance is not None and clearance.position is not None else None
                    writer = _TranscriptWriter(connection, history_cleared=clearance is not None)
                    checkpoints: dict[SessionReference, int] = {}
                    for session, saved in metadata.items():
                        if clearance is not None and not await writer.has_session(session):
                            continue
                        await writer.write(saved)
                        checkpoints[session] = await writer.read_checkpoint(session, source_stream)
                    for record in batch:
                        records_read += 1
                        position = record.source.source_position
                        next_position = position + 1
                        eligible = True
                        if clearance is not None:
                            if boundary is not None:
                                eligible = position >= boundary
                            else:
                                timestamp = record_timestamp(record.payload.get("timestamp"))
                                eligible = timestamp is not None and timestamp >= clearance.cleared_at
                        for output in adapter.normalize(record):
                            session = output.session
                            if selected_sessions is not None and session not in selected_sessions:
                                continue
                            if isinstance(output, NormalizedSession):
                                metadata[session] = output
                            if not eligible:
                                continue
                            if session not in checkpoints:
                                saved = metadata.get(session)
                                if saved is None:
                                    raise IngestionError("Ortak kayıt için oturum bilgisi bulunamadı.")
                                if clearance is not None:
                                    if not isinstance(output, NormalizedPrompt) and not await writer.has_session(session):
                                        continue
                                elif not isinstance(output, NormalizedSession):
                                    raise IngestionError("Ortak kayıt için oturum bilgisi bulunamadı.")
                                await writer.write(saved)
                                checkpoints[session] = await writer.read_checkpoint(session, source_stream)
                                if isinstance(output, NormalizedSession):
                                    continue
                            if position >= checkpoints[session]:
                                await writer.write(output)
                    for session, checkpoint in checkpoints.items():
                        if next_position > checkpoint:
                            await writer.advance_checkpoint(session, source_stream, next_position)
                    prompts_processed += writer.prompts_processed
                    events_inserted += writer.events_inserted
    except (OSError, InterfaceError, OperationalError):
        raise IngestionUnavailable("Yerel kayıt dosyasına veya veritabanına erişilemedi.") from None
    except (PostgresError, SQLAlchemyError):
        raise IngestionError("Veri alımı PostgreSQL işlemi tamamlanamadı.") from None
    return IngestionResult(records_read, len(metadata), prompts_processed, events_inserted)
