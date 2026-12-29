from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Text,
    UniqueConstraint,
    text as sql_text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Project(Base):
    __tablename__ = "projects"
    __table_args__ = (UniqueConstraint("normalized_cwd", name="uq_projects_cwd"),)

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    normalized_cwd: Mapped[str] = mapped_column(Text)
    display_name: Mapped[str] = mapped_column(Text)


class Session(Base):
    __tablename__ = "sessions"
    __table_args__ = (
        UniqueConstraint("provider", "provider_session_id", name="uq_sessions_source_id"),
        UniqueConstraint("provider", "id", name="uq_sessions_provider_id"),
        ForeignKeyConstraint(
            ["provider", "parent_session_id"],
            ["sessions.provider", "sessions.id"],
            name="fk_sessions_parent_in_provider",
        ),
        CheckConstraint("provider IN ('codex', 'claude')", name="ck_sessions_provider"),
        CheckConstraint("parent_session_id <> id", name="ck_sessions_distinct_parent"),
        Index("ix_sessions_project_id", "project_id"),
        Index("ix_sessions_parent_session_id", "parent_session_id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    provider: Mapped[str] = mapped_column(Text)
    provider_session_id: Mapped[str] = mapped_column(Text)
    project_id: Mapped[int | None] = mapped_column(ForeignKey("projects.id"))
    parent_session_id: Mapped[int | None] = mapped_column(BigInteger)


class Prompt(Base):
    __tablename__ = "prompts"
    __table_args__ = (
        UniqueConstraint("session_id", "id", name="uq_prompts_session_id"),
        CheckConstraint(
            "source_position >= 0 AND source_item_index >= 0",
            name="ck_prompts_source_position",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    session_id: Mapped[int] = mapped_column(ForeignKey("sessions.id"))
    text: Mapped[str | None] = mapped_column(Text)
    source_stream: Mapped[str] = mapped_column(Text)
    source_position: Mapped[int] = mapped_column(BigInteger)
    source_item_index: Mapped[int] = mapped_column(server_default=sql_text("0"))


class Event(Base):
    __tablename__ = "events"
    __table_args__ = (
        ForeignKeyConstraint(
            ["session_id", "prompt_id"],
            ["prompts.session_id", "prompts.id"],
            name="fk_events_prompt_in_session",
        ),
        CheckConstraint(
            "kind IN ('prompt_started', 'assistant_message', 'tool_call', "
            "'tool_result', 'file_activity', 'prompt_state_changed')",
            name="ck_events_kind",
        ),
        CheckConstraint(
            "(prompt_link = 'linked' AND prompt_id IS NOT NULL) OR "
            "(prompt_link IN ('unknown', 'session') AND prompt_id IS NULL)",
            name="ck_events_prompt_link",
        ),
        CheckConstraint(
            "kind NOT IN ('prompt_started', 'prompt_state_changed') OR prompt_link = 'linked'",
            name="ck_events_prompt_lifecycle_link",
        ),
        CheckConstraint(
            "(result_status IS NULL AND kind <> 'tool_result') OR "
            "(result_status IS NOT NULL AND result_status IN ('succeeded', 'failed', 'unknown') "
            "AND kind IN ('tool_result', 'file_activity'))",
            name="ck_events_result_status",
        ),
        CheckConstraint(
            "source_position >= 0 AND source_item_index >= 0",
            name="ck_events_source_position",
        ),
        CheckConstraint("source_event_index >= 0", name="ck_events_source_event_index"),
        CheckConstraint("jsonb_typeof(details) = 'object'", name="ck_events_details_object"),
        UniqueConstraint(
            "session_id",
            "source_stream",
            "source_position",
            "source_item_index",
            "source_event_index",
            name="uq_events_source_event",
        ),
        Index("ix_events_prompt_id", "prompt_id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    session_id: Mapped[int] = mapped_column(ForeignKey("sessions.id"))
    prompt_id: Mapped[int | None] = mapped_column(BigInteger)
    prompt_link: Mapped[str] = mapped_column(Text)
    kind: Mapped[str] = mapped_column(Text)
    occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source_stream: Mapped[str] = mapped_column(Text)
    source_position: Mapped[int] = mapped_column(BigInteger)
    source_item_index: Mapped[int] = mapped_column(server_default=sql_text("0"))
    source_event_index: Mapped[int] = mapped_column(server_default=sql_text("0"))
    call_ref: Mapped[str | None] = mapped_column(Text)
    result_status: Mapped[str | None] = mapped_column(Text)
    details: Mapped[dict[str, Any]] = mapped_column(JSONB, server_default=sql_text("'{}'::jsonb"))


class IngestionCheckpoint(Base):
    __tablename__ = "ingestion_checkpoints"
    __table_args__ = (
        CheckConstraint("next_position >= 0", name="ck_ingestion_checkpoints_next_position"),
    )

    session_id: Mapped[int] = mapped_column(ForeignKey("sessions.id"), primary_key=True)
    source_stream: Mapped[str] = mapped_column(Text, primary_key=True)
    next_position: Mapped[int] = mapped_column(BigInteger, server_default=sql_text("0"))


class InitialHistoryImport(Base):
    __tablename__ = "initial_history_import"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    imported_sessions: Mapped[int]
    scanned_through: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class IDEPreference(Base):
    __tablename__ = "ide_preference"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_ide_preference_singleton"),
        CheckConstraint("ide_id IS NOT NULL OR executable IS NULL", name="ck_ide_preference_executable"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    ide_id: Mapped[str | None] = mapped_column(Text)
    executable: Mapped[str | None] = mapped_column(Text)


class HistoryClear(Base):
    __tablename__ = "history_clear"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    cleared_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    positions: Mapped[dict[str, dict[str, int]]] = mapped_column(JSONB)
