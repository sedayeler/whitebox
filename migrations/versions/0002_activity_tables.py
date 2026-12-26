"""Proje, oturum, kullanıcı isteği ve olay tablolarını oluşturur."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0002_activity_tables"
down_revision = "0001_baseline"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "projects",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column("normalized_cwd", sa.Text(), nullable=False),
        sa.Column("display_name", sa.Text(), nullable=False),
        sa.UniqueConstraint("normalized_cwd", name="uq_projects_cwd"),
    )
    op.create_table(
        "sessions",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column("provider", sa.Text(), nullable=False),
        sa.Column("provider_session_id", sa.Text(), nullable=False),
        sa.Column("project_id", sa.BigInteger(), sa.ForeignKey("projects.id")),
        sa.Column("parent_session_id", sa.BigInteger()),
        sa.UniqueConstraint("provider", "provider_session_id", name="uq_sessions_source_id"),
        sa.UniqueConstraint("provider", "id", name="uq_sessions_provider_id"),
        sa.ForeignKeyConstraint(
            ["provider", "parent_session_id"],
            ["sessions.provider", "sessions.id"],
            name="fk_sessions_parent_in_provider",
        ),
        sa.CheckConstraint("provider IN ('codex', 'claude')", name="ck_sessions_provider"),
        sa.CheckConstraint("parent_session_id <> id", name="ck_sessions_distinct_parent"),
    )
    op.create_index("ix_sessions_project_id", "sessions", ["project_id"])
    op.create_index("ix_sessions_parent_session_id", "sessions", ["parent_session_id"])

    op.create_table(
        "prompts",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column("session_id", sa.BigInteger(), sa.ForeignKey("sessions.id"), nullable=False),
        sa.Column("text", sa.Text()),
        sa.Column("source_stream", sa.Text(), nullable=False),
        sa.Column("source_position", sa.BigInteger(), nullable=False),
        sa.Column("source_item_index", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.UniqueConstraint("session_id", "id", name="uq_prompts_session_id"),
        sa.CheckConstraint(
            "source_position >= 0 AND source_item_index >= 0",
            name="ck_prompts_source_position",
        ),
    )

    op.create_table(
        "events",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column("session_id", sa.BigInteger(), sa.ForeignKey("sessions.id"), nullable=False),
        sa.Column("prompt_id", sa.BigInteger()),
        sa.Column("prompt_link", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True)),
        sa.Column("source_stream", sa.Text(), nullable=False),
        sa.Column("source_position", sa.BigInteger(), nullable=False),
        sa.Column("source_item_index", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("call_ref", sa.Text()),
        sa.Column("result_status", sa.Text()),
        sa.Column(
            "details", postgresql.JSONB(), server_default=sa.text("'{}'::jsonb"), nullable=False
        ),
        sa.ForeignKeyConstraint(
            ["session_id", "prompt_id"],
            ["prompts.session_id", "prompts.id"],
            name="fk_events_prompt_in_session",
        ),
        sa.CheckConstraint(
            "kind IN ('prompt_started', 'assistant_message', 'tool_call', "
            "'tool_result', 'file_activity', 'prompt_state_changed')",
            name="ck_events_kind",
        ),
        sa.CheckConstraint(
            "(prompt_link = 'linked' AND prompt_id IS NOT NULL) OR "
            "(prompt_link IN ('unknown', 'session') AND prompt_id IS NULL)",
            name="ck_events_prompt_link",
        ),
        sa.CheckConstraint(
            "kind NOT IN ('prompt_started', 'prompt_state_changed') OR prompt_link = 'linked'",
            name="ck_events_prompt_lifecycle_link",
        ),
        sa.CheckConstraint(
            "(result_status IS NULL AND kind <> 'tool_result') OR "
            "(result_status IS NOT NULL AND result_status IN ('succeeded', 'failed', 'unknown') "
            "AND kind IN ('tool_result', 'file_activity'))",
            name="ck_events_result_status",
        ),
        sa.CheckConstraint(
            "source_position >= 0 AND source_item_index >= 0",
            name="ck_events_source_position",
        ),
        sa.CheckConstraint("jsonb_typeof(details) = 'object'", name="ck_events_details_object"),
    )
    op.create_index("ix_events_prompt_id", "events", ["prompt_id"])
    op.create_index(
        "ix_events_session_source_order",
        "events",
        ["session_id", "source_stream", "source_position", "source_item_index"],
    )


def downgrade() -> None:
    op.drop_table("events")
    op.drop_table("prompts")
    op.drop_table("sessions")
    op.drop_table("projects")
