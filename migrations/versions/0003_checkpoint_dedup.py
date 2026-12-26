"""Kaynak akışı checkpoint'ini ve olay tekillik kısıtını ekler."""

import sqlalchemy as sa
from alembic import op

revision = "0003_checkpoint_dedup"
down_revision = "0002_activity_tables"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "events",
        sa.Column("source_event_index", sa.Integer(), server_default=sa.text("0"), nullable=False),
    )
    op.execute(
        """
        WITH ranked_events AS (
            SELECT id, row_number() OVER (
                PARTITION BY session_id, source_stream, source_position, source_item_index
                ORDER BY id
            ) - 1 AS event_index
            FROM events
        )
        UPDATE events
        SET source_event_index = ranked_events.event_index
        FROM ranked_events
        WHERE events.id = ranked_events.id AND ranked_events.event_index > 0
        """
    )
    op.create_check_constraint("ck_events_source_event_index", "events", "source_event_index >= 0")
    op.create_unique_constraint(
        "uq_events_source_event",
        "events",
        ["session_id", "source_stream", "source_position", "source_item_index", "source_event_index"],
    )
    op.drop_index("ix_events_session_source_order", table_name="events")

    op.create_table(
        "ingestion_checkpoints",
        sa.Column("session_id", sa.BigInteger(), sa.ForeignKey("sessions.id"), primary_key=True),
        sa.Column("source_stream", sa.Text(), primary_key=True),
        sa.Column("next_position", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.CheckConstraint("next_position >= 0", name="ck_ingestion_checkpoints_next_position"),
    )


def downgrade() -> None:
    op.drop_table("ingestion_checkpoints")
    op.create_index(
        "ix_events_session_source_order",
        "events",
        ["session_id", "source_stream", "source_position", "source_item_index"],
    )
    op.drop_constraint("uq_events_source_event", "events", type_="unique")
    op.drop_constraint("ck_events_source_event_index", "events", type_="check")
    op.drop_column("events", "source_event_index")
