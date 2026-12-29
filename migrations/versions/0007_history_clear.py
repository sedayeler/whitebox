"""Geçmiş temizliğinden önceki kaynak sınırlarını saklar."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0007_history_clear"
down_revision = "0006_ide_preference"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "history_clear",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=False),
        sa.Column("cleared_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("positions", JSONB(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("history_clear")
