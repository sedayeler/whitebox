"""Yerel IDE tercihini ve özel çalıştırılabilir dosya yolunu saklar."""

import sqlalchemy as sa
from alembic import op

revision = "0006_ide_preference"
down_revision = "0005_history_scan_boundary"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ide_preference",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=False),
        sa.Column("ide_id", sa.Text()),
        sa.Column("executable", sa.Text()),
        sa.CheckConstraint("id = 1", name="ck_ide_preference_singleton"),
        sa.CheckConstraint("ide_id IS NOT NULL OR executable IS NULL", name="ck_ide_preference_executable"),
    )


def downgrade() -> None:
    op.drop_table("ide_preference")
