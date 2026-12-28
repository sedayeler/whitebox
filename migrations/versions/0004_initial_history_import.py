"""İlk geçmiş aktarımının tamamlandığını kaydeder."""

import sqlalchemy as sa
from alembic import op

revision = "0004_initial_history_import"
down_revision = "0003_checkpoint_dedup"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "initial_history_import",
        sa.Column("id", sa.Integer(), autoincrement=False, primary_key=True),
        sa.Column("imported_sessions", sa.Integer(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("initial_history_import")
