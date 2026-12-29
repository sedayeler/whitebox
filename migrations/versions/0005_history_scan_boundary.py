"""Son başarılı açılış taramasının zaman sınırını kaydeder."""

import sqlalchemy as sa
from alembic import op

revision = "0005_history_scan_boundary"
down_revision = "0004_initial_history_import"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("initial_history_import", sa.Column("scanned_through", sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.drop_column("initial_history_import", "scanned_through")
