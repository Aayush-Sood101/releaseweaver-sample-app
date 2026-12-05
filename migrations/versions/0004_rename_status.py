"""Rename the order status column in one migration step."""

from alembic import op

revision = "0004_rename_status"
down_revision = "0003_notifications"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column("orders", "status", new_column_name="state")


def downgrade() -> None:
    op.alter_column("orders", "state", new_column_name="status")
