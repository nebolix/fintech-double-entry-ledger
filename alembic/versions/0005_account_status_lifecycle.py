"""add account lifecycle status column and constraint

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-27
"""

import sqlalchemy as sa
from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "accounts",
        sa.Column("status", sa.String(16), nullable=False, server_default="ACTIVE"),
    )
    op.create_check_constraint(
        "ck_accounts_status",
        "accounts",
        "status IN ('ACTIVE', 'FROZEN', 'CLOSED')",
    )


def downgrade() -> None:
    op.drop_constraint("ck_accounts_status", "accounts", type_="check")
    op.drop_column("accounts", "status")
