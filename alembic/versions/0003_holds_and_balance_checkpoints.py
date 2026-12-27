"""add holds and immutable balance checkpoints

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-27
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from src.models.ddl import CHECKPOINT_APPEND_ONLY_TRIGGER_SQL, DROP_CHECKPOINT_TRIGGER_SQL

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "holds",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("account_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("amount", sa.BigInteger, nullable=False),
        sa.Column("captured_amount", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("status", sa.String(16), nullable=False, server_default="ACTIVE"),
        sa.Column("description", sa.String(500), nullable=False, server_default=""),
        sa.Column("capture_entry_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("settled_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"]),
        sa.ForeignKeyConstraint(["capture_entry_id"], ["journal_entries.id"]),
        sa.CheckConstraint("amount > 0", name="ck_holds_amount_positive"),
        sa.CheckConstraint(
            "captured_amount >= 0 AND captured_amount <= amount",
            name="ck_holds_captured_bounds",
        ),
        sa.CheckConstraint("status IN ('ACTIVE', 'CAPTURED', 'VOIDED')", name="ck_holds_status"),
        sa.CheckConstraint("currency ~ '^[A-Z]{3}$'", name="ck_holds_currency_iso4217"),
    )
    op.create_index(
        "ix_holds_account_id_active",
        "holds",
        ["account_id"],
        postgresql_where=sa.text("status = 'ACTIVE'"),
    )

    op.create_table(
        "balance_checkpoints",
        sa.Column("id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("account_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("through_line_id", sa.BigInteger, nullable=False),
        sa.Column("balance", sa.BigInteger, nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.ForeignKeyConstraint(["account_id"], ["accounts.id"]),
        sa.ForeignKeyConstraint(["through_line_id"], ["ledger_lines.id"]),
    )
    op.create_index(
        "uq_balance_checkpoints_account_through",
        "balance_checkpoints",
        ["account_id", "through_line_id"],
        unique=True,
    )
    op.execute(CHECKPOINT_APPEND_ONLY_TRIGGER_SQL)


def downgrade() -> None:
    op.execute(DROP_CHECKPOINT_TRIGGER_SQL)
    op.drop_index("uq_balance_checkpoints_account_through", table_name="balance_checkpoints")
    op.drop_table("balance_checkpoints")
    op.drop_index("ix_holds_account_id_active", table_name="holds")
    op.drop_table("holds")
