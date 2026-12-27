"""add reversals, per-currency balance trigger, and statement index

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-27
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from src.models.ddl import ASSERT_BALANCED_SQL, LEGACY_ASSERT_BALANCED_SQL

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "journal_entries",
        sa.Column("reverses_entry_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.create_foreign_key(
        "fk_journal_entries_reverses_entry_id",
        "journal_entries",
        "journal_entries",
        ["reverses_entry_id"],
        ["id"],
    )
    op.create_check_constraint(
        "ck_journal_entries_no_self_reversal",
        "journal_entries",
        "reverses_entry_id IS NULL OR reverses_entry_id <> id",
    )
    op.create_index(
        "uq_journal_entries_reverses_entry_id",
        "journal_entries",
        ["reverses_entry_id"],
        unique=True,
        postgresql_where=sa.text("reverses_entry_id IS NOT NULL"),
    )
    op.create_index(
        "ix_ledger_lines_account_id_id",
        "ledger_lines",
        ["account_id", "id"],
    )
    op.execute(ASSERT_BALANCED_SQL)


def downgrade() -> None:
    op.execute(LEGACY_ASSERT_BALANCED_SQL)
    op.drop_index("ix_ledger_lines_account_id_id", table_name="ledger_lines")
    op.drop_index("uq_journal_entries_reverses_entry_id", table_name="journal_entries")
    op.drop_constraint("ck_journal_entries_no_self_reversal", "journal_entries", type_="check")
    op.drop_constraint(
        "fk_journal_entries_reverses_entry_id", "journal_entries", type_="foreignkey"
    )
    op.drop_column("journal_entries", "reverses_entry_id")
