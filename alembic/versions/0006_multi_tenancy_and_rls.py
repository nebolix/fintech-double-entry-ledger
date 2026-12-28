"""add multi-tenancy tenant_id columns, composite idempotency PK, and PostgreSQL RLS

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-28
"""

import sqlalchemy as sa
from alembic import op

from src.models.ddl import RLS_DROP_STATEMENTS, RLS_ENABLE_STATEMENTS

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None

TENANT_TABLES: tuple[str, ...] = (
    "accounts",
    "journal_entries",
    "ledger_lines",
    "idempotency_keys",
    "holds",
    "balance_checkpoints",
    "outbox_events",
    "webhook_endpoints",
    "api_keys",
)


def upgrade() -> None:
    for table in TENANT_TABLES:
        op.add_column(
            table,
            sa.Column("tenant_id", sa.String(64), nullable=False, server_default="default"),
        )
        op.create_index(f"ix_{table}_tenant_id", table, ["tenant_id"])

    op.alter_column(
        "webhook_endpoints",
        "signing_secret",
        existing_type=sa.String(128),
        type_=sa.String(512),
        existing_nullable=False,
    )

    op.drop_constraint("idempotency_keys_pkey", "idempotency_keys", type_="primary")
    op.create_primary_key("idempotency_keys_pkey", "idempotency_keys", ["tenant_id", "key"])

    for statement in RLS_ENABLE_STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    for statement in RLS_DROP_STATEMENTS:
        op.execute(statement)

    op.drop_constraint("idempotency_keys_pkey", "idempotency_keys", type_="primary")
    op.create_primary_key("idempotency_keys_pkey", "idempotency_keys", ["key"])

    op.alter_column(
        "webhook_endpoints",
        "signing_secret",
        existing_type=sa.String(512),
        type_=sa.String(128),
        existing_nullable=False,
    )

    for table in reversed(TENANT_TABLES):
        op.drop_index(f"ix_{table}_tenant_id", table_name=table)
        op.drop_column(table, "tenant_id")
