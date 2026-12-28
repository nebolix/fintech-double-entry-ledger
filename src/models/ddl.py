"""Raw PostgreSQL DDL enforcing ledger invariants at the database level.

Shared by the SQLAlchemy metadata (tests) and the Alembic migration so both stay identical.
"""

LEGACY_ASSERT_BALANCED_SQL = """
    CREATE OR REPLACE FUNCTION ledger_assert_entry_balanced() RETURNS trigger AS $$
    DECLARE
        total_debit BIGINT;
        total_credit BIGINT;
    BEGIN
        SELECT COALESCE(SUM(amount) FILTER (WHERE direction = 'DEBIT'), 0),
               COALESCE(SUM(amount) FILTER (WHERE direction = 'CREDIT'), 0)
          INTO total_debit, total_credit
          FROM ledger_lines
         WHERE entry_id = NEW.entry_id;
        IF total_debit <> total_credit THEN
            RAISE EXCEPTION USING
                MESSAGE = 'unbalanced journal entry: debits <> credits',
                ERRCODE = 'integrity_constraint_violation';
        END IF;
        RETURN NULL;
    END;
    $$ LANGUAGE plpgsql
    """

ASSERT_BALANCED_SQL = """
    CREATE OR REPLACE FUNCTION ledger_assert_entry_balanced() RETURNS trigger AS $$
    BEGIN
        IF EXISTS (
            SELECT 1
              FROM ledger_lines
             WHERE entry_id = NEW.entry_id
             GROUP BY currency
            HAVING COALESCE(SUM(amount) FILTER (WHERE direction = 'DEBIT'), 0)
                <> COALESCE(SUM(amount) FILTER (WHERE direction = 'CREDIT'), 0)
        ) THEN
            RAISE EXCEPTION USING
                MESSAGE = 'unbalanced journal entry: debits <> credits',
                ERRCODE = 'integrity_constraint_violation';
        END IF;
        RETURN NULL;
    END;
    $$ LANGUAGE plpgsql
    """

CREATE_STATEMENTS: list[str] = [
    # 1. Append-only: ledger rows can never be updated or deleted.
    """
    CREATE OR REPLACE FUNCTION ledger_forbid_mutation() RETURNS trigger AS $$
    BEGIN
        RAISE EXCEPTION USING
            MESSAGE = 'append-only ledger: ' || TG_OP || ' on ' || TG_TABLE_NAME || ' is forbidden',
            ERRCODE = 'integrity_constraint_violation';
    END;
    $$ LANGUAGE plpgsql
    """,
    """
    CREATE TRIGGER journal_entries_append_only
        BEFORE UPDATE OR DELETE ON journal_entries
        FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation()
    """,
    """
    CREATE TRIGGER ledger_lines_append_only
        BEFORE UPDATE OR DELETE ON ledger_lines
        FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation()
    """,
    # 2. Double entry: SUM(debits) == SUM(credits) per (entry, currency), checked at COMMIT.
    ASSERT_BALANCED_SQL,
    """
    CREATE CONSTRAINT TRIGGER ledger_lines_entry_balanced
        AFTER INSERT ON ledger_lines
        DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION ledger_assert_entry_balanced()
    """,
]

CHECKPOINT_APPEND_ONLY_TRIGGER_SQL = """
    CREATE TRIGGER balance_checkpoints_append_only
        BEFORE UPDATE OR DELETE ON balance_checkpoints
        FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation()
    """

DROP_CHECKPOINT_TRIGGER_SQL = (
    "DROP TRIGGER IF EXISTS balance_checkpoints_append_only ON balance_checkpoints"
)

DROP_STATEMENTS: list[str] = [
    "DROP TRIGGER IF EXISTS ledger_lines_entry_balanced ON ledger_lines",
    "DROP TRIGGER IF EXISTS ledger_lines_append_only ON ledger_lines",
    "DROP TRIGGER IF EXISTS journal_entries_append_only ON journal_entries",
    "DROP FUNCTION IF EXISTS ledger_assert_entry_balanced()",
    "DROP FUNCTION IF EXISTS ledger_forbid_mutation()",
]

# Multi-tenant Row-Level Security (applied in migration 0006 and metadata after_create).
RLS_TABLES: tuple[str, ...] = (
    "accounts",
    "journal_entries",
    "ledger_lines",
    "holds",
    "balance_checkpoints",
    "outbox_events",
    "webhook_endpoints",
    "idempotency_keys",
)

_RLS_TENANT_EXPR = (
    "tenant_id = COALESCE(NULLIF(current_setting('app.tenant_id', true), ''), 'default')"
)

RLS_ENABLE_STATEMENTS: list[str] = [
    stmt
    for table in RLS_TABLES
    for stmt in (
        f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY",
        f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY",
        f"DROP POLICY IF EXISTS tenant_isolation ON {table}",
        f"CREATE POLICY tenant_isolation ON {table}"
        f" USING ({_RLS_TENANT_EXPR})"
        f" WITH CHECK ({_RLS_TENANT_EXPR})",
    )
]

RLS_DROP_STATEMENTS: list[str] = [
    stmt
    for table in RLS_TABLES
    for stmt in (
        f"DROP POLICY IF EXISTS tenant_isolation ON {table}",
        f"ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY",
        f"ALTER TABLE {table} DISABLE ROW LEVEL SECURITY",
    )
]
