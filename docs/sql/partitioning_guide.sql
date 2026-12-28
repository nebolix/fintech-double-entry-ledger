-- Reference DDL: Zero-downtime declarative range partitioning for billion-row ledger_lines.
--
-- Why not applied directly in Alembic 0001..0006?
--   1. Existing single-node/portfolio installs stay simple with a single heap table + checkpointing.
--   2. In PostgreSQL, partitioned tables require the partition key in every PRIMARY KEY / UNIQUE
--      index and cannot be targeted by foreign keys referencing (id) alone (e.g. balance_checkpoints).
--
-- Recommended production layout (monthly range partitions on created_at):

CREATE TABLE ledger_lines_partitioned (
    id              BIGINT GENERATED ALWAYS AS IDENTITY,
    tenant_id       VARCHAR(64) NOT NULL DEFAULT 'default',
    entry_id        UUID NOT NULL REFERENCES journal_entries(id),
    account_id      UUID NOT NULL REFERENCES accounts(id),
    direction       VARCHAR(6) NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount          BIGINT NOT NULL CHECK (amount > 0),
    currency        VARCHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX ix_llp_tenant_account_id ON ledger_lines_partitioned (tenant_id, account_id, id);
CREATE INDEX ix_llp_entry_id ON ledger_lines_partitioned (entry_id);

-- Example monthly partitions (automate via pg_partman in production):
CREATE TABLE ledger_lines_2026_12 PARTITION OF ledger_lines_partitioned
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE TABLE ledger_lines_2027_01 PARTITION OF ledger_lines_partitioned
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');

-- Re-enable append-only & double-entry triggers on the partitioned parent:
CREATE TRIGGER ledger_lines_partitioned_append_only
    BEFORE UPDATE OR DELETE ON ledger_lines_partitioned
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_mutation();

CREATE CONSTRAINT TRIGGER ledger_lines_partitioned_balanced
    AFTER INSERT ON ledger_lines_partitioned
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_assert_entry_balanced();

-- Enable forced multi-tenant RLS on parent (inherited by partitions):
ALTER TABLE ledger_lines_partitioned ENABLE ROW LEVEL SECURITY;
ALTER TABLE ledger_lines_partitioned FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON ledger_lines_partitioned
    USING (tenant_id = COALESCE(NULLIF(current_setting('app.tenant_id', true), ''), 'default'))
    WITH CHECK (tenant_id = COALESCE(NULLIF(current_setting('app.tenant_id', true), ''), 'default'));

-- Zero-downtime cutover checklist:
--   1. Create monthly partitions covering historical + future dates.
--   2. Backfill ledger_lines_partitioned in id-range batches joined with journal_entries.created_at.
--   3. Attach dual-write trigger on legacy ledger_lines to mirror new inserts.
--   4. Verify row count & SUM(amount) parity by (tenant_id, currency, direction).
--   5. Swap tables inside a short ACCESS EXCLUSIVE transaction (ALTER TABLE ... RENAME).
--   6. Archive cold partitions (>18 months) to Parquet/S3 via pg_dump --table and DETACH PARTITION.
