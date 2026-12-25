"""Initial accounts, journal, and transactional outbox schema."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "accounts",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("code", sa.String(length=64), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint("length(currency) = 3", name="ck_accounts_currency_length"),
        sa.PrimaryKeyConstraint("id", name="pk_accounts"),
        sa.UniqueConstraint("code", name="uq_accounts_code"),
    )
    op.create_table(
        "journal_transactions",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(length=200), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("description", sa.String(length=500), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("id", name="pk_journal_transactions"),
        sa.UniqueConstraint("idempotency_key", name="uq_journal_transactions_idempotency_key"),
    )
    op.create_table(
        "journal_entries",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("journal_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("line_number", sa.Integer(), nullable=False),
        sa.Column("account_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("direction", sa.String(length=2), nullable=False),
        sa.Column("amount_minor", sa.BigInteger(), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=False),
        sa.CheckConstraint("amount_minor > 0", name="ck_journal_entries_positive_amount"),
        sa.CheckConstraint("direction IN ('DR', 'CR')", name="ck_journal_entries_valid_direction"),
        sa.CheckConstraint("length(currency) = 3", name="ck_journal_entries_currency_length"),
        sa.ForeignKeyConstraint(
            ["account_id"],
            ["accounts.id"],
            name="fk_journal_entries_account_id_accounts",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["journal_id"], ["journal_transactions.id"],
            name="fk_journal_entries_journal_id_journal_transactions", ondelete="RESTRICT"
        ),
        sa.PrimaryKeyConstraint("id", name="pk_journal_entries"),
        sa.UniqueConstraint("journal_id", "line_number", name="uq_journal_entries_journal_line"),
    )
    op.create_index("ix_journal_entries_account_id", "journal_entries", ["account_id"])
    op.create_index("ix_journal_entries_journal_id", "journal_entries", ["journal_id"])
    op.create_table(
        "outbox_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=100), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_outbox_events"),
    )
    op.create_index(
        "ix_outbox_events_pending_created_at",
        "outbox_events",
        ["created_at"],
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.execute(
        """
        CREATE FUNCTION reject_journal_entry_mutation() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'journal entries are immutable' USING ERRCODE = '55000';
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE FUNCTION assert_journal_balanced() RETURNS trigger AS $$
        DECLARE
            target_journal_id UUID;
        BEGIN
            IF TG_TABLE_NAME = 'journal_transactions' THEN
                target_journal_id := NEW.id;
            ELSE
                target_journal_id := NEW.journal_id;
            END IF;

            IF NOT EXISTS (
                SELECT 1 FROM journal_entries WHERE journal_id = target_journal_id
            ) THEN
                RAISE EXCEPTION 'journal % has no entries', target_journal_id
                    USING ERRCODE = '23514';
            END IF;

            IF EXISTS (
                SELECT currency
                FROM journal_entries
                WHERE journal_id = target_journal_id
                GROUP BY currency
                HAVING SUM(
                    CASE WHEN direction = 'DR' THEN amount_minor ELSE -amount_minor END
                ) <> 0
            ) THEN
                RAISE EXCEPTION 'journal % is not balanced by currency', target_journal_id
                    USING ERRCODE = '23514';
            END IF;
            RETURN NULL;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE TRIGGER journal_entries_immutable
        BEFORE UPDATE OR DELETE ON journal_entries
        FOR EACH ROW EXECUTE FUNCTION reject_journal_entry_mutation();
        """
    )
    op.execute(
        """
        CREATE CONSTRAINT TRIGGER journal_transaction_must_balance
        AFTER INSERT ON journal_transactions
        DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION assert_journal_balanced();
        """
    )
    op.execute(
        """
        CREATE CONSTRAINT TRIGGER journal_entries_must_balance
        AFTER INSERT ON journal_entries
        DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION assert_journal_balanced();
        """
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS journal_entries_must_balance ON journal_entries")
    op.execute("DROP TRIGGER IF EXISTS journal_transaction_must_balance ON journal_transactions")
    op.execute("DROP TRIGGER IF EXISTS journal_entries_immutable ON journal_entries")
    op.execute("DROP FUNCTION IF EXISTS assert_journal_balanced()")
    op.execute("DROP FUNCTION IF EXISTS reject_journal_entry_mutation()")
    op.drop_index("ix_outbox_events_pending_created_at", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_index("ix_journal_entries_journal_id", table_name="journal_entries")
    op.drop_index("ix_journal_entries_account_id", table_name="journal_entries")
    op.drop_table("journal_entries")
    op.drop_table("journal_transactions")
    op.drop_table("accounts")

