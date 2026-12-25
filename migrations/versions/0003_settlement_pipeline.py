"""Add durable outbox retry state and daily settlement reconciliation."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0003_settlement_pipeline"
down_revision: str | None = "0002_transfer_idempotency"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "outbox_events",
        sa.Column("attempts", sa.Integer(), server_default="0", nullable=False),
    )
    op.add_column("outbox_events", sa.Column("last_error", sa.String(length=2000), nullable=True))
    op.add_column(
        "outbox_events", sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column(
        "outbox_events", sa.Column("dead_lettered_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.drop_index("ix_outbox_events_pending_created_at", table_name="outbox_events")
    op.create_index(
        "ix_outbox_events_pending_created_at",
        "outbox_events",
        ["created_at", "next_attempt_at"],
        postgresql_where=sa.text("published_at IS NULL AND dead_lettered_at IS NULL"),
    )
    op.create_table(
        "processed_events",
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=100), nullable=False),
        sa.Column("transaction_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("batch_date", sa.Date(), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=False),
        sa.Column("gross_minor", sa.BigInteger(), nullable=False),
        sa.Column(
            "processed_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint("length(currency) = 3", name="ck_processed_events_currency_length"),
        sa.CheckConstraint("gross_minor > 0", name="ck_processed_events_positive_gross_minor"),
        sa.ForeignKeyConstraint(
            ["transaction_id"],
            ["journal_transactions.id"],
            name="fk_processed_events_transaction_id_journal_transactions",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("event_id", name="pk_processed_events"),
    )
    op.create_table(
        "settlement_batches",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("batch_date", sa.Date(), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=False),
        sa.Column("transfer_count", sa.BigInteger(), nullable=False),
        sa.Column("gross_minor", sa.BigInteger(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("reconciled_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("length(currency) = 3", name="ck_settlement_batches_currency_length"),
        sa.CheckConstraint(
            "transfer_count >= 0", name="ck_settlement_batches_nonnegative_transfer_count"
        ),
        sa.CheckConstraint(
            "gross_minor >= 0", name="ck_settlement_batches_nonnegative_gross_minor"
        ),
        sa.CheckConstraint("status IN ('reconciled')", name="ck_settlement_batches_valid_status"),
        sa.PrimaryKeyConstraint("id", name="pk_settlement_batches"),
        sa.UniqueConstraint("batch_date", "currency", name="uq_settlement_batches_daily_currency"),
    )
    op.create_index(
        "ix_settlement_batches_date", "settlement_batches", ["batch_date"]
    )


def downgrade() -> None:
    op.drop_index("ix_settlement_batches_date", table_name="settlement_batches")
    op.drop_table("settlement_batches")
    op.drop_table("processed_events")
    op.drop_index("ix_outbox_events_pending_created_at", table_name="outbox_events")
    op.create_index(
        "ix_outbox_events_pending_created_at",
        "outbox_events",
        ["created_at"],
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.drop_column("outbox_events", "dead_lettered_at")
    op.drop_column("outbox_events", "next_attempt_at")
    op.drop_column("outbox_events", "last_error")
    op.drop_column("outbox_events", "attempts")
