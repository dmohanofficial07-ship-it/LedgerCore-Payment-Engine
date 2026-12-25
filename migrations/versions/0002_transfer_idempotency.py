"""Add account natural sides and leased transfer idempotency results."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0002_transfer_idempotency"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "accounts",
        sa.Column("normal_balance", sa.String(length=2), server_default="DR", nullable=False),
    )
    op.create_check_constraint(
        "ck_accounts_valid_normal_balance",
        "accounts",
        "normal_balance IN ('DR', 'CR')",
    )
    op.execute(
        """
        UPDATE accounts
        SET normal_balance = 'CR'
        WHERE code IN ('customer:payable:usd', 'fees:revenue:usd')
        """
    )
    op.execute(
        """
        CREATE FUNCTION protect_account_ledger_attributes() RETURNS trigger AS $$
        BEGIN
            IF (NEW.currency <> OLD.currency OR NEW.normal_balance <> OLD.normal_balance)
               AND EXISTS (SELECT 1 FROM journal_entries WHERE account_id = OLD.id) THEN
                RAISE EXCEPTION 'currency and normal balance cannot change after ledger posting'
                    USING ERRCODE = '55000';
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE TRIGGER accounts_ledger_attributes_immutable
        BEFORE UPDATE OF currency, normal_balance ON accounts
        FOR EACH ROW EXECUTE FUNCTION protect_account_ledger_attributes();
        """
    )
    op.create_table(
        "idempotency_records",
        sa.Column("idempotency_key", sa.String(length=200), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("state", sa.String(length=16), nullable=False),
        sa.Column("locked_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_token", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("response_status", sa.SmallInteger(), nullable=True),
        sa.Column("response_body", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint(
            "state IN ('processing', 'completed')",
            name="ck_idempotency_records_valid_state",
        ),
        sa.CheckConstraint(
            "response_status IS NULL OR response_status BETWEEN 100 AND 599",
            name="ck_idempotency_records_valid_response_status",
        ),
        sa.CheckConstraint(
            "(state = 'processing' AND locked_until IS NOT NULL AND lease_token IS NOT NULL "
            "AND response_status IS NULL AND response_body IS NULL) OR "
            "(state = 'completed' AND locked_until IS NULL AND lease_token IS NULL "
            "AND response_status IS NOT NULL AND response_body IS NOT NULL)",
            name="ck_idempotency_records_state_consistency",
        ),
        sa.PrimaryKeyConstraint("idempotency_key", name="pk_idempotency_records"),
    )
    op.create_index(
        "ix_idempotency_records_expired_processing",
        "idempotency_records",
        ["locked_until"],
        postgresql_where=sa.text("state = 'processing'"),
    )


def downgrade() -> None:
    op.drop_index("ix_idempotency_records_expired_processing", table_name="idempotency_records")
    op.drop_table("idempotency_records")
    op.execute("DROP TRIGGER IF EXISTS accounts_ledger_attributes_immutable ON accounts")
    op.execute("DROP FUNCTION IF EXISTS protect_account_ledger_attributes()")
    op.drop_constraint("ck_accounts_valid_normal_balance", "accounts", type_="check")
    op.drop_column("accounts", "normal_balance")

