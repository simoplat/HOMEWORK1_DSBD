"""Initial market-data schema with prices, symbol_state, collection_runs, credit_usage.

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-08 00:00:00
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0001_initial"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())

    if "watchlist" not in tables:
        op.create_table(
            "watchlist",
            sa.Column("user_id", sa.String(length=36), nullable=False),
            sa.Column("symbol", sa.String(length=16), nullable=False),
            sa.PrimaryKeyConstraint("user_id", "symbol"),
        )

    if "watchlist_lifecycle" not in tables:
        op.create_table(
            "watchlist_lifecycle",
            sa.Column("user_id", sa.String(length=36), nullable=False),
            sa.Column("status", sa.String(length=16), nullable=False),
            sa.CheckConstraint("status IN ('OPEN', 'CLOSED')", name="ck_watchlist_lifecycle_status"),
            sa.PrimaryKeyConstraint("user_id"),
        )

    if "prices" not in tables:
        if "daily_prices" in tables:
            op.rename_table("daily_prices", "prices")
            if bind.dialect.name != "sqlite":
                op.create_unique_constraint("uq_prices_symbol_date", "prices", ["symbol", "date"])
            else:
                op.create_index("uq_prices_symbol_date", "prices", ["symbol", "date"], unique=True)
        else:
            op.create_table(
                "prices",
                sa.Column("symbol", sa.String(length=16), nullable=False),
                sa.Column("date", sa.Date(), nullable=False),
                sa.Column("open", sa.Float(), nullable=False),
                sa.Column("high", sa.Float(), nullable=False),
                sa.Column("low", sa.Float(), nullable=False),
                sa.Column("close", sa.Float(), nullable=False),
                sa.Column("volume", sa.BigInteger(), nullable=False),
                sa.PrimaryKeyConstraint("symbol", "date", name="pk_prices"),
                sa.UniqueConstraint("symbol", "date", name="uq_prices_symbol_date"),
            )

    if "symbol_state" not in tables:
        op.create_table(
            "symbol_state",
            sa.Column("symbol", sa.String(length=16), nullable=False),
            sa.Column("last_saved_date", sa.Date(), nullable=True),
            sa.Column("last_attempt_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("last_error", sa.Text(), nullable=True),
            sa.Column("status", sa.String(length=32), nullable=False),
            sa.CheckConstraint(
                "status IN ('ok', 'pending_history', 'invalid')",
                name="ck_symbol_state_status",
            ),
            sa.PrimaryKeyConstraint("symbol"),
        )

    if "collection_runs" not in tables:
        op.create_table(
            "collection_runs",
            sa.Column("id", sa.String(length=36), nullable=False),
            sa.Column("trigger", sa.String(length=32), nullable=False),
            sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("status", sa.String(length=16), nullable=False),
            sa.Column("collected_symbols", sa.JSON(), nullable=False),
            sa.Column("missing_symbols", sa.JSON(), nullable=False),
            sa.Column("credits_used", sa.Integer(), nullable=False),
            sa.Column("error_summary", sa.Text(), nullable=True),
            sa.CheckConstraint(
                "status IN ('in_progress', 'success', 'partial', 'failed')",
                name="ck_collection_runs_status",
            ),
            sa.PrimaryKeyConstraint("id"),
        )

    if "credit_usage" not in tables:
        op.create_table(
            "credit_usage",
            sa.Column("quota_date", sa.Date(), nullable=False),
            sa.Column("credits_used", sa.Integer(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
            sa.PrimaryKeyConstraint("quota_date"),
        )


def downgrade() -> None:
    op.drop_table("credit_usage")
    op.drop_table("collection_runs")
    op.drop_table("symbol_state")
    op.drop_table("prices")
    op.drop_table("watchlist_lifecycle")
    op.drop_table("watchlist")
