"""FORK: collection paused for a user: the state, and where the pull after a pause starts.

Both tables start empty, and a user without a row is collected as before. An upload recorded
before this was never refused.

Revision ID: e5a2c7d94b18
Revises: c4f8a2d17e63
Create Date: 2026-12-25 12:00:00
"""

import sqlalchemy as sa
from alembic import op

revision = "e5a2c7d94b18"
down_revision = "c4f8a2d17e63"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "collection_state",
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("version", sa.BigInteger(), nullable=False),
        sa.Column("paused_from", sa.DateTime(timezone=True), nullable=True),
        sa.Column("paused_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("not_before", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["user_id"], ["user.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("user_id"),
    )
    op.create_table(
        "collection_catch_up",
        sa.Column("user_connection_id", sa.UUID(), nullable=False),
        sa.Column("from_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("version", sa.BigInteger(), nullable=False),
        sa.Column("attempts", sa.Integer(), server_default="0", nullable=False),
        sa.Column("retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["user_connection_id"], ["user_connection.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("user_connection_id"),
    )
    op.add_column("xml_uploads", sa.Column("refused", sa.Boolean(), server_default=sa.text("false"), nullable=False))


def downgrade() -> None:
    op.drop_column("xml_uploads", "refused")
    op.drop_table("collection_catch_up")
    op.drop_table("collection_state")
