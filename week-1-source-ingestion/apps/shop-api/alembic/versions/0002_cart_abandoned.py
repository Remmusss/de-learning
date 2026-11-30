"""serving table for real-time abandoned carts

Revision ID: 0002
Revises: 0001
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE serving.cart_abandoned (
          session_id text PRIMARY KEY,
          user_id text,
          items integer NOT NULL,
          cart_value double precision NOT NULL,
          last_event_ts timestamptz NOT NULL,
          detected_at timestamptz NOT NULL
        );
        CREATE INDEX ix_cart_abandoned_detected ON serving.cart_abandoned (detected_at DESC);
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS serving.cart_abandoned")
