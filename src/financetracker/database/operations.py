"""Shared, database-owned SQL fragments for canonical operation reads."""

from __future__ import annotations

from typing import LiteralString

from sqlalchemy import text
from sqlalchemy.sql.elements import TextClause


# Schema validation requires NOT NULL plus UNIQUE (account_id, operation_id).
# Keep the stable relation name for composed statements and allow predicate pushdown.
OPERATIONS_DEDUP_CTE = """
WITH operations_dedup AS (
    SELECT id, account_id, operation_id, date, amount, currency, operation_type,
           cashflow_category, state, figi, name, commission, yield,
           quantity_done, quantity, price, accrued_int, instrument_type
    FROM operations
)
"""


def operations_dedup_statement(statement: LiteralString) -> TextClause:
    """Combine the canonical CTE with static SQL that binds all runtime values."""
    return text("".join((OPERATIONS_DEDUP_CTE, statement)))
