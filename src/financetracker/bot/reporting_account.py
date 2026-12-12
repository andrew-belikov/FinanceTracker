"""Canonical reporting-account selection for bot read use cases."""

from __future__ import annotations

from financetracker.database.reporting_account import (  # noqa: F401
    normalize_reporting_account_id, choose_reporting_account_id, get_latest_snapshot_account_id,
)
from financetracker.bot.runtime import TINKOFF_ACCOUNT_ID


def resolve_reporting_account_id(session) -> str | None:
    return choose_reporting_account_id(
        TINKOFF_ACCOUNT_ID,
        get_latest_snapshot_account_id(session),
    )
