"""Completion times for fully consumed broker windows, committed with the rows."""
from datetime import datetime, timedelta

from sqlalchemy import text


def has_operations_through(session, account_id: str, snapshot_at: datetime) -> bool:
    return bool(session.execute(text("""
        SELECT synced_through >= :snapshot_at FROM operation_sync
        WHERE account_id = :account_id
    """), {"account_id": account_id, "snapshot_at": snapshot_at}).scalar_one_or_none())


def due_for_reconciliation(session, account_id: str, now: datetime) -> bool:
    previous = session.execute(text("""
        SELECT reconciled_at FROM operation_sync WHERE account_id = :account_id
    """), {"account_id": account_id}).scalar_one_or_none()
    return previous is None or previous <= now - timedelta(days=1)


def mark_operations_synced(session, account_id: str, through: datetime, *, reconciled: bool) -> None:
    session.execute(text("""
        INSERT INTO operation_sync (account_id, synced_through, reconciled_at)
        VALUES (:account_id, :through, :reconciled_at)
        ON CONFLICT (account_id) DO UPDATE SET
          synced_through = GREATEST(operation_sync.synced_through, EXCLUDED.synced_through),
          reconciled_at = GREATEST(operation_sync.reconciled_at, EXCLUDED.reconciled_at)
    """), {"account_id": account_id, "through": through,
           "reconciled_at": through if reconciled else None})
