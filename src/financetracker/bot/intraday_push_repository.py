"""One immutable text/PNG pair per scheduled date, separate from manual replay."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from sqlalchemy import text

from financetracker.database.intraday import upsert_intraday_daily_summary


class BundleConflict(RuntimeError):
    """Automatic delivery cannot safely continue without the original content."""


@dataclass(frozen=True)
class PushBundle:
    attempt_id: str
    message_text: str
    chart_png: bytes


def load_push_bundle(session, *, report_date: date, account_id: str, bot_id: int, job_key: str):
    session.execute(text("""
        DELETE FROM bot_intraday_push_bundles WHERE report_date <= :expired
    """), {"expired": report_date - timedelta(days=7)})
    session.commit()
    row = session.execute(text("""
        SELECT account_id, bot_id, attempt_id, message_text, chart_png
        FROM bot_intraday_push_bundles WHERE report_date = :day
    """), {"day": report_date}).mappings().first()
    if row:
        if row["account_id"] != account_id or row["bot_id"] != bot_id:
            raise BundleConflict("Scheduled digest belongs to another account or bot")
        return PushBundle(row["attempt_id"], row["message_text"], bytes(row["chart_png"]))

    # Legacy rows lack the payload. A lost bundle cannot be reconstructed
    # safely from mutable facts either, even when only one part was accepted.
    if session.execute(text("""
        SELECT 1 FROM bot_notification_deliveries
        WHERE notification_kind = 'scheduled_job'
          AND (notification_key = :key OR substr(notification_key, 1, :length) = :prefix)
        LIMIT 1
    """), {"key": job_key, "length": len(job_key) + 1, "prefix": job_key + ":"}).first():
        raise BundleConflict("Delivery already started without a recoverable digest")
    return None


def store_push_bundle(session, day, bot_id: int, bundle: PushBundle, *, job_name: str):
    """A competing worker may win the insert, but cannot overwrite this pair."""
    result = session.execute(text("""
        INSERT INTO bot_intraday_push_bundles (
            report_date, account_id, bot_id, attempt_id, message_text, chart_png
        )
        SELECT :day, :account, :bot, :attempt, :message, :chart
        FROM bot_daily_job_runs
        WHERE job_name = :job_name AND run_date = :day AND status = 'started' AND attempt_id = :attempt
        ON CONFLICT (report_date) DO NOTHING
        RETURNING attempt_id
    """), {"job_name": job_name, "day": day.observed_date, "account": day.account_id, "bot": bot_id,
           "attempt": bundle.attempt_id, "message": bundle.message_text, "chart": bundle.chart_png})
    if not result.first():
        raise BundleConflict("Another worker owns the digest or its lease")
    upsert_intraday_daily_summary(session, day)
    session.commit()
