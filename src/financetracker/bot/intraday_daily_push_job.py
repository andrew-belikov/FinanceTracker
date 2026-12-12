"""Weekday intraday digest scheduler."""
from __future__ import annotations

import asyncio
import tempfile
from datetime import datetime
from pathlib import Path

from financetracker.bot.charts import build_intraday_daily_push_chart
from financetracker.bot.daily_report_repository import intraday_report_events
from financetracker.bot.intraday_daily_push import build_intraday_daily_push_payload_from_day
from financetracker.bot.intraday_push_repository import (
    BundleConflict, PushBundle, load_push_bundle, store_push_bundle,
)
from financetracker.bot.notification_delivery import (
    is_uncertain_delivery, notification_deliveries_are_complete, send_tracked_notification,
)
from financetracker.bot.notification_repository import (
    claim_daily_job_run, claim_notification_delivery, complete_daily_job_run,
    complete_notification_delivery, get_notification_delivery_status, heartbeat_daily_job_run,
    mark_notification_delivery_uncertain, notification_deliveries_complete, release_daily_job_run,
    release_notification_delivery,
)
from financetracker.bot.reporting_account import resolve_reporting_account_id
from financetracker.bot.runtime import (
    INTRADAY_DAILY_PUSH_HOUR, INTRADAY_DAILY_PUSH_MINUTE, INTRADAY_DAILY_PUSH_SCHEDULE_LABEL,
    TARGET_CHAT_IDS, TZ, db_session, logger, safe_send_message, safe_send_photo,
)
from financetracker.bot.scheduled_job_runs import (
    claim_scheduled_job_run, finalize_scheduled_job_run, schedule_same_day_retry,
)
from financetracker.bot.scheduled_jobs import schedule_startup_lease_check
from financetracker.database.intraday import get_intraday_day, mark_intraday_daily_summary_delivered

INTRADAY_DAILY_PUSH_JOB_NAME = "intraday_daily_push"
INTRADAY_DAILY_PUSH_STARTUP_CATCHUP_DELAY_SECONDS = 11
TEXT = "intraday_daily_push_text"
CHART = "intraday_daily_push_chart"


def is_intraday_daily_push_catchup_due(now_local):
    return now_local.weekday() < 5 and now_local >= now_local.replace(
        hour=INTRADAY_DAILY_PUSH_HOUR, minute=INTRADAY_DAILY_PUSH_MINUTE, second=0, microsecond=0,
    )


async def intraday_daily_push_job(context):
    await _run(context, "scheduled")


async def intraday_daily_push_startup_catchup(context):
    now = datetime.now(TZ)
    if is_intraday_daily_push_catchup_due(now):
        await _run(context, "startup_catchup", now)


async def _retry(context):
    now = datetime.now(TZ)
    if now.date() == context.job.data[0]:
        await _run(context, "retry", now)


async def _prepare(day, bot_id, attempt, path):
    with db_session() as session:
        account = resolve_reporting_account_id(session)
        if not account:
            raise ValueError("No account for daily digest")
        existing = load_push_bundle(
            session, account_id=account, bot_id=bot_id, report_date=day,
            job_key=f"{INTRADAY_DAILY_PUSH_JOB_NAME}:{day.isoformat()}",
        )
        if existing:
            path.write_bytes(existing.chart_png)
            return account, existing
        intraday = get_intraday_day(session, account, day)
        events = intraday_report_events(session, intraday)
    payload = build_intraday_daily_push_payload_from_day(day=intraday, local_tz=TZ, cash_events=events)
    if payload is None:
        raise ValueError("Insufficient intraday observations")
    result = await asyncio.to_thread(
        build_intraday_daily_push_chart, str(path), report_date=day, snapshots=payload["snapshots"],
        positive_movers=payload["positive_movers"], negative_movers=payload["negative_movers"],
        change_components=payload["components"],
    )
    if result is None or not path.stat().st_size:
        raise ValueError("Daily digest chart unavailable")
    bundle = PushBundle(attempt, payload["text"], path.read_bytes())
    with db_session() as session:
        store_push_bundle(session, intraday, bot_id, bundle, job_name=INTRADAY_DAILY_PUSH_JOB_NAME)
    return account, bundle


async def _deliver(bot, day, bundle, path):
    key = f"{INTRADAY_DAILY_PUSH_JOB_NAME}:{day.isoformat()}:{bundle.attempt_id}"
    sent = failed = 0
    retry = False
    for chat_id in TARGET_CHAT_IDS:
        parts = (
            (TEXT, lambda: safe_send_message(bot, chat_id, bundle.message_text, parse_mode=None)),
            (CHART, lambda: safe_send_photo(bot, chat_id, file_path=str(path), filename=path.name)),
        )
        for typ, send in parts:
            try:
                sent += int(await send_tracked_notification(
                    db_session=db_session, claim_delivery=claim_notification_delivery,
                    complete_delivery=complete_notification_delivery, get_delivery_status=get_notification_delivery_status,
                    mark_uncertain=mark_notification_delivery_uncertain, release_delivery=release_notification_delivery,
                    notification_kind="scheduled_job", notification_key=key, chat_id=chat_id, message_type=typ, send=send,
                ))
            except Exception as exc:
                failed += 1
                retry |= not is_uncertain_delivery(exc)
                logger.exception("intraday_daily_push_delivery_failed", "Failed to deliver intraday daily push.",
                                 {"chat_id": chat_id, "message_type": typ, "report_date": day.isoformat()})
    if not failed and (not TARGET_CHAT_IDS or not notification_deliveries_are_complete(
        db_session=db_session, deliveries_complete=notification_deliveries_complete,
        target_chat_ids=TARGET_CHAT_IDS, notification_kind="scheduled_job",
        notification_key=key, message_types={TEXT, CHART},
    )):
        failed, retry = 1, True
    return sent, failed, retry


async def _run(context, source, now=None):
    day = (now or datetime.now(TZ)).date()
    if day.weekday() > 4:
        return
    job = dict(job_name=INTRADAY_DAILY_PUSH_JOB_NAME, run_date=day)
    run, tracked, attempt = claim_scheduled_job_run(
        db_session=db_session, claim_run=claim_daily_job_run, logger=logger, **job,
        trigger_source=source, scheduled_for=INTRADAY_DAILY_PUSH_SCHEDULE_LABEL,
    )
    if not run:
        if tracked and source == "startup_catchup":
            schedule_startup_lease_check(context, session_factory=db_session, callback=_retry, **job)
        return
    sent, failed, retry = 0, 1, False
    try:
        with tempfile.TemporaryDirectory(prefix="financetracker-intraday-") as directory:
            path = Path(directory) / f"intraday-{day.isoformat()}.png"
            account, bundle = await _prepare(day, context.bot.id, attempt, path)
            with db_session() as session:
                if not heartbeat_daily_job_run(session, attempt_id=attempt, **job):
                    return
            sent, failed, retry = await _deliver(context.bot, day, bundle, path)
            if not failed:
                with db_session() as session:
                    if not mark_intraday_daily_summary_delivered(session, account, day):
                        raise RuntimeError("Missing summary for delivered digest")
                    session.commit()
    except Exception as exc:
        failed, retry = 1, not isinstance(exc, BundleConflict)
        # A database exception may contain the bound text and PNG.
        logger.error("intraday_daily_push_failed", "Failed to prepare or deliver intraday daily push.",
                     {"report_date": day.isoformat(), "trigger_source": source, "error_type": type(exc).__name__})
    finally:
        finalize_scheduled_job_run(
            db_session=db_session, complete_run=complete_daily_job_run, release_run=release_daily_job_run,
            logger=logger, tracking_available=tracked, attempt_id=attempt, **job,
            trigger_source=source, sent_total=sent, failed_total=failed,
        )
        if retry:
            schedule_same_day_retry(context, callback=_retry, tz=TZ, **job)
