"""Delivery cases for the opt-in PostgreSQL suite, with an in-memory Telegram transport."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch


_ACCOUNT = "synthetic-delivery"
_FRIDAY = datetime(2026, 12, 11, 16, 10, tzinfo=timezone.utc)
_CHATS = (101, 102)


def _context():
    return SimpleNamespace(bot=SimpleNamespace(
        id=42, send_message=AsyncMock(), send_photo=AsyncMock(),
    ))


def _snapshot(at, value, *, intraday=False):
    from financetracker.database.models import IntradayPortfolioSnapshot, PortfolioSnapshot

    model = IntradayPortfolioSnapshot if intraday else PortfolioSnapshot
    return model(
        account_id=_ACCOUNT, snapshot_date=at.date(), snapshot_at=at, currency="RUB", total_value=value,
    )


def _deposit(operation_id, at, amount, *, currency="RUB"):
    from financetracker.database.models import Operation

    return Operation(
        account_id=_ACCOUNT, operation_id=operation_id, date=at, amount=amount, currency=currency,
        operation_type="OPERATION_TYPE_INPUT", state="OPERATION_STATE_EXECUTED",
    )


class PostgreSQLDeliveryMixin:
    def test_digest_waits_for_operations_then_reuses_both_parts_after_restart(self):
        from sqlalchemy import text
        from telegram.error import BadRequest
        from financetracker.bot import intraday_daily_push_job as push, today_report, today_widget_view
        from financetracker.bot.runtime import SessionLocal
        from financetracker.database.models import IntradayDailySummary, Operation
        from financetracker.database.operation_sync import mark_operations_synced

        closing = _FRIDAY - timedelta(minutes=10)
        with SessionLocal.begin() as session:
            session.add_all([
                _snapshot(closing - timedelta(days=1), 100_000), _snapshot(closing, 150_000),
                _snapshot(closing - timedelta(hours=5), 100_000, intraday=True),
                _snapshot(closing, 150_000, intraday=True),
            ])
            mark_operations_synced(session, _ACCOUNT, closing - timedelta(seconds=1), reconciled=False)

        self.enterContext(patch.object(push, "TARGET_CHAT_IDS", _CHATS))
        first = _context()
        asyncio.run(push._run(first, "scheduled", _FRIDAY))
        first.bot.send_message.assert_not_awaited()
        first.bot.send_photo.assert_not_awaited()
        with SessionLocal() as session:
            self.assertEqual(session.scalar(text("SELECT count(*) FROM bot_daily_job_runs")), 0)
            self.assertEqual(session.scalar(text("SELECT count(*) FROM bot_intraday_push_bundles")), 0)
        widget = json.loads(today_widget_view.build_today_widget_data())
        self.assertEqual(widget["value"], "150 000,00 ₽")
        self.assertIn("Операции", widget["notice"])
        self.assertNotIn("change", widget)
        pending = today_report.build_today_report()
        self.assertIn("150 000,00 ₽", pending)
        self.assertNotIn("Изменение:", pending)
        self.assertNotIn("за всё время", pending)

        with SessionLocal.begin() as session:
            session.add(_deposit("first", closing - timedelta(hours=2), 50_000))
            mark_operations_synced(session, _ACCOUNT, closing, reconciled=False)
        # Each chat misses a different part. Neither may be completed from a later calculation.
        first.bot.send_message.side_effect = [None, BadRequest("synthetic text failure")]
        first.bot.send_photo.side_effect = [BadRequest("synthetic photo failure"), None]
        asyncio.run(push._run(first, "retry", _FRIDAY))
        with SessionLocal.begin() as session:
            self.assertIsNone(session.query(IntradayDailySummary).one().delivered_at)
            self.assertEqual(session.scalar(text(
                "SELECT count(*) FROM bot_notification_deliveries WHERE status='sent'"
            )), 2)
            version, body, raw = session.execute(text(
                "SELECT attempt_id, message_text, chart_png FROM bot_intraday_push_bundles"
            )).one()
            png = bytes(raw)
            self.assertTrue(png.startswith(b"\x89PNG"))
            self.assertIn("Изменение: 0,00 ₽", body)
            session.query(Operation).filter_by(account_id=_ACCOUNT, operation_id="first").one().amount = 40_000

        self.assertIn("+10 000,00 ₽", json.loads(today_widget_view.build_today_widget_data())["change"])
        second = _context()
        asyncio.run(push._run(second, "startup_catchup", _FRIDAY))
        texts = first.bot.send_message.await_args_list + second.bot.send_message.await_args_list
        photos = first.bot.send_photo.await_args_list + second.bot.send_photo.await_args_list
        self.assertEqual([call.kwargs["chat_id"] for call in texts], [101, 102, 102])
        self.assertEqual([call.kwargs["chat_id"] for call in photos], [101, 102, 101])
        self.assertTrue(all(call.kwargs["text"] == body for call in texts))
        self.assertTrue(all(call.kwargs["photo"].input_file_content == png for call in photos))
        with SessionLocal() as session:
            self.assertIsNotNone(session.query(IntradayDailySummary).one().delivered_at)
            self.assertEqual(session.scalar(text("SELECT status FROM bot_daily_job_runs")), "completed")
            rows = session.execute(text(
                "SELECT notification_key, count(*) FROM bot_notification_deliveries WHERE status='sent' "
                "GROUP BY notification_key"
            )).all()
            self.assertEqual(rows, [(f"intraday_daily_push:{_FRIDAY.date()}:{version}", 4)])

    def test_friday_preparation_error_leaves_summary_retryable(self):
        from sqlalchemy import text
        from financetracker.bot import alerts_service, scheduled_jobs as daily, summary_service
        from financetracker.bot.runtime import SessionLocal, TZ

        with SessionLocal.begin() as session:
            session.add(_snapshot(_FRIDAY, 100_000))
        context = _context()
        now = _FRIDAY.astimezone(TZ)
        with (
            patch.object(daily, "TARGET_CHAT_IDS", _CHATS),
            patch.object(alerts_service, "datetime") as trigger_clock,
            patch.object(summary_service, "datetime") as summary_clock,
        ):
            trigger_clock.now.return_value = now
            # Fault at the start of the actual weekly builder. Triggers and all SQL remain real.
            summary_clock.now.side_effect = [ValueError("synthetic clock failure"), now]
            asyncio.run(daily._run_daily_job(context, trigger_source="scheduled", now_local=now))
            context.bot.send_message.assert_not_awaited()
            with SessionLocal() as session:
                self.assertEqual(session.scalar(text("SELECT count(*) FROM bot_daily_job_runs")), 0)
            asyncio.run(daily._run_daily_job(context, trigger_source="startup_catchup", now_local=now))
            self.assertEqual(summary_clock.now.call_count, 2)
        self.assertEqual(context.bot.send_message.await_count, 2)
        with SessionLocal() as session:
            self.assertEqual(session.execute(text(
                "SELECT status, sent_total, failed_total FROM bot_daily_job_runs"
            )).one(), ("completed", 2, 0))
            self.assertEqual(session.scalar(text(
                "SELECT count(*) FROM bot_notification_deliveries WHERE status='sent' AND message_type='week_report'"
            )), 2)

    def test_deposit_bootstrap_keeps_119_and_120_seconds_but_skips_121(self):
        from sqlalchemy import text
        from financetracker.bot import notification_repository as repo
        from financetracker.bot.runtime import SessionLocal

        with SessionLocal.begin() as session:
            for age in (119, 120, 121):
                session.add(_deposit(str(age), _FRIDAY - timedelta(seconds=age), 100))
        with patch.object(repo, "datetime") as clock:
            for elapsed in (0, 60):
                clock.now.return_value = _FRIDAY + timedelta(seconds=elapsed)
                with SessionLocal() as session:
                    rows = repo.get_pending_invest_notifications(session, _ACCOUNT)
                    self.assertEqual([row["operation_id"] for row in rows], ["120", "119"])
                    self.assertEqual(session.scalar(text("SELECT operation_id FROM invest_notifications")), "121")
                    self.assertEqual(session.scalar(text("SELECT cutoff_at FROM invest_notification_bootstraps")),
                                     _FRIDAY - timedelta(seconds=120))

    def test_empty_deposit_history_survives_partial_delivery_past_cutoff(self):
        from sqlalchemy import text
        from telegram.error import BadRequest
        from financetracker.bot import jobs, notification_repository as repo
        from financetracker.bot.runtime import SessionLocal

        with SessionLocal.begin() as session:
            session.add(_snapshot(_FRIDAY, 100_000))
        with patch.object(jobs, "TARGET_CHAT_IDS", _CHATS), patch.object(repo, "datetime") as clock:
            clock.now.return_value = _FRIDAY
            first = _context()
            asyncio.run(jobs.check_invest_notifications(first))
            first.bot.send_message.assert_not_awaited()
            with SessionLocal.begin() as session:
                self.assertEqual(session.scalar(text("SELECT count(*) FROM invest_notification_bootstraps")), 1)
                session.add(_deposit("first", _FRIDAY - timedelta(seconds=61), 100, currency="USD"))
            first.bot.send_message.side_effect = [None, BadRequest("synthetic deposit failure")]
            asyncio.run(jobs.check_invest_notifications(first))
            with SessionLocal() as session:
                self.assertEqual(session.scalar(text("SELECT count(*) FROM invest_notifications")), 0)
                self.assertEqual(session.scalar(text(
                    "SELECT chat_id FROM bot_notification_deliveries WHERE status='sent'"
                )), 101)
            clock.now.return_value = _FRIDAY + timedelta(seconds=60)
            second = _context()
            asyncio.run(jobs.check_invest_notifications(second))
            asyncio.run(jobs.check_invest_notifications(second))
        sends = first.bot.send_message.await_args_list + second.bot.send_message.await_args_list
        self.assertEqual([call.kwargs["chat_id"] for call in sends], [101, 102, 102])
        self.assertTrue(all("100.00 USD" in call.kwargs["text"] and "₽" not in call.kwargs["text"] for call in sends))
        with SessionLocal() as session:
            self.assertEqual(session.scalar(text("SELECT operation_id FROM invest_notifications")), "first")
            self.assertEqual(session.scalar(text(
                "SELECT count(*) FROM bot_notification_deliveries WHERE status='sent'"
            )), 2)
