"""Partial failures across fresh SQL sessions, with no external transport."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy import text
from telegram.error import BadRequest, TimedOut

from financetracker.bot import jobs, notification_repository, rebalance_service, scheduled_job_runs
from tests.notification_database import notification_sessions


class DeliveryCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.addCleanup(jobs._sync_scheduled_job_seams)
        self.sessions = notification_sessions(self)
        self.context = SimpleNamespace(bot=SimpleNamespace(id=42))
        self.enterContext(patch.object(jobs, "db_session", self.sessions))
        self.enterContext(patch.object(jobs, "logger"))
        self.enterContext(patch.object(jobs, "TARGET_CHAT_IDS", (101, 102)))
        self.send = self.enterContext(patch.object(jobs, "safe_send_message", new_callable=AsyncMock))

    def scalar(self, query):
        with self.sessions() as session:
            return session.scalar(text(query))


class DailyPreparationTests(DeliveryCase):
    def setUp(self):
        super().setUp()
        self.now = datetime(2026, 12, 11, 19, 10, tzinfo=jobs.TZ)
        self.triggers = self.enterContext(patch.object(jobs, "build_triggers_messages", return_value=[]))
        self.week = self.enterContext(patch.object(jobs, "build_week_summary", return_value="week"))
        self.month = self.enterContext(patch.object(jobs, "build_month_summary", return_value="month"))
        self.retry = self.enterContext(patch("financetracker.bot.scheduled_jobs.schedule_same_day_retry"))

    async def run_job(self):
        await jobs._run_daily_job(self.context, trigger_source="scheduled", now_local=self.now)

    async def test_startup_rechecks_unfinished_daily_lease_once_then_skips_completed(self):
        queue = self.context.job_queue = Mock()
        queue.get_jobs_by_name.return_value = []
        heartbeat = self.now.astimezone(timezone.utc)
        with self.sessions() as session:
            notification_repository.claim_daily_job_run(
                session, job_name=jobs.DAILY_JOB_NAME, run_date=self.now.date(),
                attempt_id="stopped", now_utc=heartbeat,
            )
        with patch.object(notification_repository, "datetime") as clock:
            clock.now.return_value = heartbeat + timedelta(seconds=11)
            await jobs._run_daily_job(self.context, trigger_source="startup_catchup", now_local=self.now)
            self.send.assert_not_awaited()
            queue.run_once.assert_called_once()
            check = queue.run_once.call_args
            self.assertEqual(check.kwargs["when"], heartbeat + timedelta(minutes=15, seconds=1))
            self.context.job = SimpleNamespace(data=check.kwargs["data"])
            clock.now.return_value = check.kwargs["when"]
            with patch("financetracker.bot.scheduled_jobs.datetime") as local_clock:
                local_clock.now.return_value = clock.now.return_value
                await check.args[0](self.context)
            self.assertEqual(self.send.await_count, 2)
            await jobs._run_daily_job(self.context, trigger_source="startup_catchup", now_local=self.now)
            queue.run_once.assert_called_once()
            self.assertEqual(self.scalar("SELECT status FROM bot_daily_job_runs"), "completed")

    async def test_friday_failure_and_empty_triggers_allow_second_attempt(self):
        self.week.side_effect = [ValueError("not ready"), "week"]
        await self.run_job()
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM bot_daily_job_runs"), 0)
        self.send.assert_not_awaited()
        self.retry.assert_called_once()
        await self.run_job()
        self.assertEqual(self.send.await_count, 2)
        self.assertEqual(self.scalar("SELECT status FROM bot_daily_job_runs"), "completed")

    async def test_month_end_with_week_and_independent_pdf_retries_only_missing_summary(self):
        self.now = datetime(2026, 7, 31, 19, 10, tzinfo=jobs.TZ)
        self.month.side_effect = ["", "month"]
        with self.sessions.begin() as session:
            session.execute(text("""
                INSERT INTO bot_daily_job_runs (job_name, run_date, status)
                VALUES ('monthly_pdf_delivery', '2026-07-31', 'completed')
            """))
        with patch.object(jobs, "request_monthly_report_pdf") as pdf:
            await self.run_job()
            self.assertEqual(self.scalar("SELECT COUNT(*) FROM bot_daily_job_runs"), 1)
            await self.run_job()
        pdf.assert_not_called()
        self.week.assert_called_once()
        self.assertEqual([call.args[2] for call in self.send.await_args_list], ["week", "week", "month", "month"])
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM bot_daily_job_runs WHERE status='completed'"), 2)

    async def test_trigger_failure_differs_from_legitimately_empty_day(self):
        self.now -= timedelta(days=1)
        self.triggers.side_effect = [ValueError("missing inputs"), []]
        await self.run_job()
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM bot_daily_job_runs"), 0)
        await self.run_job()
        self.assertEqual(self.scalar("SELECT sent_total FROM bot_daily_job_runs WHERE status='completed'"), 0)
        self.send.assert_not_awaited()

    async def test_ambiguous_network_outcome_blocks_completion_without_retry(self):
        self.send.side_effect = [TimedOut("timeout"), None]
        await self.run_job()
        self.retry.assert_not_called()
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM bot_daily_job_runs"), 0)
        await self.run_job()
        self.assertEqual(self.send.await_count, 2)
        self.retry.assert_not_called()

    async def test_lost_lease_prevents_all_sends(self):
        with patch.object(jobs, "_heartbeat_scheduled_job_run", return_value=False):
            await self.run_job()
        self.assertEqual(self.scalar("SELECT COUNT(*) FROM bot_daily_job_runs"), 0)
        self.send.assert_not_awaited()

    def test_retry_is_coalesced_bounded_and_expires_at_midnight(self):
        queue = Mock()
        self.context.job_queue = queue
        queue.get_jobs_by_name.return_value = []
        def schedule():
            scheduled_job_runs.schedule_same_day_retry(
                self.context, callback=jobs.daily_job, run_date=self.now.date(), job_name="test", tz=jobs.TZ,
            )
        with patch.object(scheduled_job_runs, "datetime") as clock:
            clock.now.return_value = self.now
            schedule()
            queue.get_jobs_by_name.return_value = [Mock()]
            schedule()
            queue.get_jobs_by_name.return_value = []
            self.context.job = SimpleNamespace(data=(self.now.date(), 3))
            schedule()
            self.context.job = None
            clock.now.return_value = self.now.replace(hour=23, minute=56)
            schedule()
        queue.run_once.assert_called_once()
        self.assertEqual(queue.run_once.call_args.kwargs["data"], (self.now.date(), 1))


class InvestRecoveryTests(DeliveryCase):
    def setUp(self):
        super().setUp()
        self.now = datetime(2026, 12, 11, 19, 10, tzinfo=timezone.utc)
        self.enterContext(patch.object(jobs, "resolve_reporting_account_id", return_value="account"))
        self.plan = self.enterContext(patch.object(jobs, "build_invest_text_for_account", return_value="plan"))
        with self.sessions.begin() as session:
            session.execute(text("CREATE VIEW operations AS SELECT * FROM operations_dedup"))
        # The synthetic relation is the projected operations table.
        self.enterContext(patch.object(notification_repository, "operations_dedup_statement", text))

    def deposit(self, age, currency="RUB"):
        with self.sessions.begin() as session:
            session.execute(text("""
                INSERT INTO operations_dedup VALUES (
                    'account', :id, :stamp, 100, :currency, NULL,
                    'OPERATION_TYPE_INPUT', 'OPERATION_STATE_EXECUTED'
                )
            """), {"id": str(age), "stamp": self.now - timedelta(seconds=age), "currency": currency})

    def bootstrap(self):
        with self.sessions() as session:
            notification_repository.bootstrap_invest_notifications(session, "account", now_utc=self.now)

    def pending(self):
        with self.sessions() as session:
            return [r["operation_id"] for r in notification_repository.get_pending_invest_notifications(session, "account")]

    def test_cutoff_is_fixed_even_if_initial_history_is_empty(self):
        self.bootstrap()
        self.assertEqual(self.pending(), [])
        for age in (119, 120, 121):
            self.deposit(age)
        self.assertEqual(self.pending(), ["120", "119"])
        self.assertEqual(self.pending(), ["120", "119"])

    def test_legacy_partial_recipient_is_not_silenced_by_bootstrap(self):
        self.deposit(121)
        self.deposit(122)
        with self.sessions.begin() as session:
            session.execute(text("""
                INSERT INTO bot_notification_deliveries (notification_kind, notification_key, chat_id, message_type, status)
                VALUES ('invest_notification', '121', 101, 'invest', 'sent')
            """))
        self.bootstrap()
        self.assertEqual(self.pending(), ["121"])
        self.assertEqual(self.scalar("SELECT operation_id FROM invest_notifications"), "122")

    async def test_same_operation_id_on_two_accounts_has_independent_deliveries(self):
        self.deposit(61)
        self.bootstrap()
        with self.sessions.begin() as session:
            session.execute(text("""
                INSERT INTO operations_dedup VALUES (
                    'second', '61', :stamp, 150, 'RUB', NULL,
                    'OPERATION_TYPE_INPUT', 'OPERATION_STATE_EXECUTED'
                )
            """), {"stamp": self.now})
            notification_repository.bootstrap_invest_notifications(session, "second", now_utc=self.now)
        await jobs.check_invest_notifications(self.context)
        with patch.object(jobs, "resolve_reporting_account_id", return_value="second"):
            await jobs.check_invest_notifications(self.context)
            await jobs.check_invest_notifications(self.context)
        self.assertEqual(self.send.await_count, 4)
        self.assertEqual(self.scalar("SELECT count(DISTINCT notification_key) FROM bot_notification_deliveries"), 2)

    async def test_first_deposit_survives_partial_delivery_and_restart(self):
        self.deposit(61)
        self.bootstrap()
        self.send.side_effect = [None, BadRequest("rejected"), None]
        await jobs.check_invest_notifications(self.context)
        self.assertEqual(self.pending(), ["61"])
        await jobs.check_invest_notifications(self.context)
        self.assertEqual(self.pending(), [])
        self.assertEqual([call.args[1] for call in self.send.await_args_list], [101, 102, 102])

    async def test_foreign_and_unknown_nominals_never_enter_ruble_plan(self):
        self.deposit(61, " usd ")
        self.deposit(62, None)
        self.bootstrap()
        await jobs.check_invest_notifications(self.context)
        self.plan.assert_not_called()
        texts = [call.args[2] for call in self.send.await_args_list]
        self.assertEqual(len(texts), 4)
        self.assertTrue(all("₽" not in msg for msg in texts))
        self.assertIn("100.00 UNKNOWN", texts[0])
        self.assertIn("100.00 USD", texts[-1])

    def test_deposit_amount_survives_unavailable_or_missing_targets(self):
        header = "💸 Получено пополнение: 10 000 ₽"
        for targets, notice in (
            (None, rebalance_service.REBALANCE_FEATURE_UNAVAILABLE_TEXT),
            ({}, rebalance_service.REBALANCE_TARGETS_NOT_CONFIGURED_TEXT),
        ):
            with self.subTest(targets=targets), patch.object(
                rebalance_service, "get_rebalance_targets", return_value=targets,
            ):
                render = rebalance_service.build_invest_text_for_account
                self.assertEqual(render(None, "account", 10000, header=header), header + "\n" + notice)
                self.assertEqual(render(None, "account", 10000), notice)

    def test_foreign_position_also_blocks_ruble_allocation(self):
        with (
            patch.object(rebalance_service, "get_rebalance_targets", return_value={"stocks": Decimal(100)}),
            patch.object(rebalance_service, "get_latest_snapshot_with_id", return_value={
                "snapshot_date": self.now.date(), "total_value": 120, "currency": "RUB", "id": 1,
            }),
            patch.object(rebalance_service, "get_positions_for_snapshot", return_value=[
                {"currency": "USD", "position_value": 10, "instrument_type": "share"},
            ]),
            patch.object(rebalance_service, "compute_invest_plan") as plan,
        ):
            result = rebalance_service.build_invest_text_for_account(None, "account", 100, header="Пополнение")
        self.assertIn("Пополнение", result)
        self.assertIn("план не рассчитан", result)
        plan.assert_not_called()
