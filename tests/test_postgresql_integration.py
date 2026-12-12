"""Opt-in PostgreSQL 16 checks for the production SQL and migration path."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import unittest
from datetime import datetime, timezone


if __package__:
    from .postgres_delivery import PostgreSQLDeliveryMixin
    from .postgres_income import PostgreSQLIncomeMixin
else:
    from postgres_delivery import PostgreSQLDeliveryMixin
    from postgres_income import PostgreSQLIncomeMixin


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RUN_INTEGRATION = os.getenv("FINANCETRACKER_POSTGRES_INTEGRATION") == "1"


@unittest.skipUnless(RUN_INTEGRATION, "requires PostgreSQL 16 integration environment")
class PostgreSQLIntegrationTests(PostgreSQLIncomeMixin, PostgreSQLDeliveryMixin, unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from sqlalchemy.engine import make_url
        from financetracker.config.database import read_database_settings

        url = make_url(read_database_settings().dsn)
        if url.database != "financetracker_ci" or url.host not in ("127.0.0.1", "localhost", "::1"):
            raise RuntimeError("Integration tests require a disposable local financetracker_ci database")
        if url.query.get("host") and not str(url.query["host"]).startswith("/"):
            raise RuntimeError("Only a local PostgreSQL socket override is permitted")
        from sqlalchemy import text
        from financetracker.tracker.app import SessionLocal

        with SessionLocal() as session:
            if session.scalar(text("SELECT current_database()")) != "financetracker_ci":
                raise RuntimeError("Unexpected integration database")
        cls.environment = os.environ.copy()
        cls.environment.update(
            {
                "MIGRATIONS_DIR": str(PROJECT_ROOT / "migrations"),
                "PYTHONPATH": os.pathsep.join(
                    [
                        str(PROJECT_ROOT / "src"),
                        str(PROJECT_ROOT / "src" / "financetracker" / "tracker"),
                        str(PROJECT_ROOT / "src" / "financetracker" / "bot"),
                        cls.environment.get("PYTHONPATH", ""),
                    ]
                ),
            }
        )
        for arguments in ((), (), ("--check",)):
            subprocess.run(
                [sys.executable, "-m", "financetracker.tracker.migrate", *arguments],
                cwd=PROJECT_ROOT,
                env=cls.environment,
                check=True,
            )

    def setUp(self) -> None:
        from sqlalchemy import text

        from financetracker.tracker import app as tracker_app

        with tracker_app.SessionLocal() as session:
            session.execute(
                text(
                    """
                    TRUNCATE TABLE
                        operation_sync,
                        intraday_portfolio_positions,
                        intraday_portfolio_snapshots,
                        intraday_daily_summaries,
                        invest_notification_bootstraps,
                        bot_intraday_push_bundles,
                        portfolio_positions,
                        portfolio_snapshots,
                        instruments,
                        operations,
                        income_events,
                        asset_aliases,
                        rebalance_targets,
                        invest_notifications,
                        bot_daily_job_runs,
                        bot_notification_deliveries,
                        payout_calendar_events
                    RESTART IDENTITY CASCADE
                    """
                )
            )
            session.commit()

    def test_upgrade_populated_legacy_relations_preserves_old_readers(self):
        from sqlalchemy import text
        from financetracker.tracker.app import SessionLocal

        migration = PROJECT_ROOT / "migrations" / "20261212_operation_sync_and_delivery.sql"
        # This connection rolls back all isolated DDL on close.
        with SessionLocal() as session:
            connection = session.connection()
            connection.exec_driver_sql("""
                CREATE SCHEMA synthetic_upgrade;
                SET LOCAL search_path TO synthetic_upgrade;
                CREATE TABLE invest_notifications (account_id text, operation_id text);
                CREATE TABLE operations (account_id text, date timestamptz);
                CREATE TABLE income_events (id integer primary key, notified boolean default false);
                INSERT INTO invest_notifications VALUES ('a','1'), ('a','2');
                INSERT INTO income_events VALUES (1, true), (2, false);
            """)
            connection.exec_driver_sql(migration.read_text(encoding="utf-8"))
            session.execute(text("INSERT INTO income_events (id) VALUES (3)"))
            self.assertEqual(session.execute(text(
                "SELECT id, notification_suppressed FROM income_events WHERE NOT notified ORDER BY id"
            )).all(), [(2, False), (3, False)])
            self.assertEqual(session.execute(text(
                "SELECT account_id, EXTRACT(epoch FROM cutoff_at) FROM invest_notification_bootstraps"
            )).all(), [("a", 0)])

    def test_competing_claims_and_stale_owner(self):
        from concurrent.futures import ThreadPoolExecutor
        from datetime import timedelta
        from threading import Barrier
        from financetracker.bot import notification_repository as repo
        from financetracker.bot.runtime import SessionLocal

        barrier = Barrier(2)
        now = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)
        job = dict(job_name="synthetic", run_date=now.date())

        def claim(attempt):
            with SessionLocal() as session:
                barrier.wait(timeout=10)
                return repo.claim_daily_job_run(session, attempt_id=attempt, now_utc=now, **job)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(claim, ("a", "b")))
        self.assertCountEqual(outcomes, [True, False])
        owner = ("a", "b")[outcomes.index(True)]
        with SessionLocal() as session:
            self.assertTrue(repo.claim_daily_job_run(
                session, attempt_id="replacement", now_utc=now + timedelta(minutes=16), **job,
            ))
            for attempt, accepted in ((owner, False), ("replacement", True)):
                self.assertEqual(repo.complete_daily_job_run(
                    session, attempt_id=attempt, sent_total=2, failed_total=0, **job,
                ), accepted)

    def test_period_reader_does_not_sort_full_history(self):
        from sqlalchemy import text
        from financetracker.database.operations import OPERATIONS_DEDUP_CTE
        from financetracker.tracker.app import SessionLocal

        with SessionLocal() as session:
            session.execute(text("""
                INSERT INTO operations (account_id, operation_id, date, operation_type, state, amount, currency, created_at)
                SELECT 'synthetic', n::text, TIMESTAMPTZ '2026-01-01' + n * interval '1 minute',
                       'OPERATION_TYPE_INPUT', 'OPERATION_STATE_EXECUTED', 1, 'RUB', now()
                FROM generate_series(1, 15000) n
            """))
            session.execute(text("ANALYZE operations"))
            plan = session.scalar(text(
                "EXPLAIN (ANALYZE, FORMAT JSON) " + OPERATIONS_DEDUP_CTE +
                " SELECT sum(amount) FROM operations_dedup WHERE account_id = 'synthetic' "
                "AND date >= TIMESTAMPTZ '2026-01-01 02:00:00+00' AND date < TIMESTAMPTZ '2026-01-01 02:04:00+00'"
            ))[0]["Plan"]
            nodes = [plan]
            for node in nodes:
                nodes.extend(node.get("Plans", []))
            self.assertNotIn("Sort", [node["Node Type"] for node in nodes])
            reads = [n for n in nodes if n.get("Relation Name") == "operations"]
            self.assertEqual(sum(n["Actual Rows"] for n in reads), 4)
            self.assertLess(sum(n.get("Rows Removed by Filter", 0) for n in reads), 100)

    def test_tracker_bot_and_reporter_queries_run_against_postgresql(self):
        from financetracker.bot import queries as bot_queries
        from financetracker.reporting import report_payload
        from financetracker.reporting import repository as reporting_repository
        from financetracker.bot import runtime as bot_runtime
        from financetracker.tracker import app as tracker_app

        with tracker_app.SessionLocal() as session:
            self.assertEqual(session.query(tracker_app.PortfolioSnapshot).count(), 0)

        with bot_runtime.db_session() as session:
            self.assertIsNone(bot_queries.resolve_reporting_account_id(session))
            self.assertIsNone(reporting_repository.resolve_reporting_account_id(session))

        self.assertEqual(
            report_payload.resolve_monthly_report_period(year=2026, month=1),
            (2026, 1),
        )

    def test_timezone_migration_uses_timestamptz_and_returns_aware_instants(self):
        from sqlalchemy import text

        from financetracker.tracker import app as tracker_app

        with tracker_app.SessionLocal() as session:
            legacy_columns = session.execute(
                text(
                    """
                    SELECT table_name, column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'public'
                      AND data_type = 'timestamp without time zone'
                    """
                )
            ).all()
            self.assertEqual(legacy_columns, [])

            snapshot = tracker_app.PortfolioSnapshot(
                account_id="timezone-integration",
                snapshot_at=datetime(2026, 9, 15, 6, 0, tzinfo=timezone.utc),
                snapshot_date=datetime(2026, 9, 15, tzinfo=timezone.utc).date(),
                currency="RUB",
            )
            session.add(snapshot)
            session.commit()
            snapshot_id = snapshot.id

        with tracker_app.SessionLocal() as session:
            restored = session.get(tracker_app.PortfolioSnapshot, snapshot_id)
            self.assertIsNotNone(restored)
            self.assertIsNotNone(restored.snapshot_at.tzinfo)
            self.assertEqual(restored.snapshot_at.utcoffset(), timezone.utc.utcoffset(None))

    def test_timestamptz_bucketing_uses_requested_local_date(self):
        from sqlalchemy import text

        from financetracker.tracker import app as tracker_app

        with tracker_app.SessionLocal() as session:
            local_date = session.execute(
                text(
                    "SELECT ('2026-09-15 22:30:00+00'::timestamptz "
                    "AT TIME ZONE 'Europe/Moscow')::date"
                )
            ).scalar_one()

        self.assertEqual(str(local_date), "2026-09-16")


if __name__ == "__main__":
    unittest.main()
