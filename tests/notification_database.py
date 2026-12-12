"""Synthetic local ledger to exercise the real claim, retry and completion SQL."""
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from financetracker.database.models import IntradayDailySummary, InvestNotification


def notification_sessions(case):
    engine = create_engine("sqlite://")
    case.addCleanup(engine.dispose)
    IntradayDailySummary.__table__.create(engine)
    InvestNotification.__table__.create(engine)
    with engine.begin() as conn:
        conn.exec_driver_sql("""
            CREATE TABLE bot_daily_job_runs (
                job_name TEXT, run_date DATE, status TEXT, attempt_id TEXT, claimed_at TIMESTAMP,
                created_at TIMESTAMP, heartbeat_at TIMESTAMP, completed_at TIMESTAMP, sent_total INTEGER,
                failed_total INTEGER, PRIMARY KEY (job_name, run_date)
            )
        """)
        conn.exec_driver_sql("""
            CREATE TABLE bot_notification_deliveries (
                notification_kind TEXT, notification_key TEXT, chat_id BIGINT, message_type TEXT,
                status TEXT, attempt_id TEXT, claimed_at TIMESTAMP, created_at TIMESTAMP,
                updated_at TIMESTAMP, delivered_at TIMESTAMP,
                PRIMARY KEY (notification_kind, notification_key, chat_id, message_type)
            )
        """)
        conn.exec_driver_sql("""
            CREATE TABLE bot_intraday_push_bundles (
                report_date DATE PRIMARY KEY, account_id TEXT, bot_id BIGINT, attempt_id TEXT,
                message_text TEXT, chart_png BLOB
            )
        """)
        conn.exec_driver_sql("""
            CREATE TABLE invest_notification_bootstraps (account_id TEXT PRIMARY KEY, cutoff_at TIMESTAMP)
        """)
        conn.exec_driver_sql("""
            CREATE TABLE operations_dedup (
                account_id TEXT, operation_id TEXT, date TIMESTAMP, amount INTEGER, currency TEXT,
                cashflow_category TEXT, operation_type TEXT, state TEXT
            )
        """)
    return sessionmaker(engine)
