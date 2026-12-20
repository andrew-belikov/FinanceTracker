"""One repeatable, read-only snapshot per request. No application runtime imports."""

from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from decimal import Decimal
import os
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import DictCursor

from financetracker.database.reporting_account import normalize_reporting_account_id
from financetracker.domain.cashflows import normalize_operation_currency


@dataclass
class Source:
    zone: ZoneInfo
    snapshots: list = field(default_factory=list)
    positions: dict = field(default_factory=lambda: defaultdict(list))
    operations: list = field(default_factory=list)
    aliases: list = field(default_factory=list)
    eligible: list = field(default_factory=list)
    calendar: list = field(default_factory=list)
    baseline: dict | None = None
    synced: object = None
    tax: Decimal = Decimal(13)
    horizon: int = 90
    account: str = ""


def connect(password):
    conn = psycopg2.connect(
        host="db",
        dbname=os.environ["DB_NAME"],
        user="ft_provider",
        password=password,
        connect_timeout=2,
        options="-c statement_timeout=3500 -c timezone=UTC -c search_path=pg_catalog,public",
    )
    conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
    return conn


def read(password, method, params):
    with closing(connect(password)) as conn, conn, conn.cursor(cursor_factory=DictCursor) as cur:
        return load(cur, method, params)


def load(cur, method, params):
    account = normalize_reporting_account_id(os.getenv("TINKOFF_ACCOUNT_ID"))
    if not account:
        cur.execute(
            "SELECT account_id FROM portfolio_snapshots ORDER BY snapshot_date DESC,snapshot_at DESC,id DESC LIMIT 1"
        )
        latest = cur.fetchone()
        account = latest[0] if latest else None
    db = Source(
        ZoneInfo(os.environ["TIMEZONE"]),
        account=account or "",
        horizon=int(os.environ["PAYOUT_CALENDAR_HORIZON_DAYS"]),
        tax=Decimal(os.environ["PAYOUT_CALENDAR_TAX_RATE_PCT"]),
    )
    if not 0 <= db.tax <= 100:
        raise ValueError

    def rows(sql, args=()):
        cur.execute(sql, args)
        return [dict(row) for row in cur]

    intraday = params.get("interval") == "intraday"
    if method in ("portfolio_history", "portfolio_performance", "portfolio_snapshot"):
        db.snapshots = rows(
            """
            SELECT id,snapshot_date,snapshot_at,currency,total_value
            FROM intraday_portfolio_snapshots WHERE account_id=%s ORDER BY snapshot_at,id
        """
            if intraday
            else """
            SELECT id,snapshot_date,snapshot_at,currency,total_value,total_shares,total_bonds,
                   total_etf,total_currencies,total_futures,expected_yield
            FROM portfolio_snapshots WHERE account_id=%s ORDER BY snapshot_at,id
        """,
            (account,),
        )
        if intraday and "assets" not in params:
            day = params.get("from") or (db.snapshots[0]["snapshot_date"] if db.snapshots else None)
            prior = rows(
                """
                SELECT snapshot_date,snapshot_at,currency,total_value FROM portfolio_snapshots
                WHERE account_id=%s AND snapshot_date<%s ORDER BY snapshot_date DESC,snapshot_at DESC,id DESC LIMIT 1
            """,
                (account, day),
            )
            if prior:
                db.baseline = prior[0]
                db.baseline["currency"] = normalize_operation_currency(db.baseline["currency"])
        if method != "portfolio_history" or "assets" in params:
            ids = [
                s["id"]
                for s in db.snapshots
                if not params.get("date") or str(s["snapshot_date"]) <= params["date"]
            ]
            if method == "portfolio_snapshot":
                ids = ids[-1:]
            elif method == "portfolio_performance":
                # Attribution needs holdings at the opening and closing marks only.
                candidates = [
                    s for s in db.snapshots if "to" not in params or str(s["snapshot_date"]) <= params["to"]
                ]
                if "from" in params:
                    previous = [s for s in candidates if str(s["snapshot_date"]) < params["from"]]
                    candidates = previous[-1:] + candidates[len(previous) :]
                ids = [s["id"] for s in candidates[:1] + candidates[-1:]]
                if params.get("view") == "by_month":
                    ids.extend({str(s["snapshot_date"])[:7]: s["id"] for s in candidates}.values())
            elif "from" in params:
                ids = [
                    s["id"] for s in db.snapshots if params["from"] <= str(s["snapshot_date"]) <= params["to"]
                ]
            for row in rows(
                """
                SELECT id,snapshot_id,figi,instrument_uid,asset_uid,ticker,name,instrument_type,
                       quantity,currency,current_price,position_value,weight_pct
                FROM intraday_portfolio_positions WHERE snapshot_id=ANY(%s) ORDER BY id
            """
                if intraday
                else """
                SELECT id,snapshot_id,figi,instrument_uid,asset_uid,ticker,name,instrument_type,
                       quantity,currency,current_price,current_nkd,position_value,weight_pct,
                       expected_yield,expected_yield_pct
                FROM portfolio_positions WHERE snapshot_id=ANY(%s) ORDER BY id
            """,
                (ids,),
            ):
                db.positions[row["snapshot_id"]].append(row)
    if method in ("portfolio_performance", "portfolio_operations") or (
        method == "portfolio_history" and "assets" not in params
    ):
        cur.execute("SELECT synced_through FROM operation_sync WHERE account_id=%s", (account,))
        sync = cur.fetchone()
        db.synced = sync[0] if sync else None
        db.operations = rows(
            """
            SELECT operation_id,parent_operation_id,operation_type,cashflow_category,state,
                   date,amount,currency,instrument_type,figi,instrument_uid,asset_uid,
                   price,commission,yield,accrued_int,quantity,quantity_done
            FROM operations WHERE account_id=%s ORDER BY date,operation_id
        """,
            (account,),
        )
    if method == "portfolio_calendar":
        db.eligible = rows(
            """
            SELECT figi,asset_uid,instrument_uid,instrument_type,ticker,name FROM portfolio_positions
            WHERE snapshot_id=(SELECT id FROM portfolio_snapshots WHERE account_id=%s
               ORDER BY snapshot_date DESC,snapshot_at DESC,id DESC LIMIT 1)
            AND quantity>0 AND instrument_type IN ('share','bond','etf')
        """,
            (account,),
        )
        db.calendar = rows(
            """
            SELECT id,figi,instrument_uid,ticker,name,instrument_type,event_type,payment_date,
                   quantity,amount_per_unit,expected_amount,currency,fetched_at
            FROM payout_calendar_events WHERE account_id=%s
              AND lower(coalesce(source_event_type,'')) NOT LIKE '%%cancel%%'
            ORDER BY payment_date,id
        """,
            (account,),
        )
    if method != "portfolio_history" or "assets" in params:
        db.aliases = rows(
            """
            SELECT DISTINCT p.asset_uid,p.instrument_uid,p.figi,p.ticker,p.name
            FROM portfolio_positions p JOIN portfolio_snapshots s ON s.id=p.snapshot_id
            WHERE s.account_id=%s ORDER BY 1,2,3,4,5
        """,
            (account,),
        )
        db.aliases += rows(
            """
            SELECT DISTINCT o.asset_uid,o.instrument_uid,o.figi,i.ticker,i.name
            FROM operations o LEFT JOIN instruments i ON i.figi=o.figi
            WHERE o.account_id=%s AND (o.asset_uid IS NOT NULL OR o.figi IS NOT NULL OR o.instrument_uid IS NOT NULL)
            ORDER BY 1,2,3,4,5
        """,
            (account,),
        )
        # Restrict the global alias directory to issues observed on this account.
        known = db.aliases + db.calendar
        uids, instruments, figis = (
            [r[k] for r in known if r.get(k)] for k in ("asset_uid", "instrument_uid", "figi")
        )
        db.aliases = (
            rows(
                """
            SELECT asset_uid,instrument_uid,figi,ticker,name FROM asset_aliases
            WHERE asset_uid=ANY(%s) OR instrument_uid=ANY(%s) OR figi=ANY(%s)
            ORDER BY last_seen_at DESC,id DESC
        """,
                (uids, instruments, figis),
            )
            + db.aliases
        )
    for row in (
        db.snapshots + db.operations + db.calendar + [p for group in db.positions.values() for p in group]
    ):
        row["currency"] = normalize_operation_currency(row.get("currency"))
    return db
