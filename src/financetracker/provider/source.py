"""One repeatable, read-only snapshot per request. No application runtime imports."""

from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
import os
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import DictCursor
from psycopg2.sql import SQL

from financetracker.common.time_utils import local_civil_bounds_to_utc
from financetracker.domain.operations import (
    INCOME_OPERATION_TYPES,
    INCOME_OPERATION_TYPE_MAP,
    INCOME_TAX_TYPES,
)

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


DAILY = SQL("""
    SELECT id,snapshot_date,snapshot_at,currency,total_value,total_shares,total_bonds,
           total_etf,total_currencies,total_futures,expected_yield
    FROM portfolio_snapshots WHERE account_id=%s
""")
INTRADAY = SQL("""
    SELECT id,snapshot_date,snapshot_at,currency,total_value
    FROM intraday_portfolio_snapshots WHERE account_id=%s
""")
OPERATIONS = SQL("""
    SELECT operation_id,parent_operation_id,operation_type,cashflow_category,state,
           date,amount,currency,instrument_type,figi,instrument_uid,asset_uid,
           price,commission,yield,accrued_int,quantity,quantity_done
    FROM operations WHERE account_id=%s
""")
ORDER = SQL(" ORDER BY date,operation_id")


def snapshots(rows, account, method, p, intraday):
    latest = SQL(" ORDER BY snapshot_date DESC,snapshot_at DESC,id DESC LIMIT 1")
    if method == "portfolio_snapshot":
        if "date" not in p:
            return rows(DAILY + latest, (account,))
        found = rows(DAILY + SQL(" AND snapshot_date<=%s") + latest, (account, p["date"]))
        if found and (str(found[0]["snapshot_date"]) == p["date"] or p.get("match") == "on_or_before"):
            return found
        # The reader uses this second row only to suggest a neighbouring date.
        return found + rows(
            DAILY + SQL(" AND snapshot_date>%s ORDER BY snapshot_date LIMIT 1"), (account, p["date"])
        )
    query = INTRADAY if intraday else DAILY
    order = SQL(" ORDER BY snapshot_at,id")
    if "from" not in p:
        return rows(query + order, (account,))
    prior = rows(query + SQL(" AND snapshot_date<%s") + latest, (account, p["from"]))
    return prior + rows(
        query + SQL(" AND snapshot_date BETWEEN %s AND %s") + order, (account, p["from"], p["to"])
    )


def day_bounds(first, last, zone):
    if last == date.max or first == date.min:
        # Keep inclusive civil dates representable at the ISO limits.
        start = "-infinity" if first == date.min else datetime.combine(first, datetime.min.time(), zone)
        end = (
            "infinity"
            if last == date.max
            else datetime.combine(last + timedelta(days=1), datetime.min.time(), zone)
        )
        return start, end
    return local_civil_bounds_to_utc(first, last + timedelta(days=1), zone)


def operations(rows, account, db, method, p):
    if "after_at" in p:
        start, end = (datetime.fromisoformat(p[k]) for k in ("after_at", "through_at"))
        scoped = rows(OPERATIONS + SQL(" AND date>%s AND date<=%s") + ORDER, (account, start, end))
    elif "from" in p:
        start, end = day_bounds(date.fromisoformat(p["from"]), date.fromisoformat(p["to"]), db.zone)
        if method != "portfolio_operations":
            # Never lose a late flow after the opening observation, including across gaps.
            opening = [s["snapshot_at"] for s in db.snapshots if str(s["snapshot_date"]) < p["from"]]
            if db.baseline:
                opening.append(db.baseline["snapshot_at"])
            if opening:
                start = max(opening)
        scoped = rows(OPERATIONS + SQL(" AND date>=%s AND date<%s") + ORDER, (account, start, end))
    else:
        return rows(OPERATIONS + ORDER, (account,))
    # Linked taxes or the parent of a fee can fall outside the requested window.
    # These rows provide context only. Readers still apply the original interval.
    ids = {r["operation_id"] for r in scoped}
    parents = {r["parent_operation_id"] for r in scoped if r["parent_operation_id"]} - ids
    payouts = (
        [r for r in scoped if r["operation_type"] in INCOME_OPERATION_TYPES]
        if method == "portfolio_operations"
        else []
    )
    if not parents and not payouts:
        return scoped
    clauses = []
    args = [account]
    if parents:
        # A refund can point to a tax that itself points to a payout. UNION
        # visits each account-scoped link once, including malformed cycles.
        clauses.append(
            SQL("""operation_id IN (
            WITH RECURSIVE linked AS (
                SELECT operation_id,parent_operation_id FROM operations
                WHERE account_id=%s AND operation_id=ANY(%s)
                UNION
                SELECT o.operation_id,o.parent_operation_id
                FROM operations o JOIN linked l ON o.operation_id=l.parent_operation_id
                WHERE o.account_id=%s
            )
            SELECT operation_id FROM linked
        )""")
        )
        args.extend((account, sorted(parents), account))
    if payouts:
        clauses.append(SQL("(parent_operation_id=ANY(%s) AND operation_type=ANY(%s))"))
        args.extend(([r["operation_id"] for r in payouts], sorted(INCOME_TAX_TYPES)))
        if "after_at" in p:
            # Complete only the two boundary days for local income grouping.
            days = {s.astimezone(db.zone).date() for s in (start, end)}
            for day in sorted(days):
                clauses.append(SQL("(date>=%s AND date<%s AND operation_type=ANY(%s))"))
                args.extend(
                    (
                        *day_bounds(day, day, db.zone),
                        list(INCOME_OPERATION_TYPE_MAP),
                    )
                )
    extra = rows(OPERATIONS + SQL(" AND (") + SQL(" OR ").join(clauses) + SQL(")"), args)
    scoped.extend(r for r in extra if r["operation_id"] not in ids)
    scoped.sort(key=lambda r: (r["date"], r["operation_id"]))
    return scoped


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
        db.snapshots = snapshots(rows, account, method, params, intraday)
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
            points = db.snapshots
            if method == "portfolio_snapshot":
                points = [
                    s for s in points if not params.get("date") or str(s["snapshot_date"]) <= params["date"]
                ]
            elif method == "portfolio_performance":
                # The period query already includes the opening observation.
                monthly = (
                    {str(s["snapshot_date"])[:7]: s for s in points}
                    if params.get("view") == "by_month"
                    else {}
                )
                points = points[:1] + list(monthly.values()) + points[-1:]
            elif "from" in params:
                points = [s for s in points if str(s["snapshot_date"]) >= params["from"]]
            ids = [s["id"] for s in points]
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
        db.operations = operations(rows, account, db, method, params)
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
    # A complete, unfiltered snapshot has its own identity and display metadata.
    # Historical lookup remains necessary for ambiguous tickers and closed issues.
    needs_directory = "assets" in params or method != "portfolio_history"
    if method == "portfolio_snapshot" and "assets" not in params:
        needs_directory = any(
            not all(r.get(k) for k in ("asset_uid", "name", "ticker", "instrument_type"))
            for group in db.positions.values()
            for r in group
        )
    if method == "portfolio_operations" and "assets" not in params:
        needs_directory = any(
            r.get("asset_uid") or r.get("instrument_uid") or r.get("figi") for r in db.operations
        )
    if needs_directory:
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
        # Older operations can supply the class of an issue even outside the
        # requested period. Fetch only the first known class per identity.
        if ("from" in params or "after_at" in params) and (
            method == "portfolio_performance"
            or method == "portfolio_operations"
            and any(not r.get("instrument_type") for r in db.operations)
        ):
            db.aliases += rows(
                """
                SELECT asset_uid,instrument_uid,figi,instrument_type FROM (
                    SELECT DISTINCT ON (asset_uid,instrument_uid,figi)
                        asset_uid,instrument_uid,figi,instrument_type,date,operation_id
                    FROM operations WHERE account_id=%s AND instrument_type IS NOT NULL AND instrument_type<>''
                    ORDER BY asset_uid,instrument_uid,figi,date,operation_id
                ) first_class ORDER BY date,operation_id
            """,
                (account,),
            )
        # Restrict the global alias directory to issues observed on this account.
        known = db.aliases + db.calendar
        uids, instruments, figis = (
            sorted({r[k] for r in known if r.get(k)}) for k in ("asset_uid", "instrument_uid", "figi")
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
