from __future__ import annotations

import random
from datetime import date, datetime, timedelta

from financetracker.bot.month_templates import MonthContext, render_month_text
from financetracker.domain.rebalance import (
    instrument_type_to_group,
)
from financetracker.domain.performance import (
    valuation_bounds,
    as_utc,
    compute_cost_basis_pnl_pct,
    compute_period_delta_excluding_external_flow,
)
from financetracker.bot.financials_repository import (
    get_commissions_for_period,
    get_deposits_for_period,
    get_income_currency_breakdown_for_period,
    get_income_for_period,
    get_iis_tax_deductions_for_period,
    get_net_external_flow_for_period,
    get_net_external_contributions,  # noqa: F401 - services compatibility seam
    get_taxes_for_period,
    get_tax_refunds_for_period,
)
from financetracker.bot.portfolio_repository import (
    get_last_snapshot_before_date,
    get_latest_snapshot_with_id,
    get_latest_snapshots,  # noqa: F401 - services compatibility seam
    get_month_snapshots,
    get_positions_for_snapshot,
    get_positions_diff_rows,
    get_positions_diff_snapshot_bounds,
)
from financetracker.bot.reporting_account import resolve_reporting_account_id
from financetracker.bot.runtime import (
    ACCOUNT_FRIENDLY_NAME,
    MONTHS_RU,
    PLAN_ANNUAL_CONTRIB_RUB,
    REPORTING_ACCOUNT_UNAVAILABLE_TEXT,
    TZ,
    read_report_session as db_session,
    fmt_decimal_rub,
    fmt_pct,
    fmt_rub,
    local_reporting_bounds_utc,
)
from financetracker.bot.today_report import build_today_report
from financetracker.bot.week_templates import WeekContext, render_week_text


from financetracker.bot.performance_service import (
    append_income_currency_breakdown,
    append_tax_refund_line,
)

PHRASES_AHEAD = [
    "Вы идёте чуть впереди ориентировочного графика — так держать 💪",
    "По взносам вы уже обгоняете план — можно даже немного выдохнуть 😊",
    "График пополнений опережает плановый — отличный темп!",
    "Вы двигаетесь быстрее ориентирного графика — это даёт хороший запас по времени.",
    "План по пополнениям сейчас даже немного обгоняете — очень комфортная позиция.",
]
PHRASES_ON_TRACK = [
    "Вы идёте примерно по ориентировочному графику — всё в порядке 👍",
    "Пополнения близки к графику, можно продолжать в том же духе.",
    "Вы держите нормальный темп, ориентир по году пока соблюдается.",
    "По взносам вы сейчас около плановой траектории — всё идёт по плану.",
    "Глобально вы находитесь рядом с графиком — можно спокойно продолжать.",
]
PHRASES_BEHIND = [
    "Сейчас вы чуть позади ориентировочного графика, но это легко наверстать.",
    "Темп пополнений пока ниже плана, но у вас есть время выровнять траекторию.",
    "Есть небольшой лаг по взносам — можно подумать, как закрыть его в ближайшие месяцы.",
    "Сейчас вы чуть отстаёте от ориентирного графика, но критичного отставания нет.",
    "Темп взносов ниже планового, но с учётом горизонта это ещё поправимо.",
]

def build_help_text() -> str:
    schedule_label = globals().get("DAILY_JOB_SCHEDULE_LABEL", "18:00")
    peak_schedule_label = globals().get("YESTERDAY_PEAK_ALERT_SCHEDULE_LABEL", "08:00")
    return (
        "Доступные команды:\n\n"
        "/today — сводка по портфелю на сегодня\n"
        "/today_widget — показать обновляемый виджет «Сегодня»\n"
        "/week — сводка по текущей неделе\n"
        "/month — отчёт по текущему месяцу\n"
        "/monthpdf — PDF-отчёт по текущему месяцу\n"
        "/year [YYYY] — отчёт за год (без аргумента: текущий год YTD)\n"
        "/dataset — архив json+csv+md для AI-анализа\n"
        "/structure — текущая структура портфеля по позициям\n"
        "/history — график стоимости портфеля и суммы пополнений\n"
        "/twr — TWR, XIRR и run-rate на конец года + график по дням\n"
        "/calendar — ожидаемые купоны и дивиденды на следующие 90 дней\n"
        "/targets — показать текущие таргеты аллокации\n"
        "/targets set stocks=50 bonds=30 cash=20 — задать таргеты по классам\n"
        "/rebalance — показать отклонения и buy/sell для возврата к таргетам\n"
        "/invest <sum> — подсказать, как распределить новое пополнение\n"
        "/help — эта подсказка\n\n"
        "Автоматически:\n"
        f"• каждый день в {peak_schedule_label} — проверка максимума по итогам вчерашнего дня\n"
        f"• каждый день в {schedule_label} — проверка годового плана\n"
        "• каждый понедельник в 10:00 МСК — выплаты, ожидаемые на этой неделе\n"
        f"• по пятницам в {schedule_label} — недельный отчёт\n"
        f"• в последний день месяца в {schedule_label} — дополнительный отчёт за месяц\n"
        "• каждое новое пополнение счёта — подсказка, как распределить пополнение по таргетам."
    )


def compute_positions_diff_lines(start_positions, end_positions) -> list[str]:
    def _qty(value) -> float:
        if value is None:
            return 0.0
        return float(value)

    def _ticker(pos: dict) -> str:
        return (pos.get("ticker") or pos.get("figi") or "UNKNOWN").strip()

    start_map = {
        str(pos.get("figi")): pos
        for pos in start_positions
        if pos.get("figi") is not None
    }
    end_map = {
        str(pos.get("figi")): pos
        for pos in end_positions
        if pos.get("figi") is not None
    }

    new_items: list[tuple[str, str]] = []
    closed_items: list[tuple[str, str]] = []
    up_items: list[tuple[str, str]] = []
    down_items: list[tuple[str, str]] = []

    all_figis = sorted(set(start_map.keys()) | set(end_map.keys()))
    for figi in all_figis:
        start_pos = start_map.get(figi)
        end_pos = end_map.get(figi)

        if start_pos is None and end_pos is not None:
            end_qty = _qty(end_pos.get("quantity"))
            ticker = _ticker(end_pos)
            new_items.append((ticker, f"+ {ticker} — {end_qty:.0f} шт (новая)"))
            continue

        if start_pos is not None and end_pos is None:
            start_qty = _qty(start_pos.get("quantity"))
            ticker = _ticker(start_pos)
            closed_items.append((ticker, f"- {ticker} — {start_qty:.0f} шт (закрыта)"))
            continue

        start_qty = _qty(start_pos.get("quantity"))
        end_qty = _qty(end_pos.get("quantity"))
        qty_diff = end_qty - start_qty
        if qty_diff > 0:
            ticker = _ticker(end_pos)
            up_items.append(
                (ticker, f"↑ {ticker} — +{qty_diff:.0f} шт ({start_qty:.0f} → {end_qty:.0f})")
            )
        elif qty_diff < 0:
            ticker = _ticker(end_pos)
            down_items.append(
                (ticker, f"↓ {ticker} — -{abs(qty_diff):.0f} шт ({start_qty:.0f} → {end_qty:.0f})")
            )

    new_lines = [line for _, line in sorted(new_items, key=lambda item: item[0])]
    closed_lines = [line for _, line in sorted(closed_items, key=lambda item: item[0])]
    up_lines = [line for _, line in sorted(up_items, key=lambda item: item[0])]
    down_lines = [line for _, line in sorted(down_items, key=lambda item: item[0])]

    return new_lines + closed_lines + up_lines + down_lines


def compute_positions_diff_grouped(
    session,
    account_id: str,
    from_dt: datetime,
    to_dt: datetime,
) -> tuple[list[str], str | None]:
    def _qty(value) -> float:
        if value is None:
            return 0.0
        return float(value)

    def _fmt_qty(value: float) -> str:
        if value.is_integer():
            return f"{int(value)}"
        return f"{value:.6f}".rstrip("0").rstrip(".")

    def _asset_key(pos: dict) -> str:
        ticker = (pos.get("instrument_ticker") or pos.get("position_ticker") or "").strip()
        name = (pos.get("instrument_name") or pos.get("position_name") or "").strip()
        figi = (pos.get("figi") or "UNKNOWN").strip()
        if ticker:
            return ticker
        if name:
            return f"NAME:{name}"
        return f"FIGI:{figi}"

    def _display_name(pos: dict) -> str:
        ticker = (pos.get("instrument_ticker") or pos.get("position_ticker") or "").strip()
        name = (pos.get("instrument_name") or pos.get("position_name") or "").strip()
        figi = (pos.get("figi") or "UNKNOWN").strip()
        if name and ticker:
            return f"{name} ({ticker})"
        if name:
            return name
        if ticker:
            return ticker
        return figi

    snapshot_bounds = get_positions_diff_snapshot_bounds(
        session,
        account_id,
        from_dt,
        to_dt,
    )

    if len(snapshot_bounds) < 2:
        return [], "За выбранный период недостаточно снапшотов для сравнения позиций."

    start_snapshot = snapshot_bounds[0]
    end_snapshot = snapshot_bounds[-1]
    start_snapshot_id = start_snapshot["id"]
    end_snapshot_id = end_snapshot["id"]
    show_new_block = start_snapshot["snapshot_date"] == date(as_utc(from_dt).astimezone(TZ).year, 1, 1)

    rows = get_positions_diff_rows(
        session,
        start_snapshot_id=start_snapshot_id,
        end_snapshot_id=end_snapshot_id,
    )

    start_qty_by_key: dict[str, float] = {}
    end_qty_by_key: dict[str, float] = {}
    start_figis_by_key: dict[str, set[str]] = {}
    end_figis_by_key: dict[str, set[str]] = {}
    display_by_key: dict[str, str] = {}

    for row in rows:
        figi = str(row.get("figi") or "").strip()
        if not figi:
            continue

        instrument_type = (row.get("instrument_type") or row.get("position_instrument_type") or "")
        if figi == "RUB000UTSTOM" or str(instrument_type).lower() == "currency":
            continue

        key = _asset_key(row)
        display_by_key.setdefault(key, _display_name(row))
        qty = _qty(row.get("quantity"))

        if row["snapshot_id"] == start_snapshot_id:
            start_qty_by_key[key] = start_qty_by_key.get(key, 0.0) + qty
            start_figis_by_key.setdefault(key, set()).add(figi)
        elif row["snapshot_id"] == end_snapshot_id:
            end_qty_by_key[key] = end_qty_by_key.get(key, 0.0) + qty
            end_figis_by_key.setdefault(key, set()).add(figi)

    grouped: list[tuple[str, str, str]] = []
    all_keys = sorted(set(start_qty_by_key.keys()) | set(end_qty_by_key.keys()))
    for key in all_keys:
        qty0 = start_qty_by_key.get(key, 0.0)
        qty1 = end_qty_by_key.get(key, 0.0)
        name = display_by_key.get(key, key)

        if qty0 == 0 and qty1 > 0:
            grouped.append(("🆕 Новые", name, f"+ {name}: {_fmt_qty(0.0)} → {_fmt_qty(qty1)} шт"))
        elif qty0 > 0 and qty1 == 0:
            grouped.append(("✅ Закрыли", name, f"- {name}: {_fmt_qty(qty0)} → {_fmt_qty(0.0)} шт"))
        elif qty1 > qty0:
            grouped.append(("📈 Докупили", name, f"↑ {name}: {_fmt_qty(qty0)} → {_fmt_qty(qty1)} шт"))
        elif qty1 < qty0 and qty1 > 0:
            grouped.append(("📉 Продали часть", name, f"↓ {name}: {_fmt_qty(qty0)} → {_fmt_qty(qty1)} шт"))

    categories = ["📈 Докупили", "📉 Продали часть", "✅ Закрыли"]
    if show_new_block:
        categories = ["🆕 Новые", *categories]
    grouped_lines: list[str] = []
    for category in categories:
        category_items = sorted([item for item in grouped if item[0] == category], key=lambda item: item[1])
        if not category_items:
            continue
        if grouped_lines:
            grouped_lines.append("")
        grouped_lines.append(category)
        grouped_lines.extend(line for _, _, line in category_items)

    return grouped_lines, None


def build_today_summary() -> str:
    return build_today_report()


class SummaryUnavailable(str):
    """Show a diagnostic on demand, while allowing scheduled runs to retry."""


def build_week_summary() -> str:
    now_local = datetime.now(TZ)
    week_start_date = now_local.date() - timedelta(days=now_local.weekday())
    week_end_date = week_start_date + timedelta(days=4)
    week_start, week_end_exclusive = local_reporting_bounds_utc(
        week_start_date,
        week_end_date + timedelta(days=1),
    )
    week_end = week_end_exclusive - timedelta(microseconds=1)

    with db_session() as session:
        account_id = resolve_reporting_account_id(session)
        if account_id is None:
            return SummaryUnavailable(REPORTING_ACCOUNT_UNAVAILABLE_TEXT)

        latest_snap = get_latest_snapshot_with_id(session, account_id)
        if not latest_snap or latest_snap["total_value"] is None:
            return SummaryUnavailable("Пока нет оценки портфеля.")
        if latest_snap.get("currency") != "RUB":
            return SummaryUnavailable("Нет рублёвой оценки портфеля.")

        if week_start_date.month == week_end_date.month:
            month_name = MONTHS_RU.get(week_end_date.month, str(week_end_date.month))
            week_label = f"{week_start_date.day}–{week_end_date.day} {month_name} {week_end_date.year}"
        else:
            start_month_name = MONTHS_RU.get(week_start_date.month, str(week_start_date.month))
            end_month_name = MONTHS_RU.get(week_end_date.month, str(week_end_date.month))
            week_label = (
                f"{week_start_date.day} {start_month_name}–"
                f"{week_end_date.day} {end_month_name} {week_end_date.year}"
            )

        current_value = float(latest_snap["total_value"]) if latest_snap["total_value"] is not None else None
        start_row = get_last_snapshot_before_date(session, account_id, week_start_date)
        week_delta_abs = week_delta_pct = None
        if start_row and start_row.get("currency") == "RUB" and start_row.get("total_value") is not None:
            net_external_flow_week = get_net_external_flow_for_period(
                session, account_id,
                *valuation_bounds(start_row["snapshot_at"], latest_snap["snapshot_at"]), currency="RUB",
            )
            week_delta_abs, week_delta_pct = compute_period_delta_excluding_external_flow(
                float(start_row["total_value"]), current_value, net_external_flow_week,
            )

        dep_week = get_deposits_for_period(session, account_id, week_start, week_end_exclusive, currency="RUB")
        coupons, dividends = get_income_for_period(session, account_id, week_start, week_end, currency="RUB")
        iis_tax_deductions = get_iis_tax_deductions_for_period(
            session, account_id, week_start, week_end_exclusive, currency="RUB"
        )
        commissions = get_commissions_for_period(session, account_id, week_start, week_end, currency="RUB")
        taxes = get_taxes_for_period(session, account_id, week_start, week_end, currency="RUB")
        tax_refunds = get_tax_refunds_for_period(session, account_id, week_start, week_end, currency="RUB")
        income_by_currency = get_income_currency_breakdown_for_period(
            session, account_id, week_start, week_end
        )

        year_start, _ = local_reporting_bounds_utc(
            date(week_end_date.year, 1, 1),
            date(week_end_date.year + 1, 1, 1),
        )
        dep_year = get_deposits_for_period(session, account_id, year_start, week_end_exclusive, currency="RUB")

        plan = PLAN_ANNUAL_CONTRIB_RUB
        plan_pct = (dep_year / plan * 100.0) if plan > 0 else 0.0

    ctx = WeekContext(
        week_label=week_label,
        current_value=fmt_rub(current_value),
        week_delta_abs=fmt_rub(week_delta_abs) if week_delta_abs is not None else "—",
        week_delta_pct=fmt_pct(week_delta_pct) if week_delta_pct is not None else "—",
        dep_week=fmt_rub(dep_week),
        plan_progress_pct=f"{plan_pct:.1f} %",
        coupons=fmt_decimal_rub(coupons),
        dividends=fmt_decimal_rub(dividends),
        iis_tax_deductions=fmt_decimal_rub(iis_tax_deductions),
        commissions=fmt_decimal_rub(commissions),
        taxes=fmt_decimal_rub(taxes),
    )

    summary = append_income_currency_breakdown(
        append_tax_refund_line(render_week_text(ctx), tax_refunds),
        income_by_currency,
    )
    if week_delta_abs is None:
        summary += "\n⚠️ Для расчёта изменения не хватает оценки портфеля."
    return summary


def build_month_summary() -> str:
    now_local = datetime.now(TZ)
    today = now_local.date()
    year = today.year
    month = today.month

    month_start = date(year, month, 1)
    if month == 12:
        next_month_start = date(year + 1, 1, 1)
    else:
        next_month_start = date(year, month + 1, 1)

    month_start_dt, month_end_exclusive = local_reporting_bounds_utc(
        month_start,
        next_month_start,
    )
    month_end_dt = month_end_exclusive - timedelta(microseconds=1)

    year_start = date(year, 1, 1)
    next_year_start = date(year + 1, 1, 1)

    with db_session() as session:
        account_id = resolve_reporting_account_id(session)
        if account_id is None:
            return SummaryUnavailable(REPORTING_ACCOUNT_UNAVAILABLE_TEXT)

        dep_month = get_deposits_for_period(
            session,
            account_id=account_id,
            start_dt=month_start_dt,
            end_dt=month_end_exclusive, currency="RUB",
        )
        net_external_flow_month = get_net_external_flow_for_period(
            session,
            account_id=account_id,
            start_dt=month_start_dt,
            end_dt=month_end_exclusive, currency="RUB",
        )
        coupons, dividends = get_income_for_period(session, account_id, month_start_dt, month_end_dt, currency="RUB")
        iis_tax_deductions = get_iis_tax_deductions_for_period(
            session, account_id, month_start_dt, month_end_exclusive, currency="RUB"
        )
        commissions = get_commissions_for_period(session, account_id, month_start_dt, month_end_dt, currency="RUB")
        taxes = get_taxes_for_period(session, account_id, month_start_dt, month_end_dt, currency="RUB")
        tax_refunds = get_tax_refunds_for_period(session, account_id, month_start_dt, month_end_dt, currency="RUB")
        income_by_currency = get_income_currency_breakdown_for_period(
            session, account_id, month_start_dt, month_end_dt
        )
        dep_year = get_deposits_for_period(
            session,
            account_id=account_id,
            start_dt=local_reporting_bounds_utc(year_start, next_year_start)[0],
            end_dt=month_end_exclusive, currency="RUB",
        )
        start_snap, end_snap = get_month_snapshots(session, account_id, year, month)
        delta_abs = delta_pct = current_value = None
        valuation_at = (end_snap or {}).get("snapshot_at")
        start_at = (start_snap or {}).get("snapshot_at")
        if end_snap and end_snap.get("total_value") is not None and end_snap.get("currency") == "RUB":
            current_value = float(end_snap["total_value"])
        if (
            current_value is not None and start_at and valuation_at
            and start_snap.get("currency") == "RUB" and start_snap.get("total_value") is not None
            and as_utc(start_at) < as_utc(valuation_at)
        ):
            # SQL reads [start, end), but a valuation includes operations at its exact instant.
            valuation_flow = get_net_external_flow_for_period(
                session, account_id, *valuation_bounds(start_at, valuation_at), currency="RUB",
            )
            delta_abs, delta_pct = compute_period_delta_excluding_external_flow(
                float(start_snap["total_value"]), current_value, valuation_flow,
            )

        start_positions = []
        end_positions = []
        if start_snap:
            start_positions = get_positions_for_snapshot(session, start_snap["id"])
        if end_snap:
            end_positions = get_positions_for_snapshot(session, end_snap["id"])

    plan = PLAN_ANNUAL_CONTRIB_RUB
    year_pct = dep_year / plan * 100.0 if plan > 0 else 0.0

    days_in_year = (next_year_start - year_start).days
    days_passed = (today - year_start).days + 1
    target_to_date = plan * days_passed / days_in_year if days_in_year > 0 else None

    status_phrase = ""
    if target_to_date is not None and plan > 0:
        if dep_year >= target_to_date * 1.05:
            status_phrase = random.choice(PHRASES_AHEAD)
        elif dep_year >= target_to_date * 0.95:
            status_phrase = random.choice(PHRASES_ON_TRACK)
        else:
            status_phrase = random.choice(PHRASES_BEHIND)

    month_name = MONTHS_RU.get(month, str(month))
    month_year_label = f"{month_name} {year}"

    ctx = MonthContext(
        month_year_label=month_year_label,
        current_value=fmt_rub(current_value),
        dep_month=fmt_rub(dep_month),
        dep_year=fmt_rub(dep_year),
        year_plan=fmt_rub(plan),
        year_progress_pct=f"{year_pct:.1f} %",
        delta_month_abs=fmt_rub(delta_abs) if delta_abs is not None else "—",
        delta_month_pct=fmt_pct(delta_pct, precision=2) if delta_pct is not None else "—",
        plan_status_phrase=status_phrase,
        coupons=fmt_decimal_rub(coupons),
        dividends=fmt_decimal_rub(dividends),
        iis_tax_deductions=fmt_decimal_rub(iis_tax_deductions),
        commissions=fmt_decimal_rub(commissions),
        taxes=fmt_decimal_rub(taxes),
    )

    month_text = append_income_currency_breakdown(
        append_tax_refund_line(render_month_text(ctx), tax_refunds),
        income_by_currency,
    )
    month_text += (
        f"\nЧистый поток за календарный месяц {fmt_rub(net_external_flow_month)}"
        f" (выводы {fmt_rub(dep_month - net_external_flow_month)})."
    )
    if current_value is not None and valuation_at:
        month_text += f"\nОценка и результат на {as_utc(valuation_at).astimezone(TZ):%d.%m.%Y %H:%M:%S %Z}."
    if delta_abs is None:
        month_text += "\n⚠️ Недостаточно сопоставимых оценок для расчёта изменения."
    if end_snap and current_value is not None:
        diff_lines = compute_positions_diff_lines(start_positions, end_positions)
        if diff_lines:
            month_text += "\n\n📦 Изменения позиций за месяц\n" + "\n".join(diff_lines)

    return month_text if current_value is not None else SummaryUnavailable(month_text)


def build_structure_text() -> str:
    with db_session() as session:
        account_id = resolve_reporting_account_id(session)
        if account_id is None:
            return REPORTING_ACCOUNT_UNAVAILABLE_TEXT

        snap = get_latest_snapshot_with_id(session, account_id)
        if not snap:
            return "Нет ни одного снапшота портфеля."

        positions = get_positions_for_snapshot(session, snap["id"])

    if not positions:
        return "В последнем снапшоте нет позиций."

    if snap.get("total_value") is None or snap.get("currency", "RUB") != "RUB":
        return "Не хватает рублёвой оценки портфеля."
    snap_date: date = snap["snapshot_date"]
    total_value = float(snap["total_value"])
    excluded = {str(row.get("currency", "RUB") or "UNKNOWN").strip().upper() for row in positions} - {"RUB"}
    if excluded:
        positions = [row for row in positions if str(row.get("currency") or "").strip().upper() == "RUB"]
    groups: dict[str, dict] = {}
    for pos in positions:
        instr_type = pos.get("instrument_type")
        group_name = instrument_type_to_group(instr_type)

        qty = float(pos["quantity"]) if pos["quantity"] is not None else 0.0
        price = float(pos["current_price"]) if pos["current_price"] is not None else 0.0
        value = float(pos["position_value"]) if pos["position_value"] is not None else 0.0
        pl = float(pos["expected_yield"]) if pos["expected_yield"] is not None else 0.0
        pl_pct = compute_cost_basis_pnl_pct(value, pl)
        weight = float(pos["weight_pct"]) if pos["weight_pct"] is not None else None

        ticker = pos["ticker"] or pos["figi"]
        name = pos["name"] or ticker

        if group_name not in groups:
            groups[group_name] = {
                "total_value": 0.0,
                "total_pl": 0.0,
                "positions": [],
            }

        groups[group_name]["total_value"] += value
        groups[group_name]["total_pl"] += pl
        groups[group_name]["positions"].append(
            {
                "ticker": ticker,
                "name": name,
                "qty": qty,
                "price": price,
                "value": value,
                "pl": pl,
                "pl_pct": pl_pct,
                "weight": weight,
            }
        )

    group_list = []
    for group_name, group in groups.items():
        group_value = group["total_value"]
        group_pl = group["total_pl"]
        share_pct = group_value / total_value * 100.0 if total_value > 0 else 0.0
        pl_pct = compute_cost_basis_pnl_pct(group_value, group_pl)
        group_list.append(
            {
                "name": group_name,
                "value": group_value,
                "pl": group_pl,
                "share_pct": share_pct,
                "pl_pct": pl_pct,
                "positions": group["positions"],
            }
        )

    group_list.sort(key=lambda item: item["value"], reverse=True)
    for group in group_list:
        group["positions"].sort(key=lambda position: position["value"], reverse=True)

    lines: list[str] = []
    lines.append(
        f"📂 Структура портфеля *{ACCOUNT_FRIENDLY_NAME}* "
        f"(на {snap_date.isoformat()})"
    )
    lines.append("")
    if excluded:
        lines.append("⚠️ Из рублёвых итогов по бумагам исключены позиции без курса: " + ", ".join(sorted(excluded)))
    lines.append("Сводка по типам:")

    for group in group_list:
        group_pl_pct = (
            f"{group['pl_pct']:+.1f} %"
            if group["pl_pct"] is not None
            else "—"
        )
        lines.append(
            f"- {group['name']} — {fmt_rub(group['value'])} "
            f"({group['share_pct']:.1f} % портфеля), "
            f"P&L: {fmt_rub(group['pl'])} ({group_pl_pct})"
        )

    lines.append("")
    lines.append("По сути сейчас структура выглядит так:")

    for group in group_list:
        lines.append("")
        lines.append(f"{group['name']}:")
        for position in group["positions"]:
            name = position["name"]
            ticker = position["ticker"]
            qty = position["qty"]
            price = position["price"]
            value = position["value"]
            pl = position["pl"]
            pl_pct = position["pl_pct"]

            qty_str = f"{qty:,.0f}".replace(",", " ")
            price_str = fmt_rub(price, precision=2)
            value_str = fmt_rub(value, precision=0)
            pl_str = fmt_rub(pl, precision=0)
            pl_pct_str = f"{pl_pct:+.1f} %" if pl_pct is not None else "—"

            lines.append(f"- {name} [{ticker}]")
            lines.append(
                f"  {price_str} × {qty_str} шт = {value_str} / доход: {pl_str} ({pl_pct_str})"
            )

    total_pl = sum(group["pl"] for group in group_list)
    positions_total_value = sum(group["value"] for group in group_list)
    total_pl_pct = compute_cost_basis_pnl_pct(positions_total_value, total_pl)

    lines.append("")
    lines.append("Итог:")
    lines.append(f"- Общая стоимость портфеля: *{fmt_rub(total_value)}*")
    lines.append(
        f"- Совокупный результат по всем бумагам: "
        f"{fmt_rub(total_pl)} "
        f"({f'{total_pl_pct:+.1f} %' if total_pl_pct is not None else '—'})"
    )

    return "\n".join(lines)
