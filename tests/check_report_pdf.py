"""Offline smoke test for the reporter image. Run with python - < tests/check_report_pdf.py."""

from base64 import b64decode
from html import unescape
import re
import zlib

from financetracker.reporting.payload_activity import build_income_by_asset_rows
from financetracker.reporting.payload_timeseries import find_best_and_worst_day
from financetracker.reporting.report_render import build_monthly_report_artifact


def sample_payload():
    daily = [
        {"date": f"2026-04-0{day}", "portfolio_value": str(value), "day_pnl": str(delta)}
        for day, (value, delta) in enumerate(((100, 0), (98, -2), (93, -5)), 1)
    ]
    best, worst = find_best_and_worst_day(daily)
    income = [
        {"event_date": "2026-04-02", "event_type": "coupon", "logical_asset_id": "bond",
         "ticker": "BOND", "currency": currency, "net_amount": amount}
        for currency, amount in (("RUB", "10"), ("USD", "9"))
    ]
    return {
        "meta": {
            "period_year": 2026, "period_month": 4, "period_label_ru": "апрель 2026",
            "period_start": "2026-04-01", "period_end": "2026-04-30",
            "generated_at_utc": "2026-04-03T19:00:00+00:00", "timezone": "Europe/Moscow",
            "account_friendly_name": "Проверка", "currency": "RUB", "source_snapshot_count": 3,
        },
        "summary_metrics": {
            "current_value": "93", "valuation_at": "2026-04-03T18:00:00+00:00",
            "valuation_pnl_abs": "-7", "period_twr_pct": "-7",
            "net_external_flow": "0", "deposits": "0", "withdrawals": "0",
            "income_net": "10", "total_income_net": "10", "iis_tax_deduction_income": "0",
            "best_day_date": best["date"], "best_day_pnl": best["day_pnl"],
            "worst_day_date": worst["date"], "worst_day_pnl": worst["day_pnl"],
        },
        "timeseries_daily": daily, "income_events": income,
        "income_by_asset": build_income_by_asset_rows(income),
        "positions_current": [], "position_flow_groups": {}, "instrument_movers": {},
        "operations_top": [], "realized_by_asset": [], "rebalance_snapshot": {}, "data_quality": {},
    }


def check_html(html, chart):
    visible = " ".join(unescape(re.sub(r"<[^>]*>", " ", html)).split())
    expected = ("Результат -7 ₽", "Лучший день 02.04 -2 ₽", "Худший день 03.04 -5 ₽")
    if not all(item in visible for item in expected):
        raise RuntimeError("Неверный результат или экстремумы в HTML")
    if visible.count("9.00 USD") != 2 or "9.00 ₽" in visible or "10.00 ₽" not in visible:
        raise RuntimeError("Неверные единицы дохода в HTML")
    if not chart or chart not in html or not chart.startswith("data:image/png;base64,"):
        raise RuntimeError("В HTML отсутствует график доходности")
    png = b64decode(chart.split(",", 1)[1], validate=True)
    if not png.startswith(b"\x89PNG\r\n\x1a\n") or b"IEND" not in png[-12:]:
        raise RuntimeError("Повреждён PNG графика")


def check_pdf(pdf):
    if not pdf.startswith(b"%PDF-") or not pdf.rstrip().endswith(b"%%EOF"):
        raise RuntimeError("Неполный PDF")
    # The pinned WeasyPrint/pydyf renderer stores page dictionaries in Flate object streams.
    objects = re.findall(rb"/Type\s*/ObjStm[^>]*>>\s*stream\r?\n", pdf)
    page_data = pdf
    for header in objects:
        page_data += zlib.decompress(pdf.partition(header)[2])
    pages = len(re.findall(rb"/Type\s*/Page\b", page_data))
    if pages < 5 or not re.search(rb"/Subtype\s*/Image\b", pdf):
        raise RuntimeError("В PDF не хватает страниц или графика")
    return pages


def main():
    artifact = build_monthly_report_artifact(sample_payload())
    check_html(artifact["html"], artifact["charts"]["performance"])
    pages = check_pdf(artifact["pdf_bytes"])
    print(f"PDF reporter smoke OK, pages={pages}")


if __name__ == "__main__":
    main()
