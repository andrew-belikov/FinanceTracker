import unittest
from decimal import Decimal

from financetracker.reporting.narrative import build_deterministic_monthly_narrative
from financetracker.reporting.payload_ai_input import _build_overview_facts, _build_cashflow_facts


def build_payload():
    return {
        "meta": {"period_label_ru": "апрель 2026"},
        "summary_metrics": {
            "current_value": Decimal("100"),
            "period_pnl_abs": Decimal("0"),
            "period_pnl_pct": Decimal("0"),
            "period_twr_pct": Decimal("0"),
            "net_external_flow": Decimal("0"),
            "deposits": Decimal("0"),
            "withdrawals": Decimal("0"),
            "income_net": Decimal("0"),
            "iis_tax_deduction_income": Decimal("0"),
            "total_income_net": Decimal("0"),
            "commissions": Decimal("0"),
            "taxes": Decimal("12.10"),
            "tax_refunds": Decimal("18"),
            "top_holding_name": None,
            "best_day_date": None,
            "best_day_pnl": None,
            "worst_day_date": None,
            "worst_day_pnl": None,
            "reconciliation_gap_abs": Decimal("0"),
            "top_holding_weight_pct": Decimal("0"),
        },
        "position_flow_groups": {"new": [], "closed": []},
        "instrument_movers": {"top_growth": [], "top_drawdown": []},
        "data_quality": {
            "positions_missing_label_count": 0,
            "mojibake_detected_count": 0,
            "has_full_history_from_zero": True,
            "has_rebalance_targets": True,
        },
        "operations_top": [],
    }


class TaxRefundReportingTests(unittest.TestCase):
    def test_ai_facts_keep_refund_separate_from_tax_expense(self):
        overview = _build_overview_facts(build_payload())
        cashflow = _build_cashflow_facts(build_payload())
        self.assertEqual(overview["taxes"], "12.10 ₽")
        self.assertEqual(overview["tax_refunds"], "18.00 ₽")
        self.assertEqual(cashflow["taxes"], "12.10 ₽")
        self.assertEqual(cashflow["tax_refunds"], "18.00 ₽")
        self.assertTrue(any("Возврат налога" in item for item in overview["highlights"]))

    def test_deterministic_pdf_notes_keep_refund_separate_from_taxes(self):
        narrative = build_deterministic_monthly_narrative(build_payload())

        tax_note = next(item for item in narrative["cashflow_notes"] if "налоги:" in item)
        refund_note = next(item for item in narrative["cashflow_notes"] if "Возврат налога:" in item)
        self.assertIn("12.10 ₽", tax_note)
        self.assertNotIn("18.00 ₽", tax_note)
        self.assertIn("18.00 ₽", refund_note)


if __name__ == "__main__":
    unittest.main()
