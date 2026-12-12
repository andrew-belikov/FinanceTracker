import unittest
from pathlib import Path

from financetracker.domain.assets import build_logical_asset_id
from financetracker.domain.operations import (
    classify_operation_group,
    is_income_event_backed_tax_operation,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SERVICES_FILE = PROJECT_ROOT / "src" / "financetracker" / "bot" / "services.py"
from financetracker.bot.runtime import decimal_to_str


class DatasetHelpersTests(unittest.TestCase):
    def test_classify_operation_group_maps_core_types(self):
        self.assertEqual(classify_operation_group("OPERATION_TYPE_INPUT"), "deposit")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_OUTPUT"), "withdrawal")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_BUY"), "buy")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_SELL"), "sell")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_BROKER_FEE"), "commission")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_TAX"), "income_tax")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_DIVIDEND_TAX"), "income_tax")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_COUPON_TAX"), "income_tax")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_BOND_TAX"), "income_tax")
        self.assertEqual(
            classify_operation_group("OPERATION_TYPE_BOND_TAX_PROGRESSIVE"),
            "income_tax",
        )
        self.assertEqual(
            classify_operation_group("OPERATION_TYPE_DIVIDEND_TAX_PROGRESSIVE"),
            "income_tax",
        )
        self.assertEqual(classify_operation_group("OPERATION_TYPE_DIVIDEND"), "dividend")
        self.assertEqual(classify_operation_group("OPERATION_TYPE_COUPON"), "coupon")

    def test_classify_operation_group_falls_back_to_other(self):
        self.assertEqual(classify_operation_group("OPERATION_TYPE_UNKNOWN"), "other")
        self.assertEqual(classify_operation_group(None), "other")

    def test_decimal_to_str_keeps_plain_numeric_format(self):
        self.assertEqual(decimal_to_str(12), "12")
        self.assertEqual(decimal_to_str(12.5), "12.5")

    def test_build_logical_asset_id_prefers_asset_uid(self):
        self.assertEqual(
            build_logical_asset_id(asset_uid="asset-1", instrument_uid="inst-1", figi="figi-1"),
            "asset-1",
        )
        self.assertEqual(
            build_logical_asset_id(asset_uid=None, instrument_uid="inst-1", figi="figi-1"),
            "inst-1",
        )
        self.assertEqual(
            build_logical_asset_id(asset_uid=None, instrument_uid=None, figi="figi-1"),
            "figi-1",
        )

    def test_bot_services_reuses_canonical_logical_asset_identifier(self):
        services_source = SERVICES_FILE.read_text(encoding="utf-8")
        self.assertNotIn("def build_logical_asset_id(", services_source)
        self.assertIn("from financetracker.domain.assets import build_logical_asset_id", services_source)

    def test_income_event_backed_tax_operation_detects_dividend_and_coupon_tax(self):
        self.assertTrue(is_income_event_backed_tax_operation("OPERATION_TYPE_DIVIDEND_TAX"))
        self.assertTrue(is_income_event_backed_tax_operation("OPERATION_TYPE_COUPON_TAX"))
        self.assertTrue(is_income_event_backed_tax_operation("OPERATION_TYPE_BOND_TAX"))
        self.assertTrue(
            is_income_event_backed_tax_operation("OPERATION_TYPE_BOND_TAX_PROGRESSIVE")
        )
        self.assertTrue(
            is_income_event_backed_tax_operation("OPERATION_TYPE_DIVIDEND_TAX_PROGRESSIVE")
        )
        self.assertFalse(is_income_event_backed_tax_operation("OPERATION_TYPE_TAX"))


if __name__ == "__main__":
    unittest.main()
