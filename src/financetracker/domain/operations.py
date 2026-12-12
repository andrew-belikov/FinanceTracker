"""Domain classification of broker operation types."""


DEPOSIT_TYPES = frozenset({"OPERATION_TYPE_INPUT"})
WITHDRAWAL_TYPES = frozenset({"OPERATION_TYPE_OUTPUT"})
BUY_TYPES = frozenset({"OPERATION_TYPE_BUY", "OPERATION_TYPE_BUY_CARD"})
SELL_TYPES = frozenset({"OPERATION_TYPE_SELL"})
COMMISSION_TYPES = frozenset({"OPERATION_TYPE_BROKER_FEE", "OPERATION_TYPE_MARGIN_FEE", "OPERATION_TYPE_SUCCESS_FEE", "OPERATION_TYPE_WITHDRAW_COMMISSION", "OPERATION_TYPE_OTHER_FEE"})
INCOME_OPERATION_TYPE_MAP = {
    "OPERATION_TYPE_COUPON": ("coupon", "gross"),
    # COUPON_TAX сохраняется для совместимости с уже загруженными данными.
    "OPERATION_TYPE_COUPON_TAX": ("coupon", "tax"),
    "OPERATION_TYPE_BOND_TAX": ("coupon", "tax"),
    "OPERATION_TYPE_BOND_TAX_PROGRESSIVE": ("coupon", "tax"),
    "OPERATION_TYPE_DIVIDEND": ("dividend", "gross"),
    "OPERATION_TYPE_DIVIDEND_TAX": ("dividend", "tax"),
    "OPERATION_TYPE_DIVIDEND_TAX_PROGRESSIVE": ("dividend", "tax"),
}
EXECUTED_OPERATION_STATE = "OPERATION_STATE_EXECUTED"
IIS_TAX_DEDUCTION_CATEGORY = "iis_tax_deduction"
INCOME_EVENT_TAX_TYPES = frozenset(
    kind for kind, (_, field) in INCOME_OPERATION_TYPE_MAP.items() if field == "tax"
)
OTHER_TAX_TYPES = frozenset({
    "OPERATION_TYPE_TAX", "OPERATION_TYPE_TAX_PROGRESSIVE",
    "OPERATION_TYPE_TAX_COUPON", "OPERATION_TYPE_TAX_DIVIDEND",
})
INCOME_TAX_TYPES = OTHER_TAX_TYPES | INCOME_EVENT_TAX_TYPES
COUPON_TYPES = tuple(kind for kind, (event, _) in INCOME_OPERATION_TYPE_MAP.items() if event == "coupon")
DIVIDEND_TYPES = tuple(kind for kind, (event, _) in INCOME_OPERATION_TYPE_MAP.items() if event == "dividend")
INCOME_OPERATION_TYPES = tuple(kind for kind, (_, field) in INCOME_OPERATION_TYPE_MAP.items() if field == "gross")
BUY_OPERATION_TYPES = tuple(sorted(BUY_TYPES))
SELL_OPERATION_TYPES = tuple(sorted(SELL_TYPES))
DEPOSIT_OPERATION_TYPES = tuple(sorted(DEPOSIT_TYPES))
WITHDRAWAL_OPERATION_TYPES = tuple(sorted(WITHDRAWAL_TYPES))
COMMISSION_OPERATION_TYPES = tuple(sorted(COMMISSION_TYPES))
TAX_OPERATION_TYPES = tuple(sorted(OTHER_TAX_TYPES))
INCOME_EVENT_TAX_OPERATION_TYPES = tuple(sorted(INCOME_EVENT_TAX_TYPES))
INCOME_TAX_OPERATION_TYPES = tuple(sorted(INCOME_TAX_TYPES))


def classify_operation_group(operation_type: str | None) -> str:
    operation_type = (operation_type or "").strip()
    if operation_type in DEPOSIT_TYPES: return "deposit"
    if operation_type in WITHDRAWAL_TYPES: return "withdrawal"
    if operation_type in BUY_TYPES: return "buy"
    if operation_type in SELL_TYPES: return "sell"
    if operation_type in COMMISSION_TYPES: return "commission"
    if operation_type in INCOME_TAX_TYPES: return "income_tax"
    if operation_type == "OPERATION_TYPE_DIVIDEND": return "dividend"
    if operation_type == "OPERATION_TYPE_COUPON": return "coupon"
    return "other"


def is_income_event_backed_tax_operation(operation_type: str | None) -> bool:
    return (operation_type or "").strip() in INCOME_EVENT_TAX_TYPES
