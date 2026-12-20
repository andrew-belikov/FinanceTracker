"""Draft-07 definitions and input checks shared by discovery and execution."""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import re

from .common import Fault
from .readers import calendar, snapshot, history, operations
from .returns import performance


def obj(**fields):
    return dict(type="object", properties=fields, required=list(fields), additionalProperties=False)


def array(items):
    return dict(type="array", items=items)


def nullable(schema):
    return {"anyOf": [schema, {"type": "null"}]}


def string(description, **kwargs):
    return dict(type="string", description=description, **kwargs)


def choice(*values):
    return string("Допустимые значения", enum=list(values))


def number(label):
    return nullable(string(label, pattern=r"^-?[0-9]+(?:\.[0-9]+)?$"))


DAY = string("Локальная дата", format="date", pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
TIME = string(
    "Момент UTC",
    format="date-time",
    pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z$",
)
CODE = string("Точный код источника", pattern=r"^[a-zA-Z0-9_.-]{1,96}$")
DEC = string("Десятичная граница включительно", pattern=r"^-?[0-9]{1,24}(?:\.[0-9]{1,12})?$")
ABS_AMOUNT = dict(DEC, pattern=DEC["pattern"].replace("-?", ""))
PERIOD = {"from": DAY, "to": DAY}
PAGE = dict(
    limit=dict(type="integer", minimum=1, maximum=100, default=50),
    cursor=string("Продолжение той же выборки", pattern="^[0-9a-f]{104}$"),
)
ASSETS = dict(
    assets=dict(array(CODE), minItems=1, maxItems=100, uniqueItems=True, description="asset_ref или тикеры")
)
ORDER = choice("asc", "desc")
MONEY = number("Сумма в указанной валюте")
PCT = number("Процент, 5 означает 5%")
QTY = number("Количество единиц бумаги")
REF = string("Непрозрачная ссылка")
CUR = nullable(string("Код валюты или UNKNOWN"))
COUNT = dict(type="integer", minimum=0)
ASSET = dict(
    asset_ref=nullable(REF),
    name=nullable(string("Название выпуска")),
    ticker=nullable(string("Тикер")),
    asset_class=nullable(string("Класс инструмента")),
)
POSITION = dict(
    **ASSET, quantity=QTY, price=number("Цена единицы"), value=MONEY, weight_pct=PCT, currency=CUR
)
DELTA = dict(deposits=MONEY, withdrawals=MONEY, profit=number("Результат без внешних потоков"))
OBS = dict(at=TIME, date=DAY, gap_days=COUNT)
PARTS = {
    k: MONEY
    for k in "prices accrual coupon_reset coupon dividend deduction tax tax_refund commission".split()
}
SUMMARY = dict(
    **DELTA,
    start_at=nullable(TIME),
    end_at=nullable(TIME),
    opening=MONEY,
    opening_currency=CUR,
    closing=MONEY,
    currency=CUR,
    net_investment=MONEY,
    growth=MONEY,
    realized=MONEY,
    open_result=MONEY,
    components=nullable(obj(**PARTS, other=MONEY)),
    unallocated=MONEY,
    twr_pct=PCT,
    xirr_pct=PCT,
    drawdown_pct=PCT,
    flows=nullable(array(obj(at=TIME, amount=MONEY))),
)
PERIOD_INFO = " Даты from и to вместе, включительно, по умолчанию вся история. Пропуски не заполняются."
ASSET_INFO = " При ambiguous_asset повторите с asset_ref из candidates. Класс соответствует instrument_type."
PAGING = " Страница 50 строк по умолчанию. Повторите фильтры с cursor. Итоги по всей выборке."


def schema_document(root):
    """Share repeated field definitions inside this one Draft-07 document only."""
    fields = {
        "amount": MONEY,
        "currency": CUR,
        "percent": PCT,
        "code": CODE,
        "date": DAY,
        "instant": TIME,
        "boundary": DEC,
        "magnitude": ABS_AMOUNT,
        "components": SUMMARY["components"],
        "flows": SUMMARY["flows"],
    }
    definitions = {}

    def emit(node):
        if isinstance(node, list):
            return [emit(item) for item in node]
        if not isinstance(node, dict):
            return node
        for name, field in fields.items():
            if node is field:
                if name not in definitions:
                    definitions[name] = {k: emit(v) for k, v in node.items()}
                return {"$ref": "#/definitions/" + name}
        return {k: emit(v) for k, v in node.items()}

    return dict(emit(root), definitions=definitions)


@dataclass
class Method:
    summary: str
    context: str
    params: dict
    outputs: list
    example: dict
    reader: object

    def describe(self, name):
        schema = obj(**self.params)
        schema.pop("required")
        if "from" in self.params:
            schema["dependencies"] = {"from": ["to"], "to": ["from"]}
        if "after_at" in self.params:
            schema["dependencies"].update(after_at=["through_at"], through_at=["after_at"])
            schema["not"] = {"required": ["from", "after_at"]}
        if "view" in self.params:
            schema["if"] = {"anyOf": [{"required": [k]} for k in PAGE]}
            schema["then"] = {"required": ["view"], "properties": {"view": choice("by_month", "by_asset")}}
        common = dict(
            timezone=string("Часовой пояс IANA"),
            filters={
                "type": "object",
                "properties": {k: v for k, v in self.params.items() if k not in PAGE},
                "additionalProperties": False,
            },
            **{"from": nullable(DAY), "to": nullable(DAY)},
        )
        output = obj(**common, **self.outputs[0])
        if "view" in self.params:
            # Summary is common to all views. A page is either complete or absent.
            assets, months = self.outputs[1:]
            output["properties"].update(assets)
            output["properties"]["items"] = {"anyOf": [assets["items"], months["items"]]}
            output["dependencies"] = {k: [other for other in assets if other != k] for k in assets}
        return dict(
            name=name,
            method_version=1,
            summary=self.summary,
            context=self.context + PAGING,
            input_schema=schema_document(schema),
            output_schema=schema_document(output),
            example_params=self.example,
        )

    def validate(self, p):
        if not isinstance(p, dict) or p.keys() - self.params.keys():
            raise Fault()
        try:
            for key, value in p.items():
                validate(self.params[key], value)
                if (
                    key.startswith("min_")
                    and "max_" + key[4:] in p
                    and Decimal(value) > Decimal(str(p["max_" + key[4:]]))
                ):
                    raise Fault()
                if key.endswith("_amount") and Decimal(value) < 0:
                    raise Fault()
            for a, b in (("from", "to"), ("after_at", "through_at")):
                if (
                    (a in p) != (b in p)
                    or a in p
                    and (
                        p[a] > p[b]
                        if a == "from"
                        else datetime.fromisoformat(p[a]) >= datetime.fromisoformat(p[b])
                    )
                ):
                    raise Fault()
        except (ValueError, TypeError, ArithmeticError):
            raise Fault() from None
        if (
            "from" in p
            and "after_at" in p
            or "view" in self.params
            and p.get("view", "summary") == "summary"
            and PAGE.keys() & p.keys()
        ):
            raise Fault()


def validate(schema, v):
    if schema["type"] == "array":
        if not isinstance(v, list) or not schema["minItems"] <= len(v) <= schema["maxItems"]:
            raise Fault()
        for item in v:
            validate(schema["items"], item)
        if len(set(v)) != len(v):
            raise Fault()
    elif schema["type"] == "integer":
        if type(v) is not int or not schema["minimum"] <= v <= schema["maximum"]:
            raise Fault()
    elif (
        not isinstance(v, str)
        or "enum" in schema
        and v not in schema["enum"]
        or "pattern" in schema
        and not re.fullmatch(schema["pattern"], v)
    ):
        raise Fault()
    elif schema == DAY:
        date.fromisoformat(v)
    elif schema == TIME:
        datetime.fromisoformat(v)


def page(item, totals=None, **extra):
    return dict(
        items=array(item),
        total_count=COUNT,
        totals=array(totals) if totals else {"type": "null"},
        next_cursor=nullable(REF),
        **extra,
    )


METHODS = {
    "portfolio_snapshot": Method(
        "Состав и стоимость счёта",
        "Последняя оценка или точная дата. Только on_or_before разрешает предыдущую. При no_snapshot выберите before или after. По умолчанию value desc. value и result в валюте строки, weight_pct в процентах. classes, cash и gap (счёт минус позиции) до фильтра. НКД на единицу. Валюта счёта не задаёт валюту цены."
        + ASSET_INFO,
        dict(
            **PAGE,
            **ASSETS,
            date=DAY,
            match=choice("exact", "on_or_before"),
            asset_class=CODE,
            sort=choice("value", "weight", "result"),
            order=ORDER,
            **{bound + k: DEC for bound in ("min_", "max_") for k in ("value", "weight_pct", "result")},
        ),
        [
            page(
                obj(**POSITION, ref=REF, nkd=MONEY, result=MONEY, result_pct=PCT),
                obj(currency=CUR, value=MONEY),
                date=DAY,
                at=TIME,
                currency=CUR,
                value=MONEY,
                classes=obj(share=MONEY, bond=MONEY, etf=MONEY, currency=MONEY, futures=MONEY),
                cash=MONEY,
                gap=MONEY,
            )
        ],
        {},
        snapshot,
    ),
    "portfolio_history": Method(
        "История оценок и цен",
        "Последняя точка интервала, по умолчанию day. intraday до очистки. Без assets изменение между точками минус чистые взносы. С assets отдельные строки, held=false означает отсутствие позиции. gap_days между наблюдениями."
        + PERIOD_INFO
        + ASSET_INFO,
        dict(
            **PAGE, **PERIOD, **ASSETS, interval=choice("day", "intraday", "week", "month", "quarter", "year")
        ),
        [
            page(
                {
                    "oneOf": [
                        obj(**OBS, **DELTA, start_at=nullable(TIME), value=MONEY, currency=CUR),
                        obj(**OBS, **POSITION, held={"type": "boolean"}),
                    ]
                }
            )
        ],
        {"interval": "week"},
        history,
    ),
    "portfolio_operations": Method(
        "Операции, включая закрытые позиции и отмены",
        "Все типы и статусы, date asc. Вместо дат возможен UTC (after_at, through_at]. Фильтры type и status по полному коду, direction по знаку, границы по модулю суммы в валюте строки. Итоги только исполненных. Комиссия сделки справочная. net при связи по родителю или единственной выплате выпуска, вида, дня и валюты. Детали по ref, отдельные исполнения могут отсутствовать."
        + PERIOD_INFO
        + ASSET_INFO,
        dict(
            **PAGE,
            **PERIOD,
            **ASSETS,
            after_at=TIME,
            through_at=TIME,
            ref=string("Ссылка операции", pattern="^o_[0-9a-f]{32}$"),
            asset_class=CODE,
            type=CODE,
            status=CODE,
            currency=CODE,
            min_amount=ABS_AMOUNT,
            max_amount=ABS_AMOUNT,
            direction=choice("in", "out"),
            sort=choice("date", "amount"),
            order=ORDER,
        ),
        [
            page(
                obj(
                    **ASSET,
                    ref=REF,
                    type=CODE,
                    status=CODE,
                    currency=CUR,
                    at=TIME,
                    amount=MONEY,
                    group=CODE,
                    quantity=QTY,
                    price=MONEY,
                    commission=MONEY,
                    nkd=MONEY,
                    result=MONEY,
                    parent_ref=nullable(REF),
                    gross=MONEY,
                    net=MONEY,
                ),
                obj(type=CODE, currency=CUR, count=COUNT, amount=MONEY),
            )
        ],
        {"currency": "RUB"},
        operations,
    ),
    "portfolio_performance": Method(
        "Результат, TWR, XIRR и просадка",
        "summary без страниц. От последней оценки перед периодом (для всей истории от первой) до последней внутри. Потоки (start_at,end_at], взносы положительны. Накопленная дневная TWR, просадка по TWR, личная годовая XIRR за тот же интервал. profit = growth − net_investment. components включает вычет ИИС и остаток other. Отдельно справочные realized по продажам и open_result на конец. unallocated вне подтверждённых вкладов бумаг. by_month между фактическими оценками."
        + PERIOD_INFO,
        dict(**PAGE, **PERIOD, view=choice("summary", "by_asset", "by_month")),
        [
            SUMMARY,
            page(obj(**ASSET, currency=CUR, components=nullable(obj(**PARTS)), contribution=MONEY)),
            page(obj(month=string("Месяц YYYY-MM"), **SUMMARY)),
        ],
        {},
        performance,
    ),
    "portfolio_calendar": Method(
        "План купонов и дивидендов",
        "От сегодня до +89 дней включительно, по умолчанию всё окно. from и to вместе. published по расписанию, estimated по прошлому купону, unknown без суммы. net после расчётного налога tax_rate_pct. Итоги известных сумм по месяцам и валютам. Зачисление подтверждают только операции."
        + ASSET_INFO,
        dict(**PAGE, **PERIOD, **ASSETS, currency=CODE, type=choice("coupon", "dividend")),
        [
            page(
                obj(
                    **ASSET,
                    ref=REF,
                    date=DAY,
                    type=CODE,
                    status=CODE,
                    source=nullable(CODE),
                    currency=CUR,
                    quantity=QTY,
                    unit=MONEY,
                    gross=MONEY,
                    net=MONEY,
                    tax_rate_pct=PCT,
                    fetched_at=TIME,
                ),
                obj(
                    month=string("Месяц YYYY-MM"),
                    currency=CUR,
                    unknown_count=COUNT,
                    approximate={"type": "boolean"},
                    gross=MONEY,
                    net=MONEY,
                ),
            )
        ],
        {},
        calendar,
    ),
}
