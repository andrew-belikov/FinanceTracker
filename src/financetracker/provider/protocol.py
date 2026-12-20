"""Protocol v1. Signed cursors bind the full ordered projection and parameters."""

from datetime import datetime, UTC
import hashlib
import hmac
import json
import re
from uuid import uuid4

import psycopg2

from .catalog import METHODS
from .common import Fault, Query, encode

ROOT = "/internal/personal-gateway/v1/"
ERRORS = {
    "invalid_params": (400, "Проверьте параметры запроса."),
    "unknown_method": (404, "Обновите каталог методов."),
    "unauthorized": (401, "Требуется ключ поставщика."),
    "no_snapshot": (404, "Выберите доступную дату оценки."),
    "ambiguous_asset": (400, "Выберите выпуск по asset_ref."),
    "selection_changed": (409, "Повторите чтение с первой страницы."),
    "request_too_large": (413, "Уменьшите запрос."),
    "result_too_large": (413, "Уменьшите страницу или период."),
    "source_unavailable": (503, "Источник недоступен."),
    "internal_error": (500, "Ошибка чтения."),
}


def cursor_mac(key, account, name, p, content):
    signature = encode([1, account, name, {k: v for k, v in p.items() if k != "cursor"}])
    return hmac.digest(key, signature + content.encode(), "sha256").hex()


def paginate(q, name, data):
    if "items" not in data:
        return
    rows = data["items"]
    size = q.p.get("limit", 50)
    offset = 0
    if "cursor" in q.p or len(rows) > size:
        digest = hashlib.sha256(encode(data)).hexdigest()[:32]
        if "cursor" in q.p:
            token = q.p["cursor"]
            if token[8:40] != digest:
                raise Fault("selection_changed")
            offset = int(token[:8], 16)
    next_cursor = None
    if offset + size < len(rows):
        value = f"{offset + size:08x}" + digest
        next_cursor = value + cursor_mac(q.key, q.db.account, name, q.p, value)
    data.update(total_count=len(rows), items=rows[offset : offset + size], next_cursor=next_cursor)


def execute(name, p, db, key, now):
    token = p.get("cursor")
    if token and not hmac.compare_digest(token[40:], cursor_mac(key, db.account, name, p, token[:40])):
        raise Fault()
    try:
        q = Query(db, p, key, now)
        data = METHODS[name].reader(q)
    except Fault:
        if token:
            raise Fault("selection_changed") from None
        raise
    if q.as_of is None:
        q.warn("Время оценки или синхронизации неизвестно.")
    dates = [
        r["date"] if "date" in r else r["at"].astimezone(db.zone).date()
        for r in data.get("items", [])
        if "date" in r or "at" in r
    ]
    if name == "portfolio_snapshot":
        dates = [data["date"]]
    elif name == "portfolio_performance":
        dates = [data[k].astimezone(db.zone).date() for k in ("start_at", "end_at") if data[k]]
    data.update(
        timezone=str(db.zone),
        filters={k: v for k, v in p.items() if k not in ("cursor", "limit")},
        **{"from": min(dates, default=None), "to": max(dates, default=None)},
    )
    if name == "portfolio_calendar":
        data.update({"from": q.start, "to": q.end})
    paginate(q, name, data)
    return data, q.as_of, q.warnings


def unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise Fault()
    return result


def request(headers, path, verb, stream, bearer, key, load, now=None):
    now = now or datetime.now(UTC)
    rid = headers.get("X-Request-ID", "")
    valid = (
        bool(re.fullmatch(r"[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}", rid))
        and len(headers.get_all("X-Request-ID")) == 1
    )
    base = dict(request_id=rid if valid else str(uuid4()), source="financetracker", version="1")
    method = None

    def error(fault):
        status, message = ERRORS[fault.code]
        problem = dict(code=fault.code, message=message)
        if fault.details:
            problem["details"] = fault.details
        payload = encode(dict(**base, error=problem))
        if len(payload) > 262144:
            return error(Fault("result_too_large"))
        return status, payload, base["request_id"], method

    try:
        if len(headers.get_all("Authorization", [])) != 1 or not hmac.compare_digest(
            headers["Authorization"].encode(), b"Bearer " + bearer
        ):
            raise Fault("unauthorized")
        if not valid or verb != "POST" or path not in (ROOT + "capabilities", ROOT + "read_data"):
            raise Fault()
        if (
            len(headers.get_all("Content-Type", [])) != 1
            or headers.get_content_type() != "application/json"
            or headers.get_content_charset("utf-8") != "utf-8"
        ):
            raise Fault()
        length = headers.get("Content-Length", "")
        if (
            "Transfer-Encoding" in headers
            or len(headers.get_all("Content-Length", [])) != 1
            or not re.fullmatch("[0-9]{1,10}", length)
        ):
            raise Fault()
        if int(length) > 32768:
            raise Fault("request_too_large")
        try:
            raw = stream.read(int(length))
            if len(raw) != int(length):
                raise Fault()
            body = json.loads(raw.decode(), object_pairs_hook=unique)
        except (ValueError, RecursionError, TimeoutError):
            raise Fault() from None
        discovery = path == ROOT + "capabilities"
        warnings = []
        as_of = None
        if discovery and body == {}:
            data = dict(methods=[dict(name=k, summary=m.summary) for k, m in METHODS.items()])
        else:
            if not isinstance(body, dict) or set(body) != ({"method"} if discovery else {"method", "params"}):
                raise Fault()
            name = body["method"]
            if not isinstance(name, str) or not re.fullmatch("[a-z][a-z0-9_]*", name):
                raise Fault()
            if name not in METHODS:
                raise Fault("unknown_method")
            method = name
            if discovery:
                data = METHODS[name].describe(name)
            else:
                p = body["params"]
                METHODS[name].validate(p)
                data, as_of, warnings = execute(name, p, load(name, p), key, now)
        response = encode(
            dict(
                **base,
                read_at=now,
                as_of=as_of,
                coverage="partial" if warnings else "complete",
                warnings=warnings,
                data=data,
            )
        )
        if len(response) > 262144:
            raise Fault("result_too_large")
        return 200, response, base["request_id"], method
    except Fault as fault:
        return error(fault)
    except psycopg2.Error:
        return error(Fault("source_unavailable"))
    except Exception:
        return error(Fault("internal_error"))
