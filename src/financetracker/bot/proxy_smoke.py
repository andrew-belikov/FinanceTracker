from __future__ import annotations

import os
import socket
from urllib.parse import urlparse

import httpx
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from financetracker.common.logging_setup import configure_logging, get_logger


configure_logging()
logger = get_logger(__name__)


class RuntimeConfigurationError(ValueError):
    """Raised when startup credentials are absent or malformed."""


def validate_database_credentials() -> None:
    db_dsn = os.getenv("DB_DSN", "").strip()
    db_password = os.getenv("DB_PASSWORD", "").strip()
    if not db_dsn:
        if not db_password:
            raise RuntimeConfigurationError(
                "Database credentials must be explicitly configured"
            )
        return
    try:
        parsed = make_url(db_dsn)
    except (ArgumentError, ValueError):
        raise RuntimeConfigurationError("Database DSN is malformed") from None
    if parsed.get_backend_name() in {"postgres", "postgresql"} and (
        not parsed.host
        or not parsed.username
        or not parsed.database
        or parsed.password is None
        or not str(parsed.password).strip()
    ):
        raise RuntimeConfigurationError("Database DSN is malformed")


def is_enabled(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "on"}


def build_telegram_probe_url() -> str:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if token:
        return f"https://api.telegram.org/bot{token}/getMe"
    return "https://api.telegram.org"


def probe_tcp(host: str, port: int, timeout: float) -> tuple[bool, str]:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, "connected"
    except OSError as exc:
        return False, type(exc).__name__


def probe_telegram(timeout: float, proxy_url: str | None) -> tuple[bool, str]:
    client_kwargs = {
        "timeout": timeout,
        "trust_env": False,
        "follow_redirects": False,
    }
    if proxy_url:
        client_kwargs["proxy"] = proxy_url
    try:
        with httpx.Client(**client_kwargs) as client:
            response = client.get(
                build_telegram_probe_url(),
                headers={"User-Agent": "FinanceTrackerBotProxySmoke/1.0"},
            )
            if response.status_code != 200:
                return False, f"http_status={response.status_code}"
            try:
                payload = response.json()
            except ValueError:
                return False, "http_status=200 invalid_json"
            if not isinstance(payload, dict) or payload.get("ok") is not True:
                return False, "http_status=200 telegram_ok=false"
            return True, "http_status=200 telegram_ok=true"
    except Exception as exc:  # pragma: no cover - network-dependent
        return False, type(exc).__name__


def resolve_proxy_target() -> tuple[str | None, int | None, str]:
    proxy_url = os.getenv("BOT_PROXY_ENDPOINT", "socks5h://vpn-financetracker:1080").strip()
    try:
        parsed = urlparse(proxy_url)
        if (
            parsed.scheme == "socks5h"
            and parsed.hostname
            and parsed.port
            and parsed.username is None
            and parsed.password is None
            and not (parsed.path or parsed.params or parsed.query or parsed.fragment)
        ):
            return parsed.hostname, parsed.port, proxy_url
    except ValueError:
        pass
    return None, None, ""


def collect_results() -> tuple[int, list[dict[str, str]]]:
    validate_database_credentials()
    results: list[dict[str, str]] = []
    exit_code = 0

    proxy_enabled = is_enabled(os.getenv("BOT_PROXY_ENABLED"))
    proxy_host, proxy_port, proxy_url = resolve_proxy_target()
    results.append(
        {
            "check": "proxy_mode",
            "ok": "true",
            "details": "enabled" if proxy_enabled else "disabled",
        }
    )

    if proxy_enabled and proxy_host and proxy_port:
        ok, details = probe_tcp(proxy_host, proxy_port, timeout=5.0)
        results.append(
            {
                "check": "proxy_endpoint",
                "ok": str(ok).lower(),
                "details": f"{proxy_host}:{proxy_port} {details}",
            }
        )
        if not ok:
            exit_code = 1
    elif proxy_enabled:
        results.append(
            {
                "check": "proxy_endpoint",
                "ok": "false",
                "details": "invalid SOCKS endpoint",
            }
        )
        return 1, results

    db_host = os.getenv("DB_HOST", "db").strip()
    db_port = int(os.getenv("DB_PORT", "5432"))
    ok, details = probe_tcp(db_host, db_port, timeout=5.0)
    results.append(
        {
            "check": "db_tcp_direct",
            "ok": str(ok).lower(),
            "details": f"{db_host}:{db_port} {details}",
        }
    )
    if not ok:
        exit_code = 1

    ok, details = probe_telegram(
        timeout=15.0,
        proxy_url=proxy_url if proxy_enabled else None,
    )
    results.append(
        {
            "check": "telegram_api",
            "ok": str(ok).lower(),
            "details": details,
        }
    )
    if not ok:
        exit_code = 1

    return exit_code, results


def run_startup_smoke() -> int:
    try:
        exit_code, results = collect_results()
    except RuntimeConfigurationError as exc:
        logger.error(
            "bot_startup_smoke_invalid_configuration",
            "Required bot startup configuration is missing or malformed.",
            {"error_type": type(exc).__name__},
        )
        return 1
    ctx = {"exit_code": exit_code, "results": results}
    if exit_code == 0:
        logger.info(
            "bot_startup_smoke_completed",
            "Bot startup smoke completed successfully.",
            ctx,
        )
    else:
        logger.error(
            "bot_startup_smoke_failed",
            "Bot startup smoke detected failures.",
            ctx,
        )
    return exit_code


def main() -> int:
    return run_startup_smoke()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception:
        logger.exception(
            "bot_startup_smoke_unhandled_failure",
            "Bot startup smoke terminated with an unhandled exception.",
        )
        raise SystemExit(1)
