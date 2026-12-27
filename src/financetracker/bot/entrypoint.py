from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from typing import Iterable
from urllib import error, request
from urllib.parse import urlparse

from financetracker.common.logging_setup import configure_logging, get_logger
from financetracker.common.readiness_state import clear_ready_state, write_ready_state
from financetracker.common.runtime_paths import configured_runtime_file
from financetracker.bot.proxy_smoke import (
    RuntimeConfigurationError,
    resolve_proxy_target,
    run_startup_smoke,
    validate_database_credentials,
)


PROXY_ENV_KEYS = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY")
REQUIRED_NO_PROXY = ("localhost", "127.0.0.1", "db", "tracker", "reporter", "vpn-financetracker")
BOT_STARTUP_RETRY_EXIT_CODE = 76
BOT_READY_FILE = configured_runtime_file("BOT_READY_FILE", "financetracker-bot.ready")


configure_logging()
logger = get_logger(__name__)


def is_enabled(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "on"}


def merge_csv_values(values: Iterable[str]) -> str:
    merged: list[str] = []
    seen: set[str] = set()
    for raw in values:
        for item in raw.split(","):
            candidate = item.strip()
            if not candidate:
                continue
            lowered = candidate.lower()
            if lowered in seen:
                continue
            seen.add(lowered)
            merged.append(candidate)
    return ",".join(merged)


def configure_proxy_env() -> tuple[bool, str, str]:
    proxy_enabled = is_enabled(os.getenv("BOT_PROXY_ENABLED"))
    _, _, proxy_endpoint = resolve_proxy_target()
    if proxy_enabled and not proxy_endpoint:
        raise RuntimeConfigurationError("Invalid Telegram SOCKS endpoint")
    no_proxy = merge_csv_values(
        [
            ",".join(REQUIRED_NO_PROXY),
            os.getenv("BOT_PROXY_NO_PROXY", ""),
            os.getenv("NO_PROXY", ""),
            os.getenv("no_proxy", ""),
        ]
    )

    os.environ["NO_PROXY"] = no_proxy
    os.environ["no_proxy"] = no_proxy

    if proxy_enabled:
        for key in PROXY_ENV_KEYS:
            os.environ[key] = proxy_endpoint
            os.environ[key.lower()] = proxy_endpoint
    else:
        for key in PROXY_ENV_KEYS:
            os.environ.pop(key, None)
            os.environ.pop(key.lower(), None)

    return proxy_enabled, proxy_endpoint, no_proxy


def wait_for_proxy_endpoint(proxy_endpoint: str, timeout_seconds: float = 30.0) -> bool:
    parsed = urlparse(proxy_endpoint)
    if not parsed.hostname or not parsed.port:
        return False
    host = parsed.hostname
    port = parsed.port
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2.0):
                return True
        except OSError:
            time.sleep(1.0)
    return False


def get_bot_startup_retry_delay_seconds() -> int:
    raw_value = (os.getenv("BOT_STARTUP_RETRY_DELAY_SECONDS", "15").strip() or "15")
    return max(0, int(raw_value))


def should_retry_bot_process(exit_code: int, retry_exit_code: int = BOT_STARTUP_RETRY_EXIT_CODE) -> bool:
    return exit_code == retry_exit_code


def clear_bot_ready_state() -> None:
    clear_ready_state(BOT_READY_FILE)


def write_bot_ready_state() -> None:
    write_ready_state(BOT_READY_FILE)


def run_bot_process() -> int:
    process = subprocess.Popen(
        [sys.executable, "-u", "-m", "financetracker.bot.bot"],
    )
    heartbeat_seconds = max(
        1,
        int(os.getenv("BOT_READY_HEARTBEAT_SECONDS", "30")),
    )
    while True:
        try:
            return process.wait(timeout=heartbeat_seconds)
        except subprocess.TimeoutExpired:
            write_bot_ready_state()


def is_container_smoke_mode() -> bool:
    mode = os.getenv("BOT_STARTUP_MODE", "").strip()
    if mode != "container-smoke":
        return False
    if os.getenv("APP_ENV", "").strip().lower() != "ci":
        raise RuntimeConfigurationError("BOT_STARTUP_MODE=container-smoke requires APP_ENV=ci")
    return True


def verify_reporter_boundary() -> None:
    service_key = os.getenv("REPORTER_SERVICE_KEY", "").strip()
    if len(service_key) < 16:
        raise RuntimeConfigurationError("REPORTER_SERVICE_KEY is required for container smoke")
    reporter_url = os.getenv("REPORTER_INTERNAL_URL", "http://reporter:8088").rstrip("/")
    probe = request.Request(
        f"{reporter_url}/reports/monthly/pdf",
        data=b"{}",
        headers={
            "Content-Type": "application/json",
            "X-Reporter-Service-Key": service_key,
        },
        method="POST",
    )
    opener = request.build_opener(request.ProxyHandler({}))
    try:
        with opener.open(probe, timeout=15) as response:  # nosec B310
            if response.status != 200:
                raise RuntimeConfigurationError("Reporter smoke request did not succeed")
    except error.HTTPError as exc:
        # A deliberately empty synthetic request/database may be rejected as
        # malformed or unavailable after authentication. Both responses prove
        # the bot-to-reporter route reached the handler.
        if exc.code not in {400, 422}:
            raise RuntimeConfigurationError("Reporter smoke request was rejected") from None


def run_container_smoke_heartbeat() -> None:
    verify_reporter_boundary()
    write_bot_ready_state()
    while True:
        time.sleep(10)
        write_bot_ready_state()


def main() -> int:
    clear_bot_ready_state()
    try:
        validate_database_credentials()
        container_smoke_mode = is_container_smoke_mode()
    except RuntimeConfigurationError as exc:
        logger.error(
            "bot_entrypoint_invalid_configuration",
            "Required bot entrypoint configuration is missing or malformed.",
            {"error_type": type(exc).__name__},
        )
        return 1

    if container_smoke_mode:
        try:
            run_container_smoke_heartbeat()
        except RuntimeConfigurationError as exc:
            logger.error("bot_container_smoke_failed", "Bot CI smoke mode failed.", {"error_type": type(exc).__name__})
            return 1
        return 0

    try:
        proxy_enabled, proxy_endpoint, no_proxy = configure_proxy_env()
    except RuntimeConfigurationError:
        logger.error("bot_proxy_invalid", "Invalid Telegram SOCKS endpoint.")
        return 1
    startup_retry_delay_seconds = get_bot_startup_retry_delay_seconds()
    logger.info(
        "bot_proxy_environment_configured",
        "Bot proxy environment configured.",
        {
            "proxy_enabled": proxy_enabled,
            "proxy_endpoint": proxy_endpoint if proxy_enabled else None,
            "no_proxy": no_proxy,
        },
    )

    if proxy_enabled:
        logger.info(
            "bot_proxy_wait_started",
            "Waiting for bot proxy endpoint.",
            {
                "proxy_endpoint": proxy_endpoint,
                "startup_retry_delay_seconds": startup_retry_delay_seconds,
            },
        )
        if not wait_for_proxy_endpoint(proxy_endpoint):
            logger.error(
                "bot_proxy_unavailable",
                "Bot proxy endpoint is unavailable.",
                {"proxy_endpoint": proxy_endpoint},
            )
            return 1

    smoke_exit_code = run_startup_smoke()
    if smoke_exit_code != 0:
        logger.error(
            "bot_startup_smoke_blocked_polling",
            "Bot startup smoke failed; polling will not start.",
            {"exit_code": smoke_exit_code},
        )
        return smoke_exit_code
    write_bot_ready_state()
    attempt = 1
    while True:
        logger.info(
            "bot_process_exec_started",
            "Starting bot process.",
            {"attempt": attempt},
        )
        exit_code = run_bot_process()
        if not should_retry_bot_process(exit_code):
            return exit_code

        logger.warning(
            "bot_process_retry_scheduled",
            "Bot process requested restart after Telegram transport failure.",
            {
                "attempt": attempt,
                "exit_code": exit_code,
                "retry_exit_code": BOT_STARTUP_RETRY_EXIT_CODE,
                "retry_delay_seconds": startup_retry_delay_seconds,
            },
        )
        time.sleep(startup_retry_delay_seconds)
        attempt += 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SystemExit:
        raise
    except Exception:
        logger.exception(
            "bot_entrypoint_failed",
            "Bot entrypoint terminated with an unhandled exception.",
        )
        raise SystemExit(1)
