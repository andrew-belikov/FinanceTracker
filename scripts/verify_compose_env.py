#!/usr/bin/env python3
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import tempfile


PROJECT_ROOT = Path(__file__).resolve().parents[1]
EXPECTED = {
    "POSTGRES_DB": "compose_contract_db",
    "POSTGRES_USER": "compose_contract_user",
    "POSTGRES_PASSWORD": "compose_contract_password",
    "REPORTER_SERVICE_KEY": "compose_contract_reporter_key",
}


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="financetracker-compose-env-") as temp_dir:
        env_path = Path(temp_dir) / "synthetic.env"
        lines = [f"APP_ENV_FILE={env_path}"]
        lines.extend(f"{key}={value}" for key, value in EXPECTED.items())
        lines.extend((
            "BOT_VLESS_URL=must_not_leak",
            "BOT_VLESS_FALLBACK_URL=must_not_leak",
            "JOBQUEUE_SMOKE_TEST_ON_START=true",
            "TELEGRAM_BOT_TOKEN=synthetic_bot",
            "TINVEST_API_TOKEN=synthetic_tracker",
            "BOT_PROXY_ENABLED=false",
        ))
        env_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        env_path.chmod(0o600)

        compose_command = ["docker", "compose", "--env-file", str(env_path), "config"]
        quiet = subprocess.run(
            [*compose_command, "--quiet"],
            cwd=PROJECT_ROOT,
            check=False,
            capture_output=True,
        )
        if quiet.returncode != 0:
            print("compose env verification failed: quiet config returned nonzero")
            return 1

        completed = subprocess.run(
            [
                *compose_command,
                "--format",
                "json",
            ],
            cwd=PROJECT_ROOT,
            check=False,
            capture_output=True,
        )
        if completed.returncode != 0:
            print("compose env verification failed: config command returned nonzero")
            return 1
        try:
            rendered = json.loads(completed.stdout)
        except (json.JSONDecodeError, UnicodeDecodeError):
            print("compose env verification failed: config output was not valid JSON")
            return 1

        rollback = subprocess.run(
            [*compose_command[:-1], "-f", "compose.yml", "-f", "compose.proxy-rollback.yml",
             "config", "--format", "json"],
            cwd=PROJECT_ROOT, check=False, capture_output=True,
        )
        if rollback.returncode != 0:
            print("proxy rollback compose config failed")
            return 1
        previous = json.loads(rollback.stdout)

    services = rendered.get("services") or {}
    required = {
        "db": {
            "POSTGRES_DB": EXPECTED["POSTGRES_DB"],
            "POSTGRES_USER": EXPECTED["POSTGRES_USER"],
            "POSTGRES_PASSWORD": EXPECTED["POSTGRES_PASSWORD"],
        },
        **{
            service: {
                "DB_NAME": EXPECTED["POSTGRES_DB"],
                "DB_USER": EXPECTED["POSTGRES_USER"],
                "DB_PASSWORD": EXPECTED["POSTGRES_PASSWORD"],
            }
            for service in ("migrate", "tracker", "bot", "reporter")
        },
        "bot": {
            "DB_NAME": EXPECTED["POSTGRES_DB"],
            "DB_USER": EXPECTED["POSTGRES_USER"],
            "DB_PASSWORD": EXPECTED["POSTGRES_PASSWORD"],
            "REPORTER_SERVICE_KEY": EXPECTED["REPORTER_SERVICE_KEY"],
        },
        "reporter": {
            "DB_NAME": EXPECTED["POSTGRES_DB"],
            "DB_USER": EXPECTED["POSTGRES_USER"],
            "DB_PASSWORD": EXPECTED["POSTGRES_PASSWORD"],
            "REPORTER_SERVICE_KEY": EXPECTED["REPORTER_SERVICE_KEY"],
        },
    }
    failures: list[str] = []
    for config, network, host in (
        (rendered, "vpngateway_financetracker", "vpn-financetracker"),
        (previous, "financetracker_bot_proxy_internal", "xray-client"),
    ):
        proxy = config["networks"]["bot_proxy_internal"]
        if not proxy.get("external") or proxy.get("name") != network:
            failures.append("proxy_network")
        for name, service in config["services"].items():
            env = service.get("environment", {})
            if "must_not_leak" in env.values() or any("VLESS" in key for key in env):
                failures.append(f"{name}.proxy_credentials")
            if ("bot_proxy_internal" in service.get("networks", {})) != (name == "bot"):
                failures.append(f"{name}.proxy_network")
            if (env.get("TELEGRAM_BOT_TOKEN") is not None) != (name == "bot"):
                failures.append(f"{name}.bot_token_scope")
            if (env.get("TINVEST_API_TOKEN") is not None) != (name == "tracker"):
                failures.append(f"{name}.tracker_token_scope")
        bot = config["services"]["bot"]["environment"]
        if bot["BOT_PROXY_ENDPOINT"] != f"socks5h://{host}:1080" or bot["BOT_PROXY_ENABLED"] != "true":
            failures.append("bot.proxy")
        if bot["JOBQUEUE_SMOKE_TEST_ON_START"] != "false":
            failures.append("bot.unexpected_startup_message")
    for service_name, expected_environment in required.items():
        actual_environment = (services.get(service_name) or {}).get("environment") or {}
        for key, expected_value in expected_environment.items():
            if not actual_environment.get(key) or actual_environment.get(key) != expected_value:
                failures.append(f"{service_name}.{key}")
    if failures:
        print("compose env verification failed for keys: " + ", ".join(sorted(failures)))
        return 1
    print("compose env verification passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
