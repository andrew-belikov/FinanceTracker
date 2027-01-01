"""Publish iis.json natively from a trusted checkout, using Python's standard library."""

import fcntl
from ipaddress import IPv4Address, IPv4Network
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
from tempfile import NamedTemporaryFile

# The isolated interpreter (-ISB) cannot depend on an installed application package.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from financetracker.provider.launcher_iis import export


PROVIDER = "financetracker-financetracker-provider-1"
NETWORK = "personal-gateway-financetracker"
PRIVATE = tuple(map(IPv4Network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")))


def inspect(kind, name, template):
    return subprocess.check_output(
        [
            "docker",
            "--host=unix:///var/run/docker.sock",
            "inspect",
            "--type",
            kind,
            "--format",
            template,
            name,
        ],
        stderr=subprocess.DEVNULL,
        timeout=5,
        text=True,
    ).strip()


def provider_address():
    # Only the named endpoint on the local internal bridge may receive the bearer.
    template = (
        "{{.State.Running}}{{println}}{{json (index .NetworkSettings.Networks " + json.dumps(NETWORK) + ")}}"
        "{{println}}{{range .Config.Env}}"
        '{{if eq (index (split . "=") 0) "TINKOFF_ACCOUNT_ID"}}{{println .}}{{end}}{{end}}'
    )
    running, endpoint, account = inspect("container", PROVIDER, template).splitlines()
    if running != "true" or account.partition("=")[2].strip().lower() in ("", "auto"):
        raise ValueError
    info = json.loads(endpoint)
    network = inspect("network", NETWORK, "{{.Internal}} {{.Driver}} {{.Id}}")
    if network != "true bridge " + info["NetworkID"] or "ft-provider-listener" not in info["Aliases"]:
        raise ValueError
    address = IPv4Address(info["IPAddress"])
    if not any(address in subnet for subnet in PRIVATE):
        raise ValueError
    return address


def read_bearer(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_size > 512
        ):
            raise ValueError
        value = stream.read(513).strip()
    if len(value) < 32 or not value.isalnum():
        raise ValueError
    return value.decode("ascii")


def publish(directory, bearer):
    fd = os.open(directory, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise ValueError
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        encoded = export(provider_address(), read_bearer(bearer))
        if not 0 < len(encoded) <= 4096:
            raise ValueError
        with NamedTemporaryFile(dir=directory, prefix=".iis-", delete=False) as staging:
            path = Path(staging.name)
            try:
                os.fchmod(staging.fileno(), 0o600)
                staging.write(encoded)
                staging.flush()
                os.fsync(staging.fileno())
                path.replace(directory / "iis.json")
            finally:
                path.unlink(missing_ok=True)
    finally:
        os.close(fd)


def main():
    try:
        if os.getuid() == 0:
            return 1
        home = Path.home()
        publish(home / ".local/share/family-launcher", home / ".financetracker-provider/bearer")
        return 0
    except Exception:
        # Never forward credentials, response bodies, balances or exception text.
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
