"""Publish iis.json as the service owner, without mounting the launcher directory."""

import fcntl
import os
from pathlib import Path
import stat
import subprocess
from tempfile import NamedTemporaryFile


WORKER = Path(__file__).resolve().parents[1] / "src/financetracker/provider/launcher_iis.py"
PROVIDER = "financetracker-financetracker-provider-1"
NETWORK = "personal-gateway-financetracker"


def provider_image():
    # Never follow the latest account automatically when the database contains several.
    template = (
        "{{.Image}}{{println}}{{range .Config.Env}}"
        '{{if eq (index (split . "=") 0) "TINKOFF_ACCOUNT_ID"}}{{println .}}{{end}}{{end}}'
    )
    image, account = (
        subprocess.check_output(
            ["docker", "inspect", "--format", template, PROVIDER],
            stderr=subprocess.DEVNULL,
            timeout=5,
            text=True,
        )
        .strip()
        .splitlines()
    )
    if not image.startswith("sha256:") or account.partition("=")[2].strip().lower() in ("", "auto"):
        raise ValueError
    return image


def collect(bearer, staging):
    with WORKER.open("rb") as code:
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "-i",
                "--pull=never",
                "--network",
                NETWORK,
                "--user",
                f"{os.getuid()}:{os.getgid()}",
                "--read-only",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--log-driver=none",
                "--pids-limit=16",
                "--memory=128m",
                "--mount",
                f"type=bind,src={bearer},dst=/run/secrets/bearer,readonly",
                "--mount",
                f"type=bind,src={staging},dst=/export.json",
                "--entrypoint",
                "python",
                provider_image(),
                "-IB",
                "-",
            ],
            stdin=code,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=True,
            timeout=30,
        )


def publish(directory, bearer):
    key = bearer.lstat()
    if not stat.S_ISREG(key.st_mode) or key.st_uid != os.getuid() or stat.S_IMODE(key.st_mode) != 0o600:
        raise ValueError
    fd = os.open(directory, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise ValueError
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with NamedTemporaryFile(dir=directory, prefix=".iis-", delete=False) as staging:
            path = Path(staging.name)
            try:
                collect(bearer, path)
                written = os.fstat(staging.fileno())
                if not 0 < written.st_size <= 4096 or stat.S_IMODE(written.st_mode) != 0o600:
                    raise ValueError
                os.fsync(staging.fileno())
                path.replace(directory / "iis.json")
            finally:
                path.unlink(missing_ok=True)
    finally:
        os.close(fd)


def main():
    home = Path.home()
    try:
        if os.getuid() == 0:
            return 1
        publish(home / ".local/share/family-launcher", home / ".financetracker-provider/bearer")
        return 0
    except (OSError, ValueError, subprocess.SubprocessError):
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
