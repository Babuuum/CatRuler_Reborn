"""Validate the isolated CatRuler configuration without builds or containers."""

import argparse
import base64
import os
import re
import stat
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = Path(__file__).with_name("compose.yaml")
PREFIX = "CATRULER_PRIVATE_"
REQUIRED = {
    "INSTANCE",
    "APP_IMAGE",
    "POSTGRES_IMAGE",
    "SOURCE_SHA",
    "DB_PASSWORD",
    "ENCRYPTION_KEY",
    "JWT_SECRET",
    "INTERNAL_SECRET",
}
SAFE_SECRET = re.compile(r"[A-Za-z0-9_-]{32,128}")
DIGEST = re.compile(r"[a-z0-9./:_-]+@sha256:[0-9a-f]{64}")


def load_config(path: Path) -> dict[str, str]:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), encoding="ascii") as file:
        info = os.fstat(file.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
            or info.st_size > 8192
        ):
            raise ValueError("Expected a private owner-only regular configuration file")
        raw = file.read(8193)
    if len(raw) > 8192:
        raise ValueError("Private configuration is too large")

    values = {}
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        if not sep or key not in {PREFIX + k for k in REQUIRED} or key in values:
            raise ValueError("Unexpected or duplicate private configuration field")
        values[key] = value
    if values.keys() != {PREFIX + k for k in REQUIRED}:
        raise ValueError("Missing private configuration field")

    def get(key):
        return values[PREFIX + key]

    if not re.fullmatch(r"[a-z][a-z0-9-]{2,30}", get("INSTANCE")):
        raise ValueError("Invalid private instance slug")
    if not re.fullmatch(r"[0-9a-f]{40}", get("SOURCE_SHA")):
        raise ValueError("Expected a full Git source SHA")
    if not all(DIGEST.fullmatch(get(key)) for key in ("APP_IMAGE", "POSTGRES_IMAGE")):
        raise ValueError("Both container images must use explicit SHA-256 digests")
    if not all(
        SAFE_SECRET.fullmatch(get(key))
        for key in ("DB_PASSWORD", "JWT_SECRET", "INTERNAL_SECRET")
    ):
        raise ValueError(
            "Use separate URL-safe secrets for database, JWT and internal authentication"
        )
    fernet = get("ENCRYPTION_KEY")
    if (
        not re.fullmatch(r"[A-Za-z0-9_-]{43}=", fernet)
        or len(base64.urlsafe_b64decode(fernet)) != 32
    ):
        raise ValueError("Expected a Fernet encryption key")
    if len({get(key) for key in ("DB_PASSWORD", "JWT_SECRET", "INTERNAL_SECRET")}) != 3:
        raise ValueError("Do not reuse the same secret across services")
    return values


def render_command(config: dict[str, str]) -> tuple[list[str], dict[str, str]]:
    # Do not pass inherited Compose overrides, credentials or .env locations.
    env = {
        "HOME": os.environ.get("HOME", ""),
        "PATH": os.defpath,
        "COMPOSE_DISABLE_ENV_FILE": "1",
    }
    env.update(config)
    return [
        "docker",
        "compose",
        "-f",
        str(COMPOSE),
        "--profile",
        "maintenance",
        "--profile",
        "review",
        "config",
        "--quiet",
    ], env


def checkout_identity() -> tuple[str, bytes]:
    # Never let inherited Git worktree, object, config or index overrides
    # redirect validation to a checkout other than ROOT.
    env = {"PATH": os.defpath, "HOME": os.environ.get("HOME", "")}
    base = {"cwd": ROOT, "env": env, "stderr": subprocess.DEVNULL, "timeout": 5}
    head = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], encoding="ascii", **base
    ).strip()
    dirty = subprocess.check_output(
        ["git", "--no-optional-locks", "status", "--porcelain"], **base
    )
    return head, dirty


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "config", type=Path, help="Owner-only private deployment configuration"
    )
    args = parser.parse_args()
    try:
        config = load_config(args.config)
        head, dirty = checkout_identity()
        if dirty or head != config[PREFIX + "SOURCE_SHA"]:
            raise ValueError(
                "Checkout must be clean and match the pinned Git source SHA"
            )
        command, env = render_command(config)
        result = subprocess.run(
            command,
            env=env,
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        if result.returncode:
            raise ValueError("Private Compose failed configuration validation")
    except ValueError as exc:
        parser.exit(
            2,
            f"Private preflight failed: {exc if type(exc) is ValueError else 'invalid config encoding'}\n",
        )
    except (OSError, subprocess.SubprocessError):
        parser.exit(2, "Private preflight unavailable; no containers were started.\n")
    print(
        "Private configuration validated. No images, containers or database were changed."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
