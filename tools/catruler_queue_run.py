"""One explicitly provisioned occurrence. Default never opens a spec, DB or role."""

import argparse
import asyncio
import importlib
import json
import os
import re
import stat
from datetime import datetime
from uuid import UUID

from app.publication_queue.runtime import Runtime, RuntimeSpec

_MAX_SPEC = 8192


def _pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate spec field")
    return result


def read_spec(fd):
    entry = os.fstat(fd)
    if (
        entry.st_uid != 0
        or entry.st_nlink != 1
        or entry.st_mode not in (stat.S_IFREG | 0o400, stat.S_IFREG | 0o600)
        or not 1 <= entry.st_size <= _MAX_SPEC
    ):
        raise ValueError("unprotected deployment spec")
    raw = os.pread(fd, entry.st_size + 1, 0)
    after = os.fstat(fd)
    if len(raw) != entry.st_size or (
        entry.st_dev,
        entry.st_ino,
        entry.st_ctime_ns,
        entry.st_size,
        entry.st_mode,
    ) != (after.st_dev, after.st_ino, after.st_ctime_ns, after.st_size, after.st_mode):
        raise ValueError("deployment spec changed")
    fields = json.loads(raw, object_pairs_hook=_pairs)
    if set(fields) != set(RuntimeSpec.__dataclass_fields__):
        raise ValueError("incomplete spec")
    for field in ("owner", "channel", "occurrence"):
        fields[field] = UUID(fields[field])
    for field in ("due", "deadline"):
        fields[field] = datetime.fromisoformat(fields[field])
    return RuntimeSpec(**fields)


def _resolver(name):
    if not re.fullmatch(r"[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*:[a-zA-Z_]\w*", name):
        raise ValueError("invalid provisioned resolver")
    module, symbol = name.split(":")
    return getattr(importlib.import_module(module), symbol)


async def execute(args, *, load_spec=read_spec, load_resolver=_resolver):
    if args.mode is None:
        return "disabled"
    if (
        args.spec_fd is None
        or args.resolver is None
        or not 1 <= args.ticks <= 20
        or (args.mode != "tick" and args.ticks != 1)
    ):
        return "not_admitted"
    try:
        spec = load_spec(args.spec_fd)
        if (
            type(spec) is not RuntimeSpec
            or not spec.valid()
            or spec.entry_source != args.resolver
        ):
            return "not_admitted"
        # This is explicitly installed trusted application glue, never discovered.
        async with asyncio.timeout(5):
            runtime = await load_resolver(args.resolver)(spec)
        if type(runtime) is not Runtime or runtime.spec != spec:
            return "not_admitted"
        if args.mode == "preflight":
            return await runtime.preflight()
        status = "standby"
        async with asyncio.timeout(135):
            for turn in range(args.ticks):
                status = await runtime.once()
                if status not in ("standby", "ready", "idle"):
                    break
                if turn + 1 < args.ticks:
                    await asyncio.sleep(1)
        return status
    except Exception:
        return "not_admitted"


def parse(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preflight", "run-once", "tick"), nargs="?")
    parser.add_argument("--spec-fd", type=int)
    parser.add_argument("--resolver")
    parser.add_argument("--ticks", type=int, default=1)
    return parser.parse_args(argv)


def main(argv=None):
    status = asyncio.run(execute(parse(argv)))
    print(status)
    return int(
        status
        in {
            "not_admitted",
            "unknown",
            "upload_unknown",
            "save_intent_unresolved",
            "temp_observed/save_unconfirmed",
            "prep_unresolved",
            "free_cap_exhausted",
            "accepted_unverified",
            "no_known_receipt",
        }
    )


if __name__ == "__main__":
    raise SystemExit(main())
