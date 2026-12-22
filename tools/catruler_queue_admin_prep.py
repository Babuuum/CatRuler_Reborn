"""Issue or revoke an explicitly approved one-control grant; never arm or run."""

import argparse
import asyncio
import json
import os
from contextlib import ExitStack

from app.publication_queue.admin_prep import (
    AdminEnvelope,
    issue,
    revoke,
    role_configuration_digest,
)
from app.publication_queue.deployment_resolver import (
    _check_db,
    _db,
    _engine,
    _pairs,
    read_protected_fd,
)
from app.publication_queue.runtime import require
from tools.catruler_queue_install import load_plan
from tools.catruler_queue_supervisor import CONFIG, check_local, open_fd, read_json


async def run(args):
    engine = None
    try:
        require(os.geteuid() == 0)
        require(len({args.plan_fd, args.admin_fd, args.envelope_fd}) == 3)
        require(min(args.plan_fd, args.admin_fd, args.envelope_fd) >= 3)
        plan = load_plan(args.plan_fd)
        envelope = AdminEnvelope.parse(read_protected_fd(args.envelope_fd, 1024))
        require(not plan.run and envelope.matches(plan.control))
        admin = _db(
            json.loads(read_protected_fd(args.admin_fd, 8192), object_pairs_hook=_pairs)
        )
        require(admin["role"] == "catruler_queue_admin")
        require(admin["database"] == plan.control.database)
        require(
            admin["password_fd"]
            not in (
                args.plan_fd,
                args.admin_fd,
                args.envelope_fd,
            )
        )
        with ExitStack() as stack:
            active_plan = load_plan(open_fd(CONFIG / "plan.json", stack))
            require(active_plan == plan)
            role_record = read_json(CONFIG / "roles.json", stack)
            require(role_configuration_digest(role_record) == envelope.configuration)
            policy = read_json(CONFIG / "local.json", stack)
            require(admin["marker"] == policy["queue_marker"])
            seal = read_json(CONFIG / "bundle.json", stack, 4_000_000)
            check_local(plan.control, policy, seal)
        engine = _engine(admin)
        async with asyncio.timeout(8):
            async with engine.begin() as conn:
                await _check_db(conn, admin)
            operation = issue if args.phase == "issue" else revoke
            if await operation(engine, plan.control, envelope):
                return (
                    "admin_prep_issued"
                    if args.phase == "issue"
                    else "admin_prep_revoked"
                )
        return "admin_prep_rejected"
    except Exception:
        return "admin_prep_unresolved"
    finally:
        if engine is not None:
            try:
                await engine.dispose()
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("issue", "revoke"))
    for name in ("plan", "admin", "envelope"):
        parser.add_argument(f"--{name}-fd", type=int, required=True)
    status = asyncio.run(run(parser.parse_args()))
    print(status)
    return int(status not in ("admin_prep_issued", "admin_prep_revoked"))


if __name__ == "__main__":
    raise SystemExit(main())
