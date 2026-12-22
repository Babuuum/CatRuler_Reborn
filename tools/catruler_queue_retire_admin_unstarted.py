"""Archive only the separately attested historical admin preparation occurrence."""

import argparse
import asyncio
import json
import os
import re
import stat
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue.deployment_resolver import (
    _check_db,
    _db,
    _engine,
    _pairs,
    read_protected_fd,
)
from app.publication_queue.runtime import require
from tools.catruler_queue_install import _admission, _exact_archive, _history, load_plan

REASON = "admin_prep_consumed_unstarted"
SITE = "supervisor_prep_ticket_shadow_v1"
AFFECTED = "e29c718ef86255cdf7fdaa1679634dc9d87bd928"
OCI = "sha256:e763cbcacb854bef3393167d0b0ed3c0b0c08daa3e883c461605eaf6da3423ac"
SUPERVISOR = "df05b8880106ee16e8370b17e0ce16e2505888dabd112723dbcc7a9554724fda"
FIXED = {
    "version": 1,
    "provenance": SITE,
    "causal_scope": "registered_supervisor_prepare_run",
    "historical_syscall_census": "not_available",
    "historical_cgroup_census": "not_available",
    "source": AFFECTED,
    "installed_oci": OCI,
    "supervisor_sha": SUPERVISOR,
}
HASHES = (
    "config_hash",
    "claim_receipt_hash",
    "marker_receipt_hash",
    "not_admitted_receipt_hash",
    "boot_binding_hash",
    "invocation_binding_hash",
    "entrypoint_census_hash",
    "unit_execstart_cgroup_hash",
    "fresh_quiescence_hash",
    "operator_seal_hash",
    "independent_checker_hash",
    "dba_identity_sha",
)
TIMES = (
    "start",
    "claim",
    "marker",
    "not_admitted",
    "marker_repeat",
    "lease",
    "manager_stop",
    "due",
    "deadline",
    "audit",
    "quiescence_at",
    "issue",
)
FIELDS = (
    set(FIXED)
    | set(HASHES)
    | set(TIMES)
    | {
        "target",
        "plan",
        "occurrence",
        "approval",
        "owner",
    }
)
_SHA = re.compile(r"[a-f0-9]{64}")
_UTC = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{6})?Z"
)
_STAGE = text(
    """SELECT catruler_admin_prep.admit_unstarted_v1(
    :target,:due,:plan,:occurrence,:approval,:owner,:claim,:lease,:audit,:config,:attestation,
    :dba_identity_sha,:quiescence,:authority_expires)"""
)
_ARCHIVE = text(
    """SELECT catruler_admin_prep.archive_unstarted_v1(
    :target,:due,:plan,:occurrence,:approval,:owner,:claim,:lease,:audit,:config,:attestation)"""
)
_CONFIRMED = text(
    """SELECT catruler_admin_prep.archive_unstarted_confirmed_v1(
    :target,:due,:plan,:occurrence,:approval,:owner,:lease,:audit,:attestation)"""
)


def attest(raw, spec, now):
    data = json.loads(raw, object_pairs_hook=_pairs)
    require(type(data) in (dict,) and set(data) == FIELDS)
    for k, expected in FIXED.items():
        require(type(data[k]) is type(expected) and data[k] == expected)
    require(spec.source == AFFECTED and spec.image == OCI)
    require(type(data["target"]) in (str,) and data["target"] == spec.target)
    require(type(data["plan"]) in (str,) and data["plan"] == spec.plan_hash())
    for name in HASHES:
        require(type(data[name]) in (str,) and _SHA.fullmatch(data[name]) is not None)
    require(len({data[k] for k in HASHES}) == len(HASHES))
    identities = {}
    for key in ("occurrence", "approval", "owner"):
        require(type(data[key]) in (str,))
        item = UUID(data[key])
        require(item.int > 0 and str(item) == data[key])
        identities[key] = item
    require(
        identities["occurrence"] == spec.occurrence
        and len(set(identities.values())) == 3
    )
    stamp = {}
    for key in TIMES:
        value = data[key]
        require(type(value) in (str,) and _UTC.fullmatch(value) is not None)
        stamp[key] = datetime.fromisoformat(value)
    require((stamp["due"], stamp["deadline"]) == (spec.due, spec.deadline))
    require(spec.prepare_at - timedelta(minutes=30) <= stamp["start"])
    require(spec.prepare_at <= stamp["claim"] < spec.due)
    for lo, hi in zip(TIMES[:-1], TIMES[1:], strict=True):
        require(stamp[lo] < stamp[hi] or (lo == "deadline" and stamp[lo] == stamp[hi]))
    require(
        now.tzinfo is not None
        and stamp["issue"] <= now < stamp["quiescence_at"] + timedelta(minutes=5)
    )
    return dict(
        target=spec.target,
        due=spec.due,
        plan=spec.plan_hash(),
        **identities,
        claim=stamp["claim"],
        lease=stamp["lease"],
        audit=stamp["audit"],
        config=data["config_hash"],
        dba_identity_sha=data["dba_identity_sha"],
        quiescence=stamp["quiescence_at"],
        authority_expires=stamp["quiescence_at"] + timedelta(minutes=5),
        attestation=sha256(
            json.dumps(
                data, sort_keys=True, separators=(",", ":"), ensure_ascii=True
            ).encode()
        ).hexdigest(),
    )


async def _readback(engine, admin, spec, p):
    async with engine.connect() as conn, conn.begin():
        await conn.execute(text("SET TRANSACTION READ ONLY"))
        await _admission(conn, spec, admin, locked=False)
        active, history = await _history(conn, spec.target)
        require(not active and _exact_archive(history, spec, REASON))
        return (await conn.execute(_CONFIRMED, p)).scalar_one() is True


async def archive(engine, admin, plan, p):
    """The DB action never launches a child or changes the historical slot."""
    require(not plan.validate().run and admin["database"] == plan.control.database)
    spec = plan.control
    committing = False
    try:
        async with engine.begin() as conn:
            await _admission(conn, spec, admin, locked=True)
            active, history = await _history(conn, spec.target)
            if _exact_archive(history, spec, REASON):
                require(
                    not active
                    and (await conn.execute(_CONFIRMED, p)).scalar_one() is True
                )
                return "already_retired"
            require(all(r.due < spec.due for r in history))
            require(
                len(active) == 1
                and tuple(active[0][:7])
                == (
                    spec.due,
                    spec.plan_hash(),
                    True,
                    spec.prepare_at,
                    spec.deadline,
                    None,
                    "missed",
                )
            )
            require((await conn.execute(_ARCHIVE, p)).scalar_one() is True)
            committing = True
        return "retired"
    except (DBAPIError, TimeoutError, OSError):
        if committing and await _readback(engine, admin, spec, p):
            return "retired"
        raise


async def stage(engine, descriptor, plan, p):
    require(not plan.validate().run and descriptor["database"] == plan.control.database)
    require(descriptor["role"] != "catruler_queue_admin")
    async with engine.begin() as conn:
        await conn.execute(text("SET LOCAL lock_timeout='3s'"))
        await conn.execute(text("SET LOCAL statement_timeout='5s'"))
        await _check_db(conn, descriptor)
        require((await conn.execute(_STAGE, p)).scalar_one() is True)
    return "admission_staged"


async def execute(args):
    engine = None
    try:
        require(
            os.geteuid() == 0
            and len({args.plan_fd, args.admin_fd, args.attestation_fd}) == 3
        )
        plan = load_plan(args.plan_fd)
        require(not plan.run)
        require(os.fstat(args.attestation_fd).st_mode == (stat.S_IFREG | 0o600))
        p = attest(
            read_protected_fd(args.attestation_fd, 8192),
            plan.control,
            datetime.now(UTC),
        )
        admin = _db(
            json.loads(read_protected_fd(args.admin_fd, 8192), object_pairs_hook=_pairs)
        )
        staged = args.phase == "stage-admin-retirement-admission"
        require(
            (admin["role"] != "catruler_queue_admin")
            if staged
            else (admin["role"] == "catruler_queue_admin")
        )
        engine = _engine(admin)
        async with asyncio.timeout(30):
            if staged:
                return await stage(engine, admin, plan, p)
            return await archive(engine, admin, plan, p)
    except Exception:
        return "admin_retirement_not_admitted"
    finally:
        if engine is not None:
            try:
                await engine.dispose()
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "phase", choices=("retire-admin-unstarted", "stage-admin-retirement-admission")
    )
    for arg in ("plan-fd", "admin-fd", "attestation-fd"):
        parser.add_argument(f"--{arg}", type=int, required=True)
    result = asyncio.run(execute(parser.parse_args()))
    print(result)
    return 0 if result in ("retired", "already_retired", "admission_staged") else 1


if __name__ == "__main__":
    raise SystemExit(main())
