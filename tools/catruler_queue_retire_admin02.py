"""Archive only the separately attested cbf666ad Admin02 phase-order incident."""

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
    _db,
    _engine,
    _pairs,
    read_protected_fd,
)
from app.publication_queue.runtime import require
from tools.catruler_queue_install import _admission, _exact_archive, _history, load_plan

REASON = "admin_prep_phase_order_missed"
SITE = "admin02_phase_order_v1"
AFFECTED = "cbf666ad37821602360bf0730a3e8632ee8a6a7b"
OCI = "sha256:f7600f24f7d5b24676dc6e53a8f3829847db70722c13e5acc2c36b208d2dce92"
SUPERVISOR = "faffd09773b01a0ddd800fa0507ea0ac11f1f71d213f14a99795f16c6ab0e88b"
FIXED = {
    "version": 1,
    "provenance": SITE,
    "causal_scope": "registered_cbf_runtime_admin_generation_pre_fence",
    "historical_child_start": "unknown",
    "historical_billing_get": "unknown",
    "runtime_sha": "b24a71148d29d591df8763039bfaaddd1a64ea9358c7d6697e2a32c39ea3b985",
    "resolver_sha": "72d8cfd1c424c85b3c36265909c0671c5d5c3fdaf2b4a357cd362c2e7c7de3c9",
    "prep_worker_sha": "2eab674ea5f97fcc8948bdefa002c294dcea96e2e0f1766f852f427bd8817d93",
    "admin_proof_sql_sha": "956a42c8395d6618fd8a6a6dc02c952f8acb890d0558e484c93d3dff5a26b98b",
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
    "marker_sha",
    "phase_order_proof_hash",
    "immutable_event_receipt_hash",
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
    "scheduled",
    "start",
    "claim",
    "marker",
    "not_admitted",
    "marker_repeat",
    "lease",
    "due",
    "deadline",
    "audit",
    "manager_stop",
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
    """SELECT catruler_admin_prep.admit_admin02_v1(
    :target,:due,:plan,:occurrence,:approval,:owner,:claim,:lease,:audit,:scheduled,:marker_sha,:config,:attestation,
    :dba_identity_sha,:quiescence,:authority_expires)"""
)
_ARCHIVE = text(
    """SELECT catruler_admin_prep.archive_admin02_v1(
    :target,:due,:plan,:occurrence,:approval,:owner,:claim,:lease,:audit,:scheduled,:marker_sha,:config,:attestation)"""
)
_CONFIRMED = text(
    """SELECT catruler_admin_prep.archive_admin02_confirmed_v1(
    :target,:due,:plan,:occurrence,:approval,:owner,:lease,:audit,:scheduled,:marker_sha,:attestation)"""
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
        scheduled=stamp["scheduled"],
        marker_sha=data["marker_sha"],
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


class ArchiveUnknownError(Exception):
    """One attempted retirement has no proven commit result; never replay."""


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
        if not committing:
            raise
        # The only legal recovery after a potentially committed write is one
        # exact read-only confirmation; an absence proves neither rollback nor
        # non-execution. Report uncertainty rather than a false denial.
        try:
            if await _readback(engine, admin, spec, p):
                return "retired"
        except Exception:
            pass
        raise ArchiveUnknownError() from None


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
        require(admin["role"] == "catruler_queue_admin")
        # All secret/receipt descriptors must be distinct protected files.
        from tools.catruler_queue_retirement_dba_local import protected

        fds = (args.plan_fd, args.admin_fd, args.attestation_fd)
        if admin["password_fd"] is not None:
            fds += (admin["password_fd"],)
        protected(fds)
        engine = _engine(admin)
        async with asyncio.timeout(30):
            return await archive(engine, admin, plan, p)
    except (ArchiveUnknownError, TimeoutError):
        return "admin_retirement_unknown"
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
    parser.add_argument("phase", choices=("retire-admin02-missed",))
    for arg in ("plan-fd", "admin-fd", "attestation-fd"):
        parser.add_argument(f"--{arg}", type=int, required=True)
    result = asyncio.run(execute(parser.parse_args()))
    print(result)
    return 0 if result in ("retired", "already_retired") else 1


if __name__ == "__main__":
    raise SystemExit(main())
