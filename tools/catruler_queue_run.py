"""One explicitly provisioned occurrence. Default never opens a spec, DB or role."""

import argparse
import asyncio
import json
import os
import socket
from datetime import UTC, datetime
from time import monotonic_ns
from uuid import UUID, uuid4

from app.core.services.posters.vk_logging import queue_child_no_io
from app.publication_queue.admin_prep import AdminEnvelope
from app.publication_queue.admin_prep_ticket import (
    read_admin_prep_ticket,
    send_admin_prep_ticket,
)
from app.publication_queue.child_protocol import (
    exit_code,
    read_prep_ticket,
    send_prep_ticket,
)
from app.publication_queue.deployment_resolver import (
    RESOLVER,
    read_protected_fd,
    resolve_runtime,
)
from app.publication_queue.expiry import reconcile
from app.publication_queue.runtime import DERIVATIVE_FIELDS, Runtime, RuntimeSpec
from app.publication_queue.stock_ticket import MARKER, read_stock_ticket
from app.publication_queue.stock_timing import remaining as stock_remaining
from app.publication_queue.vk_diagnostics import Collector, capsule, collect

_MAX_SPEC = 8192


def _pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate spec field")
    return result


def read_spec(fd):
    raw = read_protected_fd(fd, _MAX_SPEC)
    return parse_spec(json.loads(raw, object_pairs_hook=_pairs))


def parse_spec(fields):
    fields = dict(fields)
    expected = set(RuntimeSpec.__dataclass_fields__) - {
        "stock_version",
        "photo_album_id",
    }
    album_present = "photo_album_id" in fields
    album = fields.pop("photo_album_id", None)
    if album_present and (type(album) not in (int,) or not 0 < album < 2**63):
        raise ValueError("invalid album ID")
    marker = fields.pop("stock_version", None)
    if marker is not None and marker != MARKER:
        raise ValueError("invalid stock marker")
    identity = {"identity_policy_version", "identity_source_tree"}
    core = expected - identity - DERIVATIVE_FIELDS
    if set(fields) not in (core, core | identity, core | DERIVATIVE_FIELDS, expected):
        raise ValueError("incomplete spec")
    if DERIVATIVE_FIELDS <= fields.keys():
        values = [fields[name] for name in DERIVATIVE_FIELDS]
        if any(value is None for value in values) and not all(
            value is None for value in values
        ):
            raise ValueError("incomplete derivative spec")
        if all(value is not None for value in values):
            for field in ("derivative_request_id", "derivative_approval_id"):
                fields[field] = UUID(fields[field])
    for field in ("owner", "channel", "occurrence"):
        fields[field] = UUID(fields[field])
    for field in ("due", "deadline"):
        fields[field] = datetime.fromisoformat(fields[field])
    spec = RuntimeSpec(**fields, stock_version=marker, photo_album_id=album)
    if not spec.derivative_valid() or (
        (marker is not None or album_present) and not spec.valid()
    ):
        raise ValueError("invalid derivative spec")
    return spec


def _diagnostic_sender(args):
    fd = getattr(args, "vk_diagnostic_fd", None)
    reserved = (
        args.spec_fd,
        args.provision_fd,
        args.claim_fd,
        getattr(args, "admin_fd", None),
    )
    if args.mode != "run-once" or type(fd) not in (str, int):
        return None
    try:
        fd = int(fd)
        if fd <= 2 or fd in reserved:
            return None
        duplicate = os.dup(fd)
        try:
            sender = socket.socket(fileno=duplicate)
        except OSError:
            os.close(duplicate)
            return None
        with sender:
            if (
                sender.family != socket.AF_UNIX
                or sender.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE)
                != socket.SOCK_DGRAM
                or sender.getsockname() != ""
                or sender.getpeername() != ""
                or os.get_blocking(fd)
            ):
                return None
            os.set_inheritable(fd, False)
            invocation = UUID(getattr(args, "vk_diagnostic_invocation", None))
            if invocation.int:
                return sender.dup(), invocation
    except (OSError, ValueError, TypeError, AttributeError, OverflowError):
        pass
    return None


def _diagnostic_parent_until(hint):
    """Absolute same-host monotonic value; never extends a stock deadline."""
    try:
        if (
            type(hint) not in (str,)
            or not 1 <= len(hint) <= 20
            or not hint.isascii()
            or not hint.isdecimal()
        ):
            return None
        loop_now = asyncio.get_running_loop().time()
        remaining = int(hint) - monotonic_ns()
        if not 0 < remaining <= 135_000_000_000:
            return None
        return loop_now + remaining / 1e9
    except Exception:
        return None


async def execute(args):
    if args.mode is None:
        return "disabled"
    if (
        args.spec_fd is None
        or args.provision_fd is None
        or args.resolver not in (None, RESOLVER)
        or not 1 <= args.ticks <= 20
        or (args.mode != "tick" and args.ticks != 1)
    ):
        return "not_admitted"
    runtime = None
    stock_socket = None
    diagnostics = sender = None
    diagnostic_ready = False
    try:
        # Preserve stock protected-FD diagnostic housekeeping even on an
        # invalid descriptor; no runtime/role resolver is touched until parsed.
        handoff = _diagnostic_sender(args)
        if handoff is not None:
            sender, invocation = handoff
        spec = read_spec(args.spec_fd)
        if not spec.stock():
            return "not_admitted"
        if args.mode == "auth-preflight" and (
            not spec.marked_stock()
            or args.claim_fd is not None
            or getattr(args, "admin_fd", None) is not None
            or getattr(args, "stock_authority_fd", None) is not None
        ):
            return "not_admitted"
        claim_fd = args.claim_fd
        admin_fd = getattr(args, "admin_fd", None)
        admin = None
        if admin_fd is not None:
            if (
                type(admin_fd) not in (int,)
                or admin_fd <= 2
                or admin_fd in (args.spec_fd, args.provision_fd, claim_fd)
                or args.mode
                not in (
                    "prepare-preflight",
                    "prepare-ready-proof",
                    "recovered-ready-proof",
                    "prepare-claim",
                    "prepare-verify",
                    "prepare-run",
                    "run-once",
                )
            ):
                return "not_admitted"
            admin = AdminEnvelope.parse(read_protected_fd(admin_fd, 1024))
            if not admin.matches(spec):
                return "not_admitted"
        claim_mode = args.mode in ("prepare-claim", "prepare-verify", "prepare-run")
        if (
            claim_mode
            and not (
                type(claim_fd) in (int,)
                and claim_fd > 2
                and claim_fd not in (args.spec_fd, args.provision_fd)
            )
        ) or (not claim_mode and claim_fd is not None):
            return "not_admitted"
        if (
            type(spec) is not RuntimeSpec
            or not spec.valid()
            or spec.entry_source != RESOLVER
        ):
            return "not_admitted"
        if (
            args.mode in ("run-once", "tick")
            and datetime.now(spec.due.tzinfo) < spec.due
        ):
            return "standby"
        stock_client = None
        stock_fd = getattr(args, "stock_authority_fd", None)
        stock_effect = spec.marked_stock() and args.mode in (
            "prepare-claim",
            "prepare-run",
        )
        if stock_effect:
            if (
                admin is not None
                or type(stock_fd) not in (int,)
                or stock_fd <= 2
                or stock_fd in (args.spec_fd, args.provision_fd, claim_fd, admin_fd)
            ):
                return "not_admitted"
            from app.publication_queue.stock_authority import StockAuthorityClient

            stock_socket = socket.socket(fileno=os.dup(stock_fd))
            stock_client = StockAuthorityClient(stock_socket, spec)
        elif stock_fd is not None:
            return "not_admitted"
        ticket = None
        if args.mode in ("prepare-verify", "prepare-run"):
            with socket.socket(fileno=os.dup(claim_fd)) as claim_socket:
                ticket = (
                    read_stock_ticket
                    if spec.marked_stock()
                    else (read_prep_ticket if admin is None else read_admin_prep_ticket)
                )(claim_socket)
            if ticket.plan != spec.plan_hash() or ticket.owner is None:
                return "prep_unresolved"
        if args.mode == "expiry-reconcile":
            async with asyncio.timeout(8):
                raw = json.loads(
                    read_protected_fd(args.provision_fd, 8192), object_pairs_hook=_pairs
                )
                return await reconcile(spec, raw)
        async with asyncio.timeout(5):
            runtime = await resolve_runtime(
                spec,
                args.provision_fd,
                **({"stock_authority": stock_client} if stock_effect else {}),
                **({"auth_preflight": True} if args.mode == "auth-preflight" else {}),
                preflight=args.mode
                in (
                    "preflight",
                    "prepare-preflight",
                    "prepare-ready-proof",
                    "recovered-ready-proof",
                    "prepare-claim",
                    "prepare-verify",
                    "publication-proof",
                ),
            )
        if type(runtime) is not Runtime or runtime.spec != spec:
            return "not_admitted"
        if admin is not None:
            runtime.bind_admin_prep(admin)
        if args.mode == "auth-preflight":
            return await runtime.auth_preflight()
        if args.mode == "recovered-ready-proof":
            return await runtime.recovered_ready_proof()
        if args.mode == "preflight":
            return await runtime.preflight()
        if args.mode == "prepare-preflight":
            return await runtime.preparation_preflight()
        if args.mode == "prepare-ready-proof":
            return await runtime.preparation_ready_proof()
        if args.mode == "prepare-claim":
            with socket.socket(fileno=os.dup(claim_fd)) as claim_socket:
                if claim_socket.family != socket.AF_UNIX or (
                    claim_socket.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE)
                    != socket.SOCK_SEQPACKET
                ):
                    return "not_admitted"
                status, ticket = await runtime.prepare_claim()
                if ticket is not None:
                    (send_prep_ticket if admin is None else send_admin_prep_ticket)(
                        claim_socket, ticket
                    )
                return status
        if args.mode == "prepare-verify":
            return await runtime.verify_prepare_claim(ticket)
        if args.mode == "prepare-run":
            if spec.identity_policy_version == 1:
                runtime.bind_diagnostic_run(uuid4())
            if spec.marked_stock():
                async with asyncio.timeout(
                    stock_remaining(spec, "child", datetime.now(UTC))
                ):
                    return await runtime.prepare_from_claim(ticket)
            return await runtime.prepare_from_claim(ticket)
        if args.mode == "publication-proof":
            return await runtime.publication_proof()
        try:
            diagnostic_run = invocation if sender is not None else uuid4()
            diagnostics = Collector(
                spec.target, spec.due, spec.occurrence, diagnostic_run
            )
        except Exception:
            diagnostics = None
        status = "standby"
        async with asyncio.timeout(135) as outer:
            try:
                if diagnostics is not None:
                    parent_until = _diagnostic_parent_until(
                        getattr(args, "vk_diagnostic_parent_deadline_ns", None)
                    )
                    runtime.bind_diagnostic_run(
                        diagnostic_run,
                        outer_deadline=(
                            min(parent_until, outer.when())
                            if parent_until is not None
                            else None
                        ),
                    )
            except Exception:
                pass
            for turn in range(args.ticks):
                with collect(diagnostics):
                    status = await runtime.publish_once()
                if status not in ("standby", "ready", "idle"):
                    break
                if turn + 1 < args.ticks:
                    await asyncio.sleep(1)
        diagnostic_ready = exit_code(args.mode, status) is not None
        return status
    except Exception:
        return "not_admitted"
    finally:
        try:
            if type(runtime) is Runtime:
                try:
                    await runtime.aclose()
                except Exception:
                    diagnostic_ready = False
            else:
                diagnostic_ready = False
        except BaseException:
            diagnostic_ready = False
            raise
        finally:
            if stock_socket is not None:
                stock_socket.close()
            if sender is not None:
                try:
                    with sender:
                        if diagnostic_ready and diagnostics is not None:
                            packet = capsule(diagnostics)
                            if packet:
                                sender.send(
                                    packet, socket.MSG_DONTWAIT | socket.MSG_NOSIGNAL
                                )
                except Exception:
                    pass


def parse(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "mode",
        choices=(
            "auth-preflight",
            "preflight",
            "prepare-preflight",
            "prepare-ready-proof",
            "recovered-ready-proof",
            "prepare-claim",
            "prepare-verify",
            "prepare-run",
            "publication-proof",
            "expiry-reconcile",
            "run-once",
            "tick",
        ),
        nargs="?",
    )
    parser.add_argument("--spec-fd", type=int)
    parser.add_argument("--provision-fd", type=int)
    parser.add_argument("--resolver")
    parser.add_argument("--claim-fd", type=int)
    parser.add_argument("--stock-authority-fd", type=int)
    parser.add_argument("--admin-fd", type=int)
    parser.add_argument("--vk-diagnostic-fd", nargs="?")
    parser.add_argument("--vk-diagnostic-invocation", nargs="?")
    parser.add_argument("--vk-diagnostic-parent-deadline-ns", nargs="?")
    parser.add_argument("--ticks", type=int, default=1)
    return parser.parse_args(argv)


def main(argv=None):
    # The supervisor expects exactly one bounded token on stdout. Enter
    # the child-only no-IO scope before parse/provision/execution; queue
    # receipts retain the authoritative operation stages.
    with queue_child_no_io():
        args = parse(argv)
        status = asyncio.run(execute(args))
        code = exit_code(args.mode, status)
        if code is None:
            status, code = "not_admitted", 1
        print(status)
        return code


if __name__ == "__main__":
    raise SystemExit(main())
