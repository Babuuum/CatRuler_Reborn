"""Private child-bound authority exchange for marked stock preparation."""

import asyncio
import json
import re
import socket
import struct
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import text

from app.services.cloudflare_billing_evidence import (
    BillingFreeProof,
    SubscriptionEvidence,
)

from .domain import digest
from .generation_adapter import Recipe
from .prep_worker import check
from .stock_repository import change, row
from .stock_timing import CLAIM_WINDOW, cutoff

PHASES = ("claim", "bootstrap", "reserve", "wire")
MAX_PACKET = 4096
IPC_TIMEOUT = 15
_PROFILE = "cloudflare-direct-workers-ai/catruler-stock-v1"


def _datetime(value):
    parsed = datetime.fromisoformat(value)
    check(parsed.utcoffset() == timedelta(0))
    return parsed


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("ascii")


def request_settings(spec):
    recipe = Recipe.from_due(spec.generation_account, spec.due, caption_version=2)
    return [recipe.item(0)[:3], recipe.item(1)[:3], 160, False, "recipe-seeded"]


def request_profile(spec):
    return digest(
        canonical([_PROFILE, spec.identity_source_tree, *request_settings(spec)])
    )


def cost_contract(spec, units, caption_cost, image_cost):
    return digest(
        canonical([_PROFILE, *request_settings(spec), units, caption_cost, image_cost])
    )


@dataclass(frozen=True)
class StockPermit:
    phase: str
    owner: UUID | None
    attempt: UUID | None
    grant: str
    day: date
    until: datetime


class StockAuthorityClient:
    def __init__(self, sock, spec):
        self.socket = sock
        self.spec = spec
        check(
            sock.family == socket.AF_UNIX
            and sock.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE)
            == socket.SOCK_SEQPACKET
            and sock.getsockname() == sock.getpeername() == ""
        )
        sock.setblocking(False)
        self._lock = asyncio.Lock()
        self.proof = None
        self.failed = False

    async def current_stock_authority(self, phase, owner=None, attempt=None, run=None):
        request = dict(
            plan=self.spec.plan_hash(),
            occurrence=str(self.spec.occurrence),
            challenge=str(uuid4()),
            phase=phase,
            owner=str(owner) if owner else None,
            attempt=str(attempt) if attempt else None,
            run=str(run) if run else None,
        )
        async with self._lock:
            check(not self.failed)
            try:
                async with asyncio.timeout(IPC_TIMEOUT):
                    loop = asyncio.get_running_loop()
                    await loop.sock_sendall(self.socket, canonical(request))
                    raw = await loop.sock_recv(self.socket, MAX_PACKET + 1)
                response = json.loads(raw)
                check(
                    len(raw) <= MAX_PACKET
                    and canonical(response) == raw
                    and set(response)
                    == {"request", "grant", "day", "until", "observed", "expires"}
                    and response["request"] == request
                    and isinstance(response["grant"], str)
                    and re.fullmatch(r"[a-f0-9]{64}", response["grant"]) is not None
                )
                until = _datetime(response["until"])
                day = date.fromisoformat(response["day"])
                now = datetime.now(UTC)
                check(now < until and day == now.date())
                if phase != "claim":
                    proof = BillingFreeProof(
                        self.spec.generation_account,
                        self.spec.plan_hash(),
                        _datetime(response["observed"]),
                        _datetime(response["expires"]),
                    )
                    check(
                        proof.current(
                            self.spec.generation_account, self.spec.plan_hash(), now
                        )
                        and until <= proof.expires
                    )
                    self.proof = proof
                return StockPermit(phase, owner, attempt, response["grant"], day, until)
            except BaseException:
                self.failed = True
                self.proof = None
                raise

    async def cached_billing(self):
        return None if self.failed else self.proof


def grant_fields(spec, scope):
    expected = dict(
        plan=spec.plan_hash(),
        occurrence=str(spec.occurrence),
        source_tree=spec.identity_source_tree,
        image=spec.image,
        provider="cloudflare",
        account=spec.generation_account,
        route=_PROFILE,
        profile=request_profile(spec),
        phases=list(PHASES),
        pool=scope.pool,
        day=scope.utc_day.isoformat(),
        units=scope.units,
        allocation=scope.allocation_digest,
        coverage=scope.coverage,
        balance=scope.balance,
        image_cost=scope.image_cost,
        caption_cost=scope.caption_cost,
        observed=scope.observed_at.isoformat(),
        allocation_expires=scope.allocation_expires.isoformat(),
        expires=scope.grant_expires.isoformat(),
        billing_reads=4,
    )
    if getattr(scope, "regrant_digest", None) is not None:
        expected.update(
            version=3,
            operation_id=str(scope.operation_id),
            base=scope.base_digest,
            regrant=scope.regrant_digest,
            proof=scope.proof_digest,
            opening_spent=scope.opening_spent,
            absolute_ceiling=scope.absolute_ceiling,
            evidence=scope.evidence_digest,
            cost_contract=cost_contract(
                spec, scope.units, scope.caption_cost, scope.image_cost
            ),
        )
    elif getattr(scope, "operation_id", None) is not None:
        expected.update(
            version=2,
            operation_id=str(scope.operation_id),
            base=scope.base_digest,
            continuation=scope.continuation_digest,
            evidence=scope.evidence_digest,
            cost_contract=cost_contract(
                spec, scope.units, scope.caption_cost, scope.image_cost
            ),
        )
    return expected


def validate_grant(spec, grant, scope, now):
    expected = grant_fields(spec, scope)
    if "version" in expected:
        check(
            scope.cost_digest == expected["cost_contract"]
            and (
                scope.regrant_digest
                if expected["version"] == 3
                else scope.continuation_digest
            )
            == scope.allocation_digest
            and (
                expected["version"] != 3
                or (
                    scope.regrant_digest != scope.base_digest
                    and 0
                    <= scope.opening_spent
                    <= scope.spent
                    <= scope.absolute_ceiling
                    <= scope.balance
                    and scope.absolute_ceiling - scope.opening_spent >= 2410
                )
            )
            and scope.observed_at
            <= now
            < scope.grant_expires
            <= min(scope.allocation_expires, spec.deadline)
            and now.date() == scope.utc_day
        )
    check(
        canonical(grant) == canonical(expected)
        and scope.profile == expected["profile"]
        and digest(canonical(grant)) == scope.grant_digest
        and now < scope.grant_expires
    )
    return scope.grant_digest


class StockAuthority:
    def __init__(
        self,
        repository,
        *,
        mode,
        ticket,
        check_host,
        read_secret,
        evidence=SubscriptionEvidence,
    ):
        self.repo = repository
        self.spec = repository.spec
        self.mode, self.ticket = mode, ticket
        self.check_host, self.read_secret = check_host, read_secret
        self.evidence = evidence
        self.proof = None
        self.failed = False
        self.challenges = set()
        self._lock = asyncio.Lock()

    async def state(self, conn, phase, owner, attempt, run, *, locked=False):
        scope, now = await self.repo.bound(conn, locked=locked)
        check(abs(datetime.now(UTC) - now) <= timedelta(seconds=5))
        if phase == "claim":
            check(
                self.mode == "prepare-claim"
                and owner is attempt is run is None
                and scope.claim is None
                and scope.state == "pending"
                and self.spec.prepare_at
                <= now
                < self.spec.prepare_at + timedelta(seconds=CLAIM_WINDOW)
            )
        else:
            check(
                self.mode == "prepare-run"
                and self.ticket.matches(self.spec)
                and owner == self.ticket.owner
                and self.ticket.day == scope.utc_day
            )
            self.repo.current(scope, now, owner, run)
            if phase == "bootstrap":
                check(
                    attempt is None
                    and run is None
                    and scope.run is None
                    and not scope.prepare_started
                )
            else:
                check(attempt is not None and run is not None)
                record = await row(
                    conn,
                    """
                    SELECT fate FROM publication_f6.stock_attempt
                    WHERE (target,due,claim,run,attempt)=(:target,:due,:owner,:run,:attempt)
                """,
                    self.repo.key | dict(owner=owner, run=run, attempt=attempt),
                )
                check(
                    record is None
                    if phase == "reserve"
                    else record is not None and record.fate == "reserved"
                )
        return scope, now

    async def billing(self, owner, grant, phase, attempt, run):
        if self.proof is not None and self.proof.current(
            self.spec.generation_account, self.spec.plan_hash(), datetime.now(UTC)
        ):
            return self.proof
        p = self.repo.key | dict(owner=owner)
        latest_start = self.spec.prepare_at + timedelta(seconds=960)
        self.failed = True  # A probe with any missing ACK permanently closes this run.
        async with self.repo.engine.begin() as conn:
            current, now = await self.state(
                conn, phase, owner, attempt, run, locked=True
            )
            validate_grant(self.spec, grant, current, now)
            check(now < latest_start)
            prior = await row(
                conn,
                """
                SELECT count(*) AS used,count(expires_at) AS verified
                FROM publication_f6.stock_probe WHERE (target,due,claim)=(:target,:due,:owner)
            """,
                p,
            )
            check(prior.used == prior.verified and prior.used < 4)
            p |= dict(number=prior.used + 1, now=now)
            await change(
                conn,
                """
                INSERT INTO publication_f6.stock_probe(target,due,claim,probe_no,consumed_at)
                VALUES(:target,:due,:owner,:number,:now)
            """,
                p,
            )

        async def admit():
            latest = self.check_host()
            async with self.repo.engine.connect() as conn:
                current, now = await self.state(conn, phase, owner, attempt, run)
            validate_grant(self.spec, latest, current, now)
            check(max(now, datetime.now(UTC)) < latest_start)
            return min(
                latest_start,
                current.grant_expires,
                current.allocation_expires,
                cutoff(self.spec, "worker"),
            )

        evidence = self.evidence(
            self.spec.generation_account, self.spec.plan_hash(), admit, self.read_secret
        )
        proof = await evidence.get()
        async with self.repo.engine.begin() as conn:
            await conn.execute(text("SET LOCAL synchronous_commit=on"))
            await change(
                conn,
                """
                UPDATE publication_f6.stock_probe SET finished_at=clock_timestamp(),
                    observed_at=:observed,expires_at=:expires
                WHERE (target,due,claim,probe_no)=(:target,:due,:owner,:number) AND finished_at IS NULL
            """,
                p
                | dict(
                    observed=proof.observed if proof else None,
                    expires=proof.expires if proof else None,
                ),
            )
        check(proof is not None)
        self.proof = proof
        self.failed = False
        return proof

    async def issue(self, request):
        async with self._lock:
            check(
                not self.failed
                and len(self.challenges) < 64
                and set(request)
                == {
                    "plan",
                    "occurrence",
                    "challenge",
                    "phase",
                    "owner",
                    "attempt",
                    "run",
                }
            )
            challenge = UUID(request["challenge"])
            check(
                challenge.int
                and challenge not in self.challenges
                and request["plan"] == self.spec.plan_hash()
                and request["occurrence"] == str(self.spec.occurrence)
                and request["phase"] in PHASES
            )
            self.challenges.add(challenge)
            phase = request["phase"]
            owner, attempt, run = (
                UUID(request[k]) if request[k] else None
                for k in ("owner", "attempt", "run")
            )
            grant = self.check_host()
            async with self.repo.engine.connect() as conn:
                scope, now = await self.state(conn, phase, owner, attempt, run)
            identity = validate_grant(self.spec, grant, scope, now)
            proof = None
            if phase != "claim":
                proof = await self.billing(owner, grant, phase, attempt, run)
                # Revalidate live process, lock, host, stop, grant and PG after a possible GET.
                grant = self.check_host()
                async with self.repo.engine.connect() as conn:
                    scope, now = await self.state(conn, phase, owner, attempt, run)
                check(validate_grant(self.spec, grant, scope, now) == identity)
                check(
                    proof.current(
                        self.spec.generation_account, self.spec.plan_hash(), now
                    )
                )
            until = min(
                now + timedelta(seconds=5),
                scope.grant_expires,
                scope.allocation_expires,
                proof.expires if proof else cutoff(self.spec, "worker"),
            )
            return dict(
                request=request,
                grant=identity,
                day=scope.utc_day.isoformat(),
                until=until.isoformat(),
                observed=proof.observed.isoformat() if proof else None,
                expires=proof.expires.isoformat() if proof else None,
            )


async def serve_stock_authority(sock, credentials, authority, stopped):
    size = struct.calcsize("3i")
    while not stopped():
        try:
            raw, ancillary, flags, _ = sock.recvmsg(MAX_PACKET, socket.CMSG_SPACE(size))
        except TimeoutError:
            continue
        if not raw:
            return
        try:
            check(not flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC))
            check(
                len(ancillary) == 1
                and ancillary[0][:2] == (socket.SOL_SOCKET, socket.SCM_CREDENTIALS)
                and struct.unpack("3i", ancillary[0][2]) == credentials
            )
            request = json.loads(raw)
            check(canonical(request) == raw)
            response = canonical(await authority.issue(request))
            check(sock.send(response) == len(response))
        except Exception:
            return
