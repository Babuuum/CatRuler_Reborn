"""One-way ModelScope side effect from an explicitly sealed PG assignment."""

import asyncio
import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID, uuid4

import httpx
from sqlalchemy import text

from ..observation import (
    Method,
    Mode,
    Observer,
    Reason,
    Route,
    Signal,
    Stage,
    bind,
    bind_scope,
    emit,
    model_for,
    observed_transport,
    transport_mode,
)
from .expansion import _route
from .modelscope_resume import (
    _TASK_ID,
    SUBMIT_API_CONTRACT,
    RecordedTask,
    _bounded_body,
    _unique_pairs,
    resume_known_task,
)
from .text import MAX_RESPONSE, CredentialRouteError, _credential, _text_input


@dataclass(frozen=True)
class Dispatch:
    operation: UUID
    item: int
    owner: UUID
    epoch: int
    deadline: datetime
    window_id: str

    def valid(self):
        return (
            type(self.operation) is UUID
            and self.operation.int
            and type(self.owner) is UUID
            and self.owner.int
            and type(self.item) in (int,)
            and 0 <= self.item <= 1023
            and type(self.epoch) in (int,)
            and 0 < self.epoch < 2**31
            and type(self.deadline) is datetime
            and self.deadline.utcoffset() is not None
            and type(self.window_id) in (str,)
            and 0 < len(self.window_id) <= 128
        )


def _bind_dispatch_observation(obs, dispatch, route):
    """Project opaque identifiers only; never invoke domain validation or clocks."""
    try:
        if type(obs) is Observer and type(dispatch) is Dispatch:
            return bind_scope(
                bind(obs, mode=None), dispatch.operation, dispatch.epoch, route=route
            )
    except Exception:
        pass
    return None


def bound_payload(model, prompt):
    _text_input(prompt)
    body = json.dumps(
        {"model": model, "prompt": prompt},
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode()
    return body, hashlib.sha256(body).hexdigest()


class _BudgetDeniedError(Exception):
    """A deliberate transaction rollback; no job or hold was committed."""


class DurableSubmitStore:
    """Only trusted explicit composition may inject the isolated PostgreSQL engine."""

    def __init__(self, engine):
        self.engine = engine

    @staticmethod
    def _values(d, account, model, digest):
        return dict(
            operation=d.operation,
            item=d.item,
            owner=d.owner,
            epoch=d.epoch,
            deadline=d.deadline,
            window_id=d.window_id,
            account=account,
            model=model,
            payload_sha=digest,
        )

    async def _account(self, conn, values):
        return (
            (
                await conn.execute(
                    text(
                        """
            SELECT account FROM modelscope_durable.account_budget b
            WHERE account=:account AND window_id=:window_id
              AND starts_at<=clock_timestamp() AND ends_at>clock_timestamp() AND :deadline<=ends_at
              AND NOT EXISTS (
                 SELECT 1 FROM modelscope_durable.account_budget other
                 WHERE other.account=b.account AND other.window_id<>b.window_id
                   AND other.starts_at<b.ends_at AND other.ends_at>b.starts_at
              )
            FOR UPDATE
        """
                    ),
                    values,
                )
            ).scalar_one_or_none()
            is not None
        )

    async def _assignment(self, conn, values):
        return (
            (
                await conn.execute(
                    text(
                        """
            SELECT a.operation
            FROM modelscope_durable.assignment a
            JOIN modelscope_durable.budget b USING (account, model, window_id)
            WHERE a.operation=:operation AND a.item=:item AND a.owner=:owner
              AND a.epoch=:epoch AND a.deadline=:deadline AND a.deadline>clock_timestamp()
              AND a.account=:account AND a.model=:model AND a.window_id=:window_id
              AND a.payload_sha=:payload_sha AND a.action='image_generation'
              AND a.audience='private' AND a.egress_approved
              AND b.starts_at<=clock_timestamp() AND b.ends_at>clock_timestamp()
              AND a.deadline<=b.ends_at
              AND NOT EXISTS (
                 SELECT 1 FROM modelscope_durable.budget other
                 WHERE other.account=b.account AND other.model=b.model
                   AND other.window_id<>b.window_id AND other.starts_at<b.ends_at
                   AND other.ends_at>b.starts_at
              )
            FOR UPDATE OF a,b
        """
                    ),
                    values,
                )
            ).scalar_one_or_none()
            is not None
        )

    async def _profile(self, conn, v, ranked):
        available = (
            await conn.execute(
                text(
                    "SELECT to_regclass('modelscope_durable.ranked_operation') IS NOT NULL"
                )
            )
        ).scalar_one()
        if not available:
            return not ranked
        active = (
            await conn.execute(
                text(
                    """
            SELECT EXISTS(
                SELECT 1 FROM modelscope_durable.ranked_operation o
                WHERE o.operation=:operation
            ), EXISTS(
                SELECT 1 FROM modelscope_durable.ranked_operation o
                JOIN modelscope_durable.ranked_step s USING (operation)
                WHERE o.operation=:operation AND s.item=:item AND s.state='started'
                  AND o.owner=:owner AND o.epoch=:epoch AND o.account=:account
                  AND o.window_id=:window_id AND o.deadline=:deadline
                  AND o.deadline>clock_timestamp()
            )
        """
                ),
                v,
            )
        ).one()
        return active == (True, True) if ranked else active[0] is False

    async def reserve(self, d, account, model, digest, *, ranked=False):
        v = self._values(d, account, model, digest)
        ticket = uuid4()
        async with self.engine.begin() as conn:
            # Every sender locks the shared account before the model or slot.
            if (
                not await self._account(conn, v)
                or not await self._assignment(conn, v)
                or not await self._profile(conn, v, ranked)
            ):
                return None
            result = await conn.execute(
                text(
                    """
                INSERT INTO modelscope_durable.job(operation,item,ticket,state,account)
                VALUES (:operation,:item,:ticket,'reserved',:account)
                ON CONFLICT (operation,item) DO NOTHING RETURNING ticket
            """
                ),
                dict(v, ticket=ticket),
            )
            if result.scalar_one_or_none() is None:
                return None
            account_charge = await conn.execute(
                text(
                    """
                UPDATE modelscope_durable.account_budget SET held=held+1
                WHERE account=:account AND window_id=:window_id
                  AND held<capacity AND ends_at>clock_timestamp()
                RETURNING held
            """
                ),
                v,
            )
            if account_charge.scalar_one_or_none() is None:
                raise _BudgetDeniedError
            updated = await conn.execute(
                text(
                    """
                UPDATE modelscope_durable.budget SET held=held+1
                WHERE account=:account AND model=:model AND window_id=:window_id
                  AND held<capacity AND ends_at>clock_timestamp()
                RETURNING held
            """
                ),
                v,
            )
            if updated.scalar_one_or_none() is None:
                raise _BudgetDeniedError
        # Winning receipt exists in memory only after an acknowledged commit.
        return ticket

    async def handoff(self, d, account, model, digest, ticket, *, ranked=False):
        v = self._values(d, account, model, digest)
        async with self.engine.begin() as conn:
            # Every sender locks the shared account before the model or slot.
            if (
                not await self._account(conn, v)
                or not await self._assignment(conn, v)
                or not await self._profile(conn, v, ranked)
            ):
                return False
            result = await conn.execute(
                text(
                    """
                UPDATE modelscope_durable.job SET state='dispatching'
                WHERE operation=:operation AND item=:item AND ticket=:ticket
                  AND state='reserved' AND account=:account
                RETURNING ticket
            """
                ),
                dict(v, ticket=ticket),
            )
            accepted = result.scalar_one_or_none() is not None
        return accepted

    async def receipt(self, d, account, ticket, task_id):
        async with self.engine.begin() as conn:
            result = await conn.execute(
                text(
                    """
                UPDATE modelscope_durable.job SET state='accepted', task_id=:task_id
                WHERE operation=:operation AND item=:item AND ticket=:ticket
                  AND account=:account AND state='dispatching'
                RETURNING ticket
            """
                ),
                dict(
                    operation=d.operation,
                    item=d.item,
                    account=account,
                    ticket=ticket,
                    task_id=task_id,
                ),
            )
            accepted = result.scalar_one_or_none() is not None
        return accepted

    async def known(self, d, account, model, digest):
        v = self._values(d, account, model, digest)
        async with self.engine.begin() as conn:
            return (
                await conn.execute(
                    text(
                        """
                SELECT j.task_id FROM modelscope_durable.job j
                JOIN modelscope_durable.assignment a USING (operation, item)
                WHERE a.operation=:operation AND a.item=:item AND a.account=:account
                  AND a.model=:model AND a.payload_sha=:payload_sha
                  AND a.owner=:owner AND a.epoch=:epoch AND a.deadline=:deadline
                  AND a.window_id=:window_id AND j.account=a.account AND j.state='accepted'
            """
                    ),
                    v,
                )
            ).scalar_one_or_none()


async def _submit_wire(body, bearer, transport, *, fixture_ack=None, _obs=None):
    if fixture_ack is not None and type(transport) is not httpx.MockTransport:
        return None
    try:
        async with asyncio.timeout(35):
            async with (
                httpx.AsyncClient(
                    transport=observed_transport(
                        transport, _obs, Stage.SUBMIT, Method.POST
                    ),
                    timeout=httpx.Timeout(30, connect=5),
                    trust_env=False,
                    follow_redirects=False,
                ) as client,
                client.stream(
                    "POST",
                    SUBMIT_API_CONTRACT,
                    content=body,
                    headers={
                        "Content-Type": "application/json",
                        "Accept-Encoding": "identity",
                        "Authorization": f"Bearer {bearer}",
                        "X-ModelScope-Async-Mode": "true",
                    },
                ) as response,
            ):
                if (
                    not response.is_success
                    or response.headers.get("content-encoding", "identity").lower()
                    != "identity"
                ):
                    return None
                raw = await _bounded_body(
                    response, MAX_RESPONSE, exact_full_response=fixture_ack is not None
                )
                emit(_obs, Stage.SUBMIT, Signal.BODY_COMPLETE)
                ack = json.loads(raw, object_pairs_hook=_unique_pairs)
                if fixture_ack is not None:
                    model, digest = fixture_ack
                    if (
                        type(ack) not in (dict,)
                        or ack.keys() != {"task_id", "model", "request_sha", "ack_code"}
                        or ack.get("model") != model
                        or ack.get("request_sha") != digest
                        or ack.get("ack_code") != "fixture_accepted_exact_request"
                        or response.headers.get_list("content-type")
                        != ["application/json"]
                    ):
                        return None
                task = ack["task_id"]
                if type(task) in (str,) and _TASK_ID.fullmatch(task):
                    emit(_obs, Stage.SUBMIT, Signal.PARSED)
                    return task
                return None
    except Exception:
        return None


async def submit_once(
    prompt,
    model,
    account,
    dispatch,
    *,
    store=None,
    policy=None,
    audience="private",
    transport_factory=None,
    clock=lambda: datetime.now(UTC),
    _ranked=False,
    _fixture_ack_contract=False,
    _obs=None,
):
    """No automatic POST retry on any unknown/denied phase, including DB ACK loss."""
    # No approved authoritative real ACK contract; do not make a ranked POST.
    if _ranked is not True:
        _obs = _bind_dispatch_observation(_obs, dispatch, Route.MODELSCOPE_LEGACY)
    if _ranked is True and (
        _fixture_ack_contract is not True or transport_factory is None
    ):
        emit(
            bind(_obs, mode=Mode.PRE_WIRE_DENIED),
            Stage.ADMISSION,
            Signal.DENIED,
            reason=Reason.AUTHORITY,
        )
        raise CredentialRouteError("generation_not_authorized")
    try:
        route = _route("modelscope", model, account, policy, audience, "submit")
    except CredentialRouteError:
        emit(
            bind(_obs, mode=Mode.PRE_WIRE_DENIED),
            Stage.ADMISSION,
            Signal.DENIED,
            reason=Reason.AUTHORITY,
        )
        raise
    _obs = bind(_obs, model=model_for(model))
    if type(store) is not DurableSubmitStore:
        emit(
            bind(_obs, mode=Mode.PRE_WIRE_DENIED),
            Stage.ADMISSION,
            Signal.DENIED,
            reason=Reason.NO_WIRE,
        )
        raise CredentialRouteError("durable_submit_unavailable")
    if type(dispatch) is not Dispatch or not dispatch.valid():
        raise CredentialRouteError("generation_not_authorized")
    body, digest = bound_payload(model, prompt)
    bearer = None if _ranked is True else _credential(account.key, "invalid_api_token")
    stage = Stage.ADMISSION
    try:
        # Validate the selected transport before charging even a fixture budget.
        ranked_transport = transport_factory() if _ranked is True else None
        if _ranked is True and type(ranked_transport) is not httpx.MockTransport:
            return "reconcile_only"
        if _ranked is True:
            bearer = _credential(account.key, "invalid_api_token")
        stage = Stage.RESERVE
        if clock() >= dispatch.deadline:
            emit(
                bind(_obs, mode=Mode.PRE_WIRE_DENIED),
                stage,
                Signal.DENIED,
                reason=Reason.DEADLINE,
            )
            return "not_admitted"
        if _ranked is True:
            ticket = await store.reserve(
                dispatch, account.identity, model, digest, ranked=True
            )
        else:
            ticket = await store.reserve(dispatch, account.identity, model, digest)
        if ticket is None:
            emit(
                bind(_obs, mode=Mode.PRE_WIRE_DENIED),
                stage,
                Signal.DENIED,
                reason=Reason.NO_WIRE,
            )
            return "not_admitted"
        emit(_obs, stage, Signal.DURABLE_COMMIT_ACK)
        stage = Stage.HANDOFF
        policy.require(account, route, "handoff", audience)
        handoff = (
            await store.handoff(
                dispatch, account.identity, model, digest, ticket, ranked=True
            )
            if _ranked is True
            else await store.handoff(dispatch, account.identity, model, digest, ticket)
        )
        if not handoff:
            emit(_obs, stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
            return "reconcile_only"
        emit(_obs, stage, Signal.DURABLE_COMMIT_ACK)
        policy.require(account, route, "wire", audience)
        if clock() >= dispatch.deadline:
            return "reconcile_only"
        transport = (
            ranked_transport
            if _ranked is True
            else (
                transport_factory()
                if transport_factory
                else httpx.AsyncHTTPTransport(retries=0, trust_env=False, verify=True)
            )
        )
        _obs = bind(_obs, mode=transport_mode(transport))
        stage = Stage.SUBMIT
        task = await _submit_wire(
            body,
            bearer,
            transport,
            fixture_ack=(model, digest) if _ranked is True else None,
            _obs=_obs,
        )
        if task is None:
            emit(_obs, stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
            return "reconcile_only"
        stage = Stage.RECEIPT
        if not await store.receipt(dispatch, account.identity, ticket, task):
            emit(_obs, stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
            return "reconcile_only"
        emit(_obs, stage, Signal.DURABLE_COMMIT_ACK)
        return "accepted"
    except _BudgetDeniedError:
        emit(
            bind(_obs, mode=Mode.PRE_WIRE_DENIED),
            Stage.RESERVE,
            Signal.DENIED,
            reason=Reason.NO_WIRE,
        )
        return "not_admitted"
    except Exception:
        # Even if the DB commit succeeded, an unacknowledged caller no longer
        # has authorization to dispatch. The immutable job prevents replay.
        emit(_obs, stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
        return "reconcile_only"


async def resume_persisted(
    job,
    prompt,
    model,
    account,
    *,
    store=None,
    policy=None,
    audience="private",
    approved_hosts=frozenset(),
    transport_factory=None,
    _obs=None,
):
    """Reuse only an acknowledged, exact durable receipt; never creates a job."""
    _route("modelscope", model, account, policy, audience, "poll")
    if (
        type(store) is not DurableSubmitStore
        or type(job) is not Dispatch
        or not job.valid()
    ):
        raise CredentialRouteError("no_authoritative_task")
    _obs = bind_scope(
        bind(_obs, mode=None),
        job.operation,
        job.epoch,
        route=Route.MODELSCOPE_LEGACY,
        model=model_for(model),
    )
    _, digest = bound_payload(model, prompt)
    try:
        task = await store.known(job, account.identity, model, digest)
    except Exception:
        raise CredentialRouteError("no_authoritative_task") from None
    if type(task) not in (str,) or not _TASK_ID.fullmatch(task):
        emit(_obs, Stage.POLL, Signal.DENIED, reason=Reason.AUTHORITY)
        raise CredentialRouteError("no_authoritative_task")
    emit(_obs, Stage.RECEIPT, Signal.KNOWN_DURABLE_RECEIPT)
    return await resume_known_task(
        model,
        account,
        job.operation,
        policy=policy,
        audience=audience,
        load_record=lambda _: RecordedTask(account.identity, model, task),
        approved_hosts=approved_hosts,
        transport_factory=transport_factory,
        _obs=_obs,
    )
