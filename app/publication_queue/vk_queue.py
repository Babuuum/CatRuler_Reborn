"""One non-reclaimable VK run per sealed F6 appointment, offline only."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import text

from .domain import Evidence, Material, digest, utc
from .repository import _PREDECESSOR, Queue
from .vk_contract import (
    Attempt,
    Committed,
    Intent,
    KnownPost,
    Outcome,
    PhotoRef,
    Reason,
    Result,
    Saved,
    Stage,
    StageResult,
    Wire,
    positive,
)


@dataclass(frozen=True)
class Lease:
    target: str
    due: datetime
    owner: UUID
    epoch: int
    until: datetime
    attempt: Attempt


class BlockedError(Exception):
    """Rollback the entire transition, including any previous-stage CAS."""


def require(condition):
    if not condition:
        raise BlockedError


async def execute(conn, sql, **params):
    return await conn.execute(text(sql), params)


_SLOT = "target=:target AND due=:due"


class VKQueue(Queue):
    def __init__(self, engine, evidence, *, admin_send=None):
        super().__init__(engine)
        self.evidence = evidence
        self._admin_send = admin_send

    async def _lock(self, conn, e: Evidence, due, state):
        require(type(e) is Evidence and positive(e.epoch) and positive(e.group_id))
        require(await self._gate(conn, e, await self._now(conn)) is not None)
        row = (
            await execute(
                conn,
                f"""
            SELECT a.* FROM publication_f6.appointment a
            WHERE a.target=:target AND a.due=:due AND a.epoch=:epoch
              AND a.wall_group_id=:group AND a.state=:state AND a.prepare_started
              AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL
              AND {_PREDECESSOR} FOR UPDATE OF a
            """,
                target=e.target,
                due=due,
                epoch=e.epoch,
                group=e.group_id,
                state=state,
            )
        ).one_or_none()
        require(row is not None)
        require(state != "ready" or row.lease_until is None)
        now = await self._now(conn)
        require(row.due <= now < min(row.deadline, utc(e.expires)))
        require(row.dispatch_started == (state in ("intent", "accepted")))
        require((row.post_id is not None) == (state == "accepted"))
        return row, now

    async def claim(self, due):
        e = await self.evidence()
        try:
            async with self.engine.begin() as conn:
                row, now = await self._lock(conn, e, due, "ready")
                material = Material(tuple(row.frames), row.caption)
                attempt = Attempt(uuid4(), e.group_id, material)
                require(tuple(row.frame_hashes) == material.hashes())
                until = min(now + timedelta(seconds=120), row.deadline)
                lease = Lease(e.target, row.due, uuid4(), e.epoch, until, attempt)
                if self._admin_send is not None:
                    require(await self._admin_send(conn, lease.owner))
                p = dict(target=e.target, due=row.due, owner=lease.owner, until=until)
                await execute(
                    conn,
                    f"""UPDATE publication_f6.appointment
                    SET state='uploading',owner=:owner,lease_until=:until WHERE {_SLOT}""",
                    **p,
                )
                await execute(
                    conn,
                    """INSERT INTO publication_f6.vk_run
                    (target,due,owner,lease_until,epoch,attempt,group_id,caption_hash)
                    VALUES (:target,:due,:owner,:until,:epoch,:key,:group,:caption)""",
                    **p,
                    epoch=e.epoch,
                    key=attempt.key,
                    group=e.group_id,
                    caption=digest(row.caption.encode()),
                )
                await execute(
                    conn,
                    f"""INSERT INTO publication_f6.vk_item(target,due,ordinal,frame_hash)
                    SELECT target,due,n,frame_hashes[n] FROM publication_f6.appointment
                    CROSS JOIN generate_series(1,4) n WHERE {_SLOT}""",
                    **p,
                )
                await self._event(conn, e.target, row.due, now, "uploading")
            return lease
        except (BlockedError, ValueError):
            return None

    async def _bound(self, conn, e, due, state, expected=None):
        row, _ = await self._lock(conn, e, due, state)
        p = dict(target=e.target, due=due)
        run = (
            await execute(
                conn, f"SELECT * FROM publication_f6.vk_run WHERE {_SLOT}", **p
            )
        ).one_or_none()
        require(run is not None)
        attempt = Attempt(
            UUID(str(run.attempt)),
            run.group_id,
            Material(tuple(row.frames), row.caption),
        )
        lease = Lease(e.target, row.due, run.owner, run.epoch, run.lease_until, attempt)
        require(expected is None or expected == lease)
        require(
            (row.owner, row.epoch, row.wall_group_id, row.lease_until)
            == (run.owner, run.epoch, run.group_id, run.lease_until)
        )
        require(run.caption_hash == digest(row.caption.encode()))
        items = (
            await execute(
                conn,
                f"""SELECT * FROM publication_f6.vk_item
            WHERE {_SLOT} ORDER BY ordinal FOR UPDATE""",
                **p,
            )
        ).all()
        require(
            tuple(i.frame_hash for i in items)
            == tuple(row.frame_hashes)
            == attempt.material.hashes()
        )
        refs = tuple(PhotoRef(i.photo_owner, i.photo_id) for i in items if i.saved)
        require(all(i.saved == (i.ordinal <= len(refs)) for i in items))
        now = await self._now(conn)
        require(now < min(row.deadline, utc(e.expires)))
        if state != "accepted":
            require(now < lease.until)
        return lease, refs, row.post_id, now

    async def _close(self, conn, lease, intent, result, now, post=None):
        grant = None
        outcome = result.outcome
        started = result.wire is Wire.STARTED
        if intent.stage == "temp":
            if result.stage is Stage.GRANT:
                grant = outcome
                outcome = Outcome.NOT_SENT
                started = False
            else:
                require(result.stage is Stage.TEMP)
                grant = Outcome.OK
        changed = await execute(
            conn,
            f"""UPDATE publication_f6.vk_intent
            SET finished_at=:now,outcome=:outcome,grant_outcome=:grant,wire_started=:started,post_id=:post
            WHERE {_SLOT} AND attempt=:key AND owner=:owner AND epoch=:epoch
              AND stage=:stage AND ordinal=:ordinal AND seq=:seq AND finished_at IS NULL""",
            target=lease.target,
            due=lease.due,
            key=lease.attempt.key,
            owner=lease.owner,
            epoch=lease.epoch,
            stage=intent.stage,
            ordinal=intent.ordinal or 0,
            seq=intent.number,
            now=now,
            outcome=outcome.value,
            grant=grant.value if grant else None,
            started=started,
            post=post,
        )
        require(changed.rowcount == 1)

    async def reserve(self, lease: Lease, request: Intent, previous: Intent | None):
        """Close a successful/retryable temp and reserve its successor atomically."""
        require(type(request) is Intent and request.attempt is lease.attempt)
        require(positive(request.number) and request.number <= 3)
        e = await self.evidence()
        async with self.engine.begin() as conn:
            _, refs, _, now = await self._bound(conn, e, lease.due, "uploading", lease)
            p = dict(target=lease.target, due=lease.due)
            if request.stage == "wall":
                require(
                    previous is None
                    and request == Intent(lease.attempt, "wall", refs=refs)
                    and len(refs) == 4
                )
                # This fence means possible dispatch, never observed transport.
                await execute(
                    conn,
                    f"""UPDATE publication_f6.appointment
                    SET state='intent',dispatch_started=true WHERE {_SLOT}""",
                    **p,
                )
                await self._event(conn, lease.target, lease.due, now, "intent")
            else:
                require(
                    positive(request.ordinal)
                    and request.ordinal == len(refs) + 1 <= 4
                    and request.refs == ()
                )
                require(request.stage in ("temp", "save"))
                if previous is None:
                    require(
                        request.stage == "temp"
                        and request.number == 1
                        and request.prior == ()
                    )
                else:
                    require(
                        previous.stage == "temp"
                        and previous.ordinal == request.ordinal
                        and previous.attempt is lease.attempt
                    )
                    retry = request.stage == "temp"
                    require(request.number == (previous.number + 1 if retry else 1))
                    temp = StageResult(
                        Stage.TEMP,
                        Wire.STARTED,
                        Outcome.RETRYABLE_TEMP if retry else Outcome.OK,
                        Reason.TRANSIENT_HTTP if retry else Reason.SUCCESS,
                    )
                    require(
                        request.prior
                        == previous.prior
                        + (
                            StageResult(
                                Stage.GRANT, Wire.STARTED, Outcome.OK, Reason.SUCCESS
                            ),
                            temp,
                        )
                    )
                    await self._close(conn, lease, previous, temp, now)
            added = await execute(
                conn,
                """INSERT INTO publication_f6.vk_intent
                (target,due,stage,ordinal,seq,attempt,owner,epoch)
                VALUES (:target,:due,:stage,:ordinal,:seq,:key,:owner,:epoch)
                ON CONFLICT DO NOTHING""",
                **p,
                stage=request.stage,
                ordinal=request.ordinal or 0,
                seq=request.number,
                key=lease.attempt.key,
                owner=lease.owner,
                epoch=lease.epoch,
            )
            require(added.rowcount == 1)
            require(await self._now(conn) < min(lease.until, utc(e.expires)))
        return Committed(request)

    async def reconcile_save(self, lease: Lease, request: Intent, previous: Intent):
        """Never authorize dispatch. Only reconcile evidence after a missing ACK."""
        grant = StageResult(Stage.GRANT, Wire.STARTED, Outcome.OK, Reason.SUCCESS)
        temp = StageResult(Stage.TEMP, Wire.STARTED, Outcome.OK, Reason.SUCCESS)
        require(
            request.attempt is previous.attempt is lease.attempt
            and request.stage == "save"
            and request.number == 1
            and previous.stage == "temp"
            and request.ordinal == previous.ordinal
            and request.prior == previous.prior + (grant, temp)
        )
        e = await self.evidence()
        async with self.engine.begin() as conn:
            _, refs, _, now = await self._bound(conn, e, lease.due, "uploading", lease)
            p = dict(target=lease.target, due=lease.due, ordinal=request.ordinal)
            require(request.ordinal == len(refs) + 1 <= 4)
            existing = (
                await execute(
                    conn,
                    f"""SELECT attempt, owner, epoch, seq, finished_at, outcome
                    FROM publication_f6.vk_intent
                    WHERE {_SLOT} AND stage='save' AND ordinal=:ordinal""",
                    **p,
                )
            ).one_or_none()
            if existing is not None:
                require(
                    existing
                    == (lease.attempt.key, lease.owner, lease.epoch, 1, None, "unknown")
                )
                return "save_intent_unresolved"
            require(await self._now(conn) < min(lease.until, utc(e.expires)))
            await self._close(conn, lease, previous, temp, now)
            require(await self._now(conn) < min(lease.until, utc(e.expires)))
        return "temp_observed/save_unconfirmed"

    async def finish(self, lease, intent, result: Result):
        require(
            type(intent) is Intent
            and intent.attempt is lease.attempt
            and type(result) is Result
        )
        require(type(result.outcome) is Outcome and type(result.wire) is Wire)
        require(intent.stage in ("temp", "save", "wall"))
        if intent.stage != "temp":
            require(result.prior == intent.prior)
        wall = intent.stage == "wall"
        e = await self.evidence()
        async with self.engine.begin() as conn:
            _, refs, _, now = await self._bound(
                conn, e, lease.due, "intent" if wall else "uploading", lease
            )
            p = dict(target=lease.target, due=lease.due)
            value = result.value
            ok = result.outcome is Outcome.OK
            if intent.stage == "temp":
                require(not ok and result.stage in (Stage.GRANT, Stage.TEMP))
            else:
                require(result.stage is (Stage.WALL if wall else Stage.SAVE))
            if ok:
                require(
                    result.wire is Wire.STARTED
                    and result.reason is Reason.SUCCESS
                    and isinstance(value, Saved | KnownPost)
                    and value.attempt is lease.attempt
                )
                if wall:
                    require(
                        type(value) is KnownPost and value.refs == intent.refs == refs
                    )
                else:
                    require(
                        type(value) is Saved
                        and positive(value.ordinal)
                        and value.ordinal == intent.ordinal == len(refs) + 1
                        and type(value.ref) is PhotoRef
                        and value.ref not in refs
                        and type(value.requires_access_key) in (bool,)
                    )
            else:
                require(value is None)
            post = value.post if wall and ok else None
            await self._close(conn, lease, intent, result, now, post)
            if wall and result.wire is Wire.STARTED:
                await self._event(
                    conn, lease.target, lease.due, now, "transport_started"
                )
            if ok and not wall:
                changed = await execute(
                    conn,
                    f"""UPDATE publication_f6.vk_item SET saved=true,
                    photo_owner=:owner,photo_id=:photo,requires_access_key=:needed
                    WHERE {_SLOT} AND ordinal=:ordinal AND NOT saved AND frame_hash=:frame""",
                    **p,
                    ordinal=value.ordinal,
                    owner=value.ref.owner,
                    photo=value.ref.photo,
                    needed=value.requires_access_key,
                    frame=lease.attempt.material.hashes()[value.ordinal - 1],
                )
                require(changed.rowcount == 1)
            else:
                state = "accepted" if ok else ("unknown" if wall else "upload_unknown")
                await execute(
                    conn,
                    f"""UPDATE publication_f6.appointment SET state=:state,
                    post_id=:post,accepted_at=:accepted WHERE {_SLOT}""",
                    **p,
                    state=state,
                    post=post,
                    accepted=now if ok else None,
                )
                await self._event(conn, lease.target, lease.due, now, state)
        return ok

    async def known(self, due, confirm=None):
        e = await self.evidence()
        async with self.engine.begin() as conn:
            lease, refs, post, now = await self._bound(conn, e, due, "accepted")
            p = dict(target=lease.target, due=due)
            receipt = (
                await execute(
                    conn,
                    f"""SELECT post_id FROM publication_f6.vk_intent
                WHERE {_SLOT} AND stage='wall' AND outcome='ok'""",
                    **p,
                )
            ).scalar_one_or_none()
            require(post == receipt)
            known = KnownPost(lease.attempt, post, refs)
            if confirm is not None:
                require(confirm == (lease, known))
                await execute(
                    conn,
                    f"UPDATE publication_f6.appointment SET state='confirmed' WHERE {_SLOT}",
                    **p,
                )
                await self._event(conn, lease.target, due, now, "confirmed")
        return lease, known
