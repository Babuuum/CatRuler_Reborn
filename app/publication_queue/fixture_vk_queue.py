"""Private queue transition implementations for the local bridge fixture."""

from uuid import uuid4

from sqlalchemy import String, bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY

from .domain import Claim, Evidence, Material, utc
from .repository import _MATCH, _PREDECESSOR, Queue


class FixtureBridgeQueue(Queue):
    bridge_fixture = True

    async def reserve_item(self, claim: Claim, e: Evidence, ordinal: int) -> bool:
        if (
            not isinstance(ordinal, int)
            or isinstance(ordinal, bool)
            or not 0 <= ordinal <= 4
        ):
            raise ValueError("invalid generation ordinal")
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if (claim.target, claim.epoch, claim.group_id) != (
                e.target,
                e.epoch,
                e.group_id,
            ) or await self._gate(conn, e, now) is None:
                return False
            now = await self._now(conn)
            if utc(e.expires) <= now:
                return False
            p = self._identity(claim) | dict(
                now=now, item=ordinal, account=e.account, day=now.date()
            )
            live = (
                await conn.execute(
                    text(
                        f"""
              SELECT 1 FROM publication_f6.appointment a
              WHERE {_MATCH} AND a.state='preparing' AND a.prepare_started
                AND a.lease_until>:now AND a.deadline>:now AND {_PREDECESSOR}
              FOR UPDATE OF a
            """
                    ),
                    p,
                )
            ).scalar_one_or_none()
            if live is None:
                return False
            added = (
                await conn.execute(
                    text(
                        """
              INSERT INTO publication_f6.fixture_item(target,due,ordinal)
              SELECT :target,:due,:item
              WHERE :item=0 OR EXISTS (
                SELECT 1 FROM publication_f6.fixture_item
                WHERE target=:target AND due=:due AND ordinal=:item - 1 AND completed
              )
              ON CONFLICT DO NOTHING RETURNING ordinal
            """
                    ),
                    p,
                )
            ).scalar_one_or_none()
            if added is None:
                return False
            limit = (
                await conn.execute(
                    text(
                        """
              SELECT item_cap FROM publication_f6.fixture_item_policy WHERE account=:account FOR SHARE
            """
                    ),
                    p,
                )
            ).scalar_one_or_none()
            if limit is None:
                await conn.execute(
                    text(
                        "DELETE FROM publication_f6.fixture_item WHERE target=:target AND due=:due AND ordinal=:item"
                    ),
                    p,
                )
                return False
            used = (
                await conn.execute(
                    text(
                        """
              INSERT INTO publication_f6.fixture_item_use(account,utc_day,used)
              VALUES (:account,:day,1)
              ON CONFLICT (account,utc_day) DO UPDATE SET used=fixture_item_use.used+1
              WHERE fixture_item_use.used<:cap RETURNING used
            """
                    ),
                    p | dict(cap=limit),
                )
            ).scalar_one_or_none()
            if used is None:
                await conn.execute(
                    text(
                        "DELETE FROM publication_f6.fixture_item WHERE target=:target AND due=:due AND ordinal=:item"
                    ),
                    p,
                )
            # An ambiguous commit never permits transport.
            return used is not None

    async def complete_item(self, claim: Claim, e: Evidence, ordinal: int) -> bool:
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if (claim.target, claim.epoch, claim.group_id) != (
                e.target,
                e.epoch,
                e.group_id,
            ) or await self._gate(conn, e, now) is None:
                return False
            now = await self._now(conn)
            p = self._identity(claim) | dict(
                now=now, item=ordinal, expires=utc(e.expires)
            )
            return (
                (
                    await conn.execute(
                        text(
                            f"""
              UPDATE publication_f6.fixture_item i SET completed=true
              FROM publication_f6.appointment a
              WHERE {_MATCH} AND (i.target,i.due)=(a.target,a.due)
                AND a.state='preparing' AND a.prepare_started
                AND a.lease_until>:now AND a.deadline>:now AND :expires>:now
                AND i.ordinal=:item AND NOT i.completed
              RETURNING i.ordinal
            """
                        ),
                        p,
                    )
                ).scalar_one_or_none()
                is not None
            )

    async def claim_send(self, e: Evidence) -> Claim | None:
        raise RuntimeError("bridge must seal actual saved attachments before intent")

    async def claim_upload(self, e: Evidence) -> Claim | None:
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if await self._gate(conn, e, now) is None:
                return None
            now = await self._now(conn)
            owner = uuid4()
            p = dict(
                target=e.target,
                now=now,
                epoch=e.epoch,
                owner=owner,
                group=e.group_id,
                expires=utc(e.expires),
            )
            row = (
                (
                    await conn.execute(
                        text(
                            f"""
              WITH picked AS MATERIALIZED (
                SELECT a.target,a.due FROM publication_f6.appointment a
                WHERE a.target=:target AND a.epoch=:epoch AND a.wall_group_id=:group
                  AND a.state='ready' AND a.bridge_refs IS NULL AND a.prepare_at<=:now AND a.deadline>:now
                  AND :expires>:now AND {_PREDECESSOR}
                ORDER BY a.due FOR UPDATE OF a SKIP LOCKED LIMIT 1
              )
              UPDATE publication_f6.appointment a SET state='uploading',owner=:owner
              FROM picked WHERE (a.target,a.due)=(picked.target,picked.due)
              RETURNING a.due,a.frames,a.caption,a.frame_hashes
            """
                        ),
                        p,
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return None
            material = Material(tuple(map(bytes, row["frames"])), row["caption"])
            if tuple(row["frame_hashes"]) != material.hashes():
                raise ValueError("material mismatch")
            await self._event(conn, e.target, row["due"], now, "uploading")
            return Claim(e.target, row["due"], owner, e.epoch, e.group_id, material)

    async def upload_allowed(self, claim: Claim, e: Evidence) -> bool:
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if (claim.target, claim.epoch, claim.group_id) != (
                e.target,
                e.epoch,
                e.group_id,
            ) or await self._gate(conn, e, now) is None:
                return False
            now = await self._now(conn)
            return (
                (
                    await conn.execute(
                        text(
                            f"""
              SELECT 1 FROM publication_f6.appointment a
              WHERE {_MATCH} AND a.state='uploading' AND a.wall_group_id=:group
                AND a.prepare_at<=:now AND a.deadline>:now AND :expires>:now AND {_PREDECESSOR}
            """
                        ),
                        self._identity(claim)
                        | dict(now=now, group=e.group_id, expires=utc(e.expires)),
                    )
                ).scalar_one_or_none()
                is not None
            )

    async def upload_uncertain(self, claim: Claim) -> None:
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            changed = (
                await conn.execute(
                    text(
                        f"""
              UPDATE publication_f6.appointment a SET state='upload_unknown'
              WHERE {_MATCH} AND a.state='uploading' RETURNING due
            """
                    ),
                    self._identity(claim),
                )
            ).scalar_one_or_none()
            if changed is not None:
                await self._event(conn, claim.target, claim.due, now, "upload_unknown")

    async def seal_refs(self, claim: Claim, e: Evidence, refs: tuple[str, ...]) -> bool:
        if len(set(refs)) != 4 or len(refs) != 4:
            return False
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if (claim.target, claim.epoch, claim.group_id) != (
                e.target,
                e.epoch,
                e.group_id,
            ) or await self._gate(conn, e, now) is None:
                return False
            now = await self._now(conn)
            # Capture exact ordered attachments under owner before wall. No provider transaction.
            p = self._identity(claim) | dict(
                now=now, group=e.group_id, expires=utc(e.expires), refs=list(refs)
            )
            row = (
                await conn.execute(
                    text(
                        f"""
              UPDATE publication_f6.appointment a SET state='ready',bridge_refs=:refs
              WHERE {_MATCH} AND a.state='uploading' AND a.wall_group_id=:group AND a.bridge_refs IS NULL
                AND a.prepare_at<=:now AND a.deadline>:now AND :expires>:now AND {_PREDECESSOR}
              RETURNING due
            """
                    ).bindparams(bindparam("refs", type_=ARRAY(String))),
                    p,
                )
            ).scalar_one_or_none()
            if row is not None:
                await self._event(
                    conn, claim.target, claim.due, now, "attachments_ready"
                )
            return row is not None

    async def claim_wall(self, e: Evidence) -> Claim | None:
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            if await self._gate(conn, e, now) is None:
                return None
            now = await self._now(conn)
            owner = uuid4()
            row = (
                await conn.execute(
                    text(
                        f"""
              WITH picked AS MATERIALIZED (
                SELECT a.target,a.due FROM publication_f6.appointment a
                WHERE a.target=:target AND a.epoch=:epoch AND a.wall_group_id=:group
                  AND a.state='ready' AND a.bridge_refs IS NOT NULL AND a.due<=:now
                  AND a.deadline>:now AND :expires>:now AND {_PREDECESSOR}
                ORDER BY a.due FOR UPDATE OF a SKIP LOCKED LIMIT 1
              )
              UPDATE publication_f6.appointment a SET state='intent',owner=:owner
              FROM picked WHERE (a.target,a.due)=(picked.target,picked.due)
              RETURNING a.due
            """
                    ),
                    dict(
                        target=e.target,
                        now=now,
                        epoch=e.epoch,
                        owner=owner,
                        group=e.group_id,
                        expires=utc(e.expires),
                    ),
                )
            ).scalar_one_or_none()
            if row is None:
                return None
            await self._event(conn, e.target, row, now, "intent")
            return Claim(e.target, row, owner, e.epoch, e.group_id)

    async def bound_manifest(self, claim: Claim):
        async with self.engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        f"""
              SELECT a.caption,a.frame_hashes,a.bridge_refs FROM publication_f6.appointment a
              WHERE {_MATCH} AND a.wall_group_id=:group AND a.bridge_refs IS NOT NULL
                AND a.state IN ('intent','accepted')
            """
                    ),
                    self._identity(claim) | dict(group=claim.group_id),
                )
            ).one_or_none()
            return row
