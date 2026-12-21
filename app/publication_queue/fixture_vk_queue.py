"""Private queue transition implementations for the local bridge fixture."""

from datetime import timedelta
from uuid import uuid4

from sqlalchemy import String, bindparam, text
from sqlalchemy.dialects.postgresql import ARRAY

from .domain import FRAME_LIMIT, Claim, Evidence, Material, digest, utc
from .fixture_vk import valid_receipt_id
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
            try:
                _, items = await self._locked(conn, claim, e, "preparing")
            except ValueError:
                return False
            if len(items) != ordinal or any(
                not i.completed or i.ordinal != n for n, i in enumerate(items)
            ):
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
            await self._stamp(conn, p)
            # An ambiguous commit never permits transport.
            return used is not None

    async def _locked(self, conn, claim, e, state):
        p = self._identity(claim)
        if (claim.target, claim.epoch, claim.group_id) != (
            e.target,
            e.epoch,
            e.group_id,
        ) or await self._gate(conn, e, await self._now(conn)) is None:
            raise ValueError("gate")
        row = (
            await conn.execute(
                text(
                    f"""
            SELECT a.* FROM publication_f6.appointment a WHERE {_MATCH}
            AND a.state=:state AND a.wall_group_id=:group AND a.prepare_started
            AND {_PREDECESSOR} FOR UPDATE OF a
        """
                ),
                p | dict(state=state, group=e.group_id),
            )
        ).one_or_none()
        now = await self._now(conn)
        if not row or now >= min(row.lease_until, row.deadline, utc(e.expires)):
            raise ValueError("expired")
        items = (
            await conn.execute(
                text(
                    """
            SELECT * FROM publication_f6.fixture_item WHERE target=:target AND due=:due
            ORDER BY ordinal FOR UPDATE
        """
                ),
                p,
            )
        ).all()
        if row.fixture_checkpoint != await self._checkpoint(conn, p):
            raise ValueError("missing progress")
        if await self._now(conn) >= min(row.lease_until, row.deadline, utc(e.expires)):
            raise ValueError("expired during validation")
        return row, items

    async def _checkpoint(self, conn, p):
        return (
            await conn.execute(
                text(
                    """
            SELECT sha256(convert_to(CAST(jsonb_agg(jsonb_build_array(
                i.target, extract(epoch from i.due), i.ordinal, i.completed,
                encode(sha256(i.source),'hex'), i.source_hash, i.phase, i.attempts,
                i.address_hash, i.upload_body, i.photo
            ) ORDER BY i.ordinal) AS text),'UTF8'))
            FROM publication_f6.fixture_item i WHERE target=:target AND due=:due
        """
                ),
                p,
            )
        ).scalar_one()

    async def _stamp(self, conn, p):
        await conn.execute(
            text(
                """
            UPDATE publication_f6.appointment SET fixture_checkpoint=:stamp
            WHERE target=:target AND due=:due
        """
            ),
            p | dict(stamp=await self._checkpoint(conn, p)),
        )

    async def sources(self, claim, e, recipe):
        async with self.engine.begin() as conn:
            row, items = await self._locked(conn, claim, e, "preparing")
            if row.fixture_recipe is None and not items:
                await conn.execute(
                    text(
                        "UPDATE publication_f6.appointment SET fixture_recipe=:recipe WHERE target=:target AND due=:due"
                    ),
                    self._identity(claim) | dict(recipe=recipe),
                )
            elif row.fixture_recipe != recipe:
                raise ValueError("changed recipe")
            for n, item in enumerate(items):
                if (
                    item.ordinal != n
                    or not item.completed
                    or item.phase != "ready"
                    or digest(item.source) != item.source_hash
                ):
                    raise ValueError("invalid source")
            return [bytes(i.source) for i in items]

    async def complete_item(self, claim, e, ordinal, source):
        async with self.engine.begin() as conn:
            _, items = await self._locked(conn, claim, e, "preparing")
            if (
                len(items) != ordinal + 1
                or items[-1].completed
                or not source
                or len(source) > (FRAME_LIMIT if ordinal else 4096)
            ):
                return False
            if (not ordinal and not source.decode().strip()) or any(
                i.source == source for i in items[1:-1]
            ):
                return False
            p = self._identity(claim) | dict(
                item=ordinal, source=source, h=digest(source)
            )
            await conn.execute(
                text(
                    """
                UPDATE publication_f6.fixture_item SET completed=true,source=:source,source_hash=:h,phase='ready'
                WHERE target=:target AND due=:due AND ordinal=:item
            """
                ),
                p,
            )
            await self._stamp(conn, p)
            return True

    async def progress(
        self,
        claim,
        e,
        expected=None,
        phase=None,
        *,
        address=None,
        body=None,
        photo=None,
        conn=None,
    ):
        if phase == "uploaded":
            if not valid_receipt_id(body):
                raise ValueError("invalid fixture receipt")
        elif body is not None:
            raise ValueError("unexpected fixture receipt")
        if conn is None:
            async with self.engine.begin() as txn:
                return await self.progress(
                    claim,
                    e,
                    expected,
                    phase,
                    address=address,
                    body=body,
                    photo=photo,
                    conn=txn,
                )
        row, items = await self._locked(conn, claim, e, "uploading")
        material = claim.material
        if (
            not material
            or len(items) != 5
            or tuple(row.frames) != material.frames
            or row.caption != material.caption
            or tuple(row.frame_hashes) != material.hashes()
        ):
            raise ValueError("manifest")
        current = None
        for n, (item, data) in enumerate(
            zip(items, (material.caption.encode(), *material.frames))
        ):
            if (
                item.ordinal != n
                or not item.completed
                or (
                    not valid_receipt_id(item.upload_body)
                    if item.phase in ("uploaded", "saving", "saved")
                    else item.upload_body is not None
                )
                or item.source != data
                or item.source_hash != digest(data)
            ):
                raise ValueError("source mismatch")
            if n and item.phase != "saved" and current is None:
                current = item
            elif current and item.phase != "ready":
                raise ValueError("out of order")
        if expected is None:
            return items[1:]
        if current != expected or phase not in {
            "ready": ("uploading",),
            "retry": ("uploading",),
            "uploading": ("retry", "uploaded"),
            "uploaded": ("saving",),
            "saving": ("saved",),
        }.get(current.phase, ()):
            raise ValueError("stale transition")
        if phase == "uploading" and (
            not address
            or any(i.address_hash == address for i in items)
            or current.attempts >= 2
        ):
            raise ValueError("unsafe retry")
        if phase == "saved" and (not photo or any(i.photo == photo for i in items)):
            raise ValueError("duplicate photo")
        p = self._identity(claim) | dict(
            item=current.ordinal,
            phase=phase,
            attempts=current.attempts + int(phase == "uploading"),
            address=address or current.address_hash,
            body=body or current.upload_body,
            photo=photo,
        )
        result = (
            await conn.execute(
                text(
                    """
            UPDATE publication_f6.fixture_item SET phase=:phase, attempts=:attempts,
            address_hash=:address, upload_body=:body,photo=:photo
            WHERE target=:target AND due=:due AND ordinal=:item RETURNING *
        """
                ),
                p,
            )
        ).one()
        await self._stamp(conn, p)
        return result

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
                lease=now + timedelta(seconds=100),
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
                  AND (a.state='ready' OR (a.state='uploading' AND a.lease_until<=:now)) AND a.bridge_refs IS NULL AND a.prepare_at<=:now AND a.deadline>:now
                  AND :expires>:now AND {_PREDECESSOR}
                ORDER BY a.due FOR UPDATE OF a SKIP LOCKED LIMIT 1
              )
              UPDATE publication_f6.appointment a SET state='uploading',owner=:owner,lease_until=:lease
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

    async def upload_uncertain(self, claim: Claim) -> None:
        async with self.engine.begin() as conn:
            now = await self._now(conn)
            changed = (
                await conn.execute(
                    text(
                        f"""
              UPDATE publication_f6.appointment a SET state='upload_unknown'
              WHERE {_MATCH} AND a.state='uploading' AND a.lease_until>:now AND a.deadline>:now RETURNING due
            """
                    ),
                    self._identity(claim) | dict(now=now),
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
            items = await self.progress(claim, e, conn=conn)
            if any(i.phase != "saved" for i in items) or refs != tuple(
                f"{-claim.group_id}_{i.photo}" for i in items
            ):
                return False
            # Capture exact ordered attachments under owner before wall. No provider transaction.
            p = self._identity(claim) | dict(
                now=now, group=e.group_id, expires=utc(e.expires), refs=list(refs)
            )
            row = (
                await conn.execute(
                    text(
                        f"""
              UPDATE publication_f6.appointment a SET state='ready',lease_until=NULL,bridge_refs=:refs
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
            identity = dict(target=e.target, due=row)
            manifest = (
                await conn.execute(
                    text(
                        """
                SELECT fixture_checkpoint,bridge_refs,frame_hashes,frames,caption FROM publication_f6.appointment
                WHERE target=:target AND due=:due
            """
                    ),
                    identity,
                )
            ).one()
            evidence = (
                await conn.execute(
                    text(
                        """
                SELECT ordinal,source_hash,photo,phase FROM publication_f6.fixture_item
                WHERE target=:target AND due=:due ORDER BY ordinal
            """
                    ),
                    identity,
                )
            ).all()
            material = Material(tuple(manifest.frames), manifest.caption)
            if (
                not manifest.fixture_checkpoint
                or manifest.fixture_checkpoint != await self._checkpoint(conn, identity)
                or len(evidence) != 5
                or material.hashes() != tuple(manifest.frame_hashes)
                or evidence[0].source_hash != digest(manifest.caption.encode())
                or any(
                    item.phase != "saved"
                    or item.source_hash != manifest.frame_hashes[n]
                    or manifest.bridge_refs[n] != f"{-e.group_id}_{item.photo}"
                    for n, item in enumerate(evidence[1:])
                )
            ):
                raise ValueError("missing wall evidence")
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
