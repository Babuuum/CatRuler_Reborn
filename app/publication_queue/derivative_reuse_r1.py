"""Private D2R1 synthetic seal/claim/proof; never a Runtime or host entry point."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from .derivative_admission import (
    DerivativeAdmissionError,
    DerivativeJobPlanV2,
    TrustedDerivativeScopeV2,
    _exact_receipt,
    _fixture,
    _parameters,
    _roster,
    _source,
    _target,
    require,
)
from .derivative_guard import DerivativeHoldError, derivative_key
from .domain import Material, digest
from .generation_adapter import ImagePayloadError, image_fingerprint
from .repository import Queue
from .runtime import RuntimeSpec


@dataclass(frozen=True, repr=False)
class ReuseScopeTicketV2:
    target: str
    due: datetime
    scope_id: UUID
    occurrence: UUID
    plan_hash: str
    request_id: UUID
    approval_id: UUID
    scope_digest: str

    def params(self):
        require(
            type(self.target) in (str,)
            and 0 < len(self.target) <= 128
            and type(self.due) is datetime
            and self.due.tzinfo is UTC
            and all(
                type(v) is UUID and bool(v.int)
                for v in (
                    self.scope_id,
                    self.occurrence,
                    self.request_id,
                    self.approval_id,
                )
            )
            and all(
                type(v) in (str,)
                and len(v) == 64
                and all(ch in "0123456789abcdef" for ch in v)
                for v in (self.plan_hash, self.scope_digest)
            )
        )
        return dict(
            target=self.target,
            due=self.due,
            scope=self.scope_id,
            occurrence=self.occurrence,
            plan=self.plan_hash,
            request=self.request_id,
            approval=self.approval_id,
            digest=self.scope_digest,
        )


@dataclass(frozen=True, repr=False)
class ReuseClaimTicketV2:
    scope: ReuseScopeTicketV2
    owner: UUID
    claimed_at: datetime
    lease_until: datetime
    deployment_until: datetime
    quota_day: date
    quota_used: int


# Pinned reviewed SQL body/signature manifest, not caller data.
_ROUTINES = {
    "reuse_fixture_v2": (
        "",
        "46064db863a86f83ed5a4039c30f6c6c6eacd2b1909f4887722ac52f9d4fd976",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_lock_v2": (
        "text, timestamp with time zone",
        "f36aeead29ae5ecf867bb44f409a1c9939303ad0d4d73bef6800b424a73b38e9",
        False,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_roster_sha_v2": (
        "text, timestamp with time zone",
        "e6c3b88b8d6be5f5dc66d903a7f9382b159a54c3f47b683053a80a186eee23bb",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp", "timezone": "UTC"},
        1,
    ),
    "reuse_source_current_v2": (
        "publication_f6.reuse_execution_scope_v2",
        "ba62af22cdfa29eee2599ce3d3f45366f0bf1ebb09cf068b8b76c961325ddec7",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_scope_guard_v2": (
        "",
        "af53c3df2300ca30e08cc07d3bf57ef4a83c5b29d6220a43fa992e38c8b33362",
        False,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp", "timezone": "UTC"},
        1,
    ),
    "reuse_claim_shape_v2": (
        "publication_f6.reuse_execution_scope_v2, publication_f6.reuse_claim_witness_v2",
        "ba81ecb81feffa7903a696af061440b0f47490a873ddccd46f7157457e0204b0",
        False,
        False,
        "s",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "reuse_witness_guard_v2": (
        "",
        "8e1d9cde4b226e3a01dcf393e965e6c2eda269ba107cd7d482f65fff29891840",
        False,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
    "claim_reuse_r1_v2": (
        "text, timestamp with time zone, uuid, uuid, text, uuid, uuid, text, timestamp with time zone",
        "73574d37a33357567885cb8e4b32dd0a97fcf8179e3e274d2c5fb1aacd63be9d",
        True,
        True,
        "v",
        {
            "search_path": "pg_catalog, pg_temp",
            "timezone": "UTC",
            "lock_timeout": "500ms",
        },
        2,
    ),
    "proof_reuse_r1_v2": (
        "text, timestamp with time zone, uuid, uuid, text, uuid, uuid, text",
        "11718bf8d6b6190ece817f0ebdb581be810111293eff2825ca4c85e34c8e2421",
        True,
        True,
        "v",
        {"search_path": "pg_catalog, pg_temp", "timezone": "UTC"},
        2,
    ),
    "verify_reuse_r1_v2": (
        "text, timestamp with time zone, uuid, uuid, text, uuid, uuid, text, uuid, timestamp with time zone, timestamp with time zone, timestamp with time zone, date, integer",
        "abe4ff49f8860d00c1b2c8426945971d466aa7ce18821cc2b9ef2d362d263f49",
        True,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        2,
    ),
    "derivative_appointment_guard_v2": (
        "",
        "f0e73d79269068ec90a7a7f19b979a90e2f308c8b20f0addbea70ddec320188f",
        True,
        False,
        "v",
        {"search_path": "pg_catalog, pg_temp"},
        1,
    ),
}


async def _catalog(conn, version=1):
    """Select a complete explicit catalog contract; never fall back on drift."""
    require(version in (1, 2, 3) and type(version) in (int,))
    routines = dict(_ROUTINES)
    tables = ["reuse_execution_scope_v2", "reuse_claim_witness_v2"]
    triggers = {
        "derivative_appointment_guard_v2": (
            "appointment",
            27,
            "derivative_appointment_guard_v2",
            False,
            False,
        ),
        "reuse_scope_guard_v2": (
            "reuse_execution_scope_v2",
            31,
            "reuse_scope_guard_v2",
            False,
            False,
        ),
        "reuse_scope_truncate_v2": (
            "reuse_execution_scope_v2",
            34,
            "reuse_scope_guard_v2",
            False,
            False,
        ),
        "reuse_witness_guard_v2": (
            "reuse_claim_witness_v2",
            31,
            "reuse_witness_guard_v2",
            False,
            False,
        ),
        "reuse_witness_truncate_v2": (
            "reuse_claim_witness_v2",
            34,
            "reuse_witness_guard_v2",
            False,
            False,
        ),
    }
    shape = (
        await conn.execute(
            text(
                """
       SELECT to_regclass('publication_f6.reuse_prepare_attempt_v2') IS NOT NULL,
              to_regclass('publication_f6.reuse_material_origin_v2') IS NOT NULL,
              to_regclass('publication_f6.reuse_send_witness_v2') IS NOT NULL
    """
            )
        )
    ).one()
    require(
        tuple(shape)
        == {1: (False, False, False), 2: (True, True, False), 3: (True, True, True)}[
            version
        ]
    )
    if version >= 2:
        from .derivative_reuse_r2 import _ROUTINES_R2

        routines.update(_ROUTINES_R2)
        tables += ["reuse_prepare_attempt_v2", "reuse_material_origin_v2"]
        triggers.update(
            {
                "reuse_attempt_guard_r2_v2": (
                    "reuse_prepare_attempt_v2",
                    31,
                    "reuse_attempt_guard_r2_v2",
                    False,
                    False,
                ),
                "reuse_attempt_truncate_r2_v2": (
                    "reuse_prepare_attempt_v2",
                    34,
                    "reuse_attempt_guard_r2_v2",
                    False,
                    False,
                ),
                "reuse_origin_guard_r2_v2": (
                    "reuse_material_origin_v2",
                    31,
                    "reuse_origin_guard_r2_v2",
                    False,
                    False,
                ),
                "reuse_origin_truncate_r2_v2": (
                    "reuse_material_origin_v2",
                    34,
                    "reuse_origin_guard_r2_v2",
                    False,
                    False,
                ),
                "reuse_origin_final_r2_v2": (
                    "reuse_material_origin_v2",
                    5,
                    "reuse_origin_final_r2_v2",
                    True,
                    True,
                ),
            }
        )
    if version == 3:
        from .derivative_reuse_r3 import _ROUTINES_R3, _TRIGGERS_R3, exact_r3_catalog

        routines.update(_ROUTINES_R3)
        tables.append("reuse_send_witness_v2")
        triggers.update(_TRIGGERS_R3)
        await exact_r3_catalog(conn)
    executable = [name for name, wanted in routines.items() if wanted[-1] == 2]
    rows = (
        await conn.execute(
            text(
                """
      SELECT f.proname,oidvectortypes(f.proargtypes),
        encode(sha256(convert_to(f.prosrc,'UTF8')),'hex'),f.prosecdef,
        f.proretset,f.provolatile::text,f.proconfig,f.proowner=n.nspowner,
        (SELECT count(*) FROM aclexplode(coalesce(f.proacl,acldefault('f',f.proowner))) a),
        (SELECT bool_and(a.grantor=f.proowner AND NOT a.is_grantable AND a.privilege_type='EXECUTE'
           AND (a.grantee=f.proowner OR (pg_get_userbyid(a.grantee)='catruler_queue_worker' AND f.proname=ANY(:executable))))
         FROM aclexplode(coalesce(f.proacl,acldefault('f',f.proowner))) a)
      FROM pg_proc f JOIN pg_namespace n ON n.oid=f.pronamespace
      WHERE n.nspname='publication_f6' AND f.proname=ANY(:names)
    """
            ),
            {"names": list(routines), "executable": executable},
        )
    ).all()
    require(len(rows) == len(routines))
    for name, args, body, definer, retset, volatile, config, owner, count, acl in rows:
        wanted = routines.get(name)
        require(wanted is not None and owner is True and acl is True)
        settings = {k.lower(): v for k, v in (x.split("=", 1) for x in config or ())}
        require((args, body, definer, retset, volatile, settings, count) == wanted)
    intact = (
        await conn.execute(
            text(
                """
      SELECT count(*)=:table_count AND bool_and(c.relowner=n.nspowner AND c.relkind='r'
          AND NOT has_table_privilege('catruler_queue_worker',c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
          AND (SELECT count(*)=7 AND bool_and(x.grantee=c.relowner AND x.grantor=c.relowner AND NOT x.is_grantable)
               FROM aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) x) IS TRUE)
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname='publication_f6' AND c.relname=ANY(:tables)
    """
            ),
            dict(table_count=len(tables), tables=tables),
        )
    ).scalar_one()
    require(intact is True)
    observed = (
        await conn.execute(
            text(
                """
       SELECT t.tgname,c.relname,t.tgtype::integer,f.proname,t.tgdeferrable,t.tginitdeferred,t.tgenabled::text,t.tgisinternal,fn.nspname
       FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace
       JOIN pg_proc f ON f.oid=t.tgfoid JOIN pg_namespace fn ON fn.oid=f.pronamespace
       WHERE n.nspname='publication_f6' AND (t.tgname=ANY(:names) OR (c.relname=ANY(:tables) AND NOT t.tgisinternal))
    """
            ),
            {"names": list(triggers), "tables": tables},
        )
    ).all()
    require(len(observed) == len(triggers))
    for (
        name,
        rel,
        kind,
        function,
        defer,
        initial,
        enabled,
        internal,
        namespace,
    ) in observed:
        require(
            namespace == "publication_f6"
            and enabled == "O"
            and internal is False
            and triggers.get(name) == (rel, kind, function, defer, initial)
        )


async def _material(conn, original, request):
    source = (
        await conn.execute(
            text(
                """
      SELECT a.caption,a.frames,a.frame_hashes,c.caption_sha
      FROM publication_f6.appointment a JOIN publication_f6.vk_identity_confirmed c USING(target,due)
      WHERE (a.target,a.due,c.occurrence,c.plan_hash,c.invocation,c.known_post,c.content_status)
        =(:target,:due,:occurrence,:plan,:invocation,:post,'exact_ref_match')
    """
            ),
            dict(
                target=original.target,
                due=original.due,
                occurrence=original.occurrence,
                plan=original.plan_hash(),
                invocation=request.source_invocation,
                post=request.source_post,
            ),
        )
    ).one_or_none()
    require(
        source is not None
        and source.frames is not None
        and source.frame_hashes is not None
    )
    try:
        # Exact byte identity, not re-encoding. Existing bounded local decoder
        # validates each original frame and compares decoded pixel identities.
        material = Material(tuple(source.frames), source.caption)
        hashes = material.hashes()
        pix = tuple(image_fingerprint(frame) for frame in material.frames)
        caption_sha = digest(material.caption.encode("utf-8"))
        require(
            len(set(pix)) == 4
            and hashes == tuple(source.frame_hashes)
            and caption_sha == source.caption_sha
        )
        rows = (
            await conn.execute(
                text(
                    """
          SELECT ordinal,status,payload,payload_hash FROM publication_f6.generation_item
          WHERE (target,due)=(:target,:due) ORDER BY ordinal
        """
                ),
                dict(target=original.target, due=original.due),
            )
        ).all()
        expected = (material.caption.encode("utf-8"), *material.frames)
        require(
            len(rows) == 5
            and all(
                (row.ordinal, row.status, row.payload, row.payload_hash)
                == (n, "ready", payload, digest(payload))
                for n, (row, payload) in enumerate(zip(rows, expected, strict=True))
            )
        )
        return caption_sha, hashes, tuple(map(len, material.frames)), pix
    except (ValueError, TypeError, ImagePayloadError):
        raise DerivativeAdmissionError("reuse_source_decode_hold") from None


async def seal_reuse_scope_r1(engine, plan, trusted_authority, *, _catalog_version=1):
    """Owner-only synthetic seal before original approval expires; no re-dating."""
    require(
        type(plan) is DerivativeJobPlanV2
        and not engine.echo
        and engine.sync_engine.hide_parameters
    )
    spec = plan.validate().destination
    require(spec.derivative_mode == "reuse")
    async with engine.begin() as conn:
        for stmt in (
            "SET LOCAL lock_timeout='500ms'",
            "SET LOCAL statement_timeout='5s'",
            "SET LOCAL timezone='UTC'",
            "SET LOCAL search_path=pg_catalog,pg_temp",
        ):
            await conn.execute(text(stmt))
        await _fixture(conn)
        await _catalog(conn, _catalog_version)
        require(await derivative_key(conn, spec.target, spec.due))
        proof = await trusted_authority(plan)
        require(
            type(proof) is TrustedDerivativeScopeV2
            and type(proof.destination) is RuntimeSpec
            and proof.destination == spec
            and proof.destination.plan_hash() == spec.plan_hash()
        )
        limit = (
            await conn.execute(
                text("SELECT publication_f6.reuse_lock_v2(:target,:due)"),
                dict(target=spec.target, due=spec.due),
            )
        ).scalar_one()
        require(type(limit) in (int,) and limit > 0)
        await _target(conn, spec, locked=False)
        now = await Queue(engine)._now(conn)
        require(now < spec.prepare_at)
        historical, predecessor, roster = await _roster(
            conn, spec, now, locked=False, exclude_own=True
        )
        request = await _source(conn, spec, proof, historical, now, locked=False)
        await _exact_receipt(conn, _parameters(spec, proof, predecessor, roster))
        cap, frame_hashes, lengths, pixel_hashes = await _material(
            conn, proof.original, request
        )
        sql_roster = (
            await conn.execute(
                text("SELECT publication_f6.reuse_roster_sha_v2(:target,:due)"),
                dict(target=spec.target, due=spec.due),
            )
        ).scalar_one()
        require(type(sql_roster) in (str,) and len(sql_roster) == 64)
        params = dict(
            target=spec.target,
            due=spec.due,
            occurrence=spec.occurrence,
            request_id=spec.derivative_request_id,
            request_digest=spec.derivative_request_digest,
            approval_id=spec.derivative_approval_id,
            approval_digest=proof.approval.commitment(),
            plan_hash=spec.plan_hash(),
            app_owner=spec.owner,
            app_channel=spec.channel,
            epoch=spec.epoch,
            group_id=spec.group,
            account=spec.generation_account,
            photo_account=spec.photo_account,
            prepare_at=spec.prepare_at,
            deadline=spec.deadline,
            source_due=proof.original.due,
            source_occurrence=proof.original.occurrence,
            source_plan_hash=proof.original.plan_hash(),
            source_invocation=proof.approval.source_invocation,
            source_post=request.source_post,
            source_material_sha=request.source_material_sha,
            caption_sha=cap,
            frame_hashes=list(frame_hashes),
            frame_lengths=list(lengths),
            pixel_hashes=list(pixel_hashes),
            roster_sha=sql_roster,
            observed_at=proof.approval.observed_at,
            expires_at=proof.approval.expires_at,
        )
        row = (
            (
                await conn.execute(
                    text(
                        """
          SELECT * FROM publication_f6.reuse_execution_scope_v2 WHERE (target,due)=(:target,:due)
        """
                    ),
                    params,
                )
            )
            .mappings()
            .one_or_none()
        )
        if row is not None:
            for key, expected in params.items():
                actual = row[key]
                if type(expected) is UUID:
                    actual = UUID(str(actual))
                require(actual == expected)
            require(
                (
                    await conn.execute(
                        text(
                            "SELECT publication_f6.reuse_source_current_v2(s) FROM publication_f6.reuse_execution_scope_v2 s WHERE (s.target,s.due)=(:target,:due)"
                        ),
                        params,
                    )
                ).scalar_one()
                is True
            )
            sid, sd = row["scope_id"], row["scope_digest"]
        else:
            row = (
                await conn.execute(
                    text(
                        """
              INSERT INTO publication_f6.reuse_execution_scope_v2(target,due,occurrence,request_id,request_digest,approval_id,approval_digest,plan_hash,app_owner,app_channel,epoch,group_id,account,photo_account,prepare_at,deadline,
                source_due,source_occurrence,source_plan_hash,source_invocation,source_post,source_material_sha,caption_sha,frame_hashes,frame_lengths,pixel_hashes,roster_sha,observed_at,expires_at,scope_digest)
              VALUES(:target,:due,:occurrence,:request_id,:request_digest,:approval_id,:approval_digest,:plan_hash,:app_owner,:app_channel,:epoch,:group_id,:account,:photo_account,:prepare_at,:deadline,
                :source_due,:source_occurrence,:source_plan_hash,:source_invocation,:source_post,:source_material_sha,:caption_sha,:frame_hashes,:frame_lengths,:pixel_hashes,:roster_sha,:observed_at,:expires_at,repeat('0',64))
              RETURNING scope_id,scope_digest
            """
                    ),
                    params,
                )
            ).one()
            sid, sd = row
        result = ReuseScopeTicketV2(
            spec.target,
            spec.due,
            UUID(str(sid)),
            spec.occurrence,
            spec.plan_hash(),
            spec.derivative_request_id,
            spec.derivative_approval_id,
            sd,
        )
    return result


async def _worker_fixture(conn):
    row = (
        await conn.execute(
            text(
                """
      SELECT current_database(),current_user,session_user,pg_is_in_recovery(),
       inet_client_addr() IS NULL AND inet_server_addr() IS NULL,
       current_setting('server_version_num'),shobj_description(d.oid,'pg_database')
      FROM pg_database d WHERE d.datname=current_database()
    """
            )
        )
    ).one()
    require(
        tuple(row)
        == (
            "cancellation_fixture",
            "catruler_queue_worker",
            "catruler_queue_worker",
            False,
            True,
            "160013",
            "synthetic-derivative-common-v2",
        )
    )


async def _worker_call(
    engine,
    scope,
    kind,
    ticket=None,
    current_deployment_until=None,
    *,
    catalog_version=1,
):
    require(
        type(scope) is ReuseScopeTicketV2
        and not engine.echo
        and engine.sync_engine.hide_parameters
    )
    p = scope.params()
    if kind == "claim":
        if (
            type(current_deployment_until) is not datetime
            or current_deployment_until.tzinfo is not UTC
        ):
            return ("reuse_hold", None)
        p["current_until"] = current_deployment_until
    try:
        async with engine.begin() as conn:
            if kind != "claim":
                await conn.execute(
                    text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                )
            for stmt in (
                "SET LOCAL lock_timeout='500ms'",
                "SET LOCAL statement_timeout='5s'",
                "SET LOCAL search_path=pg_catalog,pg_temp",
            ):
                await conn.execute(text(stmt))
            await _worker_fixture(conn)
            await _catalog(conn, catalog_version)
            require(await derivative_key(conn, scope.target, scope.due))
            args = ":target,:due,:scope,:occurrence,:plan,:request,:approval,:digest"
            if kind == "verify":
                require(type(ticket) is ReuseClaimTicketV2 and ticket.scope == scope)
                return (
                    await conn.execute(
                        text(
                            f"SELECT publication_f6.verify_reuse_r1_v2({args},:owner,:claimed,:lease,:deployment_until,:day,:used)"
                        ),
                        p
                        | dict(
                            owner=ticket.owner,
                            claimed=ticket.claimed_at,
                            lease=ticket.lease_until,
                            deployment_until=ticket.deployment_until,
                            day=ticket.quota_day,
                            used=ticket.quota_used,
                        ),
                    )
                ).scalar_one() is True
            sql_name = {"claim": "claim_reuse_r1_v2", "proof": "proof_reuse_r1_v2"}[
                kind
            ]
            if kind == "claim":
                args += ",:current_until"
            row = (
                await conn.execute(
                    text(f"SELECT * FROM publication_f6.{sql_name}({args})"), p
                )
            ).one_or_none()
            if row is None:
                result = ("reuse_hold", None)
            elif row.result == "prep_budget_exhausted" and kind == "claim":
                require(row.claim_owner is None and row.lease_until is None)
                result = (row.result, None)
            else:
                require(
                    row.result
                    == (
                        "reuse-prep-claimed-r1"
                        if kind == "claim"
                        else "reuse-prep-current-r1"
                    )
                    and row.claim_owner is not None
                    and row.claimed_at < row.lease_until <= scope.due
                    and row.deployment_until <= row.claimed_at + timedelta(minutes=5)
                    and row.lease_until
                    == min(
                        row.claimed_at + timedelta(seconds=150),
                        scope.due,
                        row.deployment_until,
                    )
                    and row.quota_day == row.claimed_at.astimezone(UTC).date()
                    and (
                        kind != "claim"
                        or row.deployment_until == current_deployment_until
                    )
                    and row.quota_used >= 1
                )
                result = (
                    row.result,
                    ReuseClaimTicketV2(
                        scope,
                        UUID(str(row.claim_owner)),
                        row.claimed_at,
                        row.lease_until,
                        row.deployment_until,
                        row.quota_day,
                        row.quota_used,
                    ),
                )
        return result
    except (DerivativeAdmissionError, DerivativeHoldError, DBAPIError):
        return False if kind == "verify" else ("reuse_hold", None)


async def claim_reuse_r1(engine, scope, current_deployment_until=None):
    """Single exact claim; on unknown commit acknowledgement call proof only."""
    return await _worker_call(
        engine, scope, "claim", current_deployment_until=current_deployment_until
    )


async def reconcile_reuse_claim_r1(engine, scope):
    """Read-only current exact claim receipt. Never refund, retry or re-arm."""
    return await _worker_call(engine, scope, "proof")


async def verify_reuse_claim_r1(engine, ticket):
    if type(ticket) is not ReuseClaimTicketV2:
        return False
    return await _worker_call(engine, ticket.scope, "verify", ticket)
