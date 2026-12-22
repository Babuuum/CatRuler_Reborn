"""One exact DB-only expiry transition; no provider, VK or app credentials."""

from sqlalchemy import text

from .child_protocol import EXPIRY_OK
from .deployment_resolver import _check_db, _db, _engine
from .runtime import require

_ARGS = ":target,:due,:prepare,:deadline,:digest,:epoch,CAST(:occurrence AS uuid)"
_TRANSITION = text("SELECT publication_f6.expiry_transition(" + _ARGS + ")")
_RECEIPT = text("SELECT publication_f6.expiry_receipt(" + _ARGS + ")")
ROLE = "catruler_queue_expiry"


async def _connection(conn, config, *, readonly):
    if readonly:
        await conn.execute(text("SET TRANSACTION READ ONLY"))
    await conn.execute(text("SET LOCAL statement_timeout='2s'"))
    await conn.execute(text("SET LOCAL lock_timeout='500ms'"))
    await _check_db(conn, config)
    require(
        (
            await conn.execute(
                text(
                    """
        SELECT NOT r.rolinherit AND NOT r.rolsuper AND NOT r.rolcreaterole
           AND NOT r.rolcreatedb AND NOT r.rolreplication AND NOT r.rolbypassrls
           AND NOT EXISTS (SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid)
           AND NOT EXISTS (
               SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE n.nspname='publication_f6' AND c.relkind IN ('r','v','S')
                 AND CASE WHEN c.relkind='S' THEN
                     pg_catalog.has_sequence_privilege(r.oid,c.oid,'USAGE,SELECT,UPDATE')
                 ELSE pg_catalog.has_table_privilege(r.oid,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES,SELECT')
                      OR pg_catalog.has_any_column_privilege(r.oid,c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
                 END
           )
        FROM pg_roles r WHERE r.rolname=session_user
    """
                )
            )
        ).scalar_one()
        is True
    )


async def reconcile(spec, raw, *, engine_factory=_engine):
    engine = None
    try:
        config = _db(raw)
        require(
            config["database"] == spec.database
            and config["role"] == ROLE
            and ROLE != spec.db_role
        )
        args = dict(
            target=spec.target,
            due=spec.due,
            prepare=spec.prepare_at,
            deadline=spec.deadline,
            digest=spec.plan_hash(),
            epoch=spec.epoch,
            occurrence=spec.occurrence,
        )
        engine = engine_factory(config)
        try:
            async with engine.begin() as conn:
                await _connection(conn, config, readonly=False)
                result = (await conn.execute(_TRANSITION, args)).scalar_one()
            return (
                result
                if result in EXPIRY_OK | {"expiry_not_admitted", "expiry_deferred"}
                else "expiry_unresolved"
            )
        except Exception:
            # One independent read only after ambiguous transaction/ACK; no
            # second transition, no appointment insert, no dispatch.
            async with engine.begin() as conn:
                await _connection(conn, config, readonly=True)
                observed = (await conn.execute(_RECEIPT, args)).scalar_one_or_none()
            return observed if observed in EXPIRY_OK else "expiry_unresolved"
    except Exception:
        return "expiry_unresolved"
    finally:
        if engine is not None:
            try:
                await engine.dispose()
            except Exception:
                pass
