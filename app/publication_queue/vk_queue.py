"""One non-reclaimable VK run per sealed F6 appointment, offline only."""

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import text

from .derivative_guard import DerivativeHoldError, derivative_key
from .domain import Evidence, Material, digest, utc
from .repository import (
    _IDENTITY_PREDECESSOR,
    _PREDECESSOR,
    Queue,
    _ClaimBoundaryMovedError,
    stock_marked,
)
from .retention_catalog import (
    RECOVERY_CATALOG_SQL,
    STOCK_RETENTION_CATALOG_SQL,
    recovery_catalog_admitted,
)
from .retention_catalog import (
    RETENTION_CATALOG_SQL as _RETENTION_CATALOG_SQL,
)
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
from .vk_diagnostics import (
    Failure,
    Mark,
    decode_capsule,
    intent_capsule,
    valid_blank_capsule,
)
from .vk_identity import IdentityPolicy, ReadAuthority, digest_refs
from .vk_temp import TempAuthority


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

_INSERT_OBSERVATION = """INSERT INTO publication_f6.vk_verify_observation
                        (target,due,slot,invocation,attempt,owner,epoch,known_post,at,diagnostic_v3)
                        SELECT :target,:due,n,:invocation,:attempt,:owner,:epoch,:post,:now,:raw
                        FROM generate_series(1,8) n ORDER BY n ON CONFLICT DO NOTHING"""


# PG16 canonical catalog fingerprint (owner/ACL assessed separately).
_DIAGNOSTIC_CATALOG_SHA = (
    "9b8aaff2e73bcf032e9c9f4302500a14e26fc6bb75df6c183a317287eed0d4cf"
)
_POST_IDENTITY_DIAGNOSTIC_CATALOG_SHA = (
    "4e2c471a7b6fceb6bd1b320dbb756bdec691f5a8b8a1ad75fb8cb9cdc403dbdd"
)
_ALBUM_BLANK_DIAGNOSTIC_CATALOG_SHA = (
    "25b1e6e1aefebd342fce062b8a3b16e405bbfcc1a585a50dfedb829b9fe044a9"
)
_IDENTITY_CATALOG_SHA = (
    "9962c8f17fc8f8fec54b58b15b3a26415ed9cb76d623e127cc29085e9a136a78"
)
_RETENTION_IDENTITY_CATALOG_SHA = (
    "270592677334c468319b236276f3aa02deec43403104116b69d1f127e385c212"
)
_RETENTION_CATALOG_SHA = (
    "dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de"
)
_RETENTION_ADMIN_COMPAT_CATALOG_SHA = (
    "756bf8309d24fe306c87a02dc78ba5439d495a423947e5677999f4151c72cc49"
)
_RETENTION_ADMIN_COMPAT_BODY_SHA = (
    "9774322b1023d2f98eb271e771ef81d6320a697b6c2d218e0fa1ee8014fbcd2c"
)


async def diagnostic_catalog_sha(conn):
    previous = (
        await execute(conn, "SELECT current_setting('search_path')")
    ).scalar_one()
    try:
        await execute(conn, "SELECT set_config('search_path','pg_catalog',true)")
        return (
            await execute(
                conn,
                """
            WITH rel AS (SELECT c.oid,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='publication_f6' AND c.relname IN ('vk_intent','event','vk_verify_observation')),
            rows AS (
                SELECT r.relname,'column' kind,a.attname key,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid)) item
                FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
                UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
                UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
                UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
                UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
            ) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows
        """,
            )
        ).scalar_one()
    finally:
        await execute(
            conn, "SELECT set_config('search_path',:previous,true)", previous=previous
        )


async def diagnostic_schema_ready(conn, *, album=False):
    """Closed runtime prerequisite. Catalog queries only, no diagnostic authority."""
    row = (
        await execute(
            conn,
            """
        SELECT to_regclass('publication_f6.vk_intent') IS NOT NULL,
               to_regclass('publication_f6.event') IS NOT NULL,
               to_regclass('publication_f6.vk_verify_observation') IS NOT NULL
    """,
        )
    ).one()
    if tuple(row) != (True, True, True):
        return False
    catalog = await diagnostic_catalog_sha(conn)
    if album and catalog != _ALBUM_BLANK_DIAGNOSTIC_CATALOG_SHA:
        return False
    if catalog not in (
        _DIAGNOSTIC_CATALOG_SHA,
        _POST_IDENTITY_DIAGNOSTIC_CATALOG_SHA,
        _ALBUM_BLANK_DIAGNOSTIC_CATALOG_SHA,
    ):
        return False
    return (
        (
            await execute(
                conn,
                """
        SELECT
          (SELECT count(*)=3 FROM pg_attribute WHERE NOT attisdropped AND attnum>0 AND NOT attnotnull AND
            ((attrelid='publication_f6.vk_intent'::regclass AND ((attname='diagnostic_reason' AND atttypid='text'::regtype) OR (attname='diagnostic_v3' AND atttypid='bytea'::regtype)))
             OR (attrelid='publication_f6.event'::regclass AND attname='diagnostic_v3' AND atttypid='bytea'::regtype)))
          AND (SELECT count(*)=2 FROM pg_constraint WHERE convalidated AND contype='c' AND
            ((conrelid='publication_f6.vk_intent'::regclass AND conname='vk_intent_diagnostic_v1') OR
             (conrelid='publication_f6.event'::regclass AND conname='event_vk_diagnostic_v1')))
          AND (SELECT count(*)=3 AND bool_and(c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity AND NOT c.relispartition AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)) FROM pg_class c WHERE c.oid IN ('publication_f6.vk_intent'::regclass,'publication_f6.event'::regclass,'publication_f6.vk_verify_observation'::regclass))
          AND (SELECT count(*)=1 FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_language l ON l.oid=p.prolang JOIN pg_class c ON c.oid=t.tgrelid WHERE t.tgrelid='publication_f6.vk_intent'::regclass AND t.tgname='vk_intent_sealed' AND NOT t.tgisinternal AND p.proowner=c.relowner AND l.lanname='plpgsql' AND p.provolatile='v' AND NOT p.prosecdef AND p.proconfig IS NULL)
          AND has_table_privilege('publication_f6.vk_intent','UPDATE')
          AND has_table_privilege('publication_f6.event','INSERT')
          AND has_table_privilege('publication_f6.vk_verify_observation','INSERT')
          AND NOT has_any_column_privilege('publication_f6.vk_verify_observation','SELECT,UPDATE,REFERENCES')
          AND NOT has_table_privilege('publication_f6.vk_verify_observation','DELETE,TRUNCATE,TRIGGER,INSERT WITH GRANT OPTION')
          AND (SELECT NOT pg_has_role(c.relowner,'USAGE') AND NOT c.relrowsecurity
               FROM pg_class c WHERE c.oid='publication_f6.vk_verify_observation'::regclass AND c.relowner=(SELECT relowner FROM pg_class WHERE oid='publication_f6.vk_intent'::regclass) AND c.relowner=(SELECT relowner FROM pg_class WHERE oid='publication_f6.event'::regclass))
    """,
            )
        ).scalar_one()
        is True
    )


# Literal exact catalog query also shipped for the independent migration oracle.
_IDENTITY_CATALOG_SQL = """WITH rel AS (
 SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.relispartition,c.reloptions
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='publication_f6' AND c.relname IN ('vk_identity_policy','vk_identity_observation','vk_identity_read_lifecycle','vk_identity_confirmed','vk_identity_promotion_observed')
), fun AS (
 SELECT p.oid,p.proname,pg_get_function_identity_arguments(p.oid) args,p.prosrc,p.proconfig,p.prosecdef,p.provolatile,p.proparallel,p.proisstrict,p.proleakproof,l.lanname
 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
 WHERE n.nspname='publication_f6' AND (p.proname LIKE 'vk_identity_%' OR p.proname IN ('record_vk_identity_v1','reserve_vk_identity_read_v1','finish_vk_identity_read_unknown_v1'))
), rows AS (
 SELECT r.relname,'relation' kind,r.relname key,jsonb_build_array(r.relkind,r.relpersistence,r.relrowsecurity,r.relforcerowsecurity,r.relispartition,r.reloptions) item FROM rel r
 UNION ALL SELECT r.relname,'column',a.attname,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid))
 FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
 UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
 UNION ALL SELECT f.proname,'function',f.args,jsonb_build_array(f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,f.lanname,pg_get_function_result(f.oid)) FROM fun f
 UNION ALL SELECT c.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc)
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_trigger t ON t.tgrelid=c.oid JOIN pg_proc p ON p.oid=t.tgfoid
 WHERE n.nspname='publication_f6' AND c.relname IN ('appointment','event','vk_verify_observation') AND NOT t.tgisinternal AND t.tgname LIKE 'vk_identity_%'
) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows;
"""


async def identity_catalog_sha(conn):
    previous = (
        await execute(conn, "SELECT current_setting('search_path')")
    ).scalar_one()
    try:
        await execute(conn, "SELECT set_config('search_path','pg_catalog',true)")
        return (await execute(conn, _IDENTITY_CATALOG_SQL)).scalar_one()
    finally:
        await execute(
            conn, "SELECT set_config('search_path',:previous,true)", previous=previous
        )


_RECORD_IDENTITY = "publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text)"
_READ_AVAILABLE = "publication_f6.vk_identity_read_available_v1(text,timestamptz,uuid)"
_RESERVE_IDENTITY = "publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text)"
_FINISH_UNKNOWN_IDENTITY = (
    "publication_f6.finish_vk_identity_read_unknown_v1(text,timestamptz,uuid)"
)


async def retention_catalog_sha(conn, *, normalize_stock=False):
    previous = (
        await execute(conn, "SELECT current_setting('search_path')")
    ).scalar_one()
    try:
        await execute(conn, "SELECT set_config('search_path','pg_catalog',true)")
        query = (
            STOCK_RETENTION_CATALOG_SQL if normalize_stock else _RETENTION_CATALOG_SQL
        )
        return (await execute(conn, query)).scalar_one_or_none()
    finally:
        await execute(
            conn, "SELECT set_config('search_path',:previous,true)", previous=previous
        )


# Exact full catalog modes. A missing admin fence in an extant admin schema
# cannot impersonate the bare mode; the raw intermediate is never admissible.
_RETENTION_ADMIN_MODE_SQL = """SELECT CASE
 WHEN pg_catalog.to_regnamespace('catruler_admin_prep') IS NULL THEN 'bare'
 WHEN (SELECT count(*)=1
       FROM pg_catalog.pg_proc f JOIN pg_catalog.pg_namespace fn ON fn.oid=f.pronamespace
       WHERE fn.nspname='catruler_admin_prep' AND f.proname='appointment_fence_v1')
   AND (SELECT count(*)=4 AND bool_and(
        t.relkind='r' AND t.relpersistence='p' AND t.relowner=n.nspowner AND t.relowner=c.relowner
        AND NOT t.relrowsecurity AND NOT t.relforcerowsecurity AND NOT t.relispartition AND t.reloptions IS NULL
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhrelid=t.oid OR i.inhparent=t.oid)
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid=t.oid AND a.attacl IS NOT NULL)
        AND (SELECT count(*)=7 AND count(DISTINCT x.privilege_type)=7 AND bool_and(
             x.grantee=t.relowner AND x.grantor=t.relowner AND NOT x.is_grantable
             AND x.privilege_type IN ('SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER'))
             FROM pg_catalog.aclexplode(coalesce(t.relacl,pg_catalog.acldefault('r',t.relowner))) x) IS TRUE
        AND (SELECT count(*)=1 AND bool_and(f.proowner=t.relowner AND f.proowner=fn.nspowner
             AND fn.nspname='catruler_admin_prep' AND f.proname='append_only_v1'
             AND (SELECT count(*)=1 AND bool_and(x.grantee=f.proowner AND x.grantor=f.proowner
                      AND x.privilege_type='EXECUTE' AND NOT x.is_grantable)
                  FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) x) IS TRUE)
             FROM pg_catalog.pg_trigger a JOIN pg_catalog.pg_proc f ON f.oid=a.tgfoid
             JOIN pg_catalog.pg_namespace fn ON fn.oid=f.pronamespace
             WHERE a.tgrelid=t.oid AND NOT a.tgisinternal) IS TRUE)
        FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
        JOIN pg_catalog.pg_class c ON c.oid=pg_catalog.to_regclass('publication_f6.appointment')
        WHERE n.nspname='catruler_admin_prep' AND t.relname IN ('grant_v1','consumed_v1','send_admitted_v1','revoked_v1')) IS TRUE
   AND (WITH rel AS (
 SELECT c.oid,c.relname
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='catruler_admin_prep' AND c.relname IN ('grant_v1','consumed_v1','send_admitted_v1','revoked_v1')
), rows AS (
 SELECT r.relname,'column' kind,a.attname key,pg_catalog.jsonb_build_array(a.attnum,a.atttypid::pg_catalog.regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_catalog.pg_get_expr(d.adbin,d.adrelid)) item
 FROM rel r JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,pg_catalog.jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_catalog.pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_catalog.pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'index',i.relname,pg_catalog.jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_catalog.pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_catalog.pg_index x ON x.indrelid=r.oid JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'trigger',t.tgname,pg_catalog.jsonb_build_array(t.tgenabled,t.tgtype,pg_catalog.pg_get_triggerdef(t.oid,false),f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,l.lanname,pg_catalog.pg_get_function_result(f.oid)) FROM rel r JOIN pg_catalog.pg_trigger t ON t.tgrelid=r.oid JOIN pg_catalog.pg_proc f ON f.oid=t.tgfoid JOIN pg_catalog.pg_language l ON l.oid=f.prolang WHERE NOT t.tgisinternal
) SELECT pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows)='a3d6164a7ec04d0ccadd0692912671fb85db48966bed9e735709af7d841f58ab'
   AND (SELECT count(*)=1 AND bool_and(
        f.proowner=c.relowner AND f.proowner=n.nspowner
        AND f.prokind='f' AND f.pronargs=0 AND f.prorettype='pg_catalog.trigger'::pg_catalog.regtype
        AND f.prosecdef AND f.provolatile='v' AND f.proparallel='u' AND NOT f.proisstrict AND NOT f.proleakproof
        AND l.lanname='plpgsql' AND f.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
        AND pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(f.prosrc,'UTF8')),'hex')=:body_sha
        AND t.tgtype=19 AND t.tgenabled='O' AND NOT t.tgisinternal AND t.tgconstraint=0
        AND NOT t.tgdeferrable AND NOT t.tginitdeferred AND t.tgnargs=0
        AND t.tgargs=''::bytea AND t.tgattr=''::pg_catalog.int2vector AND t.tgqual IS NULL
        AND t.tgoldtable IS NULL AND t.tgnewtable IS NULL
        AND (SELECT count(*)=1 AND bool_and(a.grantee=f.proowner AND a.grantor=f.proowner
                     AND a.privilege_type='EXECUTE' AND NOT a.is_grantable)
             FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) a) IS TRUE)
       FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid
       JOIN pg_catalog.pg_proc f ON f.oid=t.tgfoid
       JOIN pg_catalog.pg_namespace n ON n.oid=f.pronamespace
       JOIN pg_catalog.pg_language l ON l.oid=f.prolang
       WHERE c.oid=pg_catalog.to_regclass('publication_f6.appointment')
         AND t.tgname='admin_prep_appointment_fence_v1'
         AND n.nspname='catruler_admin_prep' AND f.proname='appointment_fence_v1') IS TRUE
 THEN 'admin'
 ELSE 'hold' END"""


async def retention_identity_ready(conn, *, require_writer):
    catalog = await retention_catalog_sha(conn, normalize_stock=True)
    previous = (
        await execute(conn, "SELECT current_setting('search_path')")
    ).scalar_one()
    try:
        await execute(conn, "SELECT set_config('search_path','pg_catalog',true)")
        recovery = (await execute(conn, RECOVERY_CATALOG_SQL)).scalar_one()
        mode = (
            await execute(
                conn,
                _RETENTION_ADMIN_MODE_SQL,
                body_sha=_RETENTION_ADMIN_COMPAT_BODY_SHA,
            )
        ).scalar_one()
    finally:
        await execute(
            conn, "SELECT set_config('search_path',:previous,true)", previous=previous
        )
    if not recovery_catalog_admitted(
        recovery,
        catalog,
        mode,
        (
            (_RETENTION_CATALOG_SHA, "bare"),
            (_RETENTION_ADMIN_COMPAT_CATALOG_SHA, "admin"),
        ),
    ):
        return False
    return (
        (
            await execute(
                conn,
                """
      SELECT (SELECT count(*)=4 AND bool_and(
          c.relowner=(SELECT relowner FROM pg_class WHERE oid='publication_f6.vk_intent'::regclass)
          AND NOT pg_has_role(c.relowner,'USAGE')
          AND NOT has_table_privilege(c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
          AND NOT has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES'))
          FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
          WHERE n.nspname='publication_f6' AND c.relname IN ('photo_retention_scope','photo_retention_hold','photo_retention_receipt','photo_retention_confirmed_proof'))
      AND (SELECT p.prosecdef AND p.proowner=(SELECT relowner FROM pg_class WHERE oid='publication_f6.vk_intent'::regclass)
        AND NOT pg_has_role(p.proowner,'USAGE') FROM pg_proc p
        WHERE p.oid='publication_f6.photo_retention_archived_valid(text,timestamptz)'::regprocedure)
      AND (NOT :writer OR has_function_privilege('publication_f6.photo_retention_archived_valid(text,timestamptz)','EXECUTE'))
      AND NOT has_function_privilege('publication_f6.photo_retention_archived_valid(text,timestamptz)','EXECUTE WITH GRANT OPTION')
                """,
                writer=require_writer,
            )
        ).scalar_one()
        is True
    )


async def identity_schema_ready(conn, *, require_writer=True):
    catalog = await identity_catalog_sha(conn)
    if catalog == _RETENTION_IDENTITY_CATALOG_SHA:
        if not await retention_identity_ready(conn, require_writer=require_writer):
            return False
    elif catalog != _IDENTITY_CATALOG_SHA:
        return False
    return (
        (
            await execute(
                conn,
                """
        SELECT current_user=session_user
          AND (NOT :writer OR session_user='catruler_queue_worker')
          AND NOT has_schema_privilege('publication_f6','CREATE')
          AND (SELECT NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls) FROM pg_roles WHERE rolname=current_user)
          AND (SELECT count(*)=5 AND bool_and(c.relowner=(SELECT relowner FROM pg_class WHERE oid='publication_f6.vk_intent'::regclass) AND NOT pg_has_role(c.relowner,'USAGE'))
               FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE n.nspname='publication_f6' AND c.relname IN ('vk_identity_policy','vk_identity_observation','vk_identity_read_lifecycle','vk_identity_confirmed','vk_identity_promotion_observed'))
          AND has_table_privilege('publication_f6.vk_identity_policy','SELECT')
          AND has_table_privilege('publication_f6.vk_identity_confirmed','SELECT')
          AND NOT has_table_privilege('publication_f6.vk_identity_policy','INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES,SELECT WITH GRANT OPTION')
          AND NOT has_any_column_privilege('publication_f6.vk_identity_policy','INSERT,UPDATE,REFERENCES,SELECT WITH GRANT OPTION')
          AND NOT has_table_privilege('publication_f6.vk_identity_observation','SELECT,INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
          AND NOT has_any_column_privilege('publication_f6.vk_identity_observation','SELECT,INSERT,UPDATE,REFERENCES')
          AND NOT has_table_privilege('publication_f6.vk_identity_read_lifecycle','SELECT,INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
          AND NOT has_any_column_privilege('publication_f6.vk_identity_read_lifecycle','SELECT,INSERT,UPDATE,REFERENCES')
          AND NOT has_table_privilege('publication_f6.vk_identity_confirmed','INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES,SELECT WITH GRANT OPTION')
          AND NOT has_any_column_privilege('publication_f6.vk_identity_confirmed','INSERT,UPDATE,REFERENCES,SELECT WITH GRANT OPTION')
          AND NOT has_table_privilege('publication_f6.vk_identity_promotion_observed','SELECT,INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
          AND NOT has_any_column_privilege('publication_f6.vk_identity_promotion_observed','SELECT,INSERT,UPDATE,REFERENCES')
          AND (SELECT count(*)>=2 AND bool_and(p.proowner=(SELECT relowner FROM pg_class WHERE oid='publication_f6.vk_intent'::regclass) AND NOT pg_has_role(p.proowner,'USAGE'))
               FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
               WHERE n.nspname='publication_f6' AND (p.proname LIKE 'vk_identity_%' OR p.proname IN ('record_vk_identity_v1','reserve_vk_identity_read_v1','finish_vk_identity_read_unknown_v1')))
          AND (NOT :writer OR (has_function_privilege(CAST(:record AS text),'EXECUTE') AND has_function_privilege(CAST(:available AS text),'EXECUTE')
            AND has_function_privilege(CAST(:reserve AS text),'EXECUTE') AND has_function_privilege(CAST(:finish AS text),'EXECUTE')))
          AND NOT has_function_privilege(CAST(:record AS text),'EXECUTE WITH GRANT OPTION')
          AND NOT has_function_privilege(CAST(:available AS text),'EXECUTE WITH GRANT OPTION')
          AND NOT has_function_privilege(CAST(:reserve AS text),'EXECUTE WITH GRANT OPTION')
          AND NOT has_function_privilege(CAST(:finish AS text),'EXECUTE WITH GRANT OPTION')
    """,
                writer=require_writer,
                record=_RECORD_IDENTITY,
                available=_READ_AVAILABLE,
                reserve=_RESERVE_IDENTITY,
                finish=_FINISH_UNKNOWN_IDENTITY,
            )
        ).scalar_one()
        is True
    )


class VKQueue(Queue):
    def __init__(
        self,
        engine,
        evidence,
        *,
        admin_send=None,
        diagnostic_scope=None,
        observation_until=None,
        identity_policy=None,
        identity_close_until=None,
    ):
        super().__init__(engine)
        self.evidence = evidence
        self._admin_send = admin_send
        self._diagnostic_scope = diagnostic_scope
        self._observation_until = observation_until
        self._temp_authority = TempAuthority()
        if identity_policy is not None and type(identity_policy) is not IdentityPolicy:
            raise ValueError("invalid publication identity policy")
        self.identity_policy = identity_policy
        self._identity_close_until = identity_close_until
        self._identity_authority = ReadAuthority()

    def diagnostic_capsule(self, lease, stage, ordinal, seq, *, known_post=0):
        try:
            occurrence, invocation = self._diagnostic_scope
            return intent_capsule(
                lease,
                stage,
                ordinal,
                seq,
                known_post=known_post,
                occurrence=occurrence,
                invocation=invocation,
            )
        except Exception:
            return None

    async def _lock(self, conn, e: Evidence, due, state):
        require(type(e) is Evidence and positive(e.epoch) and positive(e.group_id))
        require(await self._gate(conn, e, await self._now(conn)) is not None)
        row = (
            await execute(
                conn,
                f"""
            SELECT a.* FROM publication_f6.appointment a
            WHERE a.target=:target AND a.due=:due AND a.epoch=:epoch
              AND a.wall_group_id=:group AND a.state=:state AND (a.prepare_started OR :state='ready')
              AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL
              AND {(_IDENTITY_PREDECESSOR if self.identity_policy is not None else _PREDECESSOR)} FOR UPDATE OF a
            """,
                target=e.target,
                due=due,
                epoch=e.epoch,
                group=e.group_id,
                state=state,
            )
        ).one_or_none()
        require(row is not None)
        if not row.prepare_started:
            from .ready_transfer import receipt

            require(state == "ready")
            require(
                await receipt(
                    conn,
                    e.target,
                    row.due,
                    self.identity_policy,
                    epoch=e.epoch,
                    group=e.group_id,
                    prepare_at=row.prepare_at,
                    deadline=row.deadline,
                )
                is not None
            )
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
                if await derivative_key(conn, e.target, due):
                    return None
                row, now = await self._lock(conn, e, due, "ready")
                if await stock_marked(
                    conn, e.target, row.due, allow_legacy=self.identity_policy is None
                ):
                    policy = self.identity_policy
                    require(type(policy) is IdentityPolicy and self._admin_send is None)
                    require(
                        (
                            await execute(
                                conn,
                                """
                                SELECT EXISTS (
                                    SELECT FROM publication_f6.vk_identity_policy p
                                    JOIN publication_f6.runtime_arm r USING(target,due,plan_hash)
                                    WHERE (p.target,p.due)=(:target,:due) AND r.enabled
                                      AND (p.occurrence,p.plan_hash,p.source_sha,p.source_tree,
                                           p.installed_oci,p.policy_version)=
                                          (:occurrence,:plan_hash,:source_sha,:source_tree,
                                           :installed_oci,:policy_version)
                                )
                                """,
                                target=e.target,
                                due=row.due,
                                **policy.parameters(),
                            )
                        ).scalar_one()
                        is True
                    )
                from .ready_transfer import receipt

                proof = await receipt(
                    conn,
                    e.target,
                    row.due,
                    self.identity_policy,
                    epoch=e.epoch,
                    group=e.group_id,
                    prepare_at=row.prepare_at,
                    deadline=row.deadline,
                )
                if proof is not None:
                    require(self._admin_send is None)
                    require(proof["caption_hash"] == digest(row.caption.encode()))
                    require(tuple(proof["frame_hashes"]) == tuple(row.frame_hashes))
                material = Material(tuple(row.frames), row.caption)
                attempt = Attempt(uuid4(), e.group_id, material)
                require(tuple(row.frame_hashes) == material.hashes())
                until = min(now + timedelta(seconds=120), row.deadline)
                lease = Lease(e.target, row.due, uuid4(), e.epoch, until, attempt)
                if await derivative_key(conn, e.target, row.due):
                    return None
                if self._admin_send is not None:
                    require(await self._admin_send(conn, lease.owner))
                p = dict(target=e.target, due=row.due, owner=lease.owner, until=until)
                await execute(
                    conn,
                    f"""UPDATE publication_f6.appointment
                    SET state='uploading',owner=:owner,lease_until=:until,prepare_started=true WHERE {_SLOT}""",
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
        except (
            BlockedError,
            ValueError,
            DerivativeHoldError,
            _ClaimBoundaryMovedError,
        ):
            return None

    async def _bound(self, conn, e, due, state, expected=None):
        require(not await derivative_key(conn, e.target, due))
        return await self._bound_stock_rows(conn, e, due, state, expected)

    async def _bound_stock_rows(self, conn, e, due, state, expected=None):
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
        reason = result.reason if type(result.reason) is Reason else None
        raw = (
            self.diagnostic_capsule(
                lease, intent.stage, intent.ordinal or 0, intent.number
            )
            if reason is not None
            else None
        )
        if reason is Reason.TEMP_BLANK:
            # The diagnostic bytes are evidence, not authority to retry.
            # Only the current transport's single-use private receipt may
            # close this exact committed intent as a blank-photo retry.
            require(
                intent.stage == "temp"
                and result.stage is Stage.TEMP
                and result.wire is Wire.STARTED
                and result.outcome is Outcome.RETRYABLE_TEMP
                and positive(intent.ordinal)
                and intent.ordinal <= 4
                and positive(intent.number)
                and intent.number <= 3
                and type(self._diagnostic_scope) is tuple
                and len(self._diagnostic_scope) == 2
            )
            occurrence, invocation = self._diagnostic_scope
            require(
                valid_blank_capsule(
                    raw,
                    lease,
                    intent.ordinal,
                    intent.number,
                    occurrence=occurrence,
                    invocation=invocation,
                )
                is True
                and self._temp_authority.take_blank(lease, intent, decision=raw[-1])
                is True
            )
        changed = await execute(
            conn,
            f"""UPDATE publication_f6.vk_intent
            SET finished_at=:now,outcome=:outcome,grant_outcome=:grant,wire_started=:started,post_id=:post,
                diagnostic_reason=:diagnostic_reason,diagnostic_v3=:diagnostic_v3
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
            diagnostic_reason=reason.value if reason is not None else None,
            diagnostic_v3=raw,
        )
        require(changed.rowcount == 1)

    async def reserve(self, lease: Lease, request: Intent, previous: Intent | None):
        """Close a successful/retryable temp and reserve its successor atomically."""
        require(type(request) is Intent and request.attempt is lease.attempt)
        require(positive(request.number) and request.number <= 3)
        e = await self.evidence()
        blank_successor = False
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
                    require(positive(previous.number) and previous.number <= 3)
                    require(request.number == (previous.number + 1 if retry else 1))
                    if retry:
                        require(
                            type(request.prior) is tuple
                            and type(previous.prior) is tuple
                            and len(request.prior) == len(previous.prior) + 2
                            and type(request.prior[-1]) is StageResult
                            and request.prior[-1].stage is Stage.TEMP
                            and request.prior[-1].wire is Wire.STARTED
                            and request.prior[-1].outcome is Outcome.RETRYABLE_TEMP
                            and type(request.prior[-1].reason) is Reason
                            and request.prior[-1].reason
                            in (Reason.TRANSIENT_HTTP, Reason.TEMP_BLANK)
                            and type(request.prior[-2]) is StageResult
                            and request.prior[-2].stage is Stage.GRANT
                            and request.prior[-2].wire is Wire.STARTED
                            and request.prior[-2].outcome is Outcome.OK
                            and request.prior[-2].reason is Reason.SUCCESS
                        )
                        reason = request.prior[-1].reason
                        blank_successor = reason is Reason.TEMP_BLANK
                        if blank_successor:
                            require(
                                now + timedelta(seconds=18)
                                < min(lease.until, utc(e.expires))
                            )
                    else:
                        reason = Reason.SUCCESS
                    temp = StageResult(
                        Stage.TEMP,
                        Wire.STARTED,
                        Outcome.RETRYABLE_TEMP if retry else Outcome.OK,
                        reason,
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
            margin = timedelta(seconds=18) if blank_successor else timedelta(0)
            require(await self._now(conn) + margin < min(lease.until, utc(e.expires)))
        # Issue a process-local ticket only after the actual transaction
        # context exits successfully. A lost commit ACK cannot start transport.
        if request.stage == "temp":
            require(self._temp_authority.issue(lease, request) is True)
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
        require(
            type(result.outcome) is Outcome
            and type(result.wire) is Wire
            and type(result.reason) is Reason
        )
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
                if result.reason is Reason.TEMP_BLANK:
                    require(
                        intent.number == 3
                        and result.stage is Stage.TEMP
                        and result.wire is Wire.STARTED
                        and result.outcome is Outcome.RETRYABLE_TEMP
                        and type(intent.prior) is tuple
                        and type(result.prior) is tuple
                        and len(result.prior) == len(intent.prior) + 1
                        and type(result.prior[-1]) is StageResult
                        and result.prior[-1].stage is Stage.GRANT
                        and result.prior[-1].wire is Wire.STARTED
                        and result.prior[-1].outcome is Outcome.OK
                        and result.prior[-1].reason is Reason.SUCCESS
                        and result.prior
                        == intent.prior
                        + (
                            StageResult(
                                Stage.GRANT, Wire.STARTED, Outcome.OK, Reason.SUCCESS
                            ),
                        )
                    )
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
                require(self.identity_policy is None)
                require(confirm == (lease, known))
                await execute(
                    conn,
                    f"UPDATE publication_f6.appointment SET state='confirmed' WHERE {_SLOT}",
                    **p,
                )
                await self._event(
                    conn,
                    lease.target,
                    due,
                    now,
                    "confirmed",
                    diagnostic_v3=self.diagnostic_capsule(
                        lease, "verify", 0, 1, known_post=post
                    ),
                )
        return lease, known

    async def identity_read_ticket(self, snapshot):
        """Reserve one durable START; issue a private ticket only after COMMIT ACK."""
        policy = self.identity_policy
        require(
            type(policy) is IdentityPolicy
            and type(snapshot) is tuple
            and len(snapshot) == 2
        )
        expected, known = snapshot
        require(
            type(self._diagnostic_scope) is tuple
            and len(self._diagnostic_scope) == 2
            and self._diagnostic_scope[0] == policy.occurrence
        )
        invocation = self._diagnostic_scope[1]
        require(type(invocation) is UUID and bool(invocation.int))
        require(
            type(self._identity_close_until) in (float,)
            and asyncio.get_running_loop().time() + 3 < self._identity_close_until
        )
        e = await self.evidence()
        async with self.engine.begin() as conn:
            lease, refs, post, now = await self._bound(
                conn, e, expected.due, "accepted", expected
            )
            require(KnownPost(lease.attempt, post, refs) == known)
            p = dict(target=lease.target, due=lease.due, invocation=invocation)
            wall = (
                await execute(
                    conn,
                    """
                SELECT w.reserved_at,w.finished_at,a.accepted_at,a.deadline
                FROM publication_f6.vk_intent w
                JOIN publication_f6.appointment a USING(target,due)
                WHERE w.target=:target AND w.due=:due
                AND w.stage='wall' AND w.ordinal=0 AND w.seq=1
                AND w.outcome='ok' AND w.wire_started AND w.post_id=a.post_id
                AND w.attempt=:attempt AND w.owner=:owner AND w.epoch=:epoch
            """,
                    target=lease.target,
                    due=lease.due,
                    attempt=lease.attempt.key,
                    owner=lease.owner,
                    epoch=lease.epoch,
                )
            ).one_or_none()
            require(wall is not None and all(x is not None for x in wall))
            actual = (
                await execute(
                    conn,
                    """
                SELECT occurrence,plan_hash,source_sha,source_tree,installed_oci,policy_version
                FROM publication_f6.vk_identity_policy WHERE target=:target AND due=:due
            """,
                    target=lease.target,
                    due=lease.due,
                )
            ).one_or_none()
            require(
                tuple(actual or ())
                == (
                    policy.occurrence,
                    policy.plan_hash,
                    policy.source_sha,
                    policy.source_tree,
                    policy.installed_oci,
                    policy.version,
                )
            )
            require(
                (
                    await execute(
                        conn,
                        """
                SELECT publication_f6.vk_identity_read_available_v1(:target,:due,:invocation)
            """,
                        **p,
                    )
                ).scalar_one()
                is True
            )
            now = await self._now(conn)
            deadline = min(lease.until, wall.deadline, utc(e.expires))
            require(now + timedelta(seconds=1) < deadline)
            start_at = (
                await execute(
                    conn,
                    """
                SELECT publication_f6.reserve_vk_identity_read_v1(
                    :target,:due,:invocation,:attempt,:owner,:epoch,:group_id,:known_post,
                    :plan_hash,:occurrence,CAST(:policy_version AS smallint),
                    :source_sha,:source_tree,:installed_oci)
            """,
                    **p,
                    attempt=lease.attempt.key,
                    owner=lease.owner,
                    epoch=lease.epoch,
                    group_id=lease.attempt.group,
                    known_post=post,
                    **policy.parameters(),
                )
            ).scalar_one()
            require(
                type(start_at) is datetime
                and wall.accepted_at <= utc(start_at) < deadline
            )
        # Do not issue inside the transaction. A lost START COMMIT ACK leaves
        # no ticket/no wire and never permits another reservation.
        return self._identity_authority.issue(
            snapshot,
            invocation,
            wall.reserved_at,
            wall.accepted_at,
            wall.finished_at,
            start_at,
            deadline,
            min(
                self._identity_close_until,
                asyncio.get_running_loop().time()
                + max(
                    0,
                    (
                        deadline - max(utc(start_at), datetime.now(start_at.tzinfo))
                    ).total_seconds(),
                ),
            ),
        )

    async def record_identity(self, snapshot, ticket, receipt):
        """Consume the exact transport receipt; a lost ACK is never a new read."""
        policy = self.identity_policy
        require(type(policy) is IdentityPolicy)
        receipt = self._identity_authority.consume(snapshot, ticket, receipt)
        expected, known = snapshot
        e = await self.evidence()
        async with self.engine.begin() as conn:
            lease, refs, post, now = await self._bound(
                conn, e, expected.due, "accepted", expected
            )
            require(
                KnownPost(lease.attempt, post, refs) == known
                and now < min(lease.until, ticket.deadline, utc(e.expires))
            )
            matched = receipt.refs == refs
            if receipt.refs is not None:
                require(receipt.proof_bits == 15)
            p = dict(
                target=lease.target,
                due=lease.due,
                invocation=ticket.invocation,
                attempt=lease.attempt.key,
                owner=lease.owner,
                epoch=lease.epoch,
                group_id=lease.attempt.group,
                known_post=post,
                **policy.parameters(),
                expected_ref_digest=digest_refs(refs),
                observed_refs=(
                    [value for ref in receipt.refs for value in (ref.owner, ref.photo)]
                    if receipt.refs is not None
                    else None
                ),
                publication_status=receipt.publication,
                content_status="exact_ref_match" if matched else "unverified",
                reason=(
                    "exact_refs"
                    if matched
                    else (
                        "refs_differ" if receipt.refs is not None else "unverified_read"
                    )
                ),
                wall_reserved_at=ticket.reserved_at,
                accepted_at=ticket.accepted_at,
                wall_finished_at=ticket.wall_finished_at,
                read_started_at=receipt.started,
                read_finished_at=receipt.finished,
                read_elapsed_ms=receipt.elapsed_ms,
                provider_post_date=receipt.provider_date,
                proof_bits=receipt.proof_bits,
                caption_sha=digest(lease.attempt.material.caption.encode()),
            )
            # Once dispatch begins, failure or lost COMMIT ACK is unknown.
            # Never write an alternate terminal after this point.
            self._identity_authority.dispatch(ticket)
            result = (
                await execute(
                    conn,
                    """
                SELECT publication_f6.record_vk_identity_v1(
                    :target,:due,:invocation,:attempt,:owner,:epoch,:group_id,:known_post,
                    :plan_hash,:occurrence,CAST(:policy_version AS smallint),
                    :source_sha,:source_tree,:installed_oci,:expected_ref_digest,
                    CAST(:observed_refs AS bigint[]),:publication_status,:content_status,:reason,
                    :wall_reserved_at,:accepted_at,:wall_finished_at,:read_started_at,:read_finished_at,
                    :read_elapsed_ms,:provider_post_date,CAST(:proof_bits AS smallint),:caption_sha)
            """,
                    **p,
                )
            ).scalar_one()
            require(result == ("confirmed" if receipt.refs is not None else "recorded"))
        if receipt.refs is None:
            return "accepted_unverified"
        return "confirmed" if matched else "confirmed_unverified"

    async def finish_identity_unknown(self, snapshot, ticket):
        """One bounded terminal write only for an acknowledged, never-recorded START.

        If this cannot commit, START alone is visibly unresolved. No retry,
        forced reconciliation, or successor is authorized.
        """
        try:
            self._identity_authority.abandon(snapshot, ticket)
            expected, known = snapshot
            async with asyncio.timeout(1):
                e = await self.evidence()
                async with self.engine.begin() as conn:
                    await execute(conn, "SET LOCAL lock_timeout='100ms'")
                    await execute(conn, "SET LOCAL statement_timeout='500ms'")
                    lease, refs, post, now = await self._bound(
                        conn, e, expected.due, "accepted", expected
                    )
                    require(
                        KnownPost(lease.attempt, post, refs) == known
                        and now < min(lease.until, ticket.deadline, utc(e.expires))
                    )
                    require(
                        (
                            await execute(
                                conn,
                                """
                        SELECT publication_f6.finish_vk_identity_read_unknown_v1(:target,:due,:invocation)
                    """,
                                target=lease.target,
                                due=lease.due,
                                invocation=ticket.invocation,
                            )
                        ).scalar_one()
                        is True
                    )
            return True
        except Exception:
            return False

    def observation_slack(self):
        try:
            return (
                type(self._observation_until) in (float,)
                and asyncio.get_running_loop().time() + 3 <= self._observation_until
            )
        except Exception:
            return False

    async def observe_unmatched(self, snapshot):
        """Best effort negative observation only; never authorization or retry."""
        try:
            if self.identity_policy is not None or not self.observation_slack():
                return
            expected, known = snapshot
            raw = self.diagnostic_capsule(
                expected, "verify", 0, 1, known_post=known.post
            )
            if raw is None:
                return
            packet = decode_capsule(raw)
            if (
                packet.records[0].marks & (Mark.MATCH | Mark.CONFIRMED)
                or packet.records[0].failure is Failure.CANCELLED
                or asyncio.current_task().cancelling()
            ):
                return
            async with asyncio.timeout(1):
                e = await self.evidence()
                async with self.engine.begin() as conn:
                    await execute(conn, "SET LOCAL lock_timeout='100ms'")
                    await execute(conn, "SET LOCAL statement_timeout='500ms'")
                    lease, refs, post, now = await self._bound(
                        conn, e, expected.due, "accepted", expected
                    )
                    require(KnownPost(lease.attempt, post, refs) == known)
                    receipt = (
                        await execute(
                            conn,
                            "SELECT v.post_id,a.deadline FROM publication_f6.vk_intent v JOIN publication_f6.appointment a USING(target,due) WHERE v.target=:target AND v.due=:due AND v.stage='wall' AND v.outcome='ok'",
                            target=lease.target,
                            due=lease.due,
                        )
                    ).one_or_none()
                    require(receipt is not None and post == receipt.post_id)
                    now = await self._now(conn)
                    require(
                        now + timedelta(seconds=1)
                        < min(receipt.deadline, utc(e.expires))
                    )
                    require(self.observation_slack())
                    changed = await execute(
                        conn,
                        _INSERT_OBSERVATION,
                        target=lease.target,
                        due=lease.due,
                        invocation=packet.run,
                        attempt=lease.attempt.key,
                        owner=lease.owner,
                        epoch=lease.epoch,
                        post=post,
                        now=now,
                        raw=raw,
                    )
                    require(changed.rowcount in (0, 1))
        except Exception:
            return
