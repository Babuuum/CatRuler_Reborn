"""Dormant derivative marker, exact key only. No provider or authority."""

from sqlalchemy import text


class DerivativeHoldError(Exception):
    """Incomplete or unexpected marker contract never permits stock fallback."""


_MARKER_BODY_SHA = "cfe4b3aa654bc6a9c39525ec9170337d7957518e669af93e3a4d359df1e0febb"


async def derivative_key(conn, target, due) -> bool:
    shape = (
        await conn.execute(
            text(
                """
        SELECT to_regclass('publication_f6.derivative_admission_v2') IS NOT NULL,
               to_regprocedure('publication_f6.is_derivative_key_v2(text,timestamp with time zone)') IS NOT NULL
    """
            )
        )
    ).one()
    if tuple(shape) == (False, False):
        return False
    if tuple(shape) != (True, True):
        raise DerivativeHoldError("derivative_marker_incomplete")
    valid = (
        await conn.execute(
            text(
                """
        SELECT EXISTS (
            SELECT FROM pg_proc f JOIN pg_namespace n ON n.oid=f.pronamespace
            JOIN pg_class c ON c.oid=to_regclass('publication_f6.derivative_admission_v2')
            JOIN pg_language l ON l.oid=f.prolang
            WHERE f.oid=to_regprocedure('publication_f6.is_derivative_key_v2(text,timestamp with time zone)')
                AND f.proowner=c.relowner AND f.proowner=n.nspowner AND c.relnamespace=n.oid
                AND f.prosecdef AND f.provolatile='s' AND l.lanname='sql'
                AND f.prorettype='boolean'::regtype AND NOT f.proretset AND NOT f.proisstrict
                AND f.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
                AND encode(sha256(convert_to(f.prosrc,'UTF8')),'hex')=:body
                AND (SELECT count(*)=2 AND bool_and(x.grantor=f.proowner AND NOT x.is_grantable
                        AND x.privilege_type='EXECUTE' AND (x.grantee=f.proowner OR pg_get_userbyid(x.grantee)='catruler_queue_worker'))
                    FROM aclexplode(coalesce(f.proacl,acldefault('f',f.proowner))) x) IS TRUE
                AND NOT has_table_privilege('catruler_queue_worker',c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE')
                AND has_function_privilege(current_user,f.oid,'EXECUTE')
        )
    """
            ),
            {"body": _MARKER_BODY_SHA},
        )
    ).scalar_one()
    if valid is not True:
        raise DerivativeHoldError("derivative_marker_untrusted")
    result = (
        await conn.execute(
            text("SELECT publication_f6.is_derivative_key_v2(:target,:due)"),
            {"target": target, "due": due},
        )
    ).scalar_one()
    if type(result) not in (bool,):
        raise DerivativeHoldError("derivative_marker_invalid")
    return result
