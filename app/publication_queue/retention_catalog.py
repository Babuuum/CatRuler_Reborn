"""Exact baseline fingerprints for the queue photo retention catalog."""

# Exact catalog query also shipped for the migration and isolated oracle.
RETENTION_CATALOG_SQL = """WITH rel AS (
 SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.relispartition,c.reloptions
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='publication_f6' AND c.relname IN ('appointment','generation_item','photo_retention_scope','photo_retention_hold','photo_retention_receipt','photo_retention_confirmed_proof')
), fun AS (
 SELECT p.oid,p.proname,pg_get_function_identity_arguments(p.oid) args,p.prosrc,p.proconfig,p.prosecdef,p.provolatile,p.proparallel,p.proisstrict,p.proleakproof,l.lanname
 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
 WHERE n.nspname='publication_f6' AND (p.proname LIKE 'photo_retention_%' OR p.proname IN ('expire_photo_bytes_v1','assert_sealed_manifest','seal_generation_item','vk_identity_confirm_guard'))
), rows AS (
 SELECT r.relname,'relation' kind,r.relname key,jsonb_build_array(r.relkind,r.relpersistence,r.relrowsecurity,r.relforcerowsecurity,r.relispartition,r.reloptions) item FROM rel r
 UNION ALL SELECT r.relname,'column',a.attname,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid))
 FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
 UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
 UNION ALL SELECT f.proname,'function',f.args,jsonb_build_array(f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,f.lanname,pg_get_function_result(f.oid)) FROM fun f

) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows;
"""


# Compare the deployed stock leaf before normalizing the single trigger row.
# The complete remaining catalog must still equal one of the original pins.
_STOCK_KEY_EXACT_SQL = """(SELECT m.proowner=n.nspowner AND m.prokind='f'
            AND m.prorettype='boolean'::regtype AND NOT m.proretset AND m.prosecdef
            AND m.provolatile='s' AND m.proparallel='u' AND NOT m.proisstrict
            AND NOT m.proleakproof AND l.lanname='sql'
            AND m.proargnames=ARRAY['p_target','p_due']::text[]
            AND m.proargmodes IS NULL AND m.pronargdefaults=0 AND m.prosqlbody IS NULL
            AND m.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
            AND encode(sha256(convert_to(m.prosrc,'UTF8')),'hex')=
                '81276d73a4ed7def1b64ae0caebacb7b9570d951beec5aa4250e6b2c4b1d7cbc'
          FROM pg_proc m JOIN pg_namespace n ON n.oid=m.pronamespace
          JOIN pg_language l ON l.oid=m.prolang
          WHERE m.oid=to_regprocedure('publication_f6.is_stock_key_v1(text,timestamptz)')) IS TRUE"""

_STOCK_SEAL_CTES = (
    """WITH stock_candidates AS (
 SELECT t.oid, (
   c.oid=to_regclass('publication_f6.appointment') AND t.tgname='stock_check_ordered_seal'
   AND t.tgtype=19 AND t.tgenabled='O' AND NOT t.tgisinternal AND t.tgparentid=0
   AND t.tgconstraint=0 AND t.tgconstrrelid=0 AND t.tgconstrindid=0
   AND NOT t.tgdeferrable AND NOT t.tginitdeferred AND t.tgnargs=0
   AND t.tgargs=''::bytea AND t.tgattr::text=a.attnum::text AND t.tgqual IS NULL
   AND t.tgoldtable IS NULL AND t.tgnewtable IS NULL
   AND n.nspname='publication_f6' AND f.proname='stock_seal_guard_v1'
   AND (SELECT count(*)=1 FROM pg_proc p
        WHERE (p.pronamespace,p.proname)=(f.pronamespace,f.proname))
   AND f.proowner=c.relowner AND f.proowner=n.nspowner
   AND f.prokind='f' AND f.pronargs=0 AND f.prorettype='trigger'::regtype AND NOT f.proretset
   AND f.prosecdef AND f.provolatile='v' AND f.proparallel='u'
   AND NOT f.proisstrict AND NOT f.proleakproof AND l.lanname='plpgsql'
   AND f.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
   AND encode(sha256(convert_to(f.prosrc,'UTF8')),'hex')=
       '0dd5b314dec964f186cc8a668c19d44a3303f004befbb6ca73cf18f603f3ff5d'
   AND (SELECT count(*)=1 AND bool_and(x.grantee=f.proowner AND x.grantor=f.proowner
              AND x.privilege_type='EXECUTE' AND NOT x.is_grantable)
        FROM aclexplode(coalesce(f.proacl,acldefault('f',f.proowner))) x) IS TRUE
 ) IS TRUE AS exact
 FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
 JOIN pg_proc f ON f.oid=t.tgfoid JOIN pg_namespace n ON n.oid=f.pronamespace
 JOIN pg_language l ON l.oid=f.prolang
 LEFT JOIN pg_attribute a ON a.attrelid=c.oid AND a.attname='state' AND NOT a.attisdropped
 WHERE (c.oid=to_regclass('publication_f6.appointment') AND t.tgname='stock_check_ordered_seal')
    OR (n.nspname='publication_f6' AND f.proname='stock_seal_guard_v1')
), stock_seal AS (
 SELECT CASE
   WHEN count(*)=1 AND bool_and(exact)
     AND to_regclass('publication_f6.stock_plan') IS NOT NULL
     AND to_regclass('publication_f6.stock_scope') IS NOT NULL
     AND to_regclass('publication_f6.stock_attempt') IS NOT NULL
     AND to_regclass('publication_f6.stock_allowance') IS NOT NULL
     AND to_regclass('publication_f6.stock_probe') IS NOT NULL
     AND """
    + _STOCK_KEY_EXACT_SQL
    + """
     THEN 'stock'
   WHEN count(*)=0
     AND to_regclass('publication_f6.stock_plan') IS NULL
     AND to_regclass('publication_f6.stock_scope') IS NULL
     AND to_regclass('publication_f6.stock_attempt') IS NULL
     AND to_regclass('publication_f6.stock_allowance') IS NULL
     AND to_regclass('publication_f6.stock_probe') IS NULL
     AND to_regprocedure('publication_f6.is_stock_key_v1(text,timestamptz)') IS NULL
     AND NOT EXISTS (
         SELECT FROM pg_proc f JOIN pg_namespace n ON n.oid=f.pronamespace
         WHERE n.nspname='publication_f6' AND f.proname='stock_seal_guard_v1')
     THEN 'legacy'
   ELSE 'hold' END AS mode
 FROM stock_candidates
), rel AS ("""
)

STOCK_RETENTION_CATALOG_SQL = (
    RETENTION_CATALOG_SQL.replace("WITH rel AS (", _STOCK_SEAL_CTES, 1)
    .replace(
        "WHERE NOT t.tgisinternal",
        """WHERE NOT t.tgisinternal AND NOT EXISTS (
            SELECT FROM stock_candidates s JOIN stock_seal seal ON seal.mode='stock'
            WHERE s.oid=t.oid AND s.exact
        )""",
        1,
    )
    .replace("FROM rows;", "FROM rows HAVING (SELECT mode FROM stock_seal)<>'hold';", 1)
)

# F16: independently reproduced PG16 recovery definition, not an ACL pin.
RECOVERY_DEFINITION_SQL = """WITH ns AS (SELECT oid,nspowner FROM pg_namespace WHERE nspname='publication_f6'),
rel AS (SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.relispartition,c.reloptions,c.relowner=ns.nspowner own
  FROM pg_class c JOIN ns ON c.relnamespace=ns.oid WHERE c.relname IN ('stock_ready_transfer_v1','ready_transfer_candidate_v1','ready_transfer_retired_valid_v1','ready_transfer_valid_v1','retired_control_valid') OR (c.relname LIKE 'ready_transfer_%' AND c.relkind IN ('r','v','m','p','f'))),
fun AS (SELECT p.oid,p.proname,pg_get_function_identity_arguments(p.oid) args,p.prosrc,p.proconfig,p.prosecdef,p.provolatile,p.proparallel,p.proisstrict,p.proleakproof,p.prokind,p.proretset,p.pronargdefaults,p.proowner=ns.nspowner own,l.lanname
  FROM pg_proc p JOIN ns ON p.pronamespace=ns.oid JOIN pg_language l ON l.oid=p.prolang WHERE p.proname LIKE 'ready_transfer_%' OR p.proname IN ('is_ready_transfer_key_v1','stock_scope_new_v1','stock_seal_guard_v1')),
rows AS (
 SELECT relname,'relation' kind,relname key,jsonb_build_array(relkind,relpersistence,relrowsecurity,relforcerowsecurity,relispartition,reloptions,own) item FROM rel
 UNION ALL SELECT r.relname,'column',a.attname,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid)) FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
 UNION ALL SELECT f.proname,'function',f.args,jsonb_build_array(f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,f.prokind,f.proretset,f.pronargdefaults,f.own,f.lanname,pg_get_function_result(f.oid)) FROM fun f
 UNION ALL SELECT c.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),t.tgdeferrable,t.tginitdeferred,t.tgtype,p.prosecdef,p.prosrc) FROM pg_class c JOIN ns ON c.relnamespace=ns.oid JOIN pg_trigger t ON t.tgrelid=c.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal AND (t.tgname LIKE '%ready_transfer%' OR t.tgname IN ('stock_check_transfer_seal','stock_check_ordered_seal','stock_scope_new'))
 UNION ALL SELECT r.relname,'trigger_extra',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),t.tgdeferrable,t.tginitdeferred,t.tgtype,p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal AND t.tgname NOT LIKE '%ready_transfer%'
 UNION ALL SELECT 'retired_control','constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM pg_constraint c WHERE c.conrelid=to_regclass('publication_f6.retired_control') AND c.conname='retired_control_reason_check'
) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows;
"""
RECOVERY_DEFINITION_SHA = (
    "c68e77acc11b6ccded0df8266c2541c832d581a2cd91e9428e3029d710a53855"
)
RECOVERY_RAW_RETENTION_SHA = (
    "4d33c29d8281405543e6f4a56d0215d10fa42d3f9e05ceef4e16b8943815b3c8"
)

# The archive addition has an independent complete catalog pin. Legacy and
# existing recovery-mode definitions remain byte-exact and supported.
INCIDENT_DEFINITION_SQL = (
    RECOVERY_DEFINITION_SQL.replace(
        "(c.relname LIKE 'ready_transfer_%' AND c.relkind IN ('r','v','m','p','f'))",
        "((c.relname LIKE 'ready_transfer_%' OR c.relname LIKE 'accepted_incident_%') AND c.relkind IN ('r','v','m','p','f'))",
        1,
    )
    .replace(
        "p.proname LIKE 'ready_transfer_%' OR p.proname IN",
        "p.proname LIKE 'ready_transfer_%' OR p.proname LIKE 'accepted_incident_%' OR p.proname IN",
        1,
    )
    .replace(
        "t.tgname LIKE '%ready_transfer%' OR t.tgname IN",
        "t.tgname LIKE '%ready_transfer%' OR t.tgname LIKE 'accepted_incident_%' OR t.tgname IN",
        1,
    )
)
INCIDENT_DEFINITION_SHA = (
    "0b5413874b1a1e2d522296906317c9da6412986b29f080092c855b6d7fd5d62e"
)
_INCIDENT_PRESENT_SQL = """EXISTS(SELECT FROM pg_class c JOIN ns ON c.relnamespace=ns.oid WHERE c.relname LIKE 'accepted_incident_%' AND c.relkind IN ('r','v','m','p','f')) OR EXISTS(SELECT FROM pg_proc p JOIN ns ON p.pronamespace=ns.oid WHERE p.proname LIKE 'accepted_incident_%') OR EXISTS(SELECT FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN ns ON c.relnamespace=ns.oid WHERE t.tgname LIKE 'accepted_incident_%')"""
_INCIDENT_ACL_SQL = """
 AND (SELECT count(*)=3 AND bool_and(c.relowner=ns.nspowner
  AND NOT EXISTS(SELECT FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attacl IS NOT NULL)
  AND NOT EXISTS(SELECT FROM aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) x WHERE x.grantee<>c.relowner OR x.grantor<>c.relowner OR x.is_grantable)
  AND NOT has_table_privilege(to_regrole('catruler_queue_worker'),c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
  AND NOT has_any_column_privilege(to_regrole('catruler_queue_worker'),c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
  AND NOT has_table_privilege(to_regrole('catruler_photo_retention_runner'),c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
  AND NOT has_any_column_privilege(to_regrole('catruler_photo_retention_runner'),c.oid,'SELECT,INSERT,UPDATE,REFERENCES'))
  FROM pg_class c CROSS JOIN ns WHERE c.relnamespace=ns.oid AND c.relname LIKE 'accepted_incident_%' AND c.relkind IN ('r','v','m','p','f')) IS TRUE
 AND (SELECT count(*)=5 AND bool_and(p.proowner=ns.nspowner
  AND NOT EXISTS(SELECT FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) x
    WHERE x.grantor<>p.proowner OR x.is_grantable OR (x.grantee<>p.proowner AND NOT (
      p.proname='accepted_incident_retired_rows_v1' AND x.privilege_type='EXECUTE'
      AND (x.grantee=to_regrole('catruler_queue_worker') OR coalesce(x.grantee=to_regrole('catruler_expiry_owner'),false)))))
  AND has_function_privilege(to_regrole('catruler_queue_worker'),p.oid,'EXECUTE')=(p.proname='accepted_incident_retired_rows_v1')
  AND (to_regrole('catruler_expiry_owner') IS NULL OR has_function_privilege(to_regrole('catruler_expiry_owner'),p.oid,'EXECUTE')=(p.proname='accepted_incident_retired_rows_v1'))
  AND NOT has_function_privilege(to_regrole('catruler_photo_retention_runner'),p.oid,'EXECUTE'))
  FROM pg_proc p CROSS JOIN ns WHERE p.pronamespace=ns.oid AND p.proname LIKE 'accepted_incident_%') IS TRUE
"""

# V4 extends the exact incident catalog, retaining the old v1/v3 pins.
PREWALL_DEFINITION_SQL = (
    INCIDENT_DEFINITION_SQL.replace(
        "OR c.relname LIKE 'accepted_incident_%')",
        "OR c.relname LIKE 'accepted_incident_%' OR c.relname LIKE 'prewall_archive_%' OR c.relname='stock_daily_regrant_v2')",
        1,
    )
    .replace(
        "OR p.proname LIKE 'accepted_incident_%' OR p.proname IN",
        "OR p.proname LIKE 'accepted_incident_%' OR p.proname LIKE 'prewall_archive_%' OR p.proname='stock_daily_regrant_guard_v2' OR p.proname IN",
        1,
    )
    .replace(
        "OR t.tgname LIKE 'accepted_incident_%' OR t.tgname IN",
        "OR t.tgname LIKE 'accepted_incident_%' OR t.tgname LIKE 'prewall_archive_%' OR t.tgname IN",
        1,
    )
)
PREWALL_DEFINITION_SHA = (
    "cb1f3bf345459a240446ab2f5176e1e057aefb09a8924a1e783cfa31acf0dda4"
)
PREPARATION_DEFINITION_SHA = (
    "4d0311fb4198cbbb28a93ca4282d1369849c1bb7d2a0b1e302ca21226a26804b"
)
_PREWALL_PRESENT_SQL = _INCIDENT_PRESENT_SQL.replace(
    "accepted_incident_", "prewall_archive_"
)
_PREWALL_ACL_SQL = _INCIDENT_ACL_SQL.replace("accepted_incident_", "prewall_archive_")

# A single scalar works with SQLAlchemy and asyncpg. Call under pg_catalog.
# Presence is deliberately broader than the fingerprint's expected object set.
RECOVERY_CATALOG_SQL = (
    """WITH ns AS (
 SELECT oid,nspowner FROM pg_namespace WHERE nspname='publication_f6'
), rel AS (
 SELECT c.* FROM pg_class c JOIN ns ON c.relnamespace=ns.oid
 WHERE c.relname LIKE '%ready_transfer%' AND c.relkind IN ('r','v','m','p','f')
), fun AS (
 SELECT p.* FROM pg_proc p JOIN ns ON p.pronamespace=ns.oid
 WHERE p.proname LIKE '%ready_transfer%'
), present AS (
 SELECT EXISTS(SELECT FROM rel) OR EXISTS(SELECT FROM fun) OR EXISTS(
 SELECT FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
 JOIN ns ON c.relnamespace=ns.oid
 WHERE t.tgname LIKE '%ready_transfer%' OR t.tgname='stock_check_transfer_seal') AS yes
) SELECT CASE WHEN NOT (SELECT yes FROM present) THEN 'absent'
 WHEN to_regnamespace('catruler_admin_prep') IS NULL
 AND to_regrole('catruler_queue_worker') IS NOT NULL AND to_regrole('catruler_photo_retention_runner') IS NOT NULL
 AND """
    + _STOCK_KEY_EXACT_SQL
    + """
 AND (SELECT r.relowner=ns.nspowner
      AND has_table_privilege(to_regrole('catruler_queue_worker'),r.oid,'SELECT')
      AND NOT has_table_privilege(to_regrole('catruler_queue_worker'),r.oid,
       'SELECT WITH GRANT OPTION,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
      AND NOT has_any_column_privilege(to_regrole('catruler_queue_worker'),r.oid,
       'SELECT WITH GRANT OPTION,INSERT,UPDATE,REFERENCES')
      FROM pg_class r JOIN ns ON r.relnamespace=ns.oid
      WHERE r.relname='retired_control_valid') IS TRUE
 AND ("""
    + RETENTION_CATALOG_SQL.rstrip().removesuffix(";")
    + """)='"""
    + RECOVERY_RAW_RETENTION_SHA
    + """'
 AND ((NOT ("""
    + _INCIDENT_PRESENT_SQL
    + """) AND NOT ("""
    + _PREWALL_PRESENT_SQL
    + """) AND ("""
    + RECOVERY_DEFINITION_SQL.rstrip().removesuffix(";")
    + """)='"""
    + RECOVERY_DEFINITION_SHA
    + """') OR (("""
    + _INCIDENT_PRESENT_SQL
    + """) AND ("""
    + INCIDENT_DEFINITION_SQL.rstrip().removesuffix(";")
    + """)='"""
    + INCIDENT_DEFINITION_SHA
    + """' AND NOT ("""
    + _PREWALL_PRESENT_SQL
    + """)"""
    + _INCIDENT_ACL_SQL
    + """) OR (("""
    + _INCIDENT_PRESENT_SQL
    + """) AND ("""
    + _PREWALL_PRESENT_SQL
    + """) AND ("""
    + PREWALL_DEFINITION_SQL.rstrip().removesuffix(";")
    + """) IN ('"""
    + PREWALL_DEFINITION_SHA
    + """','"""
    + PREPARATION_DEFINITION_SHA
    + """')"""
    + _INCIDENT_ACL_SQL
    + _PREWALL_ACL_SQL
    + """))
 AND (SELECT count(*)=4 AND bool_and(
   r.relowner=ns.nspowner
   AND NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=r.oid AND a.attacl IS NOT NULL)
   AND (SELECT count(*) FILTER (WHERE x.grantee<>r.relowner)=
         CASE WHEN r.relname='ready_transfer_valid_v1' THEN 1 ELSE 0 END
        AND bool_and(x.grantor=r.relowner AND (
          x.grantee=r.relowner OR
          (x.grantee=to_regrole('catruler_queue_worker') AND r.relname='ready_transfer_valid_v1'
           AND x.privilege_type='SELECT' AND NOT x.is_grantable)))
        FROM aclexplode(coalesce(r.relacl,acldefault('r',r.relowner))) x) IS TRUE
   AND NOT has_table_privilege(to_regrole('catruler_photo_retention_runner'),r.oid,
       'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
   AND NOT has_any_column_privilege(to_regrole('catruler_photo_retention_runner'),r.oid,'SELECT,INSERT,UPDATE,REFERENCES')
   AND (r.relname='ready_transfer_valid_v1' OR (
       NOT has_table_privilege(to_regrole('catruler_queue_worker'),r.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
       AND NOT has_any_column_privilege(to_regrole('catruler_queue_worker'),r.oid,'SELECT,INSERT,UPDATE,REFERENCES')))
   AND NOT has_table_privilege(to_regrole('catruler_queue_worker'),r.oid,'SELECT WITH GRANT OPTION')
   AND NOT has_any_column_privilege(to_regrole('catruler_queue_worker'),r.oid,'SELECT WITH GRANT OPTION')
   AND NOT has_table_privilege(to_regrole('catruler_queue_worker'),r.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
   AND NOT has_any_column_privilege(to_regrole('catruler_queue_worker'),r.oid,'INSERT,UPDATE,REFERENCES')
 ) FROM rel r CROSS JOIN ns) IS TRUE
 AND (SELECT bool_and(f.proowner=ns.nspowner AND
   (SELECT count(*) FILTER (WHERE x.grantee<>f.proowner)=
       CASE WHEN f.proname='is_ready_transfer_key_v1' THEN 1 ELSE 0 END
    AND bool_and(x.grantor=f.proowner AND (x.grantee=f.proowner OR
       (f.proname='is_ready_transfer_key_v1' AND x.grantee=to_regrole('catruler_queue_worker')
        AND x.privilege_type='EXECUTE' AND NOT x.is_grantable)))
    FROM aclexplode(coalesce(f.proacl,acldefault('f',f.proowner))) x) IS TRUE
   AND NOT has_function_privilege(to_regrole('catruler_queue_worker'),f.oid,'EXECUTE WITH GRANT OPTION')
   AND NOT has_function_privilege(to_regrole('catruler_photo_retention_runner'),f.oid,'EXECUTE')
   AND (f.proname='is_ready_transfer_key_v1' OR NOT has_function_privilege(to_regrole('catruler_queue_worker'),f.oid,'EXECUTE'))
 ) FROM fun f CROSS JOIN ns) IS TRUE
 THEN 'recovery' ELSE 'hold' END;
"""
)


def recovery_catalog_admitted(status, catalog, mode, accepted):
    """Recovery never widens the original bare/admin admission pairs."""
    if status == "absent":
        return (catalog, mode) in accepted
    return status == "recovery" and mode == "bare"
