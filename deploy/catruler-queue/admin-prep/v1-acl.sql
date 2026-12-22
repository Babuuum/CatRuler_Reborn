-- DBA-only skeleton. The exact already admitted pair is passed explicitly as
-- psql identifiers, not created or widened by this release.
BEGIN;
SELECT set_config('catruler_admin_prep.worker', :'queue_worker', true);
DO $gate$
DECLARE
    worker name := current_setting('catruler_admin_prep.worker');
    u record;
BEGIN
   IF worker = 'catruler_queue_admin' THEN RAISE EXCEPTION 'admin prep roles must differ'; END IF;
   FOR u IN SELECT * FROM pg_roles WHERE rolname IN ('catruler_queue_admin',worker) LOOP
       IF NOT u.rolcanlogin OR u.rolinherit OR u.rolsuper OR u.rolcreatedb OR u.rolcreaterole
          OR u.rolreplication OR u.rolbypassrls OR EXISTS (
             SELECT 1 FROM pg_auth_members m WHERE m.member=u.oid
          ) OR EXISTS (
             SELECT 1 FROM pg_namespace n WHERE n.nspname='catruler_admin_prep' AND n.nspowner=u.oid
          ) OR has_schema_privilege(u.oid,'catruler_admin_prep','CREATE')
       THEN RAISE EXCEPTION 'admin prep role is not isolated'; END IF;
   END LOOP;
   IF 2 <> (SELECT count(*) FROM pg_roles WHERE rolname IN ('catruler_queue_admin',worker))
   THEN RAISE EXCEPTION 'admin prep role not available'; END IF;
END
$gate$;
GRANT USAGE ON SCHEMA catruler_admin_prep TO catruler_queue_admin, :"queue_worker";
GRANT EXECUTE ON FUNCTION catruler_admin_prep.issue_v1(uuid,uuid,text,timestamptz,
    integer,bigint,text,text,text,text,text,name,timestamptz),
    catruler_admin_prep.revoke_v1(uuid) TO catruler_queue_admin;
GRANT EXECUTE ON FUNCTION catruler_admin_prep.claim_v1(uuid,uuid,text,timestamptz,
    integer,bigint,text,text,text,text,text,timestamptz,timestamptz),
    catruler_admin_prep.proof_v1(uuid,uuid,text,timestamptz,integer,bigint,text,text,text,
       text,text,uuid,timestamptz,timestamptz,date,boolean),
    catruler_admin_prep.send_scope_v1(uuid,uuid,text,timestamptz,integer,bigint,text,text,text,
       text,text,timestamptz,timestamptz),
    catruler_admin_prep.admit_send_v1(uuid,uuid,text,timestamptz,integer,bigint,text,text,
       text,text,text,timestamptz,timestamptz,uuid),
    catruler_admin_prep.is_marked_v1(text,timestamptz) TO :"queue_worker";
DO $effective$
DECLARE
    worker name := current_setting('catruler_admin_prep.worker');
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        CROSS JOIN pg_roles u
        WHERE n.nspname='catruler_admin_prep' AND c.relkind='r'
          AND u.rolname IN ('catruler_queue_admin',worker)
          AND (has_table_privilege(u.oid,c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
             OR has_any_column_privilege(u.oid,c.oid,'SELECT,INSERT,UPDATE,REFERENCES'))
    ) OR EXISTS (
        SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
        CROSS JOIN pg_roles u WHERE n.nspname='catruler_admin_prep'
          AND u.rolname IN ('catruler_queue_admin',worker)
          AND has_function_privilege(u.oid,p.oid,'EXECUTE') IS DISTINCT FROM
             (CASE WHEN u.rolname=worker
              THEN p.proname IN ('claim_v1','proof_v1','send_scope_v1','admit_send_v1','is_marked_v1')
              ELSE p.proname IN ('issue_v1','revoke_v1') END)
    ) THEN RAISE EXCEPTION 'admin prep role has unexpected effective rights'; END IF;
END
$effective$;
COMMIT;
