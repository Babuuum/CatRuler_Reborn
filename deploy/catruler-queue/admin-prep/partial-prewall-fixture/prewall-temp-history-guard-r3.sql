-- R3 continuation: exact prior R2 migration already committed. No replay.
BEGIN;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL statement_timeout='5s';
SET LOCAL lock_timeout='3s';
SET LOCAL jit=off;
DO $owner$
BEGIN
 IF current_user<>session_user OR session_user<>'catruler_pilot' OR pg_is_in_recovery()
   OR inet_server_addr() IS NOT NULL OR inet_client_addr() IS NOT NULL
   OR NOT EXISTS(SELECT FROM pg_roles WHERE rolname=session_user AND rolsuper)
   OR NOT EXISTS(SELECT FROM pg_proc p JOIN pg_roles r ON r.oid=p.proowner
      WHERE p.oid='catruler_admin_prep.prewall_temp_current_v1(text,timestamptz,text)'::regprocedure
        AND r.rolname=session_user AND NOT p.prosecdef AND p.provolatile='s')
 THEN RAISE check_violation; END IF;
END
$owner$;
CREATE OR REPLACE FUNCTION catruler_admin_prep.prewall_temp_current_v1(p_target text,p_due timestamptz,p_marker text)
RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
 SELECT current_database()='catruler_queue' AND NOT pg_is_in_recovery()
    AND p_marker ~ '^[0-9a-f]{64}$'
    AND p_marker=(SELECT encode(sha256(convert_to(shobj_description(d.oid,'pg_database'),'UTF8')),'hex')
                   FROM pg_database d WHERE d.datname=current_database())
    AND EXISTS (SELECT FROM catruler_admin_prep.prewall_temp_candidate_v1 c
      JOIN publication_f6.target t ON t.name=c.target
      WHERE (c.target,c.due)=(p_target,p_due) AND t.armed AND t.legacy_stopped AND t.restore_verified
        AND NOT t.bridge_fixture AND (t.epoch,t.wall_group_id,t.free_account,t.free_model)=
          (c.epoch,c.group_id,c.account,c.model)
        AND clock_timestamp()>greatest(c.deadline,c.send_lease,c.prep_lease))
    AND NOT EXISTS (SELECT FROM publication_f6.generation_item i
       WHERE (i.target,i.due)=(p_target,p_due) AND i.payload_hash IS DISTINCT FROM encode(sha256(i.payload),'hex'))
    AND (SELECT count(*) FROM publication_f6.runtime_arm a WHERE a.target=p_target AND a.enabled)=1
    AND NOT EXISTS (
      SELECT FROM publication_f6.appointment a
      WHERE a.target=p_target AND (a.predecessor=p_due OR a.due>p_due OR (a.due<p_due AND NOT EXISTS
        (SELECT FROM publication_f6.retired_control_valid v WHERE (v.target,v.due)=(a.target,a.due))))
    )
    AND NOT EXISTS (
      SELECT FROM publication_f6.runtime_arm a
      LEFT JOIN publication_f6.appointment b USING(target,due)
      LEFT JOIN publication_f6.expiry_scope s USING(target,due,plan_hash)
      WHERE a.target=p_target AND (b.due IS NULL OR a.due>p_due OR (s.due IS NULL AND NOT (
        a.due<p_due AND NOT a.enabled AND EXISTS (
          SELECT FROM publication_f6.retired_control r
          WHERE (r.target,r.due,r.plan_hash)=(a.target,a.due,a.plan_hash)
            AND r.reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved')
            AND (SELECT count(*)=1 AND coalesce(bool_and((v.plan_hash,v.occurrence,v.retired_at)=
                      (r.plan_hash,r.occurrence,r.retired_at)),false)
                 FROM publication_f6.retired_control_valid v WHERE (v.target,v.due)=(r.target,r.due))
        )
      )))
    )
    AND NOT EXISTS (
      SELECT FROM publication_f6.expiry_scope s LEFT JOIN publication_f6.runtime_arm a USING(target,due,plan_hash)
      WHERE s.target=p_target AND (a.due IS NULL OR s.due>p_due)
    )
$$;
COMMIT;
