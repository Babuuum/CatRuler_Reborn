-- Synthetic prior legacies only. No live authority.
BEGIN;
DO $fixture$
DECLARE
 v_target text := 'catruler-pilot-live';
 v_due timestamptz;
 v_prep timestamptz;
 v_deadline timestamptz;
 v_claim timestamptz;
 v_lease timestamptz;
 v_audit timestamptz;
 v_plan text;
 v_reason text;
 v_state text;
 v_approval uuid;
 v_occurrence uuid;
 v_owner uuid;
 v_src text;
 v_image text;
 v_provenance text;
 v_attest text;
BEGIN
 IF shobj_description((SELECT oid FROM pg_database WHERE datname=current_database()),'pg_database')
    IS DISTINCT FROM 'temp-archive-no-egress-rehearsal-qzasRm2V' THEN RAISE check_violation; END IF;
 FOR n IN 1..4 LOOP
  v_due:='2026-12-20 12:00+00'::timestamptz+n*interval '1 hour';
  v_prep:=v_due-interval '10 minutes'; v_deadline:=v_due+interval '5 minutes';
  v_claim:=v_prep+interval '5 seconds'; v_lease:=v_claim+interval '2 minutes';
  v_audit:=v_deadline+interval '10 seconds'; v_plan:=repeat(n::text,64);
  v_owner:=gen_random_uuid(); v_occurrence:=gen_random_uuid(); v_approval:=gen_random_uuid();
  v_attest:=repeat((n+3)::text,64);
  v_state:=CASE WHEN n=2 THEN 'prep_unknown' ELSE 'missed' END;
  v_reason:=(ARRAY['pre_dispatch_unstarted','prepublication_generation_unresolved',
    'admin_prep_consumed_unstarted','admin_prep_phase_order_missed'])[n];
  INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state,owner,epoch,lease_until,prep_attempts,prepare_started,wall_group_id)
    VALUES(v_target,v_due,v_prep,v_deadline,v_state,CASE WHEN n>1 THEN v_owner END,
     CASE WHEN n>1 THEN 1 END,CASE WHEN n>1 THEN v_lease END,CASE WHEN n>1 THEN 1 ELSE 0 END,
     n=2,CASE WHEN n>1 THEN 209710041 END);
  INSERT INTO publication_f6.runtime_arm VALUES(v_target,v_due,v_plan,false);
  INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
    VALUES(v_target,v_due,v_prep,v_deadline,v_plan,1,v_occurrence);
  INSERT INTO publication_f6.event(target,due,at,kind) VALUES(v_target,v_due,v_prep,'scheduled');
  IF n>1 THEN
   INSERT INTO publication_f6.event(target,due,at,kind) VALUES(v_target,v_due,v_claim,'preparing');
  END IF;
  IF n=2 THEN
   INSERT INTO publication_f6.event(target,due,at,kind)
    VALUES(v_target,v_due,v_prep+interval '1 second','prepare_started'),(v_target,v_due,v_audit,'prep_unknown');
   INSERT INTO publication_f6.generation_item(target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
    SELECT v_target,v_due,i,repeat('0',64),repeat('f',32),'fixture','fixture','fixture',CASE WHEN i>0 THEN i END
    FROM generate_series(0,4) i;
   UPDATE publication_f6.generation_item SET status='reserved',reserved_at=v_claim+interval '1 second',
     utc_day='2026-12-20',reserved_owner=v_owner
    WHERE (target,due,ordinal)=(v_target,v_due,0);
  ELSE
   INSERT INTO publication_f6.event(target,due,at,kind) VALUES(v_target,v_due,v_audit,'missed');
  END IF;
  INSERT INTO publication_f6.retired_control VALUES(v_target,v_due,v_plan,v_occurrence,v_audit+interval '1 minute',v_reason);
  CONTINUE WHEN n<3;
  IF n=3 THEN
   v_src:='e29c718ef86255cdf7fdaa1679634dc9d87bd928';
   v_image:='sha256:e763cbcacb854bef3393167d0b0ed3c0b0c08daa3e883c461605eaf6da3423ac';
   v_provenance:='supervisor_prep_ticket_shadow_v1';
  ELSE
   v_src:='cbf666ad37821602360bf0730a3e8632ee8a6a7b';
   v_image:='sha256:f7600f24f7d5b24676dc6e53a8f3829847db70722c13e5acc2c36b208d2dce92';
   v_provenance:='admin02_phase_order_v1';
  END IF;
  INSERT INTO publication_f6.expiry_audit
   (target,due,prepare_at,deadline,plan_hash,epoch,occurrence,observed_at,result)
   VALUES(v_target,v_due,v_prep,v_deadline,v_plan,1,v_occurrence,v_audit,'missed');
  INSERT INTO catruler_admin_prep.grant_v1 VALUES(v_approval,v_occurrence,v_target,v_due,v_prep,v_deadline,
   1,209710041,repeat('f',32),'cf_flux_klein',v_src,v_image,repeat('b',64),v_plan,'temp_upload_fixture_worker',
   '2026-12-20',v_deadline,v_prep-interval '1 second','catruler_queue_admin');
  INSERT INTO catruler_admin_prep.consumed_v1 VALUES(v_approval,v_owner,v_claim,v_lease,txid_current());
  IF n=3 THEN
   INSERT INTO catruler_admin_prep.unstarted_admission_v1 VALUES(v_approval,v_target,v_due,v_plan,v_occurrence,
    v_owner,v_claim,v_lease,v_audit,v_src,v_image,repeat('b',64),v_provenance,v_attest,repeat('c',64),'catruler_pilot',
    v_audit+interval '50 seconds',v_audit+interval '10 seconds',v_audit+interval '2 minutes');
   INSERT INTO catruler_admin_prep.unstarted_retirement_v1 VALUES(v_approval,v_target,v_due,v_plan,v_occurrence,
    v_owner,v_lease,v_audit,v_provenance,v_attest);
  ELSE
   INSERT INTO catruler_admin_prep.admin02_admission_v1 VALUES(v_approval,v_target,v_due,v_plan,v_occurrence,
    v_owner,v_prep,v_claim,repeat('a',64),v_lease,v_audit,v_src,v_image,repeat('b',64),v_provenance,v_attest,
    repeat('c',64),'catruler_pilot',v_audit+interval '50 seconds',v_audit+interval '10 seconds',v_audit+interval '2 minutes');
   INSERT INTO catruler_admin_prep.admin02_retirement_v1 VALUES(v_approval,v_target,v_due,v_plan,v_occurrence,
    v_owner,v_lease,v_audit,v_provenance,v_attest);
  END IF;
 END LOOP;
END
$fixture$;
SELECT r.reason,count(*) FROM publication_f6.retired_control_valid v
  JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 GROUP BY r.reason ORDER BY r.reason;
COMMIT;
