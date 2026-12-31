-- SYNTHETIC ONLY, never install in or point at an operational database.
-- The incident constants select a shape; every prep/run owner/payload/budget below is fabricated.
BEGIN;
COMMENT ON DATABASE catruler_queue IS 'temp-archive-no-egress-rehearsal-qzasRm2V';
GRANT USAGE ON SCHEMA catruler_admin_prep TO catruler_queue_admin,temp_upload_fixture_worker,catruler_queue_expiry;
GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_admin;
GRANT SELECT ON publication_f6.runtime_arm,publication_f6.appointment,
 publication_f6.retired_control,publication_f6.retired_control_valid TO catruler_queue_admin;
INSERT INTO publication_f6.free_policy VALUES (repeat('f',32),4);
INSERT INTO publication_f6.prep_budget VALUES (repeat('f',32),'2026-12-23',4);
INSERT INTO publication_f6.target VALUES ('catruler-pilot-live',1,false,true,true,true,repeat('f',32),'cf_flux_klein',209710041);
INSERT INTO publication_f6.appointment
 (target,due,prepare_at,deadline,state,owner,epoch,lease_until,prep_attempts,caption,frames,frame_hashes,
  prepare_started,dispatch_started,wall_group_id)
 SELECT 'catruler-pilot-live','2026-12-23 14:34+00','2026-12-23 14:24+00','2026-12-23 14:39+00',
   'uploading','22222222-2222-4222-8222-222222222222',1,'2026-12-23 14:36:16.710789+00',1,
   'Синтетический тест',frames,ARRAY(SELECT encode(sha256(frame),'hex') FROM unnest(frames) AS frames(frame)),
   true,false,209710041 FROM (SELECT ARRAY[decode('010001','hex'),decode('020002','hex'),
    decode('030003','hex'),decode('040004','hex')] AS frames) s;
INSERT INTO publication_f6.runtime_arm VALUES
 ('catruler-pilot-live','2026-12-23 14:34+00','bf589dc7500bc0f35e7099df7e7ffb5259d226ccf3a568c5c0d82f87095695e6',true);
INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
 SELECT a.target,a.due,a.prepare_at,a.deadline,r.plan_hash,a.epoch,'b0728fdd-6f41-4a4c-8289-b103c0a35630'
 FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due);
INSERT INTO catruler_admin_prep.grant_v1
 (approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,account,model,source_sha,installed_oci,
  config_hash,plan_hash,worker,utc_day,expires_at,issued_at,issuer)
 SELECT '181559aa-bee4-412d-b05f-355d899c1a6e',occurrence,target,due,prepare_at,deadline,epoch,209710041,repeat('f',32),
 'cf_flux_klein','671d132b543faf5e527c75e12718a01fd3ba8a70','sha256:91af12b5d8d7fc1104fb57edb227a4662c3cd5852a348b03586343c3929becec',
 '1a8274055080e0bff92b3b7c3bf9057c9852c2748c6de5a8eb6f817b1e5601c6',plan_hash,'temp_upload_fixture_worker','2026-12-23',deadline,prepare_at-interval '15 seconds','catruler_queue_admin'
 FROM publication_f6.expiry_scope;
INSERT INTO catruler_admin_prep.consumed_v1 VALUES ('181559aa-bee4-412d-b05f-355d899c1a6e','11111111-1111-4111-8111-111111111111',
 '2026-12-23 14:24:01+00','2026-12-23 14:26:31+00',txid_current());
INSERT INTO catruler_admin_prep.send_admitted_v1 VALUES
 ('181559aa-bee4-412d-b05f-355d899c1a6e','22222222-2222-4222-8222-222222222222','2026-12-23 14:34:16.777323+00',txid_current());
INSERT INTO publication_f6.generation_item (target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
 SELECT a.target,a.due,n,repeat('a',64),repeat('f',32),'fixture prompt','fixture route','fixture model',
  CASE WHEN n=0 THEN NULL ELSE n END FROM publication_f6.appointment a CROSS JOIN generate_series(0,4) n;
UPDATE publication_f6.generation_item SET status='reserved',reserved_at='2026-12-23 14:24:09+00',
 utc_day='2026-12-23',reserved_owner='11111111-1111-4111-8111-111111111111';
UPDATE publication_f6.generation_item x SET status='ready',
 payload=CASE WHEN x.ordinal=0 THEN convert_to(a.caption,'UTF8') ELSE a.frames[x.ordinal] END,
 payload_hash=CASE WHEN x.ordinal=0 THEN encode(sha256(convert_to(a.caption,'UTF8')),'hex') ELSE a.frame_hashes[x.ordinal] END
 FROM publication_f6.appointment a WHERE (x.target,x.due)=(a.target,a.due);
INSERT INTO publication_f6.vk_run
 SELECT a.target,a.due,'33333333-3333-4333-8333-333333333333',a.lease_until,a.owner,a.epoch,a.wall_group_id,
  encode(sha256(convert_to(a.caption,'UTF8')),'hex') FROM publication_f6.appointment a;
INSERT INTO publication_f6.vk_item(target,due,ordinal,frame_hash)
 SELECT a.target,a.due,n,a.frame_hashes[n] FROM publication_f6.appointment a CROSS JOIN generate_series(1,4) n;
INSERT INTO publication_f6.vk_intent (target,due,stage,ordinal,seq,attempt,owner,epoch,reserved_at,
 finished_at,outcome,grant_outcome,wire_started,post_id)
 SELECT target,due,'temp',1,1,attempt,owner,epoch,'2026-12-23 14:34:17.654653+00',NULL,'unknown',NULL,NULL,NULL
 FROM publication_f6.vk_run;
UPDATE publication_f6.vk_intent SET finished_at='2026-12-23 14:34:19.701828+00',
 grant_outcome='ok',wire_started=true;
UPDATE publication_f6.appointment SET state='upload_unknown';
INSERT INTO publication_f6.event(target,due,at,kind)
 SELECT a.target,a.due,p.at,p.kind FROM publication_f6.appointment a CROSS JOIN
 (VALUES ('2026-12-23 14:23:53+00'::timestamptz,'scheduled'),('2026-12-23 14:24:01+00','preparing'),
  ('2026-12-23 14:24:04+00','prepare_started'),('2026-12-23 14:24:47+00','ready'),
  ('2026-12-23 14:34:16.710789+00','uploading'),('2026-12-23 14:34:19.701828+00','upload_unknown')) p(at,kind);
COMMIT;
