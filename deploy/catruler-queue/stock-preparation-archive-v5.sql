-- Preserve every existing v4 receipt and digest; extend the candidate with a disjoint preparation branch.
-- Owner supplies queue_database, queue_oid, queue_marker and queue_owner from the protected target record.
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';
SET LOCAL catruler.queue_database = :'queue_database';
SET LOCAL catruler.queue_oid = :'queue_oid';
SET LOCAL catruler.queue_marker = :'queue_marker';
SET LOCAL catruler.queue_owner = :'queue_owner';
DO $$ BEGIN
 IF NOT EXISTS (SELECT FROM pg_database WHERE datname=current_database()
   AND datname=current_setting('catruler.queue_database')
   AND oid=current_setting('catruler.queue_oid')::oid
   AND shobj_description(oid,'pg_database')=current_setting('catruler.queue_marker')
   AND current_user=session_user
   AND current_user=current_setting('catruler.queue_owner')
   AND current_user=pg_get_userbyid(datdba)
   AND current_user=(SELECT pg_get_userbyid(relowner) FROM pg_class
                     WHERE oid=to_regclass('publication_f6.stock_allowance'))
   AND NOT pg_is_in_recovery())
 THEN RAISE EXCEPTION 'continuation migration identity denied'; END IF;
END $$;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL timezone='UTC';
DO $$ BEGIN
 IF current_user<>session_user OR current_user<>(SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname='publication_f6')
 OR encode(sha256(convert_to(pg_get_functiondef('publication_f6.prewall_archive_candidate_rows_v1()'::regprocedure),'UTF8')),'hex')
 IS DISTINCT FROM '5f8af394cb171a2bd4648041ff7c81da32765927daf6d8b83b0155b933e6ba47'
 THEN RAISE EXCEPTION 'closed preparation migration preimage denied'; END IF;
END $$;
CREATE OR REPLACE FUNCTION publication_f6.prewall_archive_candidate_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,deadline timestamptz,lease_until timestamptz,grant_expires timestamptz,source_digest text)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT a.target,a.due,s.plan_hash,s.occurrence,a.deadline,a.lease_until,s.grant_expires,
 encode(sha256(convert_to(jsonb_build_array(
 to_jsonb(a)-'frames'-'caption',to_jsonb(s),to_jsonb(p),to_jsonb(ident),to_jsonb(arm)-'enabled',to_jsonb(run),
 (SELECT jsonb_agg(to_jsonb(i)-'payload' ORDER BY i.ordinal) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal,i.attempt_no) FROM publication_f6.stock_attempt i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.probe_no) FROM publication_f6.stock_probe i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.stage,i.ordinal,i.seq) FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))
 )::text,'UTF8')),'hex')
 FROM publication_f6.appointment a
 JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy ident USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.vk_run run ON (run.target,run.due,run.owner,run.epoch,run.group_id,run.lease_until)=(a.target,a.due,a.owner,a.epoch,a.wall_group_id,a.lease_until)
 WHERE a.state='upload_unknown' AND a.prepare_started AND a.prep_attempts=1
 AND NOT a.dispatch_started AND a.post_id IS NULL AND a.accepted_at IS NULL
 AND a.caption IS NOT NULL AND a.frames IS NOT NULL AND a.frame_hashes IS NOT NULL
 AND run.caption_hash=encode(sha256(convert_to(a.caption,'UTF8')),'hex')
 AND s.claim IS NOT NULL AND s.run IS NOT NULL AND NOT s.held
 AND a.lease_until<=a.deadline AND s.grant_expires<=a.deadline
 AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due))=5
 AND NOT EXISTS (SELECT FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)
   AND (i.status<>'ready' OR i.payload_hash IS DISTINCT FROM CASE WHEN i.ordinal=0 THEN run.caption_hash ELSE a.frame_hashes[i.ordinal] END))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt i WHERE (i.target,i.due)=(a.target,a.due) AND i.finished_at IS NULL)
 AND (SELECT count(*) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due))=4
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due) AND i.frame_hash IS DISTINCT FROM a.frame_hashes[i.ordinal])
 AND EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND i.outcome='unknown')
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due)
  AND (i.stage NOT IN ('temp','save') OR i.finished_at IS NULL OR i.post_id IS NOT NULL OR (i.attempt,i.owner,i.epoch)<>(run.attempt,run.owner,run.epoch)
   OR i.reserved_at<a.due OR i.finished_at>a.deadline))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed i WHERE (i.target,i.due)=(a.target,a.due))
 AND (SELECT e.kind FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) ORDER BY e.seq DESC LIMIT 1)='upload_unknown'
 UNION ALL
 SELECT a.target,a.due,s.plan_hash,s.occurrence,a.deadline,a.lease_until,s.grant_expires,
 encode(sha256(convert_to(jsonb_build_array(
 'closed_preparation_v1',to_jsonb(a)-'frames'-'caption',to_jsonb(s),to_jsonb(p),to_jsonb(ident),to_jsonb(arm)-'enabled',
 (SELECT jsonb_agg(to_jsonb(i)-'payload' ORDER BY i.ordinal) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal,i.attempt_no) FROM publication_f6.stock_attempt i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.probe_no) FROM publication_f6.stock_probe i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal,i.claim_owner) FROM publication_f6.generation_diagnostic i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))
 )::text,'UTF8')),'hex')
 FROM publication_f6.appointment a
 JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy ident USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE a.state IN ('preparing','prep_unknown') AND a.prep_attempts BETWEEN 1 AND 2
 AND NOT a.dispatch_started AND a.post_id IS NULL AND a.accepted_at IS NULL
 AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
 AND a.owner IS NOT NULL AND a.epoch IS NOT NULL AND a.wall_group_id IS NOT NULL
 AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.bridge_refs IS NULL
 AND (ident.source_tree,ident.installed_oci)=(s.source_tree,s.installed_oci)
 AND s.claim=a.owner AND NOT s.held
 AND ((a.prepare_started AND s.run IS NOT NULL) OR (NOT a.prepare_started AND s.run IS NULL AND a.state='preparing'))
 AND a.lease_until<=a.deadline AND s.grant_expires<=a.deadline
 AND NOT EXISTS (SELECT FROM publication_f6.appointment later WHERE later.target=a.target AND later.predecessor=a.due)
 AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due))=CASE WHEN a.prepare_started THEN 5 ELSE 0 END
 AND NOT EXISTS (
   SELECT FROM publication_f6.stock_attempt d JOIN publication_f6.generation_item i USING(target,due,ordinal)
   WHERE (d.target,d.due)=(a.target,a.due)
   AND (d.claim<>a.owner OR d.run<>s.run OR d.epoch<>a.epoch OR d.recipe<>i.recipe_hash OR d.route<>i.route
     OR d.seed IS DISTINCT FROM i.seed OR d.utc_day<>s.utc_day OR d.units<>s.units
     OR d.charge<>CASE WHEN d.ordinal=0 THEN root.caption_cost ELSE root.image_cost END
     OR d.reserved_at<a.prepare_at OR d.reserved_at>=least(a.deadline,a.lease_until)
     OR d.wire_at IS NULL OR d.finished_at IS NULL OR d.finished_at>a.deadline
     OR d.fate NOT IN ('unknown','definitive','winner','pool_denied')))
 AND NOT EXISTS (
   SELECT FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)
   AND NOT COALESCE((i.account=s.account AND i.payload_erased_at IS NULL
   AND ((i.status='planned' AND i.utc_day IS NULL AND i.reserved_owner IS NULL AND i.reserved_at IS NULL
     AND i.payload IS NULL AND i.payload_hash IS NULL
     AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt d WHERE (d.target,d.due,d.ordinal)=(i.target,i.due,i.ordinal)))
   OR (i.status IN ('reserved','ready') AND i.utc_day=s.utc_day AND i.reserved_owner=a.owner AND i.reserved_at>=a.prepare_at
     AND i.reserved_at<least(a.deadline,a.lease_until)
     AND EXISTS (SELECT FROM publication_f6.stock_attempt d
       WHERE (d.target,d.due,d.ordinal)=(i.target,i.due,i.ordinal)
       AND d.attempt_no=(SELECT max(x.attempt_no) FROM publication_f6.stock_attempt x
         WHERE (x.target,x.due,x.ordinal)=(i.target,i.due,i.ordinal))
       AND ((i.status='reserved' AND i.payload IS NULL AND i.payload_hash IS NULL AND d.fate IN ('unknown','definitive','pool_denied'))
        OR (i.status='ready' AND i.payload IS NOT NULL AND d.fate='winner' AND d.bytes_hash=i.payload_hash
         AND i.payload_hash=encode(sha256(i.payload),'hex'))))))),false))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_probe i WHERE (i.target,i.due)=(a.target,a.due)
   AND (i.claim<>s.claim OR i.finished_at IS NULL OR i.finished_at>a.deadline))
 AND NOT EXISTS (SELECT FROM publication_f6.fixture_item i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_run i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed i WHERE (i.target,i.due)=(a.target,a.due))
 AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
 AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='preparing')=a.prep_attempts
 AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prepare_started') BETWEEN CASE WHEN a.prepare_started THEN 1 ELSE 0 END AND CASE WHEN a.prepare_started THEN a.prep_attempts ELSE 0 END
 AND NOT EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
   AND e.kind NOT IN ('scheduled','preparing','prepare_started','prep_unknown'))
 AND (SELECT e.kind FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) ORDER BY e.seq DESC LIMIT 1)
   =CASE WHEN a.state='prep_unknown' THEN 'prep_unknown' WHEN a.prepare_started THEN 'prepare_started' ELSE 'preparing' END
$$;
COMMIT;
