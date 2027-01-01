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

DO $$ BEGIN
 PERFORM set_config('search_path','pg_catalog',true);
 IF encode(sha256(convert_to(pg_get_viewdef('publication_f6.retired_control_valid'::regclass,true),'UTF8')),'hex')<>'7c4192b82f3627f4472018e23848f1843aee2519568ff63d1451700ad6adabe2'
 OR encode(sha256(convert_to(pg_get_functiondef('publication_f6.stock_daily_regrant_guard_v2()'::regprocedure),'UTF8')),'hex')<>'884d6cf170b851c17014714139e6bea2625ff43589aa72af94fb52535b3de800'
 OR encode(sha256(convert_to(pg_get_functiondef('publication_f6.accepted_incident_retired_rows_v1()'::regprocedure),'UTF8')),'hex')<>'78e591696f04c25b962598b0c01b7f8036ac2ed86c55a55b3d9f3b68444d22b3'
 OR (SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='publication_f6.stock_daily_regrant_v2'::regclass AND conname='stock_daily_regrant_v2_predecessor_mode_check')
 IS DISTINCT FROM 'CHECK ((predecessor_mode = ANY (ARRAY[''marked_quarantined''::text, ''confirmed_exact''::text, ''unstarted_exact''::text])))'
 OR (SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='publication_f6.retired_control'::regclass AND conname='retired_control_reason_check')
 IS DISTINCT FROM 'CHECK ((reason = ANY (ARRAY[''pre_dispatch_unstarted''::text, ''prepublication_generation_unresolved''::text, ''missed_ready_transfer_v1''::text, ''accepted_identity_mismatch_v1''::text])))'
 OR current_user<>(SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid='publication_f6.retired_control'::regclass)
 OR current_user<>(SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid='publication_f6.retired_control_valid'::regclass)
 OR current_user<>(SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid='publication_f6.stock_daily_regrant_v2'::regclass)
 THEN RAISE EXCEPTION 'prewall migration preimage denied'; END IF;
END $$;

-- BEGIN STOCK PREWALL CLOSED ARCHIVE V4
-- Exact closed prewall terminal, not permission to replay any prior upload.
ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check,
 ADD CONSTRAINT retired_control_reason_check CHECK (reason IN
 ('pre_dispatch_unstarted','prepublication_generation_unresolved','missed_ready_transfer_v1','accepted_identity_mismatch_v1','prewall_closed_v1'));

CREATE FUNCTION publication_f6.prewall_archive_candidate_rows_v1()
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
$$;
CREATE VIEW publication_f6.prewall_archive_candidate_v1 AS SELECT * FROM publication_f6.prewall_archive_candidate_rows_v1();

CREATE TABLE publication_f6.prewall_archive_receipt_v1 (
 target text NOT NULL,due timestamptz NOT NULL,plan_hash text NOT NULL,occurrence uuid NOT NULL UNIQUE,
 operation_id uuid NOT NULL UNIQUE CHECK(operation_id<>'00000000-0000-0000-0000-000000000000'),
 source_digest text NOT NULL CHECK(source_digest ~ '^[0-9a-f]{64}$'),
 observed_at timestamptz NOT NULL,
 retirement_binding jsonb NOT NULL,
 PRIMARY KEY(target,due), FOREIGN KEY(target,due) REFERENCES publication_f6.retired_control
);
CREATE FUNCTION publication_f6.prewall_archive_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
 RAISE check_violation USING MESSAGE='prewall archive immutable owner receipt'; END IF;
 PERFORM 1 FROM publication_f6.stock_allowance root JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
 WHERE (s.target,s.due)=(NEW.target,NEW.due) FOR UPDATE OF root;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 PERFORM 1 FROM publication_f6.stock_scope WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 PERFORM 1 FROM publication_f6.appointment WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 PERFORM 1 FROM publication_f6.runtime_arm WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 IF NOT EXISTS (SELECT FROM publication_f6.prewall_archive_candidate_v1 c
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence,c.source_digest)=(NEW.target,NEW.due,NEW.plan_hash,NEW.occurrence,NEW.source_digest)
 AND arm.enabled AND r.reason='prewall_closed_v1' AND NEW.retirement_binding=to_jsonb(r)
 AND NEW.observed_at>=greatest(c.deadline,c.lease_until,c.grant_expires) AND NEW.observed_at<=clock_timestamp()
 AND r.retired_at>=greatest(c.deadline,c.lease_until,c.grant_expires)
 AND NOT EXISTS (SELECT FROM publication_f6.appointment later WHERE later.target=c.target AND later.due>c.due))
 THEN RAISE check_violation USING MESSAGE='prewall archive exact terminal denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER prewall_archive_guard BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.prewall_archive_receipt_v1
 FOR EACH ROW EXECUTE FUNCTION publication_f6.prewall_archive_guard_v1();
CREATE TRIGGER prewall_archive_no_truncate BEFORE TRUNCATE ON publication_f6.prewall_archive_receipt_v1
 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.prewall_archive_guard_v1();

CREATE FUNCTION publication_f6.prewall_archive_valid_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,retired_at timestamptz)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
 FROM publication_f6.prewall_archive_receipt_v1 i
 JOIN publication_f6.prewall_archive_candidate_v1 c USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 WHERE NOT arm.enabled AND r.reason='prewall_closed_v1' AND i.retirement_binding=to_jsonb(r)
 AND i.source_digest=c.source_digest
 AND i.observed_at>=greatest(c.deadline,c.lease_until,c.grant_expires)
 AND r.retired_at>=greatest(c.deadline,c.lease_until,c.grant_expires)
$$;
CREATE VIEW publication_f6.prewall_archive_valid_v1 AS SELECT * FROM publication_f6.prewall_archive_valid_rows_v1();
CREATE FUNCTION publication_f6.prewall_archive_complete_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
BEGIN
 IF TG_TABLE_NAME='retired_control' THEN
  IF NEW.reason<>'prewall_closed_v1' THEN RETURN NULL; END IF;
 END IF;
 IF NOT EXISTS (SELECT FROM publication_f6.prewall_archive_valid_v1 v WHERE (v.target,v.due)=(NEW.target,NEW.due)) THEN
 RAISE check_violation USING MESSAGE='prewall archive incomplete owner receipt'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER prewall_archive_complete AFTER INSERT ON publication_f6.prewall_archive_receipt_v1 DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION publication_f6.prewall_archive_complete_v1();
CREATE CONSTRAINT TRIGGER prewall_archive_retirement_complete AFTER INSERT ON publication_f6.retired_control DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION publication_f6.prewall_archive_complete_v1();
CREATE FUNCTION publication_f6.prewall_archive_retired_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,retired_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT * FROM publication_f6.accepted_incident_retired_rows_v1()
 UNION ALL SELECT * FROM publication_f6.prewall_archive_valid_v1
$$;
REVOKE ALL ON publication_f6.prewall_archive_receipt_v1,publication_f6.prewall_archive_candidate_v1,publication_f6.prewall_archive_valid_v1 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.prewall_archive_candidate_rows_v1(),publication_f6.prewall_archive_guard_v1(),
 publication_f6.prewall_archive_valid_rows_v1(),publication_f6.prewall_archive_complete_v1(),publication_f6.prewall_archive_retired_rows_v1() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
  GRANT EXECUTE ON FUNCTION publication_f6.prewall_archive_retired_rows_v1() TO catruler_queue_worker;
 END IF;
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_expiry_owner') THEN
  GRANT EXECUTE ON FUNCTION publication_f6.prewall_archive_retired_rows_v1() TO catruler_expiry_owner;
 END IF;
END $$;
CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS SELECT * FROM publication_f6.prewall_archive_retired_rows_v1();

ALTER TABLE publication_f6.stock_daily_regrant_v2
 DROP CONSTRAINT stock_daily_regrant_v2_predecessor_mode_check,
 ADD CONSTRAINT stock_daily_regrant_v2_predecessor_mode_check
 CHECK (predecessor_mode IN ('marked_quarantined','confirmed_exact','unstarted_exact','prewall_closed'));
CREATE OR REPLACE FUNCTION publication_f6.stock_daily_regrant_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
DECLARE root publication_f6.stock_allowance%ROWTYPE; evidence text;
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='daily regrant is immutable';
 END IF;
 SELECT * INTO STRICT root FROM publication_f6.stock_allowance x
 WHERE (x.provider,x.account,x.pool,x.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF root.denied OR root.allocation_digest<>NEW.base_digest
 OR (root.units,root.caption_cost,root.image_cost) IS DISTINCT FROM (NEW.units,NEW.caption_cost,NEW.image_cost)
 OR root.spent<>NEW.opening_spent OR NEW.absolute_ceiling>root.balance
 OR root.spent<>(SELECT coalesce(sum(a.charge),0) FROM publication_f6.stock_attempt a
 JOIN publication_f6.stock_scope s USING(target,due)
 WHERE (s.provider,s.account,s.pool,s.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day))
 OR EXISTS (SELECT FROM publication_f6.stock_allowance_continuation c WHERE c.target=NEW.target AND (c.old_due=NEW.old_due OR c.new_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_scope s WHERE s.target=NEW.target AND s.due>NEW.old_due AND s.due<>NEW.new_due)
 OR NOT EXISTS (
 SELECT FROM publication_f6.stock_scope o JOIN publication_f6.stock_scope n USING(provider,account,pool,utc_day)
 JOIN publication_f6.appointment a ON (a.target,a.due)=(n.target,n.due)
 JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(n.target,n.due,n.plan_hash)
 JOIN publication_f6.target t ON t.name=n.target
 WHERE (o.provider,o.account,o.pool,o.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day)
 AND (o.target,o.due,o.plan_hash,o.occurrence,o.source_tree,o.installed_oci,o.profile,o.units)=
 (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.old_tree,NEW.old_image,NEW.old_profile,NEW.units)
 AND (n.target,n.due,n.plan_hash,n.occurrence,n.source_tree,n.installed_oci,n.profile,n.units,n.allocation_digest,n.grant_digest)=
 (NEW.target,NEW.new_due,NEW.new_plan,NEW.new_occurrence,NEW.new_tree,NEW.new_image,NEW.new_profile,NEW.units,NEW.regrant_digest,NEW.grant_digest)
 AND n.claim IS NULL AND n.run IS NULL AND NOT n.held AND NOT o.held
 AND a.state='pending' AND a.owner IS NULL AND NOT a.prepare_started AND NOT a.dispatch_started AND r.enabled
 AND t.armed AND t.legacy_stopped AND t.restore_verified AND t.free_account=NEW.account
 AND NEW.observed_at<=clock_timestamp() AND clock_timestamp()<NEW.effective_expiry
 AND clock_timestamp()<a.prepare_at AND a.prepare_at<n.grant_expires
 AND n.grant_expires<=least(NEW.effective_expiry,a.deadline)
 ) THEN RAISE check_violation USING MESSAGE='daily regrant binding denied'; END IF;
 IF NEW.predecessor_mode='marked_quarantined' THEN
 SELECT encode(sha256(convert_to(to_jsonb(m)::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.marked_retirement_v2 m
 JOIN publication_f6.marked_retirement_valid_v2 v USING(target,due)
 WHERE (m.target,m.due)=(NEW.target,NEW.old_due);
 ELSIF NEW.predecessor_mode='unstarted_exact' THEN
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(r),to_jsonb(s))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.retired_control r
 JOIN publication_f6.retired_control_valid v USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.retire_control_candidate a USING(target,due)
 JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
 WHERE (r.target,r.due,r.plan_hash,r.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND r.reason='pre_dispatch_unstarted' AND a.state='missed'
 AND r.retired_at>=a.deadline AND a.deadline<=NEW.observed_at AND s.grant_expires<=NEW.observed_at
 AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_probe x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(s.target,s.due));
 ELSIF NEW.predecessor_mode='prewall_closed' THEN
 SELECT encode(sha256(convert_to(to_jsonb(i)::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.prewall_archive_receipt_v1 i
 JOIN publication_f6.prewall_archive_valid_v1 v USING(target,due,plan_hash,occurrence)
 WHERE (i.target,i.due,i.plan_hash,i.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND v.retired_at<=clock_timestamp() AND i.observed_at<=NEW.observed_at;
 ELSE
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(c),to_jsonb(p))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.vk_identity_confirmed c
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND c.content_status='exact_ref_match' AND a.state='confirmed';
 END IF;
 IF evidence IS NULL OR evidence<>NEW.proof_digest THEN
 RAISE check_violation USING MESSAGE='daily regrant predecessor proof denied'; END IF;
 RETURN NEW;
END $$;
-- END STOCK PREWALL CLOSED ARCHIVE V4
COMMIT;
