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

-- BEGIN STOCK READY TRANSFER V1
-- Owner-only, single-use publication recovery. No provider authority is created.
ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check,
 ADD CONSTRAINT retired_control_reason_check CHECK (reason IN
 ('pre_dispatch_unstarted','prepublication_generation_unresolved','missed_ready_transfer_v1'));

CREATE FUNCTION publication_f6.ready_transfer_source_proof_v1(p_target text,p_due timestamptz)
RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
 SELECT jsonb_build_array(
   to_jsonb(a)-'frames'-'caption',
   (SELECT jsonb_agg(encode(sha256(f),'hex') ORDER BY n) FROM unnest(a.frames) WITH ORDINALITY u(f,n)),encode(sha256(convert_to(a.caption,'UTF8')),'hex'),
   to_jsonb(s),to_jsonb(p),to_jsonb(i),to_jsonb(e),to_jsonb(x),
   (SELECT jsonb_agg(jsonb_build_array(to_jsonb(g)-'payload',encode(sha256(g.payload),'hex')) ORDER BY g.ordinal)
      FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due)),
   (SELECT jsonb_agg(to_jsonb(d) ORDER BY d.ordinal,d.attempt_no)
      FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(a.target,a.due)),
   (SELECT jsonb_agg(to_jsonb(v) ORDER BY v.seq)
      FROM publication_f6.event v WHERE (v.target,v.due)=(a.target,a.due)))
 FROM publication_f6.appointment a JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p ON (p.target,p.due,p.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.vk_identity_policy i ON (i.target,i.due,i.plan_hash,i.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash,e.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_audit x ON (x.target,x.due,x.plan_hash,x.occurrence,x.epoch,x.prepare_at,x.deadline)=(e.target,e.due,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline)
 WHERE (a.target,a.due)=(p_target,p_due)
$$;

-- Admission only. No latest/clock-dependent condition is used for durable retirement.
CREATE VIEW publication_f6.ready_transfer_candidate_v1 AS
 SELECT a.target,a.due,s.plan_hash,s.occurrence,
 publication_f6.ready_transfer_source_proof_v1(a.target,a.due) AS source_proof
 FROM publication_f6.appointment a JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p ON (p.target,p.due,p.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.vk_identity_policy i ON (i.target,i.due,i.plan_hash,i.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash,e.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_audit x ON (x.target,x.due,x.plan_hash,x.occurrence,x.epoch,x.prepare_at,x.deadline)=(e.target,e.due,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.target t ON t.name=a.target
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE a.state='missed' AND x.result='missed' AND arm.enabled
 AND (a.prepare_at,a.deadline)=(e.prepare_at,e.deadline) AND a.epoch=e.epoch AND a.epoch=t.epoch AND a.wall_group_id=t.wall_group_id
 AND t.free_account=s.account AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture
 AND (s.source_tree,s.installed_oci)=(i.source_tree,i.installed_oci)
 AND a.owner=s.claim AND s.run IS NOT NULL AND NOT s.held
 AND a.prepare_started AND a.prep_attempts=1 AND NOT a.dispatch_started
 AND a.lease_until IS NULL AND x.observed_at>=a.deadline AND clock_timestamp()>=a.deadline
 AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.bridge_refs IS NULL
 AND a.post_id IS NULL AND a.accepted_at IS NULL AND a.frames_erased_at IS NULL
 AND a.caption IS NOT NULL AND cardinality(a.frames)=4
 AND octet_length(convert_to(a.caption,'UTF8'))+(SELECT sum(octet_length(f)) FROM unnest(a.frames) f)<=4194304
 AND NOT EXISTS (SELECT FROM publication_f6.appointment later WHERE later.target=a.target AND later.due>a.due)
 AND NOT EXISTS (SELECT FROM publication_f6.fixture_item z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_run z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed z WHERE (z.target,z.due)=(a.target,a.due))
 AND (SELECT array_agg(v.kind ORDER BY v.seq) FROM publication_f6.event v
      WHERE (v.target,v.due)=(a.target,a.due))=
      ARRAY['scheduled','preparing','prepare_started','ready','missed']::text[]
 AND EXISTS (SELECT FROM publication_f6.event v WHERE (v.target,v.due,v.kind,v.at)=(a.target,a.due,'missed',x.observed_at))
 AND (SELECT count(*) FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due))=5
 AND (SELECT count(*) FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(a.target,a.due) AND d.fate='winner')=5
 AND (SELECT count(DISTINCT d.pixel_hash) FROM publication_f6.stock_attempt d
      WHERE (d.target,d.due)=(a.target,a.due) AND d.fate='winner' AND d.ordinal>0)=4
 AND NOT EXISTS (
 SELECT FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due)
 AND (g.status<>'ready' OR g.payload_erased_at IS NOT NULL OR g.reserved_owner IS DISTINCT FROM a.owner
 OR (g.account,g.utc_day) IS DISTINCT FROM (s.account,s.utc_day)
 OR g.payload_hash IS DISTINCT FROM encode(sha256(g.payload),'hex')
 OR g.payload IS DISTINCT FROM CASE WHEN g.ordinal=0 THEN convert_to(a.caption,'UTF8') ELSE a.frames[g.ordinal] END
 OR NOT EXISTS (SELECT FROM publication_f6.stock_attempt d
 WHERE (d.target,d.due,d.ordinal)=(g.target,g.due,g.ordinal) AND d.fate='winner'
 AND d.bytes_hash=g.payload_hash AND (g.ordinal>0 OR d.pixel_hash IS NULL))))
 AND NOT EXISTS (
 SELECT FROM publication_f6.stock_attempt d JOIN publication_f6.generation_item g USING(target,due,ordinal)
 WHERE (d.target,d.due)=(a.target,a.due)
 AND ((d.claim,d.run,d.epoch,d.recipe,d.route,d.utc_day,d.units) IS DISTINCT FROM
      (s.claim,s.run,a.epoch,g.recipe_hash,g.route,s.utc_day,s.units)
 OR d.seed IS DISTINCT FROM g.seed OR d.fate NOT IN ('definitive','winner')
 OR d.wire_at IS NULL OR d.finished_at IS NULL OR d.finished_at<d.wire_at
 OR d.reserved_at<a.prepare_at OR d.reserved_at>=a.deadline
 OR d.charge<>CASE WHEN d.ordinal=0 THEN root.caption_cost ELSE root.image_cost END));

CREATE TABLE publication_f6.stock_ready_transfer_v1 (
 operation_id uuid PRIMARY KEY CHECK(operation_id<>'00000000-0000-0000-0000-000000000000'),
 input_digest text NOT NULL UNIQUE CHECK(input_digest ~ '^[0-9a-f]{64}$'),
 target text NOT NULL, old_due timestamptz NOT NULL, new_due timestamptz NOT NULL,
 old_plan text NOT NULL, old_occurrence uuid NOT NULL UNIQUE,
 new_plan text NOT NULL UNIQUE CHECK(new_plan ~ '^[0-9a-f]{64}$'), new_occurrence uuid NOT NULL UNIQUE,
 new_prepare timestamptz NOT NULL, new_deadline timestamptz NOT NULL, new_predecessor timestamptz,
 epoch integer NOT NULL CHECK(epoch>0), group_id bigint NOT NULL CHECK(group_id>0),
 new_source text NOT NULL, new_tree text NOT NULL, new_image text NOT NULL, policy_version integer NOT NULL,
 source_proof jsonb NOT NULL, retirement_binding jsonb NOT NULL,
 root_binding jsonb NOT NULL, opening_spent bigint NOT NULL CHECK(opening_spent>=0),
 caption_hash text NOT NULL CHECK(caption_hash ~ '^[0-9a-f]{64}$'),
 frame_hashes text[] NOT NULL CHECK(cardinality(frame_hashes)=4 AND array_lower(frame_hashes,1)=1 AND array_position(frame_hashes,NULL) IS NULL),
 pixel_hashes text[] NOT NULL CHECK(cardinality(pixel_hashes)=4 AND array_lower(pixel_hashes,1)=1 AND array_position(pixel_hashes,NULL) IS NULL),
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(target,old_due), UNIQUE(target,new_due),
 FOREIGN KEY(target,old_due) REFERENCES publication_f6.stock_scope,
 FOREIGN KEY(target,old_due) REFERENCES publication_f6.retired_control,
 FOREIGN KEY(target,new_due) REFERENCES publication_f6.appointment DEFERRABLE INITIALLY DEFERRED,
 CHECK(old_due<new_due AND new_prepare=new_due-interval '1320 seconds' AND new_due<new_deadline
       AND old_occurrence<>new_occurrence AND old_plan<>new_plan)
);

CREATE VIEW publication_f6.ready_transfer_retired_valid_v1 AS
 SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
 FROM publication_f6.stock_ready_transfer_v1 q
 JOIN publication_f6.retired_control r ON (r.target,r.due,r.plan_hash,r.occurrence)=(q.target,q.old_due,q.old_plan,q.old_occurrence)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(r.target,r.due,r.plan_hash)
 WHERE r.reason='missed_ready_transfer_v1' AND NOT arm.enabled
 AND to_jsonb(r)=q.retirement_binding
 AND ( SELECT jsonb_build_array(
   to_jsonb(a)-'frames'-'caption',
   (SELECT jsonb_agg(encode(sha256(f),'hex') ORDER BY n) FROM unnest(a.frames) WITH ORDINALITY u(f,n)),encode(sha256(convert_to(a.caption,'UTF8')),'hex'),
   to_jsonb(s),to_jsonb(p),to_jsonb(i),to_jsonb(e),to_jsonb(x),
   (SELECT jsonb_agg(jsonb_build_array(to_jsonb(g)-'payload',encode(sha256(g.payload),'hex')) ORDER BY g.ordinal)
      FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due)),
   (SELECT jsonb_agg(to_jsonb(d) ORDER BY d.ordinal,d.attempt_no)
      FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(a.target,a.due)),
   (SELECT jsonb_agg(to_jsonb(v) ORDER BY v.seq)
      FROM publication_f6.event v WHERE (v.target,v.due)=(a.target,a.due)))
 FROM publication_f6.appointment a JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p ON (p.target,p.due,p.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.vk_identity_policy i ON (i.target,i.due,i.plan_hash,i.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash,e.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_audit x ON (x.target,x.due,x.plan_hash,x.occurrence,x.epoch,x.prepare_at,x.deadline)=(e.target,e.due,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline)
 WHERE (a.target,a.due)=(q.target,q.old_due))=q.source_proof
 AND EXISTS (SELECT FROM publication_f6.stock_scope s
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE (s.target,s.due)=(q.target,q.old_due) AND root.spent>=q.opening_spent AND (to_jsonb(root)-'spent'-'denied')=(q.root_binding-'spent'-'denied'))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_run z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed z WHERE (z.target,z.due)=(q.target,q.old_due))
;

-- Preserve the prior three branches byte-for-byte, append the new family.
CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.retire_control_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='missed'
      AND r.retired_at>=safe.deadline AND r.reason='pre_dispatch_unstarted'
    UNION ALL
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.generation_quarantine_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='prep_unknown'
      AND r.retired_at>=greatest(safe.deadline,safe.lease_until)
      AND r.reason='prepublication_generation_unresolved'
    UNION ALL
    SELECT m.target,m.due,m.plan_hash,m.occurrence,m.retired_at
    FROM publication_f6.marked_retirement_valid_v2 m
    WHERE NOT EXISTS (SELECT FROM publication_f6.generation_quarantine_candidate g
                      WHERE (g.target,g.due)=(m.target,m.due))
    UNION ALL SELECT target,due,plan_hash,occurrence,retired_at
    FROM publication_f6.ready_transfer_retired_valid_v1;

CREATE VIEW publication_f6.ready_transfer_valid_v1 AS
 SELECT q.target,q.new_due AS due,q.new_plan AS plan_hash,q.new_occurrence AS occurrence,
 q.operation_id,q.input_digest,q.epoch,q.group_id,q.new_source AS source_sha,
 q.new_tree AS source_tree,q.new_image AS installed_oci,q.policy_version,
 q.new_prepare AS prepare_at,q.new_deadline AS deadline,q.new_predecessor AS predecessor,
 q.caption_hash,q.frame_hashes,q.pixel_hashes,q.old_due,q.old_plan,q.old_occurrence
 FROM publication_f6.stock_ready_transfer_v1 q
 JOIN publication_f6.ready_transfer_retired_valid_v1 r ON (r.target,r.due)=(q.target,q.old_due)
 JOIN publication_f6.appointment a ON (a.target,a.due)=(q.target,q.new_due)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(q.target,q.new_due,q.new_plan)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline)=
  (q.target,q.new_due,q.new_plan,q.new_occurrence,q.epoch,q.new_prepare,q.new_deadline)
 JOIN publication_f6.stock_plan p ON (p.target,p.due,p.plan_hash)=(q.target,q.new_due,q.new_plan)
 JOIN publication_f6.vk_identity_policy i ON (i.target,i.due,i.plan_hash,i.occurrence,i.policy_version,i.source_sha,i.source_tree,i.installed_oci)=
  (q.target,q.new_due,q.new_plan,q.new_occurrence,q.policy_version,q.new_source,q.new_tree,q.new_image)
 JOIN publication_f6.photo_retention_hold h ON (h.target,h.due,h.occurrence,h.reason)=(q.target,q.new_due,q.new_occurrence,'incident')
 WHERE (a.prepare_at,a.deadline,a.epoch,a.wall_group_id)=(q.new_prepare,q.new_deadline,q.epoch,q.group_id)
 AND a.predecessor IS NOT DISTINCT FROM q.new_predecessor
 AND encode(sha256(convert_to(a.caption,'UTF8')),'hex')=q.caption_hash
 AND a.frame_hashes=q.frame_hashes AND a.frames_erased_at IS NULL
 AND (SELECT array_agg(encode(sha256(f),'hex') ORDER BY n) FROM unnest(a.frames) WITH ORDINALITY AS u(f,n))=q.frame_hashes
 AND NOT EXISTS (SELECT FROM publication_f6.stock_scope s WHERE (s.target,s.due)=(q.target,q.new_due))
 AND NOT EXISTS (SELECT FROM publication_f6.generation_item g WHERE (g.target,g.due)=(q.target,q.new_due))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(q.target,q.new_due))
 AND EXISTS (SELECT FROM publication_f6.event v WHERE (v.target,v.due,v.kind,v.at)=(q.target,q.new_due,'ready',q.recorded_at));

CREATE FUNCTION publication_f6.ready_transfer_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE root publication_f6.stock_allowance%ROWTYPE; src publication_f6.appointment%ROWTYPE;
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
 RAISE check_violation USING MESSAGE='ready transfer immutable owner receipt'; END IF;
 SELECT x.* INTO STRICT root FROM publication_f6.stock_allowance x
 JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
 WHERE (s.target,s.due)=(NEW.target,NEW.old_due) FOR UPDATE OF x;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 SELECT * INTO STRICT src FROM publication_f6.appointment
 WHERE (target,due)=(NEW.target,NEW.old_due) FOR UPDATE;
 PERFORM 1 FROM publication_f6.runtime_arm WHERE (target,due)=(NEW.target,NEW.old_due) FOR UPDATE;
 IF NEW.root_binding<>to_jsonb(root) OR NEW.opening_spent<>root.spent
 OR root.spent<>(SELECT coalesce(sum(d.charge),0) FROM publication_f6.stock_attempt d
 JOIN publication_f6.stock_scope s USING(target,due)
 WHERE (s.provider,s.account,s.pool,s.utc_day)=(root.provider,root.account,root.pool,root.utc_day))
 OR src.lease_until IS NOT NULL OR clock_timestamp()<src.deadline OR clock_timestamp()>=NEW.new_prepare
 OR (src.epoch,src.wall_group_id) IS DISTINCT FROM (NEW.epoch,NEW.group_id)
 OR NEW.caption_hash IS DISTINCT FROM encode(sha256(convert_to(src.caption,'UTF8')),'hex')
 OR NEW.frame_hashes IS DISTINCT FROM src.frame_hashes
 OR NEW.pixel_hashes IS DISTINCT FROM (SELECT array_agg(d.pixel_hash ORDER BY d.ordinal)
 FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(NEW.target,NEW.old_due) AND d.ordinal>0 AND d.fate='winner')
 OR (SELECT count(DISTINCT h) FROM unnest(NEW.pixel_hashes) h)<>4
 OR NOT EXISTS (SELECT FROM publication_f6.ready_transfer_candidate_v1 c
 WHERE (c.target,c.due,c.plan_hash,c.occurrence,c.source_proof)=
 (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.source_proof))
 OR NOT EXISTS (SELECT FROM publication_f6.retired_control r
 WHERE (r.target,r.due,r.plan_hash,r.occurrence,r.reason)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,'missed_ready_transfer_v1')
 AND to_jsonb(r)=NEW.retirement_binding AND r.retired_at>=greatest(src.deadline,src.lease_until))
 OR EXISTS (SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(NEW.target,NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_scope s WHERE (s.target,s.due)=(NEW.target,NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_ready_transfer_v1 q WHERE q.target=NEW.target
 AND (q.new_due=NEW.old_due OR q.old_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_allowance_continuation c WHERE c.target=NEW.target
 AND (c.old_due IN (NEW.old_due,NEW.new_due) OR c.new_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_daily_regrant_v2 c WHERE c.target=NEW.target
 AND (c.old_due IN (NEW.old_due,NEW.new_due) OR c.new_due=NEW.new_due))
 THEN RAISE check_violation USING MESSAGE='ready transfer source admission denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ready_transfer_guard BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.stock_ready_transfer_v1
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_guard_v1();
CREATE TRIGGER ready_transfer_no_truncate BEFORE TRUNCATE ON publication_f6.stock_ready_transfer_v1
 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.ready_transfer_guard_v1();

CREATE FUNCTION publication_f6.is_ready_transfer_key_v1(p_target text,p_due timestamptz)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
 SELECT EXISTS (SELECT FROM publication_f6.stock_ready_transfer_v1 WHERE (target,new_due)=(p_target,p_due))
$$;
-- Keep ordinary stock_seal_guard_v1's implementation untouched. Disjoint routes.
DROP TRIGGER stock_check_ordered_seal ON publication_f6.appointment;
CREATE TRIGGER stock_check_ordered_seal BEFORE UPDATE OF state ON publication_f6.appointment
 FOR EACH ROW WHEN (NOT publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due))
 EXECUTE FUNCTION publication_f6.stock_seal_guard_v1();
CREATE FUNCTION publication_f6.ready_transfer_seal_guard_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF OLD.state IS DISTINCT FROM NEW.state AND NEW.state='ready' THEN
 IF session_user<>pg_get_userbyid((SELECT relowner FROM pg_class WHERE oid=TG_RELID))
 OR OLD.state<>'pending' OR OLD.owner IS NOT NULL OR OLD.prep_attempts<>0
 OR OLD.prepare_started OR OLD.dispatch_started OR OLD.lease_until IS NOT NULL
 OR (to_jsonb(OLD)-ARRAY['state','epoch','wall_group_id','caption','frames','frame_hashes'])
 IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['state','epoch','wall_group_id','caption','frames','frame_hashes'])
 OR NOT EXISTS (
 SELECT FROM publication_f6.stock_ready_transfer_v1 q
 JOIN publication_f6.appointment src ON (src.target,src.due)=(q.target,q.old_due)
 JOIN publication_f6.ready_transfer_retired_valid_v1 r ON (r.target,r.due)=(q.target,q.old_due)
 WHERE (q.target,q.new_due)=(NEW.target,NEW.due)
 AND (NEW.epoch,NEW.wall_group_id)=(q.epoch,q.group_id)
 AND (NEW.caption,NEW.frames,NEW.frame_hashes)=(src.caption,src.frames,src.frame_hashes)
 AND q.caption_hash=encode(sha256(convert_to(NEW.caption,'UTF8')),'hex')
 AND q.frame_hashes=NEW.frame_hashes AND clock_timestamp()<q.new_prepare
 AND (NEW.prepare_at,NEW.deadline)=(q.new_prepare,q.new_deadline)
 AND NEW.predecessor IS NOT DISTINCT FROM q.new_predecessor
 AND EXISTS (SELECT FROM publication_f6.runtime_arm a WHERE (a.target,a.due,a.plan_hash)=(q.target,q.new_due,q.new_plan) AND a.enabled)
 AND EXISTS (SELECT FROM publication_f6.photo_retention_hold h WHERE (h.target,h.due,h.occurrence,h.reason)=(q.target,q.new_due,q.new_occurrence,'incident'))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_scope z WHERE (z.target,z.due)=(q.target,q.new_due))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt z WHERE (z.target,z.due)=(q.target,q.new_due))
 AND NOT EXISTS (SELECT FROM publication_f6.generation_item z WHERE (z.target,z.due)=(q.target,q.new_due)))
 THEN RAISE check_violation USING MESSAGE='ready transfer exact owner seal denied'; END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_check_transfer_seal BEFORE UPDATE OF state ON publication_f6.appointment
 FOR EACH ROW WHEN (publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due))
 EXECUTE FUNCTION publication_f6.ready_transfer_seal_guard_v1();

CREATE FUNCTION publication_f6.ready_transfer_complete_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE q publication_f6.stock_ready_transfer_v1%ROWTYPE;
BEGIN
 IF TG_TABLE_NAME='retired_control' THEN
 IF NEW.reason<>'missed_ready_transfer_v1' THEN RETURN NULL; END IF;
 SELECT * INTO q FROM publication_f6.stock_ready_transfer_v1 WHERE (target,old_due)=(NEW.target,NEW.due);
 ELSE q=NEW; END IF;
 IF q.operation_id IS NULL OR NOT EXISTS (
 SELECT FROM publication_f6.ready_transfer_valid_v1 v
 JOIN publication_f6.appointment a ON (a.target,a.due)=(v.target,v.due)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(v.target,v.due,v.plan_hash)
 JOIN publication_f6.stock_scope s ON (s.target,s.due)=(q.target,q.old_due)
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE v.operation_id=q.operation_id AND arm.enabled AND a.state='ready'
 AND NOT a.prepare_started AND NOT a.dispatch_started AND a.prep_attempts=0 AND a.owner IS NULL
 AND a.lease_until IS NULL AND a.accepted_at IS NULL AND a.post_id IS NULL
 AND to_jsonb(root)=q.root_binding
 AND publication_f6.ready_transfer_source_proof_v1(q.target,q.old_due)=q.source_proof
 AND (SELECT array_agg(e.kind ORDER BY e.seq) FROM publication_f6.event e
      WHERE (e.target,e.due)=(q.target,q.new_due))=ARRAY['scheduled','ready']::text[]
 ) THEN RAISE check_violation USING MESSAGE='ready transfer incomplete transaction'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ready_transfer_complete AFTER INSERT ON publication_f6.stock_ready_transfer_v1
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_complete_v1();
CREATE CONSTRAINT TRIGGER ready_transfer_retirement_complete AFTER INSERT ON publication_f6.retired_control
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_complete_v1();

CREATE FUNCTION publication_f6.ready_transfer_no_generation_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due) THEN
 RAISE check_violation USING MESSAGE='ready transfer cannot generate'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER generation_no_ready_transfer BEFORE INSERT ON publication_f6.generation_item
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_no_generation_v1();

CREATE TRIGGER attempt_no_ready_transfer BEFORE INSERT ON publication_f6.stock_attempt
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_no_generation_v1();

CREATE OR REPLACE FUNCTION publication_f6.stock_scope_new_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due) OR NOT EXISTS (
   SELECT FROM publication_f6.appointment a
   JOIN publication_f6.runtime_arm r USING(target,due)
   JOIN publication_f6.expiry_scope e USING(target,due)
   JOIN publication_f6.vk_identity_policy i USING(target,due)
   WHERE (a.target,a.due)=(NEW.target,NEW.due)
     AND a.prepare_at=a.due-interval '1320 seconds' AND clock_timestamp()<a.prepare_at
     AND a.state='pending' AND a.prep_attempts=0 AND a.owner IS NULL
     AND r.enabled AND r.plan_hash=NEW.plan_hash AND e.plan_hash=NEW.plan_hash
     AND e.occurrence=NEW.occurrence AND i.plan_hash=NEW.plan_hash
     AND i.occurrence=NEW.occurrence AND i.source_tree=NEW.source_tree
     AND i.installed_oci=NEW.installed_oci
 ) OR NEW.claim IS NOT NULL OR NEW.run IS NOT NULL OR NEW.held THEN
   RAISE check_violation USING MESSAGE='stock scope requires a fresh exact armed plan';
 END IF;
 RETURN NEW;
END $$;
CREATE FUNCTION publication_f6.ready_transfer_no_alternate_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 PERFORM 1 FROM publication_f6.stock_allowance WHERE
 (provider,account,pool,utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF EXISTS (SELECT FROM publication_f6.stock_ready_transfer_v1 q WHERE q.target=NEW.target
 AND (q.old_due IN (NEW.old_due,NEW.new_due) OR q.new_due IN (NEW.old_due,NEW.new_due))) THEN
 RAISE check_violation USING MESSAGE='ready transfer alternate successor denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER continuation_aaa_no_ready_transfer BEFORE INSERT ON publication_f6.stock_allowance_continuation
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_no_alternate_v1();
CREATE TRIGGER daily_aaa_no_ready_transfer BEFORE INSERT ON publication_f6.stock_daily_regrant_v2
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_no_alternate_v1();
REVOKE ALL ON publication_f6.stock_ready_transfer_v1,publication_f6.ready_transfer_candidate_v1,
 publication_f6.ready_transfer_retired_valid_v1,publication_f6.ready_transfer_valid_v1 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.ready_transfer_source_proof_v1(text,timestamptz),
 publication_f6.is_ready_transfer_key_v1(text,timestamptz),publication_f6.ready_transfer_guard_v1(),
 publication_f6.ready_transfer_seal_guard_v1(),publication_f6.ready_transfer_complete_v1(),
 publication_f6.ready_transfer_no_generation_v1(),publication_f6.ready_transfer_no_alternate_v1() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
 REVOKE ALL ON publication_f6.stock_ready_transfer_v1,publication_f6.ready_transfer_candidate_v1,
 publication_f6.ready_transfer_retired_valid_v1,publication_f6.ready_transfer_valid_v1 FROM catruler_queue_worker;
 GRANT SELECT ON publication_f6.ready_transfer_valid_v1 TO catruler_queue_worker;
 GRANT EXECUTE ON FUNCTION publication_f6.is_ready_transfer_key_v1(text,timestamptz) TO catruler_queue_worker;
 END IF;
END $$;
-- F15: material admission flag is earned by the exact new worker claim, never by stalled READY or generic prep.
CREATE FUNCTION publication_f6.ready_transfer_claim_guard_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF NEW.prepare_started IS DISTINCT FROM OLD.prepare_started AND NOT (
   session_user='catruler_queue_worker' AND NOT OLD.prepare_started AND NEW.prepare_started
   AND OLD.state='ready' AND NEW.state='uploading' AND OLD.owner IS NULL AND NEW.owner IS NOT NULL
   AND OLD.lease_until IS NULL AND NEW.lease_until>clock_timestamp() AND NEW.lease_until<=NEW.deadline
   AND clock_timestamp()>=NEW.due AND clock_timestamp()<NEW.deadline
   AND (to_jsonb(NEW)-ARRAY['state','owner','lease_until','prepare_started'])=
       (to_jsonb(OLD)-ARRAY['state','owner','lease_until','prepare_started'])
   AND EXISTS(SELECT FROM publication_f6.ready_transfer_valid_v1 v
              WHERE (v.target,v.due,v.epoch,v.group_id)=(OLD.target,OLD.due,OLD.epoch,OLD.wall_group_id))
 ) THEN RAISE check_violation USING MESSAGE='ready transfer claim admission denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_ready_transfer_claim_guard BEFORE UPDATE OF prepare_started ON publication_f6.appointment
 FOR EACH ROW WHEN (publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due))
 EXECUTE FUNCTION publication_f6.ready_transfer_claim_guard_v1();
REVOKE ALL ON FUNCTION publication_f6.ready_transfer_claim_guard_v1() FROM PUBLIC;
-- END STOCK READY TRANSFER V1

COMMIT;
