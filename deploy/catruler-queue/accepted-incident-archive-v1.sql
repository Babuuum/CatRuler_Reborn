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

-- BEGIN ACCEPTED INCIDENT ARCHIVE V1
-- Retire only an already accepted, externally observed nonexact READY transfer.
-- This is not confirmation, reconciliation, or permission to replay the post.
ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check,
 ADD CONSTRAINT retired_control_reason_check CHECK (reason IN
 ('pre_dispatch_unstarted','prepublication_generation_unresolved','missed_ready_transfer_v1','accepted_identity_mismatch_v1'));

-- Canonicalize all timestamp-bearing receipts, including legacy READY proofs,
-- at the database evaluation boundary instead of trusting the caller TimeZone.
CREATE FUNCTION publication_f6.accepted_incident_candidate_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,group_id bigint,
 post_id bigint,accepted_at timestamptz,deadline timestamptz,lease_until timestamptz,
 caption_hash text,wall_reserved_at timestamptz,wall_finished_at timestamptz,
 expected_refs bigint[],source_digest text)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT v.target,v.due,v.plan_hash,v.occurrence,v.group_id,a.post_id,a.accepted_at,
 a.deadline,a.lease_until,run.caption_hash,wall.reserved_at AS wall_reserved_at,
 wall.finished_at AS wall_finished_at,items.refs AS expected_refs,
 encode(sha256(convert_to(jsonb_build_array(to_jsonb(a)-'frames'-'caption',to_jsonb(v),
 to_jsonb(arm)-'enabled',to_jsonb(run),to_jsonb(wall),to_jsonb(obs),to_jsonb(start),to_jsonb(term),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(w) ORDER BY w.stage,w.ordinal,w.seq) FROM publication_f6.vk_intent w WHERE (w.target,w.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)))::text,'UTF8')),'hex') AS source_digest
 FROM publication_f6.ready_transfer_valid_v1 v
 JOIN publication_f6.appointment a USING(target,due)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(v.target,v.due,v.plan_hash)
 JOIN publication_f6.vk_run run ON (run.target,run.due,run.owner,run.epoch,run.group_id,run.caption_hash)=(a.target,a.due,a.owner,a.epoch,a.wall_group_id,v.caption_hash)
 JOIN publication_f6.vk_intent wall ON (wall.target,wall.due,wall.attempt,wall.owner,wall.epoch,wall.stage,wall.ordinal,wall.seq)=(run.target,run.due,run.attempt,run.owner,run.epoch,'wall',0,1)
 JOIN publication_f6.vk_identity_observation obs ON (obs.target,obs.due,obs.plan_hash,obs.occurrence,obs.known_post,obs.attempt,obs.owner,obs.epoch,obs.group_id,obs.caption_sha)=(v.target,v.due,v.plan_hash,v.occurrence,a.post_id,run.attempt,run.owner,run.epoch,run.group_id,run.caption_hash)
 JOIN publication_f6.vk_identity_read_lifecycle start ON (start.target,start.due,start.phase,start.invocation,start.slot,start.known_post,start.plan_hash,start.occurrence)=(obs.target,obs.due,'START',obs.invocation,obs.slot,obs.known_post,obs.plan_hash,obs.occurrence)
 JOIN publication_f6.vk_identity_read_lifecycle term ON (term.target,term.due,term.phase,term.invocation,term.slot,term.known_post,term.plan_hash,term.occurrence)=(obs.target,obs.due,'TERMINAL',obs.invocation,obs.slot,obs.known_post,obs.plan_hash,obs.occurrence)
 CROSS JOIN LATERAL (SELECT array_agg(t.ref ORDER BY t.ordinal,t.n) refs,sha256(string_agg(int8send(t.ref),''::bytea ORDER BY t.ordinal,t.n)) digest FROM (SELECT i.ordinal,n,CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END ref FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n WHERE (i.target,i.due)=(a.target,a.due) AND i.saved AND i.frame_hash=a.frame_hashes[i.ordinal]) t) items
 WHERE a.state='accepted' AND a.prepare_started AND a.prep_attempts=0 AND a.dispatch_started AND a.owner IS NOT NULL AND a.lease_until=run.lease_until
 AND a.post_id IS NOT NULL AND a.accepted_at IS NOT NULL AND a.predecessor IS NULL
 AND wall.outcome='ok' AND wall.wire_started IS TRUE AND wall.post_id=a.post_id AND wall.finished_at=a.accepted_at AND wall.reserved_at>=a.due AND wall.finished_at<a.deadline
 AND obs.slot=1 AND obs.publication_status='unverified' AND obs.content_status='unverified' AND obs.reason='unverified_read' AND obs.proof_bits=15 AND obs.observed_refs IS NULL AND obs.provider_post_date IS NULL
 AND obs.expected_ref_digest=items.digest
 AND coalesce(array_ndims(items.refs)=1 AND array_lower(items.refs,1)=1 AND cardinality(items.refs)=8
   AND array_position(items.refs,NULL) IS NULL
   AND NOT EXISTS (SELECT 1 FROM generate_series(1,7,2) i WHERE items.refs[i]=0 OR items.refs[i]='-9223372036854775808'::bigint OR items.refs[i+1]<=0)
   AND (SELECT count(DISTINCT (items.refs[i],items.refs[i+1])) FROM generate_series(1,7,2) i)=4,false)
 AND start.status='started' AND term.status='recorded_unverified' AND term.at=obs.observed_at
 AND (SELECT count(*) FROM publication_f6.vk_identity_observation o WHERE (o.target,o.due)=(a.target,a.due))=1
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed c WHERE (c.target,c.due)=(a.target,a.due))
 AND (SELECT count(*) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due))=4
 AND (SELECT count(*) FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND i.stage='save' AND i.outcome='ok' AND i.wire_started IS TRUE)=4
 AND (SELECT count(*) FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND i.stage='wall')=1
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND (i.finished_at IS NULL OR i.wire_started IS DISTINCT FROM true OR i.outcome NOT IN ('ok','retryable_temp')))
 AND (SELECT array_agg(e.kind ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))=ARRAY['scheduled','ready','uploading','intent','transport_started','accepted']::text[]
$$;
CREATE VIEW publication_f6.accepted_incident_candidate_v1 AS
 SELECT * FROM publication_f6.accepted_incident_candidate_rows_v1();

CREATE TABLE publication_f6.accepted_incident_v1 (
 target text NOT NULL,due timestamptz NOT NULL,plan_hash text NOT NULL,occurrence uuid NOT NULL UNIQUE,
 operation_id uuid NOT NULL UNIQUE CHECK(operation_id<>'00000000-0000-0000-0000-000000000000'),
 group_id bigint NOT NULL CHECK(group_id>0),post_id bigint NOT NULL CHECK(post_id>0),
 accepted_at timestamptz NOT NULL,caption_hash text NOT NULL CHECK(caption_hash ~ '^[0-9a-f]{64}$'),
 source_digest text NOT NULL CHECK(source_digest ~ '^[0-9a-f]{64}$'),
 expected_refs bigint[] NOT NULL CHECK(publication_f6.vk_identity_refs_valid(expected_refs)),
 observed_refs bigint[] NOT NULL CHECK(publication_f6.vk_identity_refs_valid(observed_refs)),
 provider_post_date bigint NOT NULL CHECK(provider_post_date>0),
 forensic_evidence_sha text NOT NULL CHECK(forensic_evidence_sha ~ '^[0-9a-f]{64}$'),
 retirement_binding jsonb NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(target,due), FOREIGN KEY(target,due) REFERENCES publication_f6.retired_control,
 CHECK(expected_refs<>observed_refs)
);

CREATE FUNCTION publication_f6.accepted_incident_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
 RAISE check_violation USING MESSAGE='accepted incident immutable owner receipt'; END IF;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 PERFORM 1 FROM publication_f6.appointment WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 PERFORM 1 FROM publication_f6.runtime_arm WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 IF NOT EXISTS (SELECT FROM publication_f6.accepted_incident_candidate_v1 c
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence,c.group_id,c.post_id,c.accepted_at,c.caption_hash,c.source_digest,c.expected_refs)=
 (NEW.target,NEW.due,NEW.plan_hash,NEW.occurrence,NEW.group_id,NEW.post_id,NEW.accepted_at,NEW.caption_hash,NEW.source_digest,NEW.expected_refs)
 AND arm.enabled AND r.reason='accepted_identity_mismatch_v1' AND NEW.retirement_binding=to_jsonb(r)
 AND clock_timestamp()>=greatest(c.deadline,c.lease_until) AND r.retired_at>=greatest(c.deadline,c.lease_until)
 AND NEW.provider_post_date BETWEEN floor(extract(epoch FROM c.wall_reserved_at)) AND ceil(extract(epoch FROM c.wall_finished_at))
 AND NOT EXISTS (SELECT FROM publication_f6.appointment later WHERE later.target=c.target AND later.due>c.due))
 THEN RAISE check_violation USING MESSAGE='accepted incident exact retirement proof denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER accepted_incident_guard BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.accepted_incident_v1
 FOR EACH ROW EXECUTE FUNCTION publication_f6.accepted_incident_guard_v1();
CREATE TRIGGER accepted_incident_no_truncate BEFORE TRUNCATE ON publication_f6.accepted_incident_v1
 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.accepted_incident_guard_v1();

CREATE FUNCTION publication_f6.accepted_incident_valid_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,retired_at timestamptz)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
 FROM publication_f6.accepted_incident_v1 i
 JOIN publication_f6.accepted_incident_candidate_v1 c USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 WHERE NOT arm.enabled AND r.reason='accepted_identity_mismatch_v1' AND i.retirement_binding=to_jsonb(r)
 AND (i.group_id,i.post_id,i.accepted_at,i.caption_hash,i.source_digest,i.expected_refs)=(c.group_id,c.post_id,c.accepted_at,c.caption_hash,c.source_digest,c.expected_refs)
 AND r.retired_at>=greatest(c.deadline,c.lease_until) AND i.provider_post_date BETWEEN floor(extract(epoch FROM c.wall_reserved_at)) AND ceil(extract(epoch FROM c.wall_finished_at))
$$;
CREATE VIEW publication_f6.accepted_incident_valid_v1 AS
 SELECT * FROM publication_f6.accepted_incident_valid_rows_v1();

CREATE FUNCTION publication_f6.accepted_incident_complete_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
BEGIN
 IF TG_TABLE_NAME='retired_control' THEN
   IF NEW.reason<>'accepted_identity_mismatch_v1' THEN RETURN NULL; END IF;
 END IF;
 IF NOT EXISTS (SELECT FROM publication_f6.accepted_incident_valid_v1 v WHERE (v.target,v.due)=(NEW.target,NEW.due)) THEN
 RAISE check_violation USING MESSAGE='accepted incident incomplete owner retirement'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER accepted_incident_complete AFTER INSERT ON publication_f6.accepted_incident_v1 DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION publication_f6.accepted_incident_complete_v1();
CREATE CONSTRAINT TRIGGER accepted_incident_retirement_complete AFTER INSERT ON publication_f6.retired_control DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION publication_f6.accepted_incident_complete_v1();
REVOKE ALL ON publication_f6.accepted_incident_v1,publication_f6.accepted_incident_candidate_v1,publication_f6.accepted_incident_valid_v1 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.accepted_incident_guard_v1(),publication_f6.accepted_incident_complete_v1(),
 publication_f6.accepted_incident_candidate_rows_v1(),publication_f6.accepted_incident_valid_rows_v1() FROM PUBLIC;
-- Existing validated branches preserved, append disjoint owner archive.
-- The worker/expiry roles already have SELECT on this exact five-column
-- history projection. Its fixed, argument-free definer does not expose any
-- private receipt columns or admit mutations; UTC also normalizes the legacy
-- branches when called by a non-UTC session.
CREATE FUNCTION publication_f6.accepted_incident_retired_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,retired_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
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
    FROM publication_f6.ready_transfer_retired_valid_v1
    UNION ALL SELECT target,due,plan_hash,occurrence,retired_at FROM publication_f6.accepted_incident_valid_v1
$$;
REVOKE ALL ON FUNCTION publication_f6.accepted_incident_retired_rows_v1() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
  GRANT EXECUTE ON FUNCTION publication_f6.accepted_incident_retired_rows_v1() TO catruler_queue_worker;
 END IF;
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_expiry_owner') THEN
  GRANT EXECUTE ON FUNCTION publication_f6.accepted_incident_retired_rows_v1() TO catruler_expiry_owner;
 END IF;
END $$;
CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS
 SELECT * FROM publication_f6.accepted_incident_retired_rows_v1();
-- END ACCEPTED INCIDENT ARCHIVE V1

COMMIT;
