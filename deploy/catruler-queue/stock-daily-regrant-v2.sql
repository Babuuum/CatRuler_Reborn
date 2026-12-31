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

-- BEGIN MARKED QUARANTINE V2 CANDIDATE
CREATE TABLE publication_f6.marked_retirement_v2 (
 target text NOT NULL, due timestamptz NOT NULL,
 admission_digest text NOT NULL CHECK (admission_digest ~ '^[0-9a-f]{64}$'),
 retirement_binding jsonb NOT NULL,
 scope_binding jsonb NOT NULL, appointment_binding jsonb NOT NULL,
 plan_binding jsonb NOT NULL, identity_binding jsonb NOT NULL,
 opening_spent bigint NOT NULL CHECK (opening_spent>=0),
 PRIMARY KEY(target,due),
 FOREIGN KEY(target,due) REFERENCES publication_f6.stock_scope,
 FOREIGN KEY(target,due) REFERENCES publication_f6.retired_control
);
CREATE VIEW publication_f6.marked_retirement_valid_v2 AS
 SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
 FROM publication_f6.marked_retirement_v2 m
 JOIN publication_f6.retired_control r USING(target,due)
 JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy i USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE m.retirement_binding=to_jsonb(r) AND m.scope_binding=to_jsonb(s) AND m.plan_binding=to_jsonb(p)
 AND m.identity_binding=to_jsonb(i)
 AND m.appointment_binding=(to_jsonb(a)-'state')
 AND (r.plan_hash,r.occurrence)=(s.plan_hash,s.occurrence)
 AND r.reason='prepublication_generation_unresolved'
 AND NOT arm.enabled AND a.state='prep_unknown'
 AND r.retired_at>=greatest(a.deadline,a.lease_until)
 AND root.spent>=m.opening_spent
 AND NOT EXISTS (SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(a.target,a.due));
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
                      WHERE (g.target,g.due)=(m.target,m.due));
-- Admission evidence only; never recompute for durable receipt validity.
-- No clock predicate: the owner must check BOTH expiries under the root/target locks.
CREATE VIEW publication_f6.marked_generation_quarantine_candidate_v2 AS
SELECT a.target,a.due,s.plan_hash,s.occurrence,a.predecessor,a.owner,a.epoch,
       a.deadline,a.lease_until,s.provider,s.account,s.pool,s.utc_day,
       encode(sha256(convert_to(jsonb_build_array(
         to_jsonb(a),to_jsonb(s),to_jsonb(p),to_jsonb(identity),
         (SELECT to_jsonb(root) FROM publication_f6.stock_allowance root
          WHERE (root.provider,root.account,root.pool,root.utc_day)=
                (s.provider,s.account,s.pool,s.utc_day)),
         (SELECT jsonb_agg((to_jsonb(i)-'payload') ORDER BY i.ordinal)
          FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)),
         (SELECT jsonb_agg(to_jsonb(d) ORDER BY d.ordinal,d.attempt_no)
          FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(a.target,a.due)),
         (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq)
          FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))
       )::text,'UTF8')),'hex') AS proof_digest
FROM publication_f6.appointment a
JOIN publication_f6.stock_scope s USING(target,due)
JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
JOIN publication_f6.vk_identity_policy identity USING(target,due,plan_hash,occurrence)
JOIN publication_f6.target t ON t.name=a.target
WHERE a.state IN ('preparing','prep_unknown')
  AND s.claim=a.owner AND s.run IS NOT NULL AND NOT s.held
  AND (identity.source_tree,identity.installed_oci)=(s.source_tree,s.installed_oci)
  AND NOT EXISTS (
    SELECT FROM publication_f6.appointment earlier
    WHERE earlier.target=a.target AND earlier.due<a.due
      AND NOT EXISTS (SELECT FROM publication_f6.retired_control_valid r
        WHERE (r.target,r.due)=(earlier.target,earlier.due))
      AND (earlier.state<>'confirmed' OR NOT EXISTS (
        SELECT FROM publication_f6.vk_identity_confirmed c
        WHERE (c.target,c.due,c.known_post)=(earlier.target,earlier.due,earlier.post_id)
          AND c.content_status='exact_ref_match'))
  )
  AND a.epoch=t.epoch AND a.wall_group_id=t.wall_group_id
  AND t.free_account=s.account AND NOT t.bridge_fixture
  AND a.lease_until IS NOT NULL AND a.prep_attempts BETWEEN 1 AND 2
  AND a.prepare_started AND NOT a.dispatch_started
  AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
  AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
  AND a.bridge_refs IS NULL AND a.accepted_at IS NULL AND a.post_id IS NULL
  AND NOT EXISTS (SELECT FROM publication_f6.appointment x
                  WHERE x.target=a.target AND (x.due>a.due OR x.predecessor=a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(a.target,a.due))
  AND (SELECT count(*) FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
  AND (SELECT count(*) FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='preparing')=a.prep_attempts
  AND (SELECT count(*) FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prepare_started') BETWEEN 1 AND a.prep_attempts
  AND NOT EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
                  AND e.kind NOT IN ('scheduled','preparing','prepare_started','prep_unknown'))
  AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due))=5
  AND NOT EXISTS (
    SELECT FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)
      AND (i.account<>s.account OR i.utc_day<>s.utc_day
        OR i.status<>CASE WHEN i.ordinal=0 THEN 'ready' ELSE 'reserved' END
        OR i.reserved_owner IS DISTINCT FROM a.owner
        OR i.reserved_at<a.prepare_at OR i.reserved_at>=least(a.deadline,a.lease_until)
        OR NOT EXISTS (SELECT FROM publication_f6.stock_attempt d
            WHERE (d.target,d.due,d.ordinal)=(i.target,i.due,i.ordinal)
              AND d.wire_at IS NOT NULL AND d.finished_at IS NOT NULL
              AND ((i.ordinal=0 AND d.fate='winner' AND d.bytes_hash=i.payload_hash)
                OR (i.ordinal>0 AND d.fate='unknown' AND d.attempt_no=(
                  SELECT max(last.attempt_no) FROM publication_f6.stock_attempt last
                  WHERE (last.target,last.due,last.ordinal)=(i.target,i.due,i.ordinal))))))
  )
  AND NOT EXISTS (
    SELECT FROM publication_f6.stock_attempt d
    JOIN publication_f6.generation_item i USING(target,due,ordinal)
    JOIN publication_f6.stock_allowance root ON
      (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
    WHERE (d.target,d.due)=(a.target,a.due)
      AND (d.claim<>a.owner OR d.run<>s.run OR d.epoch<>a.epoch
        OR d.utc_day<>s.utc_day OR d.units<>s.units OR d.recipe<>i.recipe_hash
        OR d.route<>i.route OR d.seed IS DISTINCT FROM i.seed
        OR d.charge<>CASE WHEN d.ordinal=0 THEN root.caption_cost ELSE root.image_cost END
        OR d.reserved_at<a.prepare_at OR d.reserved_at>=least(a.deadline,a.lease_until)
        OR d.fate NOT IN ('unknown','definitive','winner','pool_denied')
        OR d.finished_at IS NULL)
  );
REVOKE ALL ON publication_f6.marked_generation_quarantine_candidate_v2 FROM PUBLIC;
CREATE FUNCTION publication_f6.marked_retirement_guard_v2() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='marked retirement immutable owner receipt';
 END IF;
 PERFORM 1 FROM publication_f6.stock_allowance root
 JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
 WHERE (s.target,s.due)=(NEW.target,NEW.due) FOR UPDATE OF root;
 PERFORM 1 FROM publication_f6.target t WHERE t.name=NEW.target FOR UPDATE;
 PERFORM 1 FROM publication_f6.appointment a
 JOIN publication_f6.runtime_arm arm USING(target,due)
 WHERE (a.target,a.due)=(NEW.target,NEW.due) FOR UPDATE OF a,arm;
 IF NOT EXISTS (
 SELECT FROM publication_f6.marked_generation_quarantine_candidate_v2 c
 JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy i USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE (c.target,c.due,c.proof_digest)=(NEW.target,NEW.due,NEW.admission_digest)
 AND NEW.retirement_binding=to_jsonb(r) AND NEW.scope_binding=to_jsonb(s) AND NEW.plan_binding=to_jsonb(p)
 AND NEW.identity_binding=to_jsonb(i)
 AND NEW.appointment_binding=(to_jsonb(a)-'state')
 AND NEW.opening_spent=root.spent AND arm.enabled
 AND clock_timestamp()>=greatest(a.deadline,a.lease_until)
 AND r.retired_at>=greatest(a.deadline,a.lease_until)
 AND r.reason='prepublication_generation_unresolved'
 ) THEN RAISE check_violation USING MESSAGE='marked retirement admission denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER marked_retirement_guard BEFORE INSERT OR UPDATE OR DELETE
 ON publication_f6.marked_retirement_v2 FOR EACH ROW
 EXECUTE FUNCTION publication_f6.marked_retirement_guard_v2();
CREATE TRIGGER marked_retirement_no_truncate BEFORE TRUNCATE
 ON publication_f6.marked_retirement_v2 FOR EACH STATEMENT
 EXECUTE FUNCTION publication_f6.marked_retirement_guard_v2();
REVOKE ALL ON publication_f6.marked_retirement_v2,
 publication_f6.marked_retirement_valid_v2 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.marked_retirement_guard_v2() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
 REVOKE ALL ON publication_f6.marked_retirement_v2,
 publication_f6.marked_retirement_valid_v2 FROM catruler_queue_worker;
 GRANT SELECT ON publication_f6.marked_retirement_valid_v2,
 publication_f6.retired_control_valid TO catruler_queue_worker;
 END IF;
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_expiry_owner') THEN
 REVOKE ALL ON publication_f6.marked_retirement_v2,
 publication_f6.marked_retirement_valid_v2,
 publication_f6.marked_generation_quarantine_candidate_v2 FROM catruler_expiry_owner;
 GRANT SELECT ON publication_f6.retired_control_valid TO catruler_expiry_owner;
 END IF;
END $$;
-- END MARKED QUARANTINE V2 CANDIDATE

-- BEGIN STOCK DAILY REGRANT V2
CREATE TABLE publication_f6.stock_daily_regrant_v2 (
    operation_id uuid PRIMARY KEY,
    input_digest text UNIQUE NOT NULL CHECK (input_digest ~ '^[0-9a-f]{64}$'),
    regrant_digest text UNIQUE NOT NULL CHECK (regrant_digest ~ '^[0-9a-f]{64}$'),
    provider text NOT NULL, account text NOT NULL, pool text NOT NULL, utc_day date NOT NULL,
    target text NOT NULL, old_due timestamptz NOT NULL, new_due timestamptz NOT NULL,
    base_digest text NOT NULL, old_plan text NOT NULL, new_plan text NOT NULL,
    old_occurrence uuid NOT NULL, new_occurrence uuid NOT NULL,
    old_tree text NOT NULL, new_tree text NOT NULL, old_image text NOT NULL, new_image text NOT NULL,
    old_profile text NOT NULL, new_profile text NOT NULL, units text NOT NULL,
    cost_digest text NOT NULL CHECK (cost_digest ~ '^[0-9a-f]{64}$'),
    image_cost bigint NOT NULL CHECK (image_cost=420),
    caption_cost bigint NOT NULL CHECK (caption_cost=730),
    evidence_digest text NOT NULL CHECK (evidence_digest ~ '^[0-9a-f]{64}$'),
    coverage text NOT NULL CHECK (coverage IN ('isolated','all_consumers')),
    observed_at timestamptz NOT NULL, effective_expiry timestamptz NOT NULL,
    grant_digest text NOT NULL CHECK (grant_digest ~ '^[0-9a-f]{64}$'),
    predecessor_mode text NOT NULL CHECK (predecessor_mode IN ('marked_quarantined','confirmed_exact')),
    proof_digest text NOT NULL CHECK (proof_digest ~ '^[0-9a-f]{64}$'),
    opening_spent bigint NOT NULL CHECK (opening_spent>=0),
    absolute_ceiling bigint NOT NULL CHECK (absolute_ceiling-opening_spent>=2410),
    UNIQUE(target,old_due), UNIQUE(target,new_due),
    FOREIGN KEY(provider,account,pool,utc_day) REFERENCES publication_f6.stock_allowance,
    FOREIGN KEY(target,old_due) REFERENCES publication_f6.stock_scope,
    FOREIGN KEY(target,new_due) REFERENCES publication_f6.stock_scope,
    CHECK (old_due<new_due AND base_digest<>regrant_digest
      AND (old_due AT TIME ZONE 'UTC')::date=utc_day AND (new_due AT TIME ZONE 'UTC')::date=utc_day
      AND (observed_at AT TIME ZONE 'UTC')::date=utc_day AND observed_at<effective_expiry
      AND effective_expiry<=((utc_day+1)::timestamp AT TIME ZONE 'UTC'))
);

CREATE FUNCTION publication_f6.stock_daily_regrant_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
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
CREATE TRIGGER stock_daily_regrant_guard BEFORE INSERT OR UPDATE OR DELETE
 ON publication_f6.stock_daily_regrant_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_daily_regrant_guard_v2();
CREATE TRIGGER stock_daily_regrant_no_truncate BEFORE TRUNCATE
 ON publication_f6.stock_daily_regrant_v2 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.stock_daily_regrant_guard_v2();
REVOKE ALL ON publication_f6.stock_daily_regrant_v2 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.stock_daily_regrant_guard_v2() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
 REVOKE ALL ON publication_f6.stock_daily_regrant_v2 FROM catruler_queue_worker;
 GRANT SELECT ON publication_f6.stock_daily_regrant_v2 TO catruler_queue_worker;
 END IF;
END $$;
-- END STOCK DAILY REGRANT V2
CREATE FUNCTION publication_f6.stock_continuation_cross_version_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 PERFORM 1 FROM publication_f6.stock_allowance WHERE
 (provider,account,pool,utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF EXISTS (SELECT FROM publication_f6.stock_daily_regrant_v2 d WHERE d.target=NEW.target
 AND (d.old_due=NEW.old_due OR d.new_due=NEW.new_due)) THEN
 RAISE check_violation USING MESSAGE='cross version successor denied'; END IF;
 RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION publication_f6.stock_continuation_cross_version_guard() FROM PUBLIC;
CREATE TRIGGER stock_continuation_aaa_cross_version BEFORE INSERT
 ON publication_f6.stock_allowance_continuation FOR EACH ROW
 EXECUTE FUNCTION publication_f6.stock_continuation_cross_version_guard();
COMMIT;
