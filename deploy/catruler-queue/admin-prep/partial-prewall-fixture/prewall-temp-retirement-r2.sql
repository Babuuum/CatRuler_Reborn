-- TEMP-RETIRE-01 R2. Exact split existing view-owner compatibility.
-- Implementation candidate for isolated PG testing only. No live owner adapter.
BEGIN;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';
SET LOCAL search_path=pg_catalog,pg_temp;
-- The existing cross-owner view has SELECT-only dependencies. Do not recursively lock it.
LOCK TABLE publication_f6.retired_control IN ACCESS EXCLUSIVE MODE NOWAIT;

DO $owner$
BEGIN
 IF session_user <> 'catruler_pilot' OR current_user <> session_user
    OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname=session_user AND rolsuper)
    OR pg_is_in_recovery()
    OR encode(sha256(convert_to(pg_get_viewdef('publication_f6.retired_control_valid'::regclass,false),'UTF8')),'hex')
       IS DISTINCT FROM 'c437de1e44b998be15eac1c2dbc28c9b527825762db1d59bc18095cf04d5e3a1'
    OR (SELECT encode(sha256(convert_to(pg_get_constraintdef(oid,false),'UTF8')),'hex') FROM pg_constraint
       WHERE conrelid='publication_f6.retired_control'::regclass AND conname='retired_control_reason_check')
       IS DISTINCT FROM '1eb83fd5450ed9c5f8096d46a5e779e44b738f8c29b0ae2e6292564fb548d375'
    OR NOT EXISTS (
      SELECT FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
       WHERE c.oid='catruler_admin_prep.admin02_admission_v1'::regclass
         AND r.rolname=session_user
    ) OR NOT EXISTS (
      SELECT FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
       WHERE c.oid='publication_f6.retired_control_valid'::regclass
         AND r.rolname='catruler_queue_admin'
    ) THEN RAISE check_violation USING MESSAGE='prewall archive owner boundary'; END IF;
END
$owner$;

CREATE VIEW catruler_admin_prep.prewall_temp_candidate_v1 AS
SELECT g.approval,g.occurrence,g.target,g.due,g.plan_hash,g.config_hash,
       g.group_id,g.epoch,g.account,g.model,g.worker,q.prepare_at,q.deadline,
       c.owner AS prep_owner,c.lease_until AS prep_lease,
       s.vk_owner,r.lease_until AS send_lease,r.attempt,
       i.finished_at,i.reserved_at
FROM catruler_admin_prep.grant_v1 g
JOIN publication_f6.expiry_scope q USING (target,due,plan_hash,occurrence)
JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
JOIN publication_f6.appointment a USING (target,due)
JOIN catruler_admin_prep.consumed_v1 c USING (approval)
JOIN catruler_admin_prep.send_admitted_v1 s USING (approval)
JOIN publication_f6.vk_run r USING (target,due)
JOIN publication_f6.vk_intent i USING (target,due,attempt)
WHERE g.target='catruler-pilot-live'
  AND g.due='2026-12-23 14:34:00+00'::timestamptz
  AND g.approval='181559aa-bee4-412d-b05f-355d899c1a6e'::uuid
  AND g.occurrence='b0728fdd-6f41-4a4c-8289-b103c0a35630'::uuid
  AND g.plan_hash='bf589dc7500bc0f35e7099df7e7ffb5259d226ccf3a568c5c0d82f87095695e6'
  AND g.epoch=1
  AND g.config_hash='1a8274055080e0bff92b3b7c3bf9057c9852c2748c6de5a8eb6f817b1e5601c6'
  AND g.source_sha='671d132b543faf5e527c75e12718a01fd3ba8a70'
  AND g.installed_oci='sha256:91af12b5d8d7fc1104fb57edb227a4662c3cd5852a348b03586343c3929becec'
  AND (g.group_id,g.prepare_at,g.deadline)=(209710041,'2026-12-23 14:24:00+00'::timestamptz,'2026-12-23 14:39:00+00'::timestamptz)
  AND (g.epoch,g.prepare_at,g.deadline)=(q.epoch,q.prepare_at,q.deadline)
  AND (a.prepare_at,a.deadline,a.epoch,a.wall_group_id)=(g.prepare_at,g.deadline,g.epoch,g.group_id)
  AND a.state='upload_unknown' AND a.prepare_started AND a.prep_attempts=1
  AND NOT a.dispatch_started AND a.post_id IS NULL AND a.accepted_at IS NULL
  AND a.predecessor IS NULL AND a.bridge_refs IS NULL
  AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
  AND g.prepare_at<=c.claimed_at AND c.claimed_at<c.lease_until AND c.lease_until<=g.due
  AND c.owner<>s.vk_owner AND g.due<=s.admitted_at AND s.admitted_at<r.lease_until
  AND r.lease_until<=g.deadline
  AND (r.owner,r.epoch,r.group_id,r.lease_until)=(s.vk_owner,a.epoch,a.wall_group_id,a.lease_until)
  AND a.owner=s.vk_owner AND a.caption IS NOT NULL AND cardinality(a.frame_hashes)=4
  AND r.caption_hash=encode(sha256(convert_to(a.caption,'UTF8')),'hex')
  AND (i.owner,i.epoch,i.stage,i.ordinal,i.seq)=(r.owner,r.epoch,'temp',1,1)
  AND (i.reserved_at,i.finished_at)=('2026-12-23 14:34:17.654653+00'::timestamptz,'2026-12-23 14:34:19.701828+00'::timestamptz)
  AND s.admitted_at<i.reserved_at AND i.finished_at<r.lease_until
  AND i.outcome='unknown' AND i.grant_outcome='ok' AND i.wire_started IS TRUE AND i.post_id IS NULL
  AND (SELECT count(*) FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))=1
  AND NOT EXISTS (SELECT FROM catruler_admin_prep.revoked_v1 x WHERE x.approval=g.approval)
  AND NOT EXISTS (SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(a.target,a.due))
  AND (SELECT count(*) FROM publication_f6.vk_item x
       WHERE (x.target,x.due)=(a.target,a.due))=4
  AND NOT EXISTS (SELECT FROM publication_f6.vk_item x
       WHERE (x.target,x.due)=(a.target,a.due) AND
       (x.saved OR num_nonnulls(x.photo_owner,x.photo_id,x.requires_access_key)<>0 OR
        x.frame_hash IS DISTINCT FROM a.frame_hashes[x.ordinal]))
  AND (SELECT count(*) FROM publication_f6.generation_item x
       WHERE (x.target,x.due)=(a.target,a.due))=5
  AND NOT EXISTS (SELECT FROM publication_f6.generation_item x
       WHERE (x.target,x.due)=(a.target,a.due) AND (
         x.status<>'ready' OR x.reserved_owner IS DISTINCT FROM c.owner
         OR x.reserved_at IS NULL OR x.reserved_at<c.claimed_at OR x.reserved_at>=c.lease_until
         OR x.utc_day IS DISTINCT FROM g.utc_day OR x.account<>g.account
         OR x.payload_hash IS DISTINCT FROM
             CASE WHEN x.ordinal=0 THEN r.caption_hash ELSE a.frame_hashes[x.ordinal] END))
  AND (SELECT count(*) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due)
       AND x.kind='upload_unknown')=1
  AND EXISTS (SELECT FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due)
       AND x.kind='upload_unknown' AND x.at=i.finished_at)
  AND NOT EXISTS (SELECT FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due)
       AND (x.at>i.finished_at OR x.kind IN ('intent','transport_started','accepted',
          'unknown','rejected','proof_mismatch','confirmed','attachments_ready','missed','prep_unknown','invalid_material')));

CREATE TABLE catruler_admin_prep.prewall_temp_admission_v1 (
    approval uuid PRIMARY KEY REFERENCES catruler_admin_prep.consumed_v1(approval),
    occurrence uuid NOT NULL UNIQUE,
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL,
    config_hash text NOT NULL,
    prep_owner uuid NOT NULL,
    prep_lease timestamptz NOT NULL,
    vk_owner uuid NOT NULL,
    send_lease timestamptz NOT NULL,
    attempt uuid NOT NULL,
    history_sha text NOT NULL CHECK (history_sha ~ '^[0-9a-f]{64}$'),
    owner_scope_sha text NOT NULL CHECK (owner_scope_sha ~ '^[0-9a-f]{64}$'),
    checker_scope_sha text NOT NULL CHECK (checker_scope_sha ~ '^[0-9a-f]{64}$'),
    after_restore_sha text NOT NULL CHECK (after_restore_sha ~ '^[0-9a-f]{64}$'),
    db_marker_sha text NOT NULL CHECK (db_marker_sha ~ '^[0-9a-f]{64}$'),
    admitted_by name NOT NULL CHECK (admitted_by='catruler_pilot'),
    quiescence_at timestamptz NOT NULL,
    admitted_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    UNIQUE (target,due), UNIQUE (approval,owner_scope_sha,checker_scope_sha,after_restore_sha,history_sha),
    FOREIGN KEY (target,due,plan_hash) REFERENCES publication_f6.runtime_arm(target,due,plan_hash),
    CHECK (owner_scope_sha NOT IN (checker_scope_sha,after_restore_sha,history_sha,db_marker_sha)
       AND checker_scope_sha NOT IN (after_restore_sha,history_sha,db_marker_sha)
       AND after_restore_sha NOT IN (history_sha,db_marker_sha) AND history_sha<>db_marker_sha),
    CHECK (quiescence_at<=admitted_at AND admitted_at<expires_at
       AND expires_at<=quiescence_at+interval '5 minutes')
);
CREATE TRIGGER prewall_temp_admission_append_only
BEFORE UPDATE OR DELETE ON catruler_admin_prep.prewall_temp_admission_v1
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();

CREATE TABLE catruler_admin_prep.prewall_temp_archive_v1 (
    approval uuid PRIMARY KEY,
    owner_scope_sha text NOT NULL,
    checker_scope_sha text NOT NULL,
    after_restore_sha text NOT NULL,
    history_sha text NOT NULL,
    retired_at timestamptz NOT NULL,
    actor name NOT NULL CHECK (actor='catruler_queue_admin'),
    FOREIGN KEY(approval,owner_scope_sha,checker_scope_sha,after_restore_sha,history_sha)
      REFERENCES catruler_admin_prep.prewall_temp_admission_v1
       (approval,owner_scope_sha,checker_scope_sha,after_restore_sha,history_sha)
);
CREATE TRIGGER prewall_temp_archive_append_only
BEFORE UPDATE OR DELETE ON catruler_admin_prep.prewall_temp_archive_v1
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();

-- A bounded immutable occurrence projection; no output contains protected payloads.
CREATE VIEW catruler_admin_prep.prewall_temp_history_v1 AS
 SELECT c.target,c.due,encode(sha256(convert_to(jsonb_build_object(
   'candidate',jsonb_build_array(c.approval,c.occurrence,c.target,c.due AT TIME ZONE 'UTC',c.plan_hash,c.config_hash,c.group_id,c.epoch,c.account,c.model,c.worker,c.prepare_at AT TIME ZONE 'UTC',c.deadline AT TIME ZONE 'UTC',c.prep_owner,c.prep_lease AT TIME ZONE 'UTC',c.vk_owner,c.send_lease AT TIME ZONE 'UTC',c.attempt,c.finished_at AT TIME ZONE 'UTC',c.reserved_at AT TIME ZONE 'UTC'),
   'appointment',(SELECT jsonb_build_array(x.target,x.due AT TIME ZONE 'UTC',
      x.prepare_at AT TIME ZONE 'UTC',x.deadline AT TIME ZONE 'UTC',x.predecessor AT TIME ZONE 'UTC',
      x.state,x.owner,x.epoch,x.lease_until AT TIME ZONE 'UTC',x.prep_attempts,x.frame_hashes,
      x.prepare_started,x.dispatch_started,x.wall_group_id,x.accepted_at AT TIME ZONE 'UTC',x.post_id)
    FROM publication_f6.appointment x WHERE (x.target,x.due)=(c.target,c.due)),
   'events',(SELECT jsonb_agg(jsonb_build_array(x.seq,x.target,x.due AT TIME ZONE 'UTC',x.at AT TIME ZONE 'UTC',x.kind) ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(c.target,c.due)),
   'generation',(SELECT jsonb_agg(jsonb_build_array(x.ordinal,x.recipe_hash,x.account,x.route,x.model,x.seed,x.status,x.reserved_at AT TIME ZONE 'UTC',x.utc_day,x.reserved_owner,x.payload_hash) ORDER BY x.ordinal) FROM publication_f6.generation_item x WHERE (x.target,x.due)=(c.target,c.due)),
   'vk_run',(SELECT jsonb_build_array(x.attempt,x.lease_until AT TIME ZONE 'UTC',x.owner,x.epoch,x.group_id,x.caption_hash) FROM publication_f6.vk_run x WHERE (x.target,x.due)=(c.target,c.due)),
   'vk_items',(SELECT jsonb_agg(jsonb_build_array(x.ordinal,x.frame_hash,x.saved,x.photo_owner,x.photo_id,x.requires_access_key) ORDER BY x.ordinal) FROM publication_f6.vk_item x WHERE (x.target,x.due)=(c.target,c.due)),
   'vk_intent',(SELECT jsonb_build_array(x.stage,x.ordinal,x.seq,x.attempt,x.owner,x.epoch,x.reserved_at AT TIME ZONE 'UTC',x.finished_at AT TIME ZONE 'UTC',x.outcome,x.grant_outcome,x.wire_started,x.post_id) FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(c.target,c.due)),
   'grant',(SELECT jsonb_build_array(x.approval,x.occurrence,x.epoch,x.group_id,x.account,x.model,x.source_sha,x.installed_oci,x.config_hash,x.plan_hash,x.worker,x.utc_day,x.expires_at AT TIME ZONE 'UTC',x.issued_at AT TIME ZONE 'UTC',x.issuer) FROM catruler_admin_prep.grant_v1 x WHERE (x.target,x.due)=(c.target,c.due)),
   'consume',(SELECT jsonb_build_array(x.approval,x.owner,x.claimed_at AT TIME ZONE 'UTC',x.lease_until AT TIME ZONE 'UTC',x.claim_tx) FROM catruler_admin_prep.consumed_v1 x WHERE x.approval=c.approval),
   'send',(SELECT jsonb_build_array(x.approval,x.vk_owner,x.admitted_at AT TIME ZONE 'UTC',x.claim_tx) FROM catruler_admin_prep.send_admitted_v1 x WHERE x.approval=c.approval)
 )::text,'UTF8')),'hex') AS history_sha
 FROM catruler_admin_prep.prewall_temp_candidate_v1 c
 WHERE (SELECT count(*) FROM publication_f6.event x WHERE (x.target,x.due)=(c.target,c.due)) BETWEEN 1 AND 16;

CREATE FUNCTION catruler_admin_prep.prewall_temp_history_sha_v1(p_target text,p_due timestamptz)
RETURNS text LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
 SELECT h.history_sha FROM catruler_admin_prep.prewall_temp_history_v1 h
 WHERE (h.target,h.due)=(p_target,p_due)
$$;

ALTER TABLE publication_f6.retired_control
  DROP CONSTRAINT retired_control_reason_check,
  ADD CONSTRAINT retired_control_reason_check CHECK
     (reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved','admin_prep_consumed_unstarted',
       'admin_prep_phase_order_missed','prewall_temp_upload_unknown_quarantined'));

CREATE VIEW catruler_admin_prep.prewall_temp_valid_v1 AS
SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
FROM publication_f6.retired_control r
JOIN publication_f6.runtime_arm a USING(target,due,plan_hash)
JOIN catruler_admin_prep.prewall_temp_admission_v1 p USING(target,due,plan_hash,occurrence)
JOIN catruler_admin_prep.prewall_temp_archive_v1 x
  USING(approval,owner_scope_sha,checker_scope_sha,after_restore_sha,history_sha)
JOIN catruler_admin_prep.prewall_temp_candidate_v1 c USING(approval,occurrence,target,due,plan_hash,config_hash,
  prep_owner,prep_lease,vk_owner,send_lease,attempt)
WHERE NOT a.enabled AND r.retired_at=x.retired_at AND r.retired_at>greatest(c.deadline,c.prep_lease,c.send_lease)
  AND r.reason='prewall_temp_upload_unknown_quarantined'
  AND EXISTS (SELECT FROM catruler_admin_prep.prewall_temp_history_v1 h
    WHERE (h.target,h.due,h.history_sha)=(r.target,r.due,x.history_sha));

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
    SELECT target,due,plan_hash,occurrence,retired_at
    FROM catruler_admin_prep.unstarted_valid_v1
    UNION ALL
    SELECT target,due,plan_hash,occurrence,retired_at
    FROM catruler_admin_prep.admin02_valid_v1
    UNION ALL
    SELECT target,due,plan_hash,occurrence,retired_at
    FROM catruler_admin_prep.prewall_temp_valid_v1;

-- Called only in the verified stopped-host owner transaction. Refuse concurrent
-- DML on evidence tables so a missing row cannot appear after verification.
CREATE FUNCTION catruler_admin_prep.prewall_temp_lock_v1(p_target text,p_due timestamptz)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF NOT (p_target='catruler-pilot-live' AND p_due='2026-12-23 14:34:00+00'::timestamptz)
    OR current_setting('transaction_isolation')<>'read committed' THEN RETURN false; END IF;
 PERFORM 1 FROM publication_f6.target WHERE name=p_target FOR UPDATE NOWAIT;
 IF NOT FOUND THEN RETURN false; END IF;
 IF NOT pg_try_advisory_xact_lock(publication_f6.expiry_key(p_target,p_due)) THEN RETURN false; END IF;
 PERFORM FROM publication_f6.runtime_arm a JOIN publication_f6.appointment b USING(target,due)
   WHERE (a.target,a.due)=(p_target,p_due) AND a.enabled FOR UPDATE OF a,b NOWAIT;
 IF NOT FOUND THEN RETURN false; END IF;
 LOCK TABLE publication_f6.appointment,publication_f6.runtime_arm,publication_f6.expiry_scope,
   publication_f6.expiry_audit,publication_f6.retired_control,publication_f6.event,
   publication_f6.generation_item,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,
   publication_f6.fixture_item,publication_f6.free_policy,publication_f6.prep_budget,
   catruler_admin_prep.grant_v1,catruler_admin_prep.consumed_v1,
   catruler_admin_prep.revoked_v1,catruler_admin_prep.send_admitted_v1,
   catruler_admin_prep.prewall_temp_admission_v1,catruler_admin_prep.prewall_temp_archive_v1
   IN SHARE ROW EXCLUSIVE MODE NOWAIT;
 RETURN true;
END
$$;

CREATE FUNCTION catruler_admin_prep.prewall_temp_current_v1(p_target text,p_due timestamptz,p_marker text)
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
      WHERE a.target=p_target AND (b.due IS NULL OR s.due IS NULL OR a.due>p_due)
    )
    AND NOT EXISTS (
      SELECT FROM publication_f6.expiry_scope s LEFT JOIN publication_f6.runtime_arm a USING(target,due,plan_hash)
      WHERE s.target=p_target AND (a.due IS NULL OR s.due>p_due)
    )
$$;

CREATE FUNCTION catruler_admin_prep.admit_prewall_temp_v1(
    p_config text,p_prep_owner uuid,p_prep_lease timestamptz,p_vk_owner uuid,p_send_lease timestamptz,
    p_attempt uuid,p_history text,p_owner text,p_checker text,p_restore text,p_marker text,
    p_quiescence timestamptz,p_expires timestamptz)
RETURNS boolean LANGUAGE plpgsql
SET search_path=pg_catalog,pg_temp SET lock_timeout='3s' SET statement_timeout='5s' AS $$
DECLARE
 v_target constant text := 'catruler-pilot-live';
 v_due constant timestamptz := '2026-12-23 14:34:00+00';
 v_now timestamptz;
BEGIN
 IF current_user<>session_user OR session_user<>'catruler_pilot'
    OR inet_server_addr() IS NOT NULL OR inet_client_addr() IS NOT NULL
    OR p_quiescence IS NULL OR p_expires IS NULL
    OR NOT coalesce(catruler_admin_prep.prewall_temp_lock_v1(v_target,v_due),false)
    OR NOT coalesce(catruler_admin_prep.prewall_temp_current_v1(v_target,v_due,p_marker),false)
 THEN RETURN false; END IF;
 v_now:=clock_timestamp();
 IF NOT (p_quiescence<=v_now AND v_now<p_expires AND p_expires<=p_quiescence+interval '5 minutes') THEN RETURN false; END IF;
 IF NOT EXISTS (
    SELECT FROM catruler_admin_prep.prewall_temp_candidate_v1 c WHERE (c.target,c.due)=(v_target,v_due)
      AND (c.config_hash,c.prep_owner,c.prep_lease,c.vk_owner,c.send_lease,c.attempt)=
          (p_config,p_prep_owner,p_prep_lease,p_vk_owner,p_send_lease,p_attempt)
      AND greatest(c.deadline,c.prep_lease,c.send_lease)<p_quiescence
      AND c.finished_at<p_quiescence)
    OR p_history IS DISTINCT FROM catruler_admin_prep.prewall_temp_history_sha_v1(v_target,v_due)
 THEN RETURN false; END IF;
 INSERT INTO catruler_admin_prep.prewall_temp_admission_v1
 SELECT c.approval,c.occurrence,c.target,c.due,c.plan_hash,c.config_hash,c.prep_owner,
        c.prep_lease,c.vk_owner,c.send_lease,c.attempt,p_history,p_owner,p_checker,p_restore,p_marker,
        session_user,p_quiescence,v_now,p_expires
 FROM catruler_admin_prep.prewall_temp_candidate_v1 c WHERE (c.target,c.due)=(v_target,v_due)
 ON CONFLICT DO NOTHING;
 RETURN FOUND;
END
$$;

CREATE FUNCTION catruler_admin_prep.archive_prewall_temp_v1(p_owner text,p_checker text,p_restore text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,pg_temp SET lock_timeout='3s' SET statement_timeout='5s' AS $$
DECLARE
 v_target constant text := 'catruler-pilot-live';
 v_due constant timestamptz := '2026-12-23 14:34:00+00';
 p catruler_admin_prep.prewall_temp_admission_v1%ROWTYPE;
 v_now timestamptz;
 v_rows integer;
BEGIN
 IF session_user<>'catruler_queue_admin'
    OR NOT coalesce(catruler_admin_prep.prewall_temp_lock_v1(v_target,v_due),false) THEN RETURN false; END IF;
 SELECT * INTO p FROM catruler_admin_prep.prewall_temp_admission_v1
 WHERE (target,due,owner_scope_sha,checker_scope_sha,after_restore_sha)=(v_target,v_due,p_owner,p_checker,p_restore);
 IF NOT FOUND OR NOT coalesce(catruler_admin_prep.prewall_temp_current_v1(v_target,v_due,p.db_marker_sha),false)
    OR p.history_sha IS DISTINCT FROM catruler_admin_prep.prewall_temp_history_sha_v1(v_target,v_due)
 THEN RETURN false; END IF;
 v_now:=clock_timestamp();
 IF NOT (p.admitted_at<=v_now AND v_now<p.expires_at) THEN RETURN false; END IF;
 INSERT INTO publication_f6.retired_control(target,due,plan_hash,occurrence,retired_at,reason)
 VALUES (p.target,p.due,p.plan_hash,p.occurrence,v_now,'prewall_temp_upload_unknown_quarantined');
 INSERT INTO catruler_admin_prep.prewall_temp_archive_v1
 VALUES (p.approval,p.owner_scope_sha,p.checker_scope_sha,p.after_restore_sha,p.history_sha,v_now,session_user);
 UPDATE publication_f6.runtime_arm SET enabled=false WHERE (target,due,plan_hash)=(p.target,p.due,p.plan_hash) AND enabled;
 GET DIAGNOSTICS v_rows=ROW_COUNT;
 IF v_rows<>1 OR NOT EXISTS (SELECT FROM catruler_admin_prep.prewall_temp_valid_v1 v
    WHERE (v.target,v.due,v.plan_hash,v.occurrence)=(p.target,p.due,p.plan_hash,p.occurrence))
 THEN RAISE check_violation USING MESSAGE='prewall archive invariant'; END IF;
 RETURN true;
END
$$;

CREATE FUNCTION catruler_admin_prep.confirm_prewall_temp_v1(p_owner text,p_checker text,p_restore text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
 SELECT session_user='catruler_queue_admin' AND EXISTS (
   SELECT FROM catruler_admin_prep.prewall_temp_valid_v1 v
   JOIN catruler_admin_prep.prewall_temp_admission_v1 p USING(target,due,plan_hash,occurrence)
   WHERE (p.owner_scope_sha,p.checker_scope_sha,p.after_restore_sha)=(p_owner,p_checker,p_restore)
 )
$$;

REVOKE ALL ON catruler_admin_prep.prewall_temp_admission_v1,
  catruler_admin_prep.prewall_temp_archive_v1,catruler_admin_prep.prewall_temp_candidate_v1,
  catruler_admin_prep.prewall_temp_valid_v1,catruler_admin_prep.prewall_temp_history_v1 FROM PUBLIC,catruler_queue_admin;
-- Incumbent owner of retired_control_valid must see exactly its new five-field
-- union member, already visible in the stock view. Never grant private witnesses.
GRANT SELECT ON catruler_admin_prep.prewall_temp_valid_v1 TO catruler_queue_admin;
REVOKE ALL ON FUNCTION catruler_admin_prep.prewall_temp_history_sha_v1(text,timestamptz),
  catruler_admin_prep.prewall_temp_lock_v1(text,timestamptz),
  catruler_admin_prep.prewall_temp_current_v1(text,timestamptz,text),
  catruler_admin_prep.admit_prewall_temp_v1(text,uuid,timestamptz,uuid,timestamptz,uuid,text,text,text,text,text,timestamptz,timestamptz),
  catruler_admin_prep.archive_prewall_temp_v1(text,text,text),
  catruler_admin_prep.confirm_prewall_temp_v1(text,text,text) FROM PUBLIC,catruler_queue_admin;
GRANT EXECUTE ON FUNCTION catruler_admin_prep.archive_prewall_temp_v1(text,text,text),
  catruler_admin_prep.confirm_prewall_temp_v1(text,text,text) TO catruler_queue_admin;

DO $acl$
DECLARE queue_admin oid;
BEGIN
 SELECT oid INTO STRICT queue_admin FROM pg_roles WHERE rolname='catruler_queue_admin';
 IF EXISTS (SELECT FROM pg_class c CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
  WHERE c.relnamespace='catruler_admin_prep'::regnamespace AND c.relname LIKE 'prewall_temp_%'
    AND a.grantee<>c.relowner AND NOT (
      c.relname='prewall_temp_valid_v1' AND a.grantee=queue_admin
      AND a.privilege_type='SELECT' AND NOT a.is_grantable)) OR NOT EXISTS (
   SELECT FROM pg_class c CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
   WHERE c.oid='catruler_admin_prep.prewall_temp_valid_v1'::regclass AND a.grantee=queue_admin
      AND a.privilege_type='SELECT' AND NOT a.is_grantable) OR EXISTS (
  SELECT FROM pg_proc p CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
  WHERE p.pronamespace='catruler_admin_prep'::regnamespace
    AND (p.proname LIKE 'prewall_temp_%' OR p.proname IN ('admit_prewall_temp_v1','archive_prewall_temp_v1','confirm_prewall_temp_v1'))
    AND a.grantee<>p.proowner AND NOT (p.proname IN ('archive_prewall_temp_v1','confirm_prewall_temp_v1')
        AND a.grantee=queue_admin AND a.privilege_type='EXECUTE' AND NOT a.is_grantable)
 ) THEN RAISE check_violation USING MESSAGE='prewall archive privilege drift'; END IF;
END
$acl$;
COMMIT;
