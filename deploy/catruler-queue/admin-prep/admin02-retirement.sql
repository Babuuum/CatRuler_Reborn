-- Exact cbf666ad Admin02 phase-order incident only; not a generic missed-admin recovery.
-- Requires the reviewed e29 retirement migration already installed; preserves its history.
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';

-- Only the positively identified existing DBA/object owner may stage evidence.
DO $owner_gate$
BEGIN
 IF session_user<>current_user OR current_user='catruler_queue_admin'
    OR to_regclass('catruler_admin_prep.unstarted_valid_v1') IS NULL
    OR NOT EXISTS (SELECT FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
                 WHERE c.oid='catruler_admin_prep.unstarted_admission_v1'::regclass
                   AND r.rolname=session_user) THEN
   RAISE check_violation USING MESSAGE='retirement migration requires existing separate DBA';
 END IF;
END
$owner_gate$;
CREATE TABLE catruler_admin_prep.admin02_admission_v1 (
    approval uuid PRIMARY KEY REFERENCES catruler_admin_prep.consumed_v1(approval),
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL CHECK (plan_hash ~ '^[0-9a-f]{64}$'),
    occurrence uuid NOT NULL UNIQUE,
    owner uuid NOT NULL,
    scheduled_at timestamptz NOT NULL,
    claimed_at timestamptz NOT NULL,
    marker_sha text NOT NULL CHECK (marker_sha ~ '^[0-9a-f]{64}$'),
    lease_until timestamptz NOT NULL,
    audit_at timestamptz NOT NULL,
    source_sha text NOT NULL CHECK (source_sha='cbf666ad37821602360bf0730a3e8632ee8a6a7b'),
    installed_oci text NOT NULL CHECK (installed_oci='sha256:f7600f24f7d5b24676dc6e53a8f3829847db70722c13e5acc2c36b208d2dce92'),
    config_hash text NOT NULL CHECK (config_hash ~ '^[0-9a-f]{64}$'),
    provenance text NOT NULL CHECK (provenance='admin02_phase_order_v1'),
    attestation_sha text NOT NULL UNIQUE CHECK (attestation_sha ~ '^[0-9a-f]{64}$'),
    dba_identity_sha text NOT NULL CHECK (dba_identity_sha ~ '^[0-9a-f]{64}$'),
    admitted_by name NOT NULL,
    admitted_at timestamptz NOT NULL,
    quiescence_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    CHECK (audit_at<quiescence_at AND quiescence_at<=admitted_at
           AND admitted_at<expires_at AND expires_at<=quiescence_at+interval '5 minutes'),
    UNIQUE(target,due), UNIQUE(approval,attestation_sha),
    FOREIGN KEY(target,due,plan_hash)
       REFERENCES publication_f6.runtime_arm(target,due,plan_hash)
);
REVOKE ALL ON catruler_admin_prep.admin02_admission_v1 FROM PUBLIC,catruler_queue_admin;
CREATE TRIGGER admin02_admission_append_only
    BEFORE UPDATE OR DELETE ON catruler_admin_prep.admin02_admission_v1
    FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();

CREATE TABLE catruler_admin_prep.admin02_retirement_v1 (
    approval uuid PRIMARY KEY REFERENCES catruler_admin_prep.consumed_v1(approval),
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL CHECK (plan_hash ~ '^[0-9a-f]{64}$'),
    occurrence uuid NOT NULL UNIQUE,
    owner uuid NOT NULL,
    lease_until timestamptz NOT NULL,
    audit_at timestamptz NOT NULL,
    provenance text NOT NULL CHECK (provenance='admin02_phase_order_v1'),
    attestation_sha text NOT NULL UNIQUE CHECK (attestation_sha ~ '^[0-9a-f]{64}$'),
    UNIQUE(target,due),
    FOREIGN KEY(approval,attestation_sha)
       REFERENCES catruler_admin_prep.admin02_admission_v1(approval,attestation_sha),
    FOREIGN KEY (target,due) REFERENCES publication_f6.retired_control(target,due),
    FOREIGN KEY(target,due,plan_hash)
       REFERENCES publication_f6.runtime_arm(target,due,plan_hash)
);
REVOKE ALL ON catruler_admin_prep.admin02_retirement_v1 FROM PUBLIC,catruler_queue_admin;
CREATE TRIGGER admin02_retirement_append_only
    BEFORE UPDATE OR DELETE ON catruler_admin_prep.admin02_retirement_v1
    FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();

CREATE VIEW catruler_admin_prep.admin02_candidate_v1 AS
SELECT g.approval,g.target,g.due,g.plan_hash,g.occurrence,g.source_sha,
       g.installed_oci,g.config_hash,g.epoch,g.group_id,g.account,g.model,
       c.owner,c.claimed_at,c.lease_until,q.observed_at AS audit_at,
       (SELECT min(e.at) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
         AND e.kind='scheduled') AS scheduled_at
FROM catruler_admin_prep.grant_v1 g
JOIN catruler_admin_prep.consumed_v1 c USING(approval)
JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
JOIN publication_f6.appointment a USING(target,due)
JOIN publication_f6.expiry_scope s USING(target,due,plan_hash,occurrence)
JOIN publication_f6.expiry_audit q USING(target,due,plan_hash,occurrence)
WHERE g.source_sha='cbf666ad37821602360bf0730a3e8632ee8a6a7b'
  AND g.installed_oci='sha256:f7600f24f7d5b24676dc6e53a8f3829847db70722c13e5acc2c36b208d2dce92'
  AND (s.epoch,s.prepare_at,s.deadline,q.epoch,q.prepare_at,q.deadline)=
      (g.epoch,g.prepare_at,g.deadline,g.epoch,g.prepare_at,g.deadline)
  AND (a.epoch,a.wall_group_id,a.prepare_at,a.deadline,a.owner,a.lease_until)=
      (g.epoch,g.group_id,g.prepare_at,g.deadline,c.owner,c.lease_until)
  AND a.predecessor IS NULL AND a.state='missed' AND a.prep_attempts=1
  AND NOT a.prepare_started AND NOT a.dispatch_started
  AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
  AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
  AND a.bridge_refs IS NULL AND a.accepted_at IS NULL AND a.post_id IS NULL
  AND q.result='missed' AND q.observed_at>=greatest(a.deadline,c.lease_until)
  AND g.prepare_at<=c.claimed_at AND c.claimed_at<c.lease_until
  AND c.lease_until<g.due AND g.due<g.deadline
  AND NOT EXISTS (SELECT FROM publication_f6.appointment x
                  WHERE x.target=a.target AND x.predecessor=a.due)
  AND NOT EXISTS (SELECT FROM catruler_admin_prep.revoked_v1 x WHERE x.approval=g.approval)
  AND NOT EXISTS (SELECT FROM catruler_admin_prep.send_admitted_v1 x WHERE x.approval=g.approval)
  AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.generation_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
  AND (SELECT array_agg(e.kind ORDER BY e.seq) FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due))=ARRAY['scheduled','preparing','missed']
  AND EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
              AND e.kind='scheduled' AND e.at<=c.claimed_at)
  AND EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
              AND e.kind='preparing' AND e.at=c.claimed_at)
  AND EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
              AND e.kind='missed' AND e.at=q.observed_at);
REVOKE ALL ON catruler_admin_prep.admin02_candidate_v1 FROM PUBLIC,catruler_queue_admin;

ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check;
ALTER TABLE publication_f6.retired_control ADD CONSTRAINT retired_control_reason_check CHECK
    (reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved','admin_prep_consumed_unstarted','admin_prep_phase_order_missed'));

-- Only this narrow owner-executed projection leaves the private schema.
CREATE VIEW catruler_admin_prep.admin02_valid_v1 AS
SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
    JOIN catruler_admin_prep.admin02_retirement_v1 x USING(target,due,plan_hash,occurrence)
    JOIN catruler_admin_prep.admin02_admission_v1 ad
      USING(target,due,plan_hash,occurrence,approval,owner,lease_until,audit_at,attestation_sha)
    JOIN catruler_admin_prep.admin02_candidate_v1 c
      USING(target,due,plan_hash,occurrence,approval,owner,lease_until,audit_at,scheduled_at,claimed_at,source_sha,installed_oci,config_hash)
    WHERE NOT arm.enabled AND r.retired_at>=x.audit_at
      AND r.reason='admin_prep_phase_order_missed';
REVOKE ALL ON catruler_admin_prep.admin02_valid_v1 FROM PUBLIC;
DO $view_acl$
DECLARE
    view_owner name;
BEGIN
    SELECT r.rolname INTO STRICT view_owner
      FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
      WHERE c.oid='publication_f6.retired_control_valid'::regclass;
    IF view_owner<>current_user THEN
        IF NOT has_schema_privilege(view_owner,'catruler_admin_prep','USAGE') THEN
            RAISE check_violation USING MESSAGE='existing retirement view owner ACL incompatible';
        END IF;
        EXECUTE format('GRANT SELECT ON catruler_admin_prep.admin02_valid_v1 TO %I',view_owner);
    END IF;
END
$view_acl$;

-- Retain identical output shape, owner and ACL. Remove the pre-retirement
-- roster-only suffix test for durable history via a separate persistent view.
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
    FROM catruler_admin_prep.admin02_valid_v1;


-- No GRANT: only the current dedicated object owner can stage the protected receipt.
CREATE FUNCTION catruler_admin_prep.admit_admin02_v1(
    p_target text,p_due timestamptz,p_plan text,p_occurrence uuid,p_approval uuid,
    p_owner uuid,p_claim timestamptz,p_lease timestamptz,p_audit timestamptz,
    p_scheduled timestamptz,p_marker text,
    p_config text,p_attestation text,p_dba_identity text,p_quiescence timestamptz,
    p_authority_expires timestamptz
) RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    now_at timestamptz;
BEGIN
    IF session_user<>current_user OR current_user='catruler_queue_admin'
       OR NOT EXISTS (SELECT FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
                    WHERE c.oid='catruler_admin_prep.admin02_admission_v1'::regclass
                      AND r.rolname=session_user)
       OR p_marker IS NULL OR p_marker !~ '^[0-9a-f]{64}$'
       OR p_attestation IS NULL OR p_attestation !~ '^[0-9a-f]{64}$'
       OR p_dba_identity IS NULL OR p_dba_identity !~ '^[0-9a-f]{64}$'
       OR p_attestation=p_dba_identity THEN RETURN false; END IF;
    PERFORM 1 FROM publication_f6.target WHERE name=p_target FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM pg_advisory_xact_lock(publication_f6.expiry_key(p_target,p_due));
    PERFORM 1 FROM publication_f6.runtime_arm arm JOIN publication_f6.appointment a USING(target,due)
      WHERE (arm.target,arm.due,arm.plan_hash)=(p_target,p_due,p_plan) AND arm.enabled
      FOR UPDATE OF arm,a;
    IF NOT FOUND THEN RETURN false; END IF;
    now_at := clock_timestamp();
    INSERT INTO catruler_admin_prep.admin02_admission_v1
      SELECT c.approval,c.target,c.due,c.plan_hash,c.occurrence,c.owner,c.scheduled_at,c.claimed_at,p_marker,c.lease_until,
             c.audit_at,c.source_sha,c.installed_oci,c.config_hash,'admin02_phase_order_v1',
             p_attestation,p_dba_identity,session_user,now_at,p_quiescence,p_authority_expires
      FROM catruler_admin_prep.admin02_candidate_v1 c JOIN publication_f6.target t ON t.name=c.target
      WHERE (c.target,c.due,c.plan_hash,c.occurrence,c.approval,c.owner,c.claimed_at,c.lease_until,c.audit_at,c.config_hash,c.scheduled_at)=
            (p_target,p_due,p_plan,p_occurrence,p_approval,p_owner,p_claim,p_lease,p_audit,p_config,p_scheduled)
        AND (t.epoch,t.wall_group_id,t.free_account,t.free_model)=(c.epoch,c.group_id,c.account,c.model)
        AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture
        AND c.audit_at<p_quiescence AND p_quiescence<=now_at AND now_at<p_authority_expires
        AND p_authority_expires<=p_quiescence+interval '5 minutes'
      ON CONFLICT DO NOTHING;
    RETURN FOUND;
END
$$;
REVOKE ALL ON FUNCTION catruler_admin_prep.admit_admin02_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,timestamptz,text,text,text,text,timestamptz,timestamptz)
    FROM PUBLIC,catruler_queue_admin;

-- Exact-purpose trusted administrator API. The SHA is an opaque commitment to
-- externally reviewed, protected historical evidence; SQL cannot reconstruct it.
CREATE FUNCTION catruler_admin_prep.archive_admin02_v1(
    p_target text,p_due timestamptz,p_plan text,p_occurrence uuid,p_approval uuid,
    p_owner uuid,p_claim timestamptz,p_lease timestamptz,p_audit timestamptz,
    p_scheduled timestamptz,p_marker text,
    p_config text,p_attestation text
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF session_user<>'catruler_queue_admin' OR p_attestation IS NULL
       OR p_attestation !~ '^[0-9a-f]{64}$' THEN RETURN false; END IF;
    PERFORM 1 FROM publication_f6.target WHERE name=p_target FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM pg_advisory_xact_lock(publication_f6.expiry_key(p_target,p_due));
    PERFORM 1 FROM publication_f6.runtime_arm arm JOIN publication_f6.appointment a USING(target,due)
      WHERE (arm.target,arm.due,arm.plan_hash)=(p_target,p_due,p_plan) AND arm.enabled
      FOR UPDATE OF arm,a;
    IF NOT FOUND THEN RETURN false; END IF;
    IF NOT EXISTS (
        SELECT FROM catruler_admin_prep.admin02_candidate_v1 c
        JOIN catruler_admin_prep.admin02_admission_v1 x
          USING(approval,target,due,plan_hash,occurrence,owner,claimed_at,lease_until,audit_at,source_sha,installed_oci,config_hash,scheduled_at)
        JOIN publication_f6.target t ON t.name=c.target
         WHERE (c.target,c.due,c.plan_hash,c.occurrence,c.approval,c.owner,c.claimed_at,
                c.lease_until,c.audit_at,c.config_hash,c.scheduled_at)=
               (p_target,p_due,p_plan,p_occurrence,p_approval,p_owner,p_claim,p_lease,p_audit,p_config,p_scheduled)
           AND x.attestation_sha=p_attestation AND x.marker_sha=p_marker
           AND clock_timestamp()>=x.admitted_at AND clock_timestamp()<x.expires_at
           AND (t.epoch,t.wall_group_id,t.free_account,t.free_model)=(c.epoch,c.group_id,c.account,c.model)
           AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture
    ) OR EXISTS (
        SELECT FROM publication_f6.appointment a WHERE a.target=p_target AND
        (a.due>p_due OR (a.due<p_due AND NOT EXISTS (
            SELECT FROM publication_f6.retired_control_valid v WHERE (v.target,v.due)=(a.target,a.due)
        )))
    ) THEN RETURN false; END IF;
    INSERT INTO publication_f6.retired_control(target,due,plan_hash,occurrence,retired_at,reason)
      VALUES(p_target,p_due,p_plan,p_occurrence,clock_timestamp(),'admin_prep_phase_order_missed');
    INSERT INTO catruler_admin_prep.admin02_retirement_v1
      VALUES(p_approval,p_target,p_due,p_plan,p_occurrence,p_owner,p_lease,p_audit,
             'admin02_phase_order_v1',p_attestation);
    UPDATE publication_f6.runtime_arm SET enabled=false
      WHERE (target,due,plan_hash)=(p_target,p_due,p_plan) AND enabled;
    IF NOT FOUND THEN RAISE check_violation USING MESSAGE='admin archive arm CAS lost'; END IF;
    IF NOT EXISTS (
        SELECT FROM publication_f6.retired_control_valid v
         WHERE (v.target,v.due,v.plan_hash,v.occurrence)=(p_target,p_due,p_plan,p_occurrence)
    ) THEN RAISE check_violation USING MESSAGE='admin archive invariant'; END IF;
    RETURN true;
END
$$;
CREATE FUNCTION catruler_admin_prep.archive_admin02_confirmed_v1(
    p_target text,p_due timestamptz,p_plan text,p_occurrence uuid,p_approval uuid,
    p_owner uuid,p_lease timestamptz,p_audit timestamptz,p_scheduled timestamptz,p_marker text,p_attestation text
) RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
SELECT session_user='catruler_queue_admin' AND EXISTS (
  SELECT FROM catruler_admin_prep.admin02_retirement_v1 x
  JOIN catruler_admin_prep.admin02_admission_v1 ad USING(target,due,plan_hash,occurrence,approval,owner,lease_until,audit_at,attestation_sha)
  JOIN publication_f6.retired_control_valid v USING(target,due,plan_hash,occurrence)
  WHERE ad.scheduled_at=p_scheduled AND ad.marker_sha=p_marker AND (x.target,x.due,x.plan_hash,x.occurrence,x.approval,x.owner,x.lease_until,x.audit_at,x.attestation_sha)=
       (p_target,p_due,p_plan,p_occurrence,p_approval,p_owner,p_lease,p_audit,p_attestation)
)
$$;
REVOKE ALL ON FUNCTION catruler_admin_prep.archive_admin02_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,timestamptz,text,text,text),
  catruler_admin_prep.archive_admin02_confirmed_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION catruler_admin_prep.archive_admin02_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,timestamptz,text,text,text),
  catruler_admin_prep.archive_admin02_confirmed_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,text,text) TO catruler_queue_admin;
-- Refuse an owner default ACL that would silently widen any new private object.
DO $default_acl_guard$
DECLARE
    view_owner oid;
    queue_admin oid;
BEGIN
    SELECT relowner INTO STRICT view_owner FROM pg_class
       WHERE oid='publication_f6.retired_control_valid'::regclass;
    SELECT oid INTO STRICT queue_admin FROM pg_roles WHERE rolname='catruler_queue_admin';
    IF EXISTS (
        SELECT FROM pg_class c CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
        WHERE c.relnamespace='catruler_admin_prep'::regnamespace
          AND c.relname IN ('admin02_admission_v1','admin02_retirement_v1','admin02_candidate_v1','admin02_valid_v1')
          AND a.grantee<>c.relowner
          AND NOT (c.relname='admin02_valid_v1' AND a.grantee=view_owner
                   AND a.privilege_type='SELECT' AND NOT a.is_grantable)
    ) OR EXISTS (
        SELECT FROM pg_proc p CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
        WHERE p.pronamespace='catruler_admin_prep'::regnamespace
          AND p.proname IN ('admit_admin02_v1','archive_admin02_v1','archive_admin02_confirmed_v1')
          AND a.grantee<>p.proowner
          AND NOT (p.proname<>'admit_admin02_v1' AND a.grantee=queue_admin AND a.privilege_type='EXECUTE' AND NOT a.is_grantable)
    ) THEN RAISE check_violation USING MESSAGE='unexpected retirement privileges'; END IF;
END
$default_acl_guard$;
COMMIT;
