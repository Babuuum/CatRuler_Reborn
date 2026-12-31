-- D2R2: source-only exact R1 synthetic pre-TTL catalog. One durable copy
-- attempt, exact material copy to READY; no publication or host activation.
-- Unsupported historical/TTL/cancellation compositions fail closed.
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL timezone='UTC';
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';
DO $baseline$
DECLARE observed_catalog text;
BEGIN
 IF current_database()<>'cancellation_fixture' OR current_user<>'cancellation_fixture_owner'
    OR current_user<>session_user OR current_setting('server_version_num')<>'160013'
    OR inet_client_addr() IS NOT NULL OR inet_server_addr() IS NOT NULL
    OR NOT EXISTS(SELECT FROM pg_database d WHERE d.datname=current_database() AND shobj_description(d.oid,'pg_database')='synthetic-derivative-common-v2') THEN
    RAISE check_violation USING MESSAGE='derivative reuse R2 unsupported synthetic baseline'; END IF;
-- Catalog-only fingerprint of the isolated synthetic PG16.13 baseline.
-- No database rows, role passwords, credentials or application payloads.
WITH ns AS (
    SELECT oid,nspname,nspowner,nspacl FROM pg_namespace
    WHERE nspname NOT LIKE 'pg_%' AND nspname<>'information_schema'
), rel AS (
    SELECT c.*,n.nspname FROM pg_class c JOIN ns n ON n.oid=c.relnamespace
), objects AS (
    SELECT jsonb_build_array('schema',nspname,pg_get_userbyid(nspowner),nspacl::text) AS item FROM ns
    UNION ALL SELECT jsonb_build_array('relation',nspname,relname,relkind,relpersistence,
        pg_get_userbyid(relowner),relacl::text,reloptions,relrowsecurity,relforcerowsecurity,relispartition,
        CASE WHEN relkind IN ('v','m') THEN pg_get_viewdef(oid,true) END) FROM rel
    UNION ALL SELECT jsonb_build_array('column',r.nspname,r.relname,a.attnum,a.attname,
        format_type(a.atttypid,a.atttypmod),a.attnotnull,a.attidentity,a.attgenerated,a.attisdropped,
        a.attacl::text,CASE WHEN d.oid IS NOT NULL THEN pg_get_expr(d.adbin,d.adrelid,true) END)
        FROM pg_attribute a JOIN rel r ON r.oid=a.attrelid LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attnum>0
    UNION ALL SELECT jsonb_build_array('constraint',n.nspname,c.conname,c.contype,
        CASE WHEN c.conrelid<>0 THEN c.conrelid::regclass::text END,
        CASE WHEN c.contypid<>0 THEN c.contypid::regtype::text END,
        pg_get_constraintdef(c.oid,true),c.convalidated,c.condeferrable,c.condeferred)
        FROM pg_constraint c JOIN ns n ON n.oid=c.connamespace
    UNION ALL SELECT jsonb_build_array('index',r.nspname,r.relname,pg_get_indexdef(i.indexrelid),i.indisvalid,i.indisready,i.indisunique,i.indisprimary)
        FROM pg_index i JOIN rel r ON r.oid=i.indexrelid
    UNION ALL SELECT jsonb_build_array('trigger',r.nspname,r.relname,t.tgname,t.tgenabled,t.tgisinternal,
        CASE WHEN NOT t.tgisinternal THEN pg_get_triggerdef(t.oid,true) END)
        FROM pg_trigger t JOIN rel r ON r.oid=t.tgrelid
        WHERE NOT t.tgisinternal
    UNION ALL SELECT jsonb_build_array('procedure',n.nspname,p.proname,pg_get_function_identity_arguments(p.oid),
        pg_get_userbyid(p.proowner),p.proacl::text,p.prosecdef,p.proconfig,pg_get_functiondef(p.oid))
        FROM pg_proc p JOIN ns n ON n.oid=p.pronamespace WHERE p.prokind IN ('f','p','w')
    UNION ALL SELECT jsonb_build_array('type',n.nspname,t.typname,t.typtype,pg_get_userbyid(t.typowner),t.typacl::text,
        CASE WHEN t.typbasetype<>0 THEN t.typbasetype::regtype::text END,t.typnotnull)
        FROM pg_type t JOIN ns n ON n.oid=t.typnamespace
    UNION ALL SELECT jsonb_build_array('enum',n.nspname,t.typname,e.enumsortorder,e.enumlabel)
        FROM pg_enum e JOIN pg_type t ON t.oid=e.enumtypid JOIN ns n ON n.oid=t.typnamespace
    UNION ALL SELECT jsonb_build_array('sequence',r.nspname,r.relname,s.seqtypid::regtype::text,
        s.seqstart,s.seqincrement,s.seqmax,s.seqmin,s.seqcache,s.seqcycle)
        FROM pg_sequence s JOIN rel r ON r.oid=s.seqrelid
    UNION ALL SELECT jsonb_build_array('rule',r.nspname,r.relname,w.rulename,w.ev_enabled,pg_get_ruledef(w.oid,true))
        FROM pg_rewrite w JOIN rel r ON r.oid=w.ev_class
    UNION ALL SELECT jsonb_build_array('policy',r.nspname,r.relname,p.polname,p.polcmd,p.polpermissive,
        (SELECT jsonb_agg(CASE WHEN z=0 THEN 'PUBLIC' ELSE pg_get_userbyid(z) END ORDER BY z) FROM unnest(p.polroles) z),
        pg_get_expr(p.polqual,p.polrelid,true),pg_get_expr(p.polwithcheck,p.polrelid,true))
        FROM pg_policy p JOIN rel r ON r.oid=p.polrelid
    UNION ALL SELECT jsonb_build_array('role',rolname,rolsuper,rolinherit,rolcreaterole,rolcreatedb,rolcanlogin,rolreplication,rolbypassrls,rolconnlimit,rolconfig)
        FROM pg_roles WHERE rolname NOT LIKE 'pg_%'
    UNION ALL SELECT jsonb_build_array('member',pg_get_userbyid(roleid),pg_get_userbyid(member),pg_get_userbyid(grantor),admin_option,inherit_option,set_option)
        FROM pg_auth_members WHERE pg_get_userbyid(roleid) NOT LIKE 'pg_%' OR pg_get_userbyid(member) NOT LIKE 'pg_%'
    UNION ALL SELECT jsonb_build_array('default-acl',pg_get_userbyid(defaclrole),n.nspname,defaclobjtype,defaclacl::text)
        FROM pg_default_acl d LEFT JOIN pg_namespace n ON n.oid=d.defaclnamespace
    UNION ALL SELECT jsonb_build_array('extension',extname,extversion,pg_get_userbyid(extowner),n.nspname)
        FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
    UNION ALL SELECT jsonb_build_array('event-trigger',evtname,evtevent,pg_get_userbyid(evtowner),evtenabled,evttags)
        FROM pg_event_trigger
    UNION ALL SELECT jsonb_build_array('database',datname,pg_get_userbyid(datdba),encoding,datcollate,datctype,datacl::text)
        FROM pg_database WHERE datname=current_database()
)
SELECT encode(sha256(convert_to(jsonb_agg(item ORDER BY item::text COLLATE "C")::text,'UTF8')),'hex') INTO observed_catalog FROM objects;
 IF observed_catalog IS DISTINCT FROM '2c9f83ed95cedcaba0e1a73fa7e319683c003e5771801262e5fbc94d0508592b' THEN
    RAISE check_violation USING MESSAGE='derivative reuse R2 unsupported catalog'; END IF;
END $baseline$;

-- Private immutable evidence, not a worker-readable payload or runtime role.
CREATE TABLE publication_f6.reuse_prepare_attempt_v2 (
 target text NOT NULL,
 due timestamptz NOT NULL,
 attempt_id uuid NOT NULL UNIQUE,
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.reuse_execution_scope_v2(scope_id),
 scope_digest text NOT NULL CHECK(scope_digest ~ '^[0-9a-f]{64}$'),
 claim_owner uuid NOT NULL UNIQUE REFERENCES publication_f6.reuse_claim_witness_v2(claim_owner),
 claim_at timestamptz NOT NULL,
 claim_lease timestamptz NOT NULL,
 claim_deployment_until timestamptz NOT NULL,
 quota_day date NOT NULL,
 quota_used integer NOT NULL,
 worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 copy_pid integer NOT NULL CHECK(copy_pid>0),
 copy_xid text NOT NULL UNIQUE CHECK(copy_xid ~ '^[1-9][0-9]{0,19}$'),
 copy_backend_start timestamptz NOT NULL CHECK(isfinite(copy_backend_start)),
 creator_pid integer NOT NULL CHECK(creator_pid>0),
 creator_xid text NOT NULL UNIQUE CHECK(creator_xid ~ '^[1-9][0-9]{0,19}$'),
 nonce_sha text NOT NULL UNIQUE CHECK(nonce_sha ~ '^[0-9a-f]{64}$'),
 attempted_at timestamptz NOT NULL,
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),
 PRIMARY KEY(target,due),
 FOREIGN KEY(target,due) REFERENCES publication_f6.reuse_execution_scope_v2(target,due),
 FOREIGN KEY(target,due) REFERENCES publication_f6.reuse_claim_witness_v2(target,due),
 CHECK(copy_pid<>creator_pid AND copy_backend_start<=attempted_at),
 CHECK(creator_xid::numeric>copy_xid::numeric AND creator_xid::numeric-copy_xid::numeric<2147483648),
 CHECK(claim_at<=attempted_at AND attempted_at<claim_lease AND attempted_at<deployment_until AND deployment_until<=attempted_at+interval '5 minutes')
);

CREATE TABLE publication_f6.reuse_material_origin_v2 (
 target text NOT NULL,
 due timestamptz NOT NULL,
 origin_id uuid NOT NULL UNIQUE,
 attempt_id uuid NOT NULL UNIQUE REFERENCES publication_f6.reuse_prepare_attempt_v2(attempt_id),
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.reuse_execution_scope_v2(scope_id),
 scope_digest text NOT NULL CHECK(scope_digest ~ '^[0-9a-f]{64}$'),
 claim_owner uuid NOT NULL UNIQUE REFERENCES publication_f6.reuse_claim_witness_v2(claim_owner),
 copy_pid integer NOT NULL,
 copy_xid text NOT NULL UNIQUE,
 copy_backend_start timestamptz NOT NULL,
 plan_hash text NOT NULL CHECK(plan_hash ~ '^[0-9a-f]{64}$'),
 occurrence uuid NOT NULL,
 source_due timestamptz NOT NULL,
 source_occurrence uuid NOT NULL,
 source_plan_hash text NOT NULL,
 source_invocation uuid NOT NULL,
 source_post bigint NOT NULL,
 source_material_sha text NOT NULL,
 caption_sha text NOT NULL,
 frame_hashes text[] NOT NULL,
 frame_lengths integer[] NOT NULL,
 pixel_hashes text[] NOT NULL,
 loaded_at timestamptz NOT NULL,
 load_deployment_until timestamptz NOT NULL CHECK(isfinite(load_deployment_until)),
 copy_until timestamptz NOT NULL,
 origin_digest text NOT NULL UNIQUE CHECK(origin_digest ~ '^[0-9a-f]{64}$'),
 PRIMARY KEY(target,due),
 FOREIGN KEY(target,due) REFERENCES publication_f6.reuse_prepare_attempt_v2(target,due),
 FOREIGN KEY(target,source_due) REFERENCES publication_f6.appointment(target,due),
 CHECK(loaded_at<copy_until AND copy_until<=load_deployment_until AND load_deployment_until<=loaded_at+interval '5 minutes'),
 CHECK(cardinality(frame_hashes)=4 AND cardinality(frame_lengths)=4 AND cardinality(pixel_hashes)=4)
);

-- Copy identifiers restrict the irrevocable fence to an actual transaction.
-- Creation does not inspect unrelated sessions and does not trust a caller
-- xid as proof: a mismatched/inactive copy identity can only burn its scope,
-- never load material. Only current self identity is checked during copy.
CREATE FUNCTION publication_f6.reuse_copy_identity_r2_v2(t publication_f6.reuse_prepare_attempt_v2) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT session_user='catruler_queue_worker' AND publication_f6.reuse_fixture_v2()
   AND current_setting('transaction_isolation')='read committed'
   AND t.copy_pid=pg_backend_pid() AND t.copy_xid=pg_current_xact_id_if_assigned()::text
   AND EXISTS(SELECT FROM pg_stat_activity a WHERE a.pid=pg_backend_pid()
      AND a.datname=current_database() AND a.usename=session_user AND a.backend_start=t.copy_backend_start)
$f$;

CREATE FUNCTION publication_f6.reuse_attempt_binding_r2_v2(s publication_f6.reuse_execution_scope_v2,w publication_f6.reuse_claim_witness_v2,t publication_f6.reuse_prepare_attempt_v2) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT (t.target,t.due,t.scope_id,t.scope_digest,t.claim_owner,t.claim_at,t.claim_lease,t.claim_deployment_until,t.quota_day,t.quota_used,t.worker)
       =(s.target,s.due,s.scope_id,s.scope_digest,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used,w.worker)
    AND (w.target,w.due,w.scope_id,w.scope_digest)=(s.target,s.due,s.scope_id,s.scope_digest)
    AND t.worker='catruler_queue_worker' AND t.copy_pid<>t.creator_pid
    AND t.creator_xid::numeric>t.copy_xid::numeric AND t.creator_xid::numeric-t.copy_xid::numeric<2147483648
    AND t.copy_backend_start<=t.attempted_at
    AND w.claimed_at<=t.attempted_at AND t.attempted_at<least(w.lease_until,t.deployment_until,s.due)
$f$;

CREATE FUNCTION publication_f6.reuse_origin_binding_r2_v2(s publication_f6.reuse_execution_scope_v2,w publication_f6.reuse_claim_witness_v2,t publication_f6.reuse_prepare_attempt_v2,o publication_f6.reuse_material_origin_v2) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.reuse_attempt_binding_r2_v2(s,w,t) AND
  (o.target,o.due,o.attempt_id,o.scope_id,o.scope_digest,o.claim_owner,o.copy_pid,o.copy_xid,o.copy_backend_start,
   o.plan_hash,o.occurrence,o.source_due,o.source_occurrence,o.source_plan_hash,o.source_invocation,o.source_post,
   o.source_material_sha,o.caption_sha,o.frame_hashes,o.frame_lengths,o.pixel_hashes)
  =(s.target,s.due,t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,t.copy_pid,t.copy_xid,t.copy_backend_start,
   s.plan_hash,s.occurrence,s.source_due,s.source_occurrence,s.source_plan_hash,s.source_invocation,s.source_post,
   s.source_material_sha,s.caption_sha,s.frame_hashes,s.frame_lengths,s.pixel_hashes)
  AND t.attempted_at<=o.loaded_at AND o.loaded_at<o.copy_until
  AND o.copy_until=least(w.lease_until,t.deployment_until,o.load_deployment_until,s.due,s.deadline)
$f$;

-- READY proof uses historical immutable identity/provenance and current
-- exact target/roster, never original retained bytes or payload availability.
CREATE FUNCTION publication_f6.reuse_historical_identity_r2_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT EXISTS(
   SELECT FROM publication_f6.derivative_admission_v2 d
   JOIN publication_f6.derivative_request_v1 q USING(request_id)
   JOIN publication_f6.target t ON t.name=d.target
   JOIN publication_f6.vk_identity_confirmed c ON
    (c.target,c.due,c.occurrence,c.plan_hash,c.invocation,c.known_post,c.group_id,c.policy_version,c.source_sha,c.source_tree,c.installed_oci,c.content_status)
     =(q.source_target,q.source_due,q.source_occurrence,q.source_plan_hash,q.source_invocation,q.source_post,q.source_group,q.source_policy_version,q.source_sha,q.source_tree,q.installed_oci,q.source_content_status)
   WHERE (d.target,d.due,d.occurrence,d.request_id,d.request_digest,d.approval_id,d.approval_digest,d.plan_hash,d.app_owner,d.app_channel,d.epoch,d.group_id,d.generation_account,d.photo_account,d.prepare_at,d.deadline,d.observed_at,d.expires_at)
     =(s.target,s.due,s.occurrence,s.request_id,s.request_digest,s.approval_id,s.approval_digest,s.plan_hash,s.app_owner,s.app_channel,s.epoch,s.group_id,s.account,s.photo_account,s.prepare_at,s.deadline,s.observed_at,s.expires_at)
   AND d.mode='reuse' AND q.mode='reuse' AND d.admitted_at<=s.sealed_at
   AND (q.source_target,q.source_due,q.source_occurrence,q.source_plan_hash,q.source_invocation,q.source_post,q.source_material_sha)
     =(s.target,s.source_due,s.source_occurrence,s.source_plan_hash,s.source_invocation,s.source_post,s.source_material_sha)
   AND (t.epoch,t.wall_group_id,t.free_account,t.free_model,t.armed,t.legacy_stopped,t.restore_verified,t.bridge_fixture)
     =(s.epoch,s.group_id,s.account,'cf_flux_klein',true,true,true,false)
   AND c.content_status='exact_ref_match' AND c.caption_sha=s.caption_sha
   AND publication_f6.reuse_roster_sha_v2(s.target,s.due)=s.roster_sha
 )
$f$;

-- Destination proof separately checks committed destination bytes against origin.
-- Copy/started state still uses full source-byte proof.
CREATE FUNCTION publication_f6.reuse_r2_shape_v2(s publication_f6.reuse_execution_scope_v2,w publication_f6.reuse_claim_witness_v2,t publication_f6.reuse_prepare_attempt_v2,o publication_f6.reuse_material_origin_v2,p_state text) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT (CASE WHEN p_state='ready' THEN publication_f6.reuse_historical_identity_r2_v2(s)
              WHEN p_state='started' THEN publication_f6.reuse_source_current_v2(s) ELSE false END)
     AND publication_f6.reuse_origin_binding_r2_v2(s,w,t,o) AND EXISTS(
 SELECT FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
 JOIN publication_f6.expiry_scope e USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.derivative_admission_v2 d USING(target,due)
 WHERE (a.target,a.due)=(s.target,s.due)
   AND (e.occurrence,e.plan_hash,e.epoch,e.prepare_at,e.deadline)=(s.occurrence,s.plan_hash,s.epoch,s.prepare_at,s.deadline)
   AND (p.policy_version,p.source_sha,p.source_tree,p.installed_oci)=(d.policy_version,d.source_sha,d.source_tree,d.installed_oci)
   AND r.enabled AND a.predecessor=d.predecessor AND (a.prepare_at,a.deadline)=(s.prepare_at,s.deadline)
   AND (a.owner,a.epoch,a.wall_group_id,a.prep_attempts)=(w.claim_owner,w.epoch,w.group_id,1)
   AND a.prepare_started AND NOT a.dispatch_started AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
   AND a.post_id IS NULL AND a.accepted_at IS NULL
   AND ((p_state='started' AND a.state='preparing' AND a.lease_until=w.lease_until
          AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL)
        OR (p_state='ready' AND a.state='ready' AND a.lease_until IS NULL
          AND a.caption IS NOT NULL AND length(btrim(a.caption))>0 AND encode(sha256(convert_to(a.caption,'UTF8')),'hex')=o.caption_sha
          AND a.frame_hashes=o.frame_hashes AND cardinality(a.frames)=4
          AND (SELECT count(*) FROM generate_series(1,4) k
               WHERE o.frame_hashes[k]=encode(sha256(a.frames[k]),'hex')
               AND o.frame_lengths[k]=octet_length(a.frames[k]) AND o.frame_lengths[k] BETWEEN 1 AND 1048576)=4))
   AND (SELECT array_agg(x.kind ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due))
       =CASE WHEN p_state='started' THEN ARRAY['scheduled','preparing','prepare_started'] ELSE ARRAY['scheduled','preparing','prepare_started','ready'] END
   AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(a.target,a.due,w.claimed_at,'preparing'))
   AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.kind)=(a.target,a.due,'prepare_started') AND o.loaded_at<=x.at AND x.at<o.copy_until)
   AND (p_state='started' OR EXISTS(SELECT FROM publication_f6.event x JOIN publication_f6.event p ON (p.target,p.due)=(x.target,x.due)
     WHERE (x.target,x.due,x.kind,p.kind)=(a.target,a.due,'ready','prepare_started') AND p.at<=x.at AND x.at<o.copy_until))
   AND NOT EXISTS(SELECT FROM publication_f6.generation_item x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM publication_f6.retired_control x WHERE (x.target,x.due)=(a.target,a.due))
   AND NOT EXISTS(SELECT FROM catruler_admin_prep.grant_v1 x WHERE (x.target,x.due)=(a.target,a.due))
 )
$f$;

CREATE FUNCTION publication_f6.reuse_attempt_guard_r2_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;w publication_f6.reuse_claim_witness_v2%ROWTYPE;
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='reuse attempt immutable'; END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR session_user<>'catruler_queue_worker'
  OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user)
 THEN RAISE insufficient_privilege USING MESSAGE='reuse attempt exact routine only'; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR NOT publication_f6.reuse_attempt_binding_r2_v2(s,w,NEW)
   OR NEW.creator_pid<>pg_backend_pid() OR NEW.creator_xid<>pg_current_xact_id()::text
   OR NOT (clock_timestamp()<least(w.lease_until,NEW.deployment_until,s.due))
 THEN RAISE check_violation USING MESSAGE='reuse attempt HOLD'; END IF;
 RETURN NEW;
END
$f$;
CREATE TRIGGER reuse_attempt_guard_r2_v2 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.reuse_prepare_attempt_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_attempt_guard_r2_v2();
CREATE TRIGGER reuse_attempt_truncate_r2_v2 BEFORE TRUNCATE ON publication_f6.reuse_prepare_attempt_v2 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.reuse_attempt_guard_r2_v2();

CREATE FUNCTION publication_f6.reuse_origin_guard_r2_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='reuse origin immutable'; END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR session_user<>'catruler_queue_worker'
  OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user)
 THEN RAISE insufficient_privilege USING MESSAGE='reuse origin exact routine only'; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO t FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR t.attempt_id IS NULL
   OR NOT publication_f6.reuse_copy_identity_r2_v2(t)
   OR NOT publication_f6.reuse_origin_binding_r2_v2(s,w,t,NEW)
   OR NOT publication_f6.reuse_claim_shape_v2(s,w)
   OR NOT (clock_timestamp()<NEW.copy_until)
 THEN RAISE check_violation USING MESSAGE='reuse origin HOLD'; END IF;
 NEW.origin_digest=encode(sha256(convert_to(jsonb_build_array('reuse-origin-r2-v2',NEW.origin_id,NEW.target,extract(epoch FROM NEW.due),NEW.attempt_id,NEW.scope_id,NEW.scope_digest,NEW.claim_owner,NEW.copy_pid,NEW.copy_xid,extract(epoch FROM NEW.copy_backend_start),
    NEW.plan_hash,NEW.occurrence,extract(epoch FROM NEW.source_due),NEW.source_occurrence,NEW.source_plan_hash,NEW.source_invocation,NEW.source_post,NEW.source_material_sha,NEW.caption_sha,NEW.frame_hashes,NEW.frame_lengths,NEW.pixel_hashes,
    extract(epoch FROM NEW.loaded_at),extract(epoch FROM NEW.load_deployment_until),extract(epoch FROM NEW.copy_until))::text,'UTF8')),'hex');
 RETURN NEW;
END
$f$;
CREATE TRIGGER reuse_origin_guard_r2_v2 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.reuse_material_origin_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_origin_guard_r2_v2();
CREATE TRIGGER reuse_origin_truncate_r2_v2 BEFORE TRUNCATE ON publication_f6.reuse_material_origin_v2 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.reuse_origin_guard_r2_v2();

-- Durable attempt in a separate creator transaction. Caller copy identity is
-- a restriction, never scope authorization; forged identity burns the fence.
CREATE FUNCTION publication_f6.begin_reuse_prepare_r2_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,
 p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_current_until timestamptz,
 p_copy_pid integer,p_copy_xid text,p_copy_backend_start timestamptz)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;w publication_f6.reuse_claim_witness_v2%ROWTYPE;n timestamptz;creator_xid text;nonce uuid;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL; END IF;
 n=clock_timestamp();creator_xid=pg_current_xact_id()::text;
 IF p_copy_pid IS NULL OR p_copy_pid<=0 OR p_copy_pid=pg_backend_pid()
   OR p_copy_xid IS NULL OR p_copy_xid !~ '^[1-9][0-9]{0,19}$'
   OR p_copy_backend_start IS NULL OR NOT isfinite(p_copy_backend_start) OR p_copy_backend_start>n
   OR p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT (n<p_current_until AND p_current_until<=n+interval '5 minutes')
 THEN RETURN NULL; END IF;
 IF p_copy_xid::numeric>=creator_xid::numeric OR creator_xid::numeric-p_copy_xid::numeric>=2147483648 THEN RETURN NULL; END IF;
 -- No target/source/material row locks here. Only prior committed immutable
 -- scope/claim witness and one-shot unique attempt; no source/roster read.
 -- Live claim shape/material are rechecked only by copy after fence commit.
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE
  (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)
   =(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due,x.claim_owner,x.claimed_at,x.lease_until,x.deployment_until,x.quota_day,x.quota_used)
   =(s.target,s.due,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used);
 IF NOT FOUND OR EXISTS(SELECT FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due)=(s.target,s.due)) THEN RETURN NULL; END IF;
 n=clock_timestamp();
 IF NOT (s.prepare_at<=n AND n<least(w.lease_until,p_current_until,s.due) AND p_current_until<=n+interval '5 minutes') THEN RETURN NULL; END IF;
 nonce=gen_random_uuid();
 INSERT INTO publication_f6.reuse_prepare_attempt_v2(target,due,attempt_id,scope_id,scope_digest,claim_owner,claim_at,claim_lease,claim_deployment_until,quota_day,quota_used,worker,
   copy_pid,copy_xid,copy_backend_start,creator_pid,creator_xid,nonce_sha,attempted_at,deployment_until)
 VALUES(s.target,s.due,gen_random_uuid(),s.scope_id,s.scope_digest,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used,session_user,
   p_copy_pid,p_copy_xid,p_copy_backend_start,pg_backend_pid(),creator_xid,encode(sha256(uuid_send(nonce)),'hex'),n,p_current_until)
 ON CONFLICT DO NOTHING;
 IF NOT FOUND THEN RETURN NULL; END IF;
 RETURN nonce;
END
$f$;

-- Copy transaction: row locks, immutable origin, bounded original materials.
-- Only this exact backend/xid can use the ephemeral returned nonce.
CREATE FUNCTION publication_f6.load_reuse_material_r2_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,
 p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_current_until timestamptz,p_nonce uuid)
RETURNS TABLE(caption text,frames bytea[],caption_sha text,frame_hashes text[],frame_lengths integer[],pixel_hashes text[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
        a publication_f6.appointment%ROWTYPE;n timestamptz;stop_at timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() OR p_nonce IS NULL THEN RETURN; END IF;
 -- Check actual copy identity before acquiring any application row lock.
 SELECT * INTO t FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due,x.scope_id,x.scope_digest,x.claim_owner,x.nonce_sha)
   =(p_target,p_due,p_scope,p_digest,p_owner,encode(sha256(uuid_send(p_nonce)),'hex'));
 IF NOT FOUND OR NOT publication_f6.reuse_copy_identity_r2_v2(t) THEN RETURN; END IF;
 IF publication_f6.reuse_lock_v2(p_target,p_due) IS NULL THEN RETURN; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE
  (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)
   =(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN; END IF;
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due,x.claim_owner,x.claimed_at,x.lease_until,x.deployment_until,x.quota_day,x.quota_used)
   =(s.target,s.due,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used);
 IF NOT FOUND OR NOT publication_f6.reuse_attempt_binding_r2_v2(s,w,t)
   OR NOT publication_f6.reuse_claim_shape_v2(s,w)
   OR EXISTS(SELECT FROM publication_f6.reuse_material_origin_v2 x WHERE (x.target,x.due)=(s.target,s.due)) THEN RETURN; END IF;
 n=clock_timestamp();
 IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT(n<p_current_until AND p_current_until<=n+interval '5 minutes') THEN RETURN; END IF;
 stop_at=least(w.lease_until,t.deployment_until,p_current_until,s.due,s.deadline);
 IF NOT(s.prepare_at<=n AND n<stop_at) THEN RETURN; END IF;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(s.target,s.source_due);
 IF NOT FOUND OR NOT publication_f6.reuse_source_current_v2(s) THEN RETURN; END IF;
 INSERT INTO publication_f6.reuse_material_origin_v2(target,due,origin_id,attempt_id,scope_id,scope_digest,claim_owner,copy_pid,copy_xid,copy_backend_start,
  plan_hash,occurrence,source_due,source_occurrence,source_plan_hash,source_invocation,source_post,source_material_sha,caption_sha,frame_hashes,frame_lengths,pixel_hashes,
  loaded_at,load_deployment_until,copy_until,origin_digest)
 VALUES(s.target,s.due,gen_random_uuid(),t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,t.copy_pid,t.copy_xid,t.copy_backend_start,
  s.plan_hash,s.occurrence,s.source_due,s.source_occurrence,s.source_plan_hash,s.source_invocation,s.source_post,s.source_material_sha,s.caption_sha,s.frame_hashes,s.frame_lengths,s.pixel_hashes,
  n,p_current_until,stop_at,repeat('0',64));
 RETURN QUERY SELECT a.caption,a.frames,s.caption_sha,s.frame_hashes,s.frame_lengths,s.pixel_hashes;
END
$f$;

-- Finish receives no bytes, caption, hash approval or bool. Server re-reads
-- locked original bytes and exactly two transitions/events are atomic.
CREATE FUNCTION publication_f6.finish_reuse_material_r2_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,
 p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_current_until timestamptz,p_nonce uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
 o publication_f6.reuse_material_origin_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE;n timestamptz;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() OR p_nonce IS NULL THEN RETURN false; END IF;
 SELECT * INTO t FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due,x.scope_id,x.scope_digest,x.claim_owner,x.nonce_sha)
   =(p_target,p_due,p_scope,p_digest,p_owner,encode(sha256(uuid_send(p_nonce)),'hex'));
 IF NOT FOUND OR NOT publication_f6.reuse_copy_identity_r2_v2(t) THEN RETURN false; END IF;
 IF publication_f6.reuse_lock_v2(p_target,p_due) IS NULL THEN RETURN false; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE
  (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)
   =(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN false; END IF;
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due,x.claim_owner,x.claimed_at,x.lease_until,x.deployment_until,x.quota_day,x.quota_used)
   =(s.target,s.due,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used);
 IF NOT FOUND OR NOT publication_f6.reuse_claim_shape_v2(s,w) THEN RETURN false; END IF;
 SELECT * INTO o FROM publication_f6.reuse_material_origin_v2 x WHERE (x.target,x.due,x.copy_xid)=(s.target,s.due,pg_current_xact_id()::text)
   AND x.xmin=pg_current_xact_id()::text::xid;
 IF NOT FOUND OR NOT publication_f6.reuse_origin_binding_r2_v2(s,w,t,o) THEN RETURN false; END IF;
 n=clock_timestamp();
 -- Exact effective copy bound cannot expand. A newly shorter bound is a
 -- conservative HOLD rather than leave deferred commit with an older bound.
 IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT(n<p_current_until AND p_current_until<=n+interval '5 minutes')
   OR p_current_until<o.copy_until OR NOT(n<o.copy_until) THEN RETURN false; END IF;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(s.target,s.source_due);
 IF NOT FOUND OR NOT publication_f6.reuse_source_current_v2(s) THEN RETURN false; END IF;
 UPDATE publication_f6.appointment x SET prepare_started=true WHERE (x.target,x.due,x.state,x.owner,x.prepare_started)=(s.target,s.due,'preparing',w.claim_owner,false);
 GET DIAGNOSTICS changed=ROW_COUNT;
 IF changed<>1 THEN RAISE check_violation USING MESSAGE='reuse start CAS HOLD'; END IF;
 n=clock_timestamp();
 IF NOT n<o.copy_until THEN RAISE check_violation USING MESSAGE='reuse copy boundary moved'; END IF;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(s.target,s.due,n,'prepare_started');
 UPDATE publication_f6.appointment x SET state='ready',caption=a.caption,frames=a.frames,frame_hashes=a.frame_hashes,lease_until=NULL
  WHERE (x.target,x.due,x.state,x.owner,x.prepare_started)=(s.target,s.due,'preparing',w.claim_owner,true);
 GET DIAGNOSTICS changed=ROW_COUNT;
 IF changed<>1 THEN RAISE check_violation USING MESSAGE='reuse ready CAS HOLD'; END IF;
 n=clock_timestamp();
 IF NOT n<o.copy_until THEN RAISE check_violation USING MESSAGE='reuse copy boundary moved'; END IF;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(s.target,s.due,n,'ready');
 IF NOT publication_f6.reuse_r2_shape_v2(s,w,t,o,'ready') THEN RAISE check_violation USING MESSAGE='reuse ready evidence HOLD'; END IF;
 RETURN true;
END
$f$;

-- Exact deferred origin proof: load-only commit or forcing constraints before
-- finish fails. Legitimate Runtime never switches this deferred constraint.
CREATE FUNCTION publication_f6.reuse_origin_final_r2_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
BEGIN
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO t FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR t.attempt_id IS NULL
   OR NOT publication_f6.reuse_copy_identity_r2_v2(t)
   OR NEW.copy_xid<>pg_current_xact_id()::text
   OR NOT clock_timestamp()<NEW.copy_until
   OR NOT publication_f6.reuse_source_current_v2(s)
   OR NOT publication_f6.reuse_r2_shape_v2(s,w,t,NEW,'ready')
 THEN RAISE check_violation USING MESSAGE='reuse deferred final READY HOLD'; END IF;
 RETURN NULL;
END
$f$;
CREATE CONSTRAINT TRIGGER reuse_origin_final_r2_v2 AFTER INSERT ON publication_f6.reuse_material_origin_v2
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_origin_final_r2_v2();

-- Read-only scoped readiness, no original bytes returned to worker.
CREATE FUNCTION publication_f6.preflight_reuse_r2_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_until timestamptz)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;w publication_f6.reuse_claim_witness_v2%ROWTYPE;
 t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;o publication_f6.reuse_material_origin_v2%ROWTYPE;n timestamptz;appointment_state text;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL; END IF;
 n=clock_timestamp();
 IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT(n<p_current_until AND p_current_until<=n+interval '5 minutes') THEN RETURN NULL; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)
    =(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND OR n>=s.deadline THEN RETURN NULL; END IF;
 SELECT a.state INTO appointment_state FROM publication_f6.appointment a WHERE (a.target,a.due)=(s.target,s.due);
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due)=(s.target,s.due);
 IF appointment_state='ready' THEN
   IF w.claim_owner IS NULL THEN RETURN NULL; END IF;
   SELECT * INTO t FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due)=(s.target,s.due);
   IF NOT FOUND THEN RETURN NULL; END IF;
   SELECT * INTO o FROM publication_f6.reuse_material_origin_v2 x WHERE (x.target,x.due)=(s.target,s.due);
   IF FOUND AND s.prepare_at<=n AND n<s.deadline AND publication_f6.reuse_r2_shape_v2(s,w,t,o,'ready') THEN RETURN 'ready'; END IF;
   RETURN NULL;
 END IF;
 IF appointment_state='pending' AND w.claim_owner IS NULL AND n<s.due
   AND publication_f6.reuse_source_current_v2(s)
   AND EXISTS(SELECT FROM publication_f6.derivative_pending_pristine_v2 p WHERE (p.target,p.due)=(s.target,s.due) AND p.pristine AND p.mode='reuse') THEN RETURN 'pending'; END IF;
 IF appointment_state='preparing' AND w.claim_owner IS NOT NULL AND s.prepare_at<=n AND n<least(w.lease_until,s.due)
   AND NOT EXISTS(SELECT FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due)=(s.target,s.due))
   AND publication_f6.reuse_claim_shape_v2(s,w) THEN RETURN 'claimed'; END IF;
 RETURN NULL;
END
$f$;
CREATE FUNCTION publication_f6.proof_reuse_ready_r2_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_until timestamptz)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
 SELECT coalesce(publication_f6.preflight_reuse_r2_v2(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_current_until)='ready',false)
$f$;

CREATE OR REPLACE FUNCTION publication_f6.derivative_appointment_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE allowed publication_f6.appointment%ROWTYPE; s publication_f6.reuse_execution_scope_v2%ROWTYPE;
        w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
        o publication_f6.reuse_material_origin_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE;
BEGIN
 IF TG_OP='DELETE' THEN
    IF publication_f6.is_derivative_key_v2(OLD.target,OLD.due) THEN RAISE check_violation USING MESSAGE='derivative dormant appointment'; END IF;
    RETURN OLD;
 END IF;
 IF publication_f6.is_derivative_key_v2(OLD.target,OLD.due) OR publication_f6.is_derivative_key_v2(NEW.target,NEW.due) THEN
    SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    IF OLD.state='pending' AND w.claim_owner IS NOT NULL AND s.scope_id IS NOT NULL
       AND session_user='catruler_queue_worker' AND w.claim_xid=pg_current_xact_id()::text
       AND EXISTS(SELECT FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due,x.claim_owner)=(OLD.target,OLD.due,w.claim_owner)
           AND x.xmin=pg_current_xact_id()::text::xid) THEN
       allowed=OLD;allowed.state='preparing';allowed.owner=w.claim_owner;allowed.epoch=w.epoch;allowed.wall_group_id=w.group_id;
       allowed.lease_until=w.lease_until;allowed.prep_attempts=1;
       IF NEW IS NOT DISTINCT FROM allowed AND OLD.owner IS NULL AND OLD.epoch IS NULL AND OLD.wall_group_id IS NULL
        AND OLD.lease_until IS NULL AND OLD.prep_attempts=0 AND NOT OLD.prepare_started AND NOT OLD.dispatch_started
        AND s.prepare_at<=clock_timestamp() AND clock_timestamp()<w.lease_until
        AND EXISTS(SELECT FROM publication_f6.derivative_pending_pristine_v2 p WHERE (p.target,p.due)=(OLD.target,OLD.due) AND p.pristine AND p.mode='reuse')
        AND publication_f6.reuse_source_current_v2(s) THEN RETURN NEW; END IF;
    END IF;
    SELECT * INTO t FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    SELECT * INTO o FROM publication_f6.reuse_material_origin_v2 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    IF OLD.state='preparing' AND s.scope_id IS NOT NULL AND w.claim_owner IS NOT NULL
       AND t.attempt_id IS NOT NULL AND o.origin_id IS NOT NULL
       AND publication_f6.reuse_copy_identity_r2_v2(t)
       AND o.copy_xid=pg_current_xact_id()::text
       AND EXISTS(SELECT FROM publication_f6.reuse_material_origin_v2 x WHERE (x.target,x.due,x.origin_id)=(OLD.target,OLD.due,o.origin_id)
         AND x.xmin=pg_current_xact_id()::text::xid)
       AND clock_timestamp()<o.copy_until AND publication_f6.reuse_origin_binding_r2_v2(s,w,t,o) THEN
       IF NOT OLD.prepare_started AND publication_f6.reuse_claim_shape_v2(s,w) THEN
          allowed=OLD;allowed.prepare_started=true;
          IF NEW IS NOT DISTINCT FROM allowed THEN RETURN NEW; END IF;
       ELSIF OLD.prepare_started AND publication_f6.reuse_r2_shape_v2(s,w,t,o,'started') THEN
          SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(s.target,s.source_due);
          allowed=OLD;allowed.state='ready';allowed.caption=a.caption;allowed.frames=a.frames;allowed.frame_hashes=a.frame_hashes;allowed.lease_until=NULL;
          IF NEW IS NOT DISTINCT FROM allowed THEN RETURN NEW; END IF;
       END IF;
    END IF;
    allowed=OLD;allowed.state='missed';
    IF OLD.state='pending' AND OLD.deadline<=clock_timestamp() AND NEW IS NOT DISTINCT FROM allowed
       AND OLD.owner IS NULL AND OLD.epoch IS NULL AND OLD.wall_group_id IS NULL AND OLD.lease_until IS NULL AND OLD.prep_attempts=0
       AND OLD.caption IS NULL AND OLD.frames IS NULL AND OLD.frame_hashes IS NULL AND OLD.bridge_refs IS NULL AND OLD.fixture_checkpoint IS NULL AND OLD.fixture_recipe IS NULL
       AND OLD.post_id IS NULL AND OLD.accepted_at IS NULL AND NOT OLD.prepare_started AND NOT OLD.dispatch_started THEN
       RETURN NULL;
    END IF;
    IF OLD.state='preparing' AND OLD.deadline<=clock_timestamp() AND OLD.lease_until<=clock_timestamp()
       AND NEW IS NOT DISTINCT FROM allowed AND s.scope_id IS NOT NULL AND w.claim_owner IS NOT NULL
       AND publication_f6.reuse_claim_shape_v2(s,w) THEN RETURN NULL; END IF;
    IF OLD.state='ready' AND OLD.deadline<=clock_timestamp()
       AND NEW IS NOT DISTINCT FROM allowed AND s.scope_id IS NOT NULL AND w.claim_owner IS NOT NULL
       AND t.attempt_id IS NOT NULL AND o.origin_id IS NOT NULL
       AND publication_f6.reuse_r2_shape_v2(s,w,t,o,'ready') THEN RETURN NULL; END IF;
    RAISE check_violation USING MESSAGE='derivative dormant/R2 appointment transition denied';
 END IF;
 RETURN NEW;
END
$f$;

REVOKE ALL ON publication_f6.reuse_prepare_attempt_v2,publication_f6.reuse_material_origin_v2 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.reuse_copy_identity_r2_v2(publication_f6.reuse_prepare_attempt_v2),
 publication_f6.reuse_attempt_binding_r2_v2(publication_f6.reuse_execution_scope_v2,publication_f6.reuse_claim_witness_v2,publication_f6.reuse_prepare_attempt_v2),
 publication_f6.reuse_origin_binding_r2_v2(publication_f6.reuse_execution_scope_v2,publication_f6.reuse_claim_witness_v2,publication_f6.reuse_prepare_attempt_v2,publication_f6.reuse_material_origin_v2),
 publication_f6.reuse_historical_identity_r2_v2(publication_f6.reuse_execution_scope_v2),
 publication_f6.reuse_r2_shape_v2(publication_f6.reuse_execution_scope_v2,publication_f6.reuse_claim_witness_v2,publication_f6.reuse_prepare_attempt_v2,publication_f6.reuse_material_origin_v2,text),
 publication_f6.reuse_attempt_guard_r2_v2(),publication_f6.reuse_origin_guard_r2_v2(),publication_f6.reuse_origin_final_r2_v2(),
 publication_f6.begin_reuse_prepare_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,integer,text,timestamptz),
 publication_f6.load_reuse_material_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,uuid),
 publication_f6.finish_reuse_material_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,uuid),
 publication_f6.preflight_reuse_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),
 publication_f6.proof_reuse_ready_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz)
 FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
 publication_f6.begin_reuse_prepare_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,integer,text,timestamptz),
 publication_f6.load_reuse_material_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,uuid),
 publication_f6.finish_reuse_material_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,uuid),
 publication_f6.preflight_reuse_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),
 publication_f6.proof_reuse_ready_r2_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz)
 TO catruler_queue_worker;
COMMIT;
