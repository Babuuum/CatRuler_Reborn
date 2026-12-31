-- D2R1: source-only exact D2 synthetic pre-TTL catalog. Seal and claim reuse
-- scope only; no copy, provider, ready, publication or live Runtime activation.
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
    RAISE check_violation USING MESSAGE='derivative reuse R1 unsupported synthetic baseline'; END IF;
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
 IF observed_catalog IS DISTINCT FROM 'd1ecf1ebb4a5eebca8b664e9b5de6cad3e782420271569352c4674ef855dbad9' THEN
    RAISE check_violation USING MESSAGE='derivative reuse R1 unsupported catalog'; END IF;
END $baseline$;

-- Private immutable evidence, not a worker-readable payload or runtime role.
CREATE TABLE publication_f6.reuse_execution_scope_v2 (
 target text NOT NULL,
 due timestamptz NOT NULL,
 scope_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
 occurrence uuid NOT NULL UNIQUE,
 request_id uuid NOT NULL UNIQUE REFERENCES publication_f6.derivative_request_v1(request_id),
 request_digest text NOT NULL UNIQUE CHECK(request_digest ~ '^[0-9a-f]{64}$'),
 approval_id uuid NOT NULL UNIQUE,
 approval_digest text NOT NULL UNIQUE CHECK(approval_digest ~ '^[0-9a-f]{64}$'),
 plan_hash text NOT NULL UNIQUE CHECK(plan_hash ~ '^[0-9a-f]{64}$'),
 app_owner uuid NOT NULL,
 app_channel uuid NOT NULL,
 epoch integer NOT NULL CHECK(epoch>0),
 group_id bigint NOT NULL CHECK(group_id>0),
 account text NOT NULL CHECK(account ~ '^[a-f0-9]{32}$'),
 photo_account text NOT NULL CHECK(photo_account ~ '^[1-9][0-9]{0,18}$'),
 prepare_at timestamptz NOT NULL,
 deadline timestamptz NOT NULL,
 source_due timestamptz NOT NULL,
 source_occurrence uuid NOT NULL,
 source_plan_hash text NOT NULL CHECK(source_plan_hash ~ '^[0-9a-f]{64}$'),
 source_invocation uuid NOT NULL REFERENCES publication_f6.vk_identity_observation(invocation),
 source_post bigint NOT NULL CHECK(source_post>0),
 source_material_sha text NOT NULL CHECK(source_material_sha ~ '^[0-9a-f]{64}$'),
 caption_sha text NOT NULL CHECK(caption_sha ~ '^[0-9a-f]{64}$'),
 frame_hashes text[] NOT NULL CHECK(cardinality(frame_hashes)=4 AND array_lower(frame_hashes,1)=1 AND array_position(frame_hashes,NULL) IS NULL),
 frame_lengths integer[] NOT NULL CHECK(cardinality(frame_lengths)=4 AND array_lower(frame_lengths,1)=1 AND array_position(frame_lengths,NULL) IS NULL),
 pixel_hashes text[] NOT NULL CHECK(cardinality(pixel_hashes)=4 AND array_lower(pixel_hashes,1)=1 AND array_position(pixel_hashes,NULL) IS NULL),
 decoder_version smallint NOT NULL DEFAULT 1 CHECK(decoder_version=1),
 roster_sha text NOT NULL CHECK(roster_sha ~ '^[0-9a-f]{64}$'),
 observed_at timestamptz NOT NULL,
 expires_at timestamptz NOT NULL,
 sealed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 scope_digest text NOT NULL UNIQUE CHECK(scope_digest ~ '^[0-9a-f]{64}$'),
 PRIMARY KEY(target,due),
 FOREIGN KEY(target,due) REFERENCES publication_f6.derivative_admission_v2(target,due),
 FOREIGN KEY(target,source_due) REFERENCES publication_f6.appointment(target,due),
 CHECK(source_due<prepare_at AND prepare_at=due-interval '10 minutes' AND due<deadline),
 CHECK(observed_at<=sealed_at AND sealed_at<expires_at AND expires_at<=observed_at+interval '5 minutes' AND sealed_at<prepare_at),
 CHECK(scope_id<>'00000000-0000-0000-0000-000000000000'::uuid AND occurrence<>'00000000-0000-0000-0000-000000000000'::uuid)
);
CREATE TABLE publication_f6.reuse_claim_witness_v2 (
 target text NOT NULL,
 due timestamptz NOT NULL,
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.reuse_execution_scope_v2(scope_id),
 scope_digest text NOT NULL UNIQUE CHECK(scope_digest ~ '^[0-9a-f]{64}$'),
 claim_owner uuid NOT NULL UNIQUE,
 worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 epoch integer NOT NULL,
 group_id bigint NOT NULL,
 account text NOT NULL,
 claimed_at timestamptz NOT NULL,
 lease_until timestamptz NOT NULL,
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),
 quota_day date NOT NULL,
 quota_used integer NOT NULL CHECK(quota_used>=1),
 quota_limit integer NOT NULL CHECK(quota_limit>=quota_used),
 claim_xid text NOT NULL,
 PRIMARY KEY(target,due),
 FOREIGN KEY(target,due) REFERENCES publication_f6.reuse_execution_scope_v2(target,due),
 CHECK(claim_owner<>'00000000-0000-0000-0000-000000000000'::uuid),
 CHECK(quota_day=(claimed_at AT TIME ZONE 'UTC')::date AND claimed_at<lease_until AND lease_until<=claimed_at+interval '150 seconds'
     AND lease_until<=deployment_until AND claimed_at<deployment_until AND deployment_until<=claimed_at+interval '5 minutes')
);

-- Exact local fixture endpoint. No connection or host adapter is registered.
CREATE FUNCTION publication_f6.reuse_fixture_v2() RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT current_database()='cancellation_fixture' AND current_user='cancellation_fixture_owner'
   AND current_setting('server_version_num')='160013'
   AND NOT pg_is_in_recovery() AND inet_client_addr() IS NULL AND inet_server_addr() IS NULL
   AND EXISTS(SELECT FROM pg_database d WHERE d.datname=current_database()
       AND shobj_description(d.oid,'pg_database')='synthetic-derivative-common-v2')
$f$;

-- Owner-only lock helper, reached by the narrow definer after exact role check.
-- Target/free policy -> all earlier roster/arms -> exact earlier material rows
-- ordinal order -> destination/arm -> quota row in the claim. NOWAIT throughout.
CREATE FUNCTION publication_f6.reuse_lock_v2(p_target text,p_due timestamptz) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
DECLARE d publication_f6.derivative_admission_v2%ROWTYPE; original_due timestamptz;
        limit_value integer; n integer;
BEGIN
 IF NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL; END IF;
 PERFORM 1 FROM publication_f6.target t WHERE t.name=p_target FOR UPDATE NOWAIT;
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT * INTO d FROM publication_f6.derivative_admission_v2 x WHERE (x.target,x.due)=(p_target,p_due) AND x.mode='reuse';
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT q.source_due INTO original_due FROM publication_f6.derivative_request_v1 q
  WHERE q.request_id=d.request_id AND q.mode='reuse';
 IF NOT FOUND OR original_due>=p_due THEN RETURN NULL; END IF;
 SELECT p.daily_prep_limit INTO limit_value FROM publication_f6.free_policy p WHERE p.account=d.generation_account FOR SHARE NOWAIT;
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT count(*) INTO n FROM publication_f6.appointment a WHERE a.target=p_target;
 IF n NOT BETWEEN 2 AND 336 OR n<>(SELECT count(*) FROM publication_f6.runtime_arm a WHERE a.target=p_target) THEN RETURN NULL; END IF;
 PERFORM 1 FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
  WHERE a.target=p_target AND a.due<>p_due ORDER BY a.due FOR UPDATE OF a,r NOWAIT;
 PERFORM 1 FROM publication_f6.generation_item i WHERE (i.target,i.due)=(p_target,original_due)
  ORDER BY i.ordinal FOR UPDATE OF i NOWAIT;
 GET DIAGNOSTICS n=ROW_COUNT;
 IF n<>5 THEN RETURN NULL; END IF;
 PERFORM 1 FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
  WHERE (a.target,a.due)=(p_target,p_due) FOR UPDATE OF a,r NOWAIT;
 IF NOT FOUND THEN RETURN NULL; END IF;
 RETURN limit_value;
END
$f$;

-- Bounded canonical metadata of the exact old roster, excluding destination.
-- No raw bytes or recipe text enter this commitment or any result.
CREATE FUNCTION publication_f6.reuse_roster_sha_v2(p_target text,p_due timestamptz) RETURNS text
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
 WITH d AS (SELECT * FROM publication_f6.derivative_admission_v2 WHERE (target,due)=(p_target,p_due)),
 h AS (
  SELECT a.due,a.deadline,a.predecessor,a.state,r.enabled,
   CASE WHEN a.state='confirmed' AND r.enabled
     AND a.epoch=d.epoch AND a.wall_group_id=d.group_id AND a.post_id=c.known_post
     AND (r.plan_hash,e.plan_hash,p.plan_hash,c.plan_hash)=(c.plan_hash,c.plan_hash,c.plan_hash,c.plan_hash)
     AND (e.occurrence,p.occurrence,c.occurrence)=(c.occurrence,c.occurrence,c.occurrence)
     AND (e.epoch,e.prepare_at,e.deadline)=(a.epoch,a.prepare_at,a.deadline)
     AND (p.policy_version,p.source_sha,p.source_tree,p.installed_oci)=(c.policy_version,c.source_sha,c.source_tree,c.installed_oci)
     AND c.policy_version=1 AND c.invocation IS NOT NULL AND rr.occurrence IS NULL
    THEN true WHEN a.state='missed' AND NOT r.enabled AND rr.occurrence=rv.occurrence
     AND (e.occurrence IS NULL OR e.occurrence=rr.occurrence)
     AND (p.occurrence IS NULL OR p.occurrence=rr.occurrence)
    THEN true ELSE false END AS valid,
    jsonb_build_array(a.due,a.prepare_at,a.deadline,a.predecessor,a.state,a.owner,a.epoch,a.wall_group_id,a.post_id,a.lease_until,a.prep_attempts,a.prepare_started,a.dispatch_started,a.accepted_at,a.frame_hashes,
      r.plan_hash,r.enabled,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline,
      p.plan_hash,p.occurrence,p.policy_version,p.source_sha,p.source_tree,p.installed_oci,
      rr.occurrence,rr.plan_hash,rr.retired_at,rr.reason,rv.occurrence,
      c.invocation,c.plan_hash,c.occurrence,c.known_post,c.content_status,c.caption_sha,c.observed_at) AS item
  FROM d JOIN publication_f6.appointment a ON a.target=d.target AND a.due<>d.due
  LEFT JOIN publication_f6.runtime_arm r ON (r.target,r.due)=(a.target,a.due)
  LEFT JOIN publication_f6.expiry_scope e ON (e.target,e.due)=(a.target,a.due)
  LEFT JOIN publication_f6.vk_identity_policy p ON (p.target,p.due)=(a.target,a.due)
  LEFT JOIN publication_f6.retired_control rr ON (rr.target,rr.due)=(a.target,a.due)
  LEFT JOIN publication_f6.retired_control_valid rv ON (rv.target,rv.due)=(a.target,a.due)
  LEFT JOIN publication_f6.vk_identity_confirmed c ON (c.target,c.due)=(a.target,a.due)
 )
 SELECT CASE WHEN count(*) BETWEEN 1 AND 335 AND count(*)=count(DISTINCT h.due)
   AND count(*)+1=(SELECT count(*) FROM publication_f6.appointment a WHERE a.target=p_target)
   AND count(*)+1=(SELECT count(*) FROM publication_f6.runtime_arm a WHERE a.target=p_target)
   AND bool_and(h.valid AND h.due<p_due AND h.deadline<=(SELECT prepare_at FROM d))
   AND max(h.due) FILTER(WHERE h.state='confirmed')=(SELECT predecessor FROM d)
   THEN encode(sha256(convert_to(jsonb_agg(h.item ORDER BY h.due)::text,'UTF8')),'hex') END FROM h
$f$;

-- Check sealed bytes and caption against five existing immutable source ledger
-- rows, strict exact-ref confirmed identity and exact current target/roster.
-- Pixel hashes came from the owner application's bounded decoder on these same
-- bytes; the SQL path rechecks the cryptographic byte identity, not a decoder.
CREATE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT EXISTS(
  SELECT FROM publication_f6.derivative_admission_v2 d
  JOIN publication_f6.derivative_request_v1 q USING(request_id)
  JOIN publication_f6.target t ON t.name=d.target
  JOIN publication_f6.derivative_source_metadata_v1 m ON
   (m.target,m.due,m.plan_hash,m.occurrence,m.invocation,m.known_post,m.group_id,m.policy_version,m.source_sha,m.source_tree,m.installed_oci,m.content_status)
   =(q.source_target,q.source_due,q.source_plan_hash,q.source_occurrence,q.source_invocation,q.source_post,q.source_group,q.source_policy_version,q.source_sha,q.source_tree,q.installed_oci,q.source_content_status)
  JOIN publication_f6.appointment a ON (a.target,a.due)=(m.target,m.due)
  WHERE (d.target,d.due,d.occurrence,d.request_id,d.request_digest,d.approval_id,d.approval_digest,d.plan_hash,d.app_owner,d.app_channel,d.epoch,d.group_id,d.generation_account,d.photo_account,d.prepare_at,d.deadline,d.observed_at,d.expires_at)
   =(s.target,s.due,s.occurrence,s.request_id,s.request_digest,s.approval_id,s.approval_digest,s.plan_hash,s.app_owner,s.app_channel,s.epoch,s.group_id,s.account,s.photo_account,s.prepare_at,s.deadline,s.observed_at,s.expires_at)
   AND d.mode='reuse' AND q.mode='reuse' AND d.admitted_at<=s.sealed_at
   AND (q.source_target,q.source_due,q.source_occurrence,q.source_plan_hash,q.source_invocation,q.source_post,q.source_material_sha)
     =(s.target,s.source_due,s.source_occurrence,s.source_plan_hash,s.source_invocation,s.source_post,s.source_material_sha)
   AND (t.epoch,t.wall_group_id,t.free_account,t.free_model,t.armed,t.legacy_stopped,t.restore_verified,t.bridge_fixture)
     =(s.epoch,s.group_id,s.account,'cf_flux_klein',true,true,true,false)
   AND m.content_status='exact_ref_match' AND m.reuse_metadata='metadata_candidate_only' AND m.material_sha=s.source_material_sha
   AND m.caption_sha=s.caption_sha AND a.state='confirmed' AND a.caption IS NOT NULL AND length(btrim(a.caption))>0
   AND s.caption_sha=encode(sha256(convert_to(a.caption,'UTF8')),'hex')
   AND a.frame_hashes=s.frame_hashes AND cardinality(a.frames)=4
   AND (SELECT count(*) FROM generate_series(1,4) k
      WHERE s.frame_hashes[k]=encode(sha256(a.frames[k]),'hex')
      AND s.frame_lengths[k]=octet_length(a.frames[k]) AND s.frame_lengths[k] BETWEEN 1 AND 1048576)=4
   AND (SELECT count(*) FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due))=5
   AND (SELECT count(*) FROM publication_f6.generation_item g
      WHERE (g.target,g.due)=(a.target,a.due) AND g.status='ready'
      AND g.payload_hash=CASE WHEN g.ordinal=0 THEN s.caption_sha ELSE s.frame_hashes[g.ordinal] END
      AND g.payload=CASE WHEN g.ordinal=0 THEN convert_to(a.caption,'UTF8') ELSE a.frames[g.ordinal] END)=5
   AND publication_f6.reuse_roster_sha_v2(s.target,s.due)=s.roster_sha
 )
$f$;

CREATE FUNCTION publication_f6.reuse_scope_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='reuse scope immutable'; END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR current_user<>session_user
    OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user)
 THEN RAISE insufficient_privilege USING MESSAGE='reuse scope fixture owner only'; END IF;
 IF publication_f6.reuse_lock_v2(NEW.target,NEW.due) IS NULL THEN RAISE check_violation USING MESSAGE='reuse scope lock HOLD'; END IF;
 NEW.sealed_at=clock_timestamp();
 NEW.scope_id=gen_random_uuid();
 IF NOT (NEW.observed_at<=NEW.sealed_at AND NEW.sealed_at<NEW.expires_at AND NEW.sealed_at<NEW.prepare_at)
   OR NOT EXISTS(SELECT FROM publication_f6.derivative_pending_pristine_v2 d WHERE (d.target,d.due)=(NEW.target,NEW.due) AND d.pristine AND d.mode='reuse')
   OR NOT publication_f6.reuse_source_current_v2(NEW)
   OR (SELECT count(DISTINCT x) FROM unnest(NEW.frame_hashes) x WHERE x ~ '^[0-9a-f]{64}$')<>4
   OR (SELECT count(DISTINCT x) FROM unnest(NEW.pixel_hashes) x WHERE x ~ '^[0-9a-f]{64}$')<>4
 THEN RAISE check_violation USING MESSAGE='reuse scope evidence HOLD'; END IF;
 NEW.scope_digest=encode(sha256(convert_to(jsonb_build_array('reuse-execution-scope-v2',NEW.scope_id,NEW.target,extract(epoch FROM NEW.due),NEW.occurrence,NEW.request_id,NEW.request_digest,NEW.approval_id,NEW.approval_digest,NEW.plan_hash,
   NEW.app_owner,NEW.app_channel,NEW.epoch,NEW.group_id,NEW.account,NEW.photo_account,
   extract(epoch FROM NEW.prepare_at),extract(epoch FROM NEW.deadline),extract(epoch FROM NEW.source_due),NEW.source_occurrence,NEW.source_plan_hash,NEW.source_invocation,NEW.source_post,NEW.source_material_sha,
   NEW.caption_sha,NEW.frame_hashes,NEW.frame_lengths,NEW.pixel_hashes,NEW.decoder_version,NEW.roster_sha,
   extract(epoch FROM NEW.observed_at),extract(epoch FROM NEW.expires_at),extract(epoch FROM NEW.sealed_at))::text,'UTF8')),'hex');
 RETURN NEW;
END
$f$;
CREATE TRIGGER reuse_scope_guard_v2 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.reuse_execution_scope_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_scope_guard_v2();
CREATE TRIGGER reuse_scope_truncate_v2 BEFORE TRUNCATE ON publication_f6.reuse_execution_scope_v2 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.reuse_scope_guard_v2();

-- Shared precise claimed-shape check. The caller separately checks real clock.
-- It is read only and rejects all unexpected child evidence.
CREATE FUNCTION publication_f6.reuse_claim_shape_v2(s publication_f6.reuse_execution_scope_v2,w publication_f6.reuse_claim_witness_v2) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.reuse_source_current_v2(s) AND EXISTS(
 SELECT FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
 JOIN publication_f6.expiry_scope e USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.derivative_admission_v2 d USING(target,due)
 WHERE (a.target,a.due)=(s.target,s.due) AND (w.target,w.due,w.scope_id,w.scope_digest,w.epoch,w.group_id,w.account)
   =(s.target,s.due,s.scope_id,s.scope_digest,s.epoch,s.group_id,s.account)
   AND (e.occurrence,e.plan_hash,e.epoch,e.prepare_at,e.deadline)=(s.occurrence,s.plan_hash,s.epoch,s.prepare_at,s.deadline)
   AND (p.policy_version,p.source_sha,p.source_tree,p.installed_oci)=(d.policy_version,d.source_sha,d.source_tree,d.installed_oci)
   AND r.enabled AND a.predecessor=d.predecessor AND (a.prepare_at,a.deadline)=(s.prepare_at,s.deadline)
   AND (a.state,a.owner,a.epoch,a.wall_group_id,a.lease_until,a.prep_attempts)=('preparing',w.claim_owner,w.epoch,w.group_id,w.lease_until,1)
   AND NOT a.prepare_started AND NOT a.dispatch_started AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
   AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.post_id IS NULL AND a.accepted_at IS NULL
   AND (SELECT count(*) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due))=2
   AND (SELECT count(*) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due) AND x.kind='scheduled')=1
   AND (SELECT count(*) FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(a.target,a.due,w.claimed_at,'preparing'))=1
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

CREATE FUNCTION publication_f6.reuse_witness_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='reuse claim witness immutable'; END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR session_user<>'catruler_queue_worker'
   OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user)
 THEN RAISE insufficient_privilege USING MESSAGE='reuse witness exact worker routine only'; END IF;
 IF NEW.claim_xid<>pg_current_xact_id()::text OR NEW.worker<>session_user
   OR NOT EXISTS(SELECT FROM publication_f6.reuse_execution_scope_v2 s
      JOIN publication_f6.derivative_pending_pristine_v2 p USING(target,due)
      JOIN publication_f6.prep_budget b ON (b.account,b.utc_day)=(s.account,NEW.quota_day)
      WHERE (s.target,s.due,s.scope_id,s.scope_digest,s.epoch,s.group_id,s.account)
      =(NEW.target,NEW.due,NEW.scope_id,NEW.scope_digest,NEW.epoch,NEW.group_id,NEW.account)
       AND p.pristine AND p.mode='reuse' AND publication_f6.reuse_source_current_v2(s)
       AND s.prepare_at<=NEW.claimed_at AND NEW.claimed_at<NEW.lease_until
       AND NEW.lease_until=least(NEW.claimed_at+interval '150 seconds',s.due,NEW.deployment_until,s.deadline)
       AND NEW.claimed_at<NEW.deployment_until AND NEW.deployment_until<=NEW.claimed_at+interval '5 minutes'
       AND clock_timestamp()<NEW.lease_until AND b.used=NEW.quota_used)
 THEN RAISE check_violation USING MESSAGE='reuse witness exact claim HOLD'; END IF;
 RETURN NEW;
END
$f$;
CREATE TRIGGER reuse_witness_guard_v2 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.reuse_claim_witness_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_witness_guard_v2();
CREATE TRIGGER reuse_witness_truncate_v2 BEFORE TRUNCATE ON publication_f6.reuse_claim_witness_v2 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.reuse_witness_guard_v2();

-- Narrow worker exact key + scope ticket: no generic claim path and no raw data.
CREATE FUNCTION publication_f6.claim_reuse_r1_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_deployment_until timestamptz)
RETURNS TABLE(result text,claim_owner uuid,claimed_at timestamptz,lease_until timestamptz,deployment_until timestamptz,quota_day date,quota_used integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE; w publication_f6.reuse_claim_witness_v2%ROWTYPE;
    quota_cap integer; spent integer; stamp timestamptz; after_stamp timestamptz; day date; n integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN; END IF;
 -- Current deployment timestamp is a restriction only, NEVER authority.
 -- R1 uses controlled synthetic caller; actual Runtime proof remains future R2.
 stamp=clock_timestamp();
 IF p_current_deployment_until IS NULL OR NOT isfinite(p_current_deployment_until)
   OR NOT (stamp<p_current_deployment_until AND p_current_deployment_until<=stamp+interval '5 minutes') THEN RETURN; END IF;
 quota_cap=publication_f6.reuse_lock_v2(p_target,p_due);
 IF quota_cap IS NULL OR quota_cap<=0 THEN RETURN; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x
 WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)
     =(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND OR EXISTS(SELECT FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due)=(p_target,p_due))
   OR NOT EXISTS(SELECT FROM publication_f6.derivative_pending_pristine_v2 p WHERE (p.target,p.due)=(p_target,p_due) AND p.pristine AND p.mode='reuse')
   OR NOT publication_f6.reuse_source_current_v2(s) THEN RETURN; END IF;
 stamp=clock_timestamp();day=(stamp AT TIME ZONE 'UTC')::date;
 IF NOT s.prepare_at<=stamp OR stamp>=s.due
   OR NOT (stamp<p_current_deployment_until AND p_current_deployment_until<=stamp+interval '5 minutes') THEN RETURN; END IF;
 -- Lock debit row NOWAIT if present; global existing budget semantics unchanged.
 PERFORM 1 FROM publication_f6.prep_budget b WHERE (b.account,b.utc_day)=(s.account,day) FOR UPDATE NOWAIT;
 INSERT INTO publication_f6.prep_budget(account,utc_day,used) VALUES(s.account,day,1)
  ON CONFLICT ON CONSTRAINT prep_budget_pkey DO UPDATE SET used=prep_budget.used+1 WHERE prep_budget.used<quota_cap
  RETURNING used INTO spent;
 IF NOT FOUND THEN RETURN QUERY SELECT 'prep_budget_exhausted'::text,NULL::uuid,NULL::timestamptz,NULL::timestamptz,NULL::timestamptz,day,NULL::integer; RETURN; END IF;
 after_stamp=clock_timestamp();
 IF (after_stamp AT TIME ZONE 'UTC')::date<>day OR NOT s.prepare_at<=after_stamp OR after_stamp>=s.due
    OR NOT (after_stamp<p_current_deployment_until AND p_current_deployment_until<=after_stamp+interval '5 minutes')
 THEN RAISE check_violation USING MESSAGE='reuse claim boundary moved'; END IF;
 INSERT INTO publication_f6.reuse_claim_witness_v2(target,due,scope_id,scope_digest,claim_owner,worker,epoch,group_id,account,claimed_at,lease_until,deployment_until,quota_day,quota_used,quota_limit,claim_xid)
 VALUES(s.target,s.due,s.scope_id,s.scope_digest,gen_random_uuid(),session_user,s.epoch,s.group_id,s.account,after_stamp,
   least(after_stamp+interval '150 seconds',s.due,p_current_deployment_until,s.deadline),p_current_deployment_until,day,spent,quota_cap,pg_current_xact_id()::text)
 RETURNING * INTO w;
 UPDATE publication_f6.appointment a SET state='preparing',owner=w.claim_owner,epoch=w.epoch,wall_group_id=w.group_id,lease_until=w.lease_until,prep_attempts=1
   WHERE (a.target,a.due,a.state)=(s.target,s.due,'pending');
 GET DIAGNOSTICS n=ROW_COUNT;
 IF n<>1 THEN RAISE check_violation USING MESSAGE='reuse claim exact appointment CAS'; END IF;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(s.target,s.due,w.claimed_at,'preparing');
 IF NOT publication_f6.reuse_claim_shape_v2(s,w) THEN RAISE check_violation USING MESSAGE='reuse claim final proof HOLD'; END IF;
 RETURN QUERY SELECT 'reuse-prep-claimed-r1'::text,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used;
END
$f$;

-- Read-only current receipt. An unknown ACK never triggers another debit.
CREATE FUNCTION publication_f6.proof_reuse_r1_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text)
RETURNS TABLE(result text,claim_owner uuid,claimed_at timestamptz,lease_until timestamptz,deployment_until timestamptz,quota_day date,quota_used integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE; w publication_f6.reuse_claim_witness_v2%ROWTYPE; n timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x
 WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)
     =(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN; END IF;
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due)=(s.target,s.due);
 n=clock_timestamp();
 IF NOT FOUND OR NOT (s.prepare_at<=w.claimed_at AND w.claimed_at<=n AND n<w.lease_until AND w.lease_until<=s.due)
    OR NOT publication_f6.reuse_claim_shape_v2(s,w) THEN RETURN; END IF;
 RETURN QUERY SELECT 'reuse-prep-current-r1'::text,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used;
END
$f$;
CREATE FUNCTION publication_f6.verify_reuse_r1_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claimed_at timestamptz,p_lease timestamptz,p_deployment_until timestamptz,p_day date,p_used integer)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
 SELECT EXISTS(SELECT FROM publication_f6.proof_reuse_r1_v2(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest) p
  WHERE (p.claim_owner,p.claimed_at,p.lease_until,p.deployment_until,p.quota_day,p.quota_used)=(p_owner,p_claimed_at,p_lease,p_deployment_until,p_day,p_used))
$f$;

-- Replace only the D2-owned guard. Stock behavior and v1/marker functions stay
-- byte-for-byte unchanged. No READY/send/identity/expiry active path in R1.
CREATE OR REPLACE FUNCTION publication_f6.derivative_appointment_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE allowed publication_f6.appointment%ROWTYPE; s publication_f6.reuse_execution_scope_v2%ROWTYPE;
        w publication_f6.reuse_claim_witness_v2%ROWTYPE;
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
    RAISE check_violation USING MESSAGE='derivative dormant/R1 appointment transition denied';
 END IF;
 RETURN NEW;
END
$f$;

REVOKE ALL ON publication_f6.reuse_execution_scope_v2,publication_f6.reuse_claim_witness_v2 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.reuse_fixture_v2(),publication_f6.reuse_lock_v2(text,timestamptz),
 publication_f6.reuse_roster_sha_v2(text,timestamptz),
 publication_f6.reuse_source_current_v2(publication_f6.reuse_execution_scope_v2),
 publication_f6.reuse_scope_guard_v2(),
 publication_f6.reuse_claim_shape_v2(publication_f6.reuse_execution_scope_v2,publication_f6.reuse_claim_witness_v2),
 publication_f6.reuse_witness_guard_v2(),
 publication_f6.claim_reuse_r1_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),
 publication_f6.proof_reuse_r1_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text),
 publication_f6.verify_reuse_r1_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer)
 FROM PUBLIC;
GRANT EXECUTE ON FUNCTION publication_f6.claim_reuse_r1_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),
 publication_f6.proof_reuse_r1_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text),
 publication_f6.verify_reuse_r1_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer)
 TO catruler_queue_worker;
COMMIT;
