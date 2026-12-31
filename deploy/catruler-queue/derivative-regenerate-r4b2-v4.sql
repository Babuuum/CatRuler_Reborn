-- D2R4B2: source-only exact raw B1 synthetic pre-TTL catalog. Mock-only direct regeneration preparation protocol, no live or send.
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
    RAISE check_violation USING MESSAGE='derivative regeneration R4B2 unsupported synthetic baseline'; END IF;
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
 IF observed_catalog IS DISTINCT FROM '1d4d507f709eaa4ab4cf57c704c5857d9c9ed949d9bdff2f64227c6e49e35048' THEN
    RAISE check_violation USING MESSAGE='derivative regeneration R4B2 unsupported catalog'; END IF;
END $baseline$;

-- Fresh B2 scope marker, same owner transaction and exact R4A scope xmin.
CREATE TABLE publication_f6.regeneration_b2_scope_protocol_v4 (
 target text NOT NULL,due timestamptz NOT NULL,protocol_id uuid NOT NULL UNIQUE,
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,
 occurrence uuid NOT NULL UNIQUE,request_id uuid NOT NULL UNIQUE,approval_id uuid NOT NULL UNIQUE,plan_hash text NOT NULL,source_recipe_sha text NOT NULL,new_recipe_sha text NOT NULL,
 marker_xid text NOT NULL UNIQUE CHECK(marker_xid~'^[1-9][0-9]{0,19}$'),sealed_at timestamptz NOT NULL,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_scope_v4(target,due)
);
CREATE FUNCTION publication_f6.regeneration_b2_no_b1_v4(p_target text,p_due timestamptz) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT NOT EXISTS(SELECT FROM publication_f6.regeneration_prepare_attempt_v4 t WHERE (t.target,t.due)=(p_target,p_due))
 AND NOT EXISTS(SELECT FROM publication_f6.regeneration_start_witness_v4 t WHERE (t.target,t.due)=(p_target,p_due))
 AND NOT EXISTS(SELECT FROM publication_f6.regeneration_reservation_v4 t WHERE (t.target,t.due)=(p_target,p_due))
 AND NOT EXISTS(SELECT FROM publication_f6.regeneration_dispatch_admission_v4 t WHERE (t.target,t.due)=(p_target,p_due))
 AND NOT EXISTS(SELECT FROM publication_f6.reuse_execution_scope_v2 t WHERE (t.target,t.due)=(p_target,p_due))
 AND NOT EXISTS(SELECT FROM publication_f6.reuse_claim_witness_v2 t WHERE (t.target,t.due)=(p_target,p_due))
 AND NOT EXISTS(SELECT FROM publication_f6.reuse_prepare_attempt_v2 t WHERE (t.target,t.due)=(p_target,p_due))
 AND NOT EXISTS(SELECT FROM publication_f6.reuse_material_origin_v2 t WHERE (t.target,t.due)=(p_target,p_due))
 AND NOT EXISTS(SELECT FROM publication_f6.reuse_send_witness_v2 t WHERE (t.target,t.due)=(p_target,p_due))
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_protocol_binding_v4(s publication_f6.regeneration_scope_v4,p publication_f6.regeneration_b2_scope_protocol_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT (p.target,p.due,p.scope_id,p.scope_digest,p.occurrence,p.request_id,p.approval_id,p.plan_hash,p.source_recipe_sha,p.new_recipe_sha)
 =(s.target,s.due,s.scope_id,s.scope_digest,s.occurrence,s.request_id,s.approval_id,s.plan_hash,s.source_recipe_sha,s.new_recipe_sha)
 AND s.sealed_at<=p.sealed_at AND p.sealed_at<least(s.prepare_at,s.expires_at,s.policy_expires_at)
 AND publication_f6.regeneration_b2_no_b1_v4(s.target,s.due)
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_protocol_guard_v4() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='B2 protocol marker immutable';END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR current_user<>session_user OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user) THEN RAISE insufficient_privilege USING MESSAGE='B2 exact fixture owner only';END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due) AND x.xmin=pg_current_xact_id()::text::xid;
 IF NOT FOUND OR EXISTS(SELECT FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due)) OR publication_f6.regeneration_pending_v4(s) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 scope must be newly sealed same transaction';END IF;
 NEW.protocol_id=gen_random_uuid();NEW.marker_xid=pg_current_xact_id()::text;NEW.sealed_at=clock_timestamp();
 IF publication_f6.regeneration_b2_protocol_binding_v4(s,NEW) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 exact protocol HOLD';END IF;
 RETURN NEW;
END $f$;
CREATE TRIGGER regeneration_b2_protocol_guard_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_b2_scope_protocol_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_protocol_guard_v4();
CREATE TRIGGER regeneration_b2_protocol_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_b2_scope_protocol_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_b2_protocol_guard_v4();
-- B1 remains inert and cannot consume a fresh B2 marked scope, even through SQL.
CREATE FUNCTION publication_f6.regeneration_b2_no_b1_attempt_guard_v4() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
BEGIN
 IF EXISTS(SELECT FROM publication_f6.regeneration_b2_scope_protocol_v4 p WHERE (p.target,p.due)=(NEW.target,NEW.due)) THEN RAISE check_violation USING MESSAGE='B1 cannot adopt B2 scope';END IF;
 RETURN NEW;
END $f$;
CREATE TRIGGER regeneration_b2_no_b1_attempt_guard_v4 BEFORE INSERT ON publication_f6.regeneration_prepare_attempt_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_no_b1_attempt_guard_v4();
CREATE TABLE publication_f6.regeneration_b2_prepare_attempt_v4 (
 target text NOT NULL,due timestamptz NOT NULL,attempt_id uuid NOT NULL UNIQUE,
 protocol_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(protocol_id),
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,
 claim_owner uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),claim_at timestamptz NOT NULL,claim_lease timestamptz NOT NULL,claim_deployment_until timestamptz NOT NULL,quota_day date NOT NULL,quota_used integer NOT NULL,
 worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 start_pid integer NOT NULL CHECK(start_pid>0),start_xid text NOT NULL UNIQUE CHECK(start_xid~'^[1-9][0-9]{0,19}$'),start_backend_start timestamptz NOT NULL CHECK(isfinite(start_backend_start)),
 creator_pid integer NOT NULL CHECK(creator_pid>0),creator_xid text NOT NULL UNIQUE CHECK(creator_xid~'^[1-9][0-9]{0,19}$'),nonce_sha text NOT NULL UNIQUE CHECK(nonce_sha~'^[0-9a-f]{64}$'),attempted_at timestamptz NOT NULL,
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),attempt_until timestamptz NOT NULL,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_scope_v4(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_claim_witness_v4(target,due),
 CHECK(start_pid<>creator_pid AND start_backend_start<=attempted_at AND creator_xid::numeric>start_xid::numeric AND creator_xid::numeric-start_xid::numeric<2147483648),
 CHECK(claim_at<=attempted_at AND attempted_at<attempt_until AND attempt_until=least(claim_lease,due,deployment_until,free_until,billing_until)),
 CHECK(greatest(deployment_until,free_until,billing_until)<=attempted_at+interval '5 minutes')
);
CREATE TABLE publication_f6.regeneration_b2_start_witness_v4 (
 target text NOT NULL,due timestamptz NOT NULL,start_id uuid NOT NULL UNIQUE,attempt_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_prepare_attempt_v4(attempt_id),
 protocol_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(protocol_id),
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,claim_owner uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),new_recipe_sha text NOT NULL,
 start_pid integer NOT NULL,start_xid text NOT NULL UNIQUE,start_backend_start timestamptz NOT NULL,worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 started_at timestamptz NOT NULL,deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),start_until timestamptz NOT NULL,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_b2_prepare_attempt_v4(target,due),
 CHECK(started_at<start_until AND start_until<=least(due,deployment_until,free_until,billing_until) AND greatest(deployment_until,free_until,billing_until)<=started_at+interval '5 minutes')
);
CREATE TABLE publication_f6.regeneration_b2_reservation_v4 (
 target text NOT NULL,due timestamptz NOT NULL,ordinal smallint NOT NULL CHECK(ordinal BETWEEN 0 AND 4),reservation_id uuid NOT NULL UNIQUE,
 start_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_start_witness_v4(start_id),attempt_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_prepare_attempt_v4(attempt_id),protocol_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(protocol_id),scope_id uuid NOT NULL REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,claim_owner uuid NOT NULL REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),
 item_hash text NOT NULL,profile_hash text NOT NULL,prompt_sha text NOT NULL,account text NOT NULL,route text NOT NULL,model text NOT NULL,seed integer,
 reservation_nonce_sha text NOT NULL UNIQUE CHECK(reservation_nonce_sha~'^[0-9a-f]{64}$'),reserved_at timestamptz NOT NULL,utc_day date NOT NULL,worker name NOT NULL CHECK(worker='catruler_queue_worker'),reserve_xid text NOT NULL UNIQUE,
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),valid_until timestamptz NOT NULL,
 PRIMARY KEY(target,due,ordinal),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_b2_start_witness_v4(target,due),
 CHECK((ordinal=0 AND seed IS NULL AND (route,model)=('cf_glm_flash','@cf/zai-org/glm-4.7-flash')) OR (ordinal>0 AND seed>0 AND (route,model)=('cf_flux_klein','@cf/black-forest-labs/flux-2-klein-4b'))),
 CHECK(utc_day=(reserved_at AT TIME ZONE 'UTC')::date AND reserved_at<valid_until AND valid_until<=least(due,deployment_until,free_until,billing_until) AND greatest(deployment_until,free_until,billing_until)<=reserved_at+interval '5 minutes')
);
CREATE TABLE publication_f6.regeneration_b2_wire_v4 (
 target text NOT NULL,due timestamptz NOT NULL,ordinal smallint NOT NULL CHECK(ordinal BETWEEN 0 AND 4),fence_id uuid NOT NULL UNIQUE,
 reservation_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_reservation_v4(reservation_id),start_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_start_witness_v4(start_id),attempt_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_prepare_attempt_v4(attempt_id),protocol_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(protocol_id),scope_id uuid NOT NULL REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,claim_owner uuid NOT NULL REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),
 item_hash text NOT NULL,profile_hash text NOT NULL,request_sha text NOT NULL CHECK(request_sha~'^[0-9a-f]{64}$'),status text NOT NULL CHECK(status='possible_wire'),worker name NOT NULL CHECK(worker='catruler_queue_worker'),wire_xid text NOT NULL UNIQUE,fenced_at timestamptz NOT NULL,
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),fence_until timestamptz NOT NULL,
 PRIMARY KEY(target,due,ordinal),FOREIGN KEY(target,due,ordinal) REFERENCES publication_f6.regeneration_b2_reservation_v4(target,due,ordinal),
 CHECK(fenced_at<fence_until AND fence_until<=least(due,deployment_until,free_until,billing_until) AND greatest(deployment_until,free_until,billing_until)<=fenced_at+interval '5 minutes')
);
CREATE TABLE publication_f6.regeneration_b2_result_v4 (
 target text NOT NULL,due timestamptz NOT NULL,ordinal smallint NOT NULL CHECK(ordinal BETWEEN 0 AND 4),result_id uuid NOT NULL UNIQUE,
 fence_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_wire_v4(fence_id),reservation_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_reservation_v4(reservation_id),start_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_start_witness_v4(start_id),attempt_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_prepare_attempt_v4(attempt_id),protocol_id uuid NOT NULL REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(protocol_id),scope_id uuid NOT NULL REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,claim_owner uuid NOT NULL REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),
 item_hash text NOT NULL,request_sha text NOT NULL,status text NOT NULL CHECK(status IN('ready','free_cap_exhausted')),payload_sha text,payload_length integer,pixel_sha text,
 mock_handler_entered boolean NOT NULL CHECK(mock_handler_entered),http_status smallint NOT NULL CHECK(http_status BETWEEN 100 AND 599),worker name NOT NULL CHECK(worker='catruler_queue_worker'),store_xid text NOT NULL UNIQUE,stored_at timestamptz NOT NULL,
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),result_until timestamptz NOT NULL,
 PRIMARY KEY(target,due,ordinal),FOREIGN KEY(target,due,ordinal) REFERENCES publication_f6.regeneration_b2_wire_v4(target,due,ordinal),
 CHECK((status='ready' AND http_status BETWEEN 200 AND 299 AND payload_sha~'^[0-9a-f]{64}$' AND payload_length BETWEEN 1 AND 1048576 AND ((ordinal=0 AND pixel_sha IS NULL) OR (ordinal>0 AND pixel_sha~'^[0-9a-f]{64}$'))) OR (status='free_cap_exhausted' AND http_status=429 AND payload_sha IS NULL AND payload_length IS NULL AND pixel_sha IS NULL)),
 CHECK(stored_at<result_until AND result_until<=least(due,deployment_until,free_until,billing_until) AND greatest(deployment_until,free_until,billing_until)<=stored_at+interval '5 minutes')
);
CREATE UNIQUE INDEX regeneration_b2_distinct_pixels_v4 ON publication_f6.regeneration_b2_result_v4(target,due,pixel_sha) WHERE ordinal>0 AND status='ready';
CREATE TABLE publication_f6.regeneration_generated_origin_v4 (
 target text NOT NULL,due timestamptz NOT NULL,origin_id uuid NOT NULL UNIQUE,protocol_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(protocol_id),scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,claim_owner uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),attempt_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_prepare_attempt_v4(attempt_id),start_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_start_witness_v4(start_id),
 plan_hash text NOT NULL,occurrence uuid NOT NULL,source_recipe_sha text NOT NULL,new_recipe_sha text NOT NULL,
 item_hashes text[] NOT NULL,payload_hashes text[] NOT NULL,payload_lengths integer[] NOT NULL,pixel_hashes text[] NOT NULL,
 loaded_at timestamptz NOT NULL,load_xid text NOT NULL UNIQUE,load_pid integer NOT NULL CHECK(load_pid>0),load_backend_start timestamptz NOT NULL CHECK(isfinite(load_backend_start)),worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),origin_until timestamptz NOT NULL,origin_digest text NOT NULL UNIQUE CHECK(origin_digest~'^[0-9a-f]{64}$'),
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_b2_start_witness_v4(target,due),
 CHECK(cardinality(item_hashes)=5 AND cardinality(payload_hashes)=5 AND cardinality(payload_lengths)=5 AND cardinality(pixel_hashes)=4),
 CHECK(loaded_at<origin_until AND origin_until<=least(due,deployment_until,free_until,billing_until) AND greatest(deployment_until,free_until,billing_until)<=loaded_at+interval '5 minutes')
);

CREATE FUNCTION publication_f6.regeneration_b2_wire_sha_v4(s publication_f6.regeneration_scope_v4,k integer) RETURNS text
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT CASE WHEN k BETWEEN 0 AND 4 THEN encode(sha256(convert_to(replace(jsonb_build_array('catruler-derivative-regeneration-wire-v4',4,s.new_recipe_sha,s.occurrence::text,s.plan_hash,k,publication_f6.regeneration_item_sha_b1_v4(s,k),s.old_prompt_sha[k+1],s.account,
 CASE WHEN k=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,CASE WHEN k=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,CASE WHEN k=0 THEN NULL ELSE s.new_seeds[k] END,'POST','https://api.cloudflare.com')::text,', ',','),'UTF8')),'hex') END
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_attempt_binding_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,t publication_f6.regeneration_b2_prepare_attempt_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_b2_protocol_binding_v4(s,p) AND t.protocol_id=p.protocol_id AND (t.target,t.due,t.scope_id,t.scope_digest,t.claim_owner,t.claim_at,t.claim_lease,t.claim_deployment_until,t.quota_day,t.quota_used,t.worker)=(s.target,s.due,s.scope_id,s.scope_digest,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used,w.worker)
 AND (w.target,w.due,w.scope_id,w.scope_digest,w.new_recipe_sha,w.source_recipe_sha,w.epoch,w.group_id,w.account)=(s.target,s.due,s.scope_id,s.scope_digest,s.new_recipe_sha,s.source_recipe_sha,s.epoch,s.group_id,s.account)
 AND t.attempt_until=publication_f6.regeneration_bound_b1_v4(t.attempted_at,t.deployment_until,t.free_until,t.billing_until,least(w.lease_until,s.due,s.deadline))
 AND s.prepare_at<=t.attempted_at AND w.claimed_at<=t.attempted_at
 AND t.start_pid<>t.creator_pid AND t.creator_xid::numeric>t.start_xid::numeric AND t.creator_xid::numeric-t.start_xid::numeric<2147483648 AND t.start_backend_start<=t.attempted_at
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_start_identity_v4(t publication_f6.regeneration_b2_prepare_attempt_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT session_user='catruler_queue_worker' AND publication_f6.reuse_fixture_v2() AND current_setting('transaction_isolation')='read committed'
 AND t.start_pid=pg_backend_pid() AND t.start_xid=pg_current_xact_id_if_assigned()::text
 AND EXISTS(SELECT FROM pg_stat_activity a WHERE a.pid=pg_backend_pid() AND a.datname=current_database() AND a.usename=session_user AND a.backend_start=t.start_backend_start)
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_start_binding_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,t publication_f6.regeneration_b2_prepare_attempt_v4,z publication_f6.regeneration_b2_start_witness_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_b2_attempt_binding_v4(s,w,p,t)
 AND z.protocol_id=p.protocol_id AND (z.target,z.due,z.attempt_id,z.scope_id,z.scope_digest,z.claim_owner,z.new_recipe_sha,z.start_pid,z.start_xid,z.start_backend_start,z.worker)=(s.target,s.due,t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,s.new_recipe_sha,t.start_pid,t.start_xid,t.start_backend_start,t.worker)
 AND t.attempted_at<=z.started_at AND z.start_until=publication_f6.regeneration_bound_b1_v4(z.started_at,z.deployment_until,z.free_until,z.billing_until,t.attempt_until)
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_prefix_bound_v4(z publication_f6.regeneration_b2_start_witness_v4,k integer) RETURNS timestamptz
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT CASE WHEN k=0 THEN z.start_until WHEN k BETWEEN 1 AND 5 THEN (SELECT x.result_until FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal,x.status)=(z.target,z.due,k-1,'ready')) END
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_reservation_binding_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,t publication_f6.regeneration_b2_prepare_attempt_v4,z publication_f6.regeneration_b2_start_witness_v4,r publication_f6.regeneration_b2_reservation_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT (r.target,r.due,r.start_id,r.attempt_id,r.protocol_id,r.scope_id,r.scope_digest,r.claim_owner,r.item_hash,r.profile_hash,r.prompt_sha,r.account,r.route,r.model,r.worker)=(s.target,s.due,z.start_id,t.attempt_id,p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,publication_f6.regeneration_item_sha_b1_v4(s,r.ordinal),publication_f6.regeneration_caption_profile_b1_v4(s),s.old_prompt_sha[r.ordinal+1],s.account,CASE WHEN r.ordinal=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,CASE WHEN r.ordinal=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,w.worker)
 AND r.seed IS NOT DISTINCT FROM CASE WHEN r.ordinal=0 THEN NULL ELSE s.new_seeds[r.ordinal]::integer END
 AND z.started_at<=r.reserved_at AND r.reserve_xid<>z.start_xid AND r.valid_until=publication_f6.regeneration_bound_b1_v4(r.reserved_at,r.deployment_until,r.free_until,r.billing_until,publication_f6.regeneration_b2_prefix_bound_v4(z,r.ordinal))
 AND r.utc_day=(r.reserved_at AT TIME ZONE 'UTC')::date
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_wire_binding_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,t publication_f6.regeneration_b2_prepare_attempt_v4,z publication_f6.regeneration_b2_start_witness_v4,r publication_f6.regeneration_b2_reservation_v4,f publication_f6.regeneration_b2_wire_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_b2_reservation_binding_v4(s,w,p,t,z,r)
 AND (f.target,f.due,f.ordinal,f.reservation_id,f.start_id,f.attempt_id,f.protocol_id,f.scope_id,f.scope_digest,f.claim_owner,f.item_hash,f.profile_hash,f.request_sha,f.status,f.worker)=(s.target,s.due,r.ordinal,r.reservation_id,z.start_id,t.attempt_id,p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,r.item_hash,r.profile_hash,publication_f6.regeneration_b2_wire_sha_v4(s,r.ordinal),'possible_wire',w.worker)
 AND r.reserved_at<=f.fenced_at AND f.wire_xid<>r.reserve_xid AND f.wire_xid<>z.start_xid AND f.fence_until=publication_f6.regeneration_bound_b1_v4(f.fenced_at,f.deployment_until,f.free_until,f.billing_until,r.valid_until)
 AND (f.fenced_at AT TIME ZONE 'UTC')::date=r.utc_day
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_result_binding_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,t publication_f6.regeneration_b2_prepare_attempt_v4,z publication_f6.regeneration_b2_start_witness_v4,r publication_f6.regeneration_b2_reservation_v4,f publication_f6.regeneration_b2_wire_v4,b publication_f6.regeneration_b2_result_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_b2_wire_binding_v4(s,w,p,t,z,r,f)
 AND (b.target,b.due,b.ordinal,b.fence_id,b.reservation_id,b.start_id,b.attempt_id,b.protocol_id,b.scope_id,b.scope_digest,b.claim_owner,b.item_hash,b.request_sha,b.worker)=(s.target,s.due,r.ordinal,f.fence_id,r.reservation_id,z.start_id,t.attempt_id,p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,r.item_hash,f.request_sha,w.worker)
 AND f.fenced_at<=b.stored_at AND b.store_xid<>f.wire_xid AND b.store_xid<>r.reserve_xid AND b.store_xid<>z.start_xid AND b.result_until=publication_f6.regeneration_bound_b1_v4(b.stored_at,b.deployment_until,b.free_until,b.billing_until,f.fence_until)
 AND (b.stored_at AT TIME ZONE 'UTC')::date=r.utc_day AND b.mock_handler_entered
 AND ((b.status='ready' AND b.http_status BETWEEN 200 AND 299 AND b.payload_sha IS NOT NULL AND b.payload_sha~'^[0-9a-f]{64}$' AND b.payload_length BETWEEN 1 AND 1048576 AND ((r.ordinal=0 AND b.pixel_sha IS NULL) OR (r.ordinal>0 AND b.pixel_sha IS NOT NULL AND b.pixel_sha~'^[0-9a-f]{64}$'))) OR (b.status='free_cap_exhausted' AND b.http_status=429 AND b.payload_sha IS NULL AND b.payload_length IS NULL AND b.pixel_sha IS NULL))
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_origin_digest_v4(o publication_f6.regeneration_generated_origin_v4) RETURNS text
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT encode(sha256(convert_to(jsonb_build_array('regeneration-generated-origin-b2-v4',o.origin_id,o.target,extract(epoch FROM o.due),o.protocol_id,o.scope_id,o.scope_digest,o.claim_owner,o.attempt_id,o.start_id,o.plan_hash,o.occurrence,o.source_recipe_sha,o.new_recipe_sha,o.item_hashes,o.payload_hashes,o.payload_lengths,o.pixel_hashes,extract(epoch FROM o.loaded_at),o.load_xid,o.load_pid,extract(epoch FROM o.load_backend_start),extract(epoch FROM o.deployment_until),extract(epoch FROM o.free_until),extract(epoch FROM o.billing_until),extract(epoch FROM o.origin_until))::text,'UTF8')),'hex')
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_origin_binding_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,t publication_f6.regeneration_b2_prepare_attempt_v4,z publication_f6.regeneration_b2_start_witness_v4,o publication_f6.regeneration_generated_origin_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_b2_start_binding_v4(s,w,p,t,z)
 AND (o.target,o.due,o.protocol_id,o.scope_id,o.scope_digest,o.claim_owner,o.attempt_id,o.start_id,o.plan_hash,o.occurrence,o.source_recipe_sha,o.new_recipe_sha,o.worker)=(s.target,s.due,p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,t.attempt_id,z.start_id,s.plan_hash,s.occurrence,s.source_recipe_sha,s.new_recipe_sha,w.worker)
 AND o.origin_until=publication_f6.regeneration_bound_b1_v4(o.loaded_at,o.deployment_until,o.free_until,o.billing_until,publication_f6.regeneration_b2_prefix_bound_v4(z,5))
 AND (SELECT count(*) FROM publication_f6.regeneration_b2_result_v4 b WHERE (b.target,b.due)=(s.target,s.due) AND b.status='ready' AND b.stored_at<=o.loaded_at AND b.item_hash=o.item_hashes[b.ordinal+1] AND b.payload_sha=o.payload_hashes[b.ordinal+1] AND b.payload_length=o.payload_lengths[b.ordinal+1] AND (b.ordinal=0 OR b.pixel_sha=o.pixel_hashes[b.ordinal]))=5
 AND (SELECT count(DISTINCT px) FROM unnest(o.pixel_hashes) px WHERE px~'^[0-9a-f]{64}$')=4
 AND (SELECT count(DISTINCT h) FROM unnest(o.payload_hashes) WITH ORDINALITY AS x(h,k) WHERE k>1 AND h~'^[0-9a-f]{64}$')=4
 AND o.origin_digest=publication_f6.regeneration_b2_origin_digest_v4(o)
$f$;
CREATE FUNCTION publication_f6.regeneration_b2_origin_identity_v4(o publication_f6.regeneration_generated_origin_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT session_user='catruler_queue_worker' AND publication_f6.reuse_fixture_v2() AND current_setting('transaction_isolation')='read committed'
 AND o.load_pid=pg_backend_pid() AND o.load_xid=pg_current_xact_id_if_assigned()::text
 AND EXISTS(SELECT FROM pg_stat_activity a WHERE a.pid=pg_backend_pid() AND a.datname=current_database() AND a.usename=session_user AND a.backend_start=o.load_backend_start)
$f$;
-- Exact recognized appointment/witness identity for safe state-only expiry no-op;
-- all active operations separately require full current source/child census.
CREATE FUNCTION publication_f6.regeneration_b2_appointment_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,t publication_f6.regeneration_b2_prepare_attempt_v4,z publication_f6.regeneration_b2_start_witness_v4,o publication_f6.regeneration_generated_origin_v4,p_ready boolean) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_b2_start_binding_v4(s,w,p,t,z) AND EXISTS(
 SELECT FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
 JOIN publication_f6.expiry_scope e USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy i USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.derivative_admission_v2 d USING(target,due)
 WHERE (a.target,a.due)=(s.target,s.due) AND d.mode='regenerate'
 AND (e.occurrence,e.plan_hash,e.epoch,e.prepare_at,e.deadline)=(s.occurrence,s.plan_hash,s.epoch,s.prepare_at,s.deadline)
 AND (i.policy_version,i.source_sha,i.source_tree,i.installed_oci)=(d.policy_version,d.source_sha,d.source_tree,d.installed_oci)
 AND r.enabled AND r.plan_hash=s.plan_hash AND a.predecessor=d.predecessor AND (a.prepare_at,a.deadline)=(s.prepare_at,s.deadline)
 AND (a.owner,a.epoch,a.wall_group_id,a.prep_attempts)=(w.claim_owner,w.epoch,w.group_id,1)
 AND a.prepare_started AND NOT a.dispatch_started AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.post_id IS NULL AND a.accepted_at IS NULL
 AND ((NOT p_ready AND a.state='preparing' AND a.lease_until=w.lease_until AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL)
 OR (p_ready AND a.state='ready' AND a.lease_until IS NULL AND o.origin_id IS NOT NULL AND publication_f6.regeneration_b2_origin_binding_v4(s,w,p,t,z,o)
 AND a.caption IS NOT NULL AND encode(sha256(convert_to(a.caption,'UTF8')),'hex')=o.payload_hashes[1] AND octet_length(convert_to(a.caption,'UTF8'))=o.payload_lengths[1]
 AND a.frame_hashes=o.payload_hashes[2:5] AND cardinality(a.frames)=4 AND (SELECT count(*) FROM generate_series(1,4) k WHERE encode(sha256(a.frames[k]),'hex')=o.payload_hashes[k+1] AND octet_length(a.frames[k])=o.payload_lengths[k+1])=4)))
$f$;

-- Bounded exact destination prefix and per-stage lifecycle census. Every ready
-- item must have its unique committed reservation, possible_wire and result.
CREATE FUNCTION publication_f6.regeneration_b2_shape_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,t publication_f6.regeneration_b2_prepare_attempt_v4,z publication_f6.regeneration_b2_start_witness_v4,p_prefix integer,p_phase text,p_ready boolean) RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $f$
DECLARE k integer;g publication_f6.generation_item%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;r0 publication_f6.regeneration_b2_reservation_v4%ROWTYPE;b0 publication_f6.regeneration_b2_result_v4%ROWTYPE;c publication_f6.caption_attempt%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;wanted text;has_res boolean;has_wire boolean;has_result boolean;
BEGIN
 IF p_prefix IS NULL OR p_prefix NOT BETWEEN 0 AND 5 OR p_phase IS NULL OR p_phase NOT IN('planned','reserved','fenced','exhausted') OR p_ready IS NULL OR (p_prefix=5 AND p_phase<>'planned') OR (p_ready AND p_prefix<>5) THEN RETURN false;END IF;
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 IF publication_f6.regeneration_source_current_v4(s) IS DISTINCT FROM true OR publication_f6.regeneration_b2_appointment_v4(s,w,p,t,z,o,p_ready) IS DISTINCT FROM true THEN RETURN false;END IF;
 IF (SELECT count(*) FROM publication_f6.generation_item x WHERE (x.target,x.due)=(s.target,s.due))<>5 THEN RETURN false;END IF;
 IF (SELECT count(DISTINCT x.pixel_sha) FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due)=(s.target,s.due) AND x.ordinal>0 AND x.status='ready')<>greatest(p_prefix-1,0) THEN RETURN false;END IF;

 FOR k IN 0..4 LOOP
  SELECT * INTO g FROM publication_f6.generation_item x WHERE (x.target,x.due,x.ordinal)=(s.target,s.due,k);
  SELECT * INTO r FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due,x.ordinal)=(s.target,s.due,k);
  SELECT * INTO f FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due,x.ordinal)=(s.target,s.due,k);
  SELECT * INTO b FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal)=(s.target,s.due,k);
  IF k=0 THEN r0=r;b0=b;END IF;
  wanted=CASE WHEN k<p_prefix THEN 'ready' WHEN k=p_prefix AND p_phase='exhausted' THEN 'free_cap_exhausted' WHEN k=p_prefix AND p_phase IN('reserved','fenced') THEN 'reserved' ELSE 'planned' END;
  has_res=(wanted<>'planned');has_wire=(wanted IN('ready','free_cap_exhausted') OR (k=p_prefix AND p_phase='fenced'));has_result=(wanted IN('ready','free_cap_exhausted'));
  IF (g.target,g.due,g.ordinal,g.recipe_hash,g.account,g.prompt,g.route,g.model,g.seed,g.status) IS DISTINCT FROM (s.target,s.due,k::smallint,publication_f6.regeneration_item_sha_b1_v4(s,k),s.account,s.old_prompts[k+1],CASE WHEN k=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,CASE WHEN k=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,CASE WHEN k=0 THEN NULL ELSE s.new_seeds[k]::integer END,wanted) THEN RETURN false;END IF;
  IF (r.reservation_id IS NOT NULL) IS DISTINCT FROM has_res OR (f.fence_id IS NOT NULL) IS DISTINCT FROM has_wire OR (b.result_id IS NOT NULL) IS DISTINCT FROM has_result THEN RETURN false;END IF;
  IF has_res THEN
   IF publication_f6.regeneration_b2_reservation_binding_v4(s,w,p,t,z,r) IS DISTINCT FROM true OR (g.reserved_owner,g.reserved_at,g.utc_day) IS DISTINCT FROM (w.claim_owner,r.reserved_at,r.utc_day) THEN RETURN false;END IF;
  ELSIF g.reserved_owner IS NOT NULL OR g.reserved_at IS NOT NULL OR g.utc_day IS NOT NULL THEN RETURN false;END IF;
  IF has_wire AND publication_f6.regeneration_b2_wire_binding_v4(s,w,p,t,z,r,f) IS DISTINCT FROM true THEN RETURN false;END IF;
  IF has_result AND (publication_f6.regeneration_b2_result_binding_v4(s,w,p,t,z,r,f,b) IS DISTINCT FROM true OR b.status<>wanted) THEN RETURN false;END IF;
  IF wanted='ready' THEN
   IF g.payload IS NULL OR g.payload_hash IS DISTINCT FROM b.payload_sha OR encode(sha256(g.payload),'hex') IS DISTINCT FROM b.payload_sha OR octet_length(g.payload) IS DISTINCT FROM b.payload_length THEN RETURN false;END IF;
  ELSIF g.payload IS NOT NULL OR g.payload_hash IS NOT NULL THEN RETURN false;END IF;
 END LOOP;
 SELECT * INTO c FROM publication_f6.caption_attempt x WHERE (x.target,x.due,x.rank)=(s.target,s.due,0);
 IF p_prefix=0 AND p_phase='planned' THEN
  IF EXISTS(SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(s.target,s.due)) THEN RETURN false;END IF;
 ELSE
  IF (SELECT count(*) FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(s.target,s.due))<>1
  OR (c.target,c.due,c.ordinal,c.rank,c.profile_hash,c.recipe_hash,c.route,c.provider,c.account_ref,c.model,c.owner,c.reserved_at,c.valid_until,c.atomic_rank0) IS DISTINCT FROM (s.target,s.due,0::smallint,0::smallint,r0.profile_hash,r0.item_hash,'cf_glm_flash','cloudflare',s.account,'@cf/zai-org/glm-4.7-flash',w.claim_owner,r0.reserved_at,r0.valid_until,true) THEN RETURN false;END IF;
  IF p_prefix>0 THEN
   IF (c.state,c.finished_at,c.stage,c.reason,c.handler_entered,c.http_status) IS DISTINCT FROM ('winner',b0.stored_at,'response','caption_accepted',true,b0.http_status) THEN RETURN false;END IF;
  ELSIF p_phase='exhausted' THEN
   IF (c.state,c.finished_at,c.stage,c.reason,c.handler_entered,c.http_status) IS DISTINCT FROM ('pool_exhausted',b0.stored_at,'response','free_cap_exhausted',true,b0.http_status) THEN RETURN false;END IF;
  ELSIF c.state<>'reserved' OR c.finished_at IS NOT NULL OR c.stage IS NOT NULL OR c.reason IS NOT NULL OR c.handler_entered IS NOT NULL OR c.http_status IS NOT NULL THEN RETURN false;END IF;
 END IF;
 RETURN (SELECT array_agg(x.kind ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(s.target,s.due))=CASE WHEN p_ready THEN ARRAY['scheduled','preparing','prepare_started','ready'] ELSE ARRAY['scheduled','preparing','prepare_started'] END
 AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(s.target,s.due,w.claimed_at,'preparing'))
 AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(s.target,s.due,z.started_at,'prepare_started'))
 AND (NOT p_ready OR EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.kind)=(s.target,s.due,'ready') AND o.loaded_at<=x.at AND x.at<o.origin_until))
 AND NOT EXISTS(SELECT FROM publication_f6.appointment x WHERE (x.target,x.predecessor)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.retired_control x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM catruler_admin_prep.grant_v1 x WHERE (x.target,x.due)=(s.target,s.due));
END $f$;

-- Exact lock order inherited R4A metadata; destination children sorted, no raw source bytes.
CREATE FUNCTION publication_f6.regeneration_b2_lock_v4(p_target text,p_due timestamptz) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
BEGIN
 IF publication_f6.regeneration_lock_v4(p_target,p_due) IS NULL THEN RETURN false;END IF;
 PERFORM x.ordinal FROM publication_f6.generation_item x WHERE (x.target,x.due)=(p_target,p_due) ORDER BY x.ordinal FOR UPDATE NOWAIT;
 PERFORM x.rank FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(p_target,p_due) ORDER BY x.rank FOR UPDATE NOWAIT;
 RETURN true;
END $f$;
-- Private append-only evidence, worker direct table access remains denied.
CREATE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='B2 private witness immutable';END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR session_user<>'catruler_queue_worker' OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user) THEN RAISE insufficient_privilege USING MESSAGE='B2 exact fixture worker routine only';END IF;
 IF TG_TABLE_NAME='regeneration_generated_origin_v4' THEN NEW.origin_digest=publication_f6.regeneration_b2_origin_digest_v4(NEW);END IF;
 RETURN NEW;
END $f$;
CREATE TRIGGER regeneration_b2_attempt_immutable_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_b2_prepare_attempt_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_attempt_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_b2_prepare_attempt_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_start_immutable_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_b2_start_witness_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_start_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_b2_start_witness_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_reservation_immutable_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_b2_reservation_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_reservation_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_b2_reservation_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_wire_immutable_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_b2_wire_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_wire_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_b2_wire_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_result_immutable_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_b2_result_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_result_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_b2_result_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_origin_immutable_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_generated_origin_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
CREATE TRIGGER regeneration_b2_origin_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_generated_origin_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_b2_immutable_guard_v4();
-- Actual deferred evaluation validates final state, then fresh actual DB clock/day.
CREATE FUNCTION publication_f6.regeneration_b2_final_v4() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;prefix integer;phase text;ready boolean:=false;until_at timestamptz;written_xid text;need_day date;
BEGIN
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 IF TG_TABLE_NAME='regeneration_b2_start_witness_v4' THEN
  prefix=0;phase='planned';until_at=z.start_until;written_xid=z.start_xid;
  IF publication_f6.regeneration_b2_start_identity_v4(t) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 deferred stage HOLD';END IF;
 ELSIF TG_TABLE_NAME='regeneration_generated_origin_v4' THEN
  SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
  prefix=5;phase='planned';ready=true;until_at=o.origin_until;written_xid=o.load_xid;
  IF publication_f6.regeneration_b2_origin_identity_v4(o) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 deferred stage HOLD';END IF;
 ELSE
  SELECT * INTO r FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due,x.ordinal)=(NEW.target,NEW.due,NEW.ordinal);
  need_day=r.utc_day;
  IF TG_TABLE_NAME='regeneration_b2_reservation_v4' THEN prefix=r.ordinal;phase='reserved';until_at=r.valid_until;written_xid=r.reserve_xid;
  ELSIF TG_TABLE_NAME='regeneration_b2_wire_v4' THEN
   SELECT * INTO f FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due,x.ordinal)=(NEW.target,NEW.due,NEW.ordinal);
   prefix=f.ordinal;phase='fenced';until_at=f.fence_until;written_xid=f.wire_xid;
  ELSIF TG_TABLE_NAME='regeneration_b2_result_v4' THEN
   SELECT * INTO b FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal)=(NEW.target,NEW.due,NEW.ordinal);
   prefix=CASE WHEN b.status='ready' THEN b.ordinal+1 ELSE b.ordinal END;phase=CASE WHEN b.status='ready' THEN 'planned' ELSE 'exhausted' END;until_at=b.result_until;written_xid=b.store_xid;
  ELSE RAISE check_violation USING MESSAGE='B2 unknown deferred stage';END IF;
 END IF;
 IF session_user<>'catruler_queue_worker' OR until_at IS NULL OR written_xid IS DISTINCT FROM pg_current_xact_id()::text OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,prefix,phase,ready) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 deferred stage HOLD';END IF;
 IF clock_timestamp()>=until_at OR (need_day IS NOT NULL AND (clock_timestamp() AT TIME ZONE 'UTC')::date<>need_day) THEN RAISE check_violation USING MESSAGE='B2 deferred stage HOLD';END IF;
 RETURN NULL;
END $f$;
CREATE CONSTRAINT TRIGGER regeneration_b2_start_final_v4 AFTER INSERT ON publication_f6.regeneration_b2_start_witness_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_b2_reservation_final_v4 AFTER INSERT ON publication_f6.regeneration_b2_reservation_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_b2_wire_final_v4 AFTER INSERT ON publication_f6.regeneration_b2_wire_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_b2_result_final_v4 AFTER INSERT ON publication_f6.regeneration_b2_result_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_b2_origin_final_v4 AFTER INSERT ON publication_f6.regeneration_generated_origin_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_b2_final_v4();
-- Read-only scope phase and actual database time; no prompt/nonce or mint.
CREATE FUNCTION publication_f6.report_regeneration_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text)
RETURNS TABLE(stage text,prefix integer,within_window boolean,observed_at timestamptz,current_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;k integer;phase text;bound timestamptz;n timestamptz;fate text;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true THEN RETURN;END IF;
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF w.claim_owner IS NULL AND t.attempt_id IS NULL AND z.start_id IS NULL AND o.origin_id IS NULL AND publication_f6.regeneration_pending_v4(s) IS TRUE THEN
  n=clock_timestamp();RETURN QUERY SELECT 'pending'::text,0,n<s.due,n,s.due;RETURN;
 END IF;
 IF w.claim_owner IS NOT NULL AND z.start_id IS NULL AND o.origin_id IS NULL AND publication_f6.regeneration_claim_shape_v4(s,w) IS TRUE THEN
  n=clock_timestamp();
  IF t.attempt_id IS NULL THEN RETURN QUERY SELECT 'claimed'::text,0,n<w.lease_until,n,w.lease_until;
  ELSIF publication_f6.regeneration_b2_attempt_binding_v4(s,w,p,t) IS TRUE THEN RETURN QUERY SELECT 'attempt_db_only'::text,0,n<t.attempt_until,n,t.attempt_until;END IF;RETURN;
 END IF;
 IF w.claim_owner IS NULL OR t.attempt_id IS NULL OR z.start_id IS NULL THEN RETURN;END IF;
 IF o.origin_id IS NOT NULL THEN
  IF publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,5,'planned',true) IS TRUE THEN n=clock_timestamp();RETURN QUERY SELECT 'ready'::text,5,n<s.deadline,n,s.deadline;END IF;RETURN;
 END IF;
 SELECT count(*) INTO k FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.status)=(p_target,p_due,'ready');
 IF k NOT BETWEEN 0 AND 5 THEN RETURN;END IF;
 SELECT * INTO r FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,k);
 SELECT * INTO f FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,k);
 SELECT * INTO b FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,k);
 IF b.result_id IS NOT NULL THEN phase='exhausted';bound=b.result_until;fate='free_cap_exhausted';
 ELSIF f.fence_id IS NOT NULL THEN phase='fenced';bound=f.fence_until;fate='possible_wire';
 ELSIF r.reservation_id IS NOT NULL THEN phase='reserved';bound=r.valid_until;fate='reserved';
 ELSE phase='planned';bound=publication_f6.regeneration_b2_prefix_bound_v4(z,k);fate=CASE WHEN k=5 THEN 'all_stored' ELSE 'planned' END;END IF;
 IF bound IS NULL OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,k,phase,false) IS DISTINCT FROM true THEN RETURN;END IF;
 n=clock_timestamp();RETURN QUERY SELECT fate,k,n<bound AND (r.utc_day IS NULL OR (n AT TIME ZONE 'UTC')::date=r.utc_day) AND phase<>'exhausted',n,bound;
END $f$;
-- Fresh B2 specific claim admission. R4A ordinary debit/witness remains exact.
CREATE FUNCTION publication_f6.claim_regeneration_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_deployment_until timestamptz)
RETURNS TABLE(result text,claim_owner uuid,claimed_at timestamptz,lease_until timestamptz,deployment_until timestamptz,quota_day date,quota_used integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_pending_v4(s) IS DISTINCT FROM true THEN RETURN;END IF;
 RETURN QUERY SELECT * FROM publication_f6.claim_regeneration_r4a_v4(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_current_deployment_until);
END $f$;
-- Unique separately committed durable attempt, no row locks or old material before creator.
CREATE FUNCTION publication_f6.begin_regeneration_prepare_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_start_pid integer,p_start_xid text,p_start_backend_start timestamptz) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL;END IF;

 n=clock_timestamp();xid=pg_current_xact_id()::text;
 IF p_start_pid IS NULL OR p_start_pid<=0 OR p_start_pid=pg_backend_pid() OR p_start_xid IS NULL OR p_start_xid !~ '^[1-9][0-9]{0,19}$' OR p_start_backend_start IS NULL OR NOT isfinite(p_start_backend_start) OR p_start_backend_start>n THEN RETURN NULL;END IF;
 IF p_start_xid::numeric>=xid::numeric OR xid::numeric-p_start_xid::numeric>=2147483648 THEN RETURN NULL;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);

 IF t.attempt_id IS NOT NULL OR z.start_id IS NOT NULL OR o.origin_id IS NOT NULL OR w.claim_xid=xid OR publication_f6.regeneration_claim_shape_v4(s,w) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,least(w.lease_until,s.due,s.deadline));
 IF bound IS NULL OR n<s.prepare_at OR n<w.claimed_at THEN RETURN NULL;END IF;
 nonce=gen_random_uuid();
 INSERT INTO publication_f6.regeneration_b2_prepare_attempt_v4(target,due,attempt_id,protocol_id,scope_id,scope_digest,claim_owner,claim_at,claim_lease,claim_deployment_until,quota_day,quota_used,worker,start_pid,start_xid,start_backend_start,creator_pid,creator_xid,nonce_sha,attempted_at,deployment_until,free_until,billing_until,attempt_until)
 VALUES(s.target,s.due,gen_random_uuid(),p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used,session_user,p_start_pid,p_start_xid,p_start_backend_start,pg_backend_pid(),xid,encode(sha256(uuid_send(nonce)),'hex'),n,p_deployment_until,p_free_until,p_billing_until,bound) ON CONFLICT DO NOTHING;
 IF NOT FOUND THEN RETURN NULL;END IF;
 IF clock_timestamp()>=bound THEN RAISE check_violation USING MESSAGE='B2 attempt boundary moved';END IF;
 RETURN nonce;
END $f$;

-- Exact reserved original xid, known attempt ACK; private bounded recipe load.
CREATE FUNCTION publication_f6.start_regeneration_prepare_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid) RETURNS TABLE(start_id uuid,account text,old_slot text,prompts text[],prompt_sha text[],new_seeds bigint[],new_recipe_sha text,source_recipe_sha text,item_hashes text[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN;END IF;
 IF publication_f6.regeneration_b2_lock_v4(p_target,p_due) IS DISTINCT FROM true THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);

 IF  t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NOT NULL OR o.origin_id IS NOT NULL
 OR publication_f6.regeneration_b2_attempt_binding_v4(s,w,p,t) IS DISTINCT FROM true OR publication_f6.regeneration_b2_start_identity_v4(t) IS DISTINCT FROM true OR publication_f6.regeneration_claim_shape_v4(s,w) IS DISTINCT FROM true THEN RETURN;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,t.attempt_until);IF bound IS NULL THEN RETURN;END IF;
 INSERT INTO publication_f6.regeneration_b2_start_witness_v4(target,due,start_id,attempt_id,protocol_id,scope_id,scope_digest,claim_owner,new_recipe_sha,start_pid,start_xid,start_backend_start,worker,started_at,deployment_until,free_until,billing_until,start_until)
 VALUES(s.target,s.due,gen_random_uuid(),t.attempt_id,p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,s.new_recipe_sha,t.start_pid,t.start_xid,t.start_backend_start,session_user,n,p_deployment_until,p_free_until,p_billing_until,bound) RETURNING * INTO z;
 UPDATE publication_f6.appointment x SET prepare_started=true WHERE (x.target,x.due,x.state,x.prepare_started)=(s.target,s.due,'preparing',false);
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='B2 start exact CAS';END IF;
 INSERT INTO publication_f6.generation_item(target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
 SELECT s.target,s.due,k::smallint,publication_f6.regeneration_item_sha_b1_v4(s,k),s.account,s.old_prompts[k+1],CASE WHEN k=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,CASE WHEN k=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,CASE WHEN k=0 THEN NULL ELSE s.new_seeds[k]::integer END FROM generate_series(0,4) k;
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>5 THEN RAISE check_violation USING MESSAGE='B2 exact planned rows';END IF;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(s.target,s.due,n,'prepare_started');
 IF publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,0,'planned',false) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 final start HOLD';END IF;
 IF clock_timestamp()>=bound THEN RAISE check_violation USING MESSAGE='B2 final start HOLD';END IF;
 RETURN QUERY SELECT z.start_id,s.account,s.old_slot,s.old_prompts,s.old_prompt_sha,s.new_seeds,s.new_recipe_sha,s.source_recipe_sha,ARRAY(SELECT publication_f6.regeneration_item_sha_b1_v4(s,k) FROM generate_series(0,4) k ORDER BY k);
END $f$;

-- Actual per ordinal reservation with exact prior immutable stored prefix.
CREATE FUNCTION publication_f6.reserve_regeneration_item_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid,p_start_id uuid,p_ordinal integer) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL;END IF;
 IF p_ordinal IS NULL OR p_ordinal NOT BETWEEN 0 AND 4 THEN RETURN NULL;END IF;
 IF publication_f6.regeneration_b2_lock_v4(p_target,p_due) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);
 SELECT * INTO f FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);
 SELECT * INTO b FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);

 IF  t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NULL OR z.start_id IS DISTINCT FROM p_start_id OR z.start_xid=pg_current_xact_id()::text OR o.origin_id IS NOT NULL OR r.reservation_id IS NOT NULL OR f.fence_id IS NOT NULL OR b.result_id IS NOT NULL OR (p_ordinal>0 AND NOT EXISTS(SELECT FROM publication_f6.regeneration_b2_result_v4 prev WHERE (prev.target,prev.due,prev.ordinal,prev.status)=(s.target,s.due,p_ordinal-1,'ready') AND prev.store_xid<>pg_current_xact_id()::text)) OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,p_ordinal,'planned',false) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,publication_f6.regeneration_b2_prefix_bound_v4(z,p_ordinal));IF bound IS NULL THEN RETURN NULL;END IF;
 nonce=gen_random_uuid();
 INSERT INTO publication_f6.regeneration_b2_reservation_v4(target,due,ordinal,reservation_id,start_id,attempt_id,protocol_id,scope_id,scope_digest,claim_owner,item_hash,profile_hash,prompt_sha,account,route,model,seed,reservation_nonce_sha,reserved_at,utc_day,worker,reserve_xid,deployment_until,free_until,billing_until,valid_until)
 VALUES(s.target,s.due,p_ordinal,gen_random_uuid(),z.start_id,t.attempt_id,p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,publication_f6.regeneration_item_sha_b1_v4(s,p_ordinal),publication_f6.regeneration_caption_profile_b1_v4(s),s.old_prompt_sha[p_ordinal+1],s.account,CASE WHEN p_ordinal=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,CASE WHEN p_ordinal=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,CASE WHEN p_ordinal=0 THEN NULL ELSE s.new_seeds[p_ordinal]::integer END,encode(sha256(uuid_send(nonce)),'hex'),n,(n AT TIME ZONE 'UTC')::date,session_user,pg_current_xact_id()::text,p_deployment_until,p_free_until,p_billing_until,bound) RETURNING * INTO r;
 UPDATE publication_f6.generation_item i SET status='reserved',reserved_at=n,utc_day=r.utc_day,reserved_owner=w.claim_owner WHERE (i.target,i.due,i.ordinal,i.status)=(s.target,s.due,p_ordinal,'planned');
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='B2 reservation exact CAS';END IF;
 IF p_ordinal=0 THEN
 INSERT INTO publication_f6.caption_attempt(target,due,rank,profile_hash,recipe_hash,route,provider,account_ref,model,owner,reserved_at,valid_until,state,atomic_rank0)
 VALUES(s.target,s.due,0,r.profile_hash,r.item_hash,r.route,'cloudflare',r.account,r.model,w.claim_owner,n,bound,'reserved',true);END IF;
 IF publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,p_ordinal,'reserved',false) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 final reservation HOLD';END IF;
 IF clock_timestamp()>=bound OR (clock_timestamp() AT TIME ZONE 'UTC')::date<>r.utc_day THEN RAISE check_violation USING MESSAGE='B2 final reservation HOLD';END IF;
 RETURN nonce;
END $f$;

-- Unique possible-wire commitment, not actual mock handler or provider receipt.
CREATE FUNCTION publication_f6.fence_regeneration_wire_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid,p_start_id uuid,p_reservation_nonce uuid,p_ordinal integer) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL;END IF;
 IF p_ordinal IS NULL OR p_ordinal NOT BETWEEN 0 AND 4 THEN RETURN NULL;END IF;
 IF publication_f6.regeneration_b2_lock_v4(p_target,p_due) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);
 SELECT * INTO f FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);
 SELECT * INTO b FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);

 IF  t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NULL OR z.start_id IS DISTINCT FROM p_start_id OR o.origin_id IS NOT NULL OR  r.reservation_id IS NULL OR p_reservation_nonce IS NULL OR r.reservation_nonce_sha<>encode(sha256(uuid_send(p_reservation_nonce)),'hex') OR r.reserve_xid=pg_current_xact_id()::text OR f.fence_id IS NOT NULL OR b.result_id IS NOT NULL OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,p_ordinal,'reserved',false) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,r.valid_until);IF bound IS NULL OR (n AT TIME ZONE 'UTC')::date<>r.utc_day THEN RETURN NULL;END IF;
 INSERT INTO publication_f6.regeneration_b2_wire_v4(target,due,ordinal,fence_id,reservation_id,start_id,attempt_id,protocol_id,scope_id,scope_digest,claim_owner,item_hash,profile_hash,request_sha,status,worker,wire_xid,fenced_at,deployment_until,free_until,billing_until,fence_until)
 VALUES(s.target,s.due,p_ordinal,gen_random_uuid(),r.reservation_id,z.start_id,t.attempt_id,p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,r.item_hash,r.profile_hash,publication_f6.regeneration_b2_wire_sha_v4(s,p_ordinal),'possible_wire',session_user,pg_current_xact_id()::text,n,p_deployment_until,p_free_until,p_billing_until,bound) RETURNING * INTO f;
 IF publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,p_ordinal,'fenced',false) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 final wire fence HOLD';END IF;
 IF clock_timestamp()>=bound OR (clock_timestamp() AT TIME ZONE 'UTC')::date<>r.utc_day THEN RAISE check_violation USING MESSAGE='B2 final wire fence HOLD';END IF;
 RETURN f.fence_id;
END $f$;

-- Fresh read-only exact fence gate used immediately before mock handler.
CREATE FUNCTION publication_f6.current_regeneration_wire_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid,p_start_id uuid,p_reservation_nonce uuid,p_fence_id uuid,p_request_sha text,p_ordinal integer) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN false;END IF;
 IF p_ordinal IS NULL OR p_ordinal NOT BETWEEN 0 AND 4 THEN RETURN false;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN false;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);
 SELECT * INTO f FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);
 SELECT * INTO b FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);

 IF  t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NULL OR z.start_id IS DISTINCT FROM p_start_id OR o.origin_id IS NOT NULL OR  r.reservation_id IS NULL OR p_reservation_nonce IS NULL OR r.reservation_nonce_sha<>encode(sha256(uuid_send(p_reservation_nonce)),'hex') OR f.fence_id IS NULL OR f.fence_id IS DISTINCT FROM p_fence_id OR f.request_sha IS DISTINCT FROM p_request_sha OR f.wire_xid IS NOT DISTINCT FROM pg_current_xact_id_if_assigned()::text OR b.result_id IS NOT NULL OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,p_ordinal,'fenced',false) IS DISTINCT FROM true THEN RETURN false;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,f.fence_until);
 RETURN bound IS NOT NULL AND (n AT TIME ZONE 'UTC')::date=r.utc_day;
END $f$;

-- Narrow store receives only a local parsed synthetic result in trusted wrapper.
CREATE FUNCTION publication_f6.store_regeneration_result_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid,p_start_id uuid,p_reservation_nonce uuid,p_fence_id uuid,p_request_sha text,p_ordinal integer,p_status text,p_payload bytea,p_pixel_sha text,p_handler boolean,p_http integer) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL;END IF;
 IF p_ordinal IS NULL OR p_ordinal NOT BETWEEN 0 AND 4 THEN RETURN NULL;END IF;
 IF publication_f6.regeneration_b2_lock_v4(p_target,p_due) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);
 SELECT * INTO f FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);
 SELECT * INTO b FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal)=(p_target,p_due,p_ordinal);

 IF  t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NULL OR z.start_id IS DISTINCT FROM p_start_id OR o.origin_id IS NOT NULL OR  r.reservation_id IS NULL OR p_reservation_nonce IS NULL OR r.reservation_nonce_sha<>encode(sha256(uuid_send(p_reservation_nonce)),'hex') OR f.fence_id IS NULL OR f.fence_id IS DISTINCT FROM p_fence_id OR f.request_sha IS DISTINCT FROM p_request_sha OR f.wire_xid=pg_current_xact_id()::text OR b.result_id IS NOT NULL OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,p_ordinal,'fenced',false) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 IF p_handler IS DISTINCT FROM true OR p_status NOT IN('ready','free_cap_exhausted') OR p_status IS NULL THEN RETURN NULL;END IF;
 IF p_status='ready' THEN
   IF p_http IS NULL OR p_http NOT BETWEEN 200 AND 299 OR p_payload IS NULL OR octet_length(p_payload) NOT BETWEEN 1 AND 1048576 OR (p_ordinal=0 AND (p_pixel_sha IS NOT NULL OR octet_length(p_payload)>4096 OR length(btrim(convert_from(p_payload,'UTF8')))=0)) OR (p_ordinal>0 AND (p_pixel_sha IS NULL OR p_pixel_sha !~ '^[0-9a-f]{64}$')) THEN RETURN NULL;END IF;
 ELSIF p_http IS DISTINCT FROM 429 OR p_payload IS NOT NULL OR p_pixel_sha IS NOT NULL THEN RETURN NULL;END IF;
 IF p_status='ready' AND p_ordinal>0 AND EXISTS(SELECT FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.pixel_sha,x.status)=(s.target,s.due,p_pixel_sha,'ready')) THEN RETURN NULL;END IF;

 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,f.fence_until);IF bound IS NULL OR (n AT TIME ZONE 'UTC')::date<>r.utc_day THEN RETURN NULL;END IF;
 INSERT INTO publication_f6.regeneration_b2_result_v4(target,due,ordinal,result_id,fence_id,reservation_id,start_id,attempt_id,protocol_id,scope_id,scope_digest,claim_owner,item_hash,request_sha,status,payload_sha,payload_length,pixel_sha,mock_handler_entered,http_status,worker,store_xid,stored_at,deployment_until,free_until,billing_until,result_until)
 VALUES(s.target,s.due,p_ordinal,gen_random_uuid(),f.fence_id,r.reservation_id,z.start_id,t.attempt_id,p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,r.item_hash,f.request_sha,p_status,CASE WHEN p_payload IS NOT NULL THEN encode(sha256(p_payload),'hex') END,octet_length(p_payload),p_pixel_sha,true,p_http,session_user,pg_current_xact_id()::text,n,p_deployment_until,p_free_until,p_billing_until,bound) RETURNING * INTO b;
 UPDATE publication_f6.generation_item i SET status=p_status,payload=p_payload,payload_hash=b.payload_sha WHERE (i.target,i.due,i.ordinal,i.status)=(s.target,s.due,p_ordinal,'reserved');
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='B2 result exact CAS';END IF;
 IF p_ordinal=0 THEN
  UPDATE publication_f6.caption_attempt c SET state=CASE WHEN p_status='ready' THEN 'winner' ELSE 'pool_exhausted' END,finished_at=n,stage='response',reason=CASE WHEN p_status='ready' THEN 'caption_accepted' ELSE 'free_cap_exhausted' END,handler_entered=true,http_status=p_http WHERE (c.target,c.due,c.rank,c.state)=(s.target,s.due,0,'reserved');
  GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='B2 rank0 result exact CAS';END IF;
 END IF;
 IF publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,CASE WHEN p_status='ready' THEN p_ordinal+1 ELSE p_ordinal END,CASE WHEN p_status='ready' THEN 'planned' ELSE 'exhausted' END,false) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 final result HOLD';END IF;
 IF clock_timestamp()>=bound OR (clock_timestamp() AT TIME ZONE 'UTC')::date<>r.utc_day THEN RAISE check_violation USING MESSAGE='B2 final result HOLD';END IF;
 RETURN b.result_id;
END $f$;
CREATE FUNCTION publication_f6.load_regeneration_ready_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid,p_start_id uuid) RETURNS TABLE(origin_id uuid,caption bytea,frame_bytes bytea[],item_sha text[],payload_sha text[],payload_lengths integer[],pixel_sha text[],origin_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;n timestamptz;bound timestamptz;changed integer;items text[];hashes text[];lengths integer[];pixels text[];caption_bytes bytea;dest_frames bytea[];backend_stamp timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN;END IF;
 IF publication_f6.regeneration_b2_lock_v4(p_target,p_due) IS DISTINCT FROM true THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true OR t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NULL OR z.start_id IS DISTINCT FROM p_start_id OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,5,'planned',false) IS DISTINCT FROM true THEN RETURN;END IF;

 IF o.origin_id IS NOT NULL OR NOT EXISTS(SELECT FROM publication_f6.regeneration_b2_result_v4 prior WHERE (prior.target,prior.due,prior.ordinal,prior.status)=(s.target,s.due,4,'ready') AND prior.store_xid<>pg_current_xact_id()::text) THEN RETURN;END IF;
 SELECT array_agg(x.item_hash ORDER BY x.ordinal),array_agg(x.payload_sha ORDER BY x.ordinal),array_agg(x.payload_length ORDER BY x.ordinal),array_agg(x.pixel_sha ORDER BY x.ordinal) FILTER(WHERE x.ordinal>0) INTO items,hashes,lengths,pixels FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 SELECT (array_agg(i.payload ORDER BY i.ordinal))[1],array_agg(i.payload ORDER BY i.ordinal) FILTER(WHERE i.ordinal>0) INTO caption_bytes,dest_frames FROM publication_f6.generation_item i WHERE (i.target,i.due)=(s.target,s.due);
 IF (SELECT count(DISTINCT px) FROM unnest(pixels) px WHERE px~'^[0-9a-f]{64}$')<>4 OR (SELECT count(DISTINCT h) FROM unnest(hashes) WITH ORDINALITY AS x(h,k) WHERE k>1 AND h~'^[0-9a-f]{64}$')<>4 THEN RETURN;END IF;
 SELECT a.backend_start INTO backend_stamp FROM pg_stat_activity a WHERE a.pid=pg_backend_pid() AND a.datname=current_database() AND a.usename=session_user;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,publication_f6.regeneration_b2_prefix_bound_v4(z,5));IF bound IS NULL OR backend_stamp IS NULL THEN RETURN;END IF;
 INSERT INTO publication_f6.regeneration_generated_origin_v4(target,due,origin_id,protocol_id,scope_id,scope_digest,claim_owner,attempt_id,start_id,plan_hash,occurrence,source_recipe_sha,new_recipe_sha,item_hashes,payload_hashes,payload_lengths,pixel_hashes,loaded_at,load_xid,load_pid,load_backend_start,worker,deployment_until,free_until,billing_until,origin_until,origin_digest)
 VALUES(s.target,s.due,gen_random_uuid(),p.protocol_id,s.scope_id,s.scope_digest,w.claim_owner,t.attempt_id,z.start_id,s.plan_hash,s.occurrence,s.source_recipe_sha,s.new_recipe_sha,items,hashes,lengths,pixels,n,pg_current_xact_id()::text,pg_backend_pid(),backend_stamp,session_user,p_deployment_until,p_free_until,p_billing_until,bound,repeat('0',64)) RETURNING * INTO o;
 IF publication_f6.regeneration_b2_origin_binding_v4(s,w,p,t,z,o) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 origin load HOLD';END IF;
 IF clock_timestamp()>=bound THEN RAISE check_violation USING MESSAGE='B2 origin load HOLD';END IF;
 RETURN QUERY SELECT o.origin_id,caption_bytes,dest_frames,items,hashes,lengths,pixels,bound;
END $f$;
CREATE FUNCTION publication_f6.finish_regeneration_ready_b2_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid,p_start_id uuid,p_origin_id uuid) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;n timestamptz;bound timestamptz;changed integer;items text[];hashes text[];lengths integer[];pixels text[];caption_bytes bytea;dest_frames bytea[];backend_stamp timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN false;END IF;
 IF publication_f6.regeneration_b2_lock_v4(p_target,p_due) IS DISTINCT FROM true THEN RETURN false;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR p.protocol_id IS NULL OR publication_f6.regeneration_b2_protocol_binding_v4(s,p) IS DISTINCT FROM true OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true OR t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NULL OR z.start_id IS DISTINCT FROM p_start_id OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,5,'planned',false) IS DISTINCT FROM true THEN RETURN false;END IF;

 IF o.origin_id IS NULL OR o.origin_id IS DISTINCT FROM p_origin_id OR publication_f6.regeneration_b2_origin_identity_v4(o) IS DISTINCT FROM true OR publication_f6.regeneration_b2_origin_binding_v4(s,w,p,t,z,o) IS DISTINCT FROM true THEN RETURN false;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,o.origin_until);IF bound IS DISTINCT FROM o.origin_until THEN RETURN false;END IF;
 SELECT (array_agg(i.payload ORDER BY i.ordinal))[1],array_agg(i.payload ORDER BY i.ordinal) FILTER(WHERE i.ordinal>0) INTO caption_bytes,dest_frames FROM publication_f6.generation_item i WHERE (i.target,i.due)=(s.target,s.due);
 UPDATE publication_f6.appointment x SET state='ready',caption=convert_from(caption_bytes,'UTF8'),frames=dest_frames,frame_hashes=o.payload_hashes[2:5],lease_until=NULL WHERE (x.target,x.due,x.state,x.prepare_started)=(s.target,s.due,'preparing',true);
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='B2 ready exact CAS';END IF;
 n=clock_timestamp();IF n>=bound THEN RAISE check_violation USING MESSAGE='B2 ready boundary moved';END IF;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(s.target,s.due,n,'ready');
 IF publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,5,'planned',true) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B2 final ready HOLD';END IF;
 IF clock_timestamp()>=bound THEN RAISE check_violation USING MESSAGE='B2 final ready HOLD';END IF;
 RETURN true;
END $f$;

CREATE OR REPLACE FUNCTION publication_f6.derivative_appointment_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE allowed publication_f6.appointment%ROWTYPE; s publication_f6.reuse_execution_scope_v2%ROWTYPE;
        w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
        o publication_f6.reuse_material_origin_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE; b publication_f6.reuse_send_witness_v2%ROWTYPE;gs publication_f6.regeneration_scope_v4%ROWTYPE;gw publication_f6.regeneration_claim_witness_v4%ROWTYPE;gt publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;gz publication_f6.regeneration_start_witness_v4%ROWTYPE;gp publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;g2t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;g2z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;g2o publication_f6.regeneration_generated_origin_v4%ROWTYPE;g2caption bytea;g2frames bytea[];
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
    SELECT * INTO gs FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    SELECT * INTO gw FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    IF OLD.state='pending' AND gs.scope_id IS NOT NULL AND gw.claim_owner IS NOT NULL AND session_user='catruler_queue_worker'
       AND gw.claim_xid=pg_current_xact_id()::text AND EXISTS(SELECT FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due,x.claim_owner)=(OLD.target,OLD.due,gw.claim_owner) AND x.xmin=pg_current_xact_id()::text::xid)
       AND gs.prepare_at<=clock_timestamp() AND clock_timestamp()<gw.lease_until AND publication_f6.regeneration_pending_v4(gs) THEN
       allowed=OLD;allowed.state='preparing';allowed.owner=gw.claim_owner;allowed.epoch=gw.epoch;allowed.wall_group_id=gw.group_id;allowed.lease_until=gw.lease_until;allowed.prep_attempts=1;
       IF NEW IS NOT DISTINCT FROM allowed THEN RETURN NEW; END IF;
    END IF;
    allowed=OLD;allowed.state='missed';
    IF OLD.state='preparing' AND OLD.deadline<=clock_timestamp() AND OLD.lease_until<=clock_timestamp() AND NEW IS NOT DISTINCT FROM allowed
       AND gs.scope_id IS NOT NULL AND gw.claim_owner IS NOT NULL AND publication_f6.regeneration_claim_shape_v4(gs,gw) THEN RETURN NULL; END IF;
    SELECT * INTO gp FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    SELECT * INTO g2t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    SELECT * INTO g2z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    SELECT * INTO g2o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    IF gs.scope_id IS NOT NULL AND gw.claim_owner IS NOT NULL AND gp.protocol_id IS NOT NULL AND g2t.attempt_id IS NOT NULL AND g2z.start_id IS NOT NULL THEN
      IF OLD.state='preparing' AND NOT OLD.prepare_started AND session_user='catruler_queue_worker'
       AND g2z.start_xid=pg_current_xact_id()::text AND EXISTS(SELECT FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due,x.start_id)=(OLD.target,OLD.due,g2z.start_id) AND x.xmin=pg_current_xact_id()::text::xid)
       AND publication_f6.regeneration_b2_start_identity_v4(g2t) AND publication_f6.regeneration_b2_start_binding_v4(gs,gw,gp,g2t,g2z) AND publication_f6.regeneration_claim_shape_v4(gs,gw) THEN
       allowed=OLD;allowed.prepare_started=true;
       IF NEW IS NOT DISTINCT FROM allowed AND clock_timestamp()<g2z.start_until THEN RETURN NEW;END IF;
      END IF;
      IF OLD.state='preparing' AND OLD.prepare_started AND g2o.origin_id IS NOT NULL AND session_user='catruler_queue_worker'
       AND g2o.load_xid=pg_current_xact_id()::text AND EXISTS(SELECT FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due,x.origin_id)=(OLD.target,OLD.due,g2o.origin_id) AND x.xmin=pg_current_xact_id()::text::xid)
       AND publication_f6.regeneration_b2_origin_identity_v4(g2o) AND publication_f6.regeneration_b2_origin_binding_v4(gs,gw,gp,g2t,g2z,g2o) AND publication_f6.regeneration_b2_shape_v4(gs,gw,gp,g2t,g2z,5,'planned',false) THEN
       SELECT (array_agg(i.payload ORDER BY i.ordinal))[1],array_agg(i.payload ORDER BY i.ordinal) FILTER(WHERE i.ordinal>0) INTO g2caption,g2frames FROM publication_f6.generation_item i WHERE (i.target,i.due)=(OLD.target,OLD.due);
       allowed=OLD;allowed.state='ready';allowed.caption=convert_from(g2caption,'UTF8');allowed.frames=g2frames;allowed.frame_hashes=g2o.payload_hashes[2:5];allowed.lease_until=NULL;
       IF NEW IS NOT DISTINCT FROM allowed AND clock_timestamp()<g2o.origin_until THEN RETURN NEW;END IF;
      END IF;
      allowed=OLD;allowed.state='prep_unknown';
      IF OLD.state='preparing' AND OLD.prepare_started AND OLD.fixture_checkpoint IS NULL AND OLD.prep_attempts=1 AND (OLD.deadline<=clock_timestamp() OR OLD.lease_until<=clock_timestamp()) AND NEW IS NOT DISTINCT FROM allowed AND publication_f6.regeneration_b2_appointment_v4(gs,gw,gp,g2t,g2z,g2o,false) THEN RETURN NULL;END IF;
      allowed=OLD;allowed.state='missed';
      IF OLD.state='ready' AND OLD.deadline<=clock_timestamp() AND NEW IS NOT DISTINCT FROM allowed AND g2o.origin_id IS NOT NULL AND publication_f6.regeneration_b2_appointment_v4(gs,gw,gp,g2t,g2z,g2o,true) THEN RETURN NULL;END IF;
    END IF;
    SELECT * INTO gt FROM publication_f6.regeneration_prepare_attempt_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    SELECT * INTO gz FROM publication_f6.regeneration_start_witness_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    IF OLD.state='preparing' AND NOT OLD.prepare_started AND gs.scope_id IS NOT NULL AND gw.claim_owner IS NOT NULL AND gt.attempt_id IS NOT NULL AND gz.start_id IS NOT NULL
       AND session_user='catruler_queue_worker' AND gz.start_xid=pg_current_xact_id()::text AND EXISTS(SELECT FROM publication_f6.regeneration_start_witness_v4 x WHERE (x.target,x.due,x.start_id)=(OLD.target,OLD.due,gz.start_id) AND x.xmin=pg_current_xact_id()::text::xid)
       AND publication_f6.regeneration_start_identity_b1_v4(gt) AND publication_f6.regeneration_start_binding_b1_v4(gs,gw,gt,gz) AND clock_timestamp()<gz.start_until AND publication_f6.regeneration_claim_shape_v4(gs,gw) THEN
       allowed=OLD;allowed.prepare_started=true;
       IF NEW IS NOT DISTINCT FROM allowed THEN RETURN NEW;END IF;
    END IF;
    allowed=OLD;allowed.state='prep_unknown';
    IF OLD.state='preparing' AND OLD.prepare_started AND OLD.fixture_checkpoint IS NULL AND OLD.prep_attempts=1
       AND (OLD.deadline<=clock_timestamp() OR OLD.lease_until<=clock_timestamp()) AND NEW IS NOT DISTINCT FROM allowed
       AND gs.scope_id IS NOT NULL AND gw.claim_owner IS NOT NULL AND gt.attempt_id IS NOT NULL AND gz.start_id IS NOT NULL
       AND publication_f6.regeneration_started_appointment_b1_v4(gs,gw,gt,gz) THEN RETURN NULL;END IF;
    SELECT * INTO b FROM publication_f6.reuse_send_witness_v2 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    IF b.send_owner IS NOT NULL AND session_user='catruler_queue_worker' AND clock_timestamp()<b.lease_until THEN
       IF OLD.state='ready' AND b.claim_xid=pg_current_xact_id()::text AND EXISTS(SELECT FROM publication_f6.reuse_send_witness_v2 x WHERE (x.target,x.due)=(b.target,b.due) AND x.xmin=pg_current_xact_id()::text::xid)
          AND publication_f6.reuse_r2_shape_v2(s,w,t,o,'ready') THEN
          allowed=OLD;allowed.state='uploading';allowed.owner=b.send_owner;allowed.lease_until=b.lease_until;
          IF NEW IS NOT DISTINCT FROM allowed THEN RETURN NEW; END IF;
       ELSIF OLD.state='uploading' AND publication_f6.reuse_send_binding_v2(b) THEN
          allowed=OLD;allowed.state='intent';allowed.dispatch_started=true;
          IF NEW IS NOT DISTINCT FROM allowed AND publication_f6.reuse_send_shape_v2(b,'uploading') AND (SELECT count(*) FROM publication_f6.vk_item x WHERE (x.target,x.due)=(b.target,b.due) AND saved)=4 THEN RETURN NEW; END IF;
          allowed=OLD;allowed.state='upload_unknown';
          IF NEW IS NOT DISTINCT FROM allowed AND EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(b.target,b.due) AND i.finished_at IS NOT NULL AND (i.outcome NOT IN ('ok','retryable_temp') OR (i.stage='temp' AND i.seq=3 AND i.outcome='retryable_temp'))) THEN RETURN NEW; END IF;
       ELSIF OLD.state='intent' AND publication_f6.reuse_send_binding_v2(b) THEN
          allowed=OLD;allowed.state='unknown';
          IF NEW IS NOT DISTINCT FROM allowed AND EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.stage)=(b.target,b.due,'wall') AND i.finished_at IS NOT NULL AND i.outcome<>'ok') THEN RETURN NEW; END IF;
          allowed=OLD;allowed.state='accepted';allowed.post_id=NEW.post_id;allowed.accepted_at=NEW.accepted_at;
          IF NEW IS NOT DISTINCT FROM allowed AND NEW.post_id<>b.source_post AND EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.stage,i.outcome,i.wire_started,i.post_id,i.finished_at)=(b.target,b.due,'wall','ok',true,NEW.post_id,NEW.accepted_at)) THEN RETURN NEW; END IF;
       ELSIF OLD.state='accepted' AND publication_f6.reuse_send_binding_v2(b) THEN
          allowed=OLD;allowed.state='confirmed';
          IF NEW IS NOT DISTINCT FROM allowed AND EXISTS(SELECT FROM publication_f6.vk_identity_observation i JOIN publication_f6.vk_identity_read_lifecycle l USING(target,due,invocation,slot) WHERE (i.target,i.due,i.invocation,i.known_post,i.publication_status,l.phase,l.status)=(b.target,b.due,b.invocation,OLD.post_id,'confirmed','TERMINAL','recorded_confirmed') AND i.xmin=pg_current_xact_id()::text::xid AND l.xmin=pg_current_xact_id()::text::xid) THEN RETURN NEW; END IF;
       END IF;
    END IF;
    allowed=OLD;allowed.state=CASE OLD.state WHEN 'uploading' THEN 'upload_unknown' WHEN 'intent' THEN 'unknown' ELSE 'missed' END;
    IF OLD.state IN ('uploading','intent') AND OLD.deadline<=clock_timestamp() AND OLD.lease_until<=clock_timestamp() AND NEW IS NOT DISTINCT FROM allowed AND b.send_owner IS NOT NULL AND publication_f6.reuse_send_shape_v2(b,OLD.state) THEN RETURN NULL; END IF;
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
    RAISE check_violation USING MESSAGE='derivative dormant/R4A appointment transition denied';
 END IF;
 RETURN NEW;
END
$f$;

REVOKE ALL ON publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4,publication_f6.regeneration_b2_reservation_v4,publication_f6.regeneration_b2_wire_v4,publication_f6.regeneration_b2_result_v4,publication_f6.regeneration_generated_origin_v4 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.regeneration_b2_no_b1_v4(text,timestamptz),
 publication_f6.regeneration_b2_protocol_binding_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_b2_scope_protocol_v4),
 publication_f6.regeneration_b2_protocol_guard_v4(),
 publication_f6.regeneration_b2_no_b1_attempt_guard_v4(),
 publication_f6.regeneration_b2_wire_sha_v4(publication_f6.regeneration_scope_v4,integer),
 publication_f6.regeneration_b2_attempt_binding_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4),
 publication_f6.regeneration_b2_start_identity_v4(publication_f6.regeneration_b2_prepare_attempt_v4),
 publication_f6.regeneration_b2_start_binding_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4),
 publication_f6.regeneration_b2_prefix_bound_v4(publication_f6.regeneration_b2_start_witness_v4,integer),
 publication_f6.regeneration_b2_reservation_binding_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4,publication_f6.regeneration_b2_reservation_v4),
 publication_f6.regeneration_b2_wire_binding_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4,publication_f6.regeneration_b2_reservation_v4,publication_f6.regeneration_b2_wire_v4),
 publication_f6.regeneration_b2_result_binding_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4,publication_f6.regeneration_b2_reservation_v4,publication_f6.regeneration_b2_wire_v4,publication_f6.regeneration_b2_result_v4),
 publication_f6.regeneration_b2_origin_digest_v4(publication_f6.regeneration_generated_origin_v4),
 publication_f6.regeneration_b2_origin_binding_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4,publication_f6.regeneration_generated_origin_v4),
 publication_f6.regeneration_b2_origin_identity_v4(publication_f6.regeneration_generated_origin_v4),
 publication_f6.regeneration_b2_appointment_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4,publication_f6.regeneration_generated_origin_v4,boolean),
 publication_f6.regeneration_b2_shape_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4,integer,text,boolean),
 publication_f6.regeneration_b2_lock_v4(text,timestamptz),
 publication_f6.regeneration_b2_immutable_guard_v4(),
 publication_f6.regeneration_b2_final_v4(),
 publication_f6.begin_regeneration_prepare_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,integer,text,timestamptz),
 publication_f6.start_regeneration_prepare_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid),
 publication_f6.reserve_regeneration_item_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,integer),
 publication_f6.fence_regeneration_wire_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid,integer),
 publication_f6.current_regeneration_wire_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid,uuid,text,integer),
 publication_f6.store_regeneration_result_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid,uuid,text,integer,text,bytea,text,boolean,integer),
 publication_f6.load_regeneration_ready_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid),
 publication_f6.finish_regeneration_ready_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid),
 publication_f6.report_regeneration_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text),
 publication_f6.claim_regeneration_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION publication_f6.begin_regeneration_prepare_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,integer,text,timestamptz),
 publication_f6.start_regeneration_prepare_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid),
 publication_f6.reserve_regeneration_item_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,integer),
 publication_f6.fence_regeneration_wire_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid,integer),
 publication_f6.current_regeneration_wire_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid,uuid,text,integer),
 publication_f6.store_regeneration_result_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid,uuid,text,integer,text,bytea,text,boolean,integer),
 publication_f6.load_regeneration_ready_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid),
 publication_f6.finish_regeneration_ready_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid),
 publication_f6.report_regeneration_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text),
 publication_f6.claim_regeneration_b2_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz) TO catruler_queue_worker;
COMMIT;
