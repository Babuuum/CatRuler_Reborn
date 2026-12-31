-- D2R4B1: source-only exact raw R4A synthetic pre-TTL catalog. Durable synthetic preparation protocol, no provider/runtime.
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
    RAISE check_violation USING MESSAGE='derivative regeneration R4B1 unsupported synthetic baseline'; END IF;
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
 IF observed_catalog IS DISTINCT FROM '7cc877fa6cc9503ce433869618c6f810b9a9354c69c394619cc54036a54fe2a9' THEN
    RAISE check_violation USING MESSAGE='derivative regeneration R4B1 unsupported catalog'; END IF;
END $baseline$;

-- Private, append-only synthetic stage witnesses; no payload or wire authority.
CREATE TABLE publication_f6.regeneration_prepare_attempt_v4 (
 target text NOT NULL,due timestamptz NOT NULL,attempt_id uuid NOT NULL UNIQUE,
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
CREATE TABLE publication_f6.regeneration_start_witness_v4 (
 target text NOT NULL,due timestamptz NOT NULL,start_id uuid NOT NULL UNIQUE,attempt_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_prepare_attempt_v4(attempt_id),
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,claim_owner uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),new_recipe_sha text NOT NULL,
 start_pid integer NOT NULL,start_xid text NOT NULL UNIQUE,start_backend_start timestamptz NOT NULL,worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 started_at timestamptz NOT NULL,deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),start_until timestamptz NOT NULL,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_prepare_attempt_v4(target,due),
 CHECK(started_at<start_until AND start_until<=least(due,deployment_until,free_until,billing_until) AND greatest(deployment_until,free_until,billing_until)<=started_at+interval '5 minutes')
);
CREATE TABLE publication_f6.regeneration_reservation_v4 (
 target text NOT NULL,due timestamptz NOT NULL,reservation_id uuid NOT NULL UNIQUE,start_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_start_witness_v4(start_id),attempt_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_prepare_attempt_v4(attempt_id),scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,claim_owner uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),
 ordinal smallint NOT NULL CHECK(ordinal=0),item_hash text NOT NULL,profile_hash text NOT NULL,account text NOT NULL,route text NOT NULL CHECK(route='cf_glm_flash'),model text NOT NULL CHECK(model='@cf/zai-org/glm-4.7-flash'),
 reservation_nonce_sha text NOT NULL UNIQUE CHECK(reservation_nonce_sha~'^[0-9a-f]{64}$'),reserved_at timestamptz NOT NULL,utc_day date NOT NULL,worker name NOT NULL CHECK(worker='catruler_queue_worker'),reserve_xid text NOT NULL UNIQUE,
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),valid_until timestamptz NOT NULL,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_start_witness_v4(target,due),
 CHECK(utc_day=(reserved_at AT TIME ZONE 'UTC')::date AND reserved_at<valid_until AND valid_until<=least(due,deployment_until,free_until,billing_until) AND greatest(deployment_until,free_until,billing_until)<=reserved_at+interval '5 minutes')
);
CREATE TABLE publication_f6.regeneration_dispatch_admission_v4 (
 target text NOT NULL,due timestamptz NOT NULL,fence_id uuid NOT NULL UNIQUE,reservation_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_reservation_v4(reservation_id),start_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_start_witness_v4(start_id),attempt_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_prepare_attempt_v4(attempt_id),scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,claim_owner uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_claim_witness_v4(claim_owner),ordinal smallint NOT NULL CHECK(ordinal=0),item_hash text NOT NULL,profile_hash text NOT NULL,
 status text NOT NULL CHECK(status='fixture_only_fenced'),worker name NOT NULL CHECK(worker='catruler_queue_worker'),fence_xid text NOT NULL UNIQUE,fenced_at timestamptz NOT NULL,
 deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),free_until timestamptz NOT NULL CHECK(isfinite(free_until)),billing_until timestamptz NOT NULL CHECK(isfinite(billing_until)),fence_until timestamptz NOT NULL,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_reservation_v4(target,due),
 CHECK(fenced_at<fence_until AND fence_until<=least(due,deployment_until,free_until,billing_until) AND greatest(deployment_until,free_until,billing_until)<=fenced_at+interval '5 minutes')
);

CREATE FUNCTION publication_f6.regeneration_item_sha_b1_v4(s publication_f6.regeneration_scope_v4,k integer) RETURNS text
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT CASE WHEN k BETWEEN 0 AND 4 THEN encode(sha256(convert_to(replace(jsonb_build_array('catruler-derivative-regeneration-item-v4',4,s.new_recipe_sha,s.occurrence::text,s.plan_hash,k,s.old_prompt_sha[k+1],s.account,
 CASE WHEN k=0 THEN jsonb_build_array('text','cf_glm_flash','@cf/zai-org/glm-4.7-flash',NULL::integer) ELSE jsonb_build_array('image','cf_flux_klein','@cf/black-forest-labs/flux-2-klein-4b',s.new_seeds[k]) END)::text,', ',','),'UTF8')),'hex') END
$f$;
CREATE FUNCTION publication_f6.regeneration_caption_profile_b1_v4(s publication_f6.regeneration_scope_v4) RETURNS text
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT encode(sha256(convert_to(replace(jsonb_build_array('catruler-derivative-regeneration-direct-caption-v4',4,s.new_recipe_sha,s.occurrence::text,s.plan_hash,0,s.account,'cloudflare','cf_glm_flash','@cf/zai-org/glm-4.7-flash','no_fallback')::text,', ',','),'UTF8')),'hex')
$f$;
-- Input times restrict only; B1 never recognizes a real deployment/free/billing proof.
CREATE FUNCTION publication_f6.regeneration_bound_b1_v4(p_now timestamptz,p_deployment timestamptz,p_free timestamptz,p_billing timestamptz,p_ceiling timestamptz) RETURNS timestamptz
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT CASE WHEN p_deployment IS NOT NULL AND p_free IS NOT NULL AND p_billing IS NOT NULL AND p_ceiling IS NOT NULL
 AND isfinite(p_deployment) AND isfinite(p_free) AND isfinite(p_billing) AND isfinite(p_ceiling)
 AND p_now<least(p_deployment,p_free,p_billing,p_ceiling) AND greatest(p_deployment,p_free,p_billing)<=p_now+interval '5 minutes'
 THEN least(p_deployment,p_free,p_billing,p_ceiling) END
$f$;
CREATE FUNCTION publication_f6.regeneration_attempt_binding_b1_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,t publication_f6.regeneration_prepare_attempt_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT (t.target,t.due,t.scope_id,t.scope_digest,t.claim_owner,t.claim_at,t.claim_lease,t.claim_deployment_until,t.quota_day,t.quota_used,t.worker)=(s.target,s.due,s.scope_id,s.scope_digest,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used,w.worker)
 AND (w.target,w.due,w.scope_id,w.scope_digest,w.new_recipe_sha,w.source_recipe_sha,w.epoch,w.group_id,w.account)=(s.target,s.due,s.scope_id,s.scope_digest,s.new_recipe_sha,s.source_recipe_sha,s.epoch,s.group_id,s.account)
 AND t.attempt_until=publication_f6.regeneration_bound_b1_v4(t.attempted_at,t.deployment_until,t.free_until,t.billing_until,least(w.lease_until,s.due,s.deadline))
 AND s.prepare_at<=t.attempted_at AND w.claimed_at<=t.attempted_at
 AND t.start_pid<>t.creator_pid AND t.creator_xid::numeric>t.start_xid::numeric AND t.creator_xid::numeric-t.start_xid::numeric<2147483648 AND t.start_backend_start<=t.attempted_at
$f$;
CREATE FUNCTION publication_f6.regeneration_start_identity_b1_v4(t publication_f6.regeneration_prepare_attempt_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT session_user='catruler_queue_worker' AND publication_f6.reuse_fixture_v2() AND current_setting('transaction_isolation')='read committed'
 AND t.start_pid=pg_backend_pid() AND t.start_xid=pg_current_xact_id_if_assigned()::text
 AND EXISTS(SELECT FROM pg_stat_activity a WHERE a.pid=pg_backend_pid() AND a.datname=current_database() AND a.usename=session_user AND a.backend_start=t.start_backend_start)
$f$;
CREATE FUNCTION publication_f6.regeneration_start_binding_b1_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,t publication_f6.regeneration_prepare_attempt_v4,z publication_f6.regeneration_start_witness_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_attempt_binding_b1_v4(s,w,t)
 AND (z.target,z.due,z.attempt_id,z.scope_id,z.scope_digest,z.claim_owner,z.new_recipe_sha,z.start_pid,z.start_xid,z.start_backend_start,z.worker)=(s.target,s.due,t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,s.new_recipe_sha,t.start_pid,t.start_xid,t.start_backend_start,t.worker)
 AND t.attempted_at<=z.started_at AND z.start_until=publication_f6.regeneration_bound_b1_v4(z.started_at,z.deployment_until,z.free_until,z.billing_until,t.attempt_until)
$f$;
CREATE FUNCTION publication_f6.regeneration_reservation_binding_b1_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,t publication_f6.regeneration_prepare_attempt_v4,z publication_f6.regeneration_start_witness_v4,r publication_f6.regeneration_reservation_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_start_binding_b1_v4(s,w,t,z)
 AND (r.target,r.due,r.start_id,r.attempt_id,r.scope_id,r.scope_digest,r.claim_owner,r.ordinal,r.item_hash,r.profile_hash,r.account,r.route,r.model,r.worker)=(s.target,s.due,z.start_id,t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,0,publication_f6.regeneration_item_sha_b1_v4(s,0),publication_f6.regeneration_caption_profile_b1_v4(s),s.account,'cf_glm_flash','@cf/zai-org/glm-4.7-flash',w.worker)
 AND z.started_at<=r.reserved_at AND r.reserve_xid<>z.start_xid AND r.valid_until=publication_f6.regeneration_bound_b1_v4(r.reserved_at,r.deployment_until,r.free_until,r.billing_until,z.start_until)
 AND r.utc_day=(r.reserved_at AT TIME ZONE 'UTC')::date
$f$;
CREATE FUNCTION publication_f6.regeneration_fence_binding_b1_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,t publication_f6.regeneration_prepare_attempt_v4,z publication_f6.regeneration_start_witness_v4,r publication_f6.regeneration_reservation_v4,f publication_f6.regeneration_dispatch_admission_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_reservation_binding_b1_v4(s,w,t,z,r)
 AND (f.target,f.due,f.reservation_id,f.start_id,f.attempt_id,f.scope_id,f.scope_digest,f.claim_owner,f.ordinal,f.item_hash,f.profile_hash,f.status,f.worker)=(s.target,s.due,r.reservation_id,z.start_id,t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,0,r.item_hash,r.profile_hash,'fixture_only_fenced',w.worker)
 AND r.reserved_at<=f.fenced_at AND f.fence_xid<>r.reserve_xid AND f.fence_xid<>z.start_xid AND f.fence_until=publication_f6.regeneration_bound_b1_v4(f.fenced_at,f.deployment_until,f.free_until,f.billing_until,r.valid_until)
$f$;
-- Exact started appointment identity; independent of child census for safe
-- recognized no-op expiry only. Active operations always require full shape.
CREATE FUNCTION publication_f6.regeneration_started_appointment_b1_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,t publication_f6.regeneration_prepare_attempt_v4,z publication_f6.regeneration_start_witness_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_start_binding_b1_v4(s,w,t,z) AND EXISTS(
 SELECT FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
 JOIN publication_f6.expiry_scope e USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.derivative_admission_v2 d USING(target,due)
 WHERE (a.target,a.due)=(s.target,s.due) AND d.mode='regenerate'
 AND (e.occurrence,e.plan_hash,e.epoch,e.prepare_at,e.deadline)=(s.occurrence,s.plan_hash,s.epoch,s.prepare_at,s.deadline)
 AND (p.policy_version,p.source_sha,p.source_tree,p.installed_oci)=(d.policy_version,d.source_sha,d.source_tree,d.installed_oci)
 AND r.enabled AND r.plan_hash=s.plan_hash AND a.predecessor=d.predecessor AND (a.prepare_at,a.deadline)=(s.prepare_at,s.deadline)
 AND (a.state,a.owner,a.epoch,a.wall_group_id,a.lease_until,a.prep_attempts)=('preparing',w.claim_owner,w.epoch,w.group_id,w.lease_until,1)
 AND a.prepare_started AND NOT a.dispatch_started AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
 AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.post_id IS NULL AND a.accepted_at IS NULL)
$f$;
CREATE FUNCTION publication_f6.regeneration_shape_b1_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,t publication_f6.regeneration_prepare_attempt_v4,z publication_f6.regeneration_start_witness_v4,p_stage text) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_source_current_v4(s) AND publication_f6.regeneration_started_appointment_b1_v4(s,w,t,z) AND EXISTS(
 SELECT FROM publication_f6.appointment a
 LEFT JOIN publication_f6.regeneration_reservation_v4 r USING(target,due)
 LEFT JOIN publication_f6.regeneration_dispatch_admission_v4 f USING(target,due)
 WHERE (a.target,a.due)=(s.target,s.due)
 AND ((p_stage='started' AND r.reservation_id IS NULL AND f.fence_id IS NULL)
 OR (p_stage='reserved' AND r.reservation_id IS NOT NULL AND publication_f6.regeneration_reservation_binding_b1_v4(s,w,t,z,r) AND f.fence_id IS NULL)
 OR (p_stage='fenced' AND r.reservation_id IS NOT NULL AND f.fence_id IS NOT NULL AND publication_f6.regeneration_fence_binding_b1_v4(s,w,t,z,r,f)))
 AND (SELECT array_agg(x.kind ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due))=ARRAY['scheduled','preparing','prepare_started']
 AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(a.target,a.due,w.claimed_at,'preparing'))
 AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(a.target,a.due,z.started_at,'prepare_started'))
 AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due))=5
 AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due) AND i.recipe_hash=publication_f6.regeneration_item_sha_b1_v4(s,i.ordinal)
   AND i.account=s.account AND i.prompt=s.old_prompts[i.ordinal+1] AND i.payload IS NULL AND i.payload_hash IS NULL
   AND ((i.ordinal=0 AND i.route='cf_glm_flash' AND i.model='@cf/zai-org/glm-4.7-flash' AND i.seed IS NULL)
      OR (i.ordinal BETWEEN 1 AND 4 AND i.route='cf_flux_klein' AND i.model='@cf/black-forest-labs/flux-2-klein-4b' AND i.seed=s.new_seeds[i.ordinal]))
   AND (((p_stage='started' OR i.ordinal>0) AND i.status='planned' AND i.reserved_owner IS NULL AND i.reserved_at IS NULL AND i.utc_day IS NULL)
      OR (p_stage IN('reserved','fenced') AND i.ordinal=0 AND i.status='reserved' AND (i.reserved_owner,i.reserved_at,i.utc_day)=(w.claim_owner,r.reserved_at,r.utc_day))))=5
 AND ((p_stage='started' AND NOT EXISTS(SELECT FROM publication_f6.caption_attempt c WHERE (c.target,c.due)=(a.target,a.due)))
   OR (p_stage IN('reserved','fenced') AND (SELECT count(*) FROM publication_f6.caption_attempt c WHERE (c.target,c.due)=(a.target,a.due))=1
      AND EXISTS(SELECT FROM publication_f6.caption_attempt c WHERE (c.target,c.due,c.ordinal,c.rank,c.profile_hash,c.recipe_hash,c.route,c.provider,c.account_ref,c.model,c.owner,c.reserved_at,c.valid_until,c.state,c.atomic_rank0)=(a.target,a.due,0,0,r.profile_hash,r.item_hash,'cf_glm_flash','cloudflare',s.account,'@cf/zai-org/glm-4.7-flash',w.claim_owner,r.reserved_at,r.valid_until,'reserved',true)
      AND c.finished_at IS NULL AND c.stage IS NULL AND c.reason IS NULL AND c.handler_entered IS NULL AND c.http_status IS NULL)))
 AND NOT EXISTS(SELECT FROM publication_f6.appointment x WHERE (x.target,x.predecessor)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.retired_control x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM catruler_admin_prep.grant_v1 x WHERE (x.target,x.due)=(a.target,a.due)))
$f$;

-- All writes are by exact fixture worker definer functions. Existing worker tables
-- are not granted; trusted owner raw SQL drift is detectable, not assumed hostile.
CREATE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='B1 private witness immutable'; END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR session_user<>'catruler_queue_worker' OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user) THEN RAISE insufficient_privilege USING MESSAGE='B1 exact worker routine only'; END IF;
 RETURN NEW;
END $f$;
CREATE TRIGGER regeneration_attempt_immutable_b1_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_prepare_attempt_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4();
CREATE TRIGGER regeneration_attempt_truncate_b1_v4 BEFORE TRUNCATE ON publication_f6.regeneration_prepare_attempt_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4();
CREATE TRIGGER regeneration_start_immutable_b1_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_start_witness_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4();
CREATE TRIGGER regeneration_start_truncate_b1_v4 BEFORE TRUNCATE ON publication_f6.regeneration_start_witness_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4();
CREATE TRIGGER regeneration_reservation_immutable_b1_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_reservation_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4();
CREATE TRIGGER regeneration_reservation_truncate_b1_v4 BEFORE TRUNCATE ON publication_f6.regeneration_reservation_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4();
CREATE TRIGGER regeneration_fence_immutable_b1_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_dispatch_admission_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4();
CREATE TRIGGER regeneration_fence_truncate_b1_v4 BEFORE TRUNCATE ON publication_f6.regeneration_dispatch_admission_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_immutable_guard_b1_v4();

-- Exact stage final state and time at actual deferred evaluation. Require
-- prior committed stage witnesses, no manual same-transaction chaining.
CREATE FUNCTION publication_f6.regeneration_final_b1_v4() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;t publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_start_witness_v4%ROWTYPE;r publication_f6.regeneration_reservation_v4%ROWTYPE;f publication_f6.regeneration_dispatch_admission_v4%ROWTYPE;stage text;until_at timestamptz;written_xid text;
BEGIN
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO t FROM publication_f6.regeneration_prepare_attempt_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO z FROM publication_f6.regeneration_start_witness_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO r FROM publication_f6.regeneration_reservation_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 SELECT * INTO f FROM publication_f6.regeneration_dispatch_admission_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 IF TG_TABLE_NAME='regeneration_start_witness_v4' THEN stage='started';until_at=z.start_until;written_xid=z.start_xid;
 ELSIF TG_TABLE_NAME='regeneration_reservation_v4' THEN stage='reserved';until_at=r.valid_until;written_xid=r.reserve_xid;
 ELSIF TG_TABLE_NAME='regeneration_dispatch_admission_v4' THEN stage='fenced';until_at=f.fence_until;written_xid=f.fence_xid;
 ELSE RAISE check_violation USING MESSAGE='B1 unknown deferred stage';END IF;
 IF session_user<>'catruler_queue_worker' OR written_xid IS DISTINCT FROM pg_current_xact_id()::text OR until_at IS NULL
 OR (stage='started' AND NOT publication_f6.regeneration_start_identity_b1_v4(t))
 OR publication_f6.regeneration_shape_b1_v4(s,w,t,z,stage) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B1 deferred stage HOLD'; END IF;
 IF clock_timestamp()>=until_at OR (stage IN('reserved','fenced') AND (clock_timestamp() AT TIME ZONE 'UTC')::date IS DISTINCT FROM r.utc_day) THEN RAISE check_violation USING MESSAGE='B1 deferred stage HOLD';END IF;
 RETURN NULL;
END $f$;
CREATE CONSTRAINT TRIGGER regeneration_start_final_b1_v4 AFTER INSERT ON publication_f6.regeneration_start_witness_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_final_b1_v4();
CREATE CONSTRAINT TRIGGER regeneration_reservation_final_b1_v4 AFTER INSERT ON publication_f6.regeneration_reservation_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_final_b1_v4();
CREATE CONSTRAINT TRIGGER regeneration_fence_final_b1_v4 AFTER INSERT ON publication_f6.regeneration_dispatch_admission_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_final_b1_v4();

-- Narrow exact scope+claim lookup. Composite private values never returned to worker.
CREATE FUNCTION publication_f6.regeneration_claim_binding_b1_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT (s.target,s.due,s.scope_id,s.occurrence,s.plan_hash,s.request_id,s.approval_id,s.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest)
 AND (w.target,w.due,w.scope_id,w.scope_digest,w.new_recipe_sha,w.source_recipe_sha,w.epoch,w.group_id,w.account,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used,w.worker)=(s.target,s.due,s.scope_id,s.scope_digest,s.new_recipe_sha,s.source_recipe_sha,s.epoch,s.group_id,s.account,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used,'catruler_queue_worker')
$f$;
-- Creator reads committed scope/claim and unlocked current metadata only; no row locks or old payload.
CREATE FUNCTION publication_f6.begin_regeneration_prepare_b1_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_start_pid integer,p_start_xid text,p_start_backend_start timestamptz) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;t publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_start_witness_v4%ROWTYPE;r publication_f6.regeneration_reservation_v4%ROWTYPE;f publication_f6.regeneration_dispatch_admission_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL;END IF;

 n=clock_timestamp();xid=pg_current_xact_id()::text;
 IF p_start_pid IS NULL OR p_start_pid<=0 OR p_start_pid=pg_backend_pid() OR p_start_xid IS NULL OR p_start_xid !~ '^[1-9][0-9]{0,19}$' OR p_start_backend_start IS NULL OR NOT isfinite(p_start_backend_start) OR p_start_backend_start>n THEN RETURN NULL;END IF;
 IF p_start_xid::numeric>=xid::numeric OR xid::numeric-p_start_xid::numeric>=2147483648 THEN RETURN NULL;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_reservation_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO f FROM publication_f6.regeneration_dispatch_admission_v4 x WHERE (x.target,x.due)=(p_target,p_due);

 IF t.attempt_id IS NOT NULL OR z.start_id IS NOT NULL OR r.reservation_id IS NOT NULL OR f.fence_id IS NOT NULL OR w.claim_xid=xid OR publication_f6.regeneration_claim_shape_v4(s,w) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,least(w.lease_until,s.due,s.deadline));
 IF bound IS NULL OR n<s.prepare_at OR n<w.claimed_at THEN RETURN NULL;END IF;
 nonce=gen_random_uuid();
 INSERT INTO publication_f6.regeneration_prepare_attempt_v4(target,due,attempt_id,scope_id,scope_digest,claim_owner,claim_at,claim_lease,claim_deployment_until,quota_day,quota_used,worker,start_pid,start_xid,start_backend_start,creator_pid,creator_xid,nonce_sha,attempted_at,deployment_until,free_until,billing_until,attempt_until)
 VALUES(s.target,s.due,gen_random_uuid(),s.scope_id,s.scope_digest,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used,session_user,p_start_pid,p_start_xid,p_start_backend_start,pg_backend_pid(),xid,encode(sha256(uuid_send(nonce)),'hex'),n,p_deployment_until,p_free_until,p_billing_until,bound) ON CONFLICT DO NOTHING;
 IF NOT FOUND THEN RETURN NULL;END IF;
 IF clock_timestamp()>=bound THEN RAISE check_violation USING MESSAGE='B1 attempt boundary moved';END IF;
 RETURN nonce;
END $f$;

-- Exact reserved start xid and capability; separate committed creator first.
CREATE FUNCTION publication_f6.start_regeneration_prepare_b1_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;t publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_start_witness_v4%ROWTYPE;r publication_f6.regeneration_reservation_v4%ROWTYPE;f publication_f6.regeneration_dispatch_admission_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL;END IF;
 IF publication_f6.regeneration_lock_v4(p_target,p_due) IS NULL THEN RETURN NULL;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_reservation_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO f FROM publication_f6.regeneration_dispatch_admission_v4 x WHERE (x.target,x.due)=(p_target,p_due);

 IF  t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NOT NULL OR r.reservation_id IS NOT NULL OR f.fence_id IS NOT NULL
 OR publication_f6.regeneration_attempt_binding_b1_v4(s,w,t) IS DISTINCT FROM true OR publication_f6.regeneration_start_identity_b1_v4(t) IS DISTINCT FROM true OR publication_f6.regeneration_claim_shape_v4(s,w) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,t.attempt_until);IF bound IS NULL THEN RETURN NULL;END IF;
 INSERT INTO publication_f6.regeneration_start_witness_v4(target,due,start_id,attempt_id,scope_id,scope_digest,claim_owner,new_recipe_sha,start_pid,start_xid,start_backend_start,worker,started_at,deployment_until,free_until,billing_until,start_until)
 VALUES(s.target,s.due,gen_random_uuid(),t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,s.new_recipe_sha,t.start_pid,t.start_xid,t.start_backend_start,session_user,n,p_deployment_until,p_free_until,p_billing_until,bound) RETURNING * INTO z;
 UPDATE publication_f6.appointment a SET prepare_started=true WHERE (a.target,a.due,a.state,a.prepare_started)=(s.target,s.due,'preparing',false);
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='B1 start exact CAS';END IF;
 INSERT INTO publication_f6.generation_item(target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
 SELECT s.target,s.due,k::smallint,publication_f6.regeneration_item_sha_b1_v4(s,k),s.account,s.old_prompts[k+1],CASE WHEN k=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,CASE WHEN k=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,CASE WHEN k=0 THEN NULL ELSE s.new_seeds[k]::integer END FROM generate_series(0,4) k;
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>5 THEN RAISE check_violation USING MESSAGE='B1 exact planned rows';END IF;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(s.target,s.due,n,'prepare_started');
 IF publication_f6.regeneration_shape_b1_v4(s,w,t,z,'started') IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B1 final start HOLD';END IF;
 IF clock_timestamp()>=bound THEN RAISE check_violation USING MESSAGE='B1 final start HOLD';END IF;
 RETURN z.start_id;
END $f$;

-- Only ordinal zero is eligible. No earlier fake READY rows or provider consumer.
CREATE FUNCTION publication_f6.reserve_regeneration_caption_b1_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid,p_start_id uuid,p_ordinal integer) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;t publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_start_witness_v4%ROWTYPE;r publication_f6.regeneration_reservation_v4%ROWTYPE;f publication_f6.regeneration_dispatch_admission_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL;END IF;
 IF p_ordinal IS DISTINCT FROM 0 THEN RETURN NULL;END IF;
 IF publication_f6.regeneration_lock_v4(p_target,p_due) IS NULL THEN RETURN NULL;END IF;
 PERFORM i.ordinal FROM publication_f6.generation_item i WHERE (i.target,i.due)=(p_target,p_due) ORDER BY i.ordinal FOR UPDATE NOWAIT;
 PERFORM c.rank FROM publication_f6.caption_attempt c WHERE (c.target,c.due)=(p_target,p_due) ORDER BY c.rank FOR UPDATE NOWAIT;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_reservation_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO f FROM publication_f6.regeneration_dispatch_admission_v4 x WHERE (x.target,x.due)=(p_target,p_due);

 IF  t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NULL OR z.start_id IS DISTINCT FROM p_start_id OR z.start_xid=pg_current_xact_id()::text OR r.reservation_id IS NOT NULL OR f.fence_id IS NOT NULL OR publication_f6.regeneration_shape_b1_v4(s,w,t,z,'started') IS DISTINCT FROM true THEN RETURN NULL;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,z.start_until);IF bound IS NULL THEN RETURN NULL;END IF;
 nonce=gen_random_uuid();
 INSERT INTO publication_f6.regeneration_reservation_v4(target,due,reservation_id,start_id,attempt_id,scope_id,scope_digest,claim_owner,ordinal,item_hash,profile_hash,account,route,model,reservation_nonce_sha,reserved_at,utc_day,worker,reserve_xid,deployment_until,free_until,billing_until,valid_until)
 VALUES(s.target,s.due,gen_random_uuid(),z.start_id,t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,0,publication_f6.regeneration_item_sha_b1_v4(s,0),publication_f6.regeneration_caption_profile_b1_v4(s),s.account,'cf_glm_flash','@cf/zai-org/glm-4.7-flash',encode(sha256(uuid_send(nonce)),'hex'),n,(n AT TIME ZONE 'UTC')::date,session_user,pg_current_xact_id()::text,p_deployment_until,p_free_until,p_billing_until,bound) RETURNING * INTO r;
 UPDATE publication_f6.generation_item i SET status='reserved',reserved_at=n,utc_day=r.utc_day,reserved_owner=w.claim_owner WHERE (i.target,i.due,i.ordinal,i.status)=(s.target,s.due,0,'planned');
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='B1 rank0 exact CAS';END IF;
 INSERT INTO publication_f6.caption_attempt(target,due,rank,profile_hash,recipe_hash,route,provider,account_ref,model,owner,reserved_at,valid_until,state,atomic_rank0)
 VALUES(s.target,s.due,0,r.profile_hash,r.item_hash,r.route,'cloudflare',r.account,r.model,w.claim_owner,n,bound,'reserved',true);
 IF publication_f6.regeneration_shape_b1_v4(s,w,t,z,'reserved') IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B1 final reservation HOLD';END IF;
 IF clock_timestamp()>=bound OR (clock_timestamp() AT TIME ZONE 'UTC')::date<>r.utc_day THEN RAISE check_violation USING MESSAGE='B1 final reservation HOLD';END IF;
 RETURN nonce;
END $f$;

-- Synthetic database fence only. Receipt cannot authorize real wire/handler.
CREATE FUNCTION publication_f6.fence_regeneration_dispatch_b1_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer,p_deployment_until timestamptz,p_free_until timestamptz,p_billing_until timestamptz,p_attempt_nonce uuid,p_start_id uuid,p_reservation_nonce uuid,p_ordinal integer) RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;t publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_start_witness_v4%ROWTYPE;r publication_f6.regeneration_reservation_v4%ROWTYPE;f publication_f6.regeneration_dispatch_admission_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL;END IF;
 IF p_ordinal IS DISTINCT FROM 0 THEN RETURN NULL;END IF;
 IF publication_f6.regeneration_lock_v4(p_target,p_due) IS NULL THEN RETURN NULL;END IF;
 PERFORM i.ordinal FROM publication_f6.generation_item i WHERE (i.target,i.due)=(p_target,p_due) ORDER BY i.ordinal FOR UPDATE NOWAIT;
 PERFORM c.rank FROM publication_f6.caption_attempt c WHERE (c.target,c.due)=(p_target,p_due) ORDER BY c.rank FOR UPDATE NOWAIT;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN NULL;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_reservation_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO f FROM publication_f6.regeneration_dispatch_admission_v4 x WHERE (x.target,x.due)=(p_target,p_due);

 IF  t.attempt_id IS NULL OR p_attempt_nonce IS NULL OR t.nonce_sha<>encode(sha256(uuid_send(p_attempt_nonce)),'hex') OR z.start_id IS NULL OR z.start_id IS DISTINCT FROM p_start_id OR r.reservation_id IS NULL OR r.reserve_xid=pg_current_xact_id()::text OR p_reservation_nonce IS NULL OR r.reservation_nonce_sha<>encode(sha256(uuid_send(p_reservation_nonce)),'hex') OR f.fence_id IS NOT NULL OR publication_f6.regeneration_shape_b1_v4(s,w,t,z,'reserved') IS DISTINCT FROM true THEN RETURN NULL;END IF;
 n=clock_timestamp();bound=publication_f6.regeneration_bound_b1_v4(n,p_deployment_until,p_free_until,p_billing_until,r.valid_until);IF bound IS NULL OR (n AT TIME ZONE 'UTC')::date<>r.utc_day THEN RETURN NULL;END IF;
 INSERT INTO publication_f6.regeneration_dispatch_admission_v4(target,due,fence_id,reservation_id,start_id,attempt_id,scope_id,scope_digest,claim_owner,ordinal,item_hash,profile_hash,status,worker,fence_xid,fenced_at,deployment_until,free_until,billing_until,fence_until)
 VALUES(s.target,s.due,gen_random_uuid(),r.reservation_id,z.start_id,t.attempt_id,s.scope_id,s.scope_digest,w.claim_owner,0,r.item_hash,r.profile_hash,'fixture_only_fenced',session_user,pg_current_xact_id()::text,n,p_deployment_until,p_free_until,p_billing_until,bound) RETURNING * INTO f;
 IF publication_f6.regeneration_shape_b1_v4(s,w,t,z,'fenced') IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='B1 final fixture fence HOLD';END IF;
 IF clock_timestamp()>=bound OR (clock_timestamp() AT TIME ZONE 'UTC')::date<>r.utc_day THEN RAISE check_violation USING MESSAGE='B1 final fixture fence HOLD';END IF;
 RETURN f.fence_id;
END $f$;
CREATE FUNCTION publication_f6.report_regeneration_b1_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claim_at timestamptz,p_lease timestamptz,p_claim_deployment_until timestamptz,p_day date,p_used integer) RETURNS TABLE(stage text,within_window boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;t publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_start_witness_v4%ROWTYPE;r publication_f6.regeneration_reservation_v4%ROWTYPE;f publication_f6.regeneration_dispatch_admission_v4%ROWTYPE;n timestamptz;bound timestamptz;nonce uuid;xid text;changed integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR w.claim_owner IS NULL OR publication_f6.regeneration_claim_binding_b1_v4(s,w,p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_owner,p_claim_at,p_lease,p_claim_deployment_until,p_day,p_used) IS DISTINCT FROM true THEN RETURN;END IF;
 SELECT * INTO t FROM publication_f6.regeneration_prepare_attempt_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO z FROM publication_f6.regeneration_start_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO r FROM publication_f6.regeneration_reservation_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO f FROM publication_f6.regeneration_dispatch_admission_v4 x WHERE (x.target,x.due)=(p_target,p_due);

 n=clock_timestamp();
 IF t.attempt_id IS NULL THEN
  IF z.start_id IS NULL AND r.reservation_id IS NULL AND f.fence_id IS NULL AND publication_f6.regeneration_claim_shape_v4(s,w) IS TRUE THEN RETURN QUERY SELECT 'claim_only'::text,n<w.lease_until;ELSE RETURN QUERY SELECT 'drift_hold'::text,false;END IF;RETURN;
 END IF;
 IF publication_f6.regeneration_attempt_binding_b1_v4(s,w,t) IS DISTINCT FROM true THEN RETURN QUERY SELECT 'drift_hold'::text,false;RETURN;END IF;
 IF z.start_id IS NULL THEN
  IF r.reservation_id IS NULL AND f.fence_id IS NULL AND publication_f6.regeneration_claim_shape_v4(s,w) IS TRUE THEN RETURN QUERY SELECT 'attempt_fenced_db_only'::text,n<t.attempt_until;ELSE RETURN QUERY SELECT 'drift_hold'::text,false;END IF;RETURN;
 END IF;
 IF f.fence_id IS NOT NULL AND publication_f6.regeneration_shape_b1_v4(s,w,t,z,'fenced') IS TRUE THEN RETURN QUERY SELECT 'fixture_only_fenced'::text,n<f.fence_until AND (n AT TIME ZONE 'UTC')::date=r.utc_day;
 ELSIF f.fence_id IS NULL AND r.reservation_id IS NOT NULL AND publication_f6.regeneration_shape_b1_v4(s,w,t,z,'reserved') IS TRUE THEN RETURN QUERY SELECT 'reserved_db_only'::text,n<r.valid_until AND (n AT TIME ZONE 'UTC')::date=r.utc_day;
 ELSIF f.fence_id IS NULL AND r.reservation_id IS NULL AND publication_f6.regeneration_shape_b1_v4(s,w,t,z,'started') IS TRUE THEN RETURN QUERY SELECT 'started_db_only'::text,n<z.start_until;
 ELSE RETURN QUERY SELECT 'drift_hold'::text,false;END IF;
END $f$;

CREATE OR REPLACE FUNCTION publication_f6.derivative_appointment_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE allowed publication_f6.appointment%ROWTYPE; s publication_f6.reuse_execution_scope_v2%ROWTYPE;
        w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
        o publication_f6.reuse_material_origin_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE; b publication_f6.reuse_send_witness_v2%ROWTYPE;gs publication_f6.regeneration_scope_v4%ROWTYPE;gw publication_f6.regeneration_claim_witness_v4%ROWTYPE;gt publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;gz publication_f6.regeneration_start_witness_v4%ROWTYPE;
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

REVOKE ALL ON publication_f6.regeneration_prepare_attempt_v4,publication_f6.regeneration_start_witness_v4,publication_f6.regeneration_reservation_v4,publication_f6.regeneration_dispatch_admission_v4 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.regeneration_item_sha_b1_v4(publication_f6.regeneration_scope_v4,integer),
 publication_f6.regeneration_caption_profile_b1_v4(publication_f6.regeneration_scope_v4),
 publication_f6.regeneration_bound_b1_v4(timestamptz,timestamptz,timestamptz,timestamptz,timestamptz),
 publication_f6.regeneration_attempt_binding_b1_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_prepare_attempt_v4),
 publication_f6.regeneration_start_identity_b1_v4(publication_f6.regeneration_prepare_attempt_v4),
 publication_f6.regeneration_start_binding_b1_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_prepare_attempt_v4,publication_f6.regeneration_start_witness_v4),
 publication_f6.regeneration_reservation_binding_b1_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_prepare_attempt_v4,publication_f6.regeneration_start_witness_v4,publication_f6.regeneration_reservation_v4),
 publication_f6.regeneration_fence_binding_b1_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_prepare_attempt_v4,publication_f6.regeneration_start_witness_v4,publication_f6.regeneration_reservation_v4,publication_f6.regeneration_dispatch_admission_v4),
 publication_f6.regeneration_started_appointment_b1_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_prepare_attempt_v4,publication_f6.regeneration_start_witness_v4),
 publication_f6.regeneration_shape_b1_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_prepare_attempt_v4,publication_f6.regeneration_start_witness_v4,text),
 publication_f6.regeneration_immutable_guard_b1_v4(),
 publication_f6.regeneration_final_b1_v4(),
 publication_f6.regeneration_claim_binding_b1_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer),
 publication_f6.begin_regeneration_prepare_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,integer,text,timestamptz),
 publication_f6.start_regeneration_prepare_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid),
 publication_f6.reserve_regeneration_caption_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,integer),
 publication_f6.fence_regeneration_dispatch_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid,integer),
 publication_f6.report_regeneration_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION publication_f6.begin_regeneration_prepare_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,integer,text,timestamptz),
 publication_f6.start_regeneration_prepare_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid),
 publication_f6.reserve_regeneration_caption_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,integer),
 publication_f6.fence_regeneration_dispatch_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer,timestamptz,timestamptz,timestamptz,uuid,uuid,uuid,integer),
 publication_f6.report_regeneration_b1_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer) TO catruler_queue_worker;
COMMIT;
