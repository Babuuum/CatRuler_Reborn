-- D2R4A: source-only exact raw R3 synthetic pre-TTL catalog. One durable copy
-- regeneration scope and one debit/claim only; no provider/runtime.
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
    RAISE check_violation USING MESSAGE='derivative regeneration R4A unsupported synthetic baseline'; END IF;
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
 IF observed_catalog IS DISTINCT FROM '721f9c09c269ad706637f00db44b874119cff8240de9918d36ffee5365822a70' THEN
    RAISE check_violation USING MESSAGE='derivative regeneration R4A unsupported catalog'; END IF;
END $baseline$;

-- Private archived prompt commitments; no direct worker data access.
CREATE TABLE publication_f6.regeneration_scope_v4 (
 target text NOT NULL,due timestamptz NOT NULL,
 scope_id uuid NOT NULL UNIQUE,scope_digest text NOT NULL UNIQUE CHECK(scope_digest~'^[0-9a-f]{64}$'),
 occurrence uuid NOT NULL UNIQUE,request_id uuid NOT NULL UNIQUE REFERENCES publication_f6.derivative_request_v1(request_id),
 request_digest text NOT NULL,approval_id uuid NOT NULL UNIQUE,approval_digest text NOT NULL,plan_hash text NOT NULL,
 app_owner uuid NOT NULL,app_channel uuid NOT NULL,epoch integer NOT NULL,group_id bigint NOT NULL,account text NOT NULL,photo_account text NOT NULL,
 prepare_at timestamptz NOT NULL,deadline timestamptz NOT NULL,source_due timestamptz NOT NULL,source_occurrence uuid NOT NULL,
 source_plan_hash text NOT NULL,source_invocation uuid NOT NULL,source_post bigint NOT NULL,source_recipe_sha text NOT NULL CHECK(source_recipe_sha~'^[0-9a-f]{64}$'),
 old_slot text NOT NULL CHECK(old_slot~'^[0-9]{8}-[0-9]{2}$'),old_prompts text[] NOT NULL,old_prompt_sha text[] NOT NULL,
 old_recipe_hashes text[] NOT NULL,old_seeds bigint[] NOT NULL,old_generation_owner uuid NOT NULL,old_profile_hash text NOT NULL,
 old_caption_winner smallint NOT NULL CHECK(old_caption_winner BETWEEN 0 AND 2),old_caption_meta_sha text NOT NULL,
 policy_approval_id uuid NOT NULL UNIQUE,policy_approval_digest text NOT NULL CHECK(policy_approval_digest~'^[0-9a-f]{64}$'),
 policy_observed_at timestamptz NOT NULL,policy_expires_at timestamptz NOT NULL,new_seeds bigint[] NOT NULL,new_recipe_sha text NOT NULL CHECK(new_recipe_sha~'^[0-9a-f]{64}$'),
 roster_sha text NOT NULL,observed_at timestamptz NOT NULL,expires_at timestamptz NOT NULL,sealed_at timestamptz NOT NULL,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.derivative_admission_v2(target,due),
 FOREIGN KEY(target,source_due) REFERENCES publication_f6.appointment(target,due),
 CHECK(cardinality(old_prompts)=5 AND cardinality(old_prompt_sha)=5 AND cardinality(old_recipe_hashes)=5 AND cardinality(old_seeds)=4 AND cardinality(new_seeds)=4),
 CHECK(account~'^[0-9a-f]{32}$' AND source_due<prepare_at AND observed_at<=policy_observed_at AND policy_observed_at<=sealed_at AND sealed_at<policy_expires_at AND policy_expires_at<=expires_at AND expires_at<=observed_at+interval '5 minutes' AND sealed_at<prepare_at)
);
CREATE TABLE publication_f6.regeneration_claim_witness_v4 (
 target text NOT NULL,due timestamptz NOT NULL,scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),scope_digest text NOT NULL,
 new_recipe_sha text NOT NULL,source_recipe_sha text NOT NULL,claim_owner uuid NOT NULL UNIQUE,worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 epoch integer NOT NULL,group_id bigint NOT NULL,account text NOT NULL,claimed_at timestamptz NOT NULL,lease_until timestamptz NOT NULL,deployment_until timestamptz NOT NULL CHECK(isfinite(deployment_until)),
 quota_day date NOT NULL,quota_used integer NOT NULL CHECK(quota_used>0),quota_limit integer NOT NULL CHECK(quota_limit>=quota_used),claim_xid text NOT NULL UNIQUE,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_scope_v4(target,due),
 CHECK(claimed_at<lease_until AND lease_until<=due AND lease_until<=deployment_until AND lease_until<=claimed_at+interval '150 seconds' AND deployment_until<=claimed_at+interval '5 minutes' AND quota_day=(claimed_at AT TIME ZONE 'UTC')::date)
);

-- Canonical v4 seed vector, owner/DB independently compute. No injected digest.
CREATE FUNCTION publication_f6.regeneration_seeds_v4(p_occurrence uuid,p_recipe text,p_old bigint[]) RETURNS bigint[]
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $f$
DECLARE chosen bigint[]:=ARRAY[]::bigint[];i integer;c integer;j integer;h bytea;acc bigint;candidate bigint;
BEGIN
 IF p_occurrence IS NULL OR p_recipe IS NULL OR p_recipe !~ '^[0-9a-f]{64}$' OR cardinality(p_old) IS DISTINCT FROM 4 OR (SELECT count(DISTINCT x) FROM unnest(p_old) x WHERE x BETWEEN 1 AND 2147483647)<>4 THEN RETURN NULL; END IF;
 FOR i IN 1..4 LOOP
  FOR c IN 0..31 LOOP
   h=sha256(convert_to('catruler-derivative-regenerate-seed-v4','UTF8')||decode('00','hex')||uuid_send(p_occurrence)||decode(p_recipe,'hex')||decode(lpad(to_hex(i),2,'0'),'hex')||int2send(c::smallint));
   acc=0;
   FOR j IN 0..31 LOOP acc=mod(acc*256+get_byte(h,j),2147483647); END LOOP;
   candidate=acc+1;
   IF NOT candidate=ANY(p_old) AND NOT candidate=ANY(chosen) THEN chosen=array_append(chosen,candidate); EXIT; END IF;
  END LOOP;
  IF cardinality(chosen)<>i THEN RETURN NULL; END IF;
 END LOOP;
 RETURN chosen;
END $f$;
CREATE FUNCTION publication_f6.regeneration_recipe_sha_v4(s publication_f6.regeneration_scope_v4) RETURNS text
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT encode(sha256(convert_to(replace(jsonb_build_array('catruler-derivative-regeneration-recipe-v4',4,s.source_recipe_sha,s.source_plan_hash,s.source_occurrence::text,s.old_slot,s.old_prompt_sha,
  jsonb_build_array('cloudflare-direct-free-v4',s.account,jsonb_build_array('text','cf_glm_flash','@cf/zai-org/glm-4.7-flash'),jsonb_build_array('image','cf_flux_klein','@cf/black-forest-labs/flux-2-klein-4b'),'no_fallback',2147483647),s.new_seeds,s.occurrence::text,s.plan_hash)::text,', ',','),'UTF8')),'hex')
$f$;

-- Metadata-only archive census: deliberately no appointment caption/frames or
-- generation_item.payload/payload_hash projection, even for old material.
CREATE FUNCTION publication_f6.regeneration_archive_meta_v4(p_target text,p_due timestamptz)
RETURNS TABLE(prompts text[],prompt_sha text[],recipe_hashes text[],seeds bigint[],generation_owner uuid,profile_hash text,winner smallint,caption_meta_sha text,recipe_sha text)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 WITH g AS (
  SELECT array_agg(i.prompt ORDER BY i.ordinal) prompts,array_agg(encode(sha256(convert_to(i.prompt,'UTF8')),'hex') ORDER BY i.ordinal) prompt_sha,
   array_agg(i.recipe_hash ORDER BY i.ordinal) recipe_hashes,array_agg(i.seed::bigint ORDER BY i.ordinal) FILTER(WHERE i.ordinal>0) seeds,
   (array_agg(i.reserved_owner ORDER BY i.ordinal))[1] generation_owner,(array_agg(i.account ORDER BY i.ordinal))[1] account,(array_agg(i.recipe_hash ORDER BY i.ordinal))[1] caption_recipe,
   jsonb_agg(jsonb_build_array(i.ordinal,i.recipe_hash,encode(sha256(convert_to(i.prompt,'UTF8')),'hex'),i.account,i.route,i.model,i.seed,i.reserved_owner) ORDER BY i.ordinal) recipe_meta
  FROM publication_f6.generation_item i WHERE (i.target,i.due)=(p_target,p_due)
  HAVING count(*)=5 AND count(DISTINCT i.recipe_hash)=5 AND count(DISTINCT i.reserved_owner)=1 AND count(DISTINCT i.account)=1 AND count(DISTINCT i.seed) FILTER(WHERE i.ordinal>0)=4
    AND bool_and(i.status='ready' AND octet_length(i.prompt) BETWEEN 1 AND 16384 AND length(btrim(i.prompt))>0 AND ((i.ordinal=0 AND i.seed IS NULL AND (i.route,i.model)=('cf_glm_flash','@cf/zai-org/glm-4.7-flash')) OR (i.ordinal>0 AND i.seed BETWEEN 1 AND 2147483647 AND (i.route,i.model)=('cf_flux_klein','@cf/black-forest-labs/flux-2-klein-4b'))))
 ), f0 AS (
  SELECT x.*,lag(x.finished_at) OVER(ORDER BY x.rank) prior_finished FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(p_target,p_due)
 ), f AS (
  SELECT (array_agg(x.profile_hash ORDER BY x.rank))[1] profile_hash,max(x.rank) FILTER(WHERE x.state='winner') AS winner,
   encode(sha256(convert_to(jsonb_agg(jsonb_build_array(x.rank,x.profile_hash,x.recipe_hash,x.route,x.provider,x.account_ref,x.model,x.state,x.owner,extract(epoch FROM x.reserved_at),extract(epoch FROM x.valid_until),extract(epoch FROM x.finished_at),x.stage,x.reason,x.handler_entered,x.http_status,x.atomic_rank0) ORDER BY x.rank)::text,'UTF8')),'hex') AS caption_meta_sha,
   jsonb_agg(jsonb_build_array(x.rank,x.profile_hash,x.recipe_hash,x.route,x.provider,x.account_ref,x.model,x.state) ORDER BY x.rank) fallback_meta
   FROM f0 x CROSS JOIN g JOIN publication_f6.appointment a ON (a.target,a.due)=(p_target,p_due)
   HAVING count(*) BETWEEN 1 AND 3 AND min(x.rank)=0 AND max(x.rank)=count(*)-1 AND count(*) FILTER(WHERE x.state='winner')=1 AND max(x.rank) FILTER(WHERE x.state='winner')=max(x.rank) AND count(DISTINCT x.profile_hash)=1
    AND bool_and(x.owner=g.generation_owner AND x.recipe_hash=g.caption_recipe AND x.state IN('skipped','unknown','winner') AND x.atomic_rank0=(x.rank=0) AND (x.rank<>0 OR x.state<>'skipped') AND x.finished_at IS NOT NULL AND x.reserved_at<=x.finished_at AND x.finished_at<x.valid_until AND x.finished_at<=a.accepted_at AND (x.rank=0 OR x.prior_finished<=x.reserved_at)
    AND ((x.rank=0 AND (x.route,x.provider,x.model,x.account_ref)=('cf_glm_flash','cloudflare','@cf/zai-org/glm-4.7-flash',g.account)) OR (x.rank=1 AND (x.route,x.provider,x.model)=('gigachat_2','gigachat','GigaChat-2')) OR (x.rank=2 AND (x.route,x.provider,x.model)=('or_glm53_free','open_router','z-ai/glm-5.3:free')))
    AND (x.state<>'winner' OR (x.account_ref<>'unprovisioned' AND x.handler_entered AND x.http_status BETWEEN 200 AND 299 AND x.reason='caption_accepted')))
 )
 SELECT g.prompts,g.prompt_sha,g.recipe_hashes,g.seeds,g.generation_owner,f.profile_hash,f.winner,f.caption_meta_sha,
 encode(sha256(convert_to(jsonb_build_array('derivative-recipe-v1',g.recipe_meta,f.fallback_meta)::text,'UTF8')),'hex') FROM g CROSS JOIN f
$f$;

-- Same scoped order, metadata rows only; no original material availability gate.
CREATE FUNCTION publication_f6.regeneration_lock_v4(p_target text,p_due timestamptz) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
DECLARE d publication_f6.derivative_admission_v2%ROWTYPE; original_due timestamptz;quota_cap integer;n integer;
BEGIN
 IF NOT publication_f6.reuse_fixture_v2() THEN RETURN NULL; END IF;
 PERFORM 1 FROM publication_f6.target t WHERE t.name=p_target FOR UPDATE NOWAIT;
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT * INTO d FROM publication_f6.derivative_admission_v2 x WHERE (x.target,x.due)=(p_target,p_due) AND x.mode='regenerate';
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT q.source_due INTO original_due FROM publication_f6.derivative_request_v1 q WHERE q.request_id=d.request_id AND q.mode='regenerate';
 IF NOT FOUND OR original_due>=p_due THEN RETURN NULL; END IF;
 SELECT p.daily_prep_limit INTO quota_cap FROM publication_f6.free_policy p WHERE p.account=d.generation_account FOR SHARE NOWAIT;
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT count(*) INTO n FROM publication_f6.appointment a WHERE a.target=p_target;
 IF n NOT BETWEEN 2 AND 336 OR n<>(SELECT count(*) FROM publication_f6.runtime_arm a WHERE a.target=p_target) THEN RETURN NULL; END IF;
 PERFORM 1 FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due) WHERE a.target=p_target AND a.due<>p_due ORDER BY a.due FOR UPDATE OF a,r NOWAIT;
 PERFORM i.ordinal FROM publication_f6.generation_item i WHERE (i.target,i.due)=(p_target,original_due) ORDER BY i.ordinal FOR UPDATE OF i NOWAIT;
 GET DIAGNOSTICS n=ROW_COUNT;IF n<>5 THEN RETURN NULL;END IF;
 PERFORM x.rank FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(p_target,original_due) ORDER BY x.rank FOR UPDATE OF x NOWAIT;
 GET DIAGNOSTICS n=ROW_COUNT;IF n NOT BETWEEN 1 AND 3 THEN RETURN NULL;END IF;
 PERFORM 1 FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due) WHERE (a.target,a.due)=(p_target,p_due) FOR UPDATE OF a,r NOWAIT;
 IF NOT FOUND THEN RETURN NULL;END IF;
 RETURN quota_cap;
END $f$;

CREATE FUNCTION publication_f6.regeneration_source_current_v4(s publication_f6.regeneration_scope_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT EXISTS(SELECT FROM publication_f6.derivative_admission_v2 d
 JOIN publication_f6.derivative_request_v1 q USING(request_id)
 JOIN publication_f6.target t ON t.name=d.target
 JOIN publication_f6.vk_identity_confirmed c ON (c.target,c.due,c.occurrence,c.known_post,c.invocation,c.plan_hash,c.policy_version,c.source_sha,c.source_tree,c.installed_oci,c.group_id,c.content_status)
 =(q.source_target,q.source_due,q.source_occurrence,q.source_post,q.source_invocation,q.source_plan_hash,q.source_policy_version,q.source_sha,q.source_tree,q.installed_oci,q.source_group,q.source_content_status)
 CROSS JOIN LATERAL publication_f6.regeneration_archive_meta_v4(q.source_target,q.source_due) m
 WHERE (d.target,d.due,d.occurrence,d.request_id,d.request_digest,d.approval_id,d.approval_digest,d.plan_hash,d.app_owner,d.app_channel,d.epoch,d.group_id,d.generation_account,d.photo_account,d.prepare_at,d.deadline,d.observed_at,d.expires_at)
 =(s.target,s.due,s.occurrence,s.request_id,s.request_digest,s.approval_id,s.approval_digest,s.plan_hash,s.app_owner,s.app_channel,s.epoch,s.group_id,s.account,s.photo_account,s.prepare_at,s.deadline,s.observed_at,s.expires_at)
 AND d.mode='regenerate' AND q.mode='regenerate' AND d.admitted_at<=s.sealed_at
 AND (q.source_target,q.source_due,q.source_occurrence,q.source_plan_hash,q.source_invocation,q.source_post,q.source_recipe_sha)=(s.target,s.source_due,s.source_occurrence,s.source_plan_hash,s.source_invocation,s.source_post,s.source_recipe_sha)
 AND q.source_sha='d5827590af9de6434fee1e71c93ef155205b175a' AND q.source_tree='ec240f2208d348a98e35496c8207ef85c46d3500'
 AND q.source_material_sha IS NULL AND (t.epoch,t.wall_group_id,t.free_account,t.free_model,t.armed,t.legacy_stopped,t.restore_verified,t.bridge_fixture)=(s.epoch,s.group_id,s.account,'cf_flux_klein',true,true,true,false)
 AND (m.prompts,m.prompt_sha,m.recipe_hashes,m.seeds,m.generation_owner,m.profile_hash,m.winner,m.caption_meta_sha,m.recipe_sha)=(s.old_prompts,s.old_prompt_sha,s.old_recipe_hashes,s.old_seeds,s.old_generation_owner,s.old_profile_hash,s.old_caption_winner,s.old_caption_meta_sha,s.source_recipe_sha)
 AND NOT EXISTS(SELECT FROM publication_f6.generation_item i WHERE (i.target,i.due)=(s.target,s.source_due) AND i.account<>s.account)
 AND s.old_slot=to_char(s.source_due AT TIME ZONE 'Europe/Moscow','YYYYMMDD-HH24')
 AND s.new_seeds=publication_f6.regeneration_seeds_v4(s.occurrence,s.source_recipe_sha,s.old_seeds)
 AND s.new_recipe_sha=publication_f6.regeneration_recipe_sha_v4(s)
 AND publication_f6.reuse_roster_sha_v2(s.target,s.due)=s.roster_sha
 AND NOT EXISTS(SELECT FROM publication_f6.reuse_execution_scope_v2 r WHERE (r.target,r.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.reuse_claim_witness_v2 r WHERE (r.target,r.due)=(s.target,s.due))
 )
$f$;

-- Common pristine state and exact old/dest policy. No D2 material view or raw
-- source availability check in this new path. Stock/D2 views unchanged.
CREATE FUNCTION publication_f6.regeneration_slot_shape_v4(s publication_f6.regeneration_scope_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_source_current_v4(s) AND EXISTS(
 SELECT FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
 JOIN publication_f6.expiry_scope e USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.derivative_admission_v2 d USING(target,due)
 WHERE (a.target,a.due)=(s.target,s.due)
 AND (e.occurrence,e.plan_hash,e.epoch,e.prepare_at,e.deadline)=(s.occurrence,s.plan_hash,s.epoch,s.prepare_at,s.deadline)
 AND (p.policy_version,p.source_sha,p.source_tree,p.installed_oci)=(d.policy_version,d.source_sha,d.source_tree,d.installed_oci)
 AND r.enabled AND r.plan_hash=s.plan_hash AND a.predecessor=d.predecessor AND (a.prepare_at,a.deadline)=(s.prepare_at,s.deadline)
 AND NOT a.prepare_started AND NOT a.dispatch_started AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
 AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.post_id IS NULL AND a.accepted_at IS NULL
 AND NOT EXISTS(SELECT FROM publication_f6.appointment x WHERE (x.target,x.predecessor)=(a.target,a.due))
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
CREATE FUNCTION publication_f6.regeneration_pending_v4(s publication_f6.regeneration_scope_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_slot_shape_v4(s) AND EXISTS(SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(s.target,s.due)
 AND a.state='pending' AND a.owner IS NULL AND a.epoch IS NULL AND a.wall_group_id IS NULL AND a.lease_until IS NULL AND a.prep_attempts=0
 AND (SELECT array_agg(x.kind ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due))=ARRAY['scheduled'])
$f$;
CREATE FUNCTION publication_f6.regeneration_claim_shape_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_slot_shape_v4(s) AND EXISTS(SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(s.target,s.due)
 AND (w.target,w.due,w.scope_id,w.scope_digest,w.new_recipe_sha,w.source_recipe_sha,w.epoch,w.group_id,w.account)=(s.target,s.due,s.scope_id,s.scope_digest,s.new_recipe_sha,s.source_recipe_sha,s.epoch,s.group_id,s.account)
 AND (a.state,a.owner,a.epoch,a.wall_group_id,a.lease_until,a.prep_attempts)=('preparing',w.claim_owner,w.epoch,w.group_id,w.lease_until,1)
 AND (SELECT array_agg(x.kind ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due))=ARRAY['scheduled','preparing']
 AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(a.target,a.due,w.claimed_at,'preparing')))
$f$;

CREATE FUNCTION publication_f6.regeneration_scope_guard_v4() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='regeneration scope immutable'; END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR current_user<>session_user OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user) THEN RAISE insufficient_privilege USING MESSAGE='regeneration exact fixture owner only'; END IF;
 IF publication_f6.regeneration_lock_v4(NEW.target,NEW.due) IS NULL THEN RAISE check_violation USING MESSAGE='regeneration lock HOLD'; END IF;
 NEW.scope_id=gen_random_uuid();NEW.sealed_at=clock_timestamp();
 IF NOT (NEW.observed_at<=NEW.policy_observed_at AND NEW.policy_observed_at<=NEW.sealed_at AND NEW.sealed_at<NEW.policy_expires_at AND NEW.policy_expires_at<=NEW.expires_at AND NEW.expires_at<=NEW.observed_at+interval '5 minutes' AND NEW.sealed_at<NEW.prepare_at)
 OR publication_f6.regeneration_pending_v4(NEW) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='regeneration exact metadata seal HOLD'; END IF;
 NEW.scope_digest=encode(sha256(convert_to(jsonb_build_array('regeneration-execution-scope-v4',NEW.scope_id,NEW.target,extract(epoch FROM NEW.due),NEW.occurrence,NEW.request_id,NEW.request_digest,NEW.approval_id,NEW.approval_digest,NEW.plan_hash,
 NEW.app_owner,NEW.app_channel,NEW.epoch,NEW.group_id,NEW.account,NEW.photo_account,extract(epoch FROM NEW.prepare_at),extract(epoch FROM NEW.deadline),extract(epoch FROM NEW.source_due),NEW.source_occurrence,NEW.source_plan_hash,NEW.source_invocation,NEW.source_post,NEW.source_recipe_sha,
 NEW.old_slot,NEW.old_prompt_sha,NEW.old_recipe_hashes,NEW.old_seeds,NEW.old_generation_owner,NEW.old_profile_hash,NEW.old_caption_winner,NEW.old_caption_meta_sha,
 NEW.policy_approval_id,NEW.policy_approval_digest,extract(epoch FROM NEW.policy_observed_at),extract(epoch FROM NEW.policy_expires_at),NEW.new_seeds,NEW.new_recipe_sha,NEW.roster_sha,extract(epoch FROM NEW.observed_at),extract(epoch FROM NEW.expires_at),extract(epoch FROM NEW.sealed_at))::text,'UTF8')),'hex');
 RETURN NEW;
END $f$;
CREATE TRIGGER regeneration_scope_guard_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_scope_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_scope_guard_v4();
CREATE TRIGGER regeneration_scope_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_scope_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_scope_guard_v4();
CREATE FUNCTION publication_f6.regeneration_witness_guard_v4() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='regeneration claim witness immutable'; END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR session_user<>'catruler_queue_worker' OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user) THEN RAISE insufficient_privilege USING MESSAGE='regeneration exact worker routine only'; END IF;
 IF NEW.claim_xid<>pg_current_xact_id()::text OR NEW.worker<>session_user OR NOT EXISTS(SELECT FROM publication_f6.regeneration_scope_v4 s JOIN publication_f6.prep_budget b ON (b.account,b.utc_day)=(s.account,NEW.quota_day)
 WHERE (s.target,s.due,s.scope_id,s.scope_digest,s.new_recipe_sha,s.source_recipe_sha,s.epoch,s.group_id,s.account)=(NEW.target,NEW.due,NEW.scope_id,NEW.scope_digest,NEW.new_recipe_sha,NEW.source_recipe_sha,NEW.epoch,NEW.group_id,NEW.account)
 AND publication_f6.regeneration_pending_v4(s) AND s.prepare_at<=NEW.claimed_at AND NEW.claimed_at<NEW.lease_until AND NEW.lease_until=least(NEW.claimed_at+interval '150 seconds',s.due,s.deadline,NEW.deployment_until) AND clock_timestamp()<NEW.lease_until AND b.used=NEW.quota_used)
 THEN RAISE check_violation USING MESSAGE='regeneration witness exact claim HOLD'; END IF;
 RETURN NEW;
END $f$;
CREATE TRIGGER regeneration_witness_guard_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_claim_witness_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_witness_guard_v4();
CREATE TRIGGER regeneration_witness_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_claim_witness_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_witness_guard_v4();
CREATE FUNCTION publication_f6.regeneration_final_v4() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;
BEGIN
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 IF NOT FOUND THEN RETURN NULL;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(w.target,w.due);
 IF NOT FOUND OR clock_timestamp()>=w.lease_until OR publication_f6.regeneration_claim_shape_v4(s,w) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='regeneration deferred claim HOLD';END IF;
 RETURN NULL;
END $f$;
CREATE CONSTRAINT TRIGGER regeneration_claim_final_v4 AFTER INSERT ON publication_f6.regeneration_claim_witness_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_final_v4();
CREATE FUNCTION publication_f6.claim_regeneration_r4a_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_deployment_until timestamptz)
RETURNS TABLE(result text,claim_owner uuid,claimed_at timestamptz,lease_until timestamptz,deployment_until timestamptz,quota_day date,quota_used integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE; w publication_f6.regeneration_claim_witness_v4%ROWTYPE;
    quota_cap integer; spent integer; stamp timestamptz; after_stamp timestamptz; day date; n integer;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN; END IF;
 -- Current deployment timestamp is a restriction only, NEVER authority.
 -- R4A controlled synthetic caller only; actual provider/Runtime future.
 stamp=clock_timestamp();
 IF p_current_deployment_until IS NULL OR NOT isfinite(p_current_deployment_until)
   OR NOT (stamp<p_current_deployment_until AND p_current_deployment_until<=stamp+interval '5 minutes') THEN RETURN; END IF;
 quota_cap=publication_f6.regeneration_lock_v4(p_target,p_due);
 IF quota_cap IS NULL OR quota_cap<=0 THEN RETURN; END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x
 WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)
     =(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND OR EXISTS(SELECT FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(p_target,p_due))
   OR publication_f6.regeneration_pending_v4(s) IS DISTINCT FROM true THEN RETURN; END IF;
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
 THEN RAISE check_violation USING MESSAGE='regeneration claim boundary moved'; END IF;
 INSERT INTO publication_f6.regeneration_claim_witness_v4(target,due,scope_id,scope_digest,new_recipe_sha,source_recipe_sha,claim_owner,worker,epoch,group_id,account,claimed_at,lease_until,deployment_until,quota_day,quota_used,quota_limit,claim_xid)
 VALUES(s.target,s.due,s.scope_id,s.scope_digest,s.new_recipe_sha,s.source_recipe_sha,gen_random_uuid(),session_user,s.epoch,s.group_id,s.account,after_stamp,
   least(after_stamp+interval '150 seconds',s.due,p_current_deployment_until,s.deadline),p_current_deployment_until,day,spent,quota_cap,pg_current_xact_id()::text)
 RETURNING * INTO w;
 UPDATE publication_f6.appointment a SET state='preparing',owner=w.claim_owner,epoch=w.epoch,wall_group_id=w.group_id,lease_until=w.lease_until,prep_attempts=1
   WHERE (a.target,a.due,a.state)=(s.target,s.due,'pending');
 GET DIAGNOSTICS n=ROW_COUNT;
 IF n<>1 THEN RAISE check_violation USING MESSAGE='regeneration claim exact appointment CAS'; END IF;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(s.target,s.due,w.claimed_at,'preparing');
 IF publication_f6.regeneration_claim_shape_v4(s,w) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='regeneration claim final proof HOLD'; END IF;
 RETURN QUERY SELECT 'regen-prep-claimed-r4a'::text,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used;
END
$f$;

-- Read-only current receipt. An unknown ACK never triggers another debit.
CREATE FUNCTION publication_f6.proof_regeneration_r4a_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text)
RETURNS TABLE(result text,claim_owner uuid,claimed_at timestamptz,lease_until timestamptz,deployment_until timestamptz,quota_day date,quota_used integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE; w publication_f6.regeneration_claim_witness_v4%ROWTYPE; n timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN; END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x
 WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)
     =(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN; END IF;
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 n=clock_timestamp();
 IF NOT FOUND OR NOT (s.prepare_at<=w.claimed_at AND w.claimed_at<=n AND n<w.lease_until AND w.lease_until<=s.due)
    OR publication_f6.regeneration_claim_shape_v4(s,w) IS DISTINCT FROM true THEN RETURN; END IF;
 RETURN QUERY SELECT 'regen-prep-current-r4a'::text,w.claim_owner,w.claimed_at,w.lease_until,w.deployment_until,w.quota_day,w.quota_used;
END
$f$;
CREATE FUNCTION publication_f6.verify_regeneration_r4a_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_owner uuid,p_claimed_at timestamptz,p_lease timestamptz,p_deployment_until timestamptz,p_day date,p_used integer)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
 SELECT EXISTS(SELECT FROM publication_f6.proof_regeneration_r4a_v4(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest) p
  WHERE (p.claim_owner,p.claimed_at,p.lease_until,p.deployment_until,p.quota_day,p.quota_used)=(p_owner,p_claimed_at,p_lease,p_deployment_until,p_day,p_used))
$f$;

CREATE OR REPLACE FUNCTION publication_f6.derivative_appointment_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE allowed publication_f6.appointment%ROWTYPE; s publication_f6.reuse_execution_scope_v2%ROWTYPE;
        w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
        o publication_f6.reuse_material_origin_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE; b publication_f6.reuse_send_witness_v2%ROWTYPE;gs publication_f6.regeneration_scope_v4%ROWTYPE;gw publication_f6.regeneration_claim_witness_v4%ROWTYPE;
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



REVOKE ALL ON publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.regeneration_seeds_v4(uuid,text,bigint[]),publication_f6.regeneration_recipe_sha_v4(publication_f6.regeneration_scope_v4),publication_f6.regeneration_archive_meta_v4(text,timestamptz),publication_f6.regeneration_lock_v4(text,timestamptz),publication_f6.regeneration_source_current_v4(publication_f6.regeneration_scope_v4),publication_f6.regeneration_slot_shape_v4(publication_f6.regeneration_scope_v4),publication_f6.regeneration_pending_v4(publication_f6.regeneration_scope_v4),publication_f6.regeneration_claim_shape_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4),publication_f6.regeneration_scope_guard_v4(),publication_f6.regeneration_witness_guard_v4(),publication_f6.regeneration_final_v4(),publication_f6.claim_regeneration_r4a_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),publication_f6.proof_regeneration_r4a_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text),publication_f6.verify_regeneration_r4a_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION publication_f6.claim_regeneration_r4a_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),publication_f6.proof_regeneration_r4a_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text),publication_f6.verify_regeneration_r4a_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,uuid,timestamptz,timestamptz,timestamptz,date,integer) TO catruler_queue_worker;
COMMIT;
