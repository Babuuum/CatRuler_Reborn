-- D2R3: source-only exact R2 synthetic pre-TTL catalog. One durable copy
-- synthetic VK publication only; no host activation.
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
    RAISE check_violation USING MESSAGE='derivative reuse R3 unsupported synthetic baseline'; END IF;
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
 IF observed_catalog IS DISTINCT FROM '0e8dd640f9c731381dbe796e6e295ac02ed35176769d03a47edf1f94aa285f2e' THEN
    RAISE check_violation USING MESSAGE='derivative reuse R3 unsupported catalog'; END IF;
END $baseline$;

-- One immutable send witness, tied to the exact committed R2 origin.
CREATE TABLE publication_f6.reuse_send_witness_v2 (
 target text NOT NULL, due timestamptz NOT NULL,
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.reuse_execution_scope_v2(scope_id),
 scope_digest text NOT NULL, origin_id uuid NOT NULL UNIQUE REFERENCES publication_f6.reuse_material_origin_v2(origin_id),
 origin_digest text NOT NULL, occurrence uuid NOT NULL UNIQUE, plan_hash text NOT NULL,
 send_owner uuid NOT NULL UNIQUE, attempt uuid NOT NULL UNIQUE, invocation uuid NOT NULL UNIQUE,
 epoch integer NOT NULL, group_id bigint NOT NULL, source_post bigint NOT NULL,
 caption_sha text NOT NULL, frame_hashes text[] NOT NULL,
 claimed_at timestamptz NOT NULL, lease_until timestamptz NOT NULL, deployment_until timestamptz NOT NULL,
 claim_xid text NOT NULL UNIQUE, worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 PRIMARY KEY(target,due), FOREIGN KEY(target,due) REFERENCES publication_f6.reuse_material_origin_v2(target,due),
 CHECK(due<=claimed_at AND claimed_at<lease_until AND lease_until<=claimed_at+interval '120 seconds'
  AND lease_until<=deployment_until AND deployment_until<=claimed_at+interval '5 minutes')
);
CREATE FUNCTION publication_f6.reuse_send_witness_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='reuse send witness immutable'; END IF;
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2()
    OR NEW.claim_xid<>pg_current_xact_id()::text OR NEW.worker<>session_user THEN RAISE insufficient_privilege USING MESSAGE='reuse send witness exact routine only'; END IF;
 RETURN NEW;
END $f$;
CREATE TRIGGER reuse_send_witness_guard_v2 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.reuse_send_witness_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_witness_guard_v2();
CREATE TRIGGER reuse_send_witness_truncate_v2 BEFORE TRUNCATE ON publication_f6.reuse_send_witness_v2 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.reuse_send_witness_guard_v2();

CREATE FUNCTION publication_f6.reuse_send_lock_v2(p_target text,p_due timestamptz) RETURNS integer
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
 PERFORM 1 FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due)
  WHERE (a.target,a.due)=(p_target,p_due) FOR UPDATE OF a,r NOWAIT;
 IF NOT FOUND THEN RETURN NULL; END IF;
 RETURN limit_value;
END
$f$;

-- Metadata-only original proof; no original payload read. Recompute destination bytes.
CREATE FUNCTION publication_f6.reuse_send_binding_v2(b publication_f6.reuse_send_witness_v2) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT EXISTS(SELECT FROM publication_f6.reuse_execution_scope_v2 s
 JOIN publication_f6.reuse_claim_witness_v2 w USING(target,due)
 JOIN publication_f6.reuse_prepare_attempt_v2 t USING(target,due)
 JOIN publication_f6.reuse_material_origin_v2 o USING(target,due)
 JOIN publication_f6.appointment a USING(target,due)
 JOIN publication_f6.derivative_admission_v2 d USING(target,due)
 JOIN publication_f6.runtime_arm r USING(target,due)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.vk_identity_policy p ON (p.target,p.due,p.plan_hash,p.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 WHERE (s.target,s.due,s.scope_id,s.scope_digest,o.origin_id,o.origin_digest,s.occurrence,s.plan_hash,s.epoch,s.group_id,s.source_post,s.caption_sha,s.frame_hashes)
   =(b.target,b.due,b.scope_id,b.scope_digest,b.origin_id,b.origin_digest,b.occurrence,b.plan_hash,b.epoch,b.group_id,b.source_post,b.caption_sha,b.frame_hashes)
 AND publication_f6.reuse_historical_identity_r2_v2(s) AND publication_f6.reuse_origin_binding_r2_v2(s,w,t,o)
 AND (e.occurrence,e.plan_hash,e.epoch,e.prepare_at,e.deadline)=(s.occurrence,s.plan_hash,s.epoch,s.prepare_at,s.deadline)
 AND (p.policy_version,p.source_sha,p.source_tree,p.installed_oci)=(d.policy_version,d.source_sha,d.source_tree,d.installed_oci)
 AND r.enabled AND r.plan_hash=s.plan_hash AND a.predecessor=d.predecessor AND (a.prepare_at,a.deadline)=(s.prepare_at,s.deadline)
 AND b.lease_until=least(b.claimed_at+interval '120 seconds',s.deadline,b.deployment_until)
 AND a.prepare_started AND a.prep_attempts=1 AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
 AND a.caption IS NOT NULL AND length(btrim(a.caption))>0 AND encode(sha256(convert_to(a.caption,'UTF8')),'hex')=o.caption_sha
 AND a.frame_hashes=o.frame_hashes AND cardinality(a.frames)=4
 AND (SELECT count(*) FROM generate_series(1,4) k WHERE o.frame_hashes[k]=encode(sha256(a.frames[k]),'hex') AND o.frame_lengths[k]=octet_length(a.frames[k]) AND o.frame_lengths[k] BETWEEN 1 AND 1048576)=4
 AND NOT EXISTS(SELECT FROM publication_f6.generation_item x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.retired_control x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM catruler_admin_prep.grant_v1 x WHERE (x.target,x.due)=(a.target,a.due))
 )
$f$;

-- Bounded final census for each legitimate operation/commit. Existing stock
-- identity and vk_seal guards remain intact. This is not a claim that SQL can
-- authenticate a VK response against a malicious authorized worker.
CREATE FUNCTION publication_f6.reuse_send_shape_v2(b publication_f6.reuse_send_witness_v2,p_state text) RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $f$
DECLARE a publication_f6.appointment%ROWTYPE; saved_count integer; events text[]; wall publication_f6.vk_intent%ROWTYPE;
 opens integer; failures integer; read_count integer; obs_count integer; k integer; n integer;
BEGIN
 IF publication_f6.reuse_send_binding_v2(b) IS DISTINCT FROM true THEN RETURN false; END IF;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(b.target,b.due);
 IF NOT FOUND OR a.state<>p_state OR (a.owner,a.epoch,a.wall_group_id,a.lease_until) IS DISTINCT FROM (b.send_owner,b.epoch,b.group_id,b.lease_until)
 OR a.dispatch_started IS DISTINCT FROM (p_state IN ('intent','unknown','accepted','confirmed'))
 OR (a.post_id IS NOT NULL) IS DISTINCT FROM (p_state IN ('accepted','confirmed'))
 OR (a.accepted_at IS NOT NULL) IS DISTINCT FROM (p_state IN ('accepted','confirmed')) OR a.post_id=b.source_post THEN RETURN false; END IF;
 IF NOT EXISTS(SELECT FROM publication_f6.vk_run r WHERE (r.target,r.due,r.owner,r.attempt,r.epoch,r.group_id,r.lease_until,r.caption_hash)=(b.target,b.due,b.send_owner,b.attempt,b.epoch,b.group_id,b.lease_until,b.caption_sha)) THEN RETURN false; END IF;
 SELECT count(*) FILTER(WHERE i.saved),count(*) INTO saved_count,n FROM publication_f6.vk_item i WHERE (i.target,i.due)=(b.target,b.due) AND i.frame_hash=b.frame_hashes[i.ordinal];
 IF n<>4 OR EXISTS(SELECT FROM publication_f6.vk_item i WHERE (i.target,i.due)=(b.target,b.due) AND (i.saved IS DISTINCT FROM (i.ordinal<=saved_count)
 OR (i.saved AND EXISTS(SELECT FROM publication_f6.reuse_execution_scope_v2 s JOIN publication_f6.vk_item old ON (old.target,old.due)=(s.target,s.source_due)
 WHERE (s.target,s.due)=(b.target,b.due) AND old.saved AND (old.photo_owner,old.photo_id)=(i.photo_owner,i.photo_id))))) THEN RETURN false; END IF;
 IF EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(b.target,b.due) AND
   ((i.attempt,i.owner,i.epoch)<>(b.attempt,b.send_owner,b.epoch) OR i.reserved_at<b.claimed_at OR i.reserved_at>=b.lease_until OR i.finished_at>=b.lease_until)) THEN RETURN false; END IF;
 FOR k IN 1..4 LOOP
  IF k>saved_count+1 AND EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.ordinal)=(b.target,b.due,k)) THEN RETURN false; END IF;
  SELECT count(*) INTO n FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.ordinal,i.stage)=(b.target,b.due,k,'temp');
  IF EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.ordinal,i.stage)=(b.target,b.due,k,'temp') AND (i.seq>n OR (i.seq<n AND (i.finished_at IS NULL OR i.outcome<>'retryable_temp')))) THEN RETURN false; END IF;
  IF EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.ordinal,i.stage)=(b.target,b.due,k,'save')) AND NOT EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.ordinal,i.stage,i.seq)=(b.target,b.due,k,'temp',n) AND i.finished_at IS NOT NULL AND i.outcome='ok') THEN RETURN false; END IF;
  IF (k<=saved_count) IS DISTINCT FROM EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.ordinal,i.stage)=(b.target,b.due,k,'save') AND i.finished_at IS NOT NULL AND i.outcome='ok') THEN RETURN false; END IF;
 END LOOP;
 SELECT count(*) FILTER(WHERE finished_at IS NULL),count(*) FILTER(WHERE finished_at IS NOT NULL AND outcome NOT IN ('ok','retryable_temp')) INTO opens,failures FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(b.target,b.due);
 SELECT * INTO wall FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.stage)=(b.target,b.due,'wall');
 SELECT array_agg(e.kind ORDER BY e.seq) INTO events FROM publication_f6.event e WHERE (e.target,e.due)=(b.target,b.due);
 SELECT count(*) INTO read_count FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due)=(b.target,b.due);
 SELECT count(*) INTO obs_count FROM publication_f6.vk_identity_observation l WHERE (l.target,l.due)=(b.target,b.due);
 IF EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due)=(b.target,b.due) AND (l.invocation,l.attempt,l.owner,l.epoch,l.group_id,l.occurrence,l.plan_hash,l.known_post) IS DISTINCT FROM (b.invocation,b.attempt,b.send_owner,b.epoch,b.group_id,b.occurrence,b.plan_hash,a.post_id))
 OR EXISTS(SELECT FROM publication_f6.vk_identity_observation l WHERE (l.target,l.due)=(b.target,b.due) AND (l.invocation,l.attempt,l.owner,l.epoch,l.group_id,l.occurrence,l.plan_hash,l.known_post) IS DISTINCT FROM (b.invocation,b.attempt,b.send_owner,b.epoch,b.group_id,b.occurrence,b.plan_hash,a.post_id)) THEN RETURN false; END IF;
 IF NOT EXISTS(SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.kind,e.at)=(b.target,b.due,'uploading',b.claimed_at)) THEN RETURN false; END IF;
 IF p_state='uploading' THEN RETURN events=ARRAY['scheduled','preparing','prepare_started','ready','uploading'] AND wall.attempt IS NULL AND opens<=1 AND failures=0 AND read_count=0 AND obs_count=0;
 ELSIF p_state='upload_unknown' THEN RETURN events=ARRAY['scheduled','preparing','prepare_started','ready','uploading','upload_unknown'] AND wall.attempt IS NULL AND opens=0 AND saved_count<4 AND read_count=0 AND obs_count=0 AND (failures=1 OR EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.stage,i.seq,i.outcome)=(b.target,b.due,'temp',3,'retryable_temp') AND i.finished_at IS NOT NULL));
 ELSIF saved_count<>4 OR wall.attempt IS NULL THEN RETURN false;
 ELSIF p_state='intent' THEN RETURN events=ARRAY['scheduled','preparing','prepare_started','ready','uploading','intent'] AND opens=1 AND wall.finished_at IS NULL AND failures=0 AND read_count=0 AND obs_count=0;
 ELSIF p_state='unknown' THEN RETURN events=CASE WHEN wall.wire_started THEN ARRAY['scheduled','preparing','prepare_started','ready','uploading','intent','transport_started','unknown'] ELSE ARRAY['scheduled','preparing','prepare_started','ready','uploading','intent','unknown'] END AND opens=0 AND wall.finished_at IS NOT NULL AND wall.outcome<>'ok' AND read_count=0 AND obs_count=0;
 ELSIF p_state IN ('accepted','confirmed') THEN
  IF opens<>0 OR failures<>0 OR wall.outcome<>'ok' OR NOT wall.wire_started OR (wall.post_id,wall.finished_at) IS DISTINCT FROM (a.post_id,a.accepted_at) OR read_count>2 OR obs_count>1 THEN RETURN false; END IF;
  IF p_state='confirmed' THEN RETURN events=ARRAY['scheduled','preparing','prepare_started','ready','uploading','intent','transport_started','accepted','confirmed'] AND read_count=2 AND obs_count=1 AND EXISTS(SELECT FROM publication_f6.vk_identity_confirmed c WHERE (c.target,c.due,c.invocation,c.known_post)=(b.target,b.due,b.invocation,a.post_id)); END IF;
  RETURN events=ARRAY['scheduled','preparing','prepare_started','ready','uploading','intent','transport_started','accepted'] AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_observation i WHERE (i.target,i.due)=(b.target,b.due) AND i.publication_status='confirmed');
 END IF;
 RETURN false;
END $f$;

CREATE FUNCTION publication_f6.claim_reuse_send_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_until timestamptz,p_invocation uuid)
RETURNS TABLE(send_owner uuid,attempt uuid,epoch integer,group_id bigint,lease_until timestamptz,caption text,frames bytea[],source_post bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;w publication_f6.reuse_claim_witness_v2%ROWTYPE;
 t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;o publication_f6.reuse_material_origin_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE;
 b publication_f6.reuse_send_witness_v2%ROWTYPE;n timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() OR p_invocation IS NULL OR p_invocation='00000000-0000-0000-0000-000000000000' THEN RETURN; END IF;
 IF publication_f6.reuse_send_lock_v2(p_target,p_due) IS NULL THEN RETURN; END IF;
 n=clock_timestamp();
 IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT(n<p_current_until AND p_current_until<=n+interval '5 minutes') THEN RETURN; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND OR NOT(s.due<=n AND n<s.deadline) OR EXISTS(SELECT FROM publication_f6.reuse_send_witness_v2 x WHERE (x.target,x.due)=(s.target,s.due) OR x.invocation=p_invocation) THEN RETURN; END IF;
 SELECT * INTO w FROM publication_f6.reuse_claim_witness_v2 x WHERE (x.target,x.due)=(s.target,s.due);
 SELECT * INTO t FROM publication_f6.reuse_prepare_attempt_v2 x WHERE (x.target,x.due)=(s.target,s.due);
 SELECT * INTO o FROM publication_f6.reuse_material_origin_v2 x WHERE (x.target,x.due)=(s.target,s.due);
 IF w.claim_owner IS NULL OR t.attempt_id IS NULL OR o.origin_id IS NULL OR publication_f6.reuse_r2_shape_v2(s,w,t,o,'ready') IS DISTINCT FROM true THEN RETURN; END IF;
 INSERT INTO publication_f6.reuse_send_witness_v2(target,due,scope_id,scope_digest,origin_id,origin_digest,occurrence,plan_hash,send_owner,attempt,invocation,epoch,group_id,source_post,caption_sha,frame_hashes,claimed_at,lease_until,deployment_until,claim_xid,worker)
 VALUES(s.target,s.due,s.scope_id,s.scope_digest,o.origin_id,o.origin_digest,s.occurrence,s.plan_hash,gen_random_uuid(),gen_random_uuid(),p_invocation,s.epoch,s.group_id,s.source_post,s.caption_sha,s.frame_hashes,n,least(n+interval '120 seconds',s.deadline,p_current_until),p_current_until,pg_current_xact_id()::text,session_user)
 RETURNING * INTO b;
 UPDATE publication_f6.appointment x SET state='uploading',owner=b.send_owner,lease_until=b.lease_until WHERE (x.target,x.due)=(s.target,s.due) AND x.state='ready' RETURNING * INTO a;
 IF NOT FOUND THEN RAISE check_violation USING MESSAGE='reuse send claim lost'; END IF;
 INSERT INTO publication_f6.vk_run(target,due,owner,lease_until,epoch,attempt,group_id,caption_hash) VALUES(b.target,b.due,b.send_owner,b.lease_until,b.epoch,b.attempt,b.group_id,b.caption_sha);
 INSERT INTO publication_f6.vk_item(target,due,ordinal,frame_hash) SELECT b.target,b.due,k,b.frame_hashes[k] FROM generate_series(1,4) k;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(b.target,b.due,n,'uploading');
 IF clock_timestamp()>=b.lease_until OR publication_f6.reuse_send_shape_v2(b,'uploading') IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='reuse send claim final HOLD'; END IF;
 RETURN QUERY SELECT b.send_owner,b.attempt,b.epoch,b.group_id,b.lease_until,a.caption,a.frames,b.source_post;
END $f$;

-- Exact worker scoped lock before every existing VK consumer and wire. A
-- finite current proof narrows the immutable lease; never refresh or reclaim.
CREATE FUNCTION publication_f6.bind_reuse_send_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_until timestamptz,p_invocation uuid,p_owner uuid,p_attempt uuid,p_state text,p_stage text,p_ordinal integer,p_seq integer)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE b publication_f6.reuse_send_witness_v2%ROWTYPE;s publication_f6.reuse_execution_scope_v2%ROWTYPE;n timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() OR p_state NOT IN ('uploading','intent','accepted') THEN RETURN false; END IF;
 IF publication_f6.reuse_send_lock_v2(p_target,p_due) IS NULL THEN RETURN false; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN false; END IF;
 SELECT * INTO b FROM publication_f6.reuse_send_witness_v2 x WHERE (x.target,x.due,x.scope_id,x.invocation,x.send_owner,x.attempt)=(s.target,s.due,s.scope_id,p_invocation,p_owner,p_attempt);
 IF NOT FOUND THEN RETURN false; END IF;
 n=clock_timestamp();
 IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT (s.due<=n AND n<least(b.lease_until,p_current_until,s.deadline) AND p_current_until<=n+interval '5 minutes') OR publication_f6.reuse_send_shape_v2(b,p_state) IS DISTINCT FROM true THEN RETURN false; END IF;
 IF p_stage IS NULL THEN RETURN p_ordinal IS NULL AND p_seq IS NULL; END IF;
 IF p_stage='read' THEN RETURN p_state='accepted' AND p_ordinal=0 AND p_seq=1 AND EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.invocation,l.phase)=(b.target,b.due,b.invocation,'START')) AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.phase)=(b.target,b.due,'TERMINAL')); END IF;
 RETURN EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.stage,i.ordinal,i.seq,i.attempt,i.owner)=(b.target,b.due,p_stage,p_ordinal,p_seq,b.attempt,b.send_owner) AND i.finished_at IS NULL);
END $f$;

-- Read-only result: known post and exact content status stay separate. No
-- material or role secret, no re-read/resend authority and no write.
CREATE FUNCTION publication_f6.report_reuse_send_v2(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_until timestamptz)
RETURNS TABLE(state text,known_post bigint,content_status text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.reuse_execution_scope_v2%ROWTYPE;b publication_f6.reuse_send_witness_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE;n timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN; END IF;
 n=clock_timestamp();IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT (n<p_current_until AND p_current_until<=n+interval '5 minutes') THEN RETURN; END IF;
 SELECT * INTO s FROM publication_f6.reuse_execution_scope_v2 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN; END IF;
 SELECT * INTO b FROM publication_f6.reuse_send_witness_v2 x WHERE (x.target,x.due,x.scope_id)=(s.target,s.due,s.scope_id);
 IF NOT FOUND THEN RETURN; END IF;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(s.target,s.due);
 IF NOT FOUND OR publication_f6.reuse_send_shape_v2(b,a.state) IS DISTINCT FROM true THEN RETURN; END IF;
 RETURN QUERY SELECT a.state,a.post_id,coalesce((SELECT c.content_status FROM publication_f6.vk_identity_confirmed c WHERE (c.target,c.due,c.invocation)=(s.target,s.due,b.invocation)),'unverified'::text);
END $f$;

-- Deferred census on every relevant stock child mutation; unrelated rows
-- and stock routine bodies remain unchanged. Prior R1/R2 preparation has no
-- send witness and is still guarded by the R1/R2 constraints.
CREATE FUNCTION publication_f6.reuse_send_final_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE b publication_f6.reuse_send_witness_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE;
BEGIN
 SELECT * INTO b FROM publication_f6.reuse_send_witness_v2 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(b.target,b.due);
 IF NOT FOUND OR clock_timestamp()>=b.lease_until OR publication_f6.reuse_send_shape_v2(b,a.state) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='reuse send final census HOLD'; END IF;
 RETURN NULL;
END $f$;
CREATE CONSTRAINT TRIGGER reuse_send_witness_final_v2 AFTER INSERT ON publication_f6.reuse_send_witness_v2 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_final_v2();
CREATE CONSTRAINT TRIGGER reuse_send_appointment_final_v2 AFTER UPDATE ON publication_f6.appointment DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_final_v2();
CREATE CONSTRAINT TRIGGER reuse_send_run_final_v2 AFTER INSERT OR UPDATE ON publication_f6.vk_run DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_final_v2();
CREATE CONSTRAINT TRIGGER reuse_send_item_final_v2 AFTER INSERT OR UPDATE ON publication_f6.vk_item DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_final_v2();
CREATE CONSTRAINT TRIGGER reuse_send_intent_final_v2 AFTER INSERT OR UPDATE ON publication_f6.vk_intent DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_final_v2();
CREATE CONSTRAINT TRIGGER reuse_send_event_final_v2 AFTER INSERT OR UPDATE ON publication_f6.event DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_final_v2();
CREATE CONSTRAINT TRIGGER reuse_send_read_final_v2 AFTER INSERT ON publication_f6.vk_identity_read_lifecycle DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_final_v2();
CREATE CONSTRAINT TRIGGER reuse_send_observation_final_v2 AFTER INSERT ON publication_f6.vk_identity_observation DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.reuse_send_final_v2();
CREATE OR REPLACE FUNCTION publication_f6.derivative_appointment_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE allowed publication_f6.appointment%ROWTYPE; s publication_f6.reuse_execution_scope_v2%ROWTYPE;
        w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
        o publication_f6.reuse_material_origin_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE; b publication_f6.reuse_send_witness_v2%ROWTYPE;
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
    RAISE check_violation USING MESSAGE='derivative dormant/R3 appointment transition denied';
 END IF;
 RETURN NEW;
END
$f$;


REVOKE ALL ON publication_f6.reuse_send_witness_v2 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.reuse_send_lock_v2(text,timestamptz),publication_f6.reuse_send_witness_guard_v2(),publication_f6.reuse_send_binding_v2(publication_f6.reuse_send_witness_v2),publication_f6.reuse_send_shape_v2(publication_f6.reuse_send_witness_v2,text),publication_f6.reuse_send_final_v2(),publication_f6.claim_reuse_send_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz,uuid),publication_f6.bind_reuse_send_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz,uuid,uuid,uuid,text,text,integer,integer),publication_f6.report_reuse_send_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION publication_f6.claim_reuse_send_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz,uuid),publication_f6.bind_reuse_send_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz,uuid,uuid,uuid,text,text,integer,integer),publication_f6.report_reuse_send_v2(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz) TO catruler_queue_worker;
COMMIT;
