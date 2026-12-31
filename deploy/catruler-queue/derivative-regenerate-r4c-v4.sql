-- D2R4C: source-only exact raw B2 synthetic pre-TTL catalog; mock-only generated-material send protocol, no live.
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
    RAISE check_violation USING MESSAGE='derivative regeneration R4C unsupported synthetic baseline'; END IF;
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
 IF observed_catalog IS DISTINCT FROM '5817994e38111ac87aadfb6bfd46e73bc34547c814e43bbf960952282327ecd5' THEN
    RAISE check_violation USING MESSAGE='derivative regeneration R4C unsupported catalog'; END IF;
END $baseline$;

-- Exact historical positive source identity and both complete ref sets.
-- Reads only old metadata, not old appointment caption/frames or item payload.
CREATE FUNCTION publication_f6.regeneration_r4c_source_v4(s publication_f6.regeneration_scope_v4)
RETURNS TABLE(source_descriptor jsonb,source_digest text,saved_flat bigint[],observed_flat bigint[],union_flat bigint[])
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
 WITH c AS (
  SELECT i.*,a.frame_hashes AS old_hashes
  FROM publication_f6.vk_identity_confirmed ic
  JOIN publication_f6.vk_identity_observation i ON (i.target,i.due,i.invocation)=(ic.target,ic.due,ic.invocation)
  JOIN publication_f6.appointment a ON (a.target,a.due)=(ic.target,ic.due)
  JOIN publication_f6.vk_run r ON (r.target,r.due,r.attempt,r.owner,r.epoch,r.group_id,r.caption_hash,r.lease_until)=(i.target,i.due,i.attempt,i.owner,i.epoch,i.group_id,i.caption_sha,a.lease_until)
  JOIN publication_f6.vk_intent v ON (v.target,v.due,v.attempt,v.owner,v.epoch,v.stage,v.ordinal,v.seq,v.outcome,v.wire_started,v.post_id,v.reserved_at,v.finished_at)=(i.target,i.due,i.attempt,i.owner,i.epoch,'wall',0,1,'ok',true,i.known_post,i.wall_reserved_at,i.wall_finished_at)
  WHERE (ic.target,ic.due,ic.occurrence,ic.plan_hash,ic.invocation,ic.known_post,ic.group_id,ic.policy_version)=(s.target,s.source_due,s.source_occurrence,s.source_plan_hash,s.source_invocation,s.source_post,s.group_id,1)
  AND i.publication_status='confirmed' AND i.proof_bits=15 AND ic.caption_sha=i.caption_sha AND a.accepted_at=i.accepted_at AND i.accepted_at=i.wall_finished_at
  AND a.frame_hashes IS NOT NULL AND cardinality(a.frame_hashes)=4 AND publication_f6.vk_identity_refs_valid(i.observed_refs)
  AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due,e.kind)=(i.target,i.due,'accepted'))=1
  AND EXISTS(SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.kind,e.at)=(i.target,i.due,'accepted',i.accepted_at))
  AND (SELECT count(*) FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due)=(i.target,i.due))=2
  AND (SELECT count(*) FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.invocation,l.slot,l.occurrence,l.plan_hash,l.attempt,l.owner,l.epoch,l.group_id,l.known_post,l.expected_ref_digest,l.caption_sha,l.wall_reserved_at,l.wall_finished_at,l.accepted_at,l.started_at)=(i.target,i.due,i.invocation,i.slot,i.occurrence,i.plan_hash,i.attempt,i.owner,i.epoch,i.group_id,i.known_post,i.expected_ref_digest,i.caption_sha,i.wall_reserved_at,i.wall_finished_at,i.accepted_at,i.read_started_at)
   AND ((l.phase='START' AND l.status='started' AND l.at=i.read_started_at) OR (l.phase='TERMINAL' AND l.status='recorded_confirmed' AND l.at=i.observed_at)))=2
  AND publication_f6.regeneration_source_current_v4(s)
 ), saved AS (
  SELECT array_agg(v.ref ORDER BY v.ordinal,v.n) AS flat,sha256(string_agg(int8send(v.ref),''::bytea ORDER BY v.ordinal,v.n)) AS ref_digest
  FROM c CROSS JOIN LATERAL (SELECT i.ordinal,n,CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END AS ref
   FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n
   WHERE (i.target,i.due)=(c.target,c.due) AND i.saved AND i.frame_hash=c.old_hashes[i.ordinal]) v
 ), exact AS (
  SELECT c.*,saved.flat AS saved_refs FROM c CROSS JOIN saved
  WHERE publication_f6.vk_identity_refs_valid(saved.flat) AND saved.ref_digest=c.expected_ref_digest
   AND (SELECT count(*) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(c.target,c.due))=4
   AND (SELECT count(*) FROM unnest(c.old_hashes) h WHERE h~'^[0-9a-f]{64}$')=4
   AND ((c.observed_refs=saved.flat AND c.content_status='exact_ref_match') OR (c.observed_refs<>saved.flat AND c.content_status='unverified'))
 ), refs_union AS (
  SELECT DISTINCT p.owner,p.photo FROM exact e CROSS JOIN LATERAL (
    SELECT e.saved_refs[k] AS owner,e.saved_refs[k+1] AS photo FROM generate_series(1,7,2) k
    UNION ALL SELECT e.observed_refs[k],e.observed_refs[k+1] FROM generate_series(1,7,2) k
  ) p
 ), u AS (
  SELECT jsonb_agg(jsonb_build_array(owner,photo) ORDER BY owner,photo) AS nested,
         (SELECT array_agg(CASE n WHEN 1 THEN r.owner ELSE r.photo END ORDER BY r.owner,r.photo,n) FROM refs_union r CROSS JOIN generate_series(1,2) n) AS flat,
         count(*) AS count FROM refs_union
 ), descriptor AS (
  SELECT jsonb_build_array('catruler-regeneration-r4c-source-identity-v4',e.target,to_char(e.due AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),e.occurrence::text,e.plan_hash,e.invocation::text,e.known_post,e.group_id,e.caption_sha,e.publication_status,e.content_status,e.attempt::text,e.owner::text,
    (SELECT jsonb_agg(jsonb_build_array(e.saved_refs[k],e.saved_refs[k+1]) ORDER BY k) FROM generate_series(1,7,2) k),
    e.old_hashes,(SELECT jsonb_agg(jsonb_build_array(e.observed_refs[k],e.observed_refs[k+1]) ORDER BY k) FROM generate_series(1,7,2) k),encode(e.expected_ref_digest,'hex'),u.nested) AS value,
    e.saved_refs,e.observed_refs,u.flat AS union_refs
  FROM exact e CROSS JOIN u WHERE u.count BETWEEN 4 AND 8
 )
 SELECT value,encode(sha256(convert_to(replace(value::text,', ',','),'UTF8')),'hex'),saved_refs,observed_refs,union_refs FROM descriptor
$f$;

CREATE TABLE publication_f6.regeneration_r4c_publication_scope_v4 (
 target text NOT NULL,due timestamptz NOT NULL,publication_scope_id uuid NOT NULL UNIQUE,
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),
 protocol_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(protocol_id),
 scope_digest text NOT NULL,occurrence uuid NOT NULL UNIQUE,request_id uuid NOT NULL UNIQUE,approval_id uuid NOT NULL UNIQUE,plan_hash text NOT NULL,new_recipe_sha text NOT NULL,
 group_id bigint NOT NULL,account text NOT NULL,photo_account text NOT NULL,deadline timestamptz NOT NULL,
 source_digest text NOT NULL CHECK(source_digest~'^[0-9a-f]{64}$'),
 saved_flat bigint[] NOT NULL CHECK(publication_f6.vk_identity_refs_valid(saved_flat)),
 observed_flat bigint[] NOT NULL CHECK(publication_f6.vk_identity_refs_valid(observed_flat)),union_flat bigint[] NOT NULL CHECK(cardinality(union_flat) BETWEEN 8 AND 16 AND cardinality(union_flat)%2=0),
 marker_xid text NOT NULL UNIQUE CHECK(marker_xid~'^[1-9][0-9]{0,19}$'),sealed_at timestamptz NOT NULL,
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(target,due)
);
CREATE FUNCTION publication_f6.regeneration_r4c_marker_binding_v4(s publication_f6.regeneration_scope_v4,p publication_f6.regeneration_b2_scope_protocol_v4,m publication_f6.regeneration_r4c_publication_scope_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT publication_f6.regeneration_b2_protocol_binding_v4(s,p)
 AND (m.target,m.due,m.scope_id,m.protocol_id,m.scope_digest,m.occurrence,m.request_id,m.approval_id,m.plan_hash,m.new_recipe_sha,m.group_id,m.account,m.photo_account,m.deadline)
 =(s.target,s.due,s.scope_id,p.protocol_id,s.scope_digest,s.occurrence,s.request_id,s.approval_id,s.plan_hash,s.new_recipe_sha,s.group_id,s.account,s.photo_account,s.deadline)
 AND m.marker_xid=p.marker_xid AND p.sealed_at<=m.sealed_at AND m.sealed_at<least(s.prepare_at,s.expires_at,s.policy_expires_at)
 AND EXISTS(SELECT FROM publication_f6.regeneration_r4c_source_v4(s) x WHERE (x.source_digest,x.saved_flat,x.observed_flat,x.union_flat)=(m.source_digest,m.saved_flat,m.observed_flat,m.union_flat))
$f$;
CREATE FUNCTION publication_f6.regeneration_r4c_marker_guard_v4() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='R4C marker immutable';END IF;
 IF NOT publication_f6.reuse_fixture_v2() OR current_user<>session_user OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user) THEN RAISE insufficient_privilege USING MESSAGE='R4C exact fixture owner only';END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due) AND x.xmin=pg_current_xact_id()::text::xid;
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due) AND x.xmin=pg_current_xact_id()::text::xid;
 IF s.scope_id IS NULL OR p.protocol_id IS NULL OR EXISTS(SELECT FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due)) OR publication_f6.regeneration_pending_v4(s) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='R4C newly sealed same transaction only';END IF;
 NEW.publication_scope_id=gen_random_uuid();NEW.marker_xid=pg_current_xact_id()::text;NEW.sealed_at=clock_timestamp();
 IF publication_f6.regeneration_r4c_marker_binding_v4(s,p,NEW) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='R4C exact historical identity union HOLD';END IF;
 RETURN NEW;
END $f$;
CREATE TRIGGER regeneration_r4c_marker_guard_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_r4c_publication_scope_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_r4c_marker_guard_v4();
CREATE TRIGGER regeneration_r4c_marker_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_r4c_publication_scope_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_r4c_marker_guard_v4();

CREATE FUNCTION publication_f6.report_regeneration_r4c_prep_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text)
RETURNS TABLE(stage text,prefix integer,within_window boolean,observed_at timestamptz,current_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;m publication_f6.regeneration_r4c_publication_scope_v4%ROWTYPE;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO m FROM publication_f6.regeneration_r4c_publication_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR p.protocol_id IS NULL OR m.publication_scope_id IS NULL OR publication_f6.regeneration_r4c_marker_binding_v4(s,p,m) IS DISTINCT FROM true THEN RETURN;END IF;
 RETURN QUERY SELECT * FROM publication_f6.report_regeneration_b2_v4(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
END $f$;

CREATE FUNCTION publication_f6.claim_regeneration_r4c_prep_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_deployment_until timestamptz)
RETURNS TABLE(result text,claim_owner uuid,claimed_at timestamptz,lease_until timestamptz,deployment_until timestamptz,quota_day date,quota_used integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;m publication_f6.regeneration_r4c_publication_scope_v4%ROWTYPE;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN;END IF;
 IF publication_f6.regeneration_lock_v4(p_target,p_due) IS NULL THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 SELECT * INTO m FROM publication_f6.regeneration_r4c_publication_scope_v4 x WHERE (x.target,x.due)=(p_target,p_due);
 IF s.scope_id IS NULL OR p.protocol_id IS NULL OR m.publication_scope_id IS NULL OR publication_f6.regeneration_r4c_marker_binding_v4(s,p,m) IS DISTINCT FROM true THEN RETURN;END IF;
 RETURN QUERY SELECT * FROM publication_f6.claim_regeneration_b2_v4(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest,p_current_deployment_until);
END $f$;

-- R4C immutable generated-material send witness, not a reuse material witness.
CREATE TABLE publication_f6.regeneration_send_witness_v4 (
 target text NOT NULL,due timestamptz NOT NULL,
 publication_scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_r4c_publication_scope_v4(publication_scope_id),
 scope_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_scope_v4(scope_id),
 protocol_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_b2_scope_protocol_v4(protocol_id),
 scope_digest text NOT NULL,origin_id uuid NOT NULL UNIQUE REFERENCES publication_f6.regeneration_generated_origin_v4(origin_id),
 origin_digest text NOT NULL,source_digest text NOT NULL,new_recipe_sha text NOT NULL,occurrence uuid NOT NULL UNIQUE,plan_hash text NOT NULL,
 send_owner uuid NOT NULL UNIQUE,attempt uuid NOT NULL UNIQUE,invocation uuid NOT NULL UNIQUE,
 epoch integer NOT NULL,group_id bigint NOT NULL,source_post bigint NOT NULL,
 caption_sha text NOT NULL,frame_hashes text[] NOT NULL,
 claimed_at timestamptz NOT NULL,lease_until timestamptz NOT NULL,deployment_until timestamptz NOT NULL,
 claim_xid text NOT NULL UNIQUE,worker name NOT NULL CHECK(worker='catruler_queue_worker'),
 PRIMARY KEY(target,due),FOREIGN KEY(target,due) REFERENCES publication_f6.regeneration_generated_origin_v4(target,due),
 CHECK(due<=claimed_at AND claimed_at<lease_until AND lease_until<=claimed_at+interval '120 seconds'
  AND lease_until<=deployment_until AND deployment_until<=claimed_at+interval '5 minutes')
);
CREATE FUNCTION publication_f6.regeneration_send_witness_guard_v4() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='R4C send witness immutable';END IF;
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2()
 OR NEW.claim_xid<>pg_current_xact_id()::text OR NEW.worker<>session_user
 OR NOT EXISTS(SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user) THEN RAISE insufficient_privilege USING MESSAGE='R4C exact send routine only';END IF;
 RETURN NEW;
END $f$;
CREATE TRIGGER regeneration_send_witness_guard_v4 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.regeneration_send_witness_v4 FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_witness_guard_v4();
CREATE TRIGGER regeneration_send_witness_truncate_v4 BEFORE TRUNCATE ON publication_f6.regeneration_send_witness_v4 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.regeneration_send_witness_guard_v4();

-- Target -> free-policy SHARE -> old roster -> source metadata -> destination.
CREATE FUNCTION publication_f6.regeneration_send_lock_v4(p_target text,p_due timestamptz) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $f$
DECLARE d publication_f6.derivative_admission_v2%ROWTYPE;source_due timestamptz;quota_cap integer;n integer;
BEGIN
 IF NOT publication_f6.reuse_fixture_v2() THEN RETURN false;END IF;
 PERFORM 1 FROM publication_f6.target t WHERE t.name=p_target FOR UPDATE NOWAIT;
 IF NOT FOUND THEN RETURN false;END IF;
 SELECT * INTO d FROM publication_f6.derivative_admission_v2 x WHERE (x.target,x.due)=(p_target,p_due) AND x.mode='regenerate';
 IF NOT FOUND THEN RETURN false;END IF;
 SELECT q.source_due INTO source_due FROM publication_f6.derivative_request_v1 q WHERE q.request_id=d.request_id AND q.mode='regenerate';
 IF NOT FOUND OR source_due>=p_due THEN RETURN false;END IF;
 SELECT p.daily_prep_limit INTO quota_cap FROM publication_f6.free_policy p WHERE p.account=d.generation_account FOR SHARE NOWAIT;
 IF NOT FOUND THEN RETURN false;END IF;
 SELECT count(*) INTO n FROM publication_f6.appointment a WHERE a.target=p_target;
 IF n NOT BETWEEN 2 AND 336 OR n<>(SELECT count(*) FROM publication_f6.runtime_arm a WHERE a.target=p_target) THEN RETURN false;END IF;
 PERFORM 1 FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due) WHERE a.target=p_target AND a.due<>p_due ORDER BY a.due FOR UPDATE OF a,r NOWAIT;
 PERFORM i.ordinal FROM publication_f6.generation_item i WHERE (i.target,i.due)=(p_target,source_due) ORDER BY i.ordinal FOR SHARE OF i NOWAIT;
 GET DIAGNOSTICS n=ROW_COUNT;IF n<>5 THEN RETURN false;END IF;
 PERFORM x.rank FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(p_target,source_due) ORDER BY x.rank FOR SHARE OF x NOWAIT;
 GET DIAGNOSTICS n=ROW_COUNT;IF n NOT BETWEEN 1 AND 3 THEN RETURN false;END IF;
 PERFORM 1 FROM publication_f6.vk_run x WHERE (x.target,x.due)=(p_target,source_due) FOR SHARE OF x NOWAIT;
 IF NOT FOUND THEN RETURN false;END IF;
 PERFORM x.ordinal FROM publication_f6.vk_item x WHERE (x.target,x.due)=(p_target,source_due) ORDER BY x.ordinal FOR SHARE OF x NOWAIT;
 GET DIAGNOSTICS n=ROW_COUNT;IF n<>4 THEN RETURN false;END IF;
 PERFORM 1 FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due) WHERE (a.target,a.due)=(p_target,p_due) FOR UPDATE OF a,r NOWAIT;
 IF NOT FOUND THEN RETURN false;END IF;
 PERFORM i.ordinal FROM publication_f6.generation_item i WHERE (i.target,i.due)=(p_target,p_due) ORDER BY i.ordinal FOR SHARE OF i NOWAIT;
 GET DIAGNOSTICS n=ROW_COUNT;IF n<>5 THEN RETURN false;END IF;
 PERFORM x.rank FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(p_target,p_due) ORDER BY x.rank FOR SHARE OF x NOWAIT;
 GET DIAGNOSTICS n=ROW_COUNT;IF n<>1 THEN RETURN false;END IF;
 RETURN true;
END $f$;

-- Generated material identity remains independent of the later send owner,
-- send lease, VK rows and current state. Only new retained bytes are hashed.
CREATE FUNCTION publication_f6.regeneration_send_material_v4(s publication_f6.regeneration_scope_v4,w publication_f6.regeneration_claim_witness_v4,p publication_f6.regeneration_b2_scope_protocol_v4,m publication_f6.regeneration_r4c_publication_scope_v4,t publication_f6.regeneration_b2_prepare_attempt_v4,z publication_f6.regeneration_b2_start_witness_v4,o publication_f6.regeneration_generated_origin_v4) RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $f$
DECLARE k integer;g publication_f6.generation_item%ROWTYPE;r publication_f6.regeneration_b2_reservation_v4%ROWTYPE;f publication_f6.regeneration_b2_wire_v4%ROWTYPE;b publication_f6.regeneration_b2_result_v4%ROWTYPE;r0 publication_f6.regeneration_b2_reservation_v4%ROWTYPE;b0 publication_f6.regeneration_b2_result_v4%ROWTYPE;c publication_f6.caption_attempt%ROWTYPE;
BEGIN
 IF publication_f6.regeneration_r4c_marker_binding_v4(s,p,m) IS DISTINCT FROM true OR publication_f6.regeneration_b2_origin_binding_v4(s,w,p,t,z,o) IS DISTINCT FROM true THEN RETURN false;END IF;
 IF (SELECT count(*) FROM publication_f6.generation_item x WHERE (x.target,x.due)=(s.target,s.due))<>5 OR (SELECT count(*) FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due)=(s.target,s.due))<>5 OR (SELECT count(*) FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due)=(s.target,s.due))<>5 OR (SELECT count(*) FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due)=(s.target,s.due))<>5 THEN RETURN false;END IF;
 FOR k IN 0..4 LOOP
  SELECT * INTO g FROM publication_f6.generation_item x WHERE (x.target,x.due,x.ordinal)=(s.target,s.due,k);
  SELECT * INTO r FROM publication_f6.regeneration_b2_reservation_v4 x WHERE (x.target,x.due,x.ordinal)=(s.target,s.due,k);
  SELECT * INTO f FROM publication_f6.regeneration_b2_wire_v4 x WHERE (x.target,x.due,x.ordinal)=(s.target,s.due,k);
  SELECT * INTO b FROM publication_f6.regeneration_b2_result_v4 x WHERE (x.target,x.due,x.ordinal)=(s.target,s.due,k);
  IF k=0 THEN r0=r;b0=b;END IF;
  IF (g.target,g.due,g.ordinal,g.recipe_hash,g.account,g.prompt,g.route,g.model,g.seed,g.status) IS DISTINCT FROM (s.target,s.due,k::smallint,publication_f6.regeneration_item_sha_b1_v4(s,k),s.account,s.old_prompts[k+1],CASE WHEN k=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,CASE WHEN k=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,CASE WHEN k=0 THEN NULL ELSE s.new_seeds[k]::integer END,'ready') THEN RETURN false;END IF;
  IF r.reservation_id IS NULL OR f.fence_id IS NULL OR b.result_id IS NULL OR publication_f6.regeneration_b2_result_binding_v4(s,w,p,t,z,r,f,b) IS DISTINCT FROM true OR b.status<>'ready'
   OR (g.reserved_owner,g.reserved_at,g.utc_day) IS DISTINCT FROM (w.claim_owner,r.reserved_at,r.utc_day)
   OR g.payload IS NULL OR g.payload_hash IS DISTINCT FROM b.payload_sha OR encode(sha256(g.payload),'hex') IS DISTINCT FROM b.payload_sha OR octet_length(g.payload) IS DISTINCT FROM b.payload_length THEN RETURN false;END IF;
 END LOOP;
 SELECT * INTO c FROM publication_f6.caption_attempt x WHERE (x.target,x.due,x.rank)=(s.target,s.due,0);
 IF (SELECT count(*) FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(s.target,s.due))<>1
 OR (c.target,c.due,c.ordinal,c.rank,c.profile_hash,c.recipe_hash,c.route,c.provider,c.account_ref,c.model,c.owner,c.reserved_at,c.valid_until,c.atomic_rank0,c.state,c.finished_at,c.stage,c.reason,c.handler_entered,c.http_status)
 IS DISTINCT FROM (s.target,s.due,0::smallint,0::smallint,r0.profile_hash,r0.item_hash,'cf_glm_flash','cloudflare',s.account,'@cf/zai-org/glm-4.7-flash',w.claim_owner,r0.reserved_at,r0.valid_until,true,'winner',b0.stored_at,'response','caption_accepted',true,b0.http_status) THEN RETURN false;END IF;
 RETURN EXISTS(SELECT FROM publication_f6.appointment a JOIN publication_f6.runtime_arm ar USING(target,due)
 JOIN publication_f6.expiry_scope e ON(e.target,e.due,e.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.vk_identity_policy i ON(i.target,i.due,i.plan_hash,i.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.derivative_admission_v2 d ON (d.target,d.due)=(a.target,a.due)
 WHERE (a.target,a.due)=(s.target,s.due) AND d.mode='regenerate' AND a.predecessor=d.predecessor
 AND (a.prepare_at,a.deadline,a.epoch,a.wall_group_id,a.prep_attempts)=(s.prepare_at,s.deadline,s.epoch,s.group_id,1)
 AND (e.occurrence,e.plan_hash,e.epoch,e.prepare_at,e.deadline)=(s.occurrence,s.plan_hash,s.epoch,s.prepare_at,s.deadline)
 AND (i.policy_version,i.source_sha,i.source_tree,i.installed_oci)=(d.policy_version,d.source_sha,d.source_tree,d.installed_oci)
 AND ar.enabled AND ar.plan_hash=s.plan_hash AND a.prepare_started AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
 AND a.caption IS NOT NULL AND encode(sha256(convert_to(a.caption,'UTF8')),'hex')=o.payload_hashes[1] AND octet_length(convert_to(a.caption,'UTF8'))=o.payload_lengths[1]
 AND a.frame_hashes=o.payload_hashes[2:5] AND cardinality(a.frames)=4
 AND (SELECT count(*) FROM generate_series(1,4) AS frame_idx(idx) WHERE encode(sha256(a.frames[frame_idx.idx]),'hex')=o.payload_hashes[frame_idx.idx+1] AND octet_length(a.frames[frame_idx.idx])=o.payload_lengths[frame_idx.idx+1])=4)
 AND (SELECT (array_agg(x.kind ORDER BY x.seq))[1:4] FROM publication_f6.event x WHERE (x.target,x.due)=(s.target,s.due))=ARRAY['scheduled','preparing','prepare_started','ready']
 AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(s.target,s.due,w.claimed_at,'preparing'))
 AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.at,x.kind)=(s.target,s.due,z.started_at,'prepare_started'))
 AND EXISTS(SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.kind)=(s.target,s.due,'ready') AND o.loaded_at<=x.at AND x.at<o.origin_until)
 AND NOT EXISTS(SELECT FROM publication_f6.appointment x WHERE (x.target,x.predecessor)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM publication_f6.retired_control x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS(SELECT FROM catruler_admin_prep.grant_v1 x WHERE (x.target,x.due)=(s.target,s.due));
END $f$;

CREATE FUNCTION publication_f6.regeneration_send_binding_v4(b publication_f6.regeneration_send_witness_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT EXISTS(SELECT FROM publication_f6.regeneration_scope_v4 s
 JOIN publication_f6.regeneration_claim_witness_v4 w USING(target,due)
 JOIN publication_f6.regeneration_b2_scope_protocol_v4 p USING(target,due)
 JOIN publication_f6.regeneration_r4c_publication_scope_v4 m USING(target,due)
 JOIN publication_f6.regeneration_b2_prepare_attempt_v4 t USING(target,due)
 JOIN publication_f6.regeneration_b2_start_witness_v4 z USING(target,due)
 JOIN publication_f6.regeneration_generated_origin_v4 o USING(target,due)
 WHERE (s.target,s.due,s.scope_id,p.protocol_id,m.publication_scope_id,s.scope_digest,o.origin_id,o.origin_digest,m.source_digest,s.new_recipe_sha,s.occurrence,s.plan_hash,s.epoch,s.group_id,s.source_post,o.payload_hashes[1],o.payload_hashes[2:5])
 =(b.target,b.due,b.scope_id,b.protocol_id,b.publication_scope_id,b.scope_digest,b.origin_id,b.origin_digest,b.source_digest,b.new_recipe_sha,b.occurrence,b.plan_hash,b.epoch,b.group_id,b.source_post,b.caption_sha,b.frame_hashes)
 AND b.lease_until=least(b.claimed_at+interval '120 seconds',s.deadline,b.deployment_until)
 AND publication_f6.regeneration_send_material_v4(s,w,p,m,t,z,o))
$f$;

-- Safe no-op scope for elapsed stock sweep. Recognized private origin+send
-- witness and exact appointment ownership; raw child drift does not block
-- unrelated stock sweeps and cannot authorize any active gate.
CREATE FUNCTION publication_f6.regeneration_send_recognized_v4(b publication_f6.regeneration_send_witness_v4) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $f$
 SELECT EXISTS(SELECT FROM publication_f6.regeneration_r4c_publication_scope_v4 m JOIN publication_f6.regeneration_generated_origin_v4 o USING(target,due)
 JOIN publication_f6.appointment a USING(target,due)
 WHERE (m.target,m.due,m.publication_scope_id,m.scope_id,m.protocol_id,m.scope_digest,m.occurrence,m.plan_hash,m.source_digest,m.new_recipe_sha,m.group_id,o.origin_id,o.origin_digest,o.payload_hashes[1],o.payload_hashes[2:5])
 =(b.target,b.due,b.publication_scope_id,b.scope_id,b.protocol_id,b.scope_digest,b.occurrence,b.plan_hash,b.source_digest,b.new_recipe_sha,b.group_id,b.origin_id,b.origin_digest,b.caption_sha,b.frame_hashes)
 AND (a.owner,a.epoch,a.wall_group_id,a.lease_until,a.prep_attempts,a.deadline)=(b.send_owner,b.epoch,b.group_id,b.lease_until,1,m.deadline)
 AND a.prepare_started AND a.dispatch_started=(a.state='intent') AND a.post_id IS NULL AND a.accepted_at IS NULL
 AND a.state IN('uploading','intent') AND a.frame_hashes=b.frame_hashes AND a.caption IS NOT NULL AND encode(sha256(convert_to(a.caption,'UTF8')),'hex')=b.caption_sha)
$f$;

CREATE FUNCTION publication_f6.regeneration_send_shape_v4(b publication_f6.regeneration_send_witness_v4,p_state text) RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $f$
DECLARE a publication_f6.appointment%ROWTYPE; saved_count integer; events text[]; wall publication_f6.vk_intent%ROWTYPE;
 opens integer; failures integer; read_count integer; obs_count integer; k integer; n integer;
BEGIN
 IF publication_f6.regeneration_send_binding_v4(b) IS DISTINCT FROM true THEN RETURN false; END IF;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(b.target,b.due);
 IF NOT FOUND OR a.state<>p_state OR (a.owner,a.epoch,a.wall_group_id,a.lease_until) IS DISTINCT FROM (b.send_owner,b.epoch,b.group_id,b.lease_until)
 OR a.dispatch_started IS DISTINCT FROM (p_state IN ('intent','unknown','accepted','confirmed'))
 OR (a.post_id IS NOT NULL) IS DISTINCT FROM (p_state IN ('accepted','confirmed'))
 OR (a.accepted_at IS NOT NULL) IS DISTINCT FROM (p_state IN ('accepted','confirmed')) OR a.post_id=b.source_post THEN RETURN false; END IF;
 IF NOT EXISTS(SELECT FROM publication_f6.vk_run r WHERE (r.target,r.due,r.owner,r.attempt,r.epoch,r.group_id,r.lease_until,r.caption_hash)=(b.target,b.due,b.send_owner,b.attempt,b.epoch,b.group_id,b.lease_until,b.caption_sha)) THEN RETURN false; END IF;
 SELECT count(*) FILTER(WHERE i.saved),count(*) INTO saved_count,n FROM publication_f6.vk_item i WHERE (i.target,i.due)=(b.target,b.due) AND i.frame_hash=b.frame_hashes[i.ordinal];
 IF n<>4 OR EXISTS(SELECT FROM publication_f6.vk_item i WHERE (i.target,i.due)=(b.target,b.due) AND (i.saved IS DISTINCT FROM (i.ordinal<=saved_count)
 OR (i.saved AND EXISTS(SELECT FROM publication_f6.regeneration_r4c_publication_scope_v4 m CROSS JOIN LATERAL generate_series(1,cardinality(m.union_flat)-1,2) AS ref_idx(idx)
 WHERE (m.target,m.due)=(b.target,b.due) AND (m.union_flat[ref_idx.idx],m.union_flat[ref_idx.idx+1])=(i.photo_owner,i.photo_id))))) THEN RETURN false; END IF;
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


CREATE FUNCTION publication_f6.claim_regeneration_send_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_until timestamptz,p_invocation uuid)
RETURNS TABLE(send_owner uuid,attempt uuid,epoch integer,group_id bigint,lease_until timestamptz,caption text,frames bytea[],source_post bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;w publication_f6.regeneration_claim_witness_v4%ROWTYPE;p publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;m publication_f6.regeneration_r4c_publication_scope_v4%ROWTYPE;
 t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;o publication_f6.regeneration_generated_origin_v4%ROWTYPE;a publication_f6.appointment%ROWTYPE;
 b publication_f6.regeneration_send_witness_v4%ROWTYPE;n timestamptz;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() OR p_invocation IS NULL OR p_invocation='00000000-0000-0000-0000-000000000000' THEN RETURN;END IF;
 IF publication_f6.regeneration_send_lock_v4(p_target,p_due) IS DISTINCT FROM true THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND OR EXISTS(SELECT FROM publication_f6.regeneration_send_witness_v4 x WHERE (x.target,x.due)=(s.target,s.due) OR x.invocation=p_invocation) THEN RETURN;END IF;
 SELECT * INTO w FROM publication_f6.regeneration_claim_witness_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 SELECT * INTO p FROM publication_f6.regeneration_b2_scope_protocol_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 SELECT * INTO m FROM publication_f6.regeneration_r4c_publication_scope_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 SELECT * INTO t FROM publication_f6.regeneration_b2_prepare_attempt_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 SELECT * INTO z FROM publication_f6.regeneration_b2_start_witness_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 SELECT * INTO o FROM publication_f6.regeneration_generated_origin_v4 x WHERE (x.target,x.due)=(s.target,s.due);
 IF w.claim_owner IS NULL OR p.protocol_id IS NULL OR m.publication_scope_id IS NULL OR t.attempt_id IS NULL OR z.start_id IS NULL OR o.origin_id IS NULL
 OR publication_f6.regeneration_b2_shape_v4(s,w,p,t,z,5,'planned',true) IS DISTINCT FROM true
 OR publication_f6.regeneration_send_material_v4(s,w,p,m,t,z,o) IS DISTINCT FROM true THEN RETURN;END IF;
 n=clock_timestamp();
 IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT(s.due<=n AND n<s.deadline AND n<p_current_until AND p_current_until<=n+interval '5 minutes') THEN RETURN;END IF;
 INSERT INTO publication_f6.regeneration_send_witness_v4(target,due,publication_scope_id,scope_id,protocol_id,scope_digest,origin_id,origin_digest,source_digest,new_recipe_sha,occurrence,plan_hash,send_owner,attempt,invocation,epoch,group_id,source_post,caption_sha,frame_hashes,claimed_at,lease_until,deployment_until,claim_xid,worker)
 VALUES(s.target,s.due,m.publication_scope_id,s.scope_id,p.protocol_id,s.scope_digest,o.origin_id,o.origin_digest,m.source_digest,s.new_recipe_sha,s.occurrence,s.plan_hash,gen_random_uuid(),gen_random_uuid(),p_invocation,s.epoch,s.group_id,s.source_post,o.payload_hashes[1],o.payload_hashes[2:5],n,least(n+interval '120 seconds',s.deadline,p_current_until),p_current_until,pg_current_xact_id()::text,session_user)
 RETURNING * INTO b;
 UPDATE publication_f6.appointment x SET state='uploading',owner=b.send_owner,lease_until=b.lease_until WHERE (x.target,x.due)=(s.target,s.due) AND x.state='ready' RETURNING * INTO a;
 IF NOT FOUND THEN RAISE check_violation USING MESSAGE='R4C send claim lost';END IF;
 INSERT INTO publication_f6.vk_run(target,due,owner,lease_until,epoch,attempt,group_id,caption_hash) VALUES(b.target,b.due,b.send_owner,b.lease_until,b.epoch,b.attempt,b.group_id,b.caption_sha);
 INSERT INTO publication_f6.vk_item(target,due,ordinal,frame_hash) SELECT b.target,b.due,k,b.frame_hashes[k] FROM generate_series(1,4) k;
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES(b.target,b.due,n,'uploading');
 IF publication_f6.regeneration_send_shape_v4(b,'uploading') IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='R4C send claim final HOLD';END IF;
 IF clock_timestamp()>=b.lease_until THEN RAISE check_violation USING MESSAGE='R4C send claim final HOLD';END IF;
 RETURN QUERY SELECT b.send_owner,b.attempt,b.epoch,b.group_id,b.lease_until,a.caption,a.frames,b.source_post;
END $f$;

CREATE FUNCTION publication_f6.bind_regeneration_send_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_until timestamptz,p_invocation uuid,p_owner uuid,p_attempt uuid,p_state text,p_stage text,p_ordinal integer,p_seq integer)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' SET lock_timeout='500ms' AS $f$
DECLARE b publication_f6.regeneration_send_witness_v4%ROWTYPE;s publication_f6.regeneration_scope_v4%ROWTYPE;n timestamptz;allowed boolean;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() OR p_state IS NULL OR p_state NOT IN ('uploading','intent','accepted') THEN RETURN false;END IF;
 IF publication_f6.regeneration_send_lock_v4(p_target,p_due) IS DISTINCT FROM true THEN RETURN false;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN false;END IF;
 SELECT * INTO b FROM publication_f6.regeneration_send_witness_v4 x WHERE (x.target,x.due,x.scope_id,x.invocation,x.send_owner,x.attempt)=(s.target,s.due,s.scope_id,p_invocation,p_owner,p_attempt);
 IF NOT FOUND OR publication_f6.regeneration_send_shape_v4(b,p_state) IS DISTINCT FROM true THEN RETURN false;END IF;
 n=clock_timestamp();
 IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT(s.due<=n AND n<least(b.lease_until,p_current_until,s.deadline) AND p_current_until<=n+interval '5 minutes') THEN RETURN false;END IF;
 IF p_stage IS NULL THEN allowed=p_ordinal IS NULL AND p_seq IS NULL;
 ELSIF p_stage='read' THEN allowed=p_state='accepted' AND p_ordinal=0 AND p_seq=1 AND EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.invocation,l.phase)=(b.target,b.due,b.invocation,'START')) AND NOT EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.phase)=(b.target,b.due,'TERMINAL'));
 ELSE allowed=EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.stage,i.ordinal,i.seq,i.attempt,i.owner)=(b.target,b.due,p_stage,p_ordinal,p_seq,b.attempt,b.send_owner) AND i.finished_at IS NULL);
 END IF;
 RETURN allowed IS TRUE AND clock_timestamp()<least(b.lease_until,p_current_until,s.deadline);
END $f$;

CREATE FUNCTION publication_f6.report_regeneration_send_v4(p_target text,p_due timestamptz,p_scope uuid,p_occurrence uuid,p_plan text,p_request uuid,p_approval uuid,p_digest text,p_current_until timestamptz)
RETURNS TABLE(state text,known_post bigint,publication_status text,content_status text,content_reason text,source_digest text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $f$
DECLARE s publication_f6.regeneration_scope_v4%ROWTYPE;b publication_f6.regeneration_send_witness_v4%ROWTYPE;a publication_f6.appointment%ROWTYPE;m publication_f6.regeneration_r4c_publication_scope_v4%ROWTYPE;i publication_f6.vk_identity_observation%ROWTYPE;n timestamptz;collision boolean;
BEGIN
 IF session_user<>'catruler_queue_worker' OR NOT publication_f6.reuse_fixture_v2() THEN RETURN;END IF;
 SELECT * INTO s FROM publication_f6.regeneration_scope_v4 x WHERE (x.target,x.due,x.scope_id,x.occurrence,x.plan_hash,x.request_id,x.approval_id,x.scope_digest)=(p_target,p_due,p_scope,p_occurrence,p_plan,p_request,p_approval,p_digest);
 IF NOT FOUND THEN RETURN;END IF;
 SELECT * INTO b FROM publication_f6.regeneration_send_witness_v4 x WHERE (x.target,x.due,x.scope_id)=(s.target,s.due,s.scope_id);
 IF NOT FOUND THEN RETURN;END IF;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(b.target,b.due);
 IF NOT FOUND OR publication_f6.regeneration_send_shape_v4(b,a.state) IS DISTINCT FROM true THEN RETURN;END IF;
 SELECT * INTO m FROM publication_f6.regeneration_r4c_publication_scope_v4 x WHERE (x.target,x.due,x.publication_scope_id)=(b.target,b.due,b.publication_scope_id);
 SELECT * INTO i FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due,x.invocation)=(b.target,b.due,b.invocation);
 collision=i.publication_status='confirmed' AND EXISTS(SELECT FROM generate_series(1,cardinality(m.union_flat)-1,2) old CROSS JOIN generate_series(1,7,2) fresh WHERE (m.union_flat[old],m.union_flat[old+1])=(i.observed_refs[fresh],i.observed_refs[fresh+1]));
 n=clock_timestamp();IF p_current_until IS NULL OR NOT isfinite(p_current_until) OR NOT(n<p_current_until AND p_current_until<=n+interval '5 minutes') THEN RETURN;END IF;
 RETURN QUERY SELECT a.state,a.post_id,CASE WHEN a.state='confirmed' THEN 'confirmed' WHEN a.state='accepted' THEN 'accepted_unverified' ELSE 'unverified' END,
 CASE WHEN a.state='confirmed' AND collision IS DISTINCT FROM true AND i.content_status='exact_ref_match' THEN 'exact_ref_match' ELSE 'unverified' END,
 CASE WHEN a.state='confirmed' AND collision THEN 'old_ref_collision' WHEN i.reason IS NOT NULL THEN i.reason ELSE 'no_identity_receipt' END,b.source_digest;
END $f$;

CREATE FUNCTION publication_f6.regeneration_send_final_v4() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE b publication_f6.regeneration_send_witness_v4%ROWTYPE;a publication_f6.appointment%ROWTYPE;
BEGIN
 SELECT * INTO b FROM publication_f6.regeneration_send_witness_v4 x WHERE (x.target,x.due)=(NEW.target,NEW.due);
 IF NOT FOUND THEN RETURN NULL;END IF;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(b.target,b.due);
 IF NOT FOUND OR publication_f6.regeneration_send_shape_v4(b,a.state) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='R4C send final census HOLD';END IF;
 IF clock_timestamp()>=b.lease_until THEN RAISE check_violation USING MESSAGE='R4C send final census HOLD';END IF;
 RETURN NULL;
END $f$;
CREATE CONSTRAINT TRIGGER regeneration_send_witness_final_v4 AFTER INSERT ON publication_f6.regeneration_send_witness_v4 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_send_appointment_final_v4 AFTER UPDATE ON publication_f6.appointment DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_send_run_final_v4 AFTER INSERT OR UPDATE ON publication_f6.vk_run DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_send_item_final_v4 AFTER INSERT OR UPDATE ON publication_f6.vk_item DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_send_intent_final_v4 AFTER INSERT OR UPDATE ON publication_f6.vk_intent DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_send_event_final_v4 AFTER INSERT OR UPDATE ON publication_f6.event DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_send_read_final_v4 AFTER INSERT ON publication_f6.vk_identity_read_lifecycle DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_final_v4();
CREATE CONSTRAINT TRIGGER regeneration_send_observation_final_v4 AFTER INSERT ON publication_f6.vk_identity_observation DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.regeneration_send_final_v4();

CREATE OR REPLACE FUNCTION publication_f6.derivative_appointment_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $f$
DECLARE allowed publication_f6.appointment%ROWTYPE; s publication_f6.reuse_execution_scope_v2%ROWTYPE;
        w publication_f6.reuse_claim_witness_v2%ROWTYPE;t publication_f6.reuse_prepare_attempt_v2%ROWTYPE;
        o publication_f6.reuse_material_origin_v2%ROWTYPE;a publication_f6.appointment%ROWTYPE; b publication_f6.reuse_send_witness_v2%ROWTYPE;gs publication_f6.regeneration_scope_v4%ROWTYPE;gw publication_f6.regeneration_claim_witness_v4%ROWTYPE;gt publication_f6.regeneration_prepare_attempt_v4%ROWTYPE;gz publication_f6.regeneration_start_witness_v4%ROWTYPE;gp publication_f6.regeneration_b2_scope_protocol_v4%ROWTYPE;g2t publication_f6.regeneration_b2_prepare_attempt_v4%ROWTYPE;g2z publication_f6.regeneration_b2_start_witness_v4%ROWTYPE;g2o publication_f6.regeneration_generated_origin_v4%ROWTYPE;g2caption bytea;g2frames bytea[];gb publication_f6.regeneration_send_witness_v4%ROWTYPE;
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
    SELECT * INTO gb FROM publication_f6.regeneration_send_witness_v4 x WHERE (x.target,x.due)=(OLD.target,OLD.due);
    IF gb.send_owner IS NOT NULL AND session_user='catruler_queue_worker' AND clock_timestamp()<gb.lease_until THEN
       IF OLD.state='ready' AND gb.claim_xid=pg_current_xact_id()::text AND EXISTS(SELECT FROM publication_f6.regeneration_send_witness_v4 x WHERE (x.target,x.due)=(gb.target,gb.due) AND x.xmin=pg_current_xact_id()::text::xid)
          AND publication_f6.regeneration_b2_shape_v4(gs,gw,gp,g2t,g2z,5,'planned',true) AND publication_f6.regeneration_send_binding_v4(gb) THEN
          allowed=OLD;allowed.state='uploading';allowed.owner=gb.send_owner;allowed.lease_until=gb.lease_until;
          IF NEW IS NOT DISTINCT FROM allowed THEN RETURN NEW; END IF;
       ELSIF OLD.state='uploading' AND publication_f6.regeneration_send_binding_v4(gb) THEN
          allowed=OLD;allowed.state='intent';allowed.dispatch_started=true;
          IF NEW IS NOT DISTINCT FROM allowed AND publication_f6.regeneration_send_shape_v4(gb,'uploading') AND (SELECT count(*) FROM publication_f6.vk_item x WHERE (x.target,x.due)=(gb.target,gb.due) AND saved)=4 THEN RETURN NEW; END IF;
          allowed=OLD;allowed.state='upload_unknown';
          IF NEW IS NOT DISTINCT FROM allowed AND EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(gb.target,gb.due) AND i.finished_at IS NOT NULL AND (i.outcome NOT IN ('ok','retryable_temp') OR (i.stage='temp' AND i.seq=3 AND i.outcome='retryable_temp'))) THEN RETURN NEW; END IF;
       ELSIF OLD.state='intent' AND publication_f6.regeneration_send_binding_v4(gb) THEN
          allowed=OLD;allowed.state='unknown';
          IF NEW IS NOT DISTINCT FROM allowed AND EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.stage)=(gb.target,gb.due,'wall') AND i.finished_at IS NOT NULL AND i.outcome<>'ok') THEN RETURN NEW; END IF;
          allowed=OLD;allowed.state='accepted';allowed.post_id=NEW.post_id;allowed.accepted_at=NEW.accepted_at;
          IF NEW IS NOT DISTINCT FROM allowed AND NEW.post_id<>gb.source_post AND EXISTS(SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due,i.stage,i.outcome,i.wire_started,i.post_id,i.finished_at)=(gb.target,gb.due,'wall','ok',true,NEW.post_id,NEW.accepted_at)) THEN RETURN NEW; END IF;
       ELSIF OLD.state='accepted' AND publication_f6.regeneration_send_binding_v4(gb) THEN
          allowed=OLD;allowed.state='confirmed';
          IF NEW IS NOT DISTINCT FROM allowed AND EXISTS(SELECT FROM publication_f6.vk_identity_observation i JOIN publication_f6.vk_identity_read_lifecycle l USING(target,due,invocation,slot) WHERE (i.target,i.due,i.invocation,i.known_post,i.publication_status,l.phase,l.status)=(gb.target,gb.due,gb.invocation,OLD.post_id,'confirmed','TERMINAL','recorded_confirmed') AND i.xmin=pg_current_xact_id()::text::xid AND l.xmin=pg_current_xact_id()::text::xid) THEN RETURN NEW; END IF;
       END IF;
    END IF;
    allowed=OLD;allowed.state=CASE OLD.state WHEN 'uploading' THEN 'upload_unknown' WHEN 'intent' THEN 'unknown' ELSE 'missed' END;
    IF OLD.state IN ('uploading','intent') AND OLD.deadline<=clock_timestamp() AND OLD.lease_until<=clock_timestamp() AND NEW IS NOT DISTINCT FROM allowed AND gb.send_owner IS NOT NULL AND publication_f6.regeneration_send_recognized_v4(gb) THEN RETURN NULL; END IF;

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

REVOKE ALL ON publication_f6.regeneration_r4c_publication_scope_v4,publication_f6.regeneration_send_witness_v4 FROM PUBLIC;
REVOKE ALL ON FUNCTION
 publication_f6.regeneration_r4c_source_v4(publication_f6.regeneration_scope_v4),
 publication_f6.regeneration_r4c_marker_binding_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_r4c_publication_scope_v4),
 publication_f6.regeneration_r4c_marker_guard_v4(),
 publication_f6.report_regeneration_r4c_prep_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text),
 publication_f6.claim_regeneration_r4c_prep_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),
 publication_f6.regeneration_send_witness_guard_v4(),
 publication_f6.regeneration_send_lock_v4(text,timestamptz),
 publication_f6.regeneration_send_material_v4(publication_f6.regeneration_scope_v4,publication_f6.regeneration_claim_witness_v4,publication_f6.regeneration_b2_scope_protocol_v4,publication_f6.regeneration_r4c_publication_scope_v4,publication_f6.regeneration_b2_prepare_attempt_v4,publication_f6.regeneration_b2_start_witness_v4,publication_f6.regeneration_generated_origin_v4),
 publication_f6.regeneration_send_binding_v4(publication_f6.regeneration_send_witness_v4),
 publication_f6.regeneration_send_recognized_v4(publication_f6.regeneration_send_witness_v4),
 publication_f6.regeneration_send_shape_v4(publication_f6.regeneration_send_witness_v4,text),
 publication_f6.claim_regeneration_send_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz,uuid),
 publication_f6.bind_regeneration_send_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz,uuid,uuid,uuid,text,text,integer,integer),
 publication_f6.report_regeneration_send_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),
 publication_f6.regeneration_send_final_v4() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
 publication_f6.report_regeneration_r4c_prep_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text),
 publication_f6.claim_regeneration_r4c_prep_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz),
 publication_f6.claim_regeneration_send_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz,uuid),
 publication_f6.bind_regeneration_send_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz,uuid,uuid,uuid,text,text,integer,integer),
 publication_f6.report_regeneration_send_v4(text,timestamptz,uuid,uuid,text,uuid,uuid,text,timestamptz) TO catruler_queue_worker;
COMMIT;
