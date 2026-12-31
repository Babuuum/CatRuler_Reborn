-- Phase 1 ONLY: synthetic pre-TTL admin+identity fixture, exact reviewed catalog.
-- No queue admission, publisher, provider, approval or new occurrence authority.
-- This is intentionally not a production migration or an Alembic revision.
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
       OR inet_client_addr() IS NOT NULL OR inet_server_addr() IS NOT NULL THEN
        RAISE check_violation USING MESSAGE='derivative metadata v1 unsupported synthetic baseline';
    END IF;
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
    IF observed_catalog IS DISTINCT FROM 'cb9d789068b269f2896fb98400755a569728ec8fd889dd10c2c2dfcfbad016e7' THEN
        RAISE check_violation USING MESSAGE='derivative metadata v1 unsupported catalog';
    END IF;
END $baseline$;

-- Metadata-only inspection, no approval. Every lookup is keyed by exact
-- historical target/due. Hashes are local commitments, not wall bytes,
-- image decoding, prompt authority, account quota, or an authenticated plan.
CREATE VIEW publication_f6.derivative_source_metadata_v1 AS
WITH facts AS (
    SELECT c.target,c.due,c.occurrence,c.known_post,c.invocation,c.plan_hash,
           c.policy_version,c.source_sha,c.source_tree,c.installed_oci,
           c.content_status,c.group_id,c.caption_sha,c.observed_at,
           g.material_ok AND a.caption IS NOT NULL AND a.frames IS NOT NULL
               AND a.frame_hashes IS NOT NULL AND c.caption_sha=encode(sha256(convert_to(a.caption,'UTF8')),'hex') AS material_ok,
           g.recipe_ok AND f.fallback_ok AS recipe_ok,
           encode(sha256(convert_to(jsonb_build_array('derivative-material-v1',c.caption_sha,a.frame_hashes,g.payload_hashes)::text,'UTF8')),'hex') AS material_sha,
           encode(sha256(convert_to(jsonb_build_array('derivative-recipe-v1',g.recipe_meta,f.fallback_meta)::text,'UTF8')),'hex') AS recipe_sha
    FROM publication_f6.vk_identity_confirmed c
    JOIN publication_f6.appointment a USING(target,due)
    JOIN publication_f6.target t ON t.name=c.target AND t.wall_group_id=c.group_id AND NOT t.bridge_fixture
    CROSS JOIN LATERAL (
        SELECT count(*)=5 AND count(DISTINCT i.reserved_owner)=1 AND coalesce(bool_and(
                    i.status='ready' AND i.payload IS NOT NULL
                    AND octet_length(i.payload) BETWEEN 1 AND 1048576
                    AND i.payload_hash=encode(sha256(i.payload),'hex')
                    AND i.payload_hash=CASE WHEN i.ordinal=0 THEN c.caption_sha ELSE a.frame_hashes[i.ordinal] END
                ),false) AS material_ok,
               count(*)=5 AND count(DISTINCT i.recipe_hash)=5 AND count(DISTINCT i.reserved_owner)=1
                    AND count(DISTINCT i.seed) FILTER (WHERE i.ordinal>0)=4
                    AND coalesce(bool_and(i.status='ready' AND i.account=t.free_account
                        AND octet_length(i.prompt) BETWEEN 1 AND 16384
                        AND length(btrim(i.prompt))>0
                        AND ((i.ordinal=0 AND i.seed IS NULL AND (i.route,i.model)=('cf_glm_flash','@cf/zai-org/glm-4.7-flash'))
                            OR (i.ordinal>0 AND i.seed>0 AND (i.route,i.model)=('cf_flux_klein','@cf/black-forest-labs/flux-2-klein-4b')))),false) AS recipe_ok,
               jsonb_agg(i.payload_hash ORDER BY i.ordinal) AS payload_hashes,
               jsonb_agg(jsonb_build_array(i.ordinal,i.recipe_hash,encode(sha256(convert_to(i.prompt,'UTF8')),'hex'),
                        i.account,i.route,i.model,i.seed,i.reserved_owner) ORDER BY i.ordinal) AS recipe_meta
        FROM publication_f6.generation_item i WHERE (i.target,i.due)=(c.target,c.due)
    ) g
    CROSS JOIN LATERAL (
        SELECT count(*) BETWEEN 1 AND 3 AND min(x.rank)=0 AND max(x.rank)=count(*)-1
            AND count(*) FILTER (WHERE x.state='winner')=1
            AND max(x.rank) FILTER (WHERE x.state='winner')=max(x.rank)
            AND count(DISTINCT x.profile_hash)=1
            AND coalesce(bool_and(x.owner=(SELECT i.reserved_owner FROM publication_f6.generation_item i
                  WHERE (i.target,i.due,i.ordinal)=(c.target,c.due,0)) AND x.state IN ('skipped','unknown','winner','pool_exhausted')
                AND x.recipe_hash=(SELECT i.recipe_hash FROM publication_f6.generation_item i
                    WHERE (i.target,i.due,i.ordinal)=(c.target,c.due,0))),false) AS fallback_ok,
            jsonb_agg(jsonb_build_array(x.rank,x.profile_hash,x.recipe_hash,x.route,x.provider,x.account_ref,x.model,x.state)
                ORDER BY x.rank) AS fallback_meta
        FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(c.target,c.due)
    ) f
)
SELECT target,due,occurrence,known_post,invocation,plan_hash,policy_version,source_sha,source_tree,installed_oci,
       content_status,group_id,caption_sha,observed_at,
       CASE WHEN material_ok IS TRUE AND content_status='exact_ref_match' THEN 'metadata_candidate_only'
            WHEN material_ok IS TRUE THEN 'retained_material_only'
            ELSE 'material_unavailable' END AS reuse_metadata,
       CASE WHEN recipe_ok IS TRUE THEN 'metadata_candidate_only' ELSE 'recipe_unavailable' END AS regenerate_metadata,
       CASE WHEN material_ok IS TRUE THEN material_sha END AS material_sha,
       CASE WHEN recipe_ok IS TRUE THEN recipe_sha END AS recipe_sha,
       'hold_owner_channel_unverified'::text AS authorization_status
FROM facts;

-- Immutable draft commitments. Existing app authorization cannot be obtained
-- from the queue's claim UUID. A stored approval digest is NOT approval and no
-- interface accepts this table as a plan, arm, grant or generation proof.
CREATE TABLE publication_f6.derivative_request_v1 (
    request_id uuid PRIMARY KEY CHECK(request_id<>'00000000-0000-0000-0000-000000000000'),
    request_version smallint NOT NULL DEFAULT 1 CHECK(request_version=1),
    mode text NOT NULL CHECK(mode IN ('reuse','regenerate')),
    source_target text NOT NULL CHECK(octet_length(source_target) BETWEEN 1 AND 256),
    source_due timestamptz NOT NULL CHECK(isfinite(source_due)),
    source_occurrence uuid NOT NULL CHECK(source_occurrence<>'00000000-0000-0000-0000-000000000000'),
    source_post bigint NOT NULL CHECK(source_post>0),
    source_invocation uuid NOT NULL REFERENCES publication_f6.vk_identity_observation(invocation),
    source_plan_hash text NOT NULL CHECK(source_plan_hash ~ '^[0-9a-f]{64}$'),
    source_policy_version smallint NOT NULL CHECK(source_policy_version=1),
    source_sha text NOT NULL CHECK(source_sha ~ '^[0-9a-f]{40}$'),
    source_tree text NOT NULL CHECK(source_tree ~ '^[0-9a-f]{40}$'),
    installed_oci text NOT NULL CHECK(installed_oci ~ '^sha256:[0-9a-f]{64}$'),
    source_group bigint NOT NULL CHECK(source_group>0),
    source_content_status text NOT NULL CHECK(source_content_status IN ('exact_ref_match','unverified')),
    source_material_sha text CHECK(source_material_sha ~ '^[0-9a-f]{64}$'),
    source_recipe_sha text CHECK(source_recipe_sha ~ '^[0-9a-f]{64}$'),
    destination_target text NOT NULL REFERENCES publication_f6.target(name),
    destination_due timestamptz NOT NULL CHECK(isfinite(destination_due)),
    destination_occurrence uuid NOT NULL UNIQUE CHECK(destination_occurrence<>'00000000-0000-0000-0000-000000000000'),
    idempotency_key uuid NOT NULL CHECK(idempotency_key<>'00000000-0000-0000-0000-000000000000'),
    approval_digest text NOT NULL UNIQUE CHECK(approval_digest ~ '^[0-9a-f]{64}$'),
    request_digest text NOT NULL UNIQUE CHECK(request_digest ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(recorded_at)),
    FOREIGN KEY(source_target,source_due,source_plan_hash,source_occurrence,source_policy_version,source_sha,source_tree,installed_oci)
        REFERENCES publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci),
    UNIQUE(destination_target,destination_due),
    UNIQUE(destination_target,idempotency_key),
    CHECK(source_target=destination_target AND source_occurrence<>destination_occurrence AND source_due<destination_due),
    CHECK((mode='reuse' AND source_content_status='exact_ref_match' AND source_material_sha IS NOT NULL AND source_recipe_sha IS NULL)
       OR (mode='regenerate' AND source_recipe_sha IS NOT NULL AND source_material_sha IS NULL)),
    CHECK(request_digest=encode(sha256(convert_to(jsonb_build_array('derivative-request-v1',request_id,request_version,mode,
      source_target,extract(epoch FROM source_due),source_occurrence,source_post,source_invocation,source_plan_hash,source_policy_version,
      source_sha,source_tree,installed_oci,source_group,source_content_status,source_material_sha,source_recipe_sha,
      destination_target,extract(epoch FROM destination_due),destination_occurrence,idempotency_key,approval_digest)::text,'UTF8')),'hex'))
);

CREATE FUNCTION publication_f6.derivative_request_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='derivative draft append-only'; END IF;
    IF current_user<>session_user OR NOT EXISTS (
        SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user
    ) THEN RAISE insufficient_privilege USING MESSAGE='derivative draft owner only'; END IF;
    NEW.recorded_at=clock_timestamp();
    IF NEW.destination_due<=NEW.recorded_at OR EXISTS (
        SELECT FROM publication_f6.expiry_scope s WHERE s.occurrence=NEW.destination_occurrence
    ) OR EXISTS (
        SELECT FROM publication_f6.retired_control r WHERE r.occurrence=NEW.destination_occurrence
    ) OR EXISTS (
        SELECT FROM publication_f6.vk_identity_policy p WHERE p.occurrence=NEW.destination_occurrence
    ) OR EXISTS (
        SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(NEW.destination_target,NEW.destination_due)
    ) OR EXISTS (
        SELECT FROM publication_f6.runtime_arm a WHERE (a.target,a.due)=(NEW.destination_target,NEW.destination_due)
    ) OR NOT EXISTS (
        SELECT FROM publication_f6.derivative_source_metadata_v1 s
        WHERE (s.target,s.due,s.occurrence,s.known_post,s.invocation,s.plan_hash,s.policy_version,s.source_sha,s.source_tree,s.installed_oci,s.group_id,s.content_status)
         =(NEW.source_target,NEW.source_due,NEW.source_occurrence,NEW.source_post,NEW.source_invocation,NEW.source_plan_hash,
            NEW.source_policy_version,NEW.source_sha,NEW.source_tree,NEW.installed_oci,NEW.source_group,NEW.source_content_status)
          AND ((NEW.mode='reuse' AND s.reuse_metadata='metadata_candidate_only' AND s.material_sha=NEW.source_material_sha)
            OR (NEW.mode='regenerate' AND s.regenerate_metadata='metadata_candidate_only' AND s.recipe_sha=NEW.source_recipe_sha))
    ) THEN RAISE check_violation USING MESSAGE='derivative draft source or new identity unqualified'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER derivative_request_guard_v1 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.derivative_request_v1
FOR EACH ROW EXECUTE FUNCTION publication_f6.derivative_request_guard_v1();
-- Block TRUNCATE too; no new actor may perform any state transition.
CREATE TRIGGER derivative_request_no_truncate_v1 BEFORE TRUNCATE ON publication_f6.derivative_request_v1
FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.derivative_request_guard_v1();

CREATE VIEW publication_f6.derivative_request_report_v1 AS
SELECT d.request_id,d.request_version,d.mode,d.source_target,d.source_due,d.source_occurrence,d.source_post,d.source_invocation,
       d.source_plan_hash,d.source_content_status,d.destination_target,d.destination_due,d.destination_occurrence,d.recorded_at,
       CASE WHEN s.target IS NOT NULL AND ((d.mode='reuse' AND s.reuse_metadata='metadata_candidate_only' AND s.material_sha=d.source_material_sha)
                           OR (d.mode='regenerate' AND s.regenerate_metadata='metadata_candidate_only' AND s.recipe_sha=d.source_recipe_sha))
              AND NOT EXISTS (SELECT FROM publication_f6.expiry_scope e WHERE e.occurrence=d.destination_occurrence)
              AND NOT EXISTS (SELECT FROM publication_f6.retired_control r WHERE r.occurrence=d.destination_occurrence)
              AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_policy p WHERE p.occurrence=d.destination_occurrence)
              AND NOT EXISTS (SELECT FROM publication_f6.runtime_arm a WHERE (a.target,a.due)=(d.destination_target,d.destination_due))
              AND NOT EXISTS (SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(d.destination_target,d.destination_due))
              AND d.destination_due>clock_timestamp() THEN 'metadata_candidate_only'
            ELSE 'source_or_destination_drift_hold' END AS draft_metadata,
       'hold_owner_channel_unverified'::text AS authorization_status
FROM publication_f6.derivative_request_v1 d
LEFT JOIN publication_f6.derivative_source_metadata_v1 s
 ON (s.target,s.due,s.occurrence,s.known_post,s.invocation,s.plan_hash,s.policy_version,s.source_sha,s.source_tree,s.installed_oci,s.group_id,s.content_status)
  =(d.source_target,d.source_due,d.source_occurrence,d.source_post,d.source_invocation,d.source_plan_hash,
    d.source_policy_version,d.source_sha,d.source_tree,d.installed_oci,d.source_group,d.source_content_status);
REVOKE ALL ON publication_f6.derivative_request_v1,publication_f6.derivative_source_metadata_v1,publication_f6.derivative_request_report_v1 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.derivative_request_guard_v1() FROM PUBLIC;
COMMIT;
