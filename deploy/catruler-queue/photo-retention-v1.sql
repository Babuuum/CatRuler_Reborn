BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL lock_timeout='1s';
DO $retention_guard$ BEGIN
 IF (WITH rel AS (
 SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.relispartition,c.reloptions
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='publication_f6' AND c.relname IN ('appointment','generation_item','photo_retention_scope','photo_retention_hold','photo_retention_receipt','photo_retention_confirmed_proof')
), fun AS (
 SELECT p.oid,p.proname,pg_get_function_identity_arguments(p.oid) args,p.prosrc,p.proconfig,p.prosecdef,p.provolatile,p.proparallel,p.proisstrict,p.proleakproof,l.lanname
 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
 WHERE n.nspname='publication_f6' AND (p.proname LIKE 'photo_retention_%' OR p.proname IN ('expire_photo_bytes_v1','assert_sealed_manifest','seal_generation_item','vk_identity_confirm_guard'))
), rows AS (
 SELECT r.relname,'relation' kind,r.relname key,jsonb_build_array(r.relkind,r.relpersistence,r.relrowsecurity,r.relforcerowsecurity,r.relispartition,r.reloptions) item FROM rel r
 UNION ALL SELECT r.relname,'column',a.attname,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid))
 FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
 UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
 UNION ALL SELECT f.proname,'function',f.args,jsonb_build_array(f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,f.lanname,pg_get_function_result(f.oid)) FROM fun f

) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) IS DISTINCT FROM (CASE (SELECT CASE
 WHEN pg_catalog.to_regnamespace('catruler_admin_prep') IS NULL THEN 'bare'
 WHEN (SELECT count(*)=1
       FROM pg_catalog.pg_proc f JOIN pg_catalog.pg_namespace fn ON fn.oid=f.pronamespace
       WHERE fn.nspname='catruler_admin_prep' AND f.proname='appointment_fence_v1')
   AND (SELECT count(*)=4 AND bool_and(
        t.relkind='r' AND t.relpersistence='p' AND t.relowner=n.nspowner AND t.relowner=c.relowner
        AND NOT t.relrowsecurity AND NOT t.relforcerowsecurity AND NOT t.relispartition AND t.reloptions IS NULL
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhrelid=t.oid OR i.inhparent=t.oid)
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid=t.oid AND a.attacl IS NOT NULL)
        AND (SELECT count(*)=7 AND count(DISTINCT x.privilege_type)=7 AND bool_and(
             x.grantee=t.relowner AND x.grantor=t.relowner AND NOT x.is_grantable
             AND x.privilege_type IN ('SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER'))
             FROM pg_catalog.aclexplode(coalesce(t.relacl,pg_catalog.acldefault('r',t.relowner))) x) IS TRUE
        AND (SELECT count(*)=1 AND bool_and(f.proowner=t.relowner AND f.proowner=fn.nspowner
             AND fn.nspname='catruler_admin_prep' AND f.proname='append_only_v1'
             AND (SELECT count(*)=1 AND bool_and(x.grantee=f.proowner AND x.grantor=f.proowner
                      AND x.privilege_type='EXECUTE' AND NOT x.is_grantable)
                  FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) x) IS TRUE)
             FROM pg_catalog.pg_trigger a JOIN pg_catalog.pg_proc f ON f.oid=a.tgfoid
             JOIN pg_catalog.pg_namespace fn ON fn.oid=f.pronamespace
             WHERE a.tgrelid=t.oid AND NOT a.tgisinternal) IS TRUE)
        FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
        JOIN pg_catalog.pg_class c ON c.oid=pg_catalog.to_regclass('publication_f6.appointment')
        WHERE n.nspname='catruler_admin_prep' AND t.relname IN ('grant_v1','consumed_v1','send_admitted_v1','revoked_v1')) IS TRUE
   AND (WITH rel AS (
 SELECT c.oid,c.relname
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='catruler_admin_prep' AND c.relname IN ('grant_v1','consumed_v1','send_admitted_v1','revoked_v1')
), rows AS (
 SELECT r.relname,'column' kind,a.attname key,pg_catalog.jsonb_build_array(a.attnum,a.atttypid::pg_catalog.regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_catalog.pg_get_expr(d.adbin,d.adrelid)) item
 FROM rel r JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,pg_catalog.jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_catalog.pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_catalog.pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'index',i.relname,pg_catalog.jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_catalog.pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_catalog.pg_index x ON x.indrelid=r.oid JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'trigger',t.tgname,pg_catalog.jsonb_build_array(t.tgenabled,t.tgtype,pg_catalog.pg_get_triggerdef(t.oid,false),f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,l.lanname,pg_catalog.pg_get_function_result(f.oid)) FROM rel r JOIN pg_catalog.pg_trigger t ON t.tgrelid=r.oid JOIN pg_catalog.pg_proc f ON f.oid=t.tgfoid JOIN pg_catalog.pg_language l ON l.oid=f.prolang WHERE NOT t.tgisinternal
) SELECT pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows)='a3d6164a7ec04d0ccadd0692912671fb85db48966bed9e735709af7d841f58ab'
   AND (SELECT count(*)=1 AND bool_and(
        f.proowner=c.relowner AND f.proowner=n.nspowner
        AND f.prokind='f' AND f.pronargs=0 AND f.prorettype='pg_catalog.trigger'::pg_catalog.regtype
        AND f.prosecdef AND f.provolatile='v' AND f.proparallel='u' AND NOT f.proisstrict AND NOT f.proleakproof
        AND l.lanname='plpgsql' AND f.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
        AND pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(f.prosrc,'UTF8')),'hex')='881252ffdd86ab76528d7612ffbe093e34e34e713702fb96f7df359128de17e0'
        AND t.tgtype=19 AND t.tgenabled='O' AND NOT t.tgisinternal AND t.tgconstraint=0
        AND NOT t.tgdeferrable AND NOT t.tginitdeferred AND t.tgnargs=0
        AND t.tgargs=''::bytea AND t.tgattr=''::pg_catalog.int2vector AND t.tgqual IS NULL
        AND t.tgoldtable IS NULL AND t.tgnewtable IS NULL
        AND (SELECT count(*)=1 AND bool_and(a.grantee=f.proowner AND a.grantor=f.proowner
                     AND a.privilege_type='EXECUTE' AND NOT a.is_grantable)
             FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) a) IS TRUE)
       FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid
       JOIN pg_catalog.pg_proc f ON f.oid=t.tgfoid
       JOIN pg_catalog.pg_namespace n ON n.oid=f.pronamespace
       JOIN pg_catalog.pg_language l ON l.oid=f.prolang
       WHERE c.oid=pg_catalog.to_regclass('publication_f6.appointment')
         AND t.tgname='admin_prep_appointment_fence_v1'
         AND n.nspname='catruler_admin_prep' AND f.proname='appointment_fence_v1') IS TRUE
 THEN 'admin'
 ELSE 'hold' END)
 WHEN 'bare' THEN 'd3230458d4a696dbe435a579ddc1cbb1962f8e98894c1d479f7a51a16bb61a66'
 WHEN 'admin' THEN '8238092528c09b973cf5a530f391397cddd77a0901928f64c2b0cc72815330ed'
 ELSE NULL END) OR (WITH rel AS (
 SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.relispartition,c.reloptions
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='publication_f6' AND c.relname IN ('vk_identity_policy','vk_identity_observation','vk_identity_read_lifecycle','vk_identity_confirmed','vk_identity_promotion_observed')
), fun AS (
 SELECT p.oid,p.proname,pg_get_function_identity_arguments(p.oid) args,p.prosrc,p.proconfig,p.prosecdef,p.provolatile,p.proparallel,p.proisstrict,p.proleakproof,l.lanname
 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
 WHERE n.nspname='publication_f6' AND (p.proname LIKE 'vk_identity_%' OR p.proname IN ('record_vk_identity_v1','reserve_vk_identity_read_v1','finish_vk_identity_read_unknown_v1'))
), rows AS (
 SELECT r.relname,'relation' kind,r.relname key,jsonb_build_array(r.relkind,r.relpersistence,r.relrowsecurity,r.relforcerowsecurity,r.relispartition,r.reloptions) item FROM rel r
 UNION ALL SELECT r.relname,'column',a.attname,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid))
 FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
 UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
 UNION ALL SELECT f.proname,'function',f.args,jsonb_build_array(f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,f.lanname,pg_get_function_result(f.oid)) FROM fun f
 UNION ALL SELECT c.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc)
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_trigger t ON t.tgrelid=c.oid JOIN pg_proc p ON p.oid=t.tgfoid
 WHERE n.nspname='publication_f6' AND c.relname IN ('appointment','event','vk_verify_observation') AND NOT t.tgisinternal AND t.tgname LIKE 'vk_identity_%'
) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) IS DISTINCT FROM '9962c8f17fc8f8fec54b58b15b3a26415ed9cb76d623e127cc29085e9a136a78' THEN
 RAISE check_violation USING MESSAGE='photo retention pre-migration catalog drift'; END IF;
END $retention_guard$;
-- BEGIN PHOTO RETENTION V1
-- Metadata-only scope/cursor; provision the target explicitly, never discover all targets.
CREATE TABLE publication_f6.photo_retention_scope (
    target text PRIMARY KEY REFERENCES publication_f6.target(name),
    enabled boolean NOT NULL DEFAULT false,
    cursor_due timestamptz CHECK(cursor_due IS NULL OR isfinite(cursor_due)),
    last_db_clock timestamptz CHECK(last_db_clock IS NULL OR isfinite(last_db_clock)),
    run_pid integer,run_started_at timestamptz CHECK(run_started_at IS NULL OR isfinite(run_started_at)),
    run_examined integer NOT NULL DEFAULT 0 CHECK(run_examined BETWEEN 0 AND 24),
    run_purged integer NOT NULL DEFAULT 0 CHECK(run_purged BETWEEN 0 AND 6),
    run_bytes bigint NOT NULL DEFAULT 0 CHECK(run_bytes BETWEEN 0 AND 50331648)
);
CREATE TABLE publication_f6.photo_retention_hold (
    target text NOT NULL,due timestamptz NOT NULL,
    occurrence uuid NOT NULL UNIQUE,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    reason text NOT NULL CHECK(reason IN ('forensic','incident','legal','explicit_owner_hold')),
    PRIMARY KEY(target,due),
    FOREIGN KEY(target,due) REFERENCES publication_f6.appointment(target,due)
);
ALTER TABLE publication_f6.appointment ADD COLUMN frames_erased_at timestamptz;
ALTER TABLE publication_f6.generation_item ADD COLUMN payload_erased_at timestamptz;
CREATE TABLE publication_f6.photo_retention_receipt (
    target text NOT NULL,due timestamptz NOT NULL,occurrence uuid NOT NULL UNIQUE,
    invocation uuid NOT NULL UNIQUE REFERENCES publication_f6.vk_identity_observation(invocation),
    plan_hash text NOT NULL, source_sha text NOT NULL,source_tree text NOT NULL,installed_oci text NOT NULL,
    attempt uuid NOT NULL,owner uuid NOT NULL,epoch integer NOT NULL CHECK(epoch>0),
    group_id bigint NOT NULL CHECK(group_id>0),post_id bigint NOT NULL CHECK(post_id>0),slot smallint NOT NULL CHECK(slot BETWEEN 1 AND 8),
    accepted_at timestamptz NOT NULL,confirmed_at timestamptz NOT NULL,deadline timestamptz NOT NULL,
    erased_at timestamptz NOT NULL CHECK(isfinite(erased_at)),erasure_xid xid8 NOT NULL,
    caption_sha text NOT NULL CHECK(caption_sha~'^[0-9a-f]{64}$'),
    content_status text NOT NULL,reason text NOT NULL,proof_bits smallint NOT NULL CHECK(proof_bits=15),
    expected_refs bigint[] NOT NULL CHECK(publication_f6.vk_identity_refs_valid(expected_refs) IS TRUE),
    observed_refs bigint[] NOT NULL CHECK(publication_f6.vk_identity_refs_valid(observed_refs) IS TRUE),
    expected_ref_digest bytea NOT NULL CHECK(octet_length(expected_ref_digest)=32),
    observed_ref_digest bytea NOT NULL CHECK(octet_length(observed_ref_digest)=32),
    frame_hashes text[] NOT NULL CHECK(cardinality(frame_hashes)=4 AND array_lower(frame_hashes,1)=1 AND array_position(frame_hashes,NULL) IS NULL),
    frame_sizes integer[] NOT NULL CHECK(cardinality(frame_sizes)=4 AND array_lower(frame_sizes,1)=1 AND array_position(frame_sizes,NULL) IS NULL
        AND 1<=ALL(frame_sizes) AND 1048576>=ALL(frame_sizes)),
    logical_bytes bigint NOT NULL CHECK(logical_bytes=2*(frame_sizes[1]::bigint+frame_sizes[2]+frame_sizes[3]+frame_sizes[4]) AND logical_bytes BETWEEN 8 AND 8388608),
    PRIMARY KEY(target,due),
    FOREIGN KEY(target,due) REFERENCES publication_f6.appointment(target,due),
    CHECK((content_status='exact_ref_match' AND reason='exact_refs' AND expected_refs=observed_refs)
       OR (content_status='unverified' AND reason='refs_differ' AND expected_refs<>observed_refs)),
    CHECK(isfinite(due) AND isfinite(deadline) AND isfinite(accepted_at) AND isfinite(confirmed_at)
       AND greatest(due,deadline,accepted_at,confirmed_at)<=erased_at-interval '720 hours')
);
-- Private predicate: the only operational caller supplies DB clock_timestamp().
CREATE FUNCTION publication_f6.photo_retention_age_ok(p_due timestamptz,p_deadline timestamptz,p_accepted timestamptz,p_confirmed timestamptz,p_lease timestamptz,p_now timestamptz) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog,pg_temp AS $$
 SELECT CASE WHEN isfinite(p_due) AND isfinite(p_deadline) AND isfinite(p_accepted) AND isfinite(p_confirmed) AND isfinite(p_lease) AND isfinite(p_now)
 AND p_now>=timestamptz '1970-02-01 00:00:00+00' AND p_now<timestamptz '9999-12-01 00:00:00+00'
 AND p_due<p_deadline AND p_due<=p_accepted AND p_accepted<=p_confirmed AND p_confirmed<=p_deadline
 THEN p_lease<=p_now AND greatest(p_due,p_deadline,p_accepted,p_confirmed)<=p_now-interval '720 hours' ELSE false END
$$;
CREATE FUNCTION publication_f6.photo_retention_ref_digest(refs bigint[]) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog,pg_temp AS $$
 SELECT sha256(string_agg(int8send(ref),''::bytea ORDER BY n)) FROM unnest(refs) WITH ORDINALITY AS x(ref,n)
$$;
-- Exact existing check selection: do not rename or drop unrelated constraints.
DO $$ DECLARE n name; c integer; BEGIN
 SELECT count(*),min(conname::text)::name INTO c,n FROM pg_constraint WHERE conrelid='publication_f6.appointment'::regclass AND contype='c' AND convalidated
 AND pg_get_constraintdef(oid) LIKE '%frames IS NULL%' AND pg_get_constraintdef(oid) LIKE '%caption IS NULL%' AND pg_get_constraintdef(oid) LIKE '%sha256%';
 IF c<>1 THEN RAISE check_violation USING MESSAGE='photo retention exact sealed frame check'; END IF;
 EXECUTE format('ALTER TABLE publication_f6.appointment DROP CONSTRAINT %I',n);
 SELECT count(*),min(conname::text)::name INTO c,n FROM pg_constraint WHERE conrelid='publication_f6.appointment'::regclass AND contype='c' AND convalidated
 AND pg_get_constraintdef(oid) LIKE '%state%' AND pg_get_constraintdef(oid) LIKE '%confirmed%' AND pg_get_constraintdef(oid) LIKE '%frames IS NOT NULL%';
 IF c<>1 THEN RAISE check_violation USING MESSAGE='photo retention exact state frame check'; END IF;
 EXECUTE format('ALTER TABLE publication_f6.appointment DROP CONSTRAINT %I',n);
 SELECT count(*),min(conname::text)::name INTO c,n FROM pg_constraint WHERE conrelid='publication_f6.generation_item'::regclass AND contype='c' AND convalidated
 AND pg_get_constraintdef(oid) LIKE '%status%' AND pg_get_constraintdef(oid) LIKE '%octet_length(payload)%' AND pg_get_constraintdef(oid) LIKE '%payload_hash%';
 IF c<>1 THEN RAISE check_violation USING MESSAGE='photo retention exact generation check'; END IF;
 EXECUTE format('ALTER TABLE publication_f6.generation_item DROP CONSTRAINT %I',n);
END $$;
ALTER TABLE publication_f6.appointment ADD CONSTRAINT appointment_photo_retention_manifest CHECK (
 (frames_erased_at IS NULL AND ((frames IS NULL AND caption IS NULL AND frame_hashes IS NULL)
        OR (frames IS NOT NULL AND caption IS NOT NULL AND frame_hashes IS NOT NULL
            AND cardinality(frames) = 4 AND cardinality(frame_hashes) = 4
            AND array_lower(frames,1)=1 AND array_lower(frame_hashes,1)=1
            AND array_position(frames,NULL) IS NULL AND array_position(frame_hashes,NULL) IS NULL
            AND frame_hashes[1]=encode(sha256(frames[1]),'hex') AND frame_hashes[2]=encode(sha256(frames[2]),'hex')
            AND frame_hashes[3]=encode(sha256(frames[3]),'hex') AND frame_hashes[4]=encode(sha256(frames[4]),'hex')
            AND frame_hashes[1] NOT IN (frame_hashes[2],frame_hashes[3],frame_hashes[4])
            AND frame_hashes[2] NOT IN (frame_hashes[3],frame_hashes[4]) AND frame_hashes[3]<>frame_hashes[4]
            AND octet_length(frames[1]) BETWEEN 1 AND 1048576 AND octet_length(frames[2]) BETWEEN 1 AND 1048576
            AND octet_length(frames[3]) BETWEEN 1 AND 1048576 AND octet_length(frames[4]) BETWEEN 1 AND 1048576)))
 OR (frames_erased_at IS NOT NULL AND isfinite(frames_erased_at) AND state='confirmed' AND frames IS NULL AND caption IS NOT NULL
     AND frame_hashes IS NOT NULL AND cardinality(frame_hashes)=4 AND array_lower(frame_hashes,1)=1 AND array_position(frame_hashes,NULL) IS NULL
     AND frame_hashes[1]~'^[0-9a-f]{64}$' AND frame_hashes[2]~'^[0-9a-f]{64}$' AND frame_hashes[3]~'^[0-9a-f]{64}$' AND frame_hashes[4]~'^[0-9a-f]{64}$'
     AND frame_hashes[1] NOT IN(frame_hashes[2],frame_hashes[3],frame_hashes[4]) AND frame_hashes[2] NOT IN(frame_hashes[3],frame_hashes[4]) AND frame_hashes[3]<>frame_hashes[4]));
ALTER TABLE publication_f6.appointment ADD CONSTRAINT appointment_photo_retention_state CHECK(state NOT IN ('ready','uploading','intent','accepted','confirmed') OR frames IS NOT NULL OR (state='confirmed' AND frames_erased_at IS NOT NULL));
ALTER TABLE publication_f6.generation_item ADD CONSTRAINT generation_item_photo_retention_payload CHECK (
 (payload_erased_at IS NULL AND ((status='ready' AND payload IS NOT NULL AND octet_length(payload) BETWEEN 1 AND 1048576 AND payload_hash IS NOT NULL)
       OR (status<>'ready' AND payload IS NULL AND payload_hash IS NULL)))
 OR (payload_erased_at IS NOT NULL AND isfinite(payload_erased_at) AND ordinal BETWEEN 1 AND 4 AND status='ready' AND payload IS NULL AND payload_hash IS NOT NULL));
CREATE INDEX appointment_photo_retention_candidates ON publication_f6.appointment(target,due) WHERE state='confirmed' AND frames_erased_at IS NULL;
CREATE FUNCTION publication_f6.photo_retention_hold_guard() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='photo retention hold immutable'; END IF;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR SHARE;
 PERFORM pg_advisory_xact_lock(publication_f6.expiry_key(NEW.target,NEW.due));
 PERFORM 1 FROM publication_f6.appointment a JOIN publication_f6.expiry_scope s USING(target,due) WHERE (a.target,a.due,s.occurrence)=(NEW.target,NEW.due,NEW.occurrence) AND a.frames_erased_at IS NULL FOR UPDATE OF a;
 IF NOT FOUND THEN RAISE check_violation USING MESSAGE='photo retention exact hold slot'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER photo_retention_hold_immutable BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.photo_retention_hold FOR EACH ROW EXECUTE FUNCTION publication_f6.photo_retention_hold_guard();
CREATE FUNCTION publication_f6.photo_retention_receipt_guard() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>'catruler_photo_retention_owner' OR session_user<>'catruler_photo_retention_runner' OR NEW.erasure_xid<>pg_current_xact_id() THEN
  RAISE check_violation USING MESSAGE='photo retention immutable routine receipt'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER photo_retention_receipt_immutable BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.photo_retention_receipt FOR EACH ROW EXECUTE FUNCTION publication_f6.photo_retention_receipt_guard();
-- Historical positive proof. Does not confer a new wall/replay or promotion authority.
CREATE VIEW publication_f6.photo_retention_confirmed_proof AS
 SELECT a.target,a.due,p.occurrence,p.plan_hash,p.source_sha,p.source_tree,p.installed_oci,o.invocation,o.slot,o.attempt,o.owner,o.epoch,o.group_id,o.known_post AS post_id,
 a.accepted_at,o.observed_at AS confirmed_at,a.deadline,a.lease_until,o.caption_sha,o.content_status,o.reason,o.proof_bits,v.expected_refs,o.observed_refs,o.expected_ref_digest,
 (SELECT sha256(string_agg(int8send(ref),''::bytea ORDER BY n)) FROM unnest(o.observed_refs) WITH ORDINALITY AS x(ref,n)) AS observed_ref_digest,a.frame_hashes
 FROM publication_f6.appointment a JOIN publication_f6.vk_identity_policy p USING(target,due)
 JOIN publication_f6.expiry_scope sc USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.vk_identity_observation o USING(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci)
 JOIN publication_f6.vk_run r ON (r.target,r.due,r.attempt,r.owner,r.epoch)=(o.target,o.due,o.attempt,o.owner,o.epoch)
 JOIN publication_f6.vk_intent w ON (w.target,w.due,w.stage,w.ordinal,w.seq)=(o.target,o.due,o.stage,o.ordinal,o.seq)
 JOIN publication_f6.vk_identity_read_lifecycle l ON (l.target,l.due,l.invocation,l.slot,l.phase)=(o.target,o.due,o.invocation,o.slot,'TERMINAL')
 JOIN publication_f6.vk_identity_read_lifecycle st ON (st.target,st.due,st.invocation,st.slot,st.phase)=(o.target,o.due,o.invocation,o.slot,'START')
 CROSS JOIN LATERAL (SELECT array_agg(CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END ORDER BY i.ordinal,n) AS expected_refs FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n WHERE (i.target,i.due)=(a.target,a.due) AND i.saved AND i.frame_hash=a.frame_hashes[i.ordinal]) v
 WHERE a.state='confirmed' AND a.prepare_started AND a.dispatch_started AND a.caption IS NOT NULL AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
 AND (a.owner,a.epoch,a.wall_group_id,a.post_id,a.accepted_at,a.prepare_at,a.deadline)=(o.owner,o.epoch,o.group_id,o.known_post,o.accepted_at,sc.prepare_at,sc.deadline)
 AND o.epoch=sc.epoch AND p.policy_version=1 AND o.publication_status='confirmed' AND o.proof_bits=15
 AND r.group_id=o.group_id AND r.caption_hash=o.caption_sha AND r.lease_until=a.lease_until AND encode(sha256(convert_to(a.caption,'UTF8')),'hex')=o.caption_sha
 AND (w.attempt,w.owner,w.epoch,w.post_id,w.reserved_at,w.finished_at)=(o.attempt,o.owner,o.epoch,o.known_post,o.wall_reserved_at,o.wall_finished_at)
 AND w.stage='wall' AND w.ordinal=0 AND w.seq=1 AND w.outcome='ok' AND w.wire_started IS TRUE AND w.finished_at=a.accepted_at
 AND a.due<=w.reserved_at AND w.finished_at<a.deadline AND o.accepted_at<=o.read_started_at AND o.read_started_at<=o.read_finished_at AND o.read_finished_at<least(a.lease_until,a.deadline)
 AND o.observed_at>=o.accepted_at AND o.observed_at<least(a.lease_until,a.deadline) AND o.read_finished_at<=o.observed_at+interval '1 second'
 AND o.read_elapsed_ms BETWEEN 0 AND 15000 AND abs(extract(epoch FROM o.read_finished_at-o.read_started_at)*1000-o.read_elapsed_ms)<=1000
 AND o.provider_post_date>0 AND o.provider_post_date>=floor(extract(epoch FROM w.reserved_at)) AND o.provider_post_date<=ceil(extract(epoch FROM w.finished_at))
 AND isfinite(a.due) AND isfinite(a.deadline) AND isfinite(a.accepted_at) AND isfinite(a.lease_until) AND isfinite(o.observed_at) AND isfinite(o.read_started_at) AND isfinite(o.read_finished_at)
 AND (l.attempt,l.owner,l.epoch,l.group_id,l.known_post,l.plan_hash,l.occurrence,l.policy_version,l.source_sha,l.source_tree,l.installed_oci,l.lease_until,l.expected_ref_digest,l.caption_sha,l.wall_reserved_at,l.accepted_at,l.wall_finished_at)
    =(o.attempt,o.owner,o.epoch,o.group_id,o.known_post,o.plan_hash,o.occurrence,o.policy_version,o.source_sha,o.source_tree,o.installed_oci,a.lease_until,o.expected_ref_digest,o.caption_sha,o.wall_reserved_at,o.accepted_at,o.wall_finished_at)
 AND l.reader_role='catruler_queue_worker' AND l.status='recorded_confirmed' AND l.at=o.observed_at
 AND (st.attempt,st.owner,st.epoch,st.group_id,st.known_post,st.plan_hash,st.occurrence,st.policy_version,st.source_sha,st.source_tree,st.installed_oci,st.lease_until,st.expected_ref_digest,st.caption_sha,st.wall_reserved_at,st.accepted_at,st.wall_finished_at,st.reader_role,st.started_at)
    =(l.attempt,l.owner,l.epoch,l.group_id,l.known_post,l.plan_hash,l.occurrence,l.policy_version,l.source_sha,l.source_tree,l.installed_oci,l.lease_until,l.expected_ref_digest,l.caption_sha,l.wall_reserved_at,l.accepted_at,l.wall_finished_at,l.reader_role,l.started_at)
 AND st.status='started' AND st.at=st.started_at AND st.started_at<=o.read_started_at
 AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='accepted')=1
 AND EXISTS(SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.at)=(a.target,a.due,a.accepted_at) AND e.kind='accepted')
 AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='confirmed')=1
 AND EXISTS(SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.at)=(a.target,a.due,o.observed_at) AND e.kind='confirmed' AND e.diagnostic_v3 IS NULL)
 AND NOT EXISTS(SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS(SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due) AND (x.finished_at IS NULL OR x.outcome='unknown'))
 AND NOT EXISTS(SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(a.target,a.due))
 AND (array_ndims(v.expected_refs)=1 AND array_lower(v.expected_refs,1)=1 AND cardinality(v.expected_refs)=8 AND array_position(v.expected_refs,NULL) IS NULL AND NOT EXISTS(SELECT FROM generate_series(1,7,2) i WHERE v.expected_refs[i]=0 OR v.expected_refs[i]='-9223372036854775808'::bigint OR v.expected_refs[i+1]<=0) AND (SELECT count(DISTINCT (v.expected_refs[i],v.expected_refs[i+1])) FROM generate_series(1,7,2) i)=4) IS TRUE AND (array_ndims(o.observed_refs)=1 AND array_lower(o.observed_refs,1)=1 AND cardinality(o.observed_refs)=8 AND array_position(o.observed_refs,NULL) IS NULL AND NOT EXISTS(SELECT FROM generate_series(1,7,2) i WHERE o.observed_refs[i]=0 OR o.observed_refs[i]='-9223372036854775808'::bigint OR o.observed_refs[i+1]<=0) AND (SELECT count(DISTINCT (o.observed_refs[i],o.observed_refs[i+1])) FROM generate_series(1,7,2) i)=4) IS TRUE
 AND (SELECT sha256(string_agg(int8send(ref),''::bytea ORDER BY n)) FROM unnest(v.expected_refs) WITH ORDINALITY AS x(ref,n))=o.expected_ref_digest
 AND ((o.content_status='exact_ref_match' AND o.reason='exact_refs' AND v.expected_refs=o.observed_refs)
 OR (o.content_status='unverified' AND o.reason='refs_differ' AND v.expected_refs<>o.observed_refs));
CREATE FUNCTION publication_f6.photo_retention_archived_valid(p_target text,p_due timestamptz) RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET jit=off SET join_collapse_limit=1 SET from_collapse_limit=1 SET max_parallel_workers_per_gather=0 SET work_mem='4MB' AS $$
BEGIN
 IF NOT (session_user=current_user OR session_user IN ('catruler_queue_worker','catruler_photo_retention_runner') OR EXISTS(SELECT FROM pg_roles WHERE rolname=session_user AND rolsuper)) THEN RAISE insufficient_privilege USING MESSAGE='photo retention archive proof scope'; END IF;
 RETURN EXISTS(SELECT FROM publication_f6.photo_retention_receipt r JOIN publication_f6.photo_retention_confirmed_proof p USING(target,due)
 JOIN publication_f6.appointment a USING(target,due)
 WHERE (r.target,r.due)=(p_target,p_due) AND a.state='confirmed' AND a.frames IS NULL AND a.frames_erased_at=r.erased_at
 AND (r.occurrence,r.invocation,r.plan_hash,r.source_sha,r.source_tree,r.installed_oci,r.attempt,r.owner,r.epoch,r.group_id,r.post_id,r.slot,r.accepted_at,r.confirmed_at,r.deadline,r.caption_sha,r.content_status,r.reason,r.proof_bits,r.expected_refs,r.observed_refs,r.expected_ref_digest,r.observed_ref_digest,r.frame_hashes)
    =(p.occurrence,p.invocation,p.plan_hash,p.source_sha,p.source_tree,p.installed_oci,p.attempt,p.owner,p.epoch,p.group_id,p.post_id,p.slot,p.accepted_at,p.confirmed_at,p.deadline,p.caption_sha,p.content_status,p.reason,p.proof_bits,p.expected_refs,p.observed_refs,p.expected_ref_digest,p.observed_ref_digest,p.frame_hashes)
 AND (SELECT count(*) FROM publication_f6.generation_item g WHERE (g.target,g.due)=(r.target,r.due) AND g.status='ready' AND ((g.ordinal=0 AND g.payload_erased_at IS NULL AND g.payload=convert_to(a.caption,'UTF8') AND g.payload_hash=r.caption_sha) OR (g.ordinal BETWEEN 1 AND 4 AND g.payload IS NULL AND g.payload_erased_at=r.erased_at AND g.payload_hash=r.frame_hashes[g.ordinal])))=5);
END $$;
CREATE FUNCTION publication_f6.photo_retention_appointment_redaction_ok(before_row publication_f6.appointment,after_row publication_f6.appointment) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE r publication_f6.photo_retention_receipt%ROWTYPE; old_copy publication_f6.appointment%ROWTYPE;
BEGIN
 IF session_user<>'catruler_photo_retention_runner' OR before_row.state<>'confirmed' OR before_row.frames_erased_at IS NOT NULL OR before_row.frames IS NULL OR after_row.frames IS NOT NULL OR after_row.frames_erased_at IS NULL THEN RETURN false; END IF;
 SELECT * INTO r FROM publication_f6.photo_retention_receipt x WHERE (x.target,x.due)=(before_row.target,before_row.due) AND x.xmin=pg_current_xact_id()::text::xid AND x.erasure_xid=pg_current_xact_id();
 IF NOT FOUND OR r.erased_at IS DISTINCT FROM after_row.frames_erased_at OR r.frame_hashes IS DISTINCT FROM before_row.frame_hashes OR r.frame_sizes IS DISTINCT FROM ARRAY[octet_length(before_row.frames[1]),octet_length(before_row.frames[2]),octet_length(before_row.frames[3]),octet_length(before_row.frames[4])] THEN RETURN false; END IF;
 old_copy=before_row;old_copy.frames=NULL;old_copy.frames_erased_at=after_row.frames_erased_at;RETURN after_row IS NOT DISTINCT FROM old_copy;
END $$;
CREATE FUNCTION publication_f6.photo_retention_appointment_new() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN IF NEW.frames_erased_at IS NOT NULL THEN RAISE check_violation USING MESSAGE='photo retention marker requires redaction'; END IF; RETURN NEW; END $$;
CREATE TRIGGER appointment_photo_retention_new BEFORE INSERT ON publication_f6.appointment FOR EACH ROW EXECUTE FUNCTION publication_f6.photo_retention_appointment_new();
CREATE OR REPLACE FUNCTION publication_f6.assert_sealed_manifest() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF OLD.frames_erased_at IS NOT NULL AND NEW IS DISTINCT FROM OLD THEN RAISE check_violation USING MESSAGE='photo retention erased appointment immutable'; END IF;
    IF NEW.frames_erased_at IS DISTINCT FROM OLD.frames_erased_at THEN
        IF current_user='catruler_photo_retention_owner' AND publication_f6.photo_retention_appointment_redaction_ok(OLD,NEW) THEN RETURN NEW; END IF;
        RAISE check_violation USING MESSAGE='photo retention exact appointment redaction';
    END IF;
    IF OLD.frames IS NOT NULL AND (NEW.caption,NEW.frames,NEW.frame_hashes)
                                  IS DISTINCT FROM (OLD.caption,OLD.frames,OLD.frame_hashes) THEN
        RAISE EXCEPTION 'sealed manifest' USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.bridge_refs IS NOT NULL AND NEW.bridge_refs IS DISTINCT FROM OLD.bridge_refs THEN
        RAISE EXCEPTION 'sealed references' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE OR REPLACE FUNCTION publication_f6.seal_generation_item() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE r publication_f6.photo_retention_receipt%ROWTYPE; old_copy publication_f6.generation_item%ROWTYPE;
BEGIN
    IF TG_OP='UPDATE' AND NEW.payload_erased_at IS DISTINCT FROM OLD.payload_erased_at THEN
        IF current_user<>'catruler_photo_retention_owner' OR session_user<>'catruler_photo_retention_runner' OR OLD.payload_erased_at IS NOT NULL OR NEW.payload_erased_at IS NULL OR OLD.ordinal NOT BETWEEN 1 AND 4 OR OLD.status<>'ready' OR OLD.payload IS NULL OR NEW.payload IS NOT NULL THEN RAISE check_violation USING MESSAGE='photo retention exact generation redaction'; END IF;
        SELECT * INTO r FROM publication_f6.photo_retention_receipt x WHERE (x.target,x.due)=(OLD.target,OLD.due) AND x.xmin=pg_current_xact_id()::text::xid AND x.erasure_xid=pg_current_xact_id();
        IF NOT FOUND OR r.erased_at IS DISTINCT FROM NEW.payload_erased_at OR r.frame_hashes[OLD.ordinal] IS DISTINCT FROM OLD.payload_hash OR r.frame_sizes[OLD.ordinal] IS DISTINCT FROM octet_length(OLD.payload) OR encode(sha256(OLD.payload),'hex') IS DISTINCT FROM OLD.payload_hash THEN RAISE check_violation USING MESSAGE='photo retention exact generation receipt'; END IF;
        old_copy=OLD;old_copy.payload=NULL;old_copy.payload_erased_at=NEW.payload_erased_at;
        IF NEW IS DISTINCT FROM old_copy THEN RAISE check_violation USING MESSAGE='photo retention generation metadata immutable'; END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.status='planned' AND NEW.payload_erased_at IS NULL THEN RETURN NEW; END IF;
    ELSIF TG_OP='UPDATE' AND OLD.payload_erased_at IS NULL AND NEW.payload_erased_at IS NULL AND (
        NEW.target,NEW.due,NEW.ordinal,NEW.recipe_hash,NEW.account,NEW.prompt,NEW.route,NEW.model,NEW.seed
    ) IS NOT DISTINCT FROM (
        OLD.target,OLD.due,OLD.ordinal,OLD.recipe_hash,OLD.account,OLD.prompt,OLD.route,OLD.model,OLD.seed
    ) THEN
        IF OLD.status='planned' AND NEW.status='reserved' THEN RETURN NEW; END IF;
        IF OLD.status='reserved' AND NEW.status IN ('ready','free_cap_exhausted')
            AND (NEW.reserved_at,NEW.utc_day,NEW.reserved_owner) = (OLD.reserved_at,OLD.utc_day,OLD.reserved_owner) THEN RETURN NEW; END IF;
    END IF;
    RAISE EXCEPTION 'invalid generation item transition' USING ERRCODE='check_violation';
END;
$$;
CREATE OR REPLACE FUNCTION publication_f6.vk_identity_confirm_guard() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.state='confirmed' AND OLD.state IS DISTINCT FROM NEW.state AND EXISTS (
        SELECT FROM publication_f6.vk_identity_policy p WHERE (p.target,p.due)=(NEW.target,NEW.due)
    ) THEN
        IF OLD.state<>'accepted' OR NOT EXISTS (
            SELECT FROM publication_f6.vk_identity_observation o
            WHERE (o.target,o.due,o.owner,o.epoch,o.group_id,o.known_post,o.accepted_at)
                =(NEW.target,NEW.due,NEW.owner,NEW.epoch,NEW.wall_group_id,NEW.post_id,NEW.accepted_at)
            AND o.publication_status='confirmed' AND o.xmin=pg_current_xact_id()::text::xid
            AND EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.invocation,l.at)=(o.target,o.due,o.invocation,o.observed_at)
                AND l.phase='TERMINAL' AND l.status='recorded_confirmed' AND l.xmin=pg_current_xact_id()::text::xid)
        ) THEN RAISE check_violation USING MESSAGE='VK identity confirmation requires current typed receipt'; END IF;
    END IF;
    IF OLD.state='confirmed' AND EXISTS (SELECT FROM publication_f6.vk_identity_policy p WHERE (p.target,p.due)=(OLD.target,OLD.due))
       AND NEW IS DISTINCT FROM OLD THEN
        IF publication_f6.photo_retention_appointment_redaction_ok(OLD,NEW) IS DISTINCT FROM true THEN
            RAISE check_violation USING MESSAGE='VK identity confirmed row immutable'; END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE VIEW publication_f6.vk_identity_confirmed AS
    SELECT o.target,o.due,o.plan_hash,o.occurrence,o.known_post,o.policy_version,o.source_sha,o.source_tree,o.installed_oci,
        o.attempt,o.owner,o.epoch,o.caption_sha,o.content_status,o.group_id,o.invocation,o.observed_at
    FROM publication_f6.vk_identity_observation o JOIN publication_f6.appointment a USING(target,due)
    WHERE o.publication_status='confirmed' AND a.state='confirmed'
      AND CASE WHEN a.frames_erased_at IS NULL THEN true ELSE publication_f6.photo_retention_archived_valid(a.target,a.due) END
      AND (a.post_id,a.owner,a.epoch,a.wall_group_id,a.accepted_at)=(o.known_post,o.owner,o.epoch,o.group_id,o.accepted_at)
      AND EXISTS(SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.at)=(o.target,o.due,o.observed_at) AND e.kind='confirmed')
      AND EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.invocation,l.slot,l.at)=(o.target,o.due,o.invocation,o.slot,o.observed_at)
          AND l.phase='TERMINAL' AND l.status='recorded_confirmed');
-- Run lock is session scoped and distinct from the existing per-slot xact lock.
CREATE FUNCTION publication_f6.photo_retention_run_key(p_target text) RETURNS bigint LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog,pg_temp AS $$ SELECT hashtextextended('photo-retention-run:'||p_target,720720) $$;
CREATE FUNCTION publication_f6.photo_retention_run_owned(p_target text) RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
 SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid() AND granted AND mode='ExclusiveLock' AND objsubid=1
 AND classid=((publication_f6.photo_retention_run_key(p_target)>>32)&4294967295)::oid AND objid=(publication_f6.photo_retention_run_key(p_target)&4294967295)::oid)
$$;
CREATE FUNCTION publication_f6.photo_retention_scope_ok(p_target text,p_run boolean) RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
 SELECT session_user='catruler_photo_retention_runner' AND current_user='catruler_photo_retention_owner' AND p_target IS NOT NULL
 AND EXISTS(SELECT FROM publication_f6.photo_retention_scope s WHERE s.target=p_target AND s.enabled)
 AND (NOT p_run OR (publication_f6.photo_retention_run_owned(p_target) AND EXISTS(SELECT FROM publication_f6.photo_retention_scope s WHERE s.target=p_target AND s.run_pid=pg_backend_pid() AND s.run_started_at<=clock_timestamp() AND clock_timestamp()<s.run_started_at+interval '60 seconds')))
$$;
CREATE FUNCTION publication_f6.photo_retention_run_lock_v1(p_target text) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE n timestamptz; changed integer; BEGIN
 IF NOT publication_f6.photo_retention_scope_ok(p_target,false) OR publication_f6.photo_retention_run_owned(p_target) THEN RETURN false; END IF;
 IF NOT pg_try_advisory_lock(publication_f6.photo_retention_run_key(p_target)) THEN RETURN false; END IF;
 BEGIN n=publication_f6.photo_retention_clock_v1(p_target);UPDATE publication_f6.photo_retention_scope SET run_pid=pg_backend_pid(),run_started_at=n,run_examined=0,run_purged=0,run_bytes=0 WHERE target=p_target AND enabled;GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='photo retention run reservation'; END IF;
 EXCEPTION WHEN OTHERS THEN PERFORM pg_advisory_unlock(publication_f6.photo_retention_run_key(p_target));RAISE; END;RETURN true; END $$;
CREATE FUNCTION publication_f6.photo_retention_run_unlock_v1(p_target text) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN IF NOT publication_f6.photo_retention_scope_ok(p_target,false) OR NOT publication_f6.photo_retention_run_owned(p_target) THEN RETURN false; END IF;
 RETURN pg_advisory_unlock(publication_f6.photo_retention_run_key(p_target)); END $$;
CREATE FUNCTION publication_f6.photo_retention_clock_v1(p_target text) RETURNS timestamptz LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE n timestamptz=clock_timestamp(); BEGIN
 IF NOT publication_f6.photo_retention_scope_ok(p_target,false) OR NOT isfinite(n) OR EXISTS(SELECT FROM publication_f6.photo_retention_scope s WHERE s.target=p_target AND s.last_db_clock>n) THEN RAISE check_violation USING MESSAGE='photo retention clock or scope hold'; END IF; RETURN n;
END $$;
CREATE FUNCTION publication_f6.photo_retention_cursor_v1(p_target text) RETURNS timestamptz LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN IF NOT publication_f6.photo_retention_scope_ok(p_target,false) THEN RAISE insufficient_privilege USING MESSAGE='photo retention scope'; END IF;
 RETURN (SELECT s.cursor_due FROM publication_f6.photo_retention_scope s WHERE s.target=p_target);
END $$;
CREATE FUNCTION publication_f6.photo_retention_page_v1(p_target text,p_limit integer) RETURNS TABLE(due timestamptz,occurrence uuid,cursor_due timestamptz) LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE n timestamptz; c timestamptz; BEGIN
 IF NOT publication_f6.photo_retention_scope_ok(p_target,true) OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 24 THEN RAISE insufficient_privilege USING MESSAGE='photo retention read scope or limit'; END IF;
 n=publication_f6.photo_retention_clock_v1(p_target); c=publication_f6.photo_retention_cursor_v1(p_target);
 RETURN QUERY WITH bounded AS MATERIALIZED(SELECT a.due FROM publication_f6.appointment a WHERE a.target=p_target AND a.state='confirmed' AND a.frames_erased_at IS NULL AND a.due<=n-interval '720 hours' AND (c IS NULL OR a.due>c) ORDER BY a.due LIMIT p_limit)
 SELECT b.due,p.occurrence,c FROM bounded b LEFT JOIN publication_f6.vk_identity_policy p ON (p.target,p.due)=(p_target,b.due) ORDER BY b.due;
END $$;
CREATE FUNCTION publication_f6.photo_retention_advance_v1(p_target text,p_expected_cursor timestamptz,p_due timestamptz) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE n timestamptz; changed integer; BEGIN
 IF NOT publication_f6.photo_retention_scope_ok(p_target,true) OR p_due IS NULL OR NOT isfinite(p_due) OR (p_expected_cursor IS NOT NULL AND p_due<=p_expected_cursor) THEN RETURN false; END IF;
 n=publication_f6.photo_retention_clock_v1(p_target);
 -- No arbitrarily skipped eligible candidates: prior known purge may now be absent from partial index.
 IF NOT EXISTS(SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(p_target,p_due) AND a.state='confirmed' AND a.due<=n-interval '720 hours') OR EXISTS(SELECT FROM publication_f6.appointment a WHERE a.target=p_target AND a.state='confirmed' AND a.frames_erased_at IS NULL AND (p_expected_cursor IS NULL OR a.due>p_expected_cursor) AND a.due<p_due AND a.due<=n-interval '720 hours') THEN RETURN false; END IF;
 UPDATE publication_f6.photo_retention_scope SET cursor_due=p_due,last_db_clock=n WHERE target=p_target AND enabled AND cursor_due IS NOT DISTINCT FROM p_expected_cursor AND (last_db_clock IS NULL OR last_db_clock<=n);
 GET DIAGNOSTICS changed=ROW_COUNT;RETURN changed=1;
END $$;
CREATE FUNCTION publication_f6.photo_retention_reset_cursor_v1(p_target text,p_expected_cursor timestamptz) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE n timestamptz; changed integer; BEGIN
 IF NOT publication_f6.photo_retention_scope_ok(p_target,true) THEN RETURN false; END IF;n=publication_f6.photo_retention_clock_v1(p_target);
 IF EXISTS(SELECT FROM publication_f6.appointment a WHERE a.target=p_target AND a.state='confirmed' AND a.frames_erased_at IS NULL AND a.due<=n-interval '720 hours' AND (p_expected_cursor IS NULL OR a.due>p_expected_cursor)) THEN RETURN false; END IF;
 UPDATE publication_f6.photo_retention_scope SET cursor_due=NULL,last_db_clock=n WHERE target=p_target AND enabled AND cursor_due IS NOT DISTINCT FROM p_expected_cursor AND (last_db_clock IS NULL OR last_db_clock<=n);
 GET DIAGNOSTICS changed=ROW_COUNT;RETURN changed=1;
END $$;
CREATE FUNCTION publication_f6.photo_retention_receipt_v1(p_target text,p_due timestamptz,p_occurrence uuid) RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF NOT publication_f6.photo_retention_scope_ok(p_target,false) THEN RAISE insufficient_privilege USING MESSAGE='photo retention receipt scope'; END IF;
 IF NOT EXISTS(SELECT FROM publication_f6.photo_retention_receipt r WHERE (r.target,r.due)=(p_target,p_due)) THEN RETURN 'absent'; END IF;
 IF NOT EXISTS(SELECT FROM publication_f6.photo_retention_receipt r WHERE (r.target,r.due,r.occurrence)=(p_target,p_due,p_occurrence)) OR NOT publication_f6.photo_retention_archived_valid(p_target,p_due) THEN RAISE check_violation USING MESSAGE='photo retention inconsistent receipt'; END IF;
 RETURN 'purged';
END $$;
CREATE FUNCTION publication_f6.expire_photo_bytes_v1(p_target text,p_due timestamptz,p_occurrence uuid,p_host_utc timestamptz) RETURNS TABLE(outcome text,logical_bytes bigint) LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET jit=off SET join_collapse_limit=1 SET from_collapse_limit=1 SET max_parallel_workers_per_gather=0 SET work_mem='4MB' AS $$
DECLARE n timestamptz; a publication_f6.appointment%ROWTYPE; g publication_f6.generation_item%ROWTYPE; p record; sizes integer[]; bytes bigint; changed integer; seen integer=0;
BEGIN
 IF NOT publication_f6.photo_retention_scope_ok(p_target,true) OR p_due IS NULL OR NOT isfinite(p_due) THEN RAISE insufficient_privilege USING MESSAGE='photo retention slot scope'; END IF;
 n=publication_f6.photo_retention_clock_v1(p_target);
 IF p_host_utc IS NULL OR NOT isfinite(p_host_utc) OR abs(extract(epoch FROM n-p_host_utc))>5 THEN RAISE check_violation USING MESSAGE='photo retention untrusted clock'; END IF;
 UPDATE publication_f6.photo_retention_scope SET run_examined=run_examined+1 WHERE target=p_target AND enabled AND run_pid=pg_backend_pid() AND run_examined<24 AND run_started_at<=n AND n<run_started_at+interval '60 seconds';
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='photo retention run examination cap'; END IF;
 -- The existing lock order is mandatory. Busy never retries in this transaction.
 BEGIN
  PERFORM 1 FROM publication_f6.target WHERE name=p_target FOR SHARE NOWAIT;
  IF NOT FOUND THEN RETURN QUERY SELECT 'ineligible'::text,0::bigint;RETURN; END IF;
  IF NOT pg_try_advisory_xact_lock(publication_f6.expiry_key(p_target,p_due)) THEN RETURN QUERY SELECT 'busy'::text,0::bigint;RETURN; END IF;
  PERFORM 1 FROM publication_f6.photo_retention_scope WHERE target=p_target AND enabled FOR SHARE NOWAIT;
  IF NOT FOUND THEN RAISE insufficient_privilege USING MESSAGE='photo retention disabled scope'; END IF;
  -- First only metadata/proof; never materialize media on a failed candidate.
  PERFORM 1 FROM publication_f6.appointment WHERE (target,due)=(p_target,p_due) FOR UPDATE NOWAIT;
  IF NOT FOUND THEN RETURN QUERY SELECT 'ineligible'::text,0::bigint;RETURN; END IF;
  IF EXISTS(SELECT FROM publication_f6.photo_retention_receipt x WHERE (x.target,x.due)=(p_target,p_due)) THEN
   IF publication_f6.photo_retention_receipt_v1(p_target,p_due,p_occurrence)='purged' THEN RETURN QUERY SELECT 'already_purged'::text,0::bigint;RETURN; END IF;
  END IF;
  IF EXISTS(SELECT FROM publication_f6.photo_retention_hold h WHERE (h.target,h.due)=(p_target,p_due)) THEN RETURN QUERY SELECT 'held'::text,0::bigint;RETURN; END IF;
  SELECT * INTO p FROM publication_f6.photo_retention_confirmed_proof v WHERE (v.target,v.due,v.occurrence)=(p_target,p_due,p_occurrence);
  IF NOT FOUND OR NOT EXISTS(SELECT FROM publication_f6.target t WHERE t.name=p_target AND t.wall_group_id=p.group_id AND NOT t.bridge_fixture) OR publication_f6.photo_retention_age_ok(p.due,p.deadline,p.accepted_at,p.confirmed_at,p.lease_until,n) IS DISTINCT FROM true THEN RETURN QUERY SELECT 'ineligible'::text,0::bigint;RETURN; END IF;
  -- Lock sorted generation keys without reading payloads; do not bind prep owner to send owner.
  PERFORM 1 FROM publication_f6.generation_item x WHERE (x.target,x.due)=(p_target,p_due) ORDER BY x.ordinal FOR UPDATE NOWAIT;
 EXCEPTION WHEN lock_not_available THEN RETURN QUERY SELECT 'busy'::text,0::bigint;RETURN;
 END;
 SELECT * INTO a FROM publication_f6.appointment x WHERE (x.target,x.due)=(p_target,p_due);
 IF a.frames IS NULL OR a.frames_erased_at IS NOT NULL OR a.frame_hashes IS DISTINCT FROM p.frame_hashes OR cardinality(a.frames)<>4 OR array_lower(a.frames,1)<>1 OR array_position(a.frames,NULL) IS NOT NULL THEN RAISE check_violation USING MESSAGE='photo retention exact frame manifest'; END IF;
 sizes=ARRAY[octet_length(a.frames[1]),octet_length(a.frames[2]),octet_length(a.frames[3]),octet_length(a.frames[4])];
 IF array_position(sizes,NULL) IS NOT NULL OR NOT(1<=ALL(sizes) AND 1048576>=ALL(sizes)) THEN RAISE check_violation USING MESSAGE='photo retention frame size guard'; END IF;
 bytes=2*(sizes[1]::bigint+sizes[2]+sizes[3]+sizes[4]);IF bytes>8388608 THEN RAISE check_violation USING MESSAGE='photo retention slot byte cap'; END IF;
 FOR g IN SELECT * FROM publication_f6.generation_item x WHERE (x.target,x.due)=(p_target,p_due) ORDER BY x.ordinal LOOP
  IF g.ordinal<>seen OR g.status<>'ready' OR g.payload IS NULL OR g.payload_erased_at IS NOT NULL OR g.payload_hash IS DISTINCT FROM encode(sha256(g.payload),'hex') THEN RAISE check_violation USING MESSAGE='photo retention exact generation ordinal'; END IF;
  IF g.ordinal=0 THEN IF g.payload IS DISTINCT FROM convert_to(a.caption,'UTF8') OR g.payload_hash IS DISTINCT FROM p.caption_sha THEN RAISE check_violation USING MESSAGE='photo retention caption intact'; END IF;
  ELSIF g.payload IS DISTINCT FROM a.frames[g.ordinal] OR octet_length(g.payload) IS DISTINCT FROM sizes[g.ordinal] OR g.payload_hash IS DISTINCT FROM a.frame_hashes[g.ordinal] THEN RAISE check_violation USING MESSAGE='photo retention exact duplicated frame'; END IF;
  seen=seen+1;
 END LOOP;
 IF seen<>5 THEN RAISE check_violation USING MESSAGE='photo retention exact five generation rows'; END IF;
 n=publication_f6.photo_retention_clock_v1(p_target);
 IF abs(extract(epoch FROM n-p_host_utc))>5 OR publication_f6.photo_retention_age_ok(p.due,p.deadline,p.accepted_at,p.confirmed_at,p.lease_until,n) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='photo retention clock recheck'; END IF;
 UPDATE publication_f6.photo_retention_scope SET run_purged=run_purged+1,run_bytes=run_bytes+bytes WHERE target=p_target AND enabled AND run_pid=pg_backend_pid() AND run_purged<6 AND run_bytes+bytes<=50331648 AND n<run_started_at+interval '60 seconds';
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='photo retention run media cap'; END IF;
 INSERT INTO publication_f6.photo_retention_receipt(target,due,occurrence,invocation,plan_hash,source_sha,source_tree,installed_oci,attempt,owner,epoch,group_id,post_id,slot,accepted_at,confirmed_at,deadline,erased_at,erasure_xid,caption_sha,content_status,reason,proof_bits,expected_refs,observed_refs,expected_ref_digest,observed_ref_digest,frame_hashes,frame_sizes,logical_bytes)
 VALUES(p.target,p.due,p.occurrence,p.invocation,p.plan_hash,p.source_sha,p.source_tree,p.installed_oci,p.attempt,p.owner,p.epoch,p.group_id,p.post_id,p.slot,p.accepted_at,p.confirmed_at,p.deadline,n,pg_current_xact_id(),p.caption_sha,p.content_status,p.reason,p.proof_bits,p.expected_refs,p.observed_refs,p.expected_ref_digest,p.observed_ref_digest,a.frame_hashes,sizes,bytes);
 UPDATE publication_f6.appointment SET frames=NULL,frames_erased_at=n WHERE (target,due)=(p_target,p_due) AND state='confirmed' AND frames_erased_at IS NULL;
 GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='photo retention appointment CAS'; END IF;
 FOR seen IN 1..4 LOOP
  UPDATE publication_f6.generation_item SET payload=NULL,payload_erased_at=n WHERE (target,due,ordinal)=(p_target,p_due,seen) AND status='ready' AND payload_erased_at IS NULL;
  GET DIAGNOSTICS changed=ROW_COUNT;IF changed<>1 THEN RAISE check_violation USING MESSAGE='photo retention generation CAS'; END IF;
 END LOOP;
 IF NOT publication_f6.photo_retention_archived_valid(p_target,p_due) THEN RAISE check_violation USING MESSAGE='photo retention exact postcondition'; END IF;
 RETURN QUERY SELECT 'purged'::text,bytes;
END $$;
-- Read-only normalized catalog for the dedicated runner's pinned readiness check.
CREATE FUNCTION publication_f6.photo_retention_catalog_sha_v1() RETURNS text LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
WITH rel AS (
 SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.relispartition,c.reloptions
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='publication_f6' AND c.relname IN ('appointment','generation_item','photo_retention_scope','photo_retention_hold','photo_retention_receipt','photo_retention_confirmed_proof')
), fun AS (
 SELECT p.oid,p.proname,pg_get_function_identity_arguments(p.oid) args,p.prosrc,p.proconfig,p.prosecdef,p.provolatile,p.proparallel,p.proisstrict,p.proleakproof,l.lanname
 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
 WHERE n.nspname='publication_f6' AND (p.proname LIKE 'photo_retention_%' OR p.proname IN ('expire_photo_bytes_v1','assert_sealed_manifest','seal_generation_item','vk_identity_confirm_guard'))
), rows AS (
 SELECT r.relname,'relation' kind,r.relname key,jsonb_build_array(r.relkind,r.relpersistence,r.relrowsecurity,r.relforcerowsecurity,r.relispartition,r.reloptions) item FROM rel r
 UNION ALL SELECT r.relname,'column',a.attname,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid))
 FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
 UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
 UNION ALL SELECT f.proname,'function',f.args,jsonb_build_array(f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,f.lanname,pg_get_function_result(f.oid)) FROM fun f

) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows;
$$;
REVOKE ALL ON publication_f6.photo_retention_scope,publication_f6.photo_retention_hold,publication_f6.photo_retention_receipt,publication_f6.photo_retention_confirmed_proof FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.photo_retention_catalog_sha_v1(),publication_f6.photo_retention_age_ok(timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz),publication_f6.photo_retention_ref_digest(bigint[]),publication_f6.photo_retention_hold_guard(),publication_f6.photo_retention_receipt_guard(),publication_f6.photo_retention_archived_valid(text,timestamptz),publication_f6.photo_retention_appointment_redaction_ok(publication_f6.appointment,publication_f6.appointment),publication_f6.photo_retention_appointment_new(),publication_f6.photo_retention_run_key(text),publication_f6.photo_retention_run_owned(text),publication_f6.photo_retention_scope_ok(text,boolean),publication_f6.photo_retention_run_lock_v1(text),publication_f6.photo_retention_run_unlock_v1(text),publication_f6.photo_retention_clock_v1(text),publication_f6.photo_retention_cursor_v1(text),publication_f6.photo_retention_page_v1(text,integer),publication_f6.photo_retention_advance_v1(text,timestamptz,timestamptz),publication_f6.photo_retention_reset_cursor_v1(text,timestamptz),publication_f6.photo_retention_receipt_v1(text,timestamptz,uuid),publication_f6.expire_photo_bytes_v1(text,timestamptz,uuid,timestamptz) FROM PUBLIC;
-- END PHOTO RETENTION V1
DO $retention_guard$ BEGIN
 IF (WITH rel AS (
 SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.relispartition,c.reloptions
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='publication_f6' AND c.relname IN ('appointment','generation_item','photo_retention_scope','photo_retention_hold','photo_retention_receipt','photo_retention_confirmed_proof')
), fun AS (
 SELECT p.oid,p.proname,pg_get_function_identity_arguments(p.oid) args,p.prosrc,p.proconfig,p.prosecdef,p.provolatile,p.proparallel,p.proisstrict,p.proleakproof,l.lanname
 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
 WHERE n.nspname='publication_f6' AND (p.proname LIKE 'photo_retention_%' OR p.proname IN ('expire_photo_bytes_v1','assert_sealed_manifest','seal_generation_item','vk_identity_confirm_guard'))
), rows AS (
 SELECT r.relname,'relation' kind,r.relname key,jsonb_build_array(r.relkind,r.relpersistence,r.relrowsecurity,r.relforcerowsecurity,r.relispartition,r.reloptions) item FROM rel r
 UNION ALL SELECT r.relname,'column',a.attname,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid))
 FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
 UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
 UNION ALL SELECT f.proname,'function',f.args,jsonb_build_array(f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,f.lanname,pg_get_function_result(f.oid)) FROM fun f

) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) IS DISTINCT FROM (CASE (SELECT CASE
 WHEN pg_catalog.to_regnamespace('catruler_admin_prep') IS NULL THEN 'bare'
 WHEN (SELECT count(*)=1
       FROM pg_catalog.pg_proc f JOIN pg_catalog.pg_namespace fn ON fn.oid=f.pronamespace
       WHERE fn.nspname='catruler_admin_prep' AND f.proname='appointment_fence_v1')
   AND (SELECT count(*)=4 AND bool_and(
        t.relkind='r' AND t.relpersistence='p' AND t.relowner=n.nspowner AND t.relowner=c.relowner
        AND NOT t.relrowsecurity AND NOT t.relforcerowsecurity AND NOT t.relispartition AND t.reloptions IS NULL
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhrelid=t.oid OR i.inhparent=t.oid)
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid=t.oid AND a.attacl IS NOT NULL)
        AND (SELECT count(*)=7 AND count(DISTINCT x.privilege_type)=7 AND bool_and(
             x.grantee=t.relowner AND x.grantor=t.relowner AND NOT x.is_grantable
             AND x.privilege_type IN ('SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER'))
             FROM pg_catalog.aclexplode(coalesce(t.relacl,pg_catalog.acldefault('r',t.relowner))) x) IS TRUE
        AND (SELECT count(*)=1 AND bool_and(f.proowner=t.relowner AND f.proowner=fn.nspowner
             AND fn.nspname='catruler_admin_prep' AND f.proname='append_only_v1'
             AND (SELECT count(*)=1 AND bool_and(x.grantee=f.proowner AND x.grantor=f.proowner
                      AND x.privilege_type='EXECUTE' AND NOT x.is_grantable)
                  FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) x) IS TRUE)
             FROM pg_catalog.pg_trigger a JOIN pg_catalog.pg_proc f ON f.oid=a.tgfoid
             JOIN pg_catalog.pg_namespace fn ON fn.oid=f.pronamespace
             WHERE a.tgrelid=t.oid AND NOT a.tgisinternal) IS TRUE)
        FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
        JOIN pg_catalog.pg_class c ON c.oid=pg_catalog.to_regclass('publication_f6.appointment')
        WHERE n.nspname='catruler_admin_prep' AND t.relname IN ('grant_v1','consumed_v1','send_admitted_v1','revoked_v1')) IS TRUE
   AND (WITH rel AS (
 SELECT c.oid,c.relname
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='catruler_admin_prep' AND c.relname IN ('grant_v1','consumed_v1','send_admitted_v1','revoked_v1')
), rows AS (
 SELECT r.relname,'column' kind,a.attname key,pg_catalog.jsonb_build_array(a.attnum,a.atttypid::pg_catalog.regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_catalog.pg_get_expr(d.adbin,d.adrelid)) item
 FROM rel r JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,pg_catalog.jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_catalog.pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_catalog.pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'index',i.relname,pg_catalog.jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_catalog.pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_catalog.pg_index x ON x.indrelid=r.oid JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'trigger',t.tgname,pg_catalog.jsonb_build_array(t.tgenabled,t.tgtype,pg_catalog.pg_get_triggerdef(t.oid,false),f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,l.lanname,pg_catalog.pg_get_function_result(f.oid)) FROM rel r JOIN pg_catalog.pg_trigger t ON t.tgrelid=r.oid JOIN pg_catalog.pg_proc f ON f.oid=t.tgfoid JOIN pg_catalog.pg_language l ON l.oid=f.prolang WHERE NOT t.tgisinternal
) SELECT pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows)='a3d6164a7ec04d0ccadd0692912671fb85db48966bed9e735709af7d841f58ab'
   AND (SELECT count(*)=1 AND bool_and(
        f.proowner=c.relowner AND f.proowner=n.nspowner
        AND f.prokind='f' AND f.pronargs=0 AND f.prorettype='pg_catalog.trigger'::pg_catalog.regtype
        AND f.prosecdef AND f.provolatile='v' AND f.proparallel='u' AND NOT f.proisstrict AND NOT f.proleakproof
        AND l.lanname='plpgsql' AND f.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
        AND pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(f.prosrc,'UTF8')),'hex')='881252ffdd86ab76528d7612ffbe093e34e34e713702fb96f7df359128de17e0'
        AND t.tgtype=19 AND t.tgenabled='O' AND NOT t.tgisinternal AND t.tgconstraint=0
        AND NOT t.tgdeferrable AND NOT t.tginitdeferred AND t.tgnargs=0
        AND t.tgargs=''::bytea AND t.tgattr=''::pg_catalog.int2vector AND t.tgqual IS NULL
        AND t.tgoldtable IS NULL AND t.tgnewtable IS NULL
        AND (SELECT count(*)=1 AND bool_and(a.grantee=f.proowner AND a.grantor=f.proowner
                     AND a.privilege_type='EXECUTE' AND NOT a.is_grantable)
             FROM pg_catalog.aclexplode(coalesce(f.proacl,pg_catalog.acldefault('f',f.proowner))) a) IS TRUE)
       FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid
       JOIN pg_catalog.pg_proc f ON f.oid=t.tgfoid
       JOIN pg_catalog.pg_namespace n ON n.oid=f.pronamespace
       JOIN pg_catalog.pg_language l ON l.oid=f.prolang
       WHERE c.oid=pg_catalog.to_regclass('publication_f6.appointment')
         AND t.tgname='admin_prep_appointment_fence_v1'
         AND n.nspname='catruler_admin_prep' AND f.proname='appointment_fence_v1') IS TRUE
 THEN 'admin'
 ELSE 'hold' END)
 WHEN 'bare' THEN 'dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de'
 WHEN 'admin' THEN 'fc85c4bbb77f21312b7a4334a59b14c81826b011582d6bce4c05f6911417e5aa'
 ELSE NULL END) OR (WITH rel AS (
 SELECT c.oid,c.relname,c.relkind,c.relpersistence,c.relrowsecurity,c.relforcerowsecurity,c.relispartition,c.reloptions
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='publication_f6' AND c.relname IN ('vk_identity_policy','vk_identity_observation','vk_identity_read_lifecycle','vk_identity_confirmed','vk_identity_promotion_observed')
), fun AS (
 SELECT p.oid,p.proname,pg_get_function_identity_arguments(p.oid) args,p.prosrc,p.proconfig,p.prosecdef,p.provolatile,p.proparallel,p.proisstrict,p.proleakproof,l.lanname
 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
 WHERE n.nspname='publication_f6' AND (p.proname LIKE 'vk_identity_%' OR p.proname IN ('record_vk_identity_v1','reserve_vk_identity_read_v1','finish_vk_identity_read_unknown_v1'))
), rows AS (
 SELECT r.relname,'relation' kind,r.relname key,jsonb_build_array(r.relkind,r.relpersistence,r.relrowsecurity,r.relforcerowsecurity,r.relispartition,r.reloptions) item FROM rel r
 UNION ALL SELECT r.relname,'column',a.attname,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid))
 FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
 UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
 UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
 UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
 UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
 UNION ALL SELECT f.proname,'function',f.args,jsonb_build_array(f.prosrc,f.proconfig,f.prosecdef,f.provolatile,f.proparallel,f.proisstrict,f.proleakproof,f.lanname,pg_get_function_result(f.oid)) FROM fun f
 UNION ALL SELECT c.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc)
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_trigger t ON t.tgrelid=c.oid JOIN pg_proc p ON p.oid=t.tgfoid
 WHERE n.nspname='publication_f6' AND c.relname IN ('appointment','event','vk_verify_observation') AND NOT t.tgisinternal AND t.tgname LIKE 'vk_identity_%'
) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) IS DISTINCT FROM '270592677334c468319b236276f3aa02deec43403104116b69d1f127e385c212' THEN
 RAISE check_violation USING MESSAGE='photo retention post-migration catalog drift'; END IF;
END $retention_guard$;
COMMIT;
