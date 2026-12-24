-- Stopped-service DBA operation only. No runtime grant is executed here.
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
-- Run as the existing authenticated owner, never as a different DBA role.
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_class c JOIN pg_class e ON e.oid='publication_f6.event'::regclass JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid='publication_f6.vk_intent'::regclass AND c.relowner=e.relowner AND c.relowner=n.nspowner AND pg_get_userbyid(c.relowner)=current_user AND current_user=session_user) THEN
  RAISE EXCEPTION 'VK diagnostic migration requires existing schema owner' USING ERRCODE='insufficient_privilege';
 END IF;
END $$;
ALTER TABLE publication_f6.vk_intent
    ADD COLUMN IF NOT EXISTS diagnostic_reason text,
    ADD COLUMN IF NOT EXISTS diagnostic_v3 bytea;
ALTER TABLE publication_f6.event ADD COLUMN IF NOT EXISTS diagnostic_v3 bytea;
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='publication_f6.vk_intent'::regclass AND conname='vk_intent_diagnostic_v1') THEN
        ALTER TABLE publication_f6.vk_intent ADD CONSTRAINT vk_intent_diagnostic_v1 CHECK (
            (diagnostic_reason IS NULL OR (finished_at IS NOT NULL AND diagnostic_reason IN ('success','invalid','blocked','setup','unconfirmed','ambiguous','qualified','transient_http')))
            AND (diagnostic_v3 IS NULL OR (finished_at IS NOT NULL AND diagnostic_reason IS NOT NULL
                AND CASE WHEN octet_length(diagnostic_v3) IN (111,176) THEN get_byte(diagnostic_v3,0)=3 AND get_byte(diagnostic_v3,45)=(octet_length(diagnostic_v3)-46)/65 ELSE false END
                AND (stage='temp' OR octet_length(diagnostic_v3)=111)))
        );
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='publication_f6.event'::regclass AND conname='event_vk_diagnostic_v1') THEN
        ALTER TABLE publication_f6.event ADD CONSTRAINT event_vk_diagnostic_v1 CHECK (
            diagnostic_v3 IS NULL OR (kind='confirmed' AND CASE WHEN octet_length(diagnostic_v3)=111 THEN get_byte(diagnostic_v3,0)=3 AND get_byte(diagnostic_v3,45)=1 ELSE false END)
        );
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS publication_f6.vk_verify_observation (
    target text NOT NULL,
    due timestamptz NOT NULL,
    slot smallint NOT NULL CHECK (slot BETWEEN 1 AND 8),
    invocation uuid NOT NULL CHECK (invocation <> '00000000-0000-0000-0000-000000000000'::uuid),
    attempt uuid NOT NULL,
    owner uuid NOT NULL,
    epoch integer NOT NULL,
    stage text NOT NULL DEFAULT 'wall' CHECK (stage='wall'),
    ordinal smallint NOT NULL DEFAULT 0 CHECK (ordinal=0),
    seq smallint NOT NULL DEFAULT 1 CHECK (seq=1),
    known_post bigint NOT NULL CHECK (known_post > 0),
    at timestamptz NOT NULL,
    diagnostic_v3 bytea NOT NULL CHECK (CASE WHEN octet_length(diagnostic_v3)=111 THEN get_byte(diagnostic_v3,0)=3 AND get_byte(diagnostic_v3,45)=1 ELSE false END),
    PRIMARY KEY (target,due,slot),
    UNIQUE (target,due,invocation),
    FOREIGN KEY (target,due,stage,ordinal,seq) REFERENCES publication_f6.vk_intent(target,due,stage,ordinal,seq),
    FOREIGN KEY (target,due,attempt,owner,epoch) REFERENCES publication_f6.vk_run(target,due,attempt,owner,epoch)
);
REVOKE ALL ON publication_f6.vk_verify_observation FROM PUBLIC;
-- Exact PG16 normalized catalog closure (owner/ACL still checked separately).
SET LOCAL search_path=pg_catalog;
DO $catalog$
DECLARE actual text;
BEGIN
    SELECT (WITH rel AS (SELECT c.oid,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='publication_f6' AND c.relname IN ('vk_intent','event','vk_verify_observation')),
            rows AS (
                SELECT r.relname,'column' kind,a.attname key,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid)) item
                FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
                UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
                UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
                UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
                UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
            ) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) INTO actual;
    IF actual IS DISTINCT FROM 'b8a07de04f855a432affcd6d91f7c3d338397a0d115a5cb9389ce4656febb600'
       OR NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid='publication_f6.vk_verify_observation'::regclass AND pg_get_userbyid(c.relowner)=current_user)
       OR EXISTS (SELECT 1 FROM pg_class c WHERE c.oid IN ('publication_f6.vk_intent'::regclass,'publication_f6.event'::regclass,'publication_f6.vk_verify_observation'::regclass) AND (c.relkind<>'r' OR c.relpersistence<>'p' OR c.relrowsecurity OR c.relforcerowsecurity OR c.relispartition OR EXISTS(SELECT 1 FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)))
       OR NOT EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_language l ON l.oid=p.prolang JOIN pg_class c ON c.oid=t.tgrelid WHERE t.tgrelid='publication_f6.vk_intent'::regclass AND t.tgname='vk_intent_sealed' AND NOT t.tgisinternal AND p.proowner=c.relowner AND l.lanname='plpgsql' AND p.provolatile='v' AND NOT p.prosecdef AND p.proconfig IS NULL) THEN
        RAISE EXCEPTION 'VK diagnostic catalog drift' USING ERRCODE='check_violation';
    END IF;
END $catalog$;
COMMIT;
