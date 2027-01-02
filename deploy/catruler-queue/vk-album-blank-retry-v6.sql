-- Closed album temporary upload retry, V5 capsule decision 5.
-- Stopped service; authenticated schema owner, post-identity diagnostic predecessor only.
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
-- Run as the existing authenticated owner, never as a different DBA role.
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_class c JOIN pg_class e ON e.oid='publication_f6.event'::regclass JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid='publication_f6.vk_intent'::regclass AND c.relowner=e.relowner AND c.relowner=n.nspowner AND pg_get_userbyid(c.relowner)=current_user AND current_user=session_user) THEN
  RAISE EXCEPTION 'VK diagnostic migration requires existing schema owner' USING ERRCODE='insufficient_privilege';
 END IF;
END $$;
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
    IF actual IS DISTINCT FROM '4e2c471a7b6fceb6bd1b320dbb756bdec691f5a8b8a1ad75fb8cb9cdc403dbdd'
       OR NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid='publication_f6.vk_verify_observation'::regclass AND pg_get_userbyid(c.relowner)=current_user)
       OR EXISTS (SELECT 1 FROM pg_class c WHERE c.oid IN ('publication_f6.vk_intent'::regclass,'publication_f6.event'::regclass,'publication_f6.vk_verify_observation'::regclass) AND (c.relkind<>'r' OR c.relpersistence<>'p' OR c.relrowsecurity OR c.relforcerowsecurity OR c.relispartition OR EXISTS(SELECT 1 FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)))
       OR NOT EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_language l ON l.oid=p.prolang JOIN pg_class c ON c.oid=t.tgrelid WHERE t.tgrelid='publication_f6.vk_intent'::regclass AND t.tgname='vk_intent_sealed' AND NOT t.tgisinternal AND p.proowner=c.relowner AND l.lanname='plpgsql' AND p.provolatile='v' AND NOT p.prosecdef AND p.proconfig IS NULL) THEN
        RAISE EXCEPTION 'VK temp diagnostic catalog drift' USING ERRCODE='check_violation';
    END IF;
END $catalog$;
ALTER TABLE publication_f6.vk_intent DROP CONSTRAINT vk_intent_diagnostic_v1;
ALTER TABLE publication_f6.vk_intent ADD CONSTRAINT vk_intent_diagnostic_v1 CHECK (
    (diagnostic_reason IS NULL OR (finished_at IS NOT NULL AND diagnostic_reason IN ('success','invalid','blocked','setup','unconfirmed','ambiguous','qualified','transient_http','temp_blank')))
    AND CASE WHEN diagnostic_reason='temp_blank' THEN
        CASE WHEN diagnostic_v3 IS NOT NULL AND octet_length(diagnostic_v3)=206 THEN
                get_byte(diagnostic_v3,0)=5 AND get_byte(diagnostic_v3,45)=2
                AND substring(diagnostic_v3 FROM 2 FOR 16)<>decode(repeat('00',16),'hex')
                AND substring(diagnostic_v3 FROM 18 FOR 16)<>decode(repeat('00',16),'hex')
                AND substring(diagnostic_v3 FROM 34 FOR 8)=int8send(floor(extract(epoch FROM due))::bigint)
                AND substring(diagnostic_v3 FROM 42 FOR 4)=int4send((extract(microseconds FROM due)::bigint % 1000000)::integer)
                AND substring(diagnostic_v3 FROM 47 FOR 16)=uuid_send(attempt)
                AND substring(diagnostic_v3 FROM 63 FOR 16)=uuid_send(owner)
                AND substring(diagnostic_v3 FROM 79 FOR 8)=int8send(epoch::bigint)
                AND get_byte(diagnostic_v3,86)=ordinal AND get_byte(diagnostic_v3,87)=seq AND get_byte(diagnostic_v3,88)=1
                AND substring(diagnostic_v3 FROM 127 FOR 16)=uuid_send(attempt)
                AND substring(diagnostic_v3 FROM 143 FOR 16)=uuid_send(owner)
                AND substring(diagnostic_v3 FROM 159 FOR 8)=int8send(epoch::bigint)
                AND get_byte(diagnostic_v3,166)=ordinal AND get_byte(diagnostic_v3,167)=seq AND get_byte(diagnostic_v3,168)=2
                AND get_byte(diagnostic_v3,193)=0
                AND substring(diagnostic_v3 FROM 118 FOR 9)=decode(repeat('00',9),'hex')
                AND get_byte(diagnostic_v3,197)<=2 AND get_byte(diagnostic_v3,198)<=31
                AND get_byte(diagnostic_v3,199)<=9 AND get_byte(diagnostic_v3,200)<=63
                AND get_byte(diagnostic_v3,201)<=15 AND get_byte(diagnostic_v3,202)<=9
                AND get_byte(diagnostic_v3,203)<=10 AND get_byte(diagnostic_v3,204)<=7
                AND get_byte(diagnostic_v3,205)<=5
                AND stage='temp' AND finished_at IS NOT NULL AND wire_started IS TRUE
                AND grant_outcome IS NOT DISTINCT FROM 'ok' AND outcome='retryable_temp'
                AND post_id IS NULL
                AND get_byte(diagnostic_v3,93)=216 AND get_byte(diagnostic_v3,94)=0
                AND get_byte(diagnostic_v3,95)=143 AND get_byte(diagnostic_v3,96) IN (223,255)
                AND get_byte(diagnostic_v3,97)=0 AND get_byte(diagnostic_v3,98)=200
                AND get_byte(diagnostic_v3,99)=0 AND get_byte(diagnostic_v3,100)=0
                AND substring(diagnostic_v3 FROM 102 FOR 8)=decode(repeat('00',8),'hex')
                AND get_byte(diagnostic_v3,109)=0 AND get_byte(diagnostic_v3,110)=0
                AND get_byte(diagnostic_v3,111)=1 AND get_byte(diagnostic_v3,112) BETWEEN 1 AND 4
                AND get_byte(diagnostic_v3,113) IN (1,3) AND get_byte(diagnostic_v3,114) IN (1,3)
                AND get_byte(diagnostic_v3,115)=2 AND get_byte(diagnostic_v3,116)=2
                AND get_byte(diagnostic_v3,173)=64
                AND get_byte(diagnostic_v3,174)=0 AND get_byte(diagnostic_v3,175)=71
                AND get_byte(diagnostic_v3,176)=255 AND get_byte(diagnostic_v3,177)=0
                AND get_byte(diagnostic_v3,178)=200 AND get_byte(diagnostic_v3,179)=0
                AND get_byte(diagnostic_v3,180)=0
                AND substring(diagnostic_v3 FROM 182 FOR 8)=decode(repeat('00',8),'hex')
                AND get_byte(diagnostic_v3,189)=0 AND get_byte(diagnostic_v3,190)=0
                AND get_byte(diagnostic_v3,191)=1 AND get_byte(diagnostic_v3,192) BETWEEN 1 AND 4
                AND get_byte(diagnostic_v3,192)=get_byte(diagnostic_v3,112)
                AND get_byte(diagnostic_v3,194) IN (1,3)
                AND get_byte(diagnostic_v3,195)=2 AND get_byte(diagnostic_v3,196)=2
                AND get_byte(diagnostic_v3,197) IN (1,2) AND get_byte(diagnostic_v3,198)=31
                AND get_byte(diagnostic_v3,199)=1 AND ((get_byte(diagnostic_v3,200)=7 AND get_byte(diagnostic_v3,205)=4)
                     OR (get_byte(diagnostic_v3,200)=23 AND get_byte(diagnostic_v3,205)=5))
                AND get_byte(diagnostic_v3,201)=2 AND get_byte(diagnostic_v3,202)=1
                AND get_byte(diagnostic_v3,203)=1 AND get_byte(diagnostic_v3,204)=0
            ELSE false END
        ELSE
            (diagnostic_v3 IS NULL OR (finished_at IS NOT NULL AND diagnostic_reason IS NOT NULL
            AND CASE
                WHEN octet_length(diagnostic_v3) IN (111,176) THEN get_byte(diagnostic_v3,0)=3 AND get_byte(diagnostic_v3,45)=(octet_length(diagnostic_v3)-46)/65 AND (stage='temp' OR octet_length(diagnostic_v3)=111)
                WHEN octet_length(diagnostic_v3) IN (117,188) THEN get_byte(diagnostic_v3,0)=4 AND get_byte(diagnostic_v3,45)=(octet_length(diagnostic_v3)-46)/71 AND stage='temp' AND get_byte(diagnostic_v3,86)=ordinal AND get_byte(diagnostic_v3,87)=seq AND get_byte(diagnostic_v3,88)=1 AND CASE WHEN octet_length(diagnostic_v3)=188 THEN get_byte(diagnostic_v3,157)=ordinal AND get_byte(diagnostic_v3,158)=seq AND get_byte(diagnostic_v3,159)=2 ELSE true END
                WHEN octet_length(diagnostic_v3)=206 THEN stage='temp' AND
                get_byte(diagnostic_v3,0)=5 AND get_byte(diagnostic_v3,45)=2
                AND substring(diagnostic_v3 FROM 2 FOR 16)<>decode(repeat('00',16),'hex')
                AND substring(diagnostic_v3 FROM 18 FOR 16)<>decode(repeat('00',16),'hex')
                AND substring(diagnostic_v3 FROM 34 FOR 8)=int8send(floor(extract(epoch FROM due))::bigint)
                AND substring(diagnostic_v3 FROM 42 FOR 4)=int4send((extract(microseconds FROM due)::bigint % 1000000)::integer)
                AND substring(diagnostic_v3 FROM 47 FOR 16)=uuid_send(attempt)
                AND substring(diagnostic_v3 FROM 63 FOR 16)=uuid_send(owner)
                AND substring(diagnostic_v3 FROM 79 FOR 8)=int8send(epoch::bigint)
                AND get_byte(diagnostic_v3,86)=ordinal AND get_byte(diagnostic_v3,87)=seq AND get_byte(diagnostic_v3,88)=1
                AND substring(diagnostic_v3 FROM 127 FOR 16)=uuid_send(attempt)
                AND substring(diagnostic_v3 FROM 143 FOR 16)=uuid_send(owner)
                AND substring(diagnostic_v3 FROM 159 FOR 8)=int8send(epoch::bigint)
                AND get_byte(diagnostic_v3,166)=ordinal AND get_byte(diagnostic_v3,167)=seq AND get_byte(diagnostic_v3,168)=2
                AND get_byte(diagnostic_v3,193)=0
                AND substring(diagnostic_v3 FROM 118 FOR 9)=decode(repeat('00',9),'hex')
                AND get_byte(diagnostic_v3,197)<=2 AND get_byte(diagnostic_v3,198)<=31
                AND get_byte(diagnostic_v3,199)<=9 AND get_byte(diagnostic_v3,200)<=63
                AND get_byte(diagnostic_v3,201)<=15 AND get_byte(diagnostic_v3,202)<=9
                AND get_byte(diagnostic_v3,203)<=10 AND get_byte(diagnostic_v3,204)<=7
                AND get_byte(diagnostic_v3,205)<=5
                AND get_byte(diagnostic_v3,205) NOT IN (4,5)
                ELSE false END))
        END
);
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
    IF actual IS DISTINCT FROM '25b1e6e1aefebd342fce062b8a3b16e405bbfcc1a585a50dfedb829b9fe044a9'
       OR NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid='publication_f6.vk_verify_observation'::regclass AND pg_get_userbyid(c.relowner)=current_user)
       OR EXISTS (SELECT 1 FROM pg_class c WHERE c.oid IN ('publication_f6.vk_intent'::regclass,'publication_f6.event'::regclass,'publication_f6.vk_verify_observation'::regclass) AND (c.relkind<>'r' OR c.relpersistence<>'p' OR c.relrowsecurity OR c.relforcerowsecurity OR c.relispartition OR EXISTS(SELECT 1 FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)))
       OR NOT EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_language l ON l.oid=p.prolang JOIN pg_class c ON c.oid=t.tgrelid WHERE t.tgrelid='publication_f6.vk_intent'::regclass AND t.tgname='vk_intent_sealed' AND NOT t.tgisinternal AND p.proowner=c.relowner AND l.lanname='plpgsql' AND p.provolatile='v' AND NOT p.prosecdef AND p.proconfig IS NULL) THEN
        RAISE EXCEPTION 'VK temp diagnostic catalog drift' USING ERRCODE='check_violation';
    END IF;
END $catalog$;
COMMIT;
