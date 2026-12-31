-- Additive, exact compatibility for the previously installed admin-prep V1 fence.
-- No role/ACL changes, no target activation, no data operation. Apply only after both schemas.
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL lock_timeout='1s';
DO $compat_guard$ BEGIN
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

) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) IS DISTINCT FROM 'fc85c4bbb77f21312b7a4334a59b14c81826b011582d6bce4c05f6911417e5aa'
 OR (WITH rel AS (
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
) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) IS DISTINCT FROM '270592677334c468319b236276f3aa02deec43403104116b69d1f127e385c212'
 OR (SELECT CASE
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
 ELSE 'hold' END) IS DISTINCT FROM 'admin'
 THEN RAISE check_violation USING MESSAGE='photo retention admin compatibility pre catalog drift'; END IF;
END $compat_guard$;
CREATE OR REPLACE FUNCTION catruler_admin_prep.appointment_fence_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    g catruler_admin_prep.grant_v1%ROWTYPE;
    c catruler_admin_prep.consumed_v1%ROWTYPE;
    v catruler_admin_prep.send_admitted_v1%ROWTYPE;
    retention_receipt publication_f6.photo_retention_receipt%ROWTYPE;
    at timestamptz;
    allowed publication_f6.appointment%ROWTYPE;
    expires boolean;
BEGIN
    SELECT * INTO g FROM catruler_admin_prep.grant_v1
      WHERE (target,due)=(OLD.target,OLD.due);
    IF NOT FOUND OR NEW IS NOT DISTINCT FROM OLD THEN RETURN NEW; END IF;
    -- Only receipt-backed byte redaction of a previously confirmed admin slot.
    -- This trigger executes as its incumbent owner, so bind the actual session.
    IF session_user='catruler_photo_retention_runner' AND OLD.state='confirmed' AND NEW.state='confirmed' THEN
        SELECT * INTO v FROM catruler_admin_prep.send_admitted_v1 WHERE approval=g.approval;
        IF NOT FOUND OR v.vk_owner IS DISTINCT FROM OLD.owner THEN
            RAISE EXCEPTION 'admin prep retention send evidence is missing' USING ERRCODE='check_violation';
        END IF;
        SELECT * INTO retention_receipt FROM publication_f6.photo_retention_receipt x
          WHERE (x.target,x.due)=(OLD.target,OLD.due) AND x.xmin=pg_current_xact_id()::text::xid
            AND x.erasure_xid=pg_current_xact_id();
        IF NOT FOUND OR (retention_receipt.target,retention_receipt.due,retention_receipt.occurrence,retention_receipt.plan_hash,retention_receipt.epoch,retention_receipt.group_id,retention_receipt.source_sha,retention_receipt.installed_oci,retention_receipt.deadline)
             IS DISTINCT FROM (g.target,g.due,g.occurrence,g.plan_hash,g.epoch,g.group_id,g.source_sha,g.installed_oci,g.deadline)
           OR (OLD.target,OLD.due,OLD.epoch,OLD.wall_group_id,OLD.prepare_at,OLD.deadline,OLD.owner,OLD.post_id,OLD.accepted_at)
             IS DISTINCT FROM (g.target,g.due,g.epoch,g.group_id,g.prepare_at,g.deadline,v.vk_owner,retention_receipt.post_id,retention_receipt.accepted_at)
           OR retention_receipt.owner IS DISTINCT FROM v.vk_owner
           OR EXISTS (SELECT FROM catruler_admin_prep.revoked_v1 x WHERE x.approval=g.approval)
           OR publication_f6.photo_retention_appointment_redaction_ok(OLD,NEW) IS DISTINCT FROM true THEN
            RAISE EXCEPTION 'admin prep exact retention receipt is missing' USING ERRCODE='check_violation';
        END IF;
        RETURN NEW;
    END IF;
    at := clock_timestamp();
    allowed := OLD;
    allowed.state := NEW.state;
    expires := OLD.deadline<=at AND (OLD.lease_until IS NULL OR OLD.lease_until<=at);

    IF OLD.state='pending' AND NEW.state='preparing' THEN
        SELECT * INTO c FROM catruler_admin_prep.consumed_v1 WHERE approval=g.approval;
        IF NOT FOUND OR c.claim_tx<>txid_current() OR session_user<>g.worker
           OR NOT (g.prepare_at<=at AND at<least(g.due,g.expires_at,c.lease_until)) THEN
            RAISE EXCEPTION 'admin prep claim is fenced' USING ERRCODE='check_violation';
        END IF;
        allowed.owner := c.owner;
        allowed.epoch := g.epoch;
        allowed.wall_group_id := g.group_id;
        allowed.lease_until := c.lease_until;
        allowed.prep_attempts := 1;
    ELSIF OLD.state='preparing' AND
          ((NEW.state='preparing' AND NOT OLD.prepare_started AND NEW.prepare_started)
           OR (NEW.state='ready' AND OLD.prepare_started)) THEN
        SELECT * INTO c FROM catruler_admin_prep.consumed_v1 WHERE approval=g.approval;
        IF NOT FOUND OR session_user<>g.worker OR OLD.owner IS DISTINCT FROM c.owner
           OR OLD.lease_until IS DISTINCT FROM c.lease_until
           OR OLD.epoch IS DISTINCT FROM g.epoch OR OLD.wall_group_id IS DISTINCT FROM g.group_id
           OR OLD.prep_attempts<>1 OR OLD.dispatch_started OR at>=least(c.lease_until,g.due,g.expires_at) THEN
            RAISE EXCEPTION 'admin prep execution is fenced' USING ERRCODE='check_violation';
        END IF;
        IF NEW.state='preparing' THEN
            allowed.prepare_started := true;
        ELSE
            allowed.lease_until := NULL;
            allowed.caption := NEW.caption;
            allowed.frames := NEW.frames;
            allowed.frame_hashes := NEW.frame_hashes;
        END IF;
    ELSIF OLD.state='ready' AND NEW.state='uploading' THEN
        SELECT * INTO v FROM catruler_admin_prep.send_admitted_v1 WHERE approval=g.approval;
        IF NOT FOUND OR v.claim_tx<>txid_current() OR session_user<>g.worker
           OR NOT (g.due<=at AND at<g.expires_at)
           OR NEW.lease_until IS NULL OR NOT (at<NEW.lease_until AND NEW.lease_until<=g.deadline) THEN
            RAISE EXCEPTION 'admin prep send is fenced' USING ERRCODE='check_violation';
        END IF;
        allowed.owner := v.vk_owner;
        allowed.lease_until := NEW.lease_until;
    ELSIF OLD.state='uploading' AND NEW.state='intent' THEN
        SELECT * INTO v FROM catruler_admin_prep.send_admitted_v1 WHERE approval=g.approval;
        IF NOT FOUND OR session_user<>g.worker OR OLD.owner IS DISTINCT FROM v.vk_owner
           OR OLD.dispatch_started OR OLD.lease_until IS NULL
           OR at>=least(OLD.lease_until,g.expires_at)
           OR (SELECT count(*) FROM publication_f6.vk_item i
               JOIN publication_f6.vk_run r USING (target,due)
               WHERE (r.target,r.due,r.owner,r.epoch,r.group_id,r.lease_until)=
                     (OLD.target,OLD.due,OLD.owner,OLD.epoch,OLD.wall_group_id,OLD.lease_until)
                 AND i.saved AND i.frame_hash=OLD.frame_hashes[i.ordinal])<>4 THEN
            RAISE EXCEPTION 'admin prep dispatch is fenced' USING ERRCODE='check_violation';
        END IF;
        allowed.dispatch_started := true;
    ELSIF OLD.state='intent' AND NEW.state='accepted' THEN
        IF session_user<>g.worker OR NOT EXISTS (
            SELECT FROM publication_f6.vk_intent i
             WHERE (i.target,i.due,i.owner,i.epoch,i.stage,i.ordinal,i.seq)=
                   (OLD.target,OLD.due,OLD.owner,OLD.epoch,'wall',0,1)
               AND i.outcome='ok' AND i.wire_started IS TRUE
               AND (i.post_id,i.finished_at)=(NEW.post_id,NEW.accepted_at)
               AND i.xmin::text::bigint=mod(txid_current(),4294967296)
        ) THEN
            RAISE EXCEPTION 'admin prep acceptance receipt is missing' USING ERRCODE='check_violation';
        END IF;
        allowed.post_id := NEW.post_id;
        allowed.accepted_at := NEW.accepted_at;
    ELSIF OLD.state='accepted' AND NEW.state='confirmed' AND session_user=g.worker THEN
        -- The existing known-ID independent readback is verified in the app.
        -- This row alone is not proof of an external publication.
        IF NOT EXISTS (
            SELECT FROM publication_f6.vk_intent i
             WHERE (i.target,i.due,i.owner,i.epoch,i.stage,i.ordinal,i.seq)=
                   (OLD.target,OLD.due,OLD.owner,OLD.epoch,'wall',0,1)
               AND i.outcome='ok' AND i.wire_started IS TRUE
               AND (i.post_id,i.finished_at)=(OLD.post_id,OLD.accepted_at)
        ) THEN
            RAISE EXCEPTION 'admin prep acceptance receipt is missing' USING ERRCODE='check_violation';
        END IF;
    ELSIF expires AND (
        (OLD.state IN ('pending','ready') AND NEW.state='missed')
        OR (OLD.state='preparing' AND
            ((OLD.prepare_started AND NEW.state='prep_unknown')
             OR (NOT OLD.prepare_started AND NEW.state='missed')))
        OR (OLD.state='uploading' AND NEW.state='upload_unknown')
        OR (OLD.state='intent' AND NEW.state='unknown')
    ) THEN
        NULL;
    ELSIF ((OLD.state='uploading' AND NEW.state='upload_unknown')
           OR (OLD.state='intent' AND NEW.state='unknown'))
          AND session_user=g.worker AND EXISTS (
            SELECT FROM publication_f6.vk_intent i
             WHERE (i.target,i.due,i.owner,i.epoch)=(OLD.target,OLD.due,OLD.owner,OLD.epoch)
               AND (i.stage='wall')=(OLD.state='intent') AND i.finished_at IS NOT NULL
               AND i.outcome<>'ok' AND i.xmin::text::bigint=mod(txid_current(),4294967296)
          ) THEN
        -- Same transaction as the already existing VK completion, not a replay.
        NULL;
    ELSE
        RAISE EXCEPTION 'admin prep transition is fenced' USING ERRCODE='check_violation';
    END IF;
    IF NEW IS DISTINCT FROM allowed THEN
        RAISE EXCEPTION 'admin prep transition changed unrelated fields' USING ERRCODE='check_violation';
    END IF;
    RETURN NEW;
END
$$;
DO $compat_guard$ BEGIN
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

) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) IS DISTINCT FROM '756bf8309d24fe306c87a02dc78ba5439d495a423947e5677999f4151c72cc49'
 OR (WITH rel AS (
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
) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) IS DISTINCT FROM '270592677334c468319b236276f3aa02deec43403104116b69d1f127e385c212'
 OR (SELECT CASE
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
        AND pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(f.prosrc,'UTF8')),'hex')='9774322b1023d2f98eb271e771ef81d6320a697b6c2d218e0fa1ee8014fbcd2c'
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
 ELSE 'hold' END) IS DISTINCT FROM 'admin'
 THEN RAISE check_violation USING MESSAGE='photo retention admin compatibility post catalog drift'; END IF;
END $compat_guard$;
COMMIT;
