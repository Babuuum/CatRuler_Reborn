-- D2-COMMON: source-only, exact Phase1 synthetic pre-TTL catalog. Admission
-- materializes a new dormant appointment; no generation/transport activation.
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
    OR inet_client_addr() IS NOT NULL OR inet_server_addr() IS NOT NULL THEN
    RAISE check_violation USING MESSAGE='derivative common v2 unsupported synthetic baseline'; END IF;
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
 IF observed_catalog IS DISTINCT FROM 'ed827e25b4f4535f2685a4cfad2a1cd4086b5e7993794930212de4bdd1c1c2ba' THEN
    RAISE check_violation USING MESSAGE='derivative common v2 unsupported catalog'; END IF;
END $baseline$;

CREATE TABLE publication_f6.derivative_admission_v2 (
 target text NOT NULL,
 due timestamptz NOT NULL,
 prepare_at timestamptz NOT NULL,
 deadline timestamptz NOT NULL,
 predecessor timestamptz NOT NULL,
 occurrence uuid NOT NULL UNIQUE CHECK(occurrence<>'00000000-0000-0000-0000-000000000000'),
 plan_hash text NOT NULL UNIQUE CHECK(plan_hash ~ '^[0-9a-f]{64}$'),
 epoch integer NOT NULL CHECK(epoch>0),
 policy_version smallint NOT NULL CHECK(policy_version=1),
 source_sha text NOT NULL CHECK(source_sha ~ '^[0-9a-f]{40}$'),
 source_tree text NOT NULL CHECK(source_tree ~ '^[0-9a-f]{40}$'),
 installed_oci text NOT NULL CHECK(installed_oci ~ '^sha256:[0-9a-f]{64}$'),
 mode text NOT NULL CHECK(mode IN ('reuse','regenerate')),
 request_id uuid NOT NULL UNIQUE REFERENCES publication_f6.derivative_request_v1(request_id),
 request_digest text NOT NULL UNIQUE CHECK(request_digest ~ '^[0-9a-f]{64}$'),
 approval_id uuid NOT NULL UNIQUE CHECK(approval_id<>'00000000-0000-0000-0000-000000000000'),
 approval_digest text NOT NULL UNIQUE CHECK(approval_digest ~ '^[0-9a-f]{64}$'),
 app_owner uuid NOT NULL CHECK(app_owner<>'00000000-0000-0000-0000-000000000000'),
 app_channel uuid NOT NULL CHECK(app_channel<>'00000000-0000-0000-0000-000000000000'),
 group_id bigint NOT NULL CHECK(group_id>0),
 generation_account text NOT NULL CHECK(generation_account ~ '^[0-9a-f]{32}$'),
 photo_account text NOT NULL CHECK(photo_account ~ '^[1-9][0-9]{0,18}$'),
 source_plan_hash text NOT NULL CHECK(source_plan_hash ~ '^[0-9a-f]{64}$'),
 source_invocation uuid NOT NULL REFERENCES publication_f6.vk_identity_observation(invocation),
 roster_digest text NOT NULL CHECK(roster_digest ~ '^[0-9a-f]{64}$'),
 observed_at timestamptz NOT NULL CHECK(isfinite(observed_at)),
 expires_at timestamptz NOT NULL CHECK(isfinite(expires_at)),
 admitted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(target,due),
 FOREIGN KEY(target,due) REFERENCES publication_f6.appointment(target,due),
 FOREIGN KEY(target,predecessor) REFERENCES publication_f6.appointment(target,due),
 FOREIGN KEY(target,due,plan_hash,epoch,occurrence,prepare_at,deadline)
    REFERENCES publication_f6.expiry_scope(target,due,plan_hash,epoch,occurrence,prepare_at,deadline),
 FOREIGN KEY(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci)
    REFERENCES publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci),
 CHECK(prepare_at=due-interval '10 minutes' AND due<deadline AND deadline<=due+interval '5 minutes' AND predecessor<due),
 CHECK(observed_at<=admitted_at AND admitted_at<expires_at AND expires_at<=observed_at+interval '5 minutes' AND admitted_at<prepare_at)
);

CREATE FUNCTION publication_f6.is_derivative_key_v2(wanted_target text,wanted_due timestamptz)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $marker$
    SELECT EXISTS (SELECT FROM publication_f6.derivative_admission_v2 a WHERE (a.target,a.due)=(wanted_target,wanted_due))
$marker$;

-- Private owner-only integrity census: the marker is never a readiness proof.
-- Existing worker child INSERT rights are not broadened or claimed isolated.
-- Any unexpected durable row is visible as HOLD; no automatic deletion/repair.
CREATE VIEW publication_f6.derivative_pending_pristine_v2 AS
SELECT d.target,d.due,d.occurrence,d.mode,d.request_id,d.plan_hash,
   CASE WHEN (a.target IS NOT NULL AND a.state='pending' AND a.predecessor=d.predecessor
     AND (t.epoch,t.wall_group_id,t.free_account,t.free_model,t.armed,t.legacy_stopped,t.restore_verified,t.bridge_fixture)
       =(d.epoch,d.group_id,d.generation_account,'cf_flux_klein',true,true,true,false)
     AND (a.prepare_at,a.deadline)=(d.prepare_at,d.deadline)
     AND a.owner IS NULL AND a.epoch IS NULL AND a.wall_group_id IS NULL AND a.lease_until IS NULL
     AND a.prep_attempts=0 AND NOT a.prepare_started AND NOT a.dispatch_started AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
     AND a.bridge_refs IS NULL AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.post_id IS NULL AND a.accepted_at IS NULL
     AND arm.enabled IS TRUE AND arm.plan_hash=d.plan_hash
     AND (e.plan_hash,e.epoch,e.occurrence,e.prepare_at,e.deadline)=(d.plan_hash,d.epoch,d.occurrence,d.prepare_at,d.deadline)
     AND (p.plan_hash,p.occurrence,p.policy_version,p.source_sha,p.source_tree,p.installed_oci)=(d.plan_hash,d.occurrence,d.policy_version,d.source_sha,d.source_tree,d.installed_oci)
     AND (q.request_digest,q.approval_digest,q.mode,q.destination_target,q.destination_due,q.destination_occurrence,q.source_plan_hash,q.source_invocation)
         =(d.request_digest,d.approval_digest,d.mode,d.target,d.due,d.occurrence,d.source_plan_hash,d.source_invocation)
     AND s.target IS NOT NULL AND ((d.mode='reuse' AND s.reuse_metadata='metadata_candidate_only' AND s.material_sha=q.source_material_sha)
        OR (d.mode='regenerate' AND s.regenerate_metadata='metadata_candidate_only' AND s.recipe_sha=q.source_recipe_sha))
     AND EXISTS (SELECT FROM publication_f6.appointment prior JOIN publication_f6.vk_identity_confirmed ic USING(target,due) WHERE (prior.target,prior.due)=(d.target,d.predecessor) AND prior.state='confirmed')
     AND NOT EXISTS (
       SELECT FROM publication_f6.appointment historical LEFT JOIN publication_f6.runtime_arm h USING(target,due)
       LEFT JOIN publication_f6.vk_identity_confirmed ic USING(target,due)
       LEFT JOIN publication_f6.retired_control_valid r USING(target,due)
       WHERE historical.target=d.target AND historical.due<>d.due AND
         (historical.due>=d.due OR historical.deadline>d.prepare_at OR h.target IS NULL OR
          NOT ((historical.state='confirmed' AND h.enabled AND ic.invocation IS NOT NULL AND
                ic.plan_hash=h.plan_hash AND ic.epoch=d.epoch AND ic.group_id=d.group_id)
               OR (historical.state='missed' AND NOT h.enabled AND r.occurrence IS NOT NULL)))
     )
     AND NOT EXISTS (SELECT FROM publication_f6.runtime_arm h WHERE h.target=d.target
       AND NOT EXISTS(SELECT FROM publication_f6.appointment x WHERE (x.target,x.due)=(h.target,h.due)))
     AND d.predecessor=(SELECT max(x.due) FROM publication_f6.appointment x WHERE x.target=d.target AND x.due<d.due AND x.state='confirmed')
     AND (SELECT count(*) FROM publication_f6.event x WHERE (x.target,x.due)=(d.target,d.due))=1
     AND EXISTS (SELECT FROM publication_f6.event x WHERE (x.target,x.due)=(d.target,d.due) AND x.kind='scheduled')
     AND NOT EXISTS (SELECT FROM publication_f6.appointment x WHERE (x.target,x.predecessor)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.generation_item x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM publication_f6.retired_control x WHERE (x.target,x.due)=(d.target,d.due))
     AND NOT EXISTS (SELECT FROM catruler_admin_prep.grant_v1 x WHERE (x.target,x.due)=(d.target,d.due))) IS TRUE
    THEN true ELSE false END AS pristine
FROM publication_f6.derivative_admission_v2 d
LEFT JOIN publication_f6.target t ON t.name=d.target
LEFT JOIN publication_f6.appointment a USING(target,due)
LEFT JOIN publication_f6.runtime_arm arm USING(target,due)
LEFT JOIN publication_f6.expiry_scope e USING(target,due)
LEFT JOIN publication_f6.vk_identity_policy p USING(target,due)
LEFT JOIN publication_f6.derivative_request_v1 q USING(request_id)
LEFT JOIN publication_f6.derivative_source_metadata_v1 s ON
 (s.target,s.due,s.occurrence,s.known_post,s.invocation,s.plan_hash,s.policy_version,s.source_sha,s.source_tree,s.installed_oci,s.group_id,s.content_status)
 =(q.source_target,q.source_due,q.source_occurrence,q.source_post,q.source_invocation,q.source_plan_hash,q.source_policy_version,q.source_sha,q.source_tree,q.installed_oci,q.source_group,q.source_content_status);
CREATE VIEW publication_f6.derivative_execution_report_v2 AS
SELECT target,due,occurrence,mode,request_id,plan_hash,
 CASE WHEN NOT pristine THEN 'drift_hold' WHEN clock_timestamp()>=due THEN 'expired_dormant_hold' ELSE 'dormant_common_only' END AS execution_status,
 false AS generation_admitted,false AS publication_admitted
FROM publication_f6.derivative_pending_pristine_v2;

CREATE FUNCTION publication_f6.derivative_admission_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE check_violation USING MESSAGE='derivative admission append-only'; END IF;
 IF current_user<>session_user OR current_user<>'cancellation_fixture_owner' OR current_database()<>'cancellation_fixture' OR NOT EXISTS (
    SELECT FROM pg_class c WHERE c.oid=TG_RELID AND pg_get_userbyid(c.relowner)=current_user
 ) THEN RAISE insufficient_privilege USING MESSAGE='derivative admission synthetic owner only'; END IF;
 NEW.admitted_at=clock_timestamp();
 IF NOT EXISTS (
    SELECT FROM publication_f6.appointment a JOIN publication_f6.runtime_arm arm USING(target,due)
    JOIN publication_f6.expiry_scope e USING(target,due,plan_hash)
    JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
    WHERE (a.target,a.due,a.prepare_at,a.deadline,a.predecessor)=(NEW.target,NEW.due,NEW.prepare_at,NEW.deadline,NEW.predecessor)
     AND (e.epoch,e.occurrence,arm.plan_hash,p.policy_version,p.source_sha,p.source_tree,p.installed_oci)=(NEW.epoch,NEW.occurrence,NEW.plan_hash,NEW.policy_version,NEW.source_sha,NEW.source_tree,NEW.installed_oci)
     AND a.state='pending' AND arm.enabled AND a.owner IS NULL AND a.epoch IS NULL AND a.lease_until IS NULL AND a.prep_attempts=0 AND NOT a.prepare_started AND NOT a.dispatch_started
     AND a.xmin=pg_current_xact_id()::text::xid AND arm.xmin=pg_current_xact_id()::text::xid AND e.xmin=pg_current_xact_id()::text::xid AND p.xmin=pg_current_xact_id()::text::xid
 ) OR NOT EXISTS (
    SELECT FROM publication_f6.derivative_request_v1 q WHERE (q.request_id,q.request_digest,q.approval_digest,q.mode,q.destination_target,q.destination_due,q.destination_occurrence,q.source_plan_hash,q.source_invocation)
     =(NEW.request_id,NEW.request_digest,NEW.approval_digest,NEW.mode,NEW.target,NEW.due,NEW.occurrence,NEW.source_plan_hash,NEW.source_invocation)
 ) OR EXISTS (SELECT FROM publication_f6.retired_control r WHERE r.occurrence=NEW.occurrence)
 OR EXISTS (SELECT FROM publication_f6.derivative_admission_v2 d WHERE d.target=NEW.target)
 OR EXISTS (SELECT FROM catruler_admin_prep.grant_v1 g WHERE g.approval=NEW.approval_id OR (g.target,g.due)=(NEW.target,NEW.due)) THEN
    RAISE check_violation USING MESSAGE='derivative admission exact new roster required'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER derivative_admission_guard_v2 BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.derivative_admission_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.derivative_admission_guard_v2();
CREATE TRIGGER derivative_admission_truncate_v2 BEFORE TRUNCATE ON publication_f6.derivative_admission_v2 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.derivative_admission_guard_v2();

CREATE FUNCTION publication_f6.derivative_appointment_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE allowed publication_f6.appointment%ROWTYPE;
BEGIN
 IF TG_OP='DELETE' THEN
    IF publication_f6.is_derivative_key_v2(OLD.target,OLD.due) THEN RAISE check_violation USING MESSAGE='derivative dormant appointment'; END IF;
    RETURN OLD;
 END IF;
 IF publication_f6.is_derivative_key_v2(OLD.target,OLD.due) OR publication_f6.is_derivative_key_v2(NEW.target,NEW.due) THEN
    allowed=OLD;allowed.state='missed';
    IF OLD.state='pending' AND OLD.deadline<=clock_timestamp() AND NEW IS NOT DISTINCT FROM allowed
       AND OLD.owner IS NULL AND OLD.epoch IS NULL AND OLD.wall_group_id IS NULL AND OLD.lease_until IS NULL AND OLD.prep_attempts=0
       AND OLD.caption IS NULL AND OLD.frames IS NULL AND OLD.frame_hashes IS NULL AND OLD.bridge_refs IS NULL AND OLD.fixture_checkpoint IS NULL AND OLD.fixture_recipe IS NULL
       AND OLD.post_id IS NULL AND OLD.accepted_at IS NULL AND NOT OLD.prepare_started AND NOT OLD.dispatch_started THEN
        -- Do not let a dormant expired slot abort an unrelated stock sweep.
        -- No UPDATE, no RETURNING row, no event or exact expiry receipt.
        RETURN NULL;
    END IF;
    RAISE check_violation USING MESSAGE='derivative dormant appointment';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER derivative_appointment_guard_v2 BEFORE UPDATE OR DELETE ON publication_f6.appointment FOR EACH ROW EXECUTE FUNCTION publication_f6.derivative_appointment_guard_v2();
CREATE FUNCTION publication_f6.derivative_arm_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF publication_f6.is_derivative_key_v2(OLD.target,OLD.due) THEN RAISE check_violation USING MESSAGE='derivative dormant arm immutable'; END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 IF publication_f6.is_derivative_key_v2(NEW.target,NEW.due) THEN RAISE check_violation USING MESSAGE='derivative dormant arm immutable'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER derivative_arm_guard_v2 BEFORE UPDATE OR DELETE ON publication_f6.runtime_arm FOR EACH ROW EXECUTE FUNCTION publication_f6.derivative_arm_guard_v2();
CREATE FUNCTION publication_f6.derivative_admin_grant_guard_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF publication_f6.is_derivative_key_v2(NEW.target,NEW.due) THEN RAISE check_violation USING MESSAGE='derivative dormant v1 grant denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER derivative_admin_grant_guard_v2 BEFORE INSERT ON catruler_admin_prep.grant_v1 FOR EACH ROW EXECUTE FUNCTION publication_f6.derivative_admin_grant_guard_v2();

REVOKE ALL ON publication_f6.derivative_admission_v2,publication_f6.derivative_pending_pristine_v2,publication_f6.derivative_execution_report_v2 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.is_derivative_key_v2(text,timestamptz),publication_f6.derivative_admission_guard_v2(),publication_f6.derivative_appointment_guard_v2(),publication_f6.derivative_arm_guard_v2(),publication_f6.derivative_admin_grant_guard_v2() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION publication_f6.is_derivative_key_v2(text,timestamptz) TO catruler_queue_worker;
COMMIT;
