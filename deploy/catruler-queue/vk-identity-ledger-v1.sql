-- Additive independent wall identity ledger v1; exact V1–V5 predecessor catalog required.
-- Stopped exact schema-owner operation; separate verified backup required.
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
    IF actual IS DISTINCT FROM '9b8aaff2e73bcf032e9c9f4302500a14e26fc6bb75df6c183a317287eed0d4cf'
       OR NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid='publication_f6.vk_verify_observation'::regclass AND pg_get_userbyid(c.relowner)=current_user)
       OR EXISTS (SELECT 1 FROM pg_class c WHERE c.oid IN ('publication_f6.vk_intent'::regclass,'publication_f6.event'::regclass,'publication_f6.vk_verify_observation'::regclass) AND (c.relkind<>'r' OR c.relpersistence<>'p' OR c.relrowsecurity OR c.relforcerowsecurity OR c.relispartition OR EXISTS(SELECT 1 FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)))
       OR NOT EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_language l ON l.oid=p.prolang JOIN pg_class c ON c.oid=t.tgrelid WHERE t.tgrelid='publication_f6.vk_intent'::regclass AND t.tgname='vk_intent_sealed' AND NOT t.tgisinternal AND p.proowner=c.relowner AND l.lanname='plpgsql' AND p.provolatile='v' AND NOT p.prosecdef AND p.proconfig IS NULL) THEN
        RAISE EXCEPTION 'VK temp diagnostic catalog drift' USING ERRCODE='check_violation';
    END IF;
END $catalog$;
-- BEGIN VK IDENTITY V1
-- Separate immutable approved-plan policy and typed independent wall-reading evidence.
-- No historic plan upgrades. Ordinary workers can only record through the scoped routine.
CREATE TABLE publication_f6.vk_identity_policy (
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL CHECK (plan_hash ~ '^[0-9a-f]{64}$'),
    occurrence uuid NOT NULL UNIQUE CHECK (occurrence <> '00000000-0000-0000-0000-000000000000'::uuid),
    policy_version smallint NOT NULL CHECK (policy_version=1),
    source_sha text NOT NULL CHECK (source_sha ~ '^[0-9a-f]{40}$'),
    source_tree text NOT NULL CHECK (source_tree ~ '^[0-9a-f]{40}$'),
    installed_oci text NOT NULL CHECK (installed_oci ~ '^sha256:[0-9a-f]{64}$'),
    PRIMARY KEY (target,due),
    UNIQUE (target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci),
    FOREIGN KEY (target,due,plan_hash) REFERENCES publication_f6.runtime_arm(target,due,plan_hash)
);
CREATE FUNCTION publication_f6.vk_identity_policy_new_only() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF current_user<>session_user OR NOT EXISTS (
        SELECT 1 FROM publication_f6.expiry_scope s
        JOIN publication_f6.runtime_arm r USING(target,due,plan_hash)
        JOIN publication_f6.appointment a USING(target,due)
        WHERE (s.target,s.due,s.plan_hash,s.occurrence)=(NEW.target,NEW.due,NEW.plan_hash,NEW.occurrence)
          AND (a.prepare_at,a.deadline)=(s.prepare_at,s.deadline)
          AND s.xmin=pg_current_xact_id()::text::xid
          AND r.xmin=pg_current_xact_id()::text::xid
          AND a.xmin=pg_current_xact_id()::text::xid
          AND r.enabled AND a.state='pending' AND NOT a.prepare_started AND NOT a.dispatch_started
          AND a.owner IS NULL AND a.post_id IS NULL AND clock_timestamp()<a.prepare_at
    ) THEN RAISE check_violation USING MESSAGE='VK identity policy requires new roster in same transaction'; END IF;
    RETURN NEW;
END $$;
CREATE FUNCTION publication_f6.vk_identity_append_only() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RAISE check_violation USING MESSAGE='VK identity append-only';
END $$;
CREATE TRIGGER vk_identity_policy_new_only BEFORE INSERT ON publication_f6.vk_identity_policy
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_policy_new_only();
CREATE TRIGGER vk_identity_policy_append_only BEFORE UPDATE OR DELETE ON publication_f6.vk_identity_policy
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_append_only();

-- Fixed sequence: owner1/photo1/.../owner4/photo4. No bool/null/zero-owner/minimum
-- int64 owner, nonpositive photo, duplicate pair, multidimensional/lower-bound array.
CREATE FUNCTION publication_f6.vk_identity_refs_valid(refs bigint[]) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog,pg_temp AS $$
    SELECT coalesce(array_ndims(refs)=1 AND array_lower(refs,1)=1 AND cardinality(refs)=8
      AND array_position(refs,NULL) IS NULL
      AND NOT EXISTS (SELECT 1 FROM generate_series(1,7,2) i WHERE refs[i]=0 OR refs[i]='-9223372036854775808'::bigint OR refs[i+1]<=0)
      AND (SELECT count(DISTINCT (refs[i],refs[i+1])) FROM generate_series(1,7,2) i)=4,false)
$$;
CREATE TABLE publication_f6.vk_identity_observation (
    target text NOT NULL,
    due timestamptz NOT NULL,
    slot smallint NOT NULL CHECK (slot BETWEEN 1 AND 8),
    invocation uuid NOT NULL UNIQUE CHECK (invocation <> '00000000-0000-0000-0000-000000000000'::uuid),
    attempt uuid NOT NULL,
    owner uuid NOT NULL,
    epoch integer NOT NULL CHECK (epoch>0),
    group_id bigint NOT NULL CHECK (group_id>0),
    known_post bigint NOT NULL CHECK (known_post>0),
    plan_hash text NOT NULL,
    occurrence uuid NOT NULL,
    policy_version smallint NOT NULL CHECK (policy_version=1),
    source_sha text NOT NULL,
    source_tree text NOT NULL,
    installed_oci text NOT NULL,
    stage text NOT NULL DEFAULT 'wall' CHECK (stage='wall'),
    ordinal smallint NOT NULL DEFAULT 0 CHECK (ordinal=0),
    seq smallint NOT NULL DEFAULT 1 CHECK (seq=1),
    expected_ref_digest bytea NOT NULL CHECK (octet_length(expected_ref_digest)=32),
    observed_refs bigint[],
    publication_status text NOT NULL CHECK (publication_status IN ('confirmed','unverified')),
    content_status text NOT NULL CHECK (content_status IN ('exact_ref_match','unverified')),
    reason text NOT NULL CHECK (reason IN ('exact_refs','refs_differ','unverified_read')),
    wall_reserved_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    wall_finished_at timestamptz NOT NULL,
    read_started_at timestamptz NOT NULL,
    read_finished_at timestamptz NOT NULL,
    read_elapsed_ms integer NOT NULL CHECK (read_elapsed_ms BETWEEN 0 AND 15000),
    provider_post_date bigint,
    proof_bits smallint NOT NULL CHECK (proof_bits BETWEEN 0 AND 15),
    caption_sha text NOT NULL CHECK (caption_sha ~ '^[0-9a-f]{64}$'),
    observed_at timestamptz NOT NULL,
    PRIMARY KEY (target,due,slot),
    FOREIGN KEY (target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci)
      REFERENCES publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci),
    FOREIGN KEY (target,due,attempt,owner,epoch) REFERENCES publication_f6.vk_run(target,due,attempt,owner,epoch),
    FOREIGN KEY (target,due,stage,ordinal,seq) REFERENCES publication_f6.vk_intent(target,due,stage,ordinal,seq),
    CHECK (wall_reserved_at<=wall_finished_at AND accepted_at=wall_finished_at AND accepted_at<=read_started_at AND read_started_at<=read_finished_at
      AND abs(extract(epoch FROM read_finished_at-read_started_at)*1000-read_elapsed_ms)<=1000),
    CHECK ((publication_status='confirmed' AND proof_bits=15 AND publication_f6.vk_identity_refs_valid(observed_refs) IS TRUE
      AND provider_post_date IS NOT NULL AND provider_post_date>0 AND provider_post_date>=floor(extract(epoch FROM wall_reserved_at))
      AND provider_post_date<=ceil(extract(epoch FROM wall_finished_at))
      AND ((content_status='exact_ref_match' AND reason='exact_refs') OR (content_status='unverified' AND reason='refs_differ')))
      OR (publication_status='unverified' AND content_status='unverified' AND reason='unverified_read'
          AND observed_refs IS NULL AND provider_post_date IS NULL))
);
CREATE UNIQUE INDEX vk_identity_one_confirmed ON publication_f6.vk_identity_observation(target,due) WHERE publication_status='confirmed';
CREATE INDEX vk_identity_target_post ON publication_f6.vk_identity_observation(target,known_post);
CREATE INDEX vk_identity_occurrence_observed ON publication_f6.vk_identity_observation(occurrence,observed_at DESC);
CREATE TRIGGER vk_identity_observation_append_only BEFORE UPDATE OR DELETE ON publication_f6.vk_identity_observation
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_append_only();

-- Trusted DB definer is the incumbent schema owner, not a worker. No direct
-- INSERT privilege is given to workers; exact confirmation/event guards apply
-- only to the new policy and require the one positive ledger row created in
-- this transaction. Historical V3/4/5 rows and unversioned paths are unchanged.
CREATE FUNCTION publication_f6.vk_identity_insert_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF current_user=session_user OR NOT EXISTS (
      SELECT FROM pg_class c WHERE c.oid='publication_f6.vk_identity_observation'::regclass AND pg_get_userbyid(c.relowner)=current_user
    ) THEN RAISE insufficient_privilege USING MESSAGE='VK identity requires exact recording routine'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER vk_identity_observation_routine_only BEFORE INSERT ON publication_f6.vk_identity_observation
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_insert_guard();
-- A START is durable before wire; one approved occurrence can never reserve a
-- second invocation. Missing TERMINAL is an unknown read, not retry authority.
CREATE TABLE publication_f6.vk_identity_read_lifecycle (
    target text NOT NULL,
    due timestamptz NOT NULL,
    phase text NOT NULL CHECK (phase IN ('START','TERMINAL')),
    slot smallint NOT NULL CHECK (slot BETWEEN 1 AND 8),
    invocation uuid NOT NULL CHECK (invocation<>'00000000-0000-0000-0000-000000000000'::uuid),
    attempt uuid NOT NULL,
    owner uuid NOT NULL,
    epoch integer NOT NULL CHECK (epoch>0),
    group_id bigint NOT NULL CHECK (group_id>0),
    known_post bigint NOT NULL CHECK (known_post>0),
    plan_hash text NOT NULL,
    occurrence uuid NOT NULL,
    policy_version smallint NOT NULL CHECK (policy_version=1),
    source_sha text NOT NULL,
    source_tree text NOT NULL,
    installed_oci text NOT NULL,
    stage text NOT NULL DEFAULT 'wall' CHECK (stage='wall'),
    ordinal smallint NOT NULL DEFAULT 0 CHECK (ordinal=0),
    seq smallint NOT NULL DEFAULT 1 CHECK (seq=1),
    reader_role name NOT NULL,
    lease_until timestamptz NOT NULL,
    expected_ref_digest bytea NOT NULL CHECK (octet_length(expected_ref_digest)=32),
    caption_sha text NOT NULL CHECK (caption_sha ~ '^[0-9a-f]{64}$'),
    wall_reserved_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL,
    wall_finished_at timestamptz NOT NULL,
    started_at timestamptz NOT NULL,
    at timestamptz NOT NULL,
    status text NOT NULL,
    PRIMARY KEY (target,due,phase),
    UNIQUE (occurrence,phase),
    UNIQUE (invocation,phase),
    FOREIGN KEY (target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci)
      REFERENCES publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci),
    FOREIGN KEY (target,due,attempt,owner,epoch) REFERENCES publication_f6.vk_run(target,due,attempt,owner,epoch),
    FOREIGN KEY (target,due,stage,ordinal,seq) REFERENCES publication_f6.vk_intent(target,due,stage,ordinal,seq),
    CHECK (due<=wall_reserved_at AND wall_reserved_at<=wall_finished_at AND accepted_at=wall_finished_at AND accepted_at<=started_at AND started_at<=at),
    CHECK ((phase='START' AND status='started' AND at=started_at)
        OR (phase='TERMINAL' AND status IN ('recorded_confirmed','recorded_unverified','unverified_no_receipt')))
);
CREATE TRIGGER vk_identity_lifecycle_append_only BEFORE UPDATE OR DELETE ON publication_f6.vk_identity_read_lifecycle
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_append_only();
CREATE FUNCTION publication_f6.vk_identity_lifecycle_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF session_user<>'catruler_queue_worker' OR current_user=session_user OR NEW.reader_role<>session_user OR NOT EXISTS (
      SELECT FROM pg_class c WHERE c.oid='publication_f6.vk_identity_read_lifecycle'::regclass AND pg_get_userbyid(c.relowner)=current_user
    ) THEN RAISE insufficient_privilege USING MESSAGE='VK identity lifecycle requires exact recording routine'; END IF;
    IF NEW.phase='TERMINAL' AND NOT EXISTS (
        SELECT FROM publication_f6.vk_identity_read_lifecycle s
        WHERE (s.target,s.due,s.slot,s.invocation,s.attempt,s.owner,s.epoch,s.group_id,s.known_post,s.plan_hash,s.occurrence,s.policy_version,s.source_sha,s.source_tree,s.installed_oci,
               s.stage,s.ordinal,s.seq,s.reader_role,s.lease_until,s.expected_ref_digest,s.caption_sha,s.wall_reserved_at,s.accepted_at,s.wall_finished_at,s.started_at)
             =(NEW.target,NEW.due,NEW.slot,NEW.invocation,NEW.attempt,NEW.owner,NEW.epoch,NEW.group_id,NEW.known_post,NEW.plan_hash,NEW.occurrence,NEW.policy_version,NEW.source_sha,NEW.source_tree,NEW.installed_oci,
               NEW.stage,NEW.ordinal,NEW.seq,NEW.reader_role,NEW.lease_until,NEW.expected_ref_digest,NEW.caption_sha,NEW.wall_reserved_at,NEW.accepted_at,NEW.wall_finished_at,NEW.started_at)
          AND s.phase='START'
    ) THEN RAISE check_violation USING MESSAGE='VK identity terminal requires exact START'; END IF;
    IF NEW.phase='TERMINAL' AND NEW.status IN ('recorded_confirmed','recorded_unverified') AND NOT EXISTS (
        SELECT FROM publication_f6.vk_identity_observation o
        WHERE (o.target,o.due,o.slot,o.invocation,o.occurrence,o.attempt,o.owner,o.epoch,o.plan_hash,o.source_sha,o.source_tree,o.installed_oci,o.expected_ref_digest,o.observed_at)
             =(NEW.target,NEW.due,NEW.slot,NEW.invocation,NEW.occurrence,NEW.attempt,NEW.owner,NEW.epoch,NEW.plan_hash,NEW.source_sha,NEW.source_tree,NEW.installed_oci,NEW.expected_ref_digest,NEW.at)
          AND NEW.status=CASE o.publication_status WHEN 'confirmed' THEN 'recorded_confirmed' ELSE 'recorded_unverified' END
          AND o.xmin=pg_current_xact_id()::text::xid
    ) THEN RAISE check_violation USING MESSAGE='VK identity terminal requires current receipt'; END IF;
    IF NEW.phase='TERMINAL' AND NEW.status='unverified_no_receipt' AND EXISTS (
        SELECT FROM publication_f6.vk_identity_observation o WHERE (o.target,o.due)=(NEW.target,NEW.due)
    ) THEN RAISE check_violation USING MESSAGE='VK identity unknown cannot replace receipt'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER vk_identity_lifecycle_routine_only BEFORE INSERT ON publication_f6.vk_identity_read_lifecycle
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_lifecycle_guard();

-- Shared closed current accepted-ACK/role/slot-lock proof, invoker is the
-- exact definer owner inside the two worker-EXECUTE entrypoints only.
CREATE FUNCTION publication_f6.vk_identity_bound_read_v1(
    p_target text,p_due timestamptz,p_invocation uuid,p_attempt uuid,p_owner uuid,p_epoch integer,p_group_id bigint,p_known_post bigint,
    p_plan_hash text,p_occurrence uuid,p_policy_version smallint,p_source_sha text,p_source_tree text,p_installed_oci text
) RETURNS publication_f6.vk_identity_read_lifecycle
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    a publication_f6.appointment%ROWTYPE;
    r publication_f6.vk_run%ROWTYPE;
    w publication_f6.vk_intent%ROWTYPE;
    b publication_f6.vk_identity_read_lifecycle%ROWTYPE;
    refs bigint[];
BEGIN
    IF session_user<>'catruler_queue_worker' OR session_user=current_user OR pg_has_role(session_user,current_user,'MEMBER') OR p_invocation IS NULL OR p_invocation='00000000-0000-0000-0000-000000000000'::uuid THEN
        RAISE insufficient_privilege USING MESSAGE='VK identity worker authority denied'; END IF;
    PERFORM 1 FROM publication_f6.target t WHERE (t.name,t.epoch,t.wall_group_id)=(p_target,p_epoch,p_group_id)
        AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture FOR SHARE NOWAIT;
    IF NOT FOUND OR NOT pg_try_advisory_xact_lock(publication_f6.expiry_key(p_target,p_due)) THEN RAISE check_violation USING MESSAGE='VK identity current target fence'; END IF;
    PERFORM 1 FROM publication_f6.vk_identity_policy p JOIN publication_f6.expiry_scope s USING(target,due,plan_hash,occurrence)
        JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
        WHERE (p.target,p.due,p.plan_hash,p.occurrence,p.policy_version,p.source_sha,p.source_tree,p.installed_oci)
        =(p_target,p_due,p_plan_hash,p_occurrence,p_policy_version,p_source_sha,p_source_tree,p_installed_oci)
        AND s.epoch=p_epoch AND arm.enabled FOR SHARE OF p,arm NOWAIT;
    IF NOT FOUND THEN RAISE check_violation USING MESSAGE='VK identity exact approved policy'; END IF;
    SELECT x.* INTO a FROM publication_f6.appointment x JOIN publication_f6.expiry_scope sc USING(target,due)
    WHERE (x.target,x.due)=(p_target,p_due) AND (x.prepare_at,x.deadline)=(sc.prepare_at,sc.deadline)
      AND (sc.plan_hash,sc.occurrence,sc.epoch)=(p_plan_hash,p_occurrence,p_epoch) FOR UPDATE OF x NOWAIT;
    IF NOT FOUND OR (a.owner,a.epoch,a.wall_group_id,a.post_id) IS DISTINCT FROM (p_owner,p_epoch,p_group_id,p_known_post)
        OR a.state<>'accepted' OR NOT a.dispatch_started OR NOT a.prepare_started OR a.bridge_refs IS NOT NULL OR a.fixture_checkpoint IS NOT NULL
        OR a.caption IS NULL OR a.lease_until IS NULL OR a.accepted_at IS NULL
        OR NOT (p_due<=clock_timestamp() AND clock_timestamp()<least(a.lease_until,a.deadline)) THEN
        RAISE check_violation USING MESSAGE='VK identity exact accepted appointment'; END IF;
    SELECT * INTO r FROM publication_f6.vk_run x WHERE (x.target,x.due,x.attempt,x.owner,x.epoch,x.group_id)=(p_target,p_due,p_attempt,p_owner,p_epoch,p_group_id);
    IF NOT FOUND OR r.lease_until IS DISTINCT FROM a.lease_until OR r.caption_hash IS DISTINCT FROM encode(sha256(convert_to(a.caption,'UTF8')),'hex') THEN
        RAISE check_violation USING MESSAGE='VK identity exact run lease/material'; END IF;
    SELECT * INTO w FROM publication_f6.vk_intent x WHERE (x.target,x.due,x.attempt,x.owner,x.epoch)=(p_target,p_due,p_attempt,p_owner,p_epoch)
        AND x.stage='wall' AND x.ordinal=0 AND x.seq=1 AND x.outcome='ok' AND x.wire_started IS TRUE
        AND x.post_id=p_known_post AND x.finished_at=a.accepted_at AND p_due<=x.reserved_at AND x.finished_at<a.deadline;
    IF NOT FOUND OR (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(p_target,p_due) AND e.kind='accepted')<>1
        OR NOT EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.at)=(p_target,p_due,a.accepted_at) AND e.kind='accepted') THEN
        RAISE check_violation USING MESSAGE='VK identity exact one wall ACK'; END IF;
    SELECT array_agg(v.ref ORDER BY v.ordinal,v.n),sha256(string_agg(int8send(v.ref),''::bytea ORDER BY v.ordinal,v.n))
        INTO refs,b.expected_ref_digest FROM (
        SELECT i.ordinal,n,CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END AS ref
        FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n
        WHERE (i.target,i.due)=(p_target,p_due) AND i.saved AND i.frame_hash=a.frame_hashes[i.ordinal]) v;
    IF publication_f6.vk_identity_refs_valid(refs) IS DISTINCT FROM true THEN RAISE check_violation USING MESSAGE='VK identity exact expected refs'; END IF;
    b.target=p_target;b.due=p_due;b.invocation=p_invocation;b.attempt=p_attempt;b.owner=p_owner;b.epoch=p_epoch;b.group_id=p_group_id;b.known_post=p_known_post;
    b.plan_hash=p_plan_hash;b.occurrence=p_occurrence;b.policy_version=p_policy_version;b.source_sha=p_source_sha;b.source_tree=p_source_tree;b.installed_oci=p_installed_oci;
    b.stage='wall';b.ordinal=0;b.seq=1;b.reader_role=session_user;b.lease_until=r.lease_until;b.caption_sha=r.caption_hash;
    b.wall_reserved_at=w.reserved_at;b.accepted_at=a.accepted_at;b.wall_finished_at=w.finished_at;
    RETURN b;
END $$;
CREATE FUNCTION publication_f6.reserve_vk_identity_read_v1(
    p_target text,p_due timestamptz,p_invocation uuid,p_attempt uuid,p_owner uuid,p_epoch integer,p_group_id bigint,p_known_post bigint,
    p_plan_hash text,p_occurrence uuid,p_policy_version smallint,p_source_sha text,p_source_tree text,p_installed_oci text
) RETURNS timestamptz LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET lock_timeout='3s' SET statement_timeout='5s' AS $$
DECLARE
    b publication_f6.vk_identity_read_lifecycle%ROWTYPE;
BEGIN
    b=publication_f6.vk_identity_bound_read_v1(p_target,p_due,p_invocation,p_attempt,p_owner,p_epoch,p_group_id,p_known_post,p_plan_hash,p_occurrence,p_policy_version,p_source_sha,p_source_tree,p_installed_oci);
    IF EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle s WHERE (s.target,s.due)=(p_target,p_due) OR s.occurrence=p_occurrence OR s.invocation=p_invocation)
       OR EXISTS (SELECT FROM publication_f6.vk_identity_observation o WHERE (o.target,o.due)=(p_target,p_due) OR o.invocation=p_invocation)
       OR EXISTS (SELECT FROM publication_f6.vk_verify_observation o WHERE (o.target,o.due,o.invocation)=(p_target,p_due,p_invocation)) THEN
        RAISE check_violation USING MESSAGE='VK identity START already reserved; never reissue'; END IF;
    SELECT coalesce(max(v.slot),0)+1 INTO b.slot FROM publication_f6.vk_verify_observation v WHERE (v.target,v.due)=(p_target,p_due);
    IF b.slot>8 OR (SELECT count(*) FROM publication_f6.vk_verify_observation v WHERE (v.target,v.due)=(p_target,p_due))>=8 THEN
        RAISE check_violation USING MESSAGE='VK identity joint observation cap'; END IF;
    b.phase='START';b.status='started';b.started_at=clock_timestamp();b.at=b.started_at;
    IF NOT EXISTS (SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(p_target,p_due) AND b.started_at+interval '1 second'<least(a.lease_until,a.deadline)) THEN
        RAISE check_violation USING MESSAGE='VK identity START deadline'; END IF;
    INSERT INTO publication_f6.vk_identity_read_lifecycle SELECT b.*;
    RETURN b.started_at;
END $$;
CREATE FUNCTION publication_f6.finish_vk_identity_read_unknown_v1(p_target text,p_due timestamptz,p_invocation uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET lock_timeout='3s' SET statement_timeout='5s' AS $$
DECLARE
    s publication_f6.vk_identity_read_lifecycle%ROWTYPE;
    b publication_f6.vk_identity_read_lifecycle%ROWTYPE;
    t publication_f6.vk_identity_read_lifecycle%ROWTYPE;
BEGIN
    SELECT * INTO s FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due,x.invocation,x.phase)=(p_target,p_due,p_invocation,'START');
    IF NOT FOUND OR s.reader_role<>session_user THEN RAISE check_violation USING MESSAGE='VK identity unknown exact START'; END IF;
    b=publication_f6.vk_identity_bound_read_v1(s.target,s.due,s.invocation,s.attempt,s.owner,s.epoch,s.group_id,s.known_post,s.plan_hash,s.occurrence,s.policy_version,s.source_sha,s.source_tree,s.installed_oci);
    b.phase=s.phase;b.slot=s.slot;b.started_at=s.started_at;b.at=s.at;b.status=s.status;
    IF b IS DISTINCT FROM s THEN RAISE check_violation USING MESSAGE='VK identity unknown current START drift'; END IF;
    SELECT * INTO t FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due,x.phase)=(s.target,s.due,'TERMINAL');
    IF FOUND THEN
        IF t.invocation=s.invocation AND t.reader_role=session_user AND t.status='unverified_no_receipt'
           AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation o WHERE (o.target,o.due)=(s.target,s.due)) THEN RETURN true; END IF;
        RAISE check_violation USING MESSAGE='VK identity terminal already resolved'; END IF;
    IF EXISTS (SELECT FROM publication_f6.vk_identity_observation o WHERE (o.target,o.due)=(s.target,s.due)) THEN RAISE check_violation USING MESSAGE='VK identity unknown cannot replace receipt'; END IF;
    b.phase='TERMINAL';b.status='unverified_no_receipt';b.at=clock_timestamp();
    IF NOT EXISTS (SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(p_target,p_due) AND b.at<least(a.lease_until,a.deadline)) THEN
        RAISE check_violation USING MESSAGE='VK identity terminal deadline'; END IF;
    INSERT INTO publication_f6.vk_identity_read_lifecycle SELECT b.*;
    RETURN true;
END $$;
CREATE FUNCTION publication_f6.vk_identity_confirm_guard() RETURNS trigger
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
       AND NEW IS DISTINCT FROM OLD THEN RAISE check_violation USING MESSAGE='VK identity confirmed row immutable'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER vk_identity_confirm_guard BEFORE UPDATE ON publication_f6.appointment
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_confirm_guard();
CREATE FUNCTION publication_f6.vk_identity_event_guard() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF NEW.kind='confirmed' AND EXISTS (SELECT FROM publication_f6.vk_identity_policy p WHERE (p.target,p.due)=(NEW.target,NEW.due)) THEN
        IF NEW.diagnostic_v3 IS NOT NULL OR EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due)=(NEW.target,NEW.due) AND e.kind='confirmed') OR NOT EXISTS (
            SELECT FROM publication_f6.vk_identity_observation o
            JOIN publication_f6.appointment a USING(target,due)
            WHERE (o.target,o.due,o.observed_at)=(NEW.target,NEW.due,NEW.at)
              AND o.publication_status='confirmed' AND o.xmin=pg_current_xact_id()::text::xid AND a.state='confirmed'
        ) THEN RAISE check_violation USING MESSAGE='VK identity confirmed event requires current typed receipt'; END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER vk_identity_event_guard BEFORE INSERT ON publication_f6.event
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_event_guard();
CREATE FUNCTION publication_f6.vk_identity_legacy_guard() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF EXISTS (SELECT FROM publication_f6.vk_identity_policy p WHERE (p.target,p.due)=(NEW.target,NEW.due)) THEN
        RAISE check_violation USING MESSAGE='VK identity policy requires typed observation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER vk_identity_legacy_guard BEFORE INSERT ON publication_f6.vk_verify_observation
    FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_identity_legacy_guard();

-- Read availability only. The caller also holds the exact queue lock and a
-- private one-use application capability; this function never reserves a new wire effect.
CREATE FUNCTION publication_f6.vk_identity_read_available_v1(p_target text,p_due timestamptz,p_invocation uuid)
RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT coalesce(session_user='catruler_queue_worker' AND p_invocation IS NOT NULL AND p_invocation<>'00000000-0000-0000-0000-000000000000'::uuid
      AND EXISTS (SELECT FROM publication_f6.vk_identity_policy p JOIN publication_f6.expiry_scope s USING(target,due,plan_hash,occurrence)
          JOIN publication_f6.runtime_arm r USING(target,due,plan_hash) JOIN publication_f6.appointment a USING(target,due)
          JOIN publication_f6.target t ON t.name=a.target
          WHERE (p.target,p.due)=(p_target,p_due) AND p.policy_version=1 AND r.enabled AND a.state='accepted' AND a.post_id IS NOT NULL
            AND (a.prepare_at,a.deadline)=(s.prepare_at,s.deadline) AND a.dispatch_started AND a.prepare_started AND a.epoch=s.epoch AND t.epoch=s.epoch AND t.wall_group_id=a.wall_group_id
            AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture AND a.lease_until IS NOT NULL AND a.due<=clock_timestamp() AND clock_timestamp()<least(a.lease_until,a.deadline))
      AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due)=(p_target,p_due) OR l.invocation=p_invocation)
      AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation o WHERE (o.target,o.due)=(p_target,p_due) OR o.invocation=p_invocation)
      AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation o WHERE (o.target,o.due,o.invocation)=(p_target,p_due,p_invocation))
      AND (SELECT coalesce(max(v.slot),0)<8 AND count(*)<8 FROM (
        SELECT l.slot FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.phase)=(p_target,p_due,'START')
        UNION ALL SELECT o.slot FROM publication_f6.vk_verify_observation o WHERE (o.target,o.due)=(p_target,p_due)) v),false)
$$;

CREATE FUNCTION publication_f6.record_vk_identity_v1(
    p_target text,p_due timestamptz,p_invocation uuid,p_attempt uuid,p_owner uuid,p_epoch integer,p_group_id bigint,p_known_post bigint,
    p_plan_hash text,p_occurrence uuid,p_policy_version smallint,p_source_sha text,p_source_tree text,p_installed_oci text,
    p_expected_ref_digest bytea,p_observed_refs bigint[],p_publication_status text,p_content_status text,p_reason text,
    p_wall_reserved_at timestamptz,p_accepted_at timestamptz,p_wall_finished_at timestamptz,p_read_started_at timestamptz,p_read_finished_at timestamptz,
    p_read_elapsed_ms integer,p_provider_post_date bigint,p_proof_bits smallint,p_caption_sha text
) RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET lock_timeout='3s' SET statement_timeout='5s' AS $$
DECLARE
    a publication_f6.appointment%ROWTYPE;
    old publication_f6.vk_identity_observation%ROWTYPE;
    lifecycle publication_f6.vk_identity_read_lifecycle%ROWTYPE;
    actual_refs bigint[];
    actual_digest bytea;
    current_at timestamptz;
    next_slot integer;
    updated integer;
BEGIN
    -- Explicit EXECUTE ACL plus no inherited owner authority is the ordinary
    -- worker boundary. Application must present a private one-use WallRead
    -- receipt; SQL validates scope/shape/identity but cannot authenticate VK bytes.
    IF session_user<>'catruler_queue_worker' OR session_user=current_user OR pg_has_role(session_user,current_user,'MEMBER') OR p_invocation IS NULL OR p_invocation='00000000-0000-0000-0000-000000000000'::uuid THEN
        RAISE insufficient_privilege USING MESSAGE='VK identity worker authority denied'; END IF;
    IF NOT (p_publication_status IN ('confirmed','unverified') AND p_content_status IN ('exact_ref_match','unverified') AND p_reason IN ('exact_refs','refs_differ','unverified_read')) IS TRUE THEN
        RAISE check_violation USING MESSAGE='VK identity closed result'; END IF;
    PERFORM 1 FROM publication_f6.target t WHERE (t.name,t.epoch,t.wall_group_id)=(p_target,p_epoch,p_group_id)
        AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture FOR SHARE NOWAIT;
    IF NOT FOUND OR NOT pg_try_advisory_xact_lock(publication_f6.expiry_key(p_target,p_due)) THEN RAISE check_violation USING MESSAGE='VK identity current target fence'; END IF;
    PERFORM 1 FROM publication_f6.vk_identity_policy p JOIN publication_f6.expiry_scope s USING(target,due,plan_hash,occurrence)
        JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
        WHERE (p.target,p.due,p.plan_hash,p.occurrence,p.policy_version,p.source_sha,p.source_tree,p.installed_oci)
        =(p_target,p_due,p_plan_hash,p_occurrence,p_policy_version,p_source_sha,p_source_tree,p_installed_oci)
        AND s.epoch=p_epoch AND arm.enabled FOR SHARE OF p,arm NOWAIT;
    IF NOT FOUND THEN RAISE check_violation USING MESSAGE='VK identity exact approved policy'; END IF;
    SELECT x.* INTO a FROM publication_f6.appointment x JOIN publication_f6.expiry_scope sc USING(target,due)
    WHERE (x.target,x.due)=(p_target,p_due) AND (x.prepare_at,x.deadline)=(sc.prepare_at,sc.deadline)
      AND (sc.plan_hash,sc.occurrence,sc.epoch)=(p_plan_hash,p_occurrence,p_epoch) FOR UPDATE OF x NOWAIT;
    IF NOT FOUND OR (a.owner,a.epoch,a.wall_group_id,a.post_id,a.accepted_at) IS DISTINCT FROM (p_owner,p_epoch,p_group_id,p_known_post,p_accepted_at)
        OR a.state NOT IN ('accepted','confirmed') OR NOT a.dispatch_started OR NOT a.prepare_started OR a.bridge_refs IS NOT NULL OR a.fixture_checkpoint IS NOT NULL
        OR a.caption IS NULL OR encode(sha256(convert_to(a.caption,'UTF8')),'hex') IS DISTINCT FROM p_caption_sha THEN
        RAISE check_violation USING MESSAGE='VK identity exact accepted appointment'; END IF;
    IF NOT EXISTS (SELECT FROM publication_f6.vk_run r JOIN publication_f6.vk_intent w USING(target,due,attempt,owner,epoch)
        WHERE (r.target,r.due,r.attempt,r.owner,r.epoch,r.group_id,r.caption_hash)=(p_target,p_due,p_attempt,p_owner,p_epoch,p_group_id,p_caption_sha)
        AND r.lease_until=a.lease_until AND w.stage='wall' AND w.ordinal=0 AND w.seq=1 AND w.outcome='ok' AND w.wire_started IS TRUE
        AND (w.post_id,w.reserved_at,w.finished_at)=(p_known_post,p_wall_reserved_at,p_wall_finished_at) AND w.finished_at=a.accepted_at AND p_due<=w.reserved_at AND w.finished_at<a.deadline)
        OR (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(p_target,p_due) AND e.kind='accepted')<>1
        OR NOT EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.at)=(p_target,p_due,a.accepted_at) AND e.kind='accepted') THEN
        RAISE check_violation USING MESSAGE='VK identity exact one wall ACK'; END IF;
    SELECT array_agg(v.ref ORDER BY v.ordinal,v.n),sha256(string_agg(int8send(v.ref),''::bytea ORDER BY v.ordinal,v.n))
        INTO actual_refs,actual_digest FROM (
        SELECT i.ordinal,n,CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END AS ref
        FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n
        WHERE (i.target,i.due)=(p_target,p_due) AND i.saved AND i.frame_hash=a.frame_hashes[i.ordinal]) v;
    IF publication_f6.vk_identity_refs_valid(actual_refs) IS DISTINCT FROM true OR actual_digest IS DISTINCT FROM p_expected_ref_digest THEN
        RAISE check_violation USING MESSAGE='VK identity exact expected refs digest'; END IF;
    SELECT * INTO lifecycle FROM publication_f6.vk_identity_read_lifecycle l
    WHERE (l.target,l.due,l.invocation,l.phase)=(p_target,p_due,p_invocation,'START');
    IF NOT FOUND OR (lifecycle.attempt,lifecycle.owner,lifecycle.epoch,lifecycle.group_id,lifecycle.known_post,lifecycle.plan_hash,lifecycle.occurrence,lifecycle.policy_version,
         lifecycle.source_sha,lifecycle.source_tree,lifecycle.installed_oci,lifecycle.reader_role,lifecycle.lease_until,lifecycle.expected_ref_digest,lifecycle.caption_sha,
         lifecycle.wall_reserved_at,lifecycle.accepted_at,lifecycle.wall_finished_at)
       IS DISTINCT FROM (p_attempt,p_owner,p_epoch,p_group_id,p_known_post,p_plan_hash,p_occurrence,p_policy_version,p_source_sha,p_source_tree,p_installed_oci,
         session_user,a.lease_until,p_expected_ref_digest,p_caption_sha,p_wall_reserved_at,p_accepted_at,p_wall_finished_at) THEN
        RAISE check_violation USING MESSAGE='VK identity exact START receipt required'; END IF;
    -- One already-recorded identical invocation is readback-only. Changed
    -- invocation fields or a different occurrence cannot produce a second effect.
    SELECT * INTO old FROM publication_f6.vk_identity_observation o WHERE o.invocation=p_invocation;
    IF FOUND THEN
        IF (old.target,old.due,old.attempt,old.owner,old.epoch,old.group_id,old.known_post,old.plan_hash,old.occurrence,old.policy_version,old.source_sha,old.source_tree,old.installed_oci,
            old.expected_ref_digest,old.observed_refs,old.publication_status,old.content_status,old.reason,old.wall_reserved_at,old.accepted_at,old.wall_finished_at,old.read_started_at,old.read_finished_at,old.read_elapsed_ms,old.provider_post_date,old.proof_bits,old.caption_sha)
            IS DISTINCT FROM (p_target,p_due,p_attempt,p_owner,p_epoch,p_group_id,p_known_post,p_plan_hash,p_occurrence,p_policy_version,p_source_sha,p_source_tree,p_installed_oci,
            p_expected_ref_digest,p_observed_refs,p_publication_status,p_content_status,p_reason,p_wall_reserved_at,p_accepted_at,p_wall_finished_at,p_read_started_at,p_read_finished_at,p_read_elapsed_ms,p_provider_post_date,p_proof_bits,p_caption_sha)
            OR (old.publication_status='confirmed' AND (a.state<>'confirmed' OR NOT EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.at)=(old.target,old.due,old.observed_at) AND e.kind='confirmed'))) THEN
            RAISE check_violation USING MESSAGE='VK identity conflicting invocation'; END IF;
        IF NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.invocation,l.slot,l.at)=(old.target,old.due,old.invocation,old.slot,old.observed_at)
            AND l.phase='TERMINAL' AND l.status=CASE old.publication_status WHEN 'confirmed' THEN 'recorded_confirmed' ELSE 'recorded_unverified' END) THEN
            RAISE check_violation USING MESSAGE='VK identity exact terminal missing'; END IF;
        RETURN 'already_recorded';
    END IF;
    IF EXISTS (SELECT FROM publication_f6.vk_verify_observation v WHERE (v.target,v.due,v.invocation)=(p_target,p_due,p_invocation)) THEN RAISE check_violation USING MESSAGE='VK identity legacy invocation conflict'; END IF;
    IF EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.phase)=(p_target,p_due,'TERMINAL')) THEN
        RAISE check_violation USING MESSAGE='VK identity TERMINAL already exists'; END IF;
    current_at=clock_timestamp();
    IF a.state<>'accepted' OR a.lease_until IS NULL OR current_at>=least(a.lease_until,a.deadline) OR p_read_started_at IS NULL OR p_read_finished_at IS NULL OR p_read_elapsed_ms IS NULL OR p_proof_bits IS NULL
       OR NOT (lifecycle.started_at<=p_read_started_at AND p_read_started_at<=p_read_finished_at AND p_read_finished_at<least(a.lease_until,a.deadline) AND p_read_finished_at<=current_at+interval '1 second'
           AND p_read_finished_at>=current_at-interval '15 seconds' AND p_read_elapsed_ms BETWEEN 0 AND 15000
           AND abs(extract(epoch FROM p_read_finished_at-p_read_started_at)*1000-p_read_elapsed_ms)<=1000 AND p_proof_bits BETWEEN 0 AND 15) IS TRUE THEN
        RAISE check_violation USING MESSAGE='VK identity stale or incomplete read'; END IF;
    IF p_publication_status='confirmed' THEN
        IF p_proof_bits<>15 OR publication_f6.vk_identity_refs_valid(p_observed_refs) IS DISTINCT FROM true OR p_provider_post_date IS NULL OR p_provider_post_date<=0
          OR p_provider_post_date<floor(extract(epoch FROM p_wall_reserved_at)) OR p_provider_post_date>ceil(extract(epoch FROM p_wall_finished_at))
          OR (p_observed_refs=actual_refs AND (p_content_status,p_reason) IS DISTINCT FROM ('exact_ref_match'::text,'exact_refs'::text))
          OR (p_observed_refs<>actual_refs AND (p_content_status,p_reason) IS DISTINCT FROM ('unverified'::text,'refs_differ'::text)) THEN
            RAISE check_violation USING MESSAGE='VK identity unqualified positive read'; END IF;
    ELSIF p_content_status<>'unverified' OR p_reason<>'unverified_read' OR p_observed_refs IS NOT NULL OR p_provider_post_date IS NOT NULL THEN
        RAISE check_violation USING MESSAGE='VK identity unqualified negative read'; END IF;
    next_slot=lifecycle.slot;
    IF next_slot>8 OR (SELECT count(*) FROM publication_f6.vk_verify_observation o WHERE (o.target,o.due)=(p_target,p_due))>=8
       OR EXISTS (SELECT FROM publication_f6.vk_verify_observation o WHERE (o.target,o.due,o.slot)=(p_target,p_due,next_slot)) THEN
        RAISE check_violation USING MESSAGE='VK identity joint observation cap'; END IF;
    INSERT INTO publication_f6.vk_identity_observation(target,due,slot,invocation,attempt,owner,epoch,group_id,known_post,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci,
        expected_ref_digest,observed_refs,publication_status,content_status,reason,wall_reserved_at,accepted_at,wall_finished_at,read_started_at,read_finished_at,read_elapsed_ms,provider_post_date,proof_bits,caption_sha,observed_at)
    VALUES(p_target,p_due,next_slot,p_invocation,p_attempt,p_owner,p_epoch,p_group_id,p_known_post,p_plan_hash,p_occurrence,p_policy_version,p_source_sha,p_source_tree,p_installed_oci,
        p_expected_ref_digest,p_observed_refs,p_publication_status,p_content_status,p_reason,p_wall_reserved_at,p_accepted_at,p_wall_finished_at,p_read_started_at,p_read_finished_at,p_read_elapsed_ms,p_provider_post_date,p_proof_bits,p_caption_sha,current_at);
    lifecycle.phase='TERMINAL';
    lifecycle.status=CASE p_publication_status WHEN 'confirmed' THEN 'recorded_confirmed' ELSE 'recorded_unverified' END;
    lifecycle.at=current_at;
    INSERT INTO publication_f6.vk_identity_read_lifecycle SELECT lifecycle.*;
    IF p_publication_status='confirmed' THEN
        UPDATE publication_f6.appointment SET state='confirmed' WHERE (target,due)=(p_target,p_due) AND state='accepted' AND post_id=p_known_post;
        GET DIAGNOSTICS updated=ROW_COUNT;
        IF updated<>1 THEN RAISE check_violation USING MESSAGE='VK identity confirmation CAS lost'; END IF;
        INSERT INTO publication_f6.event(target,due,at,kind) VALUES(p_target,p_due,current_at,'confirmed');
        RETURN 'confirmed';
    END IF;
    RETURN 'recorded';
END $$;

-- Stored observation at a historical time is not a current promotion license.
-- indexed target/post_id and occurrence+time lookups are bounded; no API call.
CREATE VIEW publication_f6.vk_identity_confirmed AS
    SELECT o.target,o.due,o.plan_hash,o.occurrence,o.known_post,o.policy_version,o.source_sha,o.source_tree,o.installed_oci,
        o.attempt,o.owner,o.epoch,o.caption_sha,o.content_status,o.group_id,o.invocation,o.observed_at
    FROM publication_f6.vk_identity_observation o JOIN publication_f6.appointment a USING(target,due)
    WHERE o.publication_status='confirmed' AND a.state='confirmed'
      AND (a.post_id,a.owner,a.epoch,a.wall_group_id,a.accepted_at)=(o.known_post,o.owner,o.epoch,o.group_id,o.accepted_at)
      AND EXISTS(SELECT FROM publication_f6.event e WHERE (e.target,e.due,e.at)=(o.target,o.due,o.observed_at) AND e.kind='confirmed')
      AND EXISTS(SELECT FROM publication_f6.vk_identity_read_lifecycle l WHERE (l.target,l.due,l.invocation,l.slot,l.at)=(o.target,o.due,o.invocation,o.slot,o.observed_at)
          AND l.phase='TERMINAL' AND l.status='recorded_confirmed');
CREATE VIEW publication_f6.vk_identity_promotion_observed AS
    SELECT c.target,c.due,c.occurrence,c.known_post,c.group_id,c.observed_at,c.content_status,o.observed_refs,o.expected_ref_digest,
      'historical_observed'::text AS proof_lifecycle,false AS currently_verified,false AS promotion_eligible
    FROM publication_f6.vk_identity_confirmed c JOIN publication_f6.vk_identity_observation o USING(invocation);
REVOKE ALL ON publication_f6.vk_identity_policy,publication_f6.vk_identity_observation,publication_f6.vk_identity_read_lifecycle,publication_f6.vk_identity_confirmed,publication_f6.vk_identity_promotion_observed FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.vk_identity_policy_new_only(),publication_f6.vk_identity_append_only(),publication_f6.vk_identity_refs_valid(bigint[]),publication_f6.vk_identity_insert_guard(),publication_f6.vk_identity_confirm_guard(),publication_f6.vk_identity_event_guard(),publication_f6.vk_identity_legacy_guard(),
 publication_f6.vk_identity_lifecycle_guard(),publication_f6.vk_identity_bound_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),
 publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),publication_f6.finish_vk_identity_read_unknown_v1(text,timestamptz,uuid),
 publication_f6.vk_identity_read_available_v1(text,timestamptz,uuid),
 publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) FROM PUBLIC;
-- END VK IDENTITY V1

-- Exact production runtime role, no broad grant or direct ledger INSERT.
DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker' AND NOT rolsuper AND NOT rolcreaterole AND NOT rolbypassrls AND NOT rolreplication) THEN RAISE insufficient_privilege USING MESSAGE='VK identity exact worker role missing'; END IF; END $$;
GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO catruler_queue_worker;
GRANT EXECUTE ON FUNCTION publication_f6.vk_identity_read_available_v1(text,timestamptz,uuid),
 publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),publication_f6.finish_vk_identity_read_unknown_v1(text,timestamptz,uuid),
 publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) TO catruler_queue_worker;
-- Prove exact normalized post-migration definitions before commit.
DO $identity_catalog$
DECLARE diagnostic_sha text; identity_sha text;
BEGIN
    SELECT (WITH rel AS (SELECT c.oid,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='publication_f6' AND c.relname IN ('vk_intent','event','vk_verify_observation')),
            rows AS (
                SELECT r.relname,'column' kind,a.attname key,jsonb_build_array(a.attnum,a.atttypid::regtype::text,a.atttypmod,a.attnotnull,a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid)) item
                FROM rel r JOIN pg_attribute a ON a.attrelid=r.oid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
                UNION ALL SELECT r.relname,'constraint',c.conname,jsonb_build_array(c.contype,c.convalidated,c.condeferrable,c.condeferred,pg_get_constraintdef(c.oid,false)) FROM rel r JOIN pg_constraint c ON c.conrelid=r.oid
                UNION ALL SELECT r.relname,'trigger',t.tgname,jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,false),p.prosecdef,p.prosrc) FROM rel r JOIN pg_trigger t ON t.tgrelid=r.oid JOIN pg_proc p ON p.oid=t.tgfoid WHERE NOT t.tgisinternal
                UNION ALL SELECT r.relname,'index',i.relname,jsonb_build_array(x.indisunique,x.indisvalid,x.indisready,pg_get_indexdef(x.indexrelid)) FROM rel r JOIN pg_index x ON x.indrelid=r.oid JOIN pg_class i ON i.oid=x.indexrelid
                UNION ALL SELECT r.relname,'rule',w.rulename,jsonb_build_array(pg_get_ruledef(w.oid,false)) FROM rel r JOIN pg_rewrite w ON w.ev_class=r.oid
            ) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) INTO diagnostic_sha;
    SELECT (WITH rel AS (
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
) SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(relname,kind,key,item) ORDER BY relname,kind,key)::text,'UTF8')),'hex') FROM rows) INTO identity_sha;
    IF diagnostic_sha IS DISTINCT FROM '4e2c471a7b6fceb6bd1b320dbb756bdec691f5a8b8a1ad75fb8cb9cdc403dbdd'
       OR identity_sha IS DISTINCT FROM '9962c8f17fc8f8fec54b58b15b3a26415ed9cb76d623e127cc29085e9a136a78' THEN
        RAISE check_violation USING MESSAGE='VK identity post-migration catalog drift';
    END IF;
END $identity_catalog$;
COMMIT;
