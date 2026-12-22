-- Additive, opt-in. Applying this migration does not issue, arm, or use a grant.
BEGIN;
CREATE SCHEMA catruler_admin_prep;
REVOKE ALL ON SCHEMA catruler_admin_prep FROM PUBLIC;

CREATE TABLE catruler_admin_prep.grant_v1 (
    approval uuid PRIMARY KEY CHECK (approval <> '00000000-0000-0000-0000-000000000000'),
    occurrence uuid NOT NULL UNIQUE,
    target text NOT NULL,
    due timestamptz NOT NULL,
    prepare_at timestamptz NOT NULL,
    deadline timestamptz NOT NULL,
    epoch integer NOT NULL CHECK (epoch > 0),
    group_id bigint NOT NULL CHECK (group_id > 0),
    account text NOT NULL CHECK (account ~ '^[a-f0-9]{32}$'),
    model text NOT NULL CHECK (model = 'cf_flux_klein'),
    source_sha text NOT NULL CHECK (source_sha ~ '^[a-f0-9]{40}$'),
    installed_oci text NOT NULL CHECK (installed_oci ~ '^sha256:[a-f0-9]{64}$'),
    config_hash text NOT NULL CHECK (config_hash ~ '^[a-f0-9]{64}$'),
    plan_hash text NOT NULL CHECK (plan_hash ~ '^[a-f0-9]{64}$'),
    worker name NOT NULL,
    utc_day date NOT NULL,
    expires_at timestamptz NOT NULL,
    issued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    issuer name NOT NULL DEFAULT session_user,
    UNIQUE (target,due),
    FOREIGN KEY (target,due,plan_hash,epoch,occurrence,prepare_at,deadline)
      REFERENCES publication_f6.expiry_scope(target,due,plan_hash,epoch,occurrence,prepare_at,deadline),
    CHECK (prepare_at = due - interval '10 minutes'),
    CHECK (due < deadline AND deadline <= due + interval '5 minutes'),
    CHECK (due < expires_at AND expires_at <= deadline),
    CHECK (utc_day = (prepare_at AT TIME ZONE 'UTC')::date AND utc_day = (due AT TIME ZONE 'UTC')::date),
    CHECK (expires_at AT TIME ZONE 'UTC' <= (utc_day + 1)::timestamp),
    CHECK (issued_at < prepare_at),
    CHECK (worker <> issuer)
);
CREATE TABLE catruler_admin_prep.consumed_v1 (
    approval uuid PRIMARY KEY REFERENCES catruler_admin_prep.grant_v1,
    owner uuid NOT NULL UNIQUE CHECK (owner <> '00000000-0000-0000-0000-000000000000'),
    claimed_at timestamptz NOT NULL,
    lease_until timestamptz NOT NULL CHECK (lease_until > claimed_at),
    claim_tx bigint NOT NULL
);
CREATE TABLE catruler_admin_prep.revoked_v1 (
    approval uuid PRIMARY KEY REFERENCES catruler_admin_prep.grant_v1,
    revoked_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    revoked_by name NOT NULL DEFAULT session_user
);

CREATE TABLE catruler_admin_prep.send_admitted_v1 (
    approval uuid PRIMARY KEY REFERENCES catruler_admin_prep.consumed_v1(approval),
    vk_owner uuid NOT NULL UNIQUE CHECK (vk_owner <> '00000000-0000-0000-0000-000000000000'),
    admitted_at timestamptz NOT NULL,
    claim_tx bigint NOT NULL
);

CREATE FUNCTION catruler_admin_prep.append_only_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'admin prep evidence is append-only' USING ERRCODE='check_violation';
END
$$;
CREATE TRIGGER grant_append_only BEFORE UPDATE OR DELETE ON catruler_admin_prep.grant_v1
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();
CREATE TRIGGER consume_append_only BEFORE UPDATE OR DELETE ON catruler_admin_prep.consumed_v1
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();
CREATE TRIGGER revoke_append_only BEFORE UPDATE OR DELETE ON catruler_admin_prep.revoked_v1
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();

CREATE TRIGGER send_append_only BEFORE UPDATE OR DELETE ON catruler_admin_prep.send_admitted_v1
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();

CREATE FUNCTION catruler_admin_prep.pristine_v1(a publication_f6.appointment)
RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
SELECT a.state='pending' AND a.predecessor IS NULL
  AND a.owner IS NULL AND a.epoch IS NULL AND a.wall_group_id IS NULL
  AND a.lease_until IS NULL AND a.prep_attempts=0 AND NOT a.prepare_started
  AND NOT a.dispatch_started AND a.caption IS NULL AND a.frames IS NULL
  AND a.frame_hashes IS NULL AND a.bridge_refs IS NULL
  AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
  AND a.post_id IS NULL AND a.accepted_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM publication_f6.appointment next
       WHERE next.target=a.target AND next.predecessor=a.due)
  AND NOT EXISTS (SELECT 1 FROM publication_f6.retired_control r
       WHERE (r.target,r.due)=(a.target,a.due))
  AND (SELECT count(*) FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
  AND NOT EXISTS (SELECT 1 FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due) AND e.kind<>'scheduled')
  AND NOT EXISTS (SELECT 1 FROM publication_f6.generation_item i
       WHERE (i.target,i.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT 1 FROM publication_f6.caption_attempt c
       WHERE (c.target,c.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT 1 FROM publication_f6.fixture_item i
       WHERE (i.target,i.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_intent v
       WHERE (v.target,v.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_run v
       WHERE (v.target,v.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_item v
       WHERE (v.target,v.due)=(a.target,a.due))
$$;

-- A tombstone is durable even if it is not usable. Old binary, fallback or
-- direct role DML cannot turn a marked pending slot into ordinary work.
CREATE FUNCTION catruler_admin_prep.appointment_fence_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    g catruler_admin_prep.grant_v1%ROWTYPE;
    c catruler_admin_prep.consumed_v1%ROWTYPE;
    v catruler_admin_prep.send_admitted_v1%ROWTYPE;
    at timestamptz;
    allowed publication_f6.appointment%ROWTYPE;
    expires boolean;
BEGIN
    SELECT * INTO g FROM catruler_admin_prep.grant_v1
      WHERE (target,due)=(OLD.target,OLD.due);
    IF NOT FOUND OR NEW IS NOT DISTINCT FROM OLD THEN RETURN NEW; END IF;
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
CREATE TRIGGER admin_prep_appointment_fence_v1 BEFORE UPDATE ON publication_f6.appointment
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.appointment_fence_v1();

CREATE FUNCTION catruler_admin_prep.is_marked_v1(p_target text,p_due timestamptz)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
SELECT EXISTS (SELECT 1 FROM catruler_admin_prep.grant_v1
  WHERE target=p_target AND due=p_due)
$$;

REVOKE ALL ON ALL TABLES IN SCHEMA catruler_admin_prep FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA catruler_admin_prep FROM PUBLIC;

-- No operator function establishes external rights: these are queue bookings
-- for an already materialized, separately approved target and release only.
CREATE FUNCTION catruler_admin_prep.issue_v1(
    p_approval uuid,p_occurrence uuid,p_target text,p_due timestamptz,
    p_epoch integer,p_group bigint,p_account text,p_source text,p_image text,
    p_config text,p_plan text,p_worker name,p_expiry timestamptz
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    a publication_f6.appointment%ROWTYPE;
    locked_limit integer;
BEGIN
    IF session_user<>'catruler_queue_admin' OR p_worker=session_user
       OR NOT EXISTS (
         SELECT 1 FROM pg_roles WHERE rolname=p_worker AND rolcanlogin AND NOT rolsuper
         AND NOT rolcreaterole AND NOT rolcreatedb AND NOT rolreplication AND NOT rolbypassrls
       ) THEN RETURN false; END IF;
    locked_limit := publication_f6.claim_policy_limit(
        p_target,p_epoch,p_group,false,p_account,'cf_flux_klein'
    );
    IF locked_limit IS NULL THEN RETURN false; END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('catruler-admin-prep-v1:'||p_account,0))
       OR EXISTS (
           SELECT 1 FROM catruler_admin_prep.grant_v1 g
           WHERE g.account=p_account AND clock_timestamp()<g.expires_at
             AND NOT EXISTS (SELECT 1 FROM catruler_admin_prep.revoked_v1 x
                             WHERE x.approval=g.approval)
       ) THEN RETURN false; END IF;
    SELECT * INTO a FROM publication_f6.appointment
      WHERE (target,due)=(p_target,p_due) FOR UPDATE NOWAIT;
    IF NOT FOUND OR NOT catruler_admin_prep.pristine_v1(a)
       OR clock_timestamp()>=a.prepare_at
       OR NOT EXISTS (
         SELECT 1 FROM publication_f6.runtime_arm r JOIN publication_f6.expiry_scope s
           USING(target,due,plan_hash)
         WHERE (r.target,r.due,r.plan_hash,s.epoch,s.occurrence,s.prepare_at,s.deadline)
            =(p_target,p_due,p_plan,p_epoch,p_occurrence,a.prepare_at,a.deadline) AND r.enabled
       )
       OR EXISTS (SELECT 1 FROM publication_f6.runtime_arm r
          WHERE r.target=p_target AND r.due<>p_due AND r.enabled)
    THEN RETURN false; END IF;
    INSERT INTO catruler_admin_prep.grant_v1(
      approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,
      account,model,source_sha,installed_oci,config_hash,plan_hash,worker,utc_day,expires_at
    ) VALUES (
      p_approval,p_occurrence,p_target,p_due,a.prepare_at,a.deadline,p_epoch,p_group,
      p_account,'cf_flux_klein',p_source,p_image,p_config,p_plan,p_worker,
      (a.prepare_at AT TIME ZONE 'UTC')::date,p_expiry
    );
    RETURN true;
EXCEPTION WHEN unique_violation OR check_violation OR not_null_violation THEN
    RETURN false;
END
$$;

CREATE FUNCTION catruler_admin_prep.revoke_v1(p_approval uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    g catruler_admin_prep.grant_v1%ROWTYPE;
BEGIN
    IF session_user<>'catruler_queue_admin' THEN RETURN false; END IF;
    SELECT * INTO g FROM catruler_admin_prep.grant_v1 WHERE approval=p_approval;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM 1 FROM publication_f6.appointment WHERE (target,due)=(g.target,g.due)
      FOR UPDATE NOWAIT;
    PERFORM 1 FROM catruler_admin_prep.grant_v1 WHERE approval=p_approval FOR UPDATE NOWAIT;
    IF EXISTS (SELECT 1 FROM catruler_admin_prep.consumed_v1 WHERE approval=p_approval)
       THEN RETURN false; END IF;
    INSERT INTO catruler_admin_prep.revoked_v1(approval) VALUES (p_approval)
      ON CONFLICT DO NOTHING;
    RETURN FOUND;
END
$$;

CREATE FUNCTION catruler_admin_prep.claim_v1(
    p_approval uuid,p_occurrence uuid,p_target text,p_due timestamptz,
    p_epoch integer,p_group bigint,p_account text,p_source text,p_image text,
    p_config text,p_plan text,p_deadline timestamptz,p_proof_expires timestamptz
) RETURNS TABLE(owner uuid,lease_until timestamptz,expires_at timestamptz,utc_day date)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    a publication_f6.appointment%ROWTYPE;
    g catruler_admin_prep.grant_v1%ROWTYPE;
    locked_limit integer;
    at timestamptz;
    claim_owner uuid;
    claim_lease timestamptz;
BEGIN
    locked_limit := publication_f6.claim_policy_limit(
        p_target,p_epoch,p_group,false,p_account,'cf_flux_klein'
    );
    IF locked_limit IS NULL THEN RETURN; END IF;
    SELECT * INTO a FROM publication_f6.appointment
      WHERE (target,due)=(p_target,p_due) FOR UPDATE NOWAIT;
    IF NOT FOUND OR NOT catruler_admin_prep.pristine_v1(a) OR a.deadline<>p_deadline
       OR EXISTS (SELECT 1 FROM publication_f6.runtime_arm r
          WHERE r.target=p_target AND r.due<>p_due AND r.enabled)
    THEN RETURN; END IF;
    SELECT * INTO g FROM catruler_admin_prep.grant_v1 x
      WHERE x.approval=p_approval AND x.worker=session_user AND
       (x.occurrence,x.target,x.due,x.epoch,x.group_id,x.account,x.source_sha,
        x.installed_oci,x.config_hash,x.plan_hash,x.deadline)
        =(p_occurrence,p_target,p_due,p_epoch,p_group,p_account,p_source,p_image,p_config,p_plan,p_deadline)
      FOR UPDATE NOWAIT;
    IF NOT FOUND OR EXISTS (SELECT 1 FROM catruler_admin_prep.revoked_v1 WHERE approval=p_approval)
       OR EXISTS (SELECT 1 FROM catruler_admin_prep.consumed_v1 WHERE approval=p_approval)
       OR NOT EXISTS (SELECT 1 FROM publication_f6.runtime_arm r
          WHERE (r.target,r.due,r.plan_hash)=(g.target,g.due,g.plan_hash) AND r.enabled)
    THEN RETURN; END IF;
    at := clock_timestamp();
    claim_lease := least(at+interval '150 seconds',g.due,g.expires_at,p_proof_expires);
    IF p_proof_expires IS NULL OR (at AT TIME ZONE 'UTC')::date<>g.utc_day
       OR NOT (g.prepare_at<=at AND at<claim_lease)
    THEN RETURN; END IF;
    claim_owner := gen_random_uuid();
    INSERT INTO catruler_admin_prep.consumed_v1 VALUES
      (p_approval,claim_owner,at,claim_lease,txid_current());
    UPDATE publication_f6.appointment
      SET state='preparing',owner=claim_owner,epoch=g.epoch,wall_group_id=g.group_id,
          lease_until=claim_lease,prep_attempts=1
      WHERE (target,due,state)=(g.target,g.due,'pending');
    IF NOT FOUND THEN
      RAISE EXCEPTION 'admin prep claim boundary changed' USING ERRCODE='serialization_failure';
    END IF;
    INSERT INTO publication_f6.event(target,due,at,kind)
      VALUES (g.target,g.due,at,'preparing');
    RETURN QUERY SELECT claim_owner,claim_lease,g.expires_at,g.utc_day;
END
$$;

CREATE FUNCTION catruler_admin_prep.proof_v1(
    p_approval uuid,p_occurrence uuid,p_target text,p_due timestamptz,p_epoch integer,
    p_group bigint,p_account text,p_source text,p_image text,p_config text,p_plan text,
    p_owner uuid,p_lease timestamptz,p_expiry timestamptz,p_day date,p_started boolean
) RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
SELECT EXISTS (
  SELECT 1 FROM catruler_admin_prep.grant_v1 g JOIN catruler_admin_prep.consumed_v1 c USING(approval)
  JOIN publication_f6.appointment a ON (a.target,a.due)=(g.target,g.due)
  JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(g.target,g.due,g.plan_hash)
  JOIN publication_f6.target t ON t.name=g.target
  WHERE g.worker=session_user AND r.enabled AND t.armed AND t.legacy_stopped AND t.restore_verified
    AND NOT t.bridge_fixture AND (t.epoch,t.wall_group_id,t.free_account,t.free_model)
        =(g.epoch,g.group_id,g.account,g.model)
    AND NOT EXISTS (SELECT 1 FROM catruler_admin_prep.revoked_v1 x WHERE x.approval=g.approval)
    AND (g.approval,g.occurrence,g.target,g.due,g.epoch,g.group_id,g.account,g.source_sha,
         g.installed_oci,g.config_hash,g.plan_hash,c.owner,c.lease_until,g.expires_at,g.utc_day)
        =(p_approval,p_occurrence,p_target,p_due,p_epoch,p_group,p_account,p_source,
          p_image,p_config,p_plan,p_owner,p_lease,p_expiry,p_day)
    AND (a.epoch,a.wall_group_id,a.owner,a.prep_attempts)=(g.epoch,g.group_id,c.owner,1)
    AND (clock_timestamp() AT TIME ZONE 'UTC')::date=g.utc_day
    AND clock_timestamp()<g.expires_at
    AND a.state='preparing' AND a.lease_until=c.lease_until
    AND (p_started IS NULL OR a.prepare_started=p_started)
    AND NOT a.dispatch_started AND clock_timestamp()<least(c.lease_until,g.due)
)
$$;

REVOKE ALL ON ALL TABLES IN SCHEMA catruler_admin_prep FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA catruler_admin_prep FROM PUBLIC;

-- No account-wide permission. At actual upload/send the VK lifecycle retains
-- its own owner and lease; the consumed prep ID is a separate immutable fact.
CREATE FUNCTION catruler_admin_prep.send_scope_v1(
    p_approval uuid,p_occurrence uuid,p_target text,p_due timestamptz,p_epoch integer,
    p_group bigint,p_account text,p_source text,p_image text,p_config text,p_plan text,
    p_deadline timestamptz,p_expiry timestamptz
) RETURNS boolean LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
SELECT EXISTS (
  SELECT 1 FROM catruler_admin_prep.grant_v1 g JOIN catruler_admin_prep.consumed_v1 c USING(approval)
  JOIN publication_f6.appointment a ON (a.target,a.due)=(g.target,g.due)
  JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(g.target,g.due,g.plan_hash)
  JOIN publication_f6.target t ON t.name=g.target
  WHERE g.worker=session_user AND r.enabled AND t.armed AND t.legacy_stopped AND t.restore_verified
    AND NOT t.bridge_fixture AND (t.epoch,t.wall_group_id,t.free_account,t.free_model)
        =(g.epoch,g.group_id,g.account,g.model)
    AND NOT EXISTS (SELECT 1 FROM catruler_admin_prep.revoked_v1 x WHERE x.approval=g.approval)
    AND (g.approval,g.occurrence,g.target,g.due,g.epoch,g.group_id,g.account,g.source_sha,
         g.installed_oci,g.config_hash,g.plan_hash,g.deadline,g.expires_at)
        =(p_approval,p_occurrence,p_target,p_due,p_epoch,p_group,p_account,p_source,
          p_image,p_config,p_plan,p_deadline,p_expiry)
    AND (a.epoch,a.wall_group_id,a.prep_attempts)=(g.epoch,g.group_id,1)
    AND a.prepare_started
    AND g.due<=clock_timestamp() AND clock_timestamp()<g.expires_at
    AND (
      (a.state='ready' AND a.owner=c.owner AND NOT a.dispatch_started)
      OR (a.state IN ('uploading','intent') AND EXISTS (
        SELECT 1 FROM publication_f6.vk_run v
        JOIN catruler_admin_prep.send_admitted_v1 sent ON sent.approval=g.approval
          AND sent.vk_owner=v.owner
        WHERE (v.target,v.due,v.epoch,v.owner,v.group_id)=(a.target,a.due,g.epoch,a.owner,g.group_id)
          AND clock_timestamp()<v.lease_until
      ))
    )
)
$$;
-- Only from the same authoritative ready-row transaction as VKQueue.claim.
CREATE FUNCTION catruler_admin_prep.admit_send_v1(
    p_approval uuid,p_occurrence uuid,p_target text,p_due timestamptz,p_epoch integer,
    p_group bigint,p_account text,p_source text,p_image text,p_config text,p_plan text,
    p_deadline timestamptz,p_expiry timestamptz,p_vk_owner uuid
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM 1 FROM publication_f6.appointment
      WHERE (target,due,state)=(p_target,p_due,'ready') FOR UPDATE NOWAIT;
    IF NOT FOUND OR NOT catruler_admin_prep.send_scope_v1(p_approval,p_occurrence,p_target,p_due,
        p_epoch,p_group,p_account,p_source,p_image,p_config,p_plan,p_deadline,p_expiry)
    THEN RETURN false; END IF;
    INSERT INTO catruler_admin_prep.send_admitted_v1 VALUES
      (p_approval,p_vk_owner,clock_timestamp(),txid_current()) ON CONFLICT DO NOTHING;
    RETURN FOUND;
END
$$;
REVOKE ALL ON ALL TABLES IN SCHEMA catruler_admin_prep FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA catruler_admin_prep FROM PUBLIC;
-- Explicitly refuse inherited site defaults. Owner-only privileges expected.
DO $guard$
BEGIN
 IF EXISTS (
   SELECT 1 FROM pg_namespace n,
      LATERAL aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) x
     WHERE n.nspname='catruler_admin_prep' AND x.grantee<>n.nspowner
   UNION ALL
   SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace,
      LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) x
     WHERE n.nspname='catruler_admin_prep' AND c.relkind='r' AND x.grantee<>c.relowner
   UNION ALL
   SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace,
      LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) x
     WHERE n.nspname='catruler_admin_prep' AND x.grantee<>p.proowner
 ) THEN
    RAISE EXCEPTION 'admin prep defaults are not private';
 END IF;
END
$guard$;
COMMIT;
