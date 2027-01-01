-- Standalone experimental schema. Not part of, nor applied by, main Alembic.
CREATE SCHEMA publication_f6;
CREATE TABLE publication_f6.free_policy (
    account text NOT NULL,
    daily_prep_limit integer NOT NULL CHECK (daily_prep_limit BETWEEN 1 AND 1000),
    PRIMARY KEY (account)
);
CREATE TABLE publication_f6.target (
    name text PRIMARY KEY,
    epoch integer NOT NULL CHECK (epoch > 0),
    bridge_fixture boolean NOT NULL DEFAULT false,
    armed boolean NOT NULL DEFAULT false,
    legacy_stopped boolean NOT NULL DEFAULT false,
    restore_verified boolean NOT NULL DEFAULT false,
    free_account text NOT NULL,
    free_model text NOT NULL,
    wall_group_id bigint NOT NULL UNIQUE CHECK (wall_group_id > 0),
    FOREIGN KEY (free_account) REFERENCES publication_f6.free_policy(account)
);
CREATE TABLE publication_f6.appointment (
    target text NOT NULL REFERENCES publication_f6.target(name),
    due timestamptz NOT NULL,
    prepare_at timestamptz NOT NULL,
    deadline timestamptz NOT NULL,
    predecessor timestamptz,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN
      ('pending','preparing','ready','uploading','intent','accepted','confirmed','unknown','rejected','missed','prep_unknown','upload_unknown')),
    owner uuid,
    epoch integer,
    lease_until timestamptz,
    prep_attempts integer NOT NULL DEFAULT 0,
    fixture_checkpoint bytea,
    fixture_recipe text,
    caption text CHECK (octet_length(caption) BETWEEN 1 AND 4096),
    frames bytea[],
    frame_hashes text[],
    prepare_started boolean NOT NULL DEFAULT false,
    dispatch_started boolean NOT NULL DEFAULT false,
    bridge_refs text[],
    wall_group_id bigint CHECK (wall_group_id > 0),
    accepted_at timestamptz,
    post_id bigint CHECK (post_id > 0),
    PRIMARY KEY (target,due),
    UNIQUE (target,post_id),
    CHECK (prepare_at <= due AND due < deadline),
    CHECK (predecessor IS NULL OR predecessor < due),
    CHECK ((frames IS NULL AND caption IS NULL AND frame_hashes IS NULL)
        OR (frames IS NOT NULL AND caption IS NOT NULL AND frame_hashes IS NOT NULL
            AND cardinality(frames) = 4 AND cardinality(frame_hashes) = 4
            AND array_lower(frames,1)=1 AND array_lower(frame_hashes,1)=1
            AND array_position(frames,NULL) IS NULL
            AND array_position(frame_hashes,NULL) IS NULL
            AND frame_hashes[1]=encode(sha256(frames[1]),'hex')
            AND frame_hashes[2]=encode(sha256(frames[2]),'hex')
            AND frame_hashes[3]=encode(sha256(frames[3]),'hex')
            AND frame_hashes[4]=encode(sha256(frames[4]),'hex')
            AND frame_hashes[1] NOT IN (frame_hashes[2],frame_hashes[3],frame_hashes[4])
            AND frame_hashes[2] NOT IN (frame_hashes[3],frame_hashes[4])
            AND frame_hashes[3]<>frame_hashes[4]
            AND octet_length(frames[1]) BETWEEN 1 AND 1048576
            AND octet_length(frames[2]) BETWEEN 1 AND 1048576
            AND octet_length(frames[3]) BETWEEN 1 AND 1048576
            AND octet_length(frames[4]) BETWEEN 1 AND 1048576)),
    CHECK (bridge_refs IS NULL OR (cardinality(bridge_refs)=4 AND array_lower(bridge_refs,1)=1 AND array_position(bridge_refs,NULL) IS NULL)),
    CHECK (state NOT IN ('ready','uploading','intent','accepted','confirmed') OR frames IS NOT NULL),
    CHECK (state NOT IN ('accepted','confirmed') OR (post_id IS NOT NULL AND wall_group_id IS NOT NULL AND accepted_at IS NOT NULL))
);
CREATE INDEX appointment_prep ON publication_f6.appointment(prepare_at,due,target)
    WHERE state IN ('pending','preparing');
CREATE INDEX appointment_send ON publication_f6.appointment(due,target)
    WHERE state = 'ready';
CREATE TABLE publication_f6.prep_budget (
    account text NOT NULL,
    utc_day date NOT NULL,
    used integer NOT NULL CHECK (used > 0),
    PRIMARY KEY (account,utc_day),
    FOREIGN KEY (account) REFERENCES publication_f6.free_policy(account)
);
CREATE TABLE publication_f6.event (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    target text NOT NULL,
    due timestamptz NOT NULL,
    at timestamptz NOT NULL,
    kind text NOT NULL CHECK (kind IN
      ('scheduled','preparing','prepare_started','ready','invalid_material','intent','transport_started','accepted',
       'unknown','rejected','proof_mismatch','confirmed','missed','prep_unknown','uploading','attachments_ready','upload_unknown')),
    FOREIGN KEY (target,due) REFERENCES publication_f6.appointment(target,due)
);

-- Default-deny PUBLIC. Grant an authorized per-deployment observer these views
-- only (never the base tables). This single-owner pilot view is not multi-tenant.
CREATE VIEW publication_f6.operator_slots AS
    SELECT a.target,a.due,a.prepare_at,a.deadline,a.state,a.dispatch_started,
           a.post_id IS NOT NULL AS has_receipt,
           CASE WHEN a.state IN ('pending','preparing','ready','uploading') AND ((a.predecessor IS NOT NULL AND NOT EXISTS (SELECT 1 FROM publication_f6.appointment expected WHERE expected.target=a.target AND expected.due=a.predecessor AND expected.state='confirmed')) OR EXISTS (
               SELECT 1 FROM publication_f6.appointment prior
               WHERE prior.target=a.target AND prior.due<a.due AND prior.state<>'confirmed'
           )) THEN 'predecessor_unverified' END AS blocker
    FROM publication_f6.appointment a;
CREATE VIEW publication_f6.operator_events AS
    SELECT seq,target,due,at,kind FROM publication_f6.event;
REVOKE ALL ON SCHEMA publication_f6 FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA publication_f6 FROM PUBLIC;

CREATE FUNCTION publication_f6.assert_sealed_manifest() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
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
CREATE TRIGGER appointment_sealed_manifest BEFORE UPDATE ON publication_f6.appointment
FOR EACH ROW EXECUTE FUNCTION publication_f6.assert_sealed_manifest();

CREATE TABLE publication_f6.fixture_item_policy (
    account text PRIMARY KEY REFERENCES publication_f6.free_policy(account),
    item_cap integer NOT NULL CHECK (item_cap BETWEEN 1 AND 1000)
);
CREATE TABLE publication_f6.fixture_item_use (
    account text NOT NULL REFERENCES publication_f6.fixture_item_policy(account),
    utc_day date NOT NULL,
    used integer NOT NULL CHECK (used > 0),
    PRIMARY KEY (account,utc_day)
);
CREATE TABLE publication_f6.fixture_item (
    target text NOT NULL,
    due timestamptz NOT NULL,
    ordinal integer NOT NULL CHECK (ordinal BETWEEN 0 AND 4),
    completed boolean NOT NULL DEFAULT false,
    source bytea,
    source_hash text,
    phase text NOT NULL DEFAULT 'reserved',
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 2),
    address_hash text,
    upload_body text,
    photo bigint CHECK (photo > 0),
    PRIMARY KEY (target,due,ordinal),
    FOREIGN KEY (target,due) REFERENCES publication_f6.appointment(target,due)
);

-- VK staging v1. Apply this suffix once to a legacy F6 database.
CREATE TABLE publication_f6.vk_run (
    target text NOT NULL,
    due timestamptz NOT NULL,
    attempt uuid NOT NULL UNIQUE,
    lease_until timestamptz NOT NULL,
    owner uuid NOT NULL,
    epoch integer NOT NULL CHECK (epoch > 0),
    group_id bigint NOT NULL CHECK (group_id > 0),
    caption_hash text NOT NULL CHECK (caption_hash ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (target,due),
    UNIQUE (target,due,attempt,owner,epoch),
    FOREIGN KEY (target,due) REFERENCES publication_f6.appointment
);
CREATE TABLE publication_f6.vk_item (
    target text NOT NULL,
    due timestamptz NOT NULL,
    ordinal smallint NOT NULL CHECK (ordinal BETWEEN 1 AND 4),
    frame_hash text NOT NULL CHECK (frame_hash ~ '^[0-9a-f]{64}$'),
    saved boolean NOT NULL DEFAULT false,
    photo_owner bigint CHECK (photo_owner <> 0 AND photo_owner > '-9223372036854775808'::bigint),
    photo_id bigint CHECK (photo_id > 0),
    requires_access_key boolean,
    PRIMARY KEY (target,due,ordinal),
    FOREIGN KEY (target,due) REFERENCES publication_f6.appointment,
    FOREIGN KEY (target,due) REFERENCES publication_f6.vk_run,
    UNIQUE (target,due,frame_hash),
    UNIQUE (target,due,photo_owner,photo_id),
    CHECK (num_nonnulls(photo_owner,photo_id,requires_access_key) =
           CASE WHEN saved THEN 3 ELSE 0 END)
);
CREATE TABLE publication_f6.vk_intent (
    target text NOT NULL,
    due timestamptz NOT NULL,
    stage text NOT NULL,
    ordinal smallint NOT NULL,
    seq smallint NOT NULL,
    attempt uuid NOT NULL,
    owner uuid NOT NULL,
    epoch integer NOT NULL,
    reserved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    -- Unfinished reservations are permanently ambiguous, never reclaimable.
    outcome text NOT NULL DEFAULT 'unknown'
        CHECK (outcome IN ('unknown','ok','qualified_rejected','retryable_temp','not_sent')),
    grant_outcome text CHECK (grant_outcome IN ('unknown','ok','qualified_rejected','not_sent')),
    wire_started boolean,
    post_id bigint CHECK (post_id > 0),
    PRIMARY KEY (target,due,stage,ordinal,seq),
    FOREIGN KEY (target,due,attempt,owner,epoch) REFERENCES publication_f6.vk_run(target,due,attempt,owner,epoch),
    CHECK ((stage='temp' AND ordinal BETWEEN 1 AND 4 AND seq BETWEEN 1 AND 3)
        OR (stage='save' AND ordinal BETWEEN 1 AND 4 AND seq=1)
        OR (stage='wall' AND ordinal=0 AND seq=1)),
    CHECK ((finished_at IS NULL AND outcome='unknown' AND wire_started IS NULL)
        OR (finished_at >= reserved_at AND finished_at IS NOT NULL AND wire_started IS NOT NULL)),
    CHECK ((grant_outcome IS NOT NULL) = (stage='temp' AND finished_at IS NOT NULL)),
    CHECK (outcome <> 'retryable_temp' OR stage='temp'),
    CHECK (outcome NOT IN ('ok','retryable_temp','qualified_rejected') OR wire_started IS TRUE),
    CHECK (stage <> 'temp' OR NOT wire_started OR grant_outcome='ok'),
    CHECK ((post_id IS NOT NULL) = (stage='wall' AND outcome='ok'))
);

CREATE FUNCTION publication_f6.vk_seal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'permanent VK reservation' USING ERRCODE='check_violation';
    END IF;
    IF TG_TABLE_NAME='vk_run' THEN
        IF TG_OP='INSERT' AND EXISTS (
            SELECT FROM publication_f6.appointment a
            WHERE (a.target,a.due,a.owner,a.epoch,a.wall_group_id) =
                  (NEW.target,NEW.due,NEW.owner,NEW.epoch,NEW.group_id)
              AND a.state='uploading' AND a.lease_until=NEW.lease_until AND NEW.caption_hash=encode(sha256(convert_to(a.caption,'UTF8')),'hex')
        ) THEN RETURN NEW; END IF;
    ELSIF TG_TABLE_NAME='vk_item' THEN
        IF TG_OP='INSERT' THEN
            IF NOT NEW.saved AND EXISTS (
                SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(NEW.target,NEW.due)
                  AND NEW.frame_hash=a.frame_hashes[NEW.ordinal]
            ) THEN RETURN NEW; END IF;
        ELSIF NOT OLD.saved AND NEW.saved AND
            (OLD.target,OLD.due,OLD.ordinal,OLD.frame_hash) =
            (NEW.target,NEW.due,NEW.ordinal,NEW.frame_hash) AND EXISTS (
                SELECT FROM publication_f6.vk_intent i
                WHERE (i.target,i.due,i.ordinal)=(NEW.target,NEW.due,NEW.ordinal)
                  AND i.stage='save' AND i.outcome='ok'
            ) THEN RETURN NEW;
        END IF;
    ELSIF TG_OP='INSERT' THEN
        IF NEW.finished_at IS NULL THEN RETURN NEW; END IF;
    ELSIF OLD.finished_at IS NULL AND NEW.finished_at IS NOT NULL AND
        (OLD.target,OLD.due,OLD.stage,OLD.ordinal,OLD.seq,OLD.attempt,OLD.owner,OLD.epoch,OLD.reserved_at) =
        (NEW.target,NEW.due,NEW.stage,NEW.ordinal,NEW.seq,NEW.attempt,NEW.owner,NEW.epoch,NEW.reserved_at)
        THEN RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid VK transition' USING ERRCODE='check_violation';
END;
$$;
CREATE TRIGGER vk_run_sealed BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.vk_run
FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_seal();
CREATE TRIGGER vk_item_sealed BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.vk_item
FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_seal();
CREATE TRIGGER vk_intent_sealed BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.vk_intent
FOR EACH ROW EXECUTE FUNCTION publication_f6.vk_seal();

-- Lifetime per-appointment generation intents. Units are calls, not Neurons.
CREATE TABLE publication_f6.generation_item (
    target text NOT NULL,
    due timestamptz NOT NULL,
    ordinal smallint NOT NULL CHECK (ordinal BETWEEN 0 AND 4),
    recipe_hash text NOT NULL CHECK (recipe_hash ~ '^[0-9a-f]{64}$'),
    account text NOT NULL,
    prompt text NOT NULL,
    route text NOT NULL,
    model text NOT NULL,
    seed integer,
    status text NOT NULL DEFAULT 'planned'
      CHECK (status IN ('planned','reserved','ready','free_cap_exhausted')),
    reserved_at timestamptz,
    utc_day date,
    reserved_owner uuid,
    payload bytea,
    payload_hash text CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (target,due,ordinal),
    FOREIGN KEY (target,due) REFERENCES publication_f6.appointment(target,due),
    CHECK ((ordinal=0 AND seed IS NULL) OR (ordinal>0 AND seed IS NOT NULL AND seed>0)),
    CHECK ((status='planned' AND reserved_at IS NULL AND utc_day IS NULL AND reserved_owner IS NULL)
        OR (status<>'planned' AND reserved_at IS NOT NULL AND utc_day IS NOT NULL AND reserved_owner IS NOT NULL)),
    CHECK ((status='ready' AND payload IS NOT NULL AND octet_length(payload) BETWEEN 1 AND 1048576 AND payload_hash IS NOT NULL)
        OR (status<>'ready' AND payload IS NULL AND payload_hash IS NULL))
);

CREATE FUNCTION publication_f6.seal_generation_item() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.status='planned' THEN RETURN NEW; END IF;
    ELSIF TG_OP='UPDATE' AND (
        NEW.target,NEW.due,NEW.ordinal,NEW.recipe_hash,NEW.account,NEW.prompt,NEW.route,NEW.model,NEW.seed
    ) IS NOT DISTINCT FROM (
        OLD.target,OLD.due,OLD.ordinal,OLD.recipe_hash,OLD.account,OLD.prompt,OLD.route,OLD.model,OLD.seed
    ) THEN
        IF OLD.status='planned' AND NEW.status='reserved' THEN RETURN NEW; END IF;
        IF OLD.status='reserved' AND NEW.status IN ('ready','free_cap_exhausted')
            AND (NEW.reserved_at,NEW.utc_day,NEW.reserved_owner) =
                (OLD.reserved_at,OLD.utc_day,OLD.reserved_owner)
            THEN RETURN NEW; END IF;
    END IF;
    RAISE EXCEPTION 'invalid generation item transition' USING ERRCODE='check_violation';
END;
$$;
CREATE TRIGGER generation_item_sealed
BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.generation_item
FOR EACH ROW EXECUTE FUNCTION publication_f6.seal_generation_item();
REVOKE ALL ON publication_f6.generation_item FROM PUBLIC;

-- Deployment-owned single occurrence permit. The runner never creates/rearms it.
CREATE TABLE publication_f6.runtime_arm (
    target text NOT NULL REFERENCES publication_f6.target(name),
    due timestamptz NOT NULL,
    plan_hash text NOT NULL CHECK (plan_hash ~ '^[0-9a-f]{64}$'),
    enabled boolean NOT NULL DEFAULT false,
    PRIMARY KEY (target,due)
);
REVOKE ALL ON publication_f6.runtime_arm FROM PUBLIC;

-- Separate the claim's row lock from permission to write its authority.
CREATE FUNCTION publication_f6.claim_policy_limit(
    wanted_target text,wanted_epoch integer,wanted_group bigint,is_fixture boolean,
    wanted_account text,wanted_model text
) RETURNS integer
LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
    SELECT p.daily_prep_limit
    FROM publication_f6.target t JOIN publication_f6.free_policy p ON p.account=t.free_account
    WHERE t.name=wanted_target AND t.epoch=wanted_epoch AND t.wall_group_id=wanted_group
      AND t.armed AND t.legacy_stopped AND t.restore_verified AND t.bridge_fixture=is_fixture
      AND t.free_account=wanted_account AND t.free_model=wanted_model FOR SHARE OF t,p
$$;
REVOKE ALL ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text)
    FROM PUBLIC;
-- BEGIN RETIRED CONTROL SCHEMA
ALTER TABLE publication_f6.runtime_arm
    ADD CONSTRAINT runtime_arm_plan_identity UNIQUE (target,due,plan_hash);

CREATE TABLE publication_f6.retired_control (
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL CHECK (plan_hash ~ '^[0-9a-f]{64}$'),
    occurrence uuid NOT NULL UNIQUE,
    retired_at timestamptz NOT NULL CHECK (retired_at > due),
    reason text NOT NULL CHECK (reason = 'pre_dispatch_unstarted'),
    PRIMARY KEY (target,due),
    FOREIGN KEY (target,due) REFERENCES publication_f6.appointment(target,due),
    FOREIGN KEY (target,due,plan_hash) REFERENCES publication_f6.runtime_arm(target,due,plan_hash)
);

-- A marker alone never excuses a prior occurrence. Recheck all durable
-- no-effect evidence; a corrupted/inconsistent archive fails closed.
CREATE VIEW publication_f6.retire_control_candidate AS
    SELECT a.target,a.due,a.prepare_at,a.deadline,a.state
    FROM publication_f6.appointment a
    WHERE a.state IN ('pending','missed') AND a.predecessor IS NULL
      AND a.owner IS NULL AND a.epoch IS NULL AND a.lease_until IS NULL
      AND a.prep_attempts=0 AND NOT a.prepare_started AND NOT a.dispatch_started
      AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
      AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
      AND a.bridge_refs IS NULL AND a.wall_group_id IS NULL
      AND a.accepted_at IS NULL AND a.post_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM publication_f6.appointment x
                      WHERE x.target=a.target AND x.predecessor=a.due)
      AND NOT EXISTS (SELECT 1 FROM publication_f6.generation_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='missed')<=1
      AND NOT EXISTS (SELECT 1 FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
                      AND NOT (e.kind='scheduled' OR (a.state='missed' AND e.kind='missed' AND e.at>=a.deadline)));

CREATE VIEW publication_f6.retired_control_valid AS
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.retire_control_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='missed'
      AND r.retired_at>=safe.deadline AND r.reason='pre_dispatch_unstarted';

REVOKE ALL ON publication_f6.retired_control,
    publication_f6.retire_control_candidate,publication_f6.retired_control_valid FROM PUBLIC;

CREATE OR REPLACE VIEW publication_f6.operator_slots AS
    SELECT a.target,a.due,a.prepare_at,a.deadline,a.state,a.dispatch_started,
           a.post_id IS NOT NULL AS has_receipt,
           CASE WHEN a.state IN ('pending','preparing','ready','uploading') AND (
             (a.predecessor IS NOT NULL AND NOT EXISTS (
                 SELECT 1 FROM publication_f6.appointment expected
                 WHERE expected.target=a.target AND expected.due=a.predecessor AND expected.state='confirmed'
             )) OR EXISTS (
                 SELECT 1 FROM publication_f6.appointment prior
                 WHERE prior.target=a.target AND prior.due<a.due AND prior.state<>'confirmed'
                   AND NOT EXISTS (SELECT 1 FROM publication_f6.retired_control_valid r
                                   WHERE (r.target,r.due)=(prior.target,prior.due))
             )
           ) THEN 'predecessor_unverified' END AS blocker
    FROM publication_f6.appointment a;
-- END RETIRED CONTROL SCHEMA
-- BEGIN GENERATION QUARANTINE SCHEMA
ALTER TABLE publication_f6.retired_control
    DROP CONSTRAINT retired_control_reason_check,
    ADD CONSTRAINT retired_control_reason_check CHECK
      (reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved'));

CREATE TABLE publication_f6.generation_diagnostic (
    target text NOT NULL,
    due timestamptz NOT NULL,
    ordinal smallint NOT NULL,
    claim_owner uuid NOT NULL,
    observed_at timestamptz NOT NULL,
    stage text NOT NULL CHECK (stage IN ('pre_wire','transport','response','storage')),
    reason text NOT NULL CHECK (reason IN (
        'pre_wire_unconfirmed','connect_timeout','read_timeout','write_timeout','pool_timeout',
        'operation_timeout','transport_error','upstream_http','response_invalid_or_unconfirmed',
        'storage_or_ack_unconfirmed','free_cap_exhausted'
    )),
    handler_entered boolean NOT NULL,
    http_status smallint CHECK (http_status BETWEEN 100 AND 599),
    PRIMARY KEY (target,due,ordinal,claim_owner),
    FOREIGN KEY (target,due,ordinal) REFERENCES publication_f6.generation_item(target,due,ordinal),
    CHECK ((stage='pre_wire' AND NOT handler_entered AND http_status IS NULL)
        OR (stage='transport' AND handler_entered)
        OR (stage IN ('response','storage') AND handler_entered AND http_status IS NOT NULL))
);
REVOKE ALL ON publication_f6.generation_diagnostic FROM PUBLIC;

CREATE VIEW publication_f6.generation_quarantine_candidate AS
    SELECT a.target,a.due,a.prepare_at,a.deadline,a.lease_until,a.state,a.epoch,a.wall_group_id,
           (SELECT min(x.account) FROM publication_f6.generation_item x
            WHERE (x.target,x.due)=(a.target,a.due) AND x.status='reserved') AS generation_account
    FROM publication_f6.appointment a
    WHERE a.state IN ('preparing','prep_unknown') AND a.predecessor IS NULL
      AND a.owner IS NOT NULL AND a.epoch IS NOT NULL AND a.lease_until IS NOT NULL
      AND a.wall_group_id IS NOT NULL AND a.prep_attempts BETWEEN 1 AND 2
      AND a.prepare_started AND NOT a.dispatch_started
      AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
      AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
      AND a.bridge_refs IS NULL AND a.accepted_at IS NULL AND a.post_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM publication_f6.appointment x
                      WHERE x.target=a.target AND x.predecessor=a.due)
      AND NOT EXISTS (SELECT 1 FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='preparing')=a.prep_attempts
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prepare_started') BETWEEN 1 AND a.prep_attempts
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prep_unknown')<=1
      AND NOT EXISTS (
          SELECT 1 FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
          AND NOT (e.kind IN ('scheduled','preparing','prepare_started')
                   OR (e.kind='prep_unknown' AND a.state='prep_unknown'
                       AND e.at>=least(a.deadline,a.lease_until)))
      )
      AND (SELECT count(*) FROM publication_f6.generation_item x
           WHERE (x.target,x.due)=(a.target,a.due))=5
      AND (SELECT count(*) FROM publication_f6.generation_item x
           WHERE (x.target,x.due)=(a.target,a.due) AND x.status='reserved')=1
      AND EXISTS (
          SELECT 1 FROM publication_f6.generation_item z
          WHERE (z.target,z.due)=(a.target,a.due) AND z.status='reserved'
            AND z.reserved_owner=a.owner AND z.reserved_at>=a.prepare_at
            AND z.reserved_at<least(a.deadline,a.lease_until)
            AND NOT EXISTS (
              SELECT 1 FROM publication_f6.generation_item x
              WHERE (x.target,x.due)=(a.target,a.due)
                AND (x.account<>z.account OR (x.ordinal<z.ordinal AND x.status<>'ready')
                     OR (x.ordinal>z.ordinal AND x.status<>'planned'))
            )
      );
REVOKE ALL ON publication_f6.generation_quarantine_candidate FROM PUBLIC;

CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.retire_control_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='missed'
      AND r.retired_at>=safe.deadline AND r.reason='pre_dispatch_unstarted'
    UNION ALL
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.generation_quarantine_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='prep_unknown'
      AND r.retired_at>=greatest(safe.deadline,safe.lease_until)
      AND r.reason='prepublication_generation_unresolved';
-- END GENERATION QUARANTINE SCHEMA
-- BEGIN CAPTION FALLBACK SCHEMA
CREATE TABLE publication_f6.caption_attempt (
    target text NOT NULL,
    due timestamptz NOT NULL,
    ordinal smallint NOT NULL DEFAULT 0 CHECK (ordinal=0),
    rank smallint NOT NULL CHECK (rank BETWEEN 0 AND 2),
    profile_hash text NOT NULL CHECK (profile_hash ~ '^[0-9a-f]{64}$'),
    recipe_hash text NOT NULL CHECK (recipe_hash ~ '^[0-9a-f]{64}$'),
    route text NOT NULL,
    provider text NOT NULL,
    account_ref text NOT NULL CHECK (account_ref ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    model text NOT NULL,
    owner uuid NOT NULL,
    reserved_at timestamptz NOT NULL,
    valid_until timestamptz NOT NULL CHECK (valid_until>reserved_at),
    state text NOT NULL CHECK (state IN ('reserved','skipped','unknown','winner','pool_exhausted')),
    finished_at timestamptz,
    stage text CHECK (stage IN ('pre_wire','transport','response','storage')),
    reason text CHECK (reason IN (
        'authority_unverified','pre_wire_unconfirmed','connect_timeout','read_timeout',
        'write_timeout','pool_timeout','operation_timeout','transport_error','upstream_http',
        'response_invalid_or_unconfirmed','storage_or_ack_unconfirmed','free_cap_exhausted',
        'caption_accepted'
    )),
    handler_entered boolean,
    http_status smallint CHECK (http_status BETWEEN 100 AND 599),
    PRIMARY KEY (target,due,rank),
    FOREIGN KEY (target,due,ordinal) REFERENCES publication_f6.generation_item(target,due,ordinal),
    CHECK (
        (rank=0 AND route='cf_glm_flash' AND provider='cloudflare' AND model='@cf/zai-org/glm-4.7-flash')
        OR (rank=1 AND route='gigachat_2' AND provider='gigachat' AND model='GigaChat-2')
        OR (rank=2 AND route='or_glm53_free' AND provider='open_router' AND model='z-ai/glm-5.3:free')
    ),
    CHECK (
        (state='reserved' AND num_nonnulls(finished_at,stage,reason,handler_entered,http_status)=0)
        OR (state<>'reserved' AND finished_at IS NOT NULL
            AND finished_at>=reserved_at AND finished_at<valid_until
            AND stage IS NOT NULL AND reason IS NOT NULL AND handler_entered IS NOT NULL)
    ),
    CHECK (handler_entered IS DISTINCT FROM false OR http_status IS NULL),
    CHECK (state<>'winner' OR (handler_entered IS TRUE AND http_status IS NOT NULL
                             AND http_status BETWEEN 200 AND 299 AND reason='caption_accepted')),
    CHECK (state<>'skipped' OR (handler_entered IS FALSE AND http_status IS NULL
                             AND stage='pre_wire' AND reason='authority_unverified')),
    CHECK (state<>'pool_exhausted' OR (rank=0 AND handler_entered IS TRUE AND http_status IS NOT NULL
                             AND http_status=429 AND reason='free_cap_exhausted'))
);
CREATE UNIQUE INDEX caption_attempt_one_winner
    ON publication_f6.caption_attempt (target,due) WHERE state='winner';

CREATE FUNCTION publication_f6.seal_caption_attempt() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF TG_OP='INSERT' AND NEW.state IN ('reserved','skipped') THEN
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' AND OLD.state='reserved' AND NEW.state IN ('unknown','winner','pool_exhausted')
       AND (NEW.target,NEW.due,NEW.ordinal,NEW.rank,NEW.profile_hash,NEW.recipe_hash,NEW.route,
            NEW.provider,NEW.account_ref,NEW.model,NEW.owner,NEW.reserved_at,NEW.valid_until)
       IS NOT DISTINCT FROM
           (OLD.target,OLD.due,OLD.ordinal,OLD.rank,OLD.profile_hash,OLD.recipe_hash,OLD.route,
            OLD.provider,OLD.account_ref,OLD.model,OLD.owner,OLD.reserved_at,OLD.valid_until) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid caption attempt transition' USING ERRCODE='check_violation';
END;
$$;
CREATE TRIGGER caption_attempt_sealed
BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.caption_attempt
FOR EACH ROW EXECUTE FUNCTION publication_f6.seal_caption_attempt();
REVOKE ALL ON publication_f6.caption_attempt FROM PUBLIC;
-- END CAPTION FALLBACK SCHEMA

ALTER TABLE publication_f6.generation_diagnostic
    DROP CONSTRAINT generation_diagnostic_reason_check,
    ADD CONSTRAINT generation_diagnostic_reason_check CHECK (reason IN (
        'caption_body_read','caption_body_close','caption_encoding','caption_wire_cap',
        'caption_decoded_cap','caption_decode','caption_quota_unconfirmed','caption_result_binding',
        'caption_shape','caption_finish_length','caption_finish_unconfirmed',
        'caption_content_missing','caption_too_long','caption_format',
        'pre_wire_unconfirmed','connect_timeout','read_timeout','write_timeout','pool_timeout',
        'operation_timeout','transport_error','upstream_http','response_invalid_or_unconfirmed',
        'storage_or_ack_unconfirmed','free_cap_exhausted'
    ));
ALTER TABLE publication_f6.caption_attempt
    DROP CONSTRAINT caption_attempt_reason_check,
    ADD CONSTRAINT caption_attempt_reason_check CHECK (reason IN (
        'caption_body_read','caption_body_close','caption_encoding','caption_wire_cap',
        'caption_decoded_cap','caption_decode','caption_quota_unconfirmed','caption_result_binding',
        'caption_shape','caption_finish_length','caption_finish_unconfirmed',
        'caption_content_missing','caption_too_long','caption_format',
        'authority_unverified','pre_wire_unconfirmed','connect_timeout','read_timeout',
        'write_timeout','pool_timeout','operation_timeout','transport_error','upstream_http',
        'response_invalid_or_unconfirmed','storage_or_ack_unconfirmed','free_cap_exhausted',
        'caption_accepted'
    ));

-- BEGIN CAPTION ADMISSION DIAGNOSTICS
ALTER TABLE publication_f6.caption_attempt
    ADD COLUMN atomic_rank0 boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT caption_attempt_atomic_rank0 CHECK (NOT atomic_rank0 OR rank=0);

DO $$
DECLARE
    timing name;
    skipped name;
BEGIN
    SELECT conname INTO STRICT timing FROM pg_constraint
    WHERE conrelid='publication_f6.caption_attempt'::regclass
      AND contype='c' AND pg_get_constraintdef(oid) LIKE '%finished_at < valid_until%';
    SELECT conname INTO STRICT skipped FROM pg_constraint
    WHERE conrelid='publication_f6.caption_attempt'::regclass
      AND contype='c' AND pg_get_constraintdef(oid) LIKE '%skipped%'
      AND pg_get_constraintdef(oid) LIKE '%authority_unverified%';
    EXECUTE format('ALTER TABLE publication_f6.caption_attempt DROP CONSTRAINT %I, DROP CONSTRAINT %I', timing, skipped);
END;
$$;

ALTER TABLE publication_f6.caption_attempt
    DROP CONSTRAINT caption_attempt_reason_check,
    ADD CONSTRAINT caption_attempt_reason_check CHECK (reason IN (
        'caption_body_read','caption_body_close','caption_encoding','caption_wire_cap',
        'caption_decoded_cap','caption_decode','caption_quota_unconfirmed','caption_result_binding',
        'caption_shape','caption_finish_length','caption_finish_unconfirmed',
        'caption_content_missing','caption_too_long','caption_format',
        'authority_unverified','pre_wire_unconfirmed','connect_timeout','read_timeout',
        'write_timeout','pool_timeout','operation_timeout','transport_error','upstream_http',
        'response_invalid_or_unconfirmed','storage_or_ack_unconfirmed','free_cap_exhausted',
        'caption_accepted', 'atomic_rank0_expired_unknown',
        'caption_role_missing','caption_role_expired','caption_public_rights_denied','caption_free_policy_denied','caption_free_quota_empty','caption_metadata_unverified','caption_proof_failed'
    ));

ALTER TABLE publication_f6.caption_attempt
    ADD CONSTRAINT caption_attempt_timing_v4 CHECK (
        (state='reserved' AND num_nonnulls(finished_at,stage,reason,handler_entered,http_status)=0)
        OR (state<>'reserved' AND finished_at IS NOT NULL AND finished_at>=reserved_at
            AND stage IS NOT NULL AND reason IS NOT NULL
            AND ((reason<>'atomic_rank0_expired_unknown' AND finished_at<valid_until AND handler_entered IS NOT NULL)
                OR (reason='atomic_rank0_expired_unknown' AND atomic_rank0 AND state='unknown'
                    AND finished_at>=valid_until AND stage='storage' AND handler_entered IS NULL
                    AND http_status IS NULL)))
    ),
    ADD CONSTRAINT caption_attempt_skipped_v4 CHECK (
        state<>'skipped' OR (handler_entered IS FALSE AND http_status IS NULL AND stage='pre_wire'
            AND reason IN ('authority_unverified','caption_role_missing','caption_role_expired','caption_public_rights_denied','caption_free_policy_denied','caption_free_quota_empty','caption_metadata_unverified','caption_proof_failed'))
    );

CREATE OR REPLACE FUNCTION publication_f6.seal_caption_attempt() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF TG_OP='INSERT' AND NEW.state IN ('reserved','skipped') THEN
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' AND OLD.state='reserved' AND NEW.state IN ('unknown','winner','pool_exhausted')
       AND (NEW.target,NEW.due,NEW.ordinal,NEW.rank,NEW.profile_hash,NEW.recipe_hash,NEW.route,
            NEW.provider,NEW.account_ref,NEW.model,NEW.owner,NEW.reserved_at,NEW.valid_until,NEW.atomic_rank0)
       IS NOT DISTINCT FROM
           (OLD.target,OLD.due,OLD.ordinal,OLD.rank,OLD.profile_hash,OLD.recipe_hash,OLD.route,
            OLD.provider,OLD.account_ref,OLD.model,OLD.owner,OLD.reserved_at,OLD.valid_until,OLD.atomic_rank0) THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'invalid caption attempt transition' USING ERRCODE='check_violation';
END;
$$;

CREATE FUNCTION publication_f6.close_expired_atomic_caption(p_target text, p_due timestamptz, p_owner uuid)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    changed integer;
    seen timestamptz := clock_timestamp();
BEGIN
    -- Exact appointment lock and plan/lease proof precede this in expiry_transition.
    UPDATE publication_f6.caption_attempt c
    SET state='unknown',finished_at=seen,stage='storage',
        reason='atomic_rank0_expired_unknown',handler_entered=NULL
    FROM publication_f6.appointment a, publication_f6.generation_item g
    WHERE (c.target,c.due,c.owner)=(p_target,p_due,p_owner)
      AND (a.target,a.due,a.owner)=(c.target,c.due,c.owner)
      AND (g.target,g.due,g.ordinal,g.reserved_owner)=(c.target,c.due,0,c.owner)
      AND a.state='preparing' AND a.lease_until IS NOT NULL
      AND seen>=least(a.deadline,a.lease_until) AND g.status='reserved'
      AND c.rank=0 AND c.atomic_rank0 AND c.state='reserved' AND c.valid_until<=seen
      AND NOT a.dispatch_started AND a.post_id IS NULL
      AND a.caption IS NULL AND a.frames IS NULL AND a.bridge_refs IS NULL
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_intent v
                      WHERE (v.target,v.due)=(c.target,c.due));
    GET DIAGNOSTICS changed = ROW_COUNT;
    RETURN changed=1;
END;
$$;
REVOKE ALL ON FUNCTION publication_f6.close_expired_atomic_caption(text,timestamptz,uuid) FROM PUBLIC;
-- END CAPTION ADMISSION DIAGNOSTICS

-- BEGIN EXPIRY RECONCILE SCHEMA
CREATE TABLE publication_f6.expiry_scope (
    target text NOT NULL,
    due timestamptz NOT NULL,
    prepare_at timestamptz NOT NULL,
    deadline timestamptz NOT NULL,
    plan_hash text NOT NULL,
    epoch integer NOT NULL CHECK (epoch>0),
    occurrence uuid NOT NULL UNIQUE,
    PRIMARY KEY (target,due),
    UNIQUE (target,due,plan_hash,epoch,occurrence,prepare_at,deadline),
    FOREIGN KEY (target,due,plan_hash) REFERENCES publication_f6.runtime_arm(target,due,plan_hash),
    CHECK (prepare_at<=due AND due<deadline)
);
CREATE TABLE publication_f6.expiry_audit (
    target text NOT NULL,
    due timestamptz NOT NULL,
    prepare_at timestamptz NOT NULL,
    deadline timestamptz NOT NULL,
    plan_hash text NOT NULL,
    epoch integer NOT NULL,
    occurrence uuid NOT NULL,
    observed_at timestamptz NOT NULL CHECK (observed_at>=deadline),
    result text NOT NULL CHECK (result IN ('missed_no_appointment','missed','prep_unknown','upload_unknown','unknown')),
    PRIMARY KEY (target,due),
    FOREIGN KEY (target,due,plan_hash,epoch,occurrence,prepare_at,deadline)
        REFERENCES publication_f6.expiry_scope(target,due,plan_hash,epoch,occurrence,prepare_at,deadline)
);
CREATE FUNCTION publication_f6.expiry_key(p_target text,p_due timestamptz)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog,pg_temp AS $$
    SELECT pg_catalog.hashtextextended(p_target || ':' || extract(epoch from p_due)::text,490625)
$$;

CREATE FUNCTION publication_f6.expiry_schedule_fence()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM pg_catalog.pg_advisory_xact_lock(publication_f6.expiry_key(NEW.target,NEW.due));
    IF EXISTS (SELECT 1 FROM publication_f6.expiry_audit a
               WHERE (a.target,a.due)=(NEW.target,NEW.due)) THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER appointment_expiry_schedule_fence BEFORE INSERT ON publication_f6.appointment
FOR EACH ROW EXECUTE FUNCTION publication_f6.expiry_schedule_fence();

CREATE FUNCTION publication_f6.expiry_receipt(p_target text,p_due timestamptz,
    p_prepare timestamptz,p_deadline timestamptz,p_hash text,p_epoch integer,p_id uuid)
RETURNS text LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT CASE WHEN session_user='catruler_queue_expiry'
                AND t.epoch=p_epoch AND t.armed AND t.legacy_stopped AND t.restore_verified
                AND NOT t.bridge_fixture AND arm.enabled
                THEN a.result END
    FROM publication_f6.expiry_audit a
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.target t ON t.name=a.target
    WHERE (a.target,a.due,a.prepare_at,a.deadline,a.plan_hash,a.epoch,a.occurrence)
         =(p_target,p_due,p_prepare,p_deadline,p_hash,p_epoch,p_id)
$$;

CREATE FUNCTION publication_f6.expiry_transition(p_target text,p_due timestamptz,
    p_prepare timestamptz,p_deadline timestamptz,p_hash text,p_epoch integer,p_id uuid)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    clock_now timestamptz;
    previous text;
    fate text;
    slot record;
    row_found boolean;
    arm_enabled boolean;
BEGIN
    IF session_user<>'catruler_queue_expiry' THEN RETURN 'expiry_not_admitted'; END IF;
    -- Match installer lock order: target before logical key before appointment.
    PERFORM 1 FROM publication_f6.target t WHERE t.name=p_target AND t.epoch=p_epoch
       AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture
       FOR SHARE NOWAIT;
    IF NOT FOUND THEN RETURN 'expiry_not_admitted'; END IF;
    IF NOT pg_catalog.pg_try_advisory_xact_lock(publication_f6.expiry_key(p_target,p_due))
        THEN RETURN 'expiry_deferred'; END IF;
    SELECT arm.enabled INTO arm_enabled FROM publication_f6.expiry_scope s
       JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
       WHERE (s.target,s.due,s.prepare_at,s.deadline,s.plan_hash,s.epoch,s.occurrence)
             =(p_target,p_due,p_prepare,p_deadline,p_hash,p_epoch,p_id)
          FOR SHARE OF s,arm NOWAIT;
    IF NOT FOUND THEN RETURN 'expiry_not_admitted'; END IF;
    IF NOT arm_enabled THEN
       IF EXISTS (SELECT 1 FROM publication_f6.retired_control_valid r
                  WHERE (r.target,r.due)=(p_target,p_due))
          THEN RETURN 'expiry_untouched'; END IF;
       RETURN 'expiry_not_admitted';
    END IF;
    clock_now=pg_catalog.clock_timestamp();
    IF clock_now<p_deadline THEN RETURN 'expiry_deferred'; END IF;
    SELECT publication_f6.expiry_receipt(p_target,p_due,p_prepare,p_deadline,p_hash,p_epoch,p_id)
       INTO previous;
    IF previous IS NOT NULL THEN RETURN previous; END IF;
    SELECT a.state,a.lease_until,a.epoch,a.prepare_at,a.deadline,a.prepare_started,a.owner,
           a.dispatch_started,a.post_id,a.accepted_at
      INTO slot FROM publication_f6.appointment a
      WHERE (a.target,a.due)=(p_target,p_due) FOR UPDATE NOWAIT;
    row_found=FOUND;
    IF NOT row_found THEN
       fate='missed_no_appointment';
    ELSE
       IF (slot.prepare_at,slot.deadline) IS DISTINCT FROM (p_prepare,p_deadline)
          OR (slot.epoch IS NOT NULL AND slot.epoch<>p_epoch)
          THEN RETURN 'expiry_not_admitted'; END IF;
       IF slot.post_id IS NOT NULL OR slot.accepted_at IS NOT NULL
          OR slot.state NOT IN ('pending','preparing','ready','uploading','intent')
          THEN RETURN 'expiry_untouched'; END IF;
       IF slot.lease_until>clock_now THEN RETURN 'expiry_deferred'; END IF;
       -- Only an actually elapsed preparation lease may close its marked
       -- atomic rank. Keep this inside the appointment/event/audit transaction.
       IF slot.state='preparing' AND slot.prepare_started AND slot.owner IS NOT NULL
          AND slot.lease_until IS NOT NULL AND slot.lease_until<=clock_now THEN
          PERFORM publication_f6.close_expired_atomic_caption(p_target,p_due,slot.owner);
       END IF;
       IF EXISTS (SELECT 1 FROM publication_f6.caption_attempt c
                  WHERE (c.target,c.due,c.rank)=(p_target,p_due,0)
                    AND c.atomic_rank0 AND c.state='reserved') THEN
          RETURN 'expiry_deferred';
       END IF;
       fate=CASE WHEN slot.dispatch_started OR slot.state='intent' THEN 'unknown'
             WHEN slot.state='uploading' THEN 'upload_unknown'
             WHEN slot.state='preparing' AND slot.prepare_started THEN 'prep_unknown'
             ELSE 'missed' END;
       UPDATE publication_f6.appointment a SET state=fate
        WHERE (a.target,a.due,a.state,a.deadline)=(p_target,p_due,slot.state,p_deadline)
          AND a.lease_until IS NOT DISTINCT FROM slot.lease_until;
       IF NOT FOUND THEN
          -- Roll back the definer's caption UPDATE too, even if a trigger
          -- suppressed this otherwise exact appointment CAS.
          RAISE lock_not_available USING MESSAGE='expiry compare-and-set not applied';
       END IF;
       INSERT INTO publication_f6.event(target,due,at,kind)
          VALUES(p_target,p_due,clock_now,fate);
    END IF;
    INSERT INTO publication_f6.expiry_audit(target,due,prepare_at,deadline,plan_hash,epoch,
                                           occurrence,observed_at,result)
       VALUES(p_target,p_due,p_prepare,p_deadline,p_hash,p_epoch,p_id,clock_now,fate);
    RETURN fate;
EXCEPTION WHEN lock_not_available THEN
    RETURN 'expiry_deferred';
END;
$$;
REVOKE ALL ON publication_f6.expiry_scope,publication_f6.expiry_audit FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.expiry_key(text,timestamptz),
    publication_f6.expiry_schedule_fence(),
    publication_f6.expiry_receipt(text,timestamptz,timestamptz,timestamptz,text,integer,uuid),
    publication_f6.expiry_transition(text,timestamptz,timestamptz,timestamptz,text,integer,uuid)
    FROM PUBLIC;
-- END EXPIRY RECONCILE SCHEMA

-- BEGIN SHARED RESPONSE DIAGNOSTICS
ALTER TABLE publication_f6.generation_diagnostic
    DROP CONSTRAINT generation_diagnostic_reason_check,
    ADD CONSTRAINT generation_diagnostic_reason_check CHECK (reason IN (
        'body_encoding','body_wire_cap','body_decoded_cap','body_decode','body_read','body_close',
        'provider_json_invalid','provider_envelope_invalid','image_base64_invalid','image_signature_or_mime_invalid',
        'image_decode_or_bounds','image_duplicate_pixels','generation_result_binding',
        'caption_body_read','caption_body_close','caption_encoding','caption_wire_cap',
        'caption_decoded_cap','caption_decode','caption_quota_unconfirmed','caption_result_binding',
        'caption_shape','caption_finish_length','caption_finish_unconfirmed',
        'caption_content_missing','caption_too_long','caption_format',
        'pre_wire_unconfirmed','connect_timeout','read_timeout','write_timeout','pool_timeout',
        'operation_timeout','transport_error','upstream_http','response_invalid_or_unconfirmed',
        'storage_or_ack_unconfirmed','free_cap_exhausted'
    ));
-- END SHARED RESPONSE DIAGNOSTICS

-- BEGIN VK INTENT DIAGNOSTICS V1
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
-- END VK INTENT DIAGNOSTICS V1

-- BEGIN VK TEMP DIAGNOSTICS V4
ALTER TABLE publication_f6.vk_intent DROP CONSTRAINT vk_intent_diagnostic_v1;
ALTER TABLE publication_f6.vk_intent ADD CONSTRAINT vk_intent_diagnostic_v1 CHECK (
    (diagnostic_reason IS NULL OR (finished_at IS NOT NULL AND diagnostic_reason IN ('success','invalid','blocked','setup','unconfirmed','ambiguous','qualified','transient_http')))
    AND (diagnostic_v3 IS NULL OR (finished_at IS NOT NULL AND diagnostic_reason IS NOT NULL
        AND CASE
            WHEN octet_length(diagnostic_v3) IN (111,176) THEN get_byte(diagnostic_v3,0)=3 AND get_byte(diagnostic_v3,45)=(octet_length(diagnostic_v3)-46)/65 AND (stage='temp' OR octet_length(diagnostic_v3)=111)
            WHEN octet_length(diagnostic_v3) IN (117,188) THEN get_byte(diagnostic_v3,0)=4 AND get_byte(diagnostic_v3,45)=(octet_length(diagnostic_v3)-46)/71 AND stage='temp' AND get_byte(diagnostic_v3,86)=ordinal AND get_byte(diagnostic_v3,87)=seq AND get_byte(diagnostic_v3,88)=1 AND CASE WHEN octet_length(diagnostic_v3)=188 THEN get_byte(diagnostic_v3,157)=ordinal AND get_byte(diagnostic_v3,158)=seq AND get_byte(diagnostic_v3,159)=2 ELSE true END
            ELSE false END))
);
-- END VK TEMP DIAGNOSTICS V4

-- BEGIN VK TEMP BLANK DIAGNOSTICS V5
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
                AND get_byte(diagnostic_v3,205)<=4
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
                AND get_byte(diagnostic_v3,199)=1 AND get_byte(diagnostic_v3,200)=7
                AND get_byte(diagnostic_v3,201)=2 AND get_byte(diagnostic_v3,202)=1
                AND get_byte(diagnostic_v3,203)=1 AND get_byte(diagnostic_v3,204)=0
                AND get_byte(diagnostic_v3,205)=4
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
                AND get_byte(diagnostic_v3,205)<=4
                AND get_byte(diagnostic_v3,205)<>4
                ELSE false END))
        END
);
-- END VK TEMP BLANK DIAGNOSTICS V5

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
-- Additive marked stock only. Provisioning is owner-only and intentionally empty.
CREATE TABLE publication_f6.stock_plan (
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL,
    PRIMARY KEY (target,due),
    UNIQUE (target,due,plan_hash),
    FOREIGN KEY (target,due,plan_hash) REFERENCES publication_f6.runtime_arm(target,due,plan_hash)
);

CREATE FUNCTION publication_f6.stock_plan_new_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF NOT EXISTS (
   SELECT FROM publication_f6.appointment a
   JOIN publication_f6.runtime_arm r USING(target,due)
   JOIN publication_f6.vk_identity_policy i USING(target,due)
   WHERE (a.target,a.due)=(NEW.target,NEW.due)
     AND a.prepare_at=a.due-interval '1320 seconds' AND clock_timestamp()<a.prepare_at
     AND a.state='pending' AND a.prep_attempts=0 AND a.owner IS NULL
     AND r.enabled AND r.plan_hash=NEW.plan_hash AND i.plan_hash=NEW.plan_hash
 ) THEN
   RAISE check_violation USING MESSAGE='stock marker requires a fresh exact armed plan';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_plan_new BEFORE INSERT ON publication_f6.stock_plan
FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_plan_new_v1();

CREATE TABLE publication_f6.stock_allowance (
    provider text NOT NULL CHECK (provider='cloudflare'),
    account text NOT NULL CHECK (account ~ '^[0-9a-f]{32}$'),
    pool text NOT NULL CHECK (length(pool) BETWEEN 1 AND 128),
    utc_day date NOT NULL,
    units text NOT NULL CHECK (length(units) BETWEEN 1 AND 64),
    balance bigint NOT NULL CHECK (balance>0),
    caption_cost bigint NOT NULL CHECK (caption_cost BETWEEN 1 AND balance),
    image_cost bigint NOT NULL CHECK (image_cost BETWEEN 1 AND balance),
    profile text NOT NULL CHECK (profile ~ '^[0-9a-f]{64}$'),
    allocation_digest text NOT NULL CHECK (allocation_digest ~ '^[0-9a-f]{64}$'),
    coverage text NOT NULL CHECK (coverage IN ('isolated','all_consumers')),
    observed_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    spent bigint NOT NULL DEFAULT 0 CHECK (spent BETWEEN 0 AND balance),
    denied boolean NOT NULL DEFAULT false,
    PRIMARY KEY (provider,account,pool,utc_day),
    CHECK ((observed_at AT TIME ZONE 'UTC')::date=utc_day AND
           expires_at>observed_at AND expires_at <= ((utc_day+1)::timestamp AT TIME ZONE 'UTC'))
);

CREATE TABLE publication_f6.stock_scope (
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL UNIQUE CHECK (plan_hash ~ '^[0-9a-f]{64}$'),
    occurrence uuid NOT NULL UNIQUE,
    source_tree text NOT NULL CHECK (source_tree ~ '^[0-9a-f]{40}$'),
    installed_oci text NOT NULL CHECK (installed_oci ~ '^sha256:[0-9a-f]{64}$'),
    provider text NOT NULL,
    account text NOT NULL,
    pool text NOT NULL,
    utc_day date NOT NULL,
    units text NOT NULL,
    profile text NOT NULL,
    allocation_digest text NOT NULL,
    grant_digest text NOT NULL CHECK (grant_digest ~ '^[0-9a-f]{64}$'),
    grant_expires timestamptz NOT NULL,
    claim uuid UNIQUE,
    claimed_at timestamptz,
    run uuid UNIQUE,
    held boolean NOT NULL DEFAULT false,
    PRIMARY KEY (target,due),
    FOREIGN KEY (target,due,plan_hash) REFERENCES publication_f6.stock_plan(target,due,plan_hash),
    FOREIGN KEY (target,due) REFERENCES publication_f6.expiry_scope,
    FOREIGN KEY (provider,account,pool,utc_day) REFERENCES publication_f6.stock_allowance,
    CHECK ((claim IS NULL)=(claimed_at IS NULL)),
    CHECK (run IS NULL OR claim IS NOT NULL)
);

CREATE TABLE publication_f6.stock_attempt (
    target text NOT NULL,
    due timestamptz NOT NULL,
    ordinal smallint NOT NULL CHECK (ordinal BETWEEN 0 AND 4),
    attempt_no smallint NOT NULL CHECK (attempt_no BETWEEN 1 AND 3 AND (ordinal>0 OR attempt_no=1)),
    attempt uuid NOT NULL UNIQUE,
    debit uuid NOT NULL UNIQUE,
    claim uuid NOT NULL,
    run uuid NOT NULL,
    epoch integer NOT NULL,
    recipe text NOT NULL CHECK (recipe ~ '^[0-9a-f]{64}$'),
    request_hash text CHECK (request_hash ~ '^[0-9a-f]{64}$'),
    route text NOT NULL,
    seed integer,
    utc_day date NOT NULL,
    units text NOT NULL,
    charge bigint NOT NULL CHECK (charge>0),
    reserved_at timestamptz NOT NULL,
    wire_at timestamptz,
    deadline timestamptz,
    entered_at timestamptz,
    attempt_deadline timestamptz,
    finished_at timestamptz,
    fate text NOT NULL CHECK (fate IN ('reserved','wired','unknown','definitive','winner','pool_denied')),
    reason text,
    handler_entered boolean,
    http_status integer CHECK (http_status BETWEEN 100 AND 599),
    bytes_hash text CHECK (bytes_hash ~ '^[0-9a-f]{64}$'),
    pixel_hash text CHECK (pixel_hash ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (target,due,ordinal,attempt_no),
    FOREIGN KEY (target,due) REFERENCES publication_f6.stock_scope,
    FOREIGN KEY (target,due,ordinal) REFERENCES publication_f6.generation_item
);
CREATE UNIQUE INDEX stock_attempt_live ON publication_f6.stock_attempt(target,due,ordinal)
    WHERE fate IN ('reserved','wired','winner');
CREATE UNIQUE INDEX stock_winner_pixels ON publication_f6.stock_attempt(target,due,pixel_hash)
    WHERE fate='winner' AND ordinal>0;

CREATE TABLE publication_f6.stock_probe (
    target text NOT NULL,
    due timestamptz NOT NULL,
    claim uuid NOT NULL,
    probe_no smallint NOT NULL CHECK (probe_no BETWEEN 1 AND 4),
    consumed_at timestamptz NOT NULL,
    finished_at timestamptz,
    observed_at timestamptz,
    expires_at timestamptz,
    PRIMARY KEY (target,due,claim,probe_no),
    FOREIGN KEY (target,due) REFERENCES publication_f6.stock_scope,
    CHECK ((observed_at IS NULL)=(expires_at IS NULL))
);

CREATE FUNCTION publication_f6.is_stock_key_v1(p_target text,p_due timestamptz)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
 SELECT EXISTS (SELECT FROM publication_f6.stock_plan WHERE (target,due)=(p_target,p_due))
$$;

-- Appointment, plan and arm must already have been installed together.
CREATE FUNCTION publication_f6.stock_scope_new_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF NOT EXISTS (
   SELECT FROM publication_f6.appointment a
   JOIN publication_f6.runtime_arm r USING(target,due)
   JOIN publication_f6.expiry_scope e USING(target,due)
   JOIN publication_f6.vk_identity_policy i USING(target,due)
   WHERE (a.target,a.due)=(NEW.target,NEW.due)
     AND a.prepare_at=a.due-interval '1320 seconds' AND clock_timestamp()<a.prepare_at
     AND a.state='pending' AND a.prep_attempts=0 AND a.owner IS NULL
     AND r.enabled AND r.plan_hash=NEW.plan_hash AND e.plan_hash=NEW.plan_hash
     AND e.occurrence=NEW.occurrence AND i.plan_hash=NEW.plan_hash
     AND i.occurrence=NEW.occurrence AND i.source_tree=NEW.source_tree
     AND i.installed_oci=NEW.installed_oci
 ) OR NEW.claim IS NOT NULL OR NEW.run IS NOT NULL OR NEW.held THEN
   RAISE check_violation USING MESSAGE='stock scope requires a fresh exact armed plan';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_scope_new BEFORE INSERT ON publication_f6.stock_scope
FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_scope_new_v1();

REVOKE ALL ON publication_f6.stock_plan, publication_f6.stock_allowance, publication_f6.stock_scope,
    publication_f6.stock_attempt, publication_f6.stock_probe FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.is_stock_key_v1(text,timestamptz),
    publication_f6.stock_scope_new_v1(), publication_f6.stock_plan_new_v1() FROM PUBLIC;

-- Fresh fixtures may create the role later and provision grants explicitly.
DO $$
BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
    GRANT EXECUTE ON FUNCTION publication_f6.is_stock_key_v1(text,timestamptz) TO catruler_queue_worker;
 END IF;
END $$;

DO $$
BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
    GRANT SELECT ON publication_f6.stock_scope, publication_f6.stock_allowance,
        publication_f6.stock_attempt, publication_f6.stock_probe
        TO catruler_queue_worker;
    GRANT UPDATE (claim,claimed_at,run,held) ON publication_f6.stock_scope TO catruler_queue_worker;
    GRANT UPDATE (spent,denied) ON publication_f6.stock_allowance TO catruler_queue_worker;
    GRANT INSERT ON publication_f6.stock_attempt, publication_f6.stock_probe TO catruler_queue_worker;
    GRANT UPDATE (request_hash,wire_at,deadline,entered_at,attempt_deadline,finished_at,fate,
        reason,handler_entered,http_status,bytes_hash,pixel_hash) ON publication_f6.stock_attempt TO catruler_queue_worker;
    GRANT UPDATE (finished_at,observed_at,expires_at) ON publication_f6.stock_probe TO catruler_queue_worker;
 END IF;
END $$;

CREATE FUNCTION publication_f6.stock_allowance_monotone_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP='DELETE' THEN
   RAISE check_violation USING MESSAGE='stock allowance is durable';
 END IF;
 IF (to_jsonb(NEW)-'spent'-'denied') IS DISTINCT FROM (to_jsonb(OLD)-'spent'-'denied')
    OR NEW.spent<OLD.spent OR (OLD.denied AND NOT NEW.denied) THEN
   RAISE check_violation USING MESSAGE='stock allowance is sealed';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_allowance_monotone BEFORE UPDATE OR DELETE ON publication_f6.stock_allowance
FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_allowance_monotone_v1();

CREATE FUNCTION publication_f6.stock_scope_monotone_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP='DELETE' THEN
   RAISE check_violation USING MESSAGE='stock scope is durable';
 END IF;
 IF (to_jsonb(NEW)-'claim'-'claimed_at'-'run'-'held')
      IS DISTINCT FROM (to_jsonb(OLD)-'claim'-'claimed_at'-'run'-'held')
    OR (OLD.claim IS NOT NULL AND (NEW.claim,NEW.claimed_at) IS DISTINCT FROM (OLD.claim,OLD.claimed_at))
    OR (OLD.run IS NOT NULL AND NEW.run IS DISTINCT FROM OLD.run)
    OR (OLD.held AND NOT NEW.held) THEN
   RAISE check_violation USING MESSAGE='stock scope is sealed';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_scope_monotone BEFORE UPDATE OR DELETE ON publication_f6.stock_scope
FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_scope_monotone_v1();

CREATE FUNCTION publication_f6.stock_attempt_monotone_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP='DELETE' THEN
   RAISE check_violation USING MESSAGE='stock attempt is durable';
 END IF;
 IF TG_OP='INSERT' THEN
   IF NEW.fate='reserved' AND num_nonnulls(NEW.wire_at,NEW.deadline,NEW.request_hash,
      NEW.entered_at,NEW.attempt_deadline,NEW.finished_at,NEW.reason,NEW.handler_entered,
      NEW.http_status,NEW.bytes_hash,NEW.pixel_hash)=0 THEN RETURN NEW; END IF;
 ELSIF (OLD.fate='reserved' AND NEW.fate='wired'
       AND num_nonnulls(NEW.wire_at,NEW.deadline,NEW.request_hash)=3
       AND num_nonnulls(NEW.entered_at,NEW.attempt_deadline,NEW.finished_at,NEW.reason,
                        NEW.handler_entered,NEW.http_status,NEW.bytes_hash,NEW.pixel_hash)=0)
    OR (OLD.fate='wired' AND NEW.fate IN ('unknown','definitive','winner','pool_denied')
        AND (NEW.wire_at,NEW.deadline,NEW.request_hash)=(OLD.wire_at,OLD.deadline,OLD.request_hash)
        AND num_nonnulls(NEW.entered_at,NEW.attempt_deadline,NEW.finished_at,NEW.reason,NEW.handler_entered)=5
        AND NEW.attempt_deadline<=NEW.deadline
        AND (NEW.fate='unknown' OR (NEW.handler_entered AND NEW.finished_at<NEW.attempt_deadline))
        AND (NEW.fate<>'winner' OR (NEW.bytes_hash IS NOT NULL AND (NEW.ordinal=0)=(NEW.pixel_hash IS NULL)))) THEN
   RETURN NEW;
 END IF;
 RAISE check_violation USING MESSAGE='invalid stock attempt transition';
END $$;
CREATE TRIGGER stock_attempt_monotone BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.stock_attempt
FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_attempt_monotone_v1();

CREATE FUNCTION publication_f6.stock_seal_guard_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF OLD.state IS DISTINCT FROM NEW.state AND NEW.state='ready'
    AND publication_f6.is_stock_key_v1(NEW.target,NEW.due) THEN
   IF OLD.state<>'preparing' OR NOT EXISTS (
     SELECT FROM publication_f6.stock_scope s WHERE (s.target,s.due,s.claim)=(NEW.target,NEW.due,NEW.owner)
       AND NOT s.held AND s.run IS NOT NULL
       AND (SELECT count(*) FROM publication_f6.stock_attempt d
         JOIN publication_f6.generation_item i USING(target,due,ordinal)
         WHERE (d.target,d.due,d.claim,d.run,d.epoch)=(s.target,s.due,s.claim,s.run,NEW.epoch)
           AND d.fate='winner' AND i.status='ready' AND i.reserved_owner=s.claim
           AND d.bytes_hash=i.payload_hash
           AND CASE WHEN d.ordinal=0 THEN i.payload=convert_to(NEW.caption,'UTF8')
                    ELSE i.payload=NEW.frames[d.ordinal] END)=5
   ) THEN
     RAISE check_violation USING MESSAGE='marked stock requires complete ordered manifest';
   END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_check_ordered_seal BEFORE UPDATE OF state ON publication_f6.appointment
FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_seal_guard_v1();

REVOKE ALL ON FUNCTION publication_f6.stock_allowance_monotone_v1(),
    publication_f6.stock_scope_monotone_v1(), publication_f6.stock_attempt_monotone_v1(),
    publication_f6.stock_seal_guard_v1() FROM PUBLIC;

CREATE FUNCTION publication_f6.stock_probe_monotone_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP='DELETE' THEN
   RAISE check_violation USING MESSAGE='stock probe receipt is durable';
 END IF;
 IF TG_OP='INSERT' THEN
   IF num_nonnulls(NEW.finished_at,NEW.observed_at,NEW.expires_at)=0 THEN RETURN NEW; END IF;
 ELSIF OLD.finished_at IS NULL AND NEW.finished_at IS NOT NULL
       AND (NEW.observed_at IS NULL OR (NEW.consumed_at<=NEW.observed_at
            AND NEW.expires_at>NEW.observed_at AND NEW.expires_at<=NEW.observed_at+interval '5 minutes')) THEN
   RETURN NEW;
 END IF;
 RAISE check_violation USING MESSAGE='invalid stock probe transition';
END $$;
CREATE TRIGGER stock_probe_monotone BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.stock_probe
FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_probe_monotone_v1();
REVOKE ALL ON FUNCTION publication_f6.stock_probe_monotone_v1() FROM PUBLIC;

-- BEGIN STOCK CONTINUATION V1
CREATE TABLE publication_f6.stock_allowance_continuation (
    operation_id uuid PRIMARY KEY,
    input_digest text NOT NULL CHECK (input_digest ~ '^[0-9a-f]{64}$'),
    continuation_digest text UNIQUE NOT NULL CHECK (continuation_digest ~ '^[0-9a-f]{64}$'),
    provider text NOT NULL, account text NOT NULL, pool text NOT NULL, utc_day date NOT NULL,
    target text NOT NULL, old_due timestamptz NOT NULL, new_due timestamptz NOT NULL,
    base_digest text NOT NULL, old_plan text NOT NULL, new_plan text NOT NULL,
    old_occurrence uuid NOT NULL, new_occurrence uuid NOT NULL,
    old_tree text NOT NULL, new_tree text NOT NULL, old_image text NOT NULL, new_image text NOT NULL,
    old_profile text NOT NULL, new_profile text NOT NULL, units text NOT NULL,
    cost_digest text NOT NULL CHECK (cost_digest ~ '^[0-9a-f]{64}$'),
    image_cost bigint NOT NULL CHECK (image_cost=420),
    caption_cost bigint NOT NULL CHECK (caption_cost=730),
    evidence_digest text NOT NULL CHECK (evidence_digest ~ '^[0-9a-f]{64}$'),
    coverage text NOT NULL CHECK (coverage IN ('isolated','all_consumers')),
    observed_at timestamptz NOT NULL, effective_expiry timestamptz NOT NULL,
    grant_digest text NOT NULL CHECK (grant_digest ~ '^[0-9a-f]{64}$'),
    UNIQUE(target,old_due), UNIQUE(target,new_due),
    FOREIGN KEY(provider,account,pool,utc_day) REFERENCES publication_f6.stock_allowance,
    FOREIGN KEY(target,old_due) REFERENCES publication_f6.retired_control,
    FOREIGN KEY(target,old_due) REFERENCES publication_f6.stock_scope,
    FOREIGN KEY(target,new_due) REFERENCES publication_f6.stock_scope,
    CHECK (old_due<new_due AND base_digest<>continuation_digest
      AND (old_due AT TIME ZONE 'UTC')::date=utc_day AND (new_due AT TIME ZONE 'UTC')::date=utc_day
      AND (observed_at AT TIME ZONE 'UTC')::date=utc_day AND observed_at<effective_expiry
      AND effective_expiry<=((utc_day+1)::timestamp AT TIME ZONE 'UTC'))
);

CREATE FUNCTION publication_f6.stock_continuation_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP <> 'INSERT' OR current_user <> pg_get_userbyid(
     (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='stock continuation is immutable';
 END IF;
 IF NOT EXISTS (
   SELECT FROM publication_f6.stock_allowance x
   JOIN publication_f6.stock_scope o USING(provider,account,pool,utc_day)
   JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
   JOIN publication_f6.retired_control_valid v ON (v.target,v.due,v.occurrence,v.plan_hash)=
       (o.target,o.due,o.occurrence,o.plan_hash)
   JOIN publication_f6.retired_control h ON (h.target,h.due)=(o.target,o.due)
   JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(s.target,s.due,s.plan_hash)
   JOIN publication_f6.appointment a ON (a.target,a.due)=(s.target,s.due)
   JOIN publication_f6.target t ON t.name=s.target
   WHERE (x.provider,x.account,x.pool,x.utc_day,x.units,x.allocation_digest,x.profile,x.image_cost,x.caption_cost)=
         (NEW.provider,NEW.account,NEW.pool,NEW.utc_day,NEW.units,NEW.base_digest,NEW.old_profile,NEW.image_cost,NEW.caption_cost)
     AND (o.target,o.due,o.plan_hash,o.occurrence,o.source_tree,o.installed_oci,o.units,o.allocation_digest,o.profile)=
         (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.old_tree,NEW.old_image,NEW.units,NEW.base_digest,NEW.old_profile)
     AND (s.target,s.due,s.plan_hash,s.occurrence,s.source_tree,s.installed_oci,s.units,s.allocation_digest,s.profile,s.grant_digest)=
         (NEW.target,NEW.new_due,NEW.new_plan,NEW.new_occurrence,NEW.new_tree,NEW.new_image,NEW.units,NEW.continuation_digest,NEW.new_profile,NEW.grant_digest)
     AND h.reason='pre_dispatch_unstarted' AND o.claim IS NULL AND o.run IS NULL AND NOT o.held
     AND r.enabled AND a.state='pending' AND a.predecessor IS NULL AND a.owner IS NULL
     AND t.armed AND t.free_account=x.account AND t.legacy_stopped AND t.restore_verified
     AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
     AND x.balance=5770 AND x.spent=0 AND NOT x.denied AND x.expires_at<=NEW.observed_at
     AND o.grant_expires<=NEW.observed_at
     AND NEW.observed_at<=clock_timestamp() AND clock_timestamp()<a.prepare_at
     AND a.prepare_at<s.grant_expires AND s.grant_expires<=least(NEW.effective_expiry,a.deadline)
   FOR UPDATE OF x
 ) THEN
   RAISE check_violation USING MESSAGE='stock continuation binding denied';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_continuation_guard BEFORE INSERT OR UPDATE OR DELETE
 ON publication_f6.stock_allowance_continuation FOR EACH ROW
 EXECUTE FUNCTION publication_f6.stock_continuation_guard_v1();
CREATE TRIGGER stock_continuation_no_truncate BEFORE TRUNCATE
 ON publication_f6.stock_allowance_continuation FOR EACH STATEMENT
 EXECUTE FUNCTION publication_f6.stock_continuation_guard_v1();
REVOKE ALL ON publication_f6.stock_allowance_continuation FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.stock_continuation_guard_v1() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
   REVOKE ALL ON publication_f6.stock_allowance_continuation FROM catruler_queue_worker;
   GRANT SELECT ON publication_f6.stock_allowance_continuation TO catruler_queue_worker;
 END IF;
 IF EXISTS (
   SELECT FROM pg_class r, LATERAL aclexplode(r.relacl) acl
   WHERE r.oid='publication_f6.stock_allowance_continuation'::regclass
     AND acl.grantee<>r.relowner
     AND (acl.grantee=0 OR acl.privilege_type<>'SELECT' OR acl.is_grantable)
 ) THEN RAISE EXCEPTION 'continuation migration ACL denied';
 END IF;
END $$;
-- END STOCK CONTINUATION V1

-- BEGIN MARKED QUARANTINE V2 CANDIDATE
CREATE TABLE publication_f6.marked_retirement_v2 (
 target text NOT NULL, due timestamptz NOT NULL,
 admission_digest text NOT NULL CHECK (admission_digest ~ '^[0-9a-f]{64}$'),
 retirement_binding jsonb NOT NULL,
 scope_binding jsonb NOT NULL, appointment_binding jsonb NOT NULL,
 plan_binding jsonb NOT NULL, identity_binding jsonb NOT NULL,
 opening_spent bigint NOT NULL CHECK (opening_spent>=0),
 PRIMARY KEY(target,due),
 FOREIGN KEY(target,due) REFERENCES publication_f6.stock_scope,
 FOREIGN KEY(target,due) REFERENCES publication_f6.retired_control
);
CREATE VIEW publication_f6.marked_retirement_valid_v2 AS
 SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
 FROM publication_f6.marked_retirement_v2 m
 JOIN publication_f6.retired_control r USING(target,due)
 JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy i USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE m.retirement_binding=to_jsonb(r) AND m.scope_binding=to_jsonb(s) AND m.plan_binding=to_jsonb(p)
 AND m.identity_binding=to_jsonb(i)
 AND m.appointment_binding=(to_jsonb(a)-'state')
 AND (r.plan_hash,r.occurrence)=(s.plan_hash,s.occurrence)
 AND r.reason='prepublication_generation_unresolved'
 AND NOT arm.enabled AND a.state='prep_unknown'
 AND r.retired_at>=greatest(a.deadline,a.lease_until)
 AND root.spent>=m.opening_spent
 AND NOT EXISTS (SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(a.target,a.due));
CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.retire_control_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='missed'
      AND r.retired_at>=safe.deadline AND r.reason='pre_dispatch_unstarted'
    UNION ALL
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.generation_quarantine_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='prep_unknown'
      AND r.retired_at>=greatest(safe.deadline,safe.lease_until)
      AND r.reason='prepublication_generation_unresolved'
    UNION ALL
    SELECT m.target,m.due,m.plan_hash,m.occurrence,m.retired_at
    FROM publication_f6.marked_retirement_valid_v2 m
    WHERE NOT EXISTS (SELECT FROM publication_f6.generation_quarantine_candidate g
                      WHERE (g.target,g.due)=(m.target,m.due));
-- Admission evidence only; never recompute for durable receipt validity.
-- No clock predicate: the owner must check BOTH expiries under the root/target locks.
CREATE VIEW publication_f6.marked_generation_quarantine_candidate_v2 AS
SELECT a.target,a.due,s.plan_hash,s.occurrence,a.predecessor,a.owner,a.epoch,
       a.deadline,a.lease_until,s.provider,s.account,s.pool,s.utc_day,
       encode(sha256(convert_to(jsonb_build_array(
         to_jsonb(a),to_jsonb(s),to_jsonb(p),to_jsonb(identity),
         (SELECT to_jsonb(root) FROM publication_f6.stock_allowance root
          WHERE (root.provider,root.account,root.pool,root.utc_day)=
                (s.provider,s.account,s.pool,s.utc_day)),
         (SELECT jsonb_agg((to_jsonb(i)-'payload') ORDER BY i.ordinal)
          FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)),
         (SELECT jsonb_agg(to_jsonb(d) ORDER BY d.ordinal,d.attempt_no)
          FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(a.target,a.due)),
         (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq)
          FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))
       )::text,'UTF8')),'hex') AS proof_digest
FROM publication_f6.appointment a
JOIN publication_f6.stock_scope s USING(target,due)
JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
JOIN publication_f6.vk_identity_policy identity USING(target,due,plan_hash,occurrence)
JOIN publication_f6.target t ON t.name=a.target
WHERE a.state IN ('preparing','prep_unknown')
  AND s.claim=a.owner AND s.run IS NOT NULL AND NOT s.held
  AND (identity.source_tree,identity.installed_oci)=(s.source_tree,s.installed_oci)
  AND NOT EXISTS (
    SELECT FROM publication_f6.appointment earlier
    WHERE earlier.target=a.target AND earlier.due<a.due
      AND NOT EXISTS (SELECT FROM publication_f6.retired_control_valid r
        WHERE (r.target,r.due)=(earlier.target,earlier.due))
      AND (earlier.state<>'confirmed' OR NOT EXISTS (
        SELECT FROM publication_f6.vk_identity_confirmed c
        WHERE (c.target,c.due,c.known_post)=(earlier.target,earlier.due,earlier.post_id)
          AND c.content_status='exact_ref_match'))
  )
  AND a.epoch=t.epoch AND a.wall_group_id=t.wall_group_id
  AND t.free_account=s.account AND NOT t.bridge_fixture
  AND a.lease_until IS NOT NULL AND a.prep_attempts BETWEEN 1 AND 2
  AND a.prepare_started AND NOT a.dispatch_started
  AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
  AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
  AND a.bridge_refs IS NULL AND a.accepted_at IS NULL AND a.post_id IS NULL
  AND NOT EXISTS (SELECT FROM publication_f6.appointment x
                  WHERE x.target=a.target AND (x.due>a.due OR x.predecessor=a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(a.target,a.due))
  AND (SELECT count(*) FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
  AND (SELECT count(*) FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='preparing')=a.prep_attempts
  AND (SELECT count(*) FROM publication_f6.event e
       WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prepare_started') BETWEEN 1 AND a.prep_attempts
  AND NOT EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
                  AND e.kind NOT IN ('scheduled','preparing','prepare_started','prep_unknown'))
  AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due))=5
  AND NOT EXISTS (
    SELECT FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)
      AND (i.account<>s.account OR i.utc_day<>s.utc_day
        OR i.status<>CASE WHEN i.ordinal=0 THEN 'ready' ELSE 'reserved' END
        OR i.reserved_owner IS DISTINCT FROM a.owner
        OR i.reserved_at<a.prepare_at OR i.reserved_at>=least(a.deadline,a.lease_until)
        OR NOT EXISTS (SELECT FROM publication_f6.stock_attempt d
            WHERE (d.target,d.due,d.ordinal)=(i.target,i.due,i.ordinal)
              AND d.wire_at IS NOT NULL AND d.finished_at IS NOT NULL
              AND ((i.ordinal=0 AND d.fate='winner' AND d.bytes_hash=i.payload_hash)
                OR (i.ordinal>0 AND d.fate='unknown' AND d.attempt_no=(
                  SELECT max(last.attempt_no) FROM publication_f6.stock_attempt last
                  WHERE (last.target,last.due,last.ordinal)=(i.target,i.due,i.ordinal))))))
  )
  AND NOT EXISTS (
    SELECT FROM publication_f6.stock_attempt d
    JOIN publication_f6.generation_item i USING(target,due,ordinal)
    JOIN publication_f6.stock_allowance root ON
      (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
    WHERE (d.target,d.due)=(a.target,a.due)
      AND (d.claim<>a.owner OR d.run<>s.run OR d.epoch<>a.epoch
        OR d.utc_day<>s.utc_day OR d.units<>s.units OR d.recipe<>i.recipe_hash
        OR d.route<>i.route OR d.seed IS DISTINCT FROM i.seed
        OR d.charge<>CASE WHEN d.ordinal=0 THEN root.caption_cost ELSE root.image_cost END
        OR d.reserved_at<a.prepare_at OR d.reserved_at>=least(a.deadline,a.lease_until)
        OR d.fate NOT IN ('unknown','definitive','winner','pool_denied')
        OR d.finished_at IS NULL)
  );
REVOKE ALL ON publication_f6.marked_generation_quarantine_candidate_v2 FROM PUBLIC;
CREATE FUNCTION publication_f6.marked_retirement_guard_v2() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='marked retirement immutable owner receipt';
 END IF;
 PERFORM 1 FROM publication_f6.stock_allowance root
 JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
 WHERE (s.target,s.due)=(NEW.target,NEW.due) FOR UPDATE OF root;
 PERFORM 1 FROM publication_f6.target t WHERE t.name=NEW.target FOR UPDATE;
 PERFORM 1 FROM publication_f6.appointment a
 JOIN publication_f6.runtime_arm arm USING(target,due)
 WHERE (a.target,a.due)=(NEW.target,NEW.due) FOR UPDATE OF a,arm;
 IF NOT EXISTS (
 SELECT FROM publication_f6.marked_generation_quarantine_candidate_v2 c
 JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy i USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE (c.target,c.due,c.proof_digest)=(NEW.target,NEW.due,NEW.admission_digest)
 AND NEW.retirement_binding=to_jsonb(r) AND NEW.scope_binding=to_jsonb(s) AND NEW.plan_binding=to_jsonb(p)
 AND NEW.identity_binding=to_jsonb(i)
 AND NEW.appointment_binding=(to_jsonb(a)-'state')
 AND NEW.opening_spent=root.spent AND arm.enabled
 AND clock_timestamp()>=greatest(a.deadline,a.lease_until)
 AND r.retired_at>=greatest(a.deadline,a.lease_until)
 AND r.reason='prepublication_generation_unresolved'
 ) THEN RAISE check_violation USING MESSAGE='marked retirement admission denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER marked_retirement_guard BEFORE INSERT OR UPDATE OR DELETE
 ON publication_f6.marked_retirement_v2 FOR EACH ROW
 EXECUTE FUNCTION publication_f6.marked_retirement_guard_v2();
CREATE TRIGGER marked_retirement_no_truncate BEFORE TRUNCATE
 ON publication_f6.marked_retirement_v2 FOR EACH STATEMENT
 EXECUTE FUNCTION publication_f6.marked_retirement_guard_v2();
REVOKE ALL ON publication_f6.marked_retirement_v2,
 publication_f6.marked_retirement_valid_v2 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.marked_retirement_guard_v2() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
 REVOKE ALL ON publication_f6.marked_retirement_v2,
 publication_f6.marked_retirement_valid_v2 FROM catruler_queue_worker;
 GRANT SELECT ON publication_f6.marked_retirement_valid_v2,
 publication_f6.retired_control_valid TO catruler_queue_worker;
 END IF;
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_expiry_owner') THEN
 REVOKE ALL ON publication_f6.marked_retirement_v2,
 publication_f6.marked_retirement_valid_v2,
 publication_f6.marked_generation_quarantine_candidate_v2 FROM catruler_expiry_owner;
 GRANT SELECT ON publication_f6.retired_control_valid TO catruler_expiry_owner;
 END IF;
END $$;
-- END MARKED QUARANTINE V2 CANDIDATE

-- BEGIN STOCK DAILY REGRANT V2
CREATE TABLE publication_f6.stock_daily_regrant_v2 (
    operation_id uuid PRIMARY KEY,
    input_digest text UNIQUE NOT NULL CHECK (input_digest ~ '^[0-9a-f]{64}$'),
    regrant_digest text UNIQUE NOT NULL CHECK (regrant_digest ~ '^[0-9a-f]{64}$'),
    provider text NOT NULL, account text NOT NULL, pool text NOT NULL, utc_day date NOT NULL,
    target text NOT NULL, old_due timestamptz NOT NULL, new_due timestamptz NOT NULL,
    base_digest text NOT NULL, old_plan text NOT NULL, new_plan text NOT NULL,
    old_occurrence uuid NOT NULL, new_occurrence uuid NOT NULL,
    old_tree text NOT NULL, new_tree text NOT NULL, old_image text NOT NULL, new_image text NOT NULL,
    old_profile text NOT NULL, new_profile text NOT NULL, units text NOT NULL,
    cost_digest text NOT NULL CHECK (cost_digest ~ '^[0-9a-f]{64}$'),
    image_cost bigint NOT NULL CHECK (image_cost=420),
    caption_cost bigint NOT NULL CHECK (caption_cost=730),
    evidence_digest text NOT NULL CHECK (evidence_digest ~ '^[0-9a-f]{64}$'),
    coverage text NOT NULL CHECK (coverage IN ('isolated','all_consumers')),
    observed_at timestamptz NOT NULL, effective_expiry timestamptz NOT NULL,
    grant_digest text NOT NULL CHECK (grant_digest ~ '^[0-9a-f]{64}$'),
    predecessor_mode text NOT NULL CHECK (predecessor_mode IN ('marked_quarantined','confirmed_exact')),
    proof_digest text NOT NULL CHECK (proof_digest ~ '^[0-9a-f]{64}$'),
    opening_spent bigint NOT NULL CHECK (opening_spent>=0),
    absolute_ceiling bigint NOT NULL CHECK (absolute_ceiling-opening_spent>=2410),
    UNIQUE(target,old_due), UNIQUE(target,new_due),
    FOREIGN KEY(provider,account,pool,utc_day) REFERENCES publication_f6.stock_allowance,
    FOREIGN KEY(target,old_due) REFERENCES publication_f6.stock_scope,
    FOREIGN KEY(target,new_due) REFERENCES publication_f6.stock_scope,
    CHECK (old_due<new_due AND base_digest<>regrant_digest
      AND (old_due AT TIME ZONE 'UTC')::date=utc_day AND (new_due AT TIME ZONE 'UTC')::date=utc_day
      AND (observed_at AT TIME ZONE 'UTC')::date=utc_day AND observed_at<effective_expiry
      AND effective_expiry<=((utc_day+1)::timestamp AT TIME ZONE 'UTC'))
);

CREATE FUNCTION publication_f6.stock_daily_regrant_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE root publication_f6.stock_allowance%ROWTYPE; evidence text;
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='daily regrant is immutable';
 END IF;
 SELECT * INTO STRICT root FROM publication_f6.stock_allowance x
 WHERE (x.provider,x.account,x.pool,x.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF root.denied OR root.allocation_digest<>NEW.base_digest
 OR (root.units,root.caption_cost,root.image_cost) IS DISTINCT FROM (NEW.units,NEW.caption_cost,NEW.image_cost)
 OR root.spent<>NEW.opening_spent OR NEW.absolute_ceiling>root.balance
 OR root.spent<>(SELECT coalesce(sum(a.charge),0) FROM publication_f6.stock_attempt a
 JOIN publication_f6.stock_scope s USING(target,due)
 WHERE (s.provider,s.account,s.pool,s.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day))
 OR EXISTS (SELECT FROM publication_f6.stock_allowance_continuation c WHERE c.target=NEW.target AND (c.old_due=NEW.old_due OR c.new_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_scope s WHERE s.target=NEW.target AND s.due>NEW.old_due AND s.due<>NEW.new_due)
 OR NOT EXISTS (
 SELECT FROM publication_f6.stock_scope o JOIN publication_f6.stock_scope n USING(provider,account,pool,utc_day)
 JOIN publication_f6.appointment a ON (a.target,a.due)=(n.target,n.due)
 JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(n.target,n.due,n.plan_hash)
 JOIN publication_f6.target t ON t.name=n.target
 WHERE (o.provider,o.account,o.pool,o.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day)
 AND (o.target,o.due,o.plan_hash,o.occurrence,o.source_tree,o.installed_oci,o.profile,o.units)=
 (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.old_tree,NEW.old_image,NEW.old_profile,NEW.units)
 AND (n.target,n.due,n.plan_hash,n.occurrence,n.source_tree,n.installed_oci,n.profile,n.units,n.allocation_digest,n.grant_digest)=
 (NEW.target,NEW.new_due,NEW.new_plan,NEW.new_occurrence,NEW.new_tree,NEW.new_image,NEW.new_profile,NEW.units,NEW.regrant_digest,NEW.grant_digest)
 AND n.claim IS NULL AND n.run IS NULL AND NOT n.held AND NOT o.held
 AND a.state='pending' AND a.owner IS NULL AND NOT a.prepare_started AND NOT a.dispatch_started AND r.enabled
 AND t.armed AND t.legacy_stopped AND t.restore_verified AND t.free_account=NEW.account
 AND NEW.observed_at<=clock_timestamp() AND clock_timestamp()<NEW.effective_expiry
 AND clock_timestamp()<a.prepare_at AND a.prepare_at<n.grant_expires
 AND n.grant_expires<=least(NEW.effective_expiry,a.deadline)
 ) THEN RAISE check_violation USING MESSAGE='daily regrant binding denied'; END IF;
 IF NEW.predecessor_mode='marked_quarantined' THEN
 SELECT encode(sha256(convert_to(to_jsonb(m)::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.marked_retirement_v2 m
 JOIN publication_f6.marked_retirement_valid_v2 v USING(target,due)
 WHERE (m.target,m.due)=(NEW.target,NEW.old_due);
 ELSE
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(c),to_jsonb(p))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.vk_identity_confirmed c
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND c.content_status='exact_ref_match' AND a.state='confirmed';
 END IF;
 IF evidence IS NULL OR evidence<>NEW.proof_digest THEN
 RAISE check_violation USING MESSAGE='daily regrant predecessor proof denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_daily_regrant_guard BEFORE INSERT OR UPDATE OR DELETE
 ON publication_f6.stock_daily_regrant_v2 FOR EACH ROW EXECUTE FUNCTION publication_f6.stock_daily_regrant_guard_v2();
CREATE TRIGGER stock_daily_regrant_no_truncate BEFORE TRUNCATE
 ON publication_f6.stock_daily_regrant_v2 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.stock_daily_regrant_guard_v2();
REVOKE ALL ON publication_f6.stock_daily_regrant_v2 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.stock_daily_regrant_guard_v2() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
 REVOKE ALL ON publication_f6.stock_daily_regrant_v2 FROM catruler_queue_worker;
 GRANT SELECT ON publication_f6.stock_daily_regrant_v2 TO catruler_queue_worker;
 END IF;
END $$;
-- END STOCK DAILY REGRANT V2
CREATE FUNCTION publication_f6.stock_continuation_cross_version_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 PERFORM 1 FROM publication_f6.stock_allowance WHERE
 (provider,account,pool,utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF EXISTS (SELECT FROM publication_f6.stock_daily_regrant_v2 d WHERE d.target=NEW.target
 AND (d.old_due=NEW.old_due OR d.new_due=NEW.new_due)) THEN
 RAISE check_violation USING MESSAGE='cross version successor denied'; END IF;
 RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION publication_f6.stock_continuation_cross_version_guard() FROM PUBLIC;
CREATE TRIGGER stock_continuation_aaa_cross_version BEFORE INSERT
 ON publication_f6.stock_allowance_continuation FOR EACH ROW
 EXECUTE FUNCTION publication_f6.stock_continuation_cross_version_guard();

-- BEGIN STOCK READY TRANSFER V1
-- Owner-only, single-use publication recovery. No provider authority is created.
ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check,
 ADD CONSTRAINT retired_control_reason_check CHECK (reason IN
 ('pre_dispatch_unstarted','prepublication_generation_unresolved','missed_ready_transfer_v1'));

CREATE FUNCTION publication_f6.ready_transfer_source_proof_v1(p_target text,p_due timestamptz)
RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
 SELECT jsonb_build_array(
   to_jsonb(a)-'frames'-'caption',
   (SELECT jsonb_agg(encode(sha256(f),'hex') ORDER BY n) FROM unnest(a.frames) WITH ORDINALITY u(f,n)),encode(sha256(convert_to(a.caption,'UTF8')),'hex'),
   to_jsonb(s),to_jsonb(p),to_jsonb(i),to_jsonb(e),to_jsonb(x),
   (SELECT jsonb_agg(jsonb_build_array(to_jsonb(g)-'payload',encode(sha256(g.payload),'hex')) ORDER BY g.ordinal)
      FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due)),
   (SELECT jsonb_agg(to_jsonb(d) ORDER BY d.ordinal,d.attempt_no)
      FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(a.target,a.due)),
   (SELECT jsonb_agg(to_jsonb(v) ORDER BY v.seq)
      FROM publication_f6.event v WHERE (v.target,v.due)=(a.target,a.due)))
 FROM publication_f6.appointment a JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p ON (p.target,p.due,p.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.vk_identity_policy i ON (i.target,i.due,i.plan_hash,i.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash,e.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_audit x ON (x.target,x.due,x.plan_hash,x.occurrence,x.epoch,x.prepare_at,x.deadline)=(e.target,e.due,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline)
 WHERE (a.target,a.due)=(p_target,p_due)
$$;

-- Admission only. No latest/clock-dependent condition is used for durable retirement.
CREATE VIEW publication_f6.ready_transfer_candidate_v1 AS
 SELECT a.target,a.due,s.plan_hash,s.occurrence,
 publication_f6.ready_transfer_source_proof_v1(a.target,a.due) AS source_proof
 FROM publication_f6.appointment a JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p ON (p.target,p.due,p.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.vk_identity_policy i ON (i.target,i.due,i.plan_hash,i.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash,e.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_audit x ON (x.target,x.due,x.plan_hash,x.occurrence,x.epoch,x.prepare_at,x.deadline)=(e.target,e.due,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.target t ON t.name=a.target
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE a.state='missed' AND x.result='missed' AND arm.enabled
 AND (a.prepare_at,a.deadline)=(e.prepare_at,e.deadline) AND a.epoch=e.epoch AND a.epoch=t.epoch AND a.wall_group_id=t.wall_group_id
 AND t.free_account=s.account AND t.armed AND t.legacy_stopped AND t.restore_verified AND NOT t.bridge_fixture
 AND (s.source_tree,s.installed_oci)=(i.source_tree,i.installed_oci)
 AND a.owner=s.claim AND s.run IS NOT NULL AND NOT s.held
 AND a.prepare_started AND a.prep_attempts=1 AND NOT a.dispatch_started
 AND a.lease_until IS NULL AND x.observed_at>=a.deadline AND clock_timestamp()>=a.deadline
 AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.bridge_refs IS NULL
 AND a.post_id IS NULL AND a.accepted_at IS NULL AND a.frames_erased_at IS NULL
 AND a.caption IS NOT NULL AND cardinality(a.frames)=4
 AND octet_length(convert_to(a.caption,'UTF8'))+(SELECT sum(octet_length(f)) FROM unnest(a.frames) f)<=4194304
 AND NOT EXISTS (SELECT FROM publication_f6.appointment later WHERE later.target=a.target AND later.due>a.due)
 AND NOT EXISTS (SELECT FROM publication_f6.fixture_item z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_run z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle z WHERE (z.target,z.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed z WHERE (z.target,z.due)=(a.target,a.due))
 AND (SELECT array_agg(v.kind ORDER BY v.seq) FROM publication_f6.event v
      WHERE (v.target,v.due)=(a.target,a.due))=
      ARRAY['scheduled','preparing','prepare_started','ready','missed']::text[]
 AND EXISTS (SELECT FROM publication_f6.event v WHERE (v.target,v.due,v.kind,v.at)=(a.target,a.due,'missed',x.observed_at))
 AND (SELECT count(*) FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due))=5
 AND (SELECT count(*) FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(a.target,a.due) AND d.fate='winner')=5
 AND (SELECT count(DISTINCT d.pixel_hash) FROM publication_f6.stock_attempt d
      WHERE (d.target,d.due)=(a.target,a.due) AND d.fate='winner' AND d.ordinal>0)=4
 AND NOT EXISTS (
 SELECT FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due)
 AND (g.status<>'ready' OR g.payload_erased_at IS NOT NULL OR g.reserved_owner IS DISTINCT FROM a.owner
 OR (g.account,g.utc_day) IS DISTINCT FROM (s.account,s.utc_day)
 OR g.payload_hash IS DISTINCT FROM encode(sha256(g.payload),'hex')
 OR g.payload IS DISTINCT FROM CASE WHEN g.ordinal=0 THEN convert_to(a.caption,'UTF8') ELSE a.frames[g.ordinal] END
 OR NOT EXISTS (SELECT FROM publication_f6.stock_attempt d
 WHERE (d.target,d.due,d.ordinal)=(g.target,g.due,g.ordinal) AND d.fate='winner'
 AND d.bytes_hash=g.payload_hash AND (g.ordinal>0 OR d.pixel_hash IS NULL))))
 AND NOT EXISTS (
 SELECT FROM publication_f6.stock_attempt d JOIN publication_f6.generation_item g USING(target,due,ordinal)
 WHERE (d.target,d.due)=(a.target,a.due)
 AND ((d.claim,d.run,d.epoch,d.recipe,d.route,d.utc_day,d.units) IS DISTINCT FROM
      (s.claim,s.run,a.epoch,g.recipe_hash,g.route,s.utc_day,s.units)
 OR d.seed IS DISTINCT FROM g.seed OR d.fate NOT IN ('definitive','winner')
 OR d.wire_at IS NULL OR d.finished_at IS NULL OR d.finished_at<d.wire_at
 OR d.reserved_at<a.prepare_at OR d.reserved_at>=a.deadline
 OR d.charge<>CASE WHEN d.ordinal=0 THEN root.caption_cost ELSE root.image_cost END));

CREATE TABLE publication_f6.stock_ready_transfer_v1 (
 operation_id uuid PRIMARY KEY CHECK(operation_id<>'00000000-0000-0000-0000-000000000000'),
 input_digest text NOT NULL UNIQUE CHECK(input_digest ~ '^[0-9a-f]{64}$'),
 target text NOT NULL, old_due timestamptz NOT NULL, new_due timestamptz NOT NULL,
 old_plan text NOT NULL, old_occurrence uuid NOT NULL UNIQUE,
 new_plan text NOT NULL UNIQUE CHECK(new_plan ~ '^[0-9a-f]{64}$'), new_occurrence uuid NOT NULL UNIQUE,
 new_prepare timestamptz NOT NULL, new_deadline timestamptz NOT NULL, new_predecessor timestamptz,
 epoch integer NOT NULL CHECK(epoch>0), group_id bigint NOT NULL CHECK(group_id>0),
 new_source text NOT NULL, new_tree text NOT NULL, new_image text NOT NULL, policy_version integer NOT NULL,
 source_proof jsonb NOT NULL, retirement_binding jsonb NOT NULL,
 root_binding jsonb NOT NULL, opening_spent bigint NOT NULL CHECK(opening_spent>=0),
 caption_hash text NOT NULL CHECK(caption_hash ~ '^[0-9a-f]{64}$'),
 frame_hashes text[] NOT NULL CHECK(cardinality(frame_hashes)=4 AND array_lower(frame_hashes,1)=1 AND array_position(frame_hashes,NULL) IS NULL),
 pixel_hashes text[] NOT NULL CHECK(cardinality(pixel_hashes)=4 AND array_lower(pixel_hashes,1)=1 AND array_position(pixel_hashes,NULL) IS NULL),
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(target,old_due), UNIQUE(target,new_due),
 FOREIGN KEY(target,old_due) REFERENCES publication_f6.stock_scope,
 FOREIGN KEY(target,old_due) REFERENCES publication_f6.retired_control,
 FOREIGN KEY(target,new_due) REFERENCES publication_f6.appointment DEFERRABLE INITIALLY DEFERRED,
 CHECK(old_due<new_due AND new_prepare=new_due-interval '1320 seconds' AND new_due<new_deadline
       AND old_occurrence<>new_occurrence AND old_plan<>new_plan)
);

CREATE VIEW publication_f6.ready_transfer_retired_valid_v1 AS
 SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
 FROM publication_f6.stock_ready_transfer_v1 q
 JOIN publication_f6.retired_control r ON (r.target,r.due,r.plan_hash,r.occurrence)=(q.target,q.old_due,q.old_plan,q.old_occurrence)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(r.target,r.due,r.plan_hash)
 WHERE r.reason='missed_ready_transfer_v1' AND NOT arm.enabled
 AND to_jsonb(r)=q.retirement_binding
 AND ( SELECT jsonb_build_array(
   to_jsonb(a)-'frames'-'caption',
   (SELECT jsonb_agg(encode(sha256(f),'hex') ORDER BY n) FROM unnest(a.frames) WITH ORDINALITY u(f,n)),encode(sha256(convert_to(a.caption,'UTF8')),'hex'),
   to_jsonb(s),to_jsonb(p),to_jsonb(i),to_jsonb(e),to_jsonb(x),
   (SELECT jsonb_agg(jsonb_build_array(to_jsonb(g)-'payload',encode(sha256(g.payload),'hex')) ORDER BY g.ordinal)
      FROM publication_f6.generation_item g WHERE (g.target,g.due)=(a.target,a.due)),
   (SELECT jsonb_agg(to_jsonb(d) ORDER BY d.ordinal,d.attempt_no)
      FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(a.target,a.due)),
   (SELECT jsonb_agg(to_jsonb(v) ORDER BY v.seq)
      FROM publication_f6.event v WHERE (v.target,v.due)=(a.target,a.due)))
 FROM publication_f6.appointment a JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p ON (p.target,p.due,p.plan_hash)=(s.target,s.due,s.plan_hash)
 JOIN publication_f6.vk_identity_policy i ON (i.target,i.due,i.plan_hash,i.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash,e.occurrence)=(s.target,s.due,s.plan_hash,s.occurrence)
 JOIN publication_f6.expiry_audit x ON (x.target,x.due,x.plan_hash,x.occurrence,x.epoch,x.prepare_at,x.deadline)=(e.target,e.due,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline)
 WHERE (a.target,a.due)=(q.target,q.old_due))=q.source_proof
 AND EXISTS (SELECT FROM publication_f6.stock_scope s
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE (s.target,s.due)=(q.target,q.old_due) AND root.spent>=q.opening_spent AND (to_jsonb(root)-'spent'-'denied')=(q.root_binding-'spent'-'denied'))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_run z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle z WHERE (z.target,z.due)=(q.target,q.old_due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed z WHERE (z.target,z.due)=(q.target,q.old_due))
;

-- Preserve the prior three branches byte-for-byte, append the new family.
CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.retire_control_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='missed'
      AND r.retired_at>=safe.deadline AND r.reason='pre_dispatch_unstarted'
    UNION ALL
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.generation_quarantine_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='prep_unknown'
      AND r.retired_at>=greatest(safe.deadline,safe.lease_until)
      AND r.reason='prepublication_generation_unresolved'
    UNION ALL
    SELECT m.target,m.due,m.plan_hash,m.occurrence,m.retired_at
    FROM publication_f6.marked_retirement_valid_v2 m
    WHERE NOT EXISTS (SELECT FROM publication_f6.generation_quarantine_candidate g
                      WHERE (g.target,g.due)=(m.target,m.due))
    UNION ALL SELECT target,due,plan_hash,occurrence,retired_at
    FROM publication_f6.ready_transfer_retired_valid_v1;

CREATE VIEW publication_f6.ready_transfer_valid_v1 AS
 SELECT q.target,q.new_due AS due,q.new_plan AS plan_hash,q.new_occurrence AS occurrence,
 q.operation_id,q.input_digest,q.epoch,q.group_id,q.new_source AS source_sha,
 q.new_tree AS source_tree,q.new_image AS installed_oci,q.policy_version,
 q.new_prepare AS prepare_at,q.new_deadline AS deadline,q.new_predecessor AS predecessor,
 q.caption_hash,q.frame_hashes,q.pixel_hashes,q.old_due,q.old_plan,q.old_occurrence
 FROM publication_f6.stock_ready_transfer_v1 q
 JOIN publication_f6.ready_transfer_retired_valid_v1 r ON (r.target,r.due)=(q.target,q.old_due)
 JOIN publication_f6.appointment a ON (a.target,a.due)=(q.target,q.new_due)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(q.target,q.new_due,q.new_plan)
 JOIN publication_f6.expiry_scope e ON (e.target,e.due,e.plan_hash,e.occurrence,e.epoch,e.prepare_at,e.deadline)=
  (q.target,q.new_due,q.new_plan,q.new_occurrence,q.epoch,q.new_prepare,q.new_deadline)
 JOIN publication_f6.stock_plan p ON (p.target,p.due,p.plan_hash)=(q.target,q.new_due,q.new_plan)
 JOIN publication_f6.vk_identity_policy i ON (i.target,i.due,i.plan_hash,i.occurrence,i.policy_version,i.source_sha,i.source_tree,i.installed_oci)=
  (q.target,q.new_due,q.new_plan,q.new_occurrence,q.policy_version,q.new_source,q.new_tree,q.new_image)
 JOIN publication_f6.photo_retention_hold h ON (h.target,h.due,h.occurrence,h.reason)=(q.target,q.new_due,q.new_occurrence,'incident')
 WHERE (a.prepare_at,a.deadline,a.epoch,a.wall_group_id)=(q.new_prepare,q.new_deadline,q.epoch,q.group_id)
 AND a.predecessor IS NOT DISTINCT FROM q.new_predecessor
 AND encode(sha256(convert_to(a.caption,'UTF8')),'hex')=q.caption_hash
 AND a.frame_hashes=q.frame_hashes AND a.frames_erased_at IS NULL
 AND (SELECT array_agg(encode(sha256(f),'hex') ORDER BY n) FROM unnest(a.frames) WITH ORDINALITY AS u(f,n))=q.frame_hashes
 AND NOT EXISTS (SELECT FROM publication_f6.stock_scope s WHERE (s.target,s.due)=(q.target,q.new_due))
 AND NOT EXISTS (SELECT FROM publication_f6.generation_item g WHERE (g.target,g.due)=(q.target,q.new_due))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(q.target,q.new_due))
 AND EXISTS (SELECT FROM publication_f6.event v WHERE (v.target,v.due,v.kind,v.at)=(q.target,q.new_due,'ready',q.recorded_at));

CREATE FUNCTION publication_f6.ready_transfer_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE root publication_f6.stock_allowance%ROWTYPE; src publication_f6.appointment%ROWTYPE;
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
 RAISE check_violation USING MESSAGE='ready transfer immutable owner receipt'; END IF;
 SELECT x.* INTO STRICT root FROM publication_f6.stock_allowance x
 JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
 WHERE (s.target,s.due)=(NEW.target,NEW.old_due) FOR UPDATE OF x;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 SELECT * INTO STRICT src FROM publication_f6.appointment
 WHERE (target,due)=(NEW.target,NEW.old_due) FOR UPDATE;
 PERFORM 1 FROM publication_f6.runtime_arm WHERE (target,due)=(NEW.target,NEW.old_due) FOR UPDATE;
 IF NEW.root_binding<>to_jsonb(root) OR NEW.opening_spent<>root.spent
 OR root.spent<>(SELECT coalesce(sum(d.charge),0) FROM publication_f6.stock_attempt d
 JOIN publication_f6.stock_scope s USING(target,due)
 WHERE (s.provider,s.account,s.pool,s.utc_day)=(root.provider,root.account,root.pool,root.utc_day))
 OR src.lease_until IS NOT NULL OR clock_timestamp()<src.deadline OR clock_timestamp()>=NEW.new_prepare
 OR (src.epoch,src.wall_group_id) IS DISTINCT FROM (NEW.epoch,NEW.group_id)
 OR NEW.caption_hash IS DISTINCT FROM encode(sha256(convert_to(src.caption,'UTF8')),'hex')
 OR NEW.frame_hashes IS DISTINCT FROM src.frame_hashes
 OR NEW.pixel_hashes IS DISTINCT FROM (SELECT array_agg(d.pixel_hash ORDER BY d.ordinal)
 FROM publication_f6.stock_attempt d WHERE (d.target,d.due)=(NEW.target,NEW.old_due) AND d.ordinal>0 AND d.fate='winner')
 OR (SELECT count(DISTINCT h) FROM unnest(NEW.pixel_hashes) h)<>4
 OR NOT EXISTS (SELECT FROM publication_f6.ready_transfer_candidate_v1 c
 WHERE (c.target,c.due,c.plan_hash,c.occurrence,c.source_proof)=
 (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.source_proof))
 OR NOT EXISTS (SELECT FROM publication_f6.retired_control r
 WHERE (r.target,r.due,r.plan_hash,r.occurrence,r.reason)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,'missed_ready_transfer_v1')
 AND to_jsonb(r)=NEW.retirement_binding AND r.retired_at>=greatest(src.deadline,src.lease_until))
 OR EXISTS (SELECT FROM publication_f6.appointment a WHERE (a.target,a.due)=(NEW.target,NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_scope s WHERE (s.target,s.due)=(NEW.target,NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_ready_transfer_v1 q WHERE q.target=NEW.target
 AND (q.new_due=NEW.old_due OR q.old_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_allowance_continuation c WHERE c.target=NEW.target
 AND (c.old_due IN (NEW.old_due,NEW.new_due) OR c.new_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_daily_regrant_v2 c WHERE c.target=NEW.target
 AND (c.old_due IN (NEW.old_due,NEW.new_due) OR c.new_due=NEW.new_due))
 THEN RAISE check_violation USING MESSAGE='ready transfer source admission denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ready_transfer_guard BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.stock_ready_transfer_v1
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_guard_v1();
CREATE TRIGGER ready_transfer_no_truncate BEFORE TRUNCATE ON publication_f6.stock_ready_transfer_v1
 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.ready_transfer_guard_v1();

CREATE FUNCTION publication_f6.is_ready_transfer_key_v1(p_target text,p_due timestamptz)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
 SELECT EXISTS (SELECT FROM publication_f6.stock_ready_transfer_v1 WHERE (target,new_due)=(p_target,p_due))
$$;
-- Keep ordinary stock_seal_guard_v1's implementation untouched. Disjoint routes.
DROP TRIGGER stock_check_ordered_seal ON publication_f6.appointment;
CREATE TRIGGER stock_check_ordered_seal BEFORE UPDATE OF state ON publication_f6.appointment
 FOR EACH ROW WHEN (NOT publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due))
 EXECUTE FUNCTION publication_f6.stock_seal_guard_v1();
CREATE FUNCTION publication_f6.ready_transfer_seal_guard_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF OLD.state IS DISTINCT FROM NEW.state AND NEW.state='ready' THEN
 IF session_user<>pg_get_userbyid((SELECT relowner FROM pg_class WHERE oid=TG_RELID))
 OR OLD.state<>'pending' OR OLD.owner IS NOT NULL OR OLD.prep_attempts<>0
 OR OLD.prepare_started OR OLD.dispatch_started OR OLD.lease_until IS NOT NULL
 OR (to_jsonb(OLD)-ARRAY['state','epoch','wall_group_id','caption','frames','frame_hashes'])
 IS DISTINCT FROM (to_jsonb(NEW)-ARRAY['state','epoch','wall_group_id','caption','frames','frame_hashes'])
 OR NOT EXISTS (
 SELECT FROM publication_f6.stock_ready_transfer_v1 q
 JOIN publication_f6.appointment src ON (src.target,src.due)=(q.target,q.old_due)
 JOIN publication_f6.ready_transfer_retired_valid_v1 r ON (r.target,r.due)=(q.target,q.old_due)
 WHERE (q.target,q.new_due)=(NEW.target,NEW.due)
 AND (NEW.epoch,NEW.wall_group_id)=(q.epoch,q.group_id)
 AND (NEW.caption,NEW.frames,NEW.frame_hashes)=(src.caption,src.frames,src.frame_hashes)
 AND q.caption_hash=encode(sha256(convert_to(NEW.caption,'UTF8')),'hex')
 AND q.frame_hashes=NEW.frame_hashes AND clock_timestamp()<q.new_prepare
 AND (NEW.prepare_at,NEW.deadline)=(q.new_prepare,q.new_deadline)
 AND NEW.predecessor IS NOT DISTINCT FROM q.new_predecessor
 AND EXISTS (SELECT FROM publication_f6.runtime_arm a WHERE (a.target,a.due,a.plan_hash)=(q.target,q.new_due,q.new_plan) AND a.enabled)
 AND EXISTS (SELECT FROM publication_f6.photo_retention_hold h WHERE (h.target,h.due,h.occurrence,h.reason)=(q.target,q.new_due,q.new_occurrence,'incident'))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_scope z WHERE (z.target,z.due)=(q.target,q.new_due))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt z WHERE (z.target,z.due)=(q.target,q.new_due))
 AND NOT EXISTS (SELECT FROM publication_f6.generation_item z WHERE (z.target,z.due)=(q.target,q.new_due)))
 THEN RAISE check_violation USING MESSAGE='ready transfer exact owner seal denied'; END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_check_transfer_seal BEFORE UPDATE OF state ON publication_f6.appointment
 FOR EACH ROW WHEN (publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due))
 EXECUTE FUNCTION publication_f6.ready_transfer_seal_guard_v1();

CREATE FUNCTION publication_f6.ready_transfer_complete_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE q publication_f6.stock_ready_transfer_v1%ROWTYPE;
BEGIN
 IF TG_TABLE_NAME='retired_control' THEN
 IF NEW.reason<>'missed_ready_transfer_v1' THEN RETURN NULL; END IF;
 SELECT * INTO q FROM publication_f6.stock_ready_transfer_v1 WHERE (target,old_due)=(NEW.target,NEW.due);
 ELSE q=NEW; END IF;
 IF q.operation_id IS NULL OR NOT EXISTS (
 SELECT FROM publication_f6.ready_transfer_valid_v1 v
 JOIN publication_f6.appointment a ON (a.target,a.due)=(v.target,v.due)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(v.target,v.due,v.plan_hash)
 JOIN publication_f6.stock_scope s ON (s.target,s.due)=(q.target,q.old_due)
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE v.operation_id=q.operation_id AND arm.enabled AND a.state='ready'
 AND NOT a.prepare_started AND NOT a.dispatch_started AND a.prep_attempts=0 AND a.owner IS NULL
 AND a.lease_until IS NULL AND a.accepted_at IS NULL AND a.post_id IS NULL
 AND to_jsonb(root)=q.root_binding
 AND publication_f6.ready_transfer_source_proof_v1(q.target,q.old_due)=q.source_proof
 AND (SELECT array_agg(e.kind ORDER BY e.seq) FROM publication_f6.event e
      WHERE (e.target,e.due)=(q.target,q.new_due))=ARRAY['scheduled','ready']::text[]
 ) THEN RAISE check_violation USING MESSAGE='ready transfer incomplete transaction'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ready_transfer_complete AFTER INSERT ON publication_f6.stock_ready_transfer_v1
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_complete_v1();
CREATE CONSTRAINT TRIGGER ready_transfer_retirement_complete AFTER INSERT ON publication_f6.retired_control
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_complete_v1();

CREATE FUNCTION publication_f6.ready_transfer_no_generation_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due) THEN
 RAISE check_violation USING MESSAGE='ready transfer cannot generate'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER generation_no_ready_transfer BEFORE INSERT ON publication_f6.generation_item
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_no_generation_v1();

CREATE TRIGGER attempt_no_ready_transfer BEFORE INSERT ON publication_f6.stock_attempt
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_no_generation_v1();

CREATE OR REPLACE FUNCTION publication_f6.stock_scope_new_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due) OR NOT EXISTS (
   SELECT FROM publication_f6.appointment a
   JOIN publication_f6.runtime_arm r USING(target,due)
   JOIN publication_f6.expiry_scope e USING(target,due)
   JOIN publication_f6.vk_identity_policy i USING(target,due)
   WHERE (a.target,a.due)=(NEW.target,NEW.due)
     AND a.prepare_at=a.due-interval '1320 seconds' AND clock_timestamp()<a.prepare_at
     AND a.state='pending' AND a.prep_attempts=0 AND a.owner IS NULL
     AND r.enabled AND r.plan_hash=NEW.plan_hash AND e.plan_hash=NEW.plan_hash
     AND e.occurrence=NEW.occurrence AND i.plan_hash=NEW.plan_hash
     AND i.occurrence=NEW.occurrence AND i.source_tree=NEW.source_tree
     AND i.installed_oci=NEW.installed_oci
 ) OR NEW.claim IS NOT NULL OR NEW.run IS NOT NULL OR NEW.held THEN
   RAISE check_violation USING MESSAGE='stock scope requires a fresh exact armed plan';
 END IF;
 RETURN NEW;
END $$;
CREATE FUNCTION publication_f6.ready_transfer_no_alternate_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 PERFORM 1 FROM publication_f6.stock_allowance WHERE
 (provider,account,pool,utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF EXISTS (SELECT FROM publication_f6.stock_ready_transfer_v1 q WHERE q.target=NEW.target
 AND (q.old_due IN (NEW.old_due,NEW.new_due) OR q.new_due IN (NEW.old_due,NEW.new_due))) THEN
 RAISE check_violation USING MESSAGE='ready transfer alternate successor denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER continuation_aaa_no_ready_transfer BEFORE INSERT ON publication_f6.stock_allowance_continuation
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_no_alternate_v1();
CREATE TRIGGER daily_aaa_no_ready_transfer BEFORE INSERT ON publication_f6.stock_daily_regrant_v2
 FOR EACH ROW EXECUTE FUNCTION publication_f6.ready_transfer_no_alternate_v1();
REVOKE ALL ON publication_f6.stock_ready_transfer_v1,publication_f6.ready_transfer_candidate_v1,
 publication_f6.ready_transfer_retired_valid_v1,publication_f6.ready_transfer_valid_v1 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.ready_transfer_source_proof_v1(text,timestamptz),
 publication_f6.is_ready_transfer_key_v1(text,timestamptz),publication_f6.ready_transfer_guard_v1(),
 publication_f6.ready_transfer_seal_guard_v1(),publication_f6.ready_transfer_complete_v1(),
 publication_f6.ready_transfer_no_generation_v1(),publication_f6.ready_transfer_no_alternate_v1() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
 REVOKE ALL ON publication_f6.stock_ready_transfer_v1,publication_f6.ready_transfer_candidate_v1,
 publication_f6.ready_transfer_retired_valid_v1,publication_f6.ready_transfer_valid_v1 FROM catruler_queue_worker;
 GRANT SELECT ON publication_f6.ready_transfer_valid_v1 TO catruler_queue_worker;
 GRANT EXECUTE ON FUNCTION publication_f6.is_ready_transfer_key_v1(text,timestamptz) TO catruler_queue_worker;
 END IF;
END $$;
-- F15: material admission flag is earned by the exact new worker claim, never by stalled READY or generic prep.
CREATE FUNCTION publication_f6.ready_transfer_claim_guard_v1() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF NEW.prepare_started IS DISTINCT FROM OLD.prepare_started AND NOT (
   session_user='catruler_queue_worker' AND NOT OLD.prepare_started AND NEW.prepare_started
   AND OLD.state='ready' AND NEW.state='uploading' AND OLD.owner IS NULL AND NEW.owner IS NOT NULL
   AND OLD.lease_until IS NULL AND NEW.lease_until>clock_timestamp() AND NEW.lease_until<=NEW.deadline
   AND clock_timestamp()>=NEW.due AND clock_timestamp()<NEW.deadline
   AND (to_jsonb(NEW)-ARRAY['state','owner','lease_until','prepare_started'])=
       (to_jsonb(OLD)-ARRAY['state','owner','lease_until','prepare_started'])
   AND EXISTS(SELECT FROM publication_f6.ready_transfer_valid_v1 v
              WHERE (v.target,v.due,v.epoch,v.group_id)=(OLD.target,OLD.due,OLD.epoch,OLD.wall_group_id))
 ) THEN RAISE check_violation USING MESSAGE='ready transfer claim admission denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_ready_transfer_claim_guard BEFORE UPDATE OF prepare_started ON publication_f6.appointment
 FOR EACH ROW WHEN (publication_f6.is_ready_transfer_key_v1(NEW.target,NEW.due))
 EXECUTE FUNCTION publication_f6.ready_transfer_claim_guard_v1();
REVOKE ALL ON FUNCTION publication_f6.ready_transfer_claim_guard_v1() FROM PUBLIC;
-- END STOCK READY TRANSFER V1

-- BEGIN ACCEPTED INCIDENT ARCHIVE V1
-- Retire only an already accepted, externally observed nonexact READY transfer.
-- This is not confirmation, reconciliation, or permission to replay the post.
ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check,
 ADD CONSTRAINT retired_control_reason_check CHECK (reason IN
 ('pre_dispatch_unstarted','prepublication_generation_unresolved','missed_ready_transfer_v1','accepted_identity_mismatch_v1'));

-- Canonicalize all timestamp-bearing receipts, including legacy READY proofs,
-- at the database evaluation boundary instead of trusting the caller TimeZone.
CREATE FUNCTION publication_f6.accepted_incident_candidate_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,group_id bigint,
 post_id bigint,accepted_at timestamptz,deadline timestamptz,lease_until timestamptz,
 caption_hash text,wall_reserved_at timestamptz,wall_finished_at timestamptz,
 expected_refs bigint[],source_digest text)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT v.target,v.due,v.plan_hash,v.occurrence,v.group_id,a.post_id,a.accepted_at,
 a.deadline,a.lease_until,run.caption_hash,wall.reserved_at AS wall_reserved_at,
 wall.finished_at AS wall_finished_at,items.refs AS expected_refs,
 encode(sha256(convert_to(jsonb_build_array(to_jsonb(a)-'frames'-'caption',to_jsonb(v),
 to_jsonb(arm)-'enabled',to_jsonb(run),to_jsonb(wall),to_jsonb(obs),to_jsonb(start),to_jsonb(term),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(w) ORDER BY w.stage,w.ordinal,w.seq) FROM publication_f6.vk_intent w WHERE (w.target,w.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)))::text,'UTF8')),'hex') AS source_digest
 FROM publication_f6.ready_transfer_valid_v1 v
 JOIN publication_f6.appointment a USING(target,due)
 JOIN publication_f6.runtime_arm arm ON (arm.target,arm.due,arm.plan_hash)=(v.target,v.due,v.plan_hash)
 JOIN publication_f6.vk_run run ON (run.target,run.due,run.owner,run.epoch,run.group_id,run.caption_hash)=(a.target,a.due,a.owner,a.epoch,a.wall_group_id,v.caption_hash)
 JOIN publication_f6.vk_intent wall ON (wall.target,wall.due,wall.attempt,wall.owner,wall.epoch,wall.stage,wall.ordinal,wall.seq)=(run.target,run.due,run.attempt,run.owner,run.epoch,'wall',0,1)
 JOIN publication_f6.vk_identity_observation obs ON (obs.target,obs.due,obs.plan_hash,obs.occurrence,obs.known_post,obs.attempt,obs.owner,obs.epoch,obs.group_id,obs.caption_sha)=(v.target,v.due,v.plan_hash,v.occurrence,a.post_id,run.attempt,run.owner,run.epoch,run.group_id,run.caption_hash)
 JOIN publication_f6.vk_identity_read_lifecycle start ON (start.target,start.due,start.phase,start.invocation,start.slot,start.known_post,start.plan_hash,start.occurrence)=(obs.target,obs.due,'START',obs.invocation,obs.slot,obs.known_post,obs.plan_hash,obs.occurrence)
 JOIN publication_f6.vk_identity_read_lifecycle term ON (term.target,term.due,term.phase,term.invocation,term.slot,term.known_post,term.plan_hash,term.occurrence)=(obs.target,obs.due,'TERMINAL',obs.invocation,obs.slot,obs.known_post,obs.plan_hash,obs.occurrence)
 CROSS JOIN LATERAL (SELECT array_agg(t.ref ORDER BY t.ordinal,t.n) refs,sha256(string_agg(int8send(t.ref),''::bytea ORDER BY t.ordinal,t.n)) digest FROM (SELECT i.ordinal,n,CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END ref FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n WHERE (i.target,i.due)=(a.target,a.due) AND i.saved AND i.frame_hash=a.frame_hashes[i.ordinal]) t) items
 WHERE a.state='accepted' AND a.prepare_started AND a.prep_attempts=0 AND a.dispatch_started AND a.owner IS NOT NULL AND a.lease_until=run.lease_until
 AND a.post_id IS NOT NULL AND a.accepted_at IS NOT NULL AND a.predecessor IS NULL
 AND wall.outcome='ok' AND wall.wire_started IS TRUE AND wall.post_id=a.post_id AND wall.finished_at=a.accepted_at AND wall.reserved_at>=a.due AND wall.finished_at<a.deadline
 AND obs.slot=1 AND obs.publication_status='unverified' AND obs.content_status='unverified' AND obs.reason='unverified_read' AND obs.proof_bits=15 AND obs.observed_refs IS NULL AND obs.provider_post_date IS NULL
 AND obs.expected_ref_digest=items.digest
 AND coalesce(array_ndims(items.refs)=1 AND array_lower(items.refs,1)=1 AND cardinality(items.refs)=8
   AND array_position(items.refs,NULL) IS NULL
   AND NOT EXISTS (SELECT 1 FROM generate_series(1,7,2) i WHERE items.refs[i]=0 OR items.refs[i]='-9223372036854775808'::bigint OR items.refs[i+1]<=0)
   AND (SELECT count(DISTINCT (items.refs[i],items.refs[i+1])) FROM generate_series(1,7,2) i)=4,false)
 AND start.status='started' AND term.status='recorded_unverified' AND term.at=obs.observed_at
 AND (SELECT count(*) FROM publication_f6.vk_identity_observation o WHERE (o.target,o.due)=(a.target,a.due))=1
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed c WHERE (c.target,c.due)=(a.target,a.due))
 AND (SELECT count(*) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due))=4
 AND (SELECT count(*) FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND i.stage='save' AND i.outcome='ok' AND i.wire_started IS TRUE)=4
 AND (SELECT count(*) FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND i.stage='wall')=1
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND (i.finished_at IS NULL OR i.wire_started IS DISTINCT FROM true OR i.outcome NOT IN ('ok','retryable_temp')))
 AND (SELECT array_agg(e.kind ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))=ARRAY['scheduled','ready','uploading','intent','transport_started','accepted']::text[]
$$;
CREATE VIEW publication_f6.accepted_incident_candidate_v1 AS
 SELECT * FROM publication_f6.accepted_incident_candidate_rows_v1();

CREATE TABLE publication_f6.accepted_incident_v1 (
 target text NOT NULL,due timestamptz NOT NULL,plan_hash text NOT NULL,occurrence uuid NOT NULL UNIQUE,
 operation_id uuid NOT NULL UNIQUE CHECK(operation_id<>'00000000-0000-0000-0000-000000000000'),
 group_id bigint NOT NULL CHECK(group_id>0),post_id bigint NOT NULL CHECK(post_id>0),
 accepted_at timestamptz NOT NULL,caption_hash text NOT NULL CHECK(caption_hash ~ '^[0-9a-f]{64}$'),
 source_digest text NOT NULL CHECK(source_digest ~ '^[0-9a-f]{64}$'),
 expected_refs bigint[] NOT NULL CHECK(publication_f6.vk_identity_refs_valid(expected_refs)),
 observed_refs bigint[] NOT NULL CHECK(publication_f6.vk_identity_refs_valid(observed_refs)),
 provider_post_date bigint NOT NULL CHECK(provider_post_date>0),
 forensic_evidence_sha text NOT NULL CHECK(forensic_evidence_sha ~ '^[0-9a-f]{64}$'),
 retirement_binding jsonb NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(target,due), FOREIGN KEY(target,due) REFERENCES publication_f6.retired_control,
 CHECK(expected_refs<>observed_refs)
);

CREATE FUNCTION publication_f6.accepted_incident_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
 RAISE check_violation USING MESSAGE='accepted incident immutable owner receipt'; END IF;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 PERFORM 1 FROM publication_f6.appointment WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 PERFORM 1 FROM publication_f6.runtime_arm WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 IF NOT EXISTS (SELECT FROM publication_f6.accepted_incident_candidate_v1 c
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence,c.group_id,c.post_id,c.accepted_at,c.caption_hash,c.source_digest,c.expected_refs)=
 (NEW.target,NEW.due,NEW.plan_hash,NEW.occurrence,NEW.group_id,NEW.post_id,NEW.accepted_at,NEW.caption_hash,NEW.source_digest,NEW.expected_refs)
 AND arm.enabled AND r.reason='accepted_identity_mismatch_v1' AND NEW.retirement_binding=to_jsonb(r)
 AND clock_timestamp()>=greatest(c.deadline,c.lease_until) AND r.retired_at>=greatest(c.deadline,c.lease_until)
 AND NEW.provider_post_date BETWEEN floor(extract(epoch FROM c.wall_reserved_at)) AND ceil(extract(epoch FROM c.wall_finished_at))
 AND NOT EXISTS (SELECT FROM publication_f6.appointment later WHERE later.target=c.target AND later.due>c.due))
 THEN RAISE check_violation USING MESSAGE='accepted incident exact retirement proof denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER accepted_incident_guard BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.accepted_incident_v1
 FOR EACH ROW EXECUTE FUNCTION publication_f6.accepted_incident_guard_v1();
CREATE TRIGGER accepted_incident_no_truncate BEFORE TRUNCATE ON publication_f6.accepted_incident_v1
 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.accepted_incident_guard_v1();

CREATE FUNCTION publication_f6.accepted_incident_valid_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,retired_at timestamptz)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
 FROM publication_f6.accepted_incident_v1 i
 JOIN publication_f6.accepted_incident_candidate_v1 c USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 WHERE NOT arm.enabled AND r.reason='accepted_identity_mismatch_v1' AND i.retirement_binding=to_jsonb(r)
 AND (i.group_id,i.post_id,i.accepted_at,i.caption_hash,i.source_digest,i.expected_refs)=(c.group_id,c.post_id,c.accepted_at,c.caption_hash,c.source_digest,c.expected_refs)
 AND r.retired_at>=greatest(c.deadline,c.lease_until) AND i.provider_post_date BETWEEN floor(extract(epoch FROM c.wall_reserved_at)) AND ceil(extract(epoch FROM c.wall_finished_at))
$$;
CREATE VIEW publication_f6.accepted_incident_valid_v1 AS
 SELECT * FROM publication_f6.accepted_incident_valid_rows_v1();

CREATE FUNCTION publication_f6.accepted_incident_complete_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
BEGIN
 IF TG_TABLE_NAME='retired_control' THEN
   IF NEW.reason<>'accepted_identity_mismatch_v1' THEN RETURN NULL; END IF;
 END IF;
 IF NOT EXISTS (SELECT FROM publication_f6.accepted_incident_valid_v1 v WHERE (v.target,v.due)=(NEW.target,NEW.due)) THEN
 RAISE check_violation USING MESSAGE='accepted incident incomplete owner retirement'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER accepted_incident_complete AFTER INSERT ON publication_f6.accepted_incident_v1 DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION publication_f6.accepted_incident_complete_v1();
CREATE CONSTRAINT TRIGGER accepted_incident_retirement_complete AFTER INSERT ON publication_f6.retired_control DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION publication_f6.accepted_incident_complete_v1();
REVOKE ALL ON publication_f6.accepted_incident_v1,publication_f6.accepted_incident_candidate_v1,publication_f6.accepted_incident_valid_v1 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.accepted_incident_guard_v1(),publication_f6.accepted_incident_complete_v1(),
 publication_f6.accepted_incident_candidate_rows_v1(),publication_f6.accepted_incident_valid_rows_v1() FROM PUBLIC;
-- Existing validated branches preserved, append disjoint owner archive.
-- The worker/expiry roles already have SELECT on this exact five-column
-- history projection. Its fixed, argument-free definer does not expose any
-- private receipt columns or admit mutations; UTC also normalizes the legacy
-- branches when called by a non-UTC session.
CREATE FUNCTION publication_f6.accepted_incident_retired_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,retired_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.retire_control_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='missed'
      AND r.retired_at>=safe.deadline AND r.reason='pre_dispatch_unstarted'
    UNION ALL
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.generation_quarantine_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='prep_unknown'
      AND r.retired_at>=greatest(safe.deadline,safe.lease_until)
      AND r.reason='prepublication_generation_unresolved'
    UNION ALL
    SELECT m.target,m.due,m.plan_hash,m.occurrence,m.retired_at
    FROM publication_f6.marked_retirement_valid_v2 m
    WHERE NOT EXISTS (SELECT FROM publication_f6.generation_quarantine_candidate g
                      WHERE (g.target,g.due)=(m.target,m.due))
    UNION ALL SELECT target,due,plan_hash,occurrence,retired_at
    FROM publication_f6.ready_transfer_retired_valid_v1
    UNION ALL SELECT target,due,plan_hash,occurrence,retired_at FROM publication_f6.accepted_incident_valid_v1
$$;
REVOKE ALL ON FUNCTION publication_f6.accepted_incident_retired_rows_v1() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
  GRANT EXECUTE ON FUNCTION publication_f6.accepted_incident_retired_rows_v1() TO catruler_queue_worker;
 END IF;
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_expiry_owner') THEN
  GRANT EXECUTE ON FUNCTION publication_f6.accepted_incident_retired_rows_v1() TO catruler_expiry_owner;
 END IF;
END $$;
CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS
 SELECT * FROM publication_f6.accepted_incident_retired_rows_v1();
-- END ACCEPTED INCIDENT ARCHIVE V1

-- BEGIN STOCK UNSTARTED REGRANT V3
-- Preserve the existing daily root, old receipts, and role boundaries.
ALTER TABLE publication_f6.stock_daily_regrant_v2
 DROP CONSTRAINT stock_daily_regrant_v2_predecessor_mode_check,
 ADD CONSTRAINT stock_daily_regrant_v2_predecessor_mode_check
 CHECK (predecessor_mode IN ('marked_quarantined','confirmed_exact','unstarted_exact'));
CREATE OR REPLACE FUNCTION publication_f6.stock_daily_regrant_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE root publication_f6.stock_allowance%ROWTYPE; evidence text;
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='daily regrant is immutable';
 END IF;
 SELECT * INTO STRICT root FROM publication_f6.stock_allowance x
 WHERE (x.provider,x.account,x.pool,x.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF root.denied OR root.allocation_digest<>NEW.base_digest
 OR (root.units,root.caption_cost,root.image_cost) IS DISTINCT FROM (NEW.units,NEW.caption_cost,NEW.image_cost)
 OR root.spent<>NEW.opening_spent OR NEW.absolute_ceiling>root.balance
 OR root.spent<>(SELECT coalesce(sum(a.charge),0) FROM publication_f6.stock_attempt a
 JOIN publication_f6.stock_scope s USING(target,due)
 WHERE (s.provider,s.account,s.pool,s.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day))
 OR EXISTS (SELECT FROM publication_f6.stock_allowance_continuation c WHERE c.target=NEW.target AND (c.old_due=NEW.old_due OR c.new_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_scope s WHERE s.target=NEW.target AND s.due>NEW.old_due AND s.due<>NEW.new_due)
 OR NOT EXISTS (
 SELECT FROM publication_f6.stock_scope o JOIN publication_f6.stock_scope n USING(provider,account,pool,utc_day)
 JOIN publication_f6.appointment a ON (a.target,a.due)=(n.target,n.due)
 JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(n.target,n.due,n.plan_hash)
 JOIN publication_f6.target t ON t.name=n.target
 WHERE (o.provider,o.account,o.pool,o.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day)
 AND (o.target,o.due,o.plan_hash,o.occurrence,o.source_tree,o.installed_oci,o.profile,o.units)=
 (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.old_tree,NEW.old_image,NEW.old_profile,NEW.units)
 AND (n.target,n.due,n.plan_hash,n.occurrence,n.source_tree,n.installed_oci,n.profile,n.units,n.allocation_digest,n.grant_digest)=
 (NEW.target,NEW.new_due,NEW.new_plan,NEW.new_occurrence,NEW.new_tree,NEW.new_image,NEW.new_profile,NEW.units,NEW.regrant_digest,NEW.grant_digest)
 AND n.claim IS NULL AND n.run IS NULL AND NOT n.held AND NOT o.held
 AND a.state='pending' AND a.owner IS NULL AND NOT a.prepare_started AND NOT a.dispatch_started AND r.enabled
 AND t.armed AND t.legacy_stopped AND t.restore_verified AND t.free_account=NEW.account
 AND NEW.observed_at<=clock_timestamp() AND clock_timestamp()<NEW.effective_expiry
 AND clock_timestamp()<a.prepare_at AND a.prepare_at<n.grant_expires
 AND n.grant_expires<=least(NEW.effective_expiry,a.deadline)
 ) THEN RAISE check_violation USING MESSAGE='daily regrant binding denied'; END IF;
 IF NEW.predecessor_mode='marked_quarantined' THEN
 SELECT encode(sha256(convert_to(to_jsonb(m)::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.marked_retirement_v2 m
 JOIN publication_f6.marked_retirement_valid_v2 v USING(target,due)
 WHERE (m.target,m.due)=(NEW.target,NEW.old_due);
 ELSIF NEW.predecessor_mode='unstarted_exact' THEN
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(r),to_jsonb(s))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.retired_control r
 JOIN publication_f6.retired_control_valid v USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.retire_control_candidate a USING(target,due)
 JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
 WHERE (r.target,r.due,r.plan_hash,r.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND r.reason='pre_dispatch_unstarted' AND a.state='missed'
 AND r.retired_at>=a.deadline AND a.deadline<=NEW.observed_at AND s.grant_expires<=NEW.observed_at
 AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_probe x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(s.target,s.due));
 ELSE
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(c),to_jsonb(p))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.vk_identity_confirmed c
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND c.content_status='exact_ref_match' AND a.state='confirmed';
 END IF;
 IF evidence IS NULL OR evidence<>NEW.proof_digest THEN
 RAISE check_violation USING MESSAGE='daily regrant predecessor proof denied'; END IF;
 RETURN NEW;
END $$;
-- END STOCK UNSTARTED REGRANT V3
-- BEGIN STOCK PREWALL CLOSED ARCHIVE V4
-- Exact closed prewall terminal, not permission to replay any prior upload.
ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check,
 ADD CONSTRAINT retired_control_reason_check CHECK (reason IN
 ('pre_dispatch_unstarted','prepublication_generation_unresolved','missed_ready_transfer_v1','accepted_identity_mismatch_v1','prewall_closed_v1'));

CREATE FUNCTION publication_f6.prewall_archive_candidate_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,deadline timestamptz,lease_until timestamptz,grant_expires timestamptz,source_digest text)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT a.target,a.due,s.plan_hash,s.occurrence,a.deadline,a.lease_until,s.grant_expires,
 encode(sha256(convert_to(jsonb_build_array(
 to_jsonb(a)-'frames'-'caption',to_jsonb(s),to_jsonb(p),to_jsonb(ident),to_jsonb(arm)-'enabled',to_jsonb(run),
 (SELECT jsonb_agg(to_jsonb(i)-'payload' ORDER BY i.ordinal) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal,i.attempt_no) FROM publication_f6.stock_attempt i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.probe_no) FROM publication_f6.stock_probe i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.stage,i.ordinal,i.seq) FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))
 )::text,'UTF8')),'hex')
 FROM publication_f6.appointment a
 JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy ident USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.vk_run run ON (run.target,run.due,run.owner,run.epoch,run.group_id,run.lease_until)=(a.target,a.due,a.owner,a.epoch,a.wall_group_id,a.lease_until)
 WHERE a.state='upload_unknown' AND a.prepare_started AND a.prep_attempts=1
 AND NOT a.dispatch_started AND a.post_id IS NULL AND a.accepted_at IS NULL
 AND a.caption IS NOT NULL AND a.frames IS NOT NULL AND a.frame_hashes IS NOT NULL
 AND run.caption_hash=encode(sha256(convert_to(a.caption,'UTF8')),'hex')
 AND s.claim IS NOT NULL AND s.run IS NOT NULL AND NOT s.held
 AND a.lease_until<=a.deadline AND s.grant_expires<=a.deadline
 AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due))=5
 AND NOT EXISTS (SELECT FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)
   AND (i.status<>'ready' OR i.payload_hash IS DISTINCT FROM CASE WHEN i.ordinal=0 THEN run.caption_hash ELSE a.frame_hashes[i.ordinal] END))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt i WHERE (i.target,i.due)=(a.target,a.due) AND i.finished_at IS NULL)
 AND (SELECT count(*) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due))=4
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due) AND i.frame_hash IS DISTINCT FROM a.frame_hashes[i.ordinal])
 AND EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND i.outcome='unknown')
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due)
  AND (i.stage NOT IN ('temp','save') OR i.finished_at IS NULL OR i.post_id IS NOT NULL OR (i.attempt,i.owner,i.epoch)<>(run.attempt,run.owner,run.epoch)
   OR i.reserved_at<a.due OR i.finished_at>a.deadline))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed i WHERE (i.target,i.due)=(a.target,a.due))
 AND (SELECT e.kind FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) ORDER BY e.seq DESC LIMIT 1)='upload_unknown'
$$;
CREATE VIEW publication_f6.prewall_archive_candidate_v1 AS SELECT * FROM publication_f6.prewall_archive_candidate_rows_v1();

CREATE TABLE publication_f6.prewall_archive_receipt_v1 (
 target text NOT NULL,due timestamptz NOT NULL,plan_hash text NOT NULL,occurrence uuid NOT NULL UNIQUE,
 operation_id uuid NOT NULL UNIQUE CHECK(operation_id<>'00000000-0000-0000-0000-000000000000'),
 source_digest text NOT NULL CHECK(source_digest ~ '^[0-9a-f]{64}$'),
 observed_at timestamptz NOT NULL,
 retirement_binding jsonb NOT NULL,
 PRIMARY KEY(target,due), FOREIGN KEY(target,due) REFERENCES publication_f6.retired_control
);
CREATE FUNCTION publication_f6.prewall_archive_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
 RAISE check_violation USING MESSAGE='prewall archive immutable owner receipt'; END IF;
 PERFORM 1 FROM publication_f6.stock_allowance root JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
 WHERE (s.target,s.due)=(NEW.target,NEW.due) FOR UPDATE OF root;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 PERFORM 1 FROM publication_f6.stock_scope WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 PERFORM 1 FROM publication_f6.appointment WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 PERFORM 1 FROM publication_f6.runtime_arm WHERE (target,due)=(NEW.target,NEW.due) FOR UPDATE;
 IF NOT EXISTS (SELECT FROM publication_f6.prewall_archive_candidate_v1 c
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence,c.source_digest)=(NEW.target,NEW.due,NEW.plan_hash,NEW.occurrence,NEW.source_digest)
 AND arm.enabled AND r.reason='prewall_closed_v1' AND NEW.retirement_binding=to_jsonb(r)
 AND NEW.observed_at>=greatest(c.deadline,c.lease_until,c.grant_expires) AND NEW.observed_at<=clock_timestamp()
 AND r.retired_at>=greatest(c.deadline,c.lease_until,c.grant_expires)
 AND NOT EXISTS (SELECT FROM publication_f6.appointment later WHERE later.target=c.target AND later.due>c.due))
 THEN RAISE check_violation USING MESSAGE='prewall archive exact terminal denied'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER prewall_archive_guard BEFORE INSERT OR UPDATE OR DELETE ON publication_f6.prewall_archive_receipt_v1
 FOR EACH ROW EXECUTE FUNCTION publication_f6.prewall_archive_guard_v1();
CREATE TRIGGER prewall_archive_no_truncate BEFORE TRUNCATE ON publication_f6.prewall_archive_receipt_v1
 FOR EACH STATEMENT EXECUTE FUNCTION publication_f6.prewall_archive_guard_v1();

CREATE FUNCTION publication_f6.prewall_archive_valid_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,retired_at timestamptz)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
 FROM publication_f6.prewall_archive_receipt_v1 i
 JOIN publication_f6.prewall_archive_candidate_v1 c USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.retired_control r USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 WHERE NOT arm.enabled AND r.reason='prewall_closed_v1' AND i.retirement_binding=to_jsonb(r)
 AND i.source_digest=c.source_digest
 AND i.observed_at>=greatest(c.deadline,c.lease_until,c.grant_expires)
 AND r.retired_at>=greatest(c.deadline,c.lease_until,c.grant_expires)
$$;
CREATE VIEW publication_f6.prewall_archive_valid_v1 AS SELECT * FROM publication_f6.prewall_archive_valid_rows_v1();
CREATE FUNCTION publication_f6.prewall_archive_complete_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
BEGIN
 IF TG_TABLE_NAME='retired_control' THEN
  IF NEW.reason<>'prewall_closed_v1' THEN RETURN NULL; END IF;
 END IF;
 IF NOT EXISTS (SELECT FROM publication_f6.prewall_archive_valid_v1 v WHERE (v.target,v.due)=(NEW.target,NEW.due)) THEN
 RAISE check_violation USING MESSAGE='prewall archive incomplete owner receipt'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER prewall_archive_complete AFTER INSERT ON publication_f6.prewall_archive_receipt_v1 DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION publication_f6.prewall_archive_complete_v1();
CREATE CONSTRAINT TRIGGER prewall_archive_retirement_complete AFTER INSERT ON publication_f6.retired_control DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION publication_f6.prewall_archive_complete_v1();
CREATE FUNCTION publication_f6.prewall_archive_retired_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,retired_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT * FROM publication_f6.accepted_incident_retired_rows_v1()
 UNION ALL SELECT * FROM publication_f6.prewall_archive_valid_v1
$$;
REVOKE ALL ON publication_f6.prewall_archive_receipt_v1,publication_f6.prewall_archive_candidate_v1,publication_f6.prewall_archive_valid_v1 FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.prewall_archive_candidate_rows_v1(),publication_f6.prewall_archive_guard_v1(),
 publication_f6.prewall_archive_valid_rows_v1(),publication_f6.prewall_archive_complete_v1(),publication_f6.prewall_archive_retired_rows_v1() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
  GRANT EXECUTE ON FUNCTION publication_f6.prewall_archive_retired_rows_v1() TO catruler_queue_worker;
 END IF;
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_expiry_owner') THEN
  GRANT EXECUTE ON FUNCTION publication_f6.prewall_archive_retired_rows_v1() TO catruler_expiry_owner;
 END IF;
END $$;
CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS SELECT * FROM publication_f6.prewall_archive_retired_rows_v1();

ALTER TABLE publication_f6.stock_daily_regrant_v2
 DROP CONSTRAINT stock_daily_regrant_v2_predecessor_mode_check,
 ADD CONSTRAINT stock_daily_regrant_v2_predecessor_mode_check
 CHECK (predecessor_mode IN ('marked_quarantined','confirmed_exact','unstarted_exact','prewall_closed'));
CREATE OR REPLACE FUNCTION publication_f6.stock_daily_regrant_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
DECLARE root publication_f6.stock_allowance%ROWTYPE; evidence text;
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='daily regrant is immutable';
 END IF;
 SELECT * INTO STRICT root FROM publication_f6.stock_allowance x
 WHERE (x.provider,x.account,x.pool,x.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF root.denied OR root.allocation_digest<>NEW.base_digest
 OR (root.units,root.caption_cost,root.image_cost) IS DISTINCT FROM (NEW.units,NEW.caption_cost,NEW.image_cost)
 OR root.spent<>NEW.opening_spent OR NEW.absolute_ceiling>root.balance
 OR root.spent<>(SELECT coalesce(sum(a.charge),0) FROM publication_f6.stock_attempt a
 JOIN publication_f6.stock_scope s USING(target,due)
 WHERE (s.provider,s.account,s.pool,s.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day))
 OR EXISTS (SELECT FROM publication_f6.stock_allowance_continuation c WHERE c.target=NEW.target AND (c.old_due=NEW.old_due OR c.new_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_scope s WHERE s.target=NEW.target AND s.due>NEW.old_due AND s.due<>NEW.new_due)
 OR NOT EXISTS (
 SELECT FROM publication_f6.stock_scope o JOIN publication_f6.stock_scope n USING(provider,account,pool,utc_day)
 JOIN publication_f6.appointment a ON (a.target,a.due)=(n.target,n.due)
 JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(n.target,n.due,n.plan_hash)
 JOIN publication_f6.target t ON t.name=n.target
 WHERE (o.provider,o.account,o.pool,o.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day)
 AND (o.target,o.due,o.plan_hash,o.occurrence,o.source_tree,o.installed_oci,o.profile,o.units)=
 (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.old_tree,NEW.old_image,NEW.old_profile,NEW.units)
 AND (n.target,n.due,n.plan_hash,n.occurrence,n.source_tree,n.installed_oci,n.profile,n.units,n.allocation_digest,n.grant_digest)=
 (NEW.target,NEW.new_due,NEW.new_plan,NEW.new_occurrence,NEW.new_tree,NEW.new_image,NEW.new_profile,NEW.units,NEW.regrant_digest,NEW.grant_digest)
 AND n.claim IS NULL AND n.run IS NULL AND NOT n.held AND NOT o.held
 AND a.state='pending' AND a.owner IS NULL AND NOT a.prepare_started AND NOT a.dispatch_started AND r.enabled
 AND t.armed AND t.legacy_stopped AND t.restore_verified AND t.free_account=NEW.account
 AND NEW.observed_at<=clock_timestamp() AND clock_timestamp()<NEW.effective_expiry
 AND clock_timestamp()<a.prepare_at AND a.prepare_at<n.grant_expires
 AND n.grant_expires<=least(NEW.effective_expiry,a.deadline)
 ) THEN RAISE check_violation USING MESSAGE='daily regrant binding denied'; END IF;
 IF NEW.predecessor_mode='marked_quarantined' THEN
 SELECT encode(sha256(convert_to(to_jsonb(m)::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.marked_retirement_v2 m
 JOIN publication_f6.marked_retirement_valid_v2 v USING(target,due)
 WHERE (m.target,m.due)=(NEW.target,NEW.old_due);
 ELSIF NEW.predecessor_mode='unstarted_exact' THEN
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(r),to_jsonb(s))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.retired_control r
 JOIN publication_f6.retired_control_valid v USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.retire_control_candidate a USING(target,due)
 JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
 WHERE (r.target,r.due,r.plan_hash,r.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND r.reason='pre_dispatch_unstarted' AND a.state='missed'
 AND r.retired_at>=a.deadline AND a.deadline<=NEW.observed_at AND s.grant_expires<=NEW.observed_at
 AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_probe x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(s.target,s.due));
 ELSIF NEW.predecessor_mode='prewall_closed' THEN
 SELECT encode(sha256(convert_to(to_jsonb(i)::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.prewall_archive_receipt_v1 i
 JOIN publication_f6.prewall_archive_valid_v1 v USING(target,due,plan_hash,occurrence)
 WHERE (i.target,i.due,i.plan_hash,i.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND v.retired_at<=clock_timestamp() AND i.observed_at<=NEW.observed_at;
 ELSE
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(c),to_jsonb(p))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.vk_identity_confirmed c
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND c.content_status='exact_ref_match' AND a.state='confirmed';
 END IF;
 IF evidence IS NULL OR evidence<>NEW.proof_digest THEN
 RAISE check_violation USING MESSAGE='daily regrant predecessor proof denied'; END IF;
 RETURN NEW;
END $$;
-- END STOCK PREWALL CLOSED ARCHIVE V4

-- BEGIN CLOSED PREPARATION ARCHIVE V5
CREATE OR REPLACE FUNCTION publication_f6.prewall_archive_candidate_rows_v1()
RETURNS TABLE(target text,due timestamptz,plan_hash text,occurrence uuid,deadline timestamptz,lease_until timestamptz,grant_expires timestamptz,source_digest text)
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp SET timezone='UTC' AS $$
 SELECT a.target,a.due,s.plan_hash,s.occurrence,a.deadline,a.lease_until,s.grant_expires,
 encode(sha256(convert_to(jsonb_build_array(
 to_jsonb(a)-'frames'-'caption',to_jsonb(s),to_jsonb(p),to_jsonb(ident),to_jsonb(arm)-'enabled',to_jsonb(run),
 (SELECT jsonb_agg(to_jsonb(i)-'payload' ORDER BY i.ordinal) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal,i.attempt_no) FROM publication_f6.stock_attempt i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.probe_no) FROM publication_f6.stock_probe i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.stage,i.ordinal,i.seq) FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))
 )::text,'UTF8')),'hex')
 FROM publication_f6.appointment a
 JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy ident USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.vk_run run ON (run.target,run.due,run.owner,run.epoch,run.group_id,run.lease_until)=(a.target,a.due,a.owner,a.epoch,a.wall_group_id,a.lease_until)
 WHERE a.state='upload_unknown' AND a.prepare_started AND a.prep_attempts=1
 AND NOT a.dispatch_started AND a.post_id IS NULL AND a.accepted_at IS NULL
 AND a.caption IS NOT NULL AND a.frames IS NOT NULL AND a.frame_hashes IS NOT NULL
 AND run.caption_hash=encode(sha256(convert_to(a.caption,'UTF8')),'hex')
 AND s.claim IS NOT NULL AND s.run IS NOT NULL AND NOT s.held
 AND a.lease_until<=a.deadline AND s.grant_expires<=a.deadline
 AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due))=5
 AND NOT EXISTS (SELECT FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)
   AND (i.status<>'ready' OR i.payload_hash IS DISTINCT FROM CASE WHEN i.ordinal=0 THEN run.caption_hash ELSE a.frame_hashes[i.ordinal] END))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt i WHERE (i.target,i.due)=(a.target,a.due) AND i.finished_at IS NULL)
 AND (SELECT count(*) FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due))=4
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due) AND i.frame_hash IS DISTINCT FROM a.frame_hashes[i.ordinal])
 AND EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due) AND i.outcome='unknown')
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due)
  AND (i.stage NOT IN ('temp','save') OR i.finished_at IS NULL OR i.post_id IS NOT NULL OR (i.attempt,i.owner,i.epoch)<>(run.attempt,run.owner,run.epoch)
   OR i.reserved_at<a.due OR i.finished_at>a.deadline))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed i WHERE (i.target,i.due)=(a.target,a.due))
 AND (SELECT e.kind FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) ORDER BY e.seq DESC LIMIT 1)='upload_unknown'
 UNION ALL
 SELECT a.target,a.due,s.plan_hash,s.occurrence,a.deadline,a.lease_until,s.grant_expires,
 encode(sha256(convert_to(jsonb_build_array(
 'closed_preparation_v1',to_jsonb(a)-'frames'-'caption',to_jsonb(s),to_jsonb(p),to_jsonb(ident),to_jsonb(arm)-'enabled',
 (SELECT jsonb_agg(to_jsonb(i)-'payload' ORDER BY i.ordinal) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal,i.attempt_no) FROM publication_f6.stock_attempt i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.probe_no) FROM publication_f6.stock_probe i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.ordinal,i.claim_owner) FROM publication_f6.generation_diagnostic i WHERE (i.target,i.due)=(a.target,a.due)),
 (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.seq) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due))
 )::text,'UTF8')),'hex')
 FROM publication_f6.appointment a
 JOIN publication_f6.stock_scope s USING(target,due)
 JOIN publication_f6.stock_plan p USING(target,due,plan_hash)
 JOIN publication_f6.vk_identity_policy ident USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.runtime_arm arm USING(target,due,plan_hash)
 JOIN publication_f6.stock_allowance root ON (root.provider,root.account,root.pool,root.utc_day)=(s.provider,s.account,s.pool,s.utc_day)
 WHERE a.state IN ('preparing','prep_unknown') AND a.prep_attempts BETWEEN 1 AND 2
 AND NOT a.dispatch_started AND a.post_id IS NULL AND a.accepted_at IS NULL
 AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
 AND a.owner IS NOT NULL AND a.epoch IS NOT NULL AND a.wall_group_id IS NOT NULL
 AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL AND a.bridge_refs IS NULL
 AND (ident.source_tree,ident.installed_oci)=(s.source_tree,s.installed_oci)
 AND s.claim=a.owner AND NOT s.held
 AND ((a.prepare_started AND s.run IS NOT NULL) OR (NOT a.prepare_started AND s.run IS NULL AND a.state='preparing'))
 AND a.lease_until<=a.deadline AND s.grant_expires<=a.deadline
 AND NOT EXISTS (SELECT FROM publication_f6.appointment later WHERE later.target=a.target AND later.predecessor=a.due)
 AND (SELECT count(*) FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due))=CASE WHEN a.prepare_started THEN 5 ELSE 0 END
 AND NOT EXISTS (
   SELECT FROM publication_f6.stock_attempt d JOIN publication_f6.generation_item i USING(target,due,ordinal)
   WHERE (d.target,d.due)=(a.target,a.due)
   AND (d.claim<>a.owner OR d.run<>s.run OR d.epoch<>a.epoch OR d.recipe<>i.recipe_hash OR d.route<>i.route
     OR d.seed IS DISTINCT FROM i.seed OR d.utc_day<>s.utc_day OR d.units<>s.units
     OR d.charge<>CASE WHEN d.ordinal=0 THEN root.caption_cost ELSE root.image_cost END
     OR d.reserved_at<a.prepare_at OR d.reserved_at>=least(a.deadline,a.lease_until)
     OR d.wire_at IS NULL OR d.finished_at IS NULL OR d.finished_at>a.deadline
     OR d.fate NOT IN ('unknown','definitive','winner','pool_denied')))
 AND NOT EXISTS (
   SELECT FROM publication_f6.generation_item i WHERE (i.target,i.due)=(a.target,a.due)
   AND NOT COALESCE((i.account=s.account AND i.payload_erased_at IS NULL
   AND ((i.status='planned' AND i.utc_day IS NULL AND i.reserved_owner IS NULL AND i.reserved_at IS NULL
     AND i.payload IS NULL AND i.payload_hash IS NULL
     AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt d WHERE (d.target,d.due,d.ordinal)=(i.target,i.due,i.ordinal)))
   OR (i.status IN ('reserved','ready') AND i.utc_day=s.utc_day AND i.reserved_owner=a.owner AND i.reserved_at>=a.prepare_at
     AND i.reserved_at<least(a.deadline,a.lease_until)
     AND EXISTS (SELECT FROM publication_f6.stock_attempt d
       WHERE (d.target,d.due,d.ordinal)=(i.target,i.due,i.ordinal)
       AND d.attempt_no=(SELECT max(x.attempt_no) FROM publication_f6.stock_attempt x
         WHERE (x.target,x.due,x.ordinal)=(i.target,i.due,i.ordinal))
       AND ((i.status='reserved' AND i.payload IS NULL AND i.payload_hash IS NULL AND d.fate IN ('unknown','definitive','pool_denied'))
        OR (i.status='ready' AND i.payload IS NOT NULL AND d.fate='winner' AND d.bytes_hash=i.payload_hash
         AND i.payload_hash=encode(sha256(i.payload),'hex'))))))),false))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_probe i WHERE (i.target,i.due)=(a.target,a.due)
   AND (i.claim<>s.claim OR i.finished_at IS NULL OR i.finished_at>a.deadline))
 AND NOT EXISTS (SELECT FROM publication_f6.fixture_item i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_run i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_item i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_intent i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle i WHERE (i.target,i.due)=(a.target,a.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_confirmed i WHERE (i.target,i.due)=(a.target,a.due))
 AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
 AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='preparing')=a.prep_attempts
 AND (SELECT count(*) FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prepare_started') BETWEEN CASE WHEN a.prepare_started THEN 1 ELSE 0 END AND CASE WHEN a.prepare_started THEN a.prep_attempts ELSE 0 END
 AND NOT EXISTS (SELECT FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
   AND e.kind NOT IN ('scheduled','preparing','prepare_started','prep_unknown'))
 AND (SELECT e.kind FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due) ORDER BY e.seq DESC LIMIT 1)
   =CASE WHEN a.state='prep_unknown' THEN 'prep_unknown' WHEN a.prepare_started THEN 'prepare_started' ELSE 'preparing' END
$$;
-- END CLOSED PREPARATION ARCHIVE V5
