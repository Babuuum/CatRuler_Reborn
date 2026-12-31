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
