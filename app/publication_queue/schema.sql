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
