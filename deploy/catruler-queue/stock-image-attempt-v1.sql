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
