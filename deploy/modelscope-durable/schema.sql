-- Additive, empty-by-default experiment schema. No grants or jobs provisioned.
CREATE SCHEMA modelscope_durable;
REVOKE ALL ON SCHEMA modelscope_durable FROM PUBLIC;

-- Account-wide allowance is separate from the exact per-model allowance.
CREATE TABLE modelscope_durable.account_budget (
    account text NOT NULL,
    window_id text NOT NULL,
    starts_at timestamptz NOT NULL,
    ends_at timestamptz NOT NULL,
    capacity integer NOT NULL CHECK (capacity > 0),
    held integer NOT NULL DEFAULT 0 CHECK (held >= 0 AND held <= capacity),
    PRIMARY KEY (account, window_id),
    CHECK (starts_at < ends_at)
);

CREATE TABLE modelscope_durable.budget (
    account text NOT NULL,
    model text NOT NULL,
    window_id text NOT NULL,
    starts_at timestamptz NOT NULL,
    ends_at timestamptz NOT NULL,
    capacity integer NOT NULL CHECK (capacity > 0),
    held integer NOT NULL DEFAULT 0 CHECK (held >= 0 AND held <= capacity),
    PRIMARY KEY (account, model, window_id),
    FOREIGN KEY (account, window_id) REFERENCES modelscope_durable.account_budget(account, window_id),
    CHECK (starts_at < ends_at)
);

CREATE TABLE modelscope_durable.assignment (
    operation uuid NOT NULL,
    item smallint NOT NULL CHECK (item BETWEEN 0 AND 1023),
    account text NOT NULL,
    model text NOT NULL,
    action text NOT NULL CHECK (action = 'image_generation'),
    payload_sha text NOT NULL CHECK (payload_sha ~ '^[0-9a-f]{64}$'),
    audience text NOT NULL CHECK (audience = 'private'),
    owner uuid NOT NULL,
    epoch integer NOT NULL CHECK (epoch > 0),
    deadline timestamptz NOT NULL,
    window_id text NOT NULL,
    egress_approved boolean NOT NULL CHECK (egress_approved),
    PRIMARY KEY (operation, item),
    FOREIGN KEY (account, model, window_id)
        REFERENCES modelscope_durable.budget(account, model, window_id)
);

CREATE TABLE modelscope_durable.job (
    operation uuid NOT NULL,
    item smallint NOT NULL,
    ticket uuid NOT NULL UNIQUE,
    state text NOT NULL CHECK (state IN ('reserved', 'dispatching', 'accepted')),
    task_id text CHECK (task_id ~ '^[A-Za-z0-9_-]{1,200}$'),
    account text NOT NULL,
    PRIMARY KEY (operation, item),
    FOREIGN KEY (operation, item) REFERENCES modelscope_durable.assignment(operation, item),
    UNIQUE (account, task_id),
    CHECK ((state = 'accepted') = (task_id IS NOT NULL))
);

CREATE FUNCTION modelscope_durable.deny_assignment_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'sealed ModelScope assignment cannot be changed';
END;
$$;

CREATE TRIGGER assignment_sealed
BEFORE UPDATE OR DELETE ON modelscope_durable.assignment
FOR EACH ROW EXECUTE FUNCTION modelscope_durable.deny_assignment_mutation();

CREATE FUNCTION modelscope_durable.check_job_transition() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF (OLD.operation, OLD.item, OLD.ticket, OLD.account)
                = (NEW.operation, NEW.item, NEW.ticket, NEW.account)
            AND ((OLD.state = 'reserved' AND NEW.state = 'dispatching')
                OR (OLD.state = 'dispatching' AND NEW.state = 'accepted')) THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'ModelScope job cannot be reopened';
END;
$$;

CREATE TRIGGER job_monotonic
BEFORE UPDATE OR DELETE ON modelscope_durable.job
FOR EACH ROW EXECUTE FUNCTION modelscope_durable.check_job_transition();

CREATE FUNCTION modelscope_durable.check_hold_increment() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF (OLD.account, OLD.model, OLD.window_id, OLD.starts_at, OLD.ends_at, OLD.capacity)
                = (NEW.account, NEW.model, NEW.window_id, NEW.starts_at, NEW.ends_at, NEW.capacity)
            AND NEW.held = OLD.held + 1 THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'ModelScope holds cannot be released or rebound';
END;
$$;

CREATE TRIGGER holds_monotonic
BEFORE UPDATE OR DELETE ON modelscope_durable.budget
FOR EACH ROW EXECUTE FUNCTION modelscope_durable.check_hold_increment();

CREATE FUNCTION modelscope_durable.check_account_hold_increment() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF (OLD.account, OLD.window_id, OLD.starts_at, OLD.ends_at, OLD.capacity)
                = (NEW.account, NEW.window_id, NEW.starts_at, NEW.ends_at, NEW.capacity)
            AND NEW.held = OLD.held + 1 THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'ModelScope account holds cannot be released or rebound';
END;
$$;

CREATE TRIGGER account_holds_monotonic
BEFORE UPDATE OR DELETE ON modelscope_durable.account_budget
FOR EACH ROW EXECUTE FUNCTION modelscope_durable.check_account_hold_increment();
