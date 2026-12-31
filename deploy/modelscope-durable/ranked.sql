-- Optional after schema.sql; never grant by default. Existing assignments/jobs/holds stay intact.
BEGIN;
CREATE TABLE modelscope_durable.ranked_operation (
    operation uuid PRIMARY KEY,
    account text NOT NULL,
    owner uuid NOT NULL,
    epoch integer NOT NULL CHECK (epoch > 0),
    deadline timestamptz NOT NULL,
    window_id text NOT NULL,
    prompt_sha text NOT NULL CHECK (prompt_sha ~ '^[0-9a-f]{64}$'),
    FOREIGN KEY (account, window_id)
        REFERENCES modelscope_durable.account_budget(account, window_id)
);
CREATE TRIGGER ranked_operation_sealed
BEFORE UPDATE OR DELETE ON modelscope_durable.ranked_operation
FOR EACH ROW EXECUTE FUNCTION modelscope_durable.deny_assignment_mutation();

CREATE TABLE modelscope_durable.ranked_step (
    operation uuid NOT NULL REFERENCES modelscope_durable.ranked_operation(operation),
    frame smallint NOT NULL CHECK (frame BETWEEN 0 AND 3),
    rank smallint NOT NULL CHECK (rank BETWEEN 0 AND 2),
    item smallint GENERATED ALWAYS AS (frame * 3 + rank) STORED,
    state text NOT NULL CHECK (state IN ('started', 'no_wire', 'failed', 'invalid', 'duplicate', 'winner')),
    pixel_sha text CHECK (pixel_sha ~ '^[0-9a-f]{64}$'),
    artifact bytea CHECK (octet_length(artifact) BETWEEN 1 AND 16777216),
    PRIMARY KEY (operation, frame, rank),
    FOREIGN KEY (operation, item) REFERENCES modelscope_durable.assignment(operation, item),
    UNIQUE (operation, pixel_sha),
    CHECK ((state = 'winner') = (pixel_sha IS NOT NULL AND artifact IS NOT NULL)),
    CHECK ((pixel_sha IS NULL) = (artifact IS NULL))
);
CREATE UNIQUE INDEX ranked_frame_winner
    ON modelscope_durable.ranked_step(operation, frame) WHERE state='winner';

CREATE FUNCTION modelscope_durable.check_ranked_step() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, modelscope_durable AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state = 'started'
           AND (NEW.rank = 0 OR EXISTS (
               SELECT 1 FROM modelscope_durable.ranked_step p
               WHERE p.operation = NEW.operation AND p.frame = NEW.frame AND p.rank = NEW.rank - 1
                 AND p.state IN ('no_wire', 'failed', 'invalid', 'duplicate')
           )) THEN
            RETURN NEW;
        END IF;
    ELSIF TG_OP = 'UPDATE' THEN
        IF OLD.state = 'started' AND NEW.state <> 'started'
           AND (OLD.operation, OLD.frame, OLD.rank) = (NEW.operation, NEW.frame, NEW.rank) THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'ModelScope ranked transition cannot be reopened';
END;
$$;
CREATE TRIGGER ranked_step_monotonic
BEFORE INSERT OR UPDATE OR DELETE ON modelscope_durable.ranked_step
FOR EACH ROW EXECUTE FUNCTION modelscope_durable.check_ranked_step();
REVOKE ALL ON modelscope_durable.ranked_operation, modelscope_durable.ranked_step FROM PUBLIC;
REVOKE ALL ON FUNCTION modelscope_durable.check_ranked_step() FROM PUBLIC;
COMMIT;
