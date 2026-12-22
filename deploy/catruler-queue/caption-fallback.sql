-- Additive, after generation-quarantine.sql. Run as the queue schema owner.
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';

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
COMMIT;
