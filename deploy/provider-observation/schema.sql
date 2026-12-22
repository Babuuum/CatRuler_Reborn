-- Optional sidecar, no roles, grants, authoritative FKs/triggers, or deployment changes.
BEGIN;
CREATE SCHEMA provider_observation;
REVOKE ALL ON SCHEMA provider_observation FROM PUBLIC;

CREATE TABLE provider_observation.scope (
    scope_id uuid NOT NULL CHECK (scope_id <> '00000000-0000-0000-0000-000000000000'),
    epoch integer NOT NULL CHECK (epoch > 0),
    writer name NOT NULL,
    reader name NOT NULL,
    pruner name NOT NULL,
    release_sha text NOT NULL CHECK (release_sha ~ '^[0-9a-f]{40}$'),
    installed_oci text CHECK (installed_oci ~ '^sha256:[0-9a-f]{64}$'),
    allow_real boolean NOT NULL DEFAULT false CHECK (NOT allow_real OR installed_oci IS NOT NULL),
    enabled boolean NOT NULL DEFAULT false,
    max_rows integer NOT NULL CHECK (max_rows BETWEEN 1 AND 4096),
    max_sessions integer NOT NULL CHECK (max_sessions BETWEEN 1 AND 4096),
    live_rows integer NOT NULL DEFAULT 0 CHECK (live_rows BETWEEN 0 AND max_rows),
    PRIMARY KEY (scope_id, epoch),
    CHECK (writer <> reader AND writer <> pruner AND reader <> pruner)
);
CREATE TABLE provider_observation.watermark (
    scope_id uuid NOT NULL,
    epoch integer NOT NULL,
    session_id uuid NOT NULL,
    max_seq bigint NOT NULL CHECK (max_seq BETWEEN 1 AND 9007199254740991),
    PRIMARY KEY (scope_id, epoch, session_id),
    FOREIGN KEY (scope_id,epoch) REFERENCES provider_observation.scope
);
CREATE TABLE provider_observation.entry (
    scope_id uuid NOT NULL,
    epoch integer NOT NULL,
    session_id uuid NOT NULL CHECK (session_id <> '00000000-0000-0000-0000-000000000000'),
    seq bigint NOT NULL CHECK (seq BETWEEN 1 AND 9007199254740991),
    received timestamptz NOT NULL DEFAULT clock_timestamp(),
    utc_ms bigint NOT NULL CHECK (utc_ms BETWEEN 946684800000 AND 4102444799999),
    elapsed_ms bigint CHECK (elapsed_ms BETWEEN 0 AND 9007199254740991),
    operation uuid CHECK (operation <> '00000000-0000-0000-0000-000000000000'),
    occurrence uuid CHECK (occurrence <> '00000000-0000-0000-0000-000000000000'),
    attempt uuid CHECK (attempt <> '00000000-0000-0000-0000-000000000000'),
    frame smallint CHECK (frame BETWEEN 0 AND 3),
    rank smallint CHECK (rank BETWEEN 0 AND 2),
    route text NOT NULL CHECK (route IN ('modelscope_ai_ranked','modelscope_single','gigachat_pers','queue')),
    model text CHECK (model IN ('Qwen/Qwen-Image','Qwen/Qwen-Image-2.1-Turbo','Tongyi-MAI/Z-Image-Turbo',
        'ideogram-ai-community/ideogram-4-fp8','GigaChat-2','GigaChat-2-Pro','GigaChat-2-Max','GigaChat-3-Ultra')),
    stage text NOT NULL CHECK (stage IN ('operation','admission','reserve','handoff','submit','receipt',
        'poll','download','format','winner','oauth','completion')),
    signal text NOT NULL CHECK (signal IN ('started','denied','handler_entered','transport_interrupted',
        'headers_received','body_complete','parsed','durable_commit_ack','known_durable_receipt','unknown',
        'definitive_reject','proof_checked','gap')),
    mode text CHECK (mode IN ('synthetic_fixture','runtime_real','pre_wire_denied')),
    reason text CHECK (reason IN ('authority','deadline','no_wire','unresolved','invalid','duplicate','failed','conflict')),
    method text CHECK (method IN ('GET','POST')),
    http_status smallint CHECK (http_status BETWEEN 100 AND 599),
    gap_count integer CHECK (gap_count BETWEEN 1 AND 2147483647),
    release_sha text NOT NULL CHECK (release_sha ~ '^[0-9a-f]{40}$'),
    installed_oci text CHECK (installed_oci ~ '^sha256:[0-9a-f]{64}$'),
    PRIMARY KEY (scope_id, epoch, session_id, seq),
    FOREIGN KEY (scope_id,epoch) REFERENCES provider_observation.scope,
    CHECK ((frame IS NULL) = (rank IS NULL)),
    CHECK ((signal='headers_received') = (http_status IS NOT NULL)),
    CHECK (signal NOT IN ('headers_received','handler_entered') OR
        (method IS NOT NULL AND mode IS DISTINCT FROM 'pre_wire_denied')),
    CHECK ((signal='gap') = (gap_count IS NOT NULL)),
    CHECK ((signal='gap') = (operation IS NULL)),
    CHECK (signal <> 'gap' OR (
        occurrence IS NULL AND attempt IS NULL AND frame IS NULL AND rank IS NULL
        AND model IS NULL AND method IS NULL AND mode IS NULL AND http_status IS NULL
        AND elapsed_ms IS NULL AND route='queue' AND stage='operation' AND reason IS NOT DISTINCT FROM 'unresolved'
    ))
);
CREATE INDEX entry_retention ON provider_observation.entry(scope_id, epoch, received, session_id, seq);

CREATE FUNCTION provider_observation.offer(
    p_scope uuid, p_epoch integer, p_session uuid, p_seq bigint,
    p_utc bigint, p_elapsed bigint, p_operation uuid, p_occurrence uuid, p_attempt uuid,
    p_frame smallint, p_rank smallint, p_route text, p_model text, p_stage text,
    p_signal text, p_mode text, p_reason text, p_method text, p_status smallint,
    p_gap integer, p_release text, p_oci text
) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, provider_observation
AS $$
DECLARE
    cfg provider_observation.scope%ROWTYPE;
    previous provider_observation.entry%ROWTYPE;
    high bigint;
BEGIN
    SELECT * INTO cfg FROM provider_observation.scope
       WHERE (scope_id,epoch)=(p_scope,p_epoch) AND writer=session_user AND enabled
       FOR UPDATE;
    IF NOT FOUND OR cfg.release_sha IS DISTINCT FROM p_release
        OR cfg.installed_oci IS DISTINCT FROM p_oci
        OR (p_mode='runtime_real' AND NOT cfg.allow_real) THEN
        RETURN 'denied';
    END IF;
    SELECT * INTO previous FROM provider_observation.entry
       WHERE (scope_id,epoch,session_id,seq)=(p_scope,p_epoch,p_session,p_seq);
    IF FOUND THEN
        IF ROW(previous.utc_ms,previous.elapsed_ms,previous.operation,previous.occurrence,previous.attempt,
          previous.frame,previous.rank,previous.route,previous.model,previous.stage,previous.signal,previous.mode,
          previous.reason,previous.method,previous.http_status,previous.gap_count,previous.release_sha,previous.installed_oci)
            IS NOT DISTINCT FROM ROW(p_utc,p_elapsed,p_operation,p_occurrence,p_attempt,p_frame,p_rank,
                p_route,p_model,p_stage,p_signal,p_mode,p_reason,p_method,p_status,p_gap,p_release,p_oci) THEN
            RETURN 'duplicate';
        END IF;
        RETURN 'conflict';
    END IF;
    SELECT max_seq INTO high FROM provider_observation.watermark
       WHERE (scope_id,epoch,session_id)=(p_scope,p_epoch,p_session);
    IF high IS NOT NULL AND p_seq <= high THEN
        RETURN 'stale';
    END IF;
    IF cfg.live_rows >= cfg.max_rows OR
       (high IS NULL AND (SELECT count(*) FROM provider_observation.watermark
        WHERE (scope_id,epoch)=(p_scope,p_epoch)) >= cfg.max_sessions) THEN
        RETURN 'capacity';
    END IF;
    BEGIN
        INSERT INTO provider_observation.entry (
            scope_id,epoch,session_id,seq,utc_ms,elapsed_ms,operation,occurrence,attempt,frame,rank,
            route,model,stage,signal,mode,reason,method,http_status,gap_count,release_sha,installed_oci
        ) VALUES (p_scope,p_epoch,p_session,p_seq,p_utc,p_elapsed,p_operation,p_occurrence,p_attempt,
            p_frame,p_rank,p_route,p_model,p_stage,p_signal,p_mode,p_reason,p_method,p_status,p_gap,p_release,p_oci);
        INSERT INTO provider_observation.watermark VALUES (p_scope,p_epoch,p_session,p_seq)
        ON CONFLICT (scope_id,epoch,session_id) DO UPDATE SET max_seq=EXCLUDED.max_seq;
        UPDATE provider_observation.scope SET live_rows=live_rows+1 WHERE (scope_id,epoch)=(p_scope,p_epoch);
    EXCEPTION WHEN check_violation OR not_null_violation THEN
        RETURN 'invalid';
    END;
    RETURN 'accepted';
END
$$;

CREATE FUNCTION provider_observation.trim(p_scope uuid,p_epoch integer) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, provider_observation
AS $$
DECLARE
    removed integer;
BEGIN
    PERFORM 1 FROM provider_observation.scope
       WHERE (scope_id,epoch)=(p_scope,p_epoch) AND pruner=session_user FOR UPDATE;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;
    WITH old AS (
        SELECT session_id,seq FROM provider_observation.entry
        WHERE (scope_id,epoch)=(p_scope,p_epoch) AND received < clock_timestamp()-interval '7 days'
        ORDER BY received,session_id,seq LIMIT 64
    ), deleted AS (
        DELETE FROM provider_observation.entry e USING old o
        WHERE (e.scope_id,e.epoch)=(p_scope,p_epoch) AND (e.session_id,e.seq)=(o.session_id,o.seq)
        RETURNING 1
    )
    SELECT count(*) INTO removed FROM deleted;
    UPDATE provider_observation.scope SET live_rows=live_rows-removed WHERE (scope_id,epoch)=(p_scope,p_epoch);
    -- Watermarks deliberately survive pruning so late replay cannot redo facts.
    RETURN removed;
END
$$;

CREATE VIEW provider_observation.operator_entries WITH (security_barrier=true) AS
SELECT e.scope_id,e.epoch,e.session_id,e.seq,e.received,e.utc_ms,e.elapsed_ms,
   e.operation,e.occurrence,e.attempt,e.frame,e.rank,e.route,e.model,e.stage,e.signal,e.mode,
   e.reason,e.method,e.http_status,e.gap_count,e.release_sha,e.installed_oci
FROM provider_observation.entry e
JOIN provider_observation.scope s USING(scope_id,epoch)
WHERE s.reader=session_user AND s.enabled;

REVOKE ALL ON ALL TABLES IN SCHEMA provider_observation FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA provider_observation FROM PUBLIC;
-- A site-specific ALTER DEFAULT PRIVILEGES must not silently broaden this schema.
DO $guard$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_namespace n,
        LATERAL aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) a
        WHERE n.nspname='provider_observation' AND a.grantee<>n.nspowner
        UNION ALL
        SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace,
        LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
        WHERE n.nspname='provider_observation' AND a.grantee<>c.relowner
        UNION ALL
        SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace,
        LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
        WHERE n.nspname='provider_observation' AND a.grantee<>p.proowner
    ) THEN
        RAISE EXCEPTION 'provider observation default privileges not empty';
    END IF;
END
$guard$;
COMMIT;
