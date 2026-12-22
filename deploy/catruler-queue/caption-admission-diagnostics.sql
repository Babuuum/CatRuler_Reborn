BEGIN;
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
COMMIT;
