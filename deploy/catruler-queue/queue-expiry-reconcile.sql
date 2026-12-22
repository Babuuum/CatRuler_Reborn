BEGIN;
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
COMMIT;
