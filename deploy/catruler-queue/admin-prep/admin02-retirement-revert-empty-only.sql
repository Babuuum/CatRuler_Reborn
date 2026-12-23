BEGIN;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';
-- Serialize the empty-only check with stage and archive writes before any
-- observation of emptiness. Hold locks to COMMIT; lock timeout fails closed.
-- Archive reads admission before inserting retired_control then retirement.
LOCK TABLE catruler_admin_prep.admin02_admission_v1,
           publication_f6.retired_control,
           catruler_admin_prep.admin02_retirement_v1 IN ACCESS EXCLUSIVE MODE;
DO $gate$
BEGIN
 IF EXISTS (SELECT FROM catruler_admin_prep.admin02_admission_v1)
    OR EXISTS (SELECT FROM catruler_admin_prep.admin02_retirement_v1)
    OR EXISTS (SELECT FROM publication_f6.retired_control WHERE reason='admin_prep_phase_order_missed')
 THEN RAISE check_violation USING MESSAGE='admin retirement evidence must be preserved'; END IF;
END
$gate$;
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
    SELECT target,due,plan_hash,occurrence,retired_at
    FROM catruler_admin_prep.unstarted_valid_v1;
ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check;
ALTER TABLE publication_f6.retired_control ADD CONSTRAINT retired_control_reason_check CHECK
    (reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved','admin_prep_consumed_unstarted'));
DROP FUNCTION catruler_admin_prep.admit_admin02_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,timestamptz,text,text,text,text,timestamptz,timestamptz) RESTRICT;
DROP FUNCTION catruler_admin_prep.archive_admin02_confirmed_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,text,text) RESTRICT;
DROP FUNCTION catruler_admin_prep.archive_admin02_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,timestamptz,text,text,text) RESTRICT;
DROP VIEW catruler_admin_prep.admin02_valid_v1 RESTRICT;
DROP VIEW catruler_admin_prep.admin02_candidate_v1 RESTRICT;
DROP TABLE catruler_admin_prep.admin02_retirement_v1 RESTRICT;
DROP TABLE catruler_admin_prep.admin02_admission_v1 RESTRICT;
COMMIT;
