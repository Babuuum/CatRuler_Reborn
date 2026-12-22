BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';
DO $gate$
BEGIN
 IF EXISTS (SELECT FROM catruler_admin_prep.unstarted_admission_v1)
    OR EXISTS (SELECT FROM catruler_admin_prep.unstarted_retirement_v1)
    OR EXISTS (SELECT FROM publication_f6.retired_control WHERE reason='admin_prep_consumed_unstarted')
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
      AND r.reason='prepublication_generation_unresolved';
ALTER TABLE publication_f6.retired_control DROP CONSTRAINT retired_control_reason_check;
ALTER TABLE publication_f6.retired_control ADD CONSTRAINT retired_control_reason_check CHECK
    (reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved'));
DROP FUNCTION catruler_admin_prep.admit_unstarted_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,text,text,text,timestamptz,timestamptz) RESTRICT;
DROP FUNCTION catruler_admin_prep.archive_unstarted_confirmed_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,text) RESTRICT;
DROP FUNCTION catruler_admin_prep.archive_unstarted_v1(text,timestamptz,text,uuid,uuid,uuid,timestamptz,timestamptz,timestamptz,text,text) RESTRICT;
DROP VIEW catruler_admin_prep.unstarted_valid_v1 RESTRICT;
DROP VIEW catruler_admin_prep.unstarted_candidate_v1 RESTRICT;
DROP TABLE catruler_admin_prep.unstarted_retirement_v1 RESTRICT;
DROP TABLE catruler_admin_prep.unstarted_admission_v1 RESTRICT;
COMMIT;
