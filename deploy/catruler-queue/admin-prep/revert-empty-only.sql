-- Stop all compatible and incompatible writers before an independently
-- authorized rollback. Once a grant exists, its tombstone must survive.
BEGIN;
DO $guard$
BEGIN
 IF EXISTS (SELECT 1 FROM catruler_admin_prep.grant_v1) THEN
     RAISE EXCEPTION 'admin prep evidence must survive rollback';
 END IF;
END
$guard$;
DROP TRIGGER admin_prep_appointment_fence_v1 ON publication_f6.appointment RESTRICT;
DROP FUNCTION catruler_admin_prep.appointment_fence_v1() RESTRICT;
DROP FUNCTION catruler_admin_prep.issue_v1(uuid,uuid,text,timestamptz,integer,bigint,text,text,text,text,text,name,timestamptz) RESTRICT;
DROP FUNCTION catruler_admin_prep.revoke_v1(uuid) RESTRICT;
DROP FUNCTION catruler_admin_prep.claim_v1(uuid,uuid,text,timestamptz,integer,bigint,text,text,text,text,text,timestamptz,timestamptz) RESTRICT;
DROP FUNCTION catruler_admin_prep.proof_v1(uuid,uuid,text,timestamptz,integer,bigint,text,text,text,text,text,uuid,timestamptz,timestamptz,date,boolean) RESTRICT;
DROP FUNCTION catruler_admin_prep.admit_send_v1(uuid,uuid,text,timestamptz,integer,bigint,text,text,text,text,text,timestamptz,timestamptz,uuid) RESTRICT;
DROP FUNCTION catruler_admin_prep.send_scope_v1(uuid,uuid,text,timestamptz,integer,bigint,text,text,text,text,text,timestamptz,timestamptz) RESTRICT;
DROP FUNCTION catruler_admin_prep.is_marked_v1(text,timestamptz) RESTRICT;
DROP FUNCTION catruler_admin_prep.pristine_v1(publication_f6.appointment) RESTRICT;
DROP TABLE catruler_admin_prep.revoked_v1 RESTRICT;
DROP TABLE catruler_admin_prep.send_admitted_v1 RESTRICT;
DROP TABLE catruler_admin_prep.consumed_v1 RESTRICT;
DROP TABLE catruler_admin_prep.grant_v1 RESTRICT;
DROP FUNCTION catruler_admin_prep.append_only_v1() RESTRICT;
DROP SCHEMA catruler_admin_prep RESTRICT;
COMMIT;
