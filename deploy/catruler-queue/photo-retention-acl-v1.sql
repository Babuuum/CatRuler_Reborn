-- Separate reviewed role/ACL installation. No target enabled or password provisioned here.
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL lock_timeout='1s';
DO $$ BEGIN
 IF EXISTS(SELECT FROM pg_roles WHERE rolname IN ('catruler_photo_retention_owner','catruler_photo_retention_runner')) THEN RAISE check_violation USING MESSAGE='photo retention role already exists; reconcile only'; END IF;
END $$;
CREATE ROLE catruler_photo_retention_owner NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
CREATE ROLE catruler_photo_retention_runner LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
GRANT USAGE ON SCHEMA publication_f6 TO catruler_photo_retention_owner,catruler_photo_retention_runner;
-- Definer owner has only required row access. UPDATE(target.name) permits the
-- required SHARE lock; there is no routine that writes target and no role membership.
GRANT SELECT ON publication_f6.target,publication_f6.appointment,publication_f6.generation_item,publication_f6.photo_retention_scope,publication_f6.photo_retention_hold,publication_f6.photo_retention_receipt,publication_f6.photo_retention_confirmed_proof TO catruler_photo_retention_owner;
-- The bounded metadata page joins only these policy identity columns.
GRANT SELECT (target,due,occurrence) ON publication_f6.vk_identity_policy TO catruler_photo_retention_owner;
GRANT UPDATE(name) ON publication_f6.target TO catruler_photo_retention_owner;
GRANT UPDATE(frames,frames_erased_at) ON publication_f6.appointment TO catruler_photo_retention_owner;
GRANT UPDATE(payload,payload_erased_at) ON publication_f6.generation_item TO catruler_photo_retention_owner;
GRANT UPDATE(cursor_due,last_db_clock,run_pid,run_started_at,run_examined,run_purged,run_bytes) ON publication_f6.photo_retention_scope TO catruler_photo_retention_owner;
GRANT INSERT ON publication_f6.photo_retention_receipt TO catruler_photo_retention_owner;
GRANT EXECUTE ON FUNCTION publication_f6.photo_retention_age_ok(timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz),publication_f6.expiry_key(text,timestamptz),publication_f6.vk_identity_refs_valid(bigint[]),publication_f6.photo_retention_ref_digest(bigint[]),publication_f6.photo_retention_archived_valid(text,timestamptz),publication_f6.photo_retention_appointment_redaction_ok(publication_f6.appointment,publication_f6.appointment),publication_f6.photo_retention_run_key(text),publication_f6.photo_retention_run_owned(text),publication_f6.photo_retention_scope_ok(text,boolean) TO catruler_photo_retention_owner;
-- Ownership transfer requires CREATE temporarily; revoke in this transaction.
GRANT CREATE ON SCHEMA publication_f6 TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.photo_retention_run_lock_v1(text) OWNER TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.photo_retention_run_unlock_v1(text) OWNER TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.photo_retention_clock_v1(text) OWNER TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.photo_retention_cursor_v1(text) OWNER TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.photo_retention_page_v1(text,integer) OWNER TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.photo_retention_advance_v1(text,timestamptz,timestamptz) OWNER TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.photo_retention_reset_cursor_v1(text,timestamptz) OWNER TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.photo_retention_receipt_v1(text,timestamptz,uuid) OWNER TO catruler_photo_retention_owner;
ALTER FUNCTION publication_f6.expire_photo_bytes_v1(text,timestamptz,uuid,timestamptz) OWNER TO catruler_photo_retention_owner;
REVOKE CREATE ON SCHEMA publication_f6 FROM catruler_photo_retention_owner;
GRANT EXECUTE ON FUNCTION publication_f6.photo_retention_archived_valid(text,timestamptz) TO catruler_queue_worker;
GRANT EXECUTE ON FUNCTION publication_f6.photo_retention_catalog_sha_v1(),publication_f6.photo_retention_run_lock_v1(text),publication_f6.photo_retention_run_unlock_v1(text),publication_f6.photo_retention_clock_v1(text),publication_f6.photo_retention_cursor_v1(text),publication_f6.photo_retention_page_v1(text,integer),publication_f6.photo_retention_advance_v1(text,timestamptz,timestamptz),publication_f6.photo_retention_reset_cursor_v1(text,timestamptz),publication_f6.photo_retention_receipt_v1(text,timestamptz,uuid),publication_f6.expire_photo_bytes_v1(text,timestamptz,uuid,timestamptz) TO catruler_photo_retention_runner;
COMMIT;
