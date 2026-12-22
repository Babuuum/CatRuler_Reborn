-- Run once as deployment admin in the exact queue DB, after expiry migration.
-- Create the dedicated login separately with a provisioned password or peer mapping.
BEGIN;
CREATE ROLE catruler_expiry_owner NOLOGIN NOINHERIT;
CREATE ROLE catruler_expiry_caption_owner NOLOGIN NOINHERIT;
ALTER ROLE catruler_queue_expiry NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
GRANT USAGE ON SCHEMA publication_f6 TO catruler_expiry_owner,catruler_expiry_caption_owner,catruler_queue_expiry;
GRANT SELECT (target,due,owner,state,lease_until,deadline,dispatch_started,post_id,caption,frames,bridge_refs)
    ON publication_f6.appointment TO catruler_expiry_caption_owner;
GRANT SELECT (target,due,ordinal,reserved_owner,status)
    ON publication_f6.generation_item TO catruler_expiry_caption_owner;
GRANT SELECT (target,due) ON publication_f6.vk_intent TO catruler_expiry_caption_owner;
GRANT SELECT (target,due,owner,rank,atomic_rank0,state,valid_until)
    ON publication_f6.caption_attempt TO catruler_expiry_caption_owner;
GRANT UPDATE (state,finished_at,stage,reason,handler_entered)
    ON publication_f6.caption_attempt TO catruler_expiry_caption_owner;
ALTER FUNCTION publication_f6.close_expired_atomic_caption(text,timestamptz,uuid)
    OWNER TO catruler_expiry_caption_owner;
GRANT EXECUTE ON FUNCTION publication_f6.close_expired_atomic_caption(text,timestamptz,uuid)
    TO catruler_expiry_owner;

GRANT SELECT ON publication_f6.expiry_scope,publication_f6.expiry_audit,
    publication_f6.runtime_arm,publication_f6.target,publication_f6.appointment TO catruler_expiry_owner;
-- PostgreSQL requires UPDATE on at least one column for row locking, even FOR SHARE.
GRANT UPDATE (state) ON publication_f6.appointment TO catruler_expiry_owner;
GRANT UPDATE (epoch) ON publication_f6.expiry_scope,publication_f6.target TO catruler_expiry_owner;
GRANT UPDATE (enabled) ON publication_f6.runtime_arm TO catruler_expiry_owner;
GRANT SELECT ON publication_f6.retired_control_valid TO catruler_expiry_owner;
GRANT SELECT (target,due,rank,atomic_rank0,state)
    ON publication_f6.caption_attempt TO catruler_expiry_owner;
GRANT INSERT ON publication_f6.expiry_audit,publication_f6.event TO catruler_expiry_owner;
GRANT EXECUTE ON FUNCTION publication_f6.expiry_key(text,timestamptz) TO catruler_expiry_owner;
ALTER FUNCTION publication_f6.expiry_schedule_fence() OWNER TO catruler_expiry_owner;
ALTER FUNCTION publication_f6.expiry_receipt(text,timestamptz,timestamptz,timestamptz,text,integer,uuid) OWNER TO catruler_expiry_owner;
ALTER FUNCTION publication_f6.expiry_transition(text,timestamptz,timestamptz,timestamptz,text,integer,uuid) OWNER TO catruler_expiry_owner;
GRANT EXECUTE ON FUNCTION publication_f6.expiry_receipt(text,timestamptz,timestamptz,timestamptz,text,integer,uuid),
    publication_f6.expiry_transition(text,timestamptz,timestamptz,timestamptz,text,integer,uuid)
    TO catruler_queue_expiry;
COMMIT;
