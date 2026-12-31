-- Disposable synthetic fixture only; migration never grants these stock rights.
GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker;
GRANT SELECT ON publication_f6.appointment,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO catruler_queue_worker;
GRANT SELECT(target,due) ON publication_f6.retired_control_valid TO catruler_queue_worker;
GRANT UPDATE(state,owner,lease_until,dispatch_started,post_id,accepted_at) ON publication_f6.appointment TO catruler_queue_worker;
GRANT INSERT(target,due,owner,lease_until,epoch,attempt,group_id,caption_hash) ON publication_f6.vk_run TO catruler_queue_worker;
GRANT INSERT(target,due,ordinal,frame_hash),UPDATE(saved,photo_owner,photo_id,requires_access_key) ON publication_f6.vk_item TO catruler_queue_worker;
GRANT INSERT(target,due,stage,ordinal,seq,attempt,owner,epoch),UPDATE(finished_at,outcome,grant_outcome,wire_started,post_id,diagnostic_reason,diagnostic_v3) ON publication_f6.vk_intent TO catruler_queue_worker;
GRANT INSERT(target,due,at,kind,diagnostic_v3) ON publication_f6.event TO catruler_queue_worker;
GRANT USAGE ON SEQUENCE publication_f6.event_seq_seq TO catruler_queue_worker;
GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text),
 publication_f6.vk_identity_read_available_v1(text,timestamptz,uuid),
 publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),
 publication_f6.finish_vk_identity_read_unknown_v1(text,timestamptz,uuid),
 publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) TO catruler_queue_worker;
