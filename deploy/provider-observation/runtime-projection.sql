-- Optional additive layer. Apply only after sidecar and both authority schemas.
BEGIN;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_stage_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_stage_check
    CHECK (stage IN ('operation','admission','reserve','handoff','submit','receipt',
        'poll','download','format','winner','oauth','completion','install','retire',
        'deployment','local_seal','window','claim','recipe','generation','sweep','sequence','child'));
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_reason_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_reason_check
    CHECK (reason IN ('authority','deadline','no_wire','unresolved','invalid','duplicate','failed','conflict',
        'before_window','expired','inactive','not_claimed','stale','free_cap','missed',
        'prep_unknown','upload_unknown','intent_unknown','ack_unknown','predecessor'));

-- Registration is owner-only. No authority FK, trigger, or write grants.
CREATE TABLE provider_observation.queue_projection_scope (
    scope_id uuid NOT NULL,
    epoch integer NOT NULL,
    occurrence uuid NOT NULL CHECK (occurrence <> '00000000-0000-0000-0000-000000000000'),
    queue_target text NOT NULL CHECK (queue_target ~ '^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$'),
    queue_due timestamptz NOT NULL,
    PRIMARY KEY (scope_id,epoch),
    FOREIGN KEY (scope_id,epoch) REFERENCES provider_observation.scope
);
CREATE TABLE provider_observation.model_projection_scope (
    scope_id uuid NOT NULL,
    epoch integer NOT NULL,
    authority_operation uuid NOT NULL CHECK (authority_operation <> '00000000-0000-0000-0000-000000000000'),
    PRIMARY KEY (scope_id,epoch),
    FOREIGN KEY (scope_id,epoch) REFERENCES provider_observation.scope
);

-- No event-history join: publication_f6.event has no persisted epoch.
-- A registered slot without an appointment epoch is NOT an exact-epoch fact.
CREATE VIEW provider_observation.operator_queue_fact WITH (security_barrier=true) AS
SELECT s.scope_id,s.epoch AS configured_epoch,o.occurrence,o.queue_due AS due,
       a.epoch AS fact_epoch,a.state AS authoritative_state,
       a.dispatch_started AS dispatch_marker,
       CASE WHEN a.epoch IS NOT NULL THEN a.post_id IS NOT NULL END AS has_receipt,
       CASE WHEN a.epoch IS NOT NULL THEN a.state='confirmed' END AS independently_confirmed,
       (a.epoch IS NULL AND EXISTS (
           SELECT 1 FROM publication_f6.appointment u
           WHERE (u.target,u.due)=(o.queue_target,o.queue_due) AND u.epoch IS NULL
       )) AS appointment_epoch_unknown,
       CASE WHEN a.lease_until IS NULL THEN NULL
            WHEN a.lease_until>clock_timestamp() THEN 'live'
            ELSE 'expired' END AS lease_snapshot
FROM provider_observation.scope s JOIN provider_observation.queue_projection_scope o USING(scope_id,epoch)
JOIN publication_f6.target t ON t.name=o.queue_target AND t.epoch=s.epoch
LEFT JOIN publication_f6.appointment a
    ON (a.target,a.due,a.epoch)=(o.queue_target,o.queue_due,s.epoch)
WHERE s.enabled AND s.reader=session_user;

-- generation_item has no immutable epoch on this branch. An appointment's
-- current epoch cannot establish the provenance of that older child row.
CREATE VIEW provider_observation.operator_queue_generation WITH (security_barrier=true) AS
SELECT NULL::uuid AS scope_id,NULL::integer AS fact_epoch,NULL::uuid AS occurrence,
       NULL::smallint AS ordinal,NULL::text AS authoritative_status
WHERE false;

CREATE VIEW provider_observation.operator_queue_vk WITH (security_barrier=true) AS
SELECT s.scope_id,s.epoch AS fact_epoch,o.occurrence,i.attempt,
       i.stage,i.ordinal,i.seq AS intent_seq,i.outcome,i.grant_outcome,
       i.wire_started AS domain_wire_marker,i.post_id IS NOT NULL AS has_receipt
FROM provider_observation.scope s JOIN provider_observation.queue_projection_scope o USING(scope_id,epoch)
JOIN publication_f6.target t ON t.name=o.queue_target AND t.epoch=s.epoch
JOIN publication_f6.appointment a ON (a.target,a.due,a.epoch)=(o.queue_target,o.queue_due,s.epoch)
JOIN publication_f6.vk_intent i ON (i.target,i.due,i.epoch)=(a.target,a.due,s.epoch)
WHERE s.enabled AND s.reader=session_user;

CREATE VIEW provider_observation.operator_model_fact WITH (security_barrier=true) AS
SELECT s.scope_id,s.epoch AS fact_epoch,m.authority_operation AS operation,
    a.item,r.frame,r.rank,j.state AS authoritative_state,
    j.task_id IS NOT NULL AS has_receipt,r.state AS ranked_state
FROM provider_observation.scope s JOIN provider_observation.model_projection_scope m USING(scope_id,epoch)
JOIN modelscope_durable.assignment a ON (a.operation,a.epoch)=(m.authority_operation,s.epoch)
LEFT JOIN modelscope_durable.job j ON (j.operation,j.item)=(a.operation,a.item)
LEFT JOIN modelscope_durable.ranked_step r ON (r.operation,r.item)=(a.operation,a.item)
WHERE s.enabled AND s.reader=session_user;

REVOKE ALL ON provider_observation.queue_projection_scope,provider_observation.model_projection_scope,
   provider_observation.operator_queue_fact,provider_observation.operator_queue_generation,
   provider_observation.operator_queue_vk,provider_observation.operator_model_fact FROM PUBLIC;
DO $guard$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace,
        LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
        WHERE n.nspname='provider_observation' AND c.relname IN (
            'queue_projection_scope','model_projection_scope','operator_queue_fact',
            'operator_queue_generation','operator_queue_vk','operator_model_fact'
        ) AND a.grantee<>c.relowner
    ) THEN
        RAISE EXCEPTION 'provider projection default privileges not empty';
    END IF;
END
$guard$;
COMMIT;
