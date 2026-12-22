-- RESTRICT and CHECK validation: refuse rollback if newer entries would be invalid.
BEGIN;
DROP VIEW provider_observation.operator_model_fact RESTRICT;
DROP VIEW provider_observation.operator_queue_vk RESTRICT;
DROP VIEW provider_observation.operator_queue_generation RESTRICT;
DROP VIEW provider_observation.operator_queue_fact RESTRICT;
DROP TABLE provider_observation.model_projection_scope RESTRICT;
DROP TABLE provider_observation.queue_projection_scope RESTRICT;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_reason_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_reason_check
    CHECK (reason IN ('authority','deadline','no_wire','unresolved','invalid','duplicate','failed','conflict'));
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_stage_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_stage_check
    CHECK (stage IN ('operation','admission','reserve','handoff','submit','receipt',
        'poll','download','format','winner','oauth','completion'));
COMMIT;
