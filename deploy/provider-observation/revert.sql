-- Explicit RESTRICT only: any new external dependency fails and rolls back.
BEGIN;
DROP VIEW provider_observation.operator_entries RESTRICT;
DROP FUNCTION provider_observation.trim(uuid,integer) RESTRICT;
DROP FUNCTION provider_observation.offer(uuid,integer,uuid,bigint,bigint,bigint,uuid,uuid,uuid,
    smallint,smallint,text,text,text,text,text,text,text,smallint,integer,text,text) RESTRICT;
DROP TABLE provider_observation.entry RESTRICT;
DROP TABLE provider_observation.watermark RESTRICT;
DROP TABLE provider_observation.scope RESTRICT;
DROP SCHEMA provider_observation RESTRICT;
COMMIT;
