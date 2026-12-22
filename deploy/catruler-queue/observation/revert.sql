-- Explicit RESTRICT only: any new external dependency fails and rolls back.
BEGIN;
DROP VIEW pilot_observation.operator_entries RESTRICT;
DROP FUNCTION pilot_observation.trim(uuid,integer) RESTRICT;
DROP FUNCTION pilot_observation.offer(uuid,integer,uuid,bigint,bigint,bigint,uuid,uuid,uuid,
    smallint,smallint,text,text,text,text,text,text,text,smallint,integer,text,text) RESTRICT;
DROP TABLE pilot_observation.entry RESTRICT;
DROP TABLE pilot_observation.watermark RESTRICT;
DROP TABLE pilot_observation.scope RESTRICT;
DROP SCHEMA pilot_observation RESTRICT;
COMMIT;
