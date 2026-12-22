-- Refuses to narrow after new-stage evidence exists; never deletes evidence.
BEGIN;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_cf_route_model_check;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_stage_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_stage_check
    CHECK (stage IN ('operation','admission','reserve','handoff','submit','receipt',
        'poll','download','format','winner','oauth','completion','install','retire',
        'deployment','local_seal','window','claim','recipe','generation','sweep','sequence','child'));
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_route_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_route_check CHECK (route IN ('modelscope_ai_ranked','modelscope_single','gigachat_pers','queue'));
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_model_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_model_check CHECK (model IN ('Qwen/Qwen-Image','Qwen/Qwen-Image-2.1-Turbo','Tongyi-MAI/Z-Image-Turbo',
        'ideogram-ai-community/ideogram-4-fp8','GigaChat-2','GigaChat-2-Pro','GigaChat-2-Max','GigaChat-3-Ultra'));
COMMIT;
