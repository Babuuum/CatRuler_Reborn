-- Optional telemetry-only stage extension; no authority or grants.
BEGIN;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_stage_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_stage_check
    CHECK (stage IN ('operation','admission','reserve','handoff','submit','receipt',
        'poll','download','format','winner','oauth','completion','install','retire',
        'deployment','local_seal','window','claim','recipe','generation','sweep','sequence','child',
        'billing_marker','billing_cache','billing_subscription','cf_caption','cf_image'));
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_route_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_route_check CHECK (route IN ('modelscope_ai_ranked','modelscope_single','gigachat_pers','queue','cf_glm_flash','cf_flux_klein','cf_billing_subscriptions'));
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_model_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_model_check CHECK (model IN ('Qwen/Qwen-Image','Qwen/Qwen-Image-2.1-Turbo','Tongyi-MAI/Z-Image-Turbo',
        'ideogram-ai-community/ideogram-4-fp8','GigaChat-2','GigaChat-2-Pro','GigaChat-2-Max','GigaChat-3-Ultra',
        '@cf/zai-org/glm-4.7-flash','@cf/black-forest-labs/flux-2-klein-4b'));
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_cf_route_model_check
    CHECK (CASE route
        WHEN 'cf_glm_flash' THEN model IS NOT DISTINCT FROM '@cf/zai-org/glm-4.7-flash'
        WHEN 'cf_flux_klein' THEN model IS NOT DISTINCT FROM '@cf/black-forest-labs/flux-2-klein-4b'
        WHEN 'cf_billing_subscriptions' THEN model IS NULL
        ELSE model IS DISTINCT FROM '@cf/zai-org/glm-4.7-flash'
         AND model IS DISTINCT FROM '@cf/black-forest-labs/flux-2-klein-4b'
    END);
COMMIT;
