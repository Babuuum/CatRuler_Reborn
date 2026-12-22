-- Refuses incompatible stored records without deleting evidence.
BEGIN;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_vk_stage_route_check;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_vk_route_model_check;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_stage_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_stage_check
    CHECK (stage IN ('operation','admission','reserve','handoff','submit','receipt',
        'poll','download','format','winner','oauth','completion','install','retire',
        'deployment','local_seal','window','claim','recipe','generation','sweep','sequence','child',
        'billing_marker','billing_cache','billing_subscription','cf_caption','cf_image'));
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_route_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_route_check CHECK (route IN ('modelscope_ai_ranked','modelscope_single','gigachat_pers','queue','cf_glm_flash','cf_flux_klein','cf_billing_subscriptions'));
COMMIT;
