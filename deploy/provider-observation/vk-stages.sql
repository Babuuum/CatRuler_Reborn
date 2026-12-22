-- Optional telemetry-only, after Cloudflare observation constraints.
BEGIN;
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_stage_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_stage_check
    CHECK (stage IN ('operation','admission','reserve','handoff','submit','receipt',
        'poll','download','format','winner','oauth','completion','install','retire',
        'deployment','local_seal','window','claim','recipe','generation','sweep','sequence','child',
        'billing_marker','billing_cache','billing_subscription','cf_caption','cf_image',
        'vk_broker','vk_user','vk_capability','vk_grant','vk_temp','vk_save','vk_wall','vk_read','vk_reconcile'));
ALTER TABLE provider_observation.entry DROP CONSTRAINT entry_route_check;
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_route_check CHECK (route IN ('modelscope_ai_ranked','modelscope_single','gigachat_pers','queue','cf_glm_flash','cf_flux_klein','cf_billing_subscriptions','vk_queue'));
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_vk_route_model_check
    CHECK (route <> 'vk_queue' OR model IS NULL);
ALTER TABLE provider_observation.entry ADD CONSTRAINT entry_vk_stage_route_check
    CHECK (stage NOT IN ('vk_broker','vk_user','vk_capability','vk_grant','vk_temp','vk_save',
                         'vk_wall','vk_read','vk_reconcile') OR route = 'vk_queue');
COMMIT;
