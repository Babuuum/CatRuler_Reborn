-- Run as the approved application schema administrator, never as the queue runtime.
-- Parameters (psql -v): owner_id, channel_id, group_id, cloudflare_account, app_role.
-- This is an installation template for an exact new private scope, not an app migration.
-- CREATE rather than REPLACE makes existing scope drift an explicit operator decision.
BEGIN;
CREATE SCHEMA catruler_scope;
REVOKE ALL ON SCHEMA catruler_scope FROM PUBLIC;
CREATE VIEW catruler_scope.vk_publication_channel WITH (security_barrier=true) AS
SELECT c.id,c.user_id,c.platform,c.is_active,v.group_id,v.channel_id,v.community_token AS ciphertext
FROM public.channels c
JOIN public.vk_channel_configs v ON v.channel_id=c.id
WHERE c.id=:'channel_id'::uuid AND c.user_id=:'owner_id'::uuid
  AND c.platform='vk' AND c.is_active AND v.group_id=:'group_id';
CREATE VIEW catruler_scope.cloudflare_billing_evidence WITH (security_barrier=true) AS
SELECT provider,account_id,zero_cost_guaranteed,dashboard_status,dashboard_observed_at,
       machine_status,machine_verified_at,machine_expires_at
FROM public.provider_account_billing
WHERE provider='cloudflare' AND account_id=:'cloudflare_account';
REVOKE ALL ON catruler_scope.vk_publication_channel,catruler_scope.cloudflare_billing_evidence FROM PUBLIC;
GRANT USAGE ON SCHEMA catruler_scope TO :"app_role";
GRANT SELECT ON catruler_scope.vk_publication_channel,catruler_scope.cloudflare_billing_evidence TO :"app_role";
COMMIT;
