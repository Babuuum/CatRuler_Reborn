-- Synthetic fixture only; Python substitutes only local fixed test values.
SET search_path=pg_catalog,pg_temp;
SET timezone='UTC';
WITH p AS (
    SELECT ('00000000-0000-4001-8000-'||lpad({n}::text,12,'0'))::uuid AS request_id,
        1::smallint AS request_version,'{mode}'::text AS mode,
        s.target AS source_target,s.due AS source_due,s.occurrence AS source_occurrence,
        s.known_post AS source_post,s.invocation AS source_invocation,s.plan_hash AS source_plan_hash,
        s.policy_version AS source_policy_version,s.source_sha,s.source_tree,s.installed_oci,
        s.group_id AS source_group,s.content_status AS source_content_status,
        CASE WHEN '{mode}'='reuse' THEN s.material_sha ELSE NULL END AS source_material_sha,
        CASE WHEN '{mode}'='regenerate' THEN s.recipe_sha ELSE NULL END AS source_recipe_sha,
        s.target AS destination_target,s.due+interval '1 day'+{n}*interval '1 hour' AS destination_due,
        ('00000000-0000-4000-8000-'||lpad({n}::text,12,'0'))::uuid AS destination_occurrence,
        ('00000000-0000-4002-8000-'||lpad({key}::text,12,'0'))::uuid AS idempotency_key,
        encode(sha256(convert_to('synthetic approval '||{n}::text,'UTF8')),'hex') AS approval_digest
    FROM publication_f6.derivative_source_metadata_v1 s WHERE s.target='{target}'
)
INSERT INTO publication_f6.derivative_request_v1(request_id,request_version,mode,source_target,source_due,source_occurrence,source_post,
    source_invocation,source_plan_hash,source_policy_version,source_sha,source_tree,installed_oci,source_group,source_content_status,
    source_material_sha,source_recipe_sha,destination_target,destination_due,destination_occurrence,idempotency_key,approval_digest,request_digest)
SELECT p.*,encode(sha256(convert_to(jsonb_build_array('derivative-request-v1',request_id,request_version,mode,
      source_target,extract(epoch FROM source_due),source_occurrence,source_post,source_invocation,source_plan_hash,source_policy_version,
      source_sha,source_tree,installed_oci,source_group,source_content_status,source_material_sha,source_recipe_sha,
      destination_target,extract(epoch FROM destination_due),destination_occurrence,idempotency_key,approval_digest)::text,'UTF8')),'hex') FROM p;
