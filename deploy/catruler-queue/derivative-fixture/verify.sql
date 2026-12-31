SET search_path=pg_catalog,pg_temp;
SET timezone='UTC';
DO $$
DECLARE r record; a record; role_name text; view_name text;
BEGIN
    IF (SELECT count(*) FROM publication_f6.derivative_source_metadata_v1)<>3 THEN RAISE EXCEPTION 'exact historical source cardinality'; END IF;
    IF NOT EXISTS (SELECT FROM publication_f6.derivative_source_metadata_v1 WHERE target='exact' AND content_status='exact_ref_match'
       AND reuse_metadata='metadata_candidate_only' AND regenerate_metadata='metadata_candidate_only' AND material_sha IS NOT NULL AND recipe_sha IS NOT NULL) THEN
       RAISE EXCEPTION 'exact source metadata classification'; END IF;
    IF NOT EXISTS (SELECT FROM publication_f6.derivative_source_metadata_v1 WHERE target='remap' AND content_status='unverified'
       AND reuse_metadata='retained_material_only' AND regenerate_metadata='metadata_candidate_only' AND material_sha IS NOT NULL AND recipe_sha IS NOT NULL) THEN
       RAISE EXCEPTION 'split source metadata classification'; END IF;
    IF NOT EXISTS (SELECT FROM publication_f6.derivative_source_metadata_v1 WHERE target='missing'
       AND reuse_metadata='material_unavailable' AND regenerate_metadata='recipe_unavailable' AND material_sha IS NULL AND recipe_sha IS NULL) THEN
       RAISE EXCEPTION 'missing source metadata classification'; END IF;
    IF EXISTS (SELECT FROM publication_f6.derivative_source_metadata_v1 WHERE target='accepted' OR authorization_status <> 'hold_owner_channel_unverified') THEN
       RAISE EXCEPTION 'historical source is not an approval'; END IF;
    -- Independently check exact material digest for each retained source; no
    -- image decode is claimed by this metadata-only test.
    FOR a IN SELECT c.target,c.due,c.caption_sha,p.frame_hashes FROM publication_f6.vk_identity_confirmed c JOIN publication_f6.appointment p USING(target,due) WHERE c.target IN ('exact','remap') LOOP
      SELECT material_sha INTO r FROM publication_f6.derivative_source_metadata_v1 WHERE (target,due)=(a.target,a.due);
      IF r.material_sha IS DISTINCT FROM encode(sha256(convert_to(jsonb_build_array('derivative-material-v1',a.caption_sha,a.frame_hashes,
        to_jsonb(ARRAY[a.caption_sha,a.frame_hashes[1],a.frame_hashes[2],a.frame_hashes[3],a.frame_hashes[4]]))::text,'UTF8')),'hex') THEN
        RAISE EXCEPTION 'exact ordered metadata digest'; END IF;
    END LOOP;
    FOR view_name IN VALUES ('derivative_source_metadata_v1'),('derivative_request_report_v1') LOOP
      IF EXISTS(SELECT FROM information_schema.columns WHERE table_schema='publication_f6' AND table_name=view_name
         AND (data_type IN ('bytea','ARRAY','json','jsonb') OR column_name IN ('caption','prompt','payload','frames','account','owner','approval_digest'))) THEN
          RAISE EXCEPTION 'report exposed nonmetadata'; END IF;
    END LOOP;
    FOR role_name IN VALUES ('catruler_queue_admin'),('catruler_queue_worker'),('catruler_queue_expiry') LOOP
        IF has_table_privilege(role_name,'publication_f6.derivative_request_v1','SELECT,INSERT,UPDATE,DELETE,TRUNCATE')
            OR has_table_privilege(role_name,'publication_f6.derivative_source_metadata_v1','SELECT,INSERT,UPDATE,DELETE')
            OR has_table_privilege(role_name,'publication_f6.derivative_request_report_v1','SELECT,INSERT,UPDATE,DELETE')
            OR has_function_privilege(role_name,'publication_f6.derivative_request_guard_v1()','EXECUTE') THEN
            RAISE EXCEPTION 'new nonowner authority'; END IF;
    END LOOP;
    IF EXISTS(SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) x
       WHERE n.nspname='publication_f6' AND c.relname IN ('derivative_request_v1','derivative_source_metadata_v1','derivative_request_report_v1') AND x.grantee=0)
       OR EXISTS(SELECT FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) x
       WHERE n.nspname='publication_f6' AND p.proname='derivative_request_guard_v1' AND (x.grantee=0 OR p.prosecdef)) THEN
        RAISE EXCEPTION 'PUBLIC or definer authority'; END IF;
    IF EXISTS (SELECT FROM information_schema.columns WHERE table_schema='publication_f6' AND table_name='derivative_request_v1'
      AND column_name IN ('owner','user_id','channel_id','trusted_plan','approved','owner_verified','authorization_status')) THEN
      RAISE EXCEPTION 'caller-authenticated owner/channel field present'; END IF;
    IF NOT EXISTS (SELECT FROM publication_f6.retired_control_valid WHERE target='old-retired') THEN RAISE EXCEPTION 'legacy archive lost'; END IF;
    IF (SELECT count(*) FROM publication_f6.derivative_request_v1)<>0 THEN RAISE EXCEPTION 'migration materialized a request'; END IF;
END $$;
