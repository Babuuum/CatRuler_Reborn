-- Exact private synthetic postgres fixture. No external API or runtime entrypoint.
-- Historical identity is produced by the existing DB recording routines with
-- synthetic refs, not by inserting a forged ledger or disabling guard triggers.
SET search_path=pg_catalog,pg_temp;
SET timezone='UTC';
INSERT INTO publication_f6.free_policy VALUES ('synthetic-account',3);
INSERT INTO publication_f6.prep_budget VALUES ('synthetic-account',current_date,2);
DO $seed$
DECLARE n integer; target_name text; t timestamptz:=clock_timestamp()+interval '5 seconds';
    g bigint; occurrence uuid;
BEGIN
    FOR n IN 1..4 LOOP
        target_name=(ARRAY['exact','remap','missing','accepted'])[n];g=600+n;occurrence=gen_random_uuid();
        INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id)
        VALUES(target_name,1,true,true,true,'synthetic-account','cf_flux_klein',g);
        INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES(target_name,t,t-interval '1 second',t+interval '90 seconds');
        INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled) VALUES(target_name,t,repeat('a',64),true);
        INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
        VALUES(target_name,t,t-interval '1 second',t+interval '90 seconds',repeat('a',64),1,occurrence);
        INSERT INTO publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci)
        VALUES(target_name,t,repeat('a',64),occurrence,1,repeat('b',40),repeat('c',40),'sha256:'||repeat('d',64));
        INSERT INTO publication_f6.event(target,due,at,kind) VALUES(target_name,t,clock_timestamp(),'scheduled');
    END LOOP;
    -- Unrelated rows prove scoped reads leave other targets unchanged.
    FOR n IN 1..100 LOOP
        target_name='unrelated-'||n::text;
        INSERT INTO publication_f6.target(name,epoch,free_account,free_model,wall_group_id)
        VALUES(target_name,1,'synthetic-account','cf_flux_klein',800+n);
        INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES(target_name,t,t-interval '1 second',t+interval '90 seconds');
    END LOOP;
END $seed$;
SELECT pg_sleep(greatest(0,least(6,extract(epoch FROM ((SELECT due FROM publication_f6.appointment WHERE target='exact')-clock_timestamp()))+0.1)));
DO $history$
DECLARE n integer; k integer; target_name text; a publication_f6.appointment%ROWTYPE;
    prep_owner uuid; vk_owner uuid; attempt uuid; cp text; bodies bytea[]; hashes text[]; body bytea;
    stamp timestamptz; finish timestamptz; g bigint;
BEGIN
    FOR n IN 1..4 LOOP
        target_name=(ARRAY['exact','remap','missing','accepted'])[n];g=600+n;
        SELECT * INTO STRICT a FROM publication_f6.appointment WHERE target=target_name;
        IF clock_timestamp()<a.due OR clock_timestamp()>=a.deadline-interval '30 seconds' THEN RAISE EXCEPTION 'synthetic history timing'; END IF;
        prep_owner=gen_random_uuid();vk_owner=gen_random_uuid();attempt=gen_random_uuid();
        cp='synthetic caption '||target_name;
        bodies=ARRAY[convert_to('synthetic frame 1','UTF8'),convert_to('synthetic frame 2','UTF8'),convert_to('synthetic frame 3','UTF8'),convert_to('synthetic frame 4','UTF8')];
        SELECT array_agg(encode(sha256(b),'hex') ORDER BY i) INTO hashes FROM unnest(bodies) WITH ORDINALITY AS x(b,i);
        IF target_name<>'missing' THEN
            FOR k IN 0..4 LOOP
                body=CASE WHEN k=0 THEN convert_to(cp,'UTF8') ELSE bodies[k] END;
                INSERT INTO publication_f6.generation_item(target,due,ordinal,recipe_hash,account,prompt,route,model,seed)
                VALUES(target_name,a.due,k,repeat((k+1)::text,64),'synthetic-account','synthetic recipe '||k::text,
                    CASE WHEN k=0 THEN 'cf_glm_flash' ELSE 'cf_flux_klein' END,
                    CASE WHEN k=0 THEN '@cf/zai-org/glm-4.7-flash' ELSE '@cf/black-forest-labs/flux-2-klein-4b' END,
                    CASE WHEN k=0 THEN NULL ELSE k END);
                UPDATE publication_f6.generation_item SET status='reserved',reserved_at=clock_timestamp(),utc_day=current_date,reserved_owner=prep_owner
                WHERE (target,due,ordinal)=(target_name,a.due,k);
                UPDATE publication_f6.generation_item SET status='ready',payload=body,payload_hash=encode(sha256(body),'hex')
                WHERE (target,due,ordinal)=(target_name,a.due,k);
            END LOOP;
            stamp=clock_timestamp();
            INSERT INTO publication_f6.caption_attempt(target,due,rank,profile_hash,recipe_hash,route,provider,account_ref,model,owner,reserved_at,valid_until,state)
            VALUES(target_name,a.due,0,repeat('e',64),repeat('1',64),'cf_glm_flash','cloudflare','synthetic-account','@cf/zai-org/glm-4.7-flash',prep_owner,stamp,stamp+interval '10 seconds','reserved');
            UPDATE publication_f6.caption_attempt SET state='winner',finished_at=clock_timestamp(),stage='response',reason='caption_accepted',handler_entered=true,http_status=200
            WHERE (target,due,rank)=(target_name,a.due,0);
        END IF;
        UPDATE publication_f6.appointment SET state='uploading',owner=vk_owner,epoch=1,wall_group_id=g,
            lease_until=a.deadline,prep_attempts=1,prepare_started=true,caption=cp,frames=bodies,frame_hashes=hashes
        WHERE (target,due)=(target_name,a.due);
        INSERT INTO publication_f6.vk_run(target,due,attempt,lease_until,owner,epoch,group_id,caption_hash)
        VALUES(target_name,a.due,attempt,a.deadline,vk_owner,1,g,encode(sha256(convert_to(cp,'UTF8')),'hex'));
        FOR k IN 1..4 LOOP
            INSERT INTO publication_f6.vk_item(target,due,ordinal,frame_hash) VALUES(target_name,a.due,k,hashes[k]);
            INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch)
            VALUES(target_name,a.due,'save',k,1,attempt,vk_owner,1);
            UPDATE publication_f6.vk_intent SET finished_at=clock_timestamp(),outcome='ok',wire_started=true
            WHERE (target,due,stage,ordinal,seq)=(target_name,a.due,'save',k,1);
            UPDATE publication_f6.vk_item SET saved=true,photo_owner=-g,photo_id=k,requires_access_key=false
            WHERE (target,due,ordinal)=(target_name,a.due,k);
        END LOOP;
        UPDATE publication_f6.appointment SET state='intent',dispatch_started=true WHERE (target,due)=(target_name,a.due);
        INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch)
        VALUES(target_name,a.due,'wall',0,1,attempt,vk_owner,1);
        finish=clock_timestamp();
        UPDATE publication_f6.vk_intent SET finished_at=finish,outcome='ok',wire_started=true,post_id=900+n
        WHERE (target,due,stage,ordinal,seq)=(target_name,a.due,'wall',0,1);
        UPDATE publication_f6.appointment SET state='accepted',accepted_at=finish,post_id=900+n
        WHERE (target,due)=(target_name,a.due);
        INSERT INTO publication_f6.event(target,due,at,kind) VALUES(target_name,a.due,finish,'accepted');
    END LOOP;
END $history$;
-- Fixture-only temporary access to exact existing recording routines; remove
-- before the independent pre-candidate catalog pin. No change to migration ACL.
GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker;
GRANT EXECUTE ON FUNCTION publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),
    publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) TO catruler_queue_worker;

SELECT a.target,a.due,gen_random_uuid() invocation,r.attempt,a.owner,a.epoch,a.wall_group_id groupid,a.post_id,
    p.plan_hash,p.occurrence,p.source_sha,p.source_tree,p.installed_oci,r.caption_hash,w.reserved_at,w.finished_at,
    floor(extract(epoch FROM w.reserved_at))::bigint provider_date,
    sha256(string_agg(int8send(v.ref),''::bytea ORDER BY v.ordinal,v.n)) refs_digest
FROM publication_f6.appointment a JOIN publication_f6.vk_run r USING(target,due)
JOIN publication_f6.vk_identity_policy p USING(target,due)
JOIN publication_f6.vk_intent w USING(target,due)
CROSS JOIN LATERAL (SELECT i.ordinal,n,CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END ref
 FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n WHERE (i.target,i.due)=(a.target,a.due)) v
WHERE a.target='exact' AND w.stage='wall'
GROUP BY a.target,a.due,r.attempt,a.owner,a.epoch,a.wall_group_id,a.post_id,p.plan_hash,p.occurrence,p.source_sha,p.source_tree,p.installed_oci,r.caption_hash,w.reserved_at,w.finished_at \gset src_
SET SESSION AUTHORIZATION catruler_queue_worker;
SELECT publication_f6.reserve_vk_identity_read_v1(:'src_target',:'src_due',:'src_invocation',:'src_attempt',:'src_owner',:'src_epoch',:'src_groupid',:'src_post_id',:'src_plan_hash',:'src_occurrence',1::smallint,:'src_source_sha',:'src_source_tree',:'src_installed_oci') AS started \gset
SELECT publication_f6.record_vk_identity_v1(:'src_target',:'src_due',:'src_invocation',:'src_attempt',:'src_owner',:'src_epoch',:'src_groupid',:'src_post_id',:'src_plan_hash',:'src_occurrence',1::smallint,:'src_source_sha',:'src_source_tree',:'src_installed_oci',:'src_refs_digest'::bytea,
 ARRAY[-(:'src_groupid')::bigint,1,-(:'src_groupid')::bigint,2,-(:'src_groupid')::bigint,3,-(:'src_groupid')::bigint,4],
 'confirmed','exact_ref_match','exact_refs',:'src_reserved_at',:'src_finished_at',:'src_finished_at',:'started',clock_timestamp(),0,:'src_provider_date',15::smallint,:'src_caption_hash') AS recorded;
RESET SESSION AUTHORIZATION;

SELECT a.target,a.due,gen_random_uuid() invocation,r.attempt,a.owner,a.epoch,a.wall_group_id groupid,a.post_id,
    p.plan_hash,p.occurrence,p.source_sha,p.source_tree,p.installed_oci,r.caption_hash,w.reserved_at,w.finished_at,
    floor(extract(epoch FROM w.reserved_at))::bigint provider_date,
    sha256(string_agg(int8send(v.ref),''::bytea ORDER BY v.ordinal,v.n)) refs_digest
FROM publication_f6.appointment a JOIN publication_f6.vk_run r USING(target,due)
JOIN publication_f6.vk_identity_policy p USING(target,due)
JOIN publication_f6.vk_intent w USING(target,due)
CROSS JOIN LATERAL (SELECT i.ordinal,n,CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END ref
 FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n WHERE (i.target,i.due)=(a.target,a.due)) v
WHERE a.target='remap' AND w.stage='wall'
GROUP BY a.target,a.due,r.attempt,a.owner,a.epoch,a.wall_group_id,a.post_id,p.plan_hash,p.occurrence,p.source_sha,p.source_tree,p.installed_oci,r.caption_hash,w.reserved_at,w.finished_at \gset src_
SET SESSION AUTHORIZATION catruler_queue_worker;
SELECT publication_f6.reserve_vk_identity_read_v1(:'src_target',:'src_due',:'src_invocation',:'src_attempt',:'src_owner',:'src_epoch',:'src_groupid',:'src_post_id',:'src_plan_hash',:'src_occurrence',1::smallint,:'src_source_sha',:'src_source_tree',:'src_installed_oci') AS started \gset
SELECT publication_f6.record_vk_identity_v1(:'src_target',:'src_due',:'src_invocation',:'src_attempt',:'src_owner',:'src_epoch',:'src_groupid',:'src_post_id',:'src_plan_hash',:'src_occurrence',1::smallint,:'src_source_sha',:'src_source_tree',:'src_installed_oci',:'src_refs_digest'::bytea,
 ARRAY[-(:'src_groupid')::bigint,11,-(:'src_groupid')::bigint,2,-(:'src_groupid')::bigint,3,-(:'src_groupid')::bigint,4],
 'confirmed','unverified','refs_differ',:'src_reserved_at',:'src_finished_at',:'src_finished_at',:'started',clock_timestamp(),0,:'src_provider_date',15::smallint,:'src_caption_hash') AS recorded;
RESET SESSION AUTHORIZATION;

SELECT a.target,a.due,gen_random_uuid() invocation,r.attempt,a.owner,a.epoch,a.wall_group_id groupid,a.post_id,
    p.plan_hash,p.occurrence,p.source_sha,p.source_tree,p.installed_oci,r.caption_hash,w.reserved_at,w.finished_at,
    floor(extract(epoch FROM w.reserved_at))::bigint provider_date,
    sha256(string_agg(int8send(v.ref),''::bytea ORDER BY v.ordinal,v.n)) refs_digest
FROM publication_f6.appointment a JOIN publication_f6.vk_run r USING(target,due)
JOIN publication_f6.vk_identity_policy p USING(target,due)
JOIN publication_f6.vk_intent w USING(target,due)
CROSS JOIN LATERAL (SELECT i.ordinal,n,CASE n WHEN 1 THEN i.photo_owner ELSE i.photo_id END ref
 FROM publication_f6.vk_item i CROSS JOIN generate_series(1,2) n WHERE (i.target,i.due)=(a.target,a.due)) v
WHERE a.target='missing' AND w.stage='wall'
GROUP BY a.target,a.due,r.attempt,a.owner,a.epoch,a.wall_group_id,a.post_id,p.plan_hash,p.occurrence,p.source_sha,p.source_tree,p.installed_oci,r.caption_hash,w.reserved_at,w.finished_at \gset src_
SET SESSION AUTHORIZATION catruler_queue_worker;
SELECT publication_f6.reserve_vk_identity_read_v1(:'src_target',:'src_due',:'src_invocation',:'src_attempt',:'src_owner',:'src_epoch',:'src_groupid',:'src_post_id',:'src_plan_hash',:'src_occurrence',1::smallint,:'src_source_sha',:'src_source_tree',:'src_installed_oci') AS started \gset
SELECT publication_f6.record_vk_identity_v1(:'src_target',:'src_due',:'src_invocation',:'src_attempt',:'src_owner',:'src_epoch',:'src_groupid',:'src_post_id',:'src_plan_hash',:'src_occurrence',1::smallint,:'src_source_sha',:'src_source_tree',:'src_installed_oci',:'src_refs_digest'::bytea,
 ARRAY[-(:'src_groupid')::bigint,1,-(:'src_groupid')::bigint,2,-(:'src_groupid')::bigint,3,-(:'src_groupid')::bigint,4],
 'confirmed','exact_ref_match','exact_refs',:'src_reserved_at',:'src_finished_at',:'src_finished_at',:'started',clock_timestamp(),0,:'src_provider_date',15::smallint,:'src_caption_hash') AS recorded;
RESET SESSION AUTHORIZATION;

REVOKE EXECUTE ON FUNCTION publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),
    publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) FROM catruler_queue_worker;
REVOKE USAGE ON SCHEMA publication_f6 FROM catruler_queue_worker;
DO $$ BEGIN
 IF (SELECT count(*) FROM publication_f6.vk_identity_confirmed)<>3 THEN RAISE EXCEPTION 'synthetic identity fixture failed'; END IF;
END $$;
-- A genuine old valid-retired shape without an expiry_scope row: the
-- prospective new UUID must not collide with this historical occurrence.
INSERT INTO publication_f6.target(name,epoch,free_account,free_model,wall_group_id)
VALUES('old-retired',1,'synthetic-account','cf_flux_klein',999);
INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state)
VALUES('old-retired','2026-01-02 12:00+00','2026-01-02 11:50+00','2026-01-02 12:02+00','missed');
INSERT INTO publication_f6.runtime_arm VALUES('old-retired','2026-01-02 12:00+00',repeat('a',64),false);
INSERT INTO publication_f6.event(target,due,at,kind) VALUES
 ('old-retired','2026-01-02 12:00+00','2026-01-02 11:40+00','scheduled'),
 ('old-retired','2026-01-02 12:00+00','2026-01-02 12:02+00','missed');
INSERT INTO publication_f6.retired_control VALUES('old-retired','2026-01-02 12:00+00',repeat('a',64),
 '00000000-0000-4000-8000-000000000099','2026-01-02 12:03+00','pre_dispatch_unstarted');
DO $$ BEGIN
 IF NOT EXISTS (SELECT FROM publication_f6.retired_control_valid WHERE target='old-retired')
   OR EXISTS (SELECT FROM publication_f6.expiry_scope WHERE target='old-retired') THEN RAISE EXCEPTION 'exact legacy retirement fixture'; END IF;
END $$;
