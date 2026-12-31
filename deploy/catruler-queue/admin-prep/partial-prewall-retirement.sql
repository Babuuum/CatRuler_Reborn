-- Partial-prewall archive: additive exact terminal class, not a replay.
-- Offline candidate only. Production requires fresh independently verified
-- full source/receipt + actual history SHA and separate owner/checker authority.
BEGIN;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET LOCAL lock_timeout='3s'; SET LOCAL statement_timeout='5s';
SET LOCAL search_path=pg_catalog,pg_temp; SET LOCAL jit=off;
LOCK TABLE publication_f6.retired_control IN ACCESS EXCLUSIVE MODE NOWAIT;
DO $owner$
BEGIN
 IF current_user<>session_user OR session_user<>'catruler_pilot' OR pg_is_in_recovery()
   OR inet_server_addr() IS NOT NULL OR inet_client_addr() IS NOT NULL
   OR NOT EXISTS(SELECT FROM pg_roles WHERE rolname=session_user AND rolsuper)
   OR encode(sha256(convert_to(pg_get_viewdef('publication_f6.retired_control_valid'::regclass,true),'UTF8')),'hex')
      IS DISTINCT FROM '0dc4d3d3fb79e617f0b05a1c8cd3303d44fca965954eb3b6a530604db2836278'
   OR (SELECT encode(sha256(convert_to(jsonb_build_array('constraint','publication_f6','retired_control',conname,convalidated,pg_get_constraintdef(oid,true))::text,'UTF8')),'hex')
       FROM pg_constraint WHERE conrelid='publication_f6.retired_control'::regclass AND conname='retired_control_reason_check')
      IS DISTINCT FROM 'aea6eacd9ca2ab74949fa18d5c14aa926e63878587dd965a376009c292d56269'
   OR NOT EXISTS(SELECT FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
      WHERE c.oid='publication_f6.retired_control_valid'::regclass AND r.rolname='catruler_queue_admin')
   OR NOT EXISTS(SELECT FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
      WHERE c.oid='catruler_admin_prep.prewall_temp_admission_v1'::regclass AND r.rolname=session_user)
 THEN RAISE check_violation USING MESSAGE='partial prewall owner boundary'; END IF;
END $owner$;

-- Fixed network-order V3 envelope predicates are inlined in private candidate
-- view to keep public validity projection usable by incumbent queue_admin
-- without any additional function EXECUTE grant. Independent full stock
-- decoding and exact capsule digest are still required by future host.
CREATE VIEW catruler_admin_prep.prewall_partial_candidate_v1 AS
SELECT g.approval,g.occurrence,g.target,g.due,g.plan_hash,g.config_hash,
       g.group_id,g.epoch,g.account,g.model,g.worker,q.prepare_at,q.deadline,
       c.owner AS prep_owner,c.lease_until AS prep_lease,s.vk_owner,r.lease_until AS send_lease,r.attempt,
       i2.finished_at,i2.reserved_at
FROM catruler_admin_prep.grant_v1 g
JOIN publication_f6.expiry_scope q USING (target,due,plan_hash,occurrence)
JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
JOIN publication_f6.appointment a USING (target,due)
JOIN catruler_admin_prep.consumed_v1 c USING (approval)
JOIN catruler_admin_prep.send_admitted_v1 s USING (approval)
JOIN publication_f6.vk_run r USING (target,due)
JOIN publication_f6.vk_intent i1 ON (i1.target,i1.due,i1.attempt,i1.stage,i1.ordinal,i1.seq)=(r.target,r.due,r.attempt,'temp',1,1)
JOIN publication_f6.vk_intent is1 ON (is1.target,is1.due,is1.attempt,is1.stage,is1.ordinal,is1.seq)=(r.target,r.due,r.attempt,'save',1,1)
JOIN publication_f6.vk_intent i2 ON (i2.target,i2.due,i2.attempt,i2.stage,i2.ordinal,i2.seq)=(r.target,r.due,r.attempt,'temp',2,1)
WHERE g.target='catruler-pilot-live' AND g.due='2026-12-24 16:47:00+00'::timestamptz
  AND g.approval='61b002ac-ab90-4013-8664-22f602e15516'::uuid AND g.occurrence='fbbfa56d-060e-4f59-925f-0e8683ff57f4'::uuid
  AND g.plan_hash='6103fcb9df52ddb131f30d641ffce513b8c82599df849e23ae2631c51c5ba14c'
  AND g.source_sha='cfd3adba39c861106a7ca3e8a9b2cdef3a1e1cad'
  AND g.installed_oci='sha256:6105289eeb9df8e4d7e3ef4cac9c290f37250dd706c7343c3d75d1cf3a50a67f'
  AND (g.group_id,g.prepare_at,g.deadline)=(209710041,'2026-12-24 16:37:00+00'::timestamptz,'2026-12-24 16:52:00+00'::timestamptz)
  AND (g.epoch,g.prepare_at,g.deadline)=(q.epoch,q.prepare_at,q.deadline)
  AND (a.prepare_at,a.deadline,a.epoch,a.wall_group_id)=(g.prepare_at,g.deadline,g.epoch,g.group_id)
  AND a.state='upload_unknown' AND a.prepare_started AND a.prep_attempts=1
  AND NOT a.dispatch_started AND a.post_id IS NULL AND a.accepted_at IS NULL AND a.predecessor IS NULL AND a.bridge_refs IS NULL
  AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
  AND g.prepare_at<=c.claimed_at AND c.claimed_at<c.lease_until AND c.lease_until<=g.due
  AND c.owner<>s.vk_owner AND g.due<=s.admitted_at AND s.admitted_at<r.lease_until AND r.lease_until<=g.deadline
  AND (r.owner,r.epoch,r.group_id,r.lease_until)=(s.vk_owner,a.epoch,a.wall_group_id,a.lease_until)
  AND a.owner=s.vk_owner AND a.caption IS NOT NULL AND cardinality(a.frame_hashes)=4 AND array_position(a.frame_hashes,NULL) IS NULL AND (SELECT count(DISTINCT h) FROM unnest(a.frame_hashes) x(h))=4
  AND r.caption_hash='7d1109ea96349e61168a55df1450c599b9302735b79dfd180c30f7171d2c6b11'
  AND r.caption_hash=encode(sha256(convert_to(a.caption,'UTF8')),'hex')
  AND (i1.owner,i1.epoch)=(r.owner,r.epoch) AND (is1.owner,is1.epoch)=(r.owner,r.epoch) AND (i2.owner,i2.epoch)=(r.owner,r.epoch)
  AND (i1.reserved_at,i1.finished_at)=('2026-12-24 16:47:17.359207+00'::timestamptz,'2026-12-24 16:47:23.385523+00'::timestamptz)
  AND (is1.reserved_at,is1.finished_at)=('2026-12-24 16:47:23.392408+00'::timestamptz,'2026-12-24 16:47:24.353454+00'::timestamptz)
  AND (i2.reserved_at,i2.finished_at)=('2026-12-24 16:47:25.13313+00'::timestamptz,'2026-12-24 16:47:26.227413+00'::timestamptz)
  AND s.admitted_at<i1.reserved_at AND i1.finished_at<is1.reserved_at AND is1.finished_at<i2.reserved_at AND i2.finished_at<r.lease_until
  AND i1.outcome='ok' AND i1.grant_outcome='ok' AND i1.wire_started IS TRUE AND i1.post_id IS NULL AND i1.diagnostic_reason='success'
  AND is1.outcome='ok' AND is1.grant_outcome IS NULL AND is1.wire_started IS TRUE AND is1.post_id IS NULL AND is1.diagnostic_reason='success'
  AND i2.outcome='unknown' AND i2.grant_outcome='ok' AND i2.wire_started IS TRUE AND i2.post_id IS NULL AND i2.diagnostic_reason='ambiguous'
  AND CASE WHEN octet_length(i1.diagnostic_v3)=176 THEN (
      get_byte(i1.diagnostic_v3,0)=3
      AND get_byte(i1.diagnostic_v3,45)=2
      AND encode(sha256(substring(i1.diagnostic_v3 FROM 2 FOR 16)),'hex')='247a2faf51a2c3650d4592f0adf07982a5afd0a128f1913b6ffa761ee1088341'
      AND encode(sha256(i1.diagnostic_v3),'hex')='39255495dbd172d41a660511f87859fe9bc53caecbbc40f0fabe7f7e20111a71'
      AND substring(i1.diagnostic_v3 FROM 18 FOR 16)=uuid_send('fbbfa56d-060e-4f59-925f-0e8683ff57f4'::uuid)
      AND substring(i1.diagnostic_v3 FROM 34 FOR 8)=int8send(extract(epoch FROM '2026-12-24 16:47:00+00'::timestamptz)::bigint)
      AND substring(i1.diagnostic_v3 FROM 42 FOR 4)=int4send(0)
      AND substring(i1.diagnostic_v3 FROM 47 FOR 16)=uuid_send(i1.attempt)
      AND substring(i1.diagnostic_v3 FROM 63 FOR 16)=uuid_send(i1.owner)
      AND substring(i1.diagnostic_v3 FROM 79 FOR 8)=int8send(i1.epoch::bigint)
      AND get_byte(i1.diagnostic_v3,86)=1
      AND get_byte(i1.diagnostic_v3,87)=1
      AND get_byte(i1.diagnostic_v3,88)=1
      AND (get_byte(i1.diagnostic_v3,97)*256+get_byte(i1.diagnostic_v3,98))=200
      AND get_byte(i1.diagnostic_v3,99)=0
      AND (get_byte(i1.diagnostic_v3,96)&64)<>0
      AND get_byte(i1.diagnostic_v3,100)=0
      AND substring(i1.diagnostic_v3 FROM 102 FOR 8)=int8send(0)
      AND get_byte(i1.diagnostic_v3,109)=0
      AND get_byte(i1.diagnostic_v3,110)=0
      AND substring(i1.diagnostic_v3 FROM 112 FOR 16)=uuid_send(i1.attempt)
      AND substring(i1.diagnostic_v3 FROM 128 FOR 16)=uuid_send(i1.owner)
      AND substring(i1.diagnostic_v3 FROM 144 FOR 8)=int8send(i1.epoch::bigint)
      AND get_byte(i1.diagnostic_v3,151)=1
      AND get_byte(i1.diagnostic_v3,152)=1
      AND get_byte(i1.diagnostic_v3,153)=2
      AND (get_byte(i1.diagnostic_v3,162)*256+get_byte(i1.diagnostic_v3,163))=200
      AND get_byte(i1.diagnostic_v3,164)=0
      AND (get_byte(i1.diagnostic_v3,161)&64)<>0
      AND get_byte(i1.diagnostic_v3,165)=0
      AND substring(i1.diagnostic_v3 FROM 167 FOR 8)=int8send(0)
      AND get_byte(i1.diagnostic_v3,174)=0
      AND get_byte(i1.diagnostic_v3,175)=0) ELSE false END
  AND CASE WHEN octet_length(is1.diagnostic_v3)=111 THEN (
      get_byte(is1.diagnostic_v3,0)=3
      AND get_byte(is1.diagnostic_v3,45)=1
      AND encode(sha256(substring(is1.diagnostic_v3 FROM 2 FOR 16)),'hex')='247a2faf51a2c3650d4592f0adf07982a5afd0a128f1913b6ffa761ee1088341'
      AND encode(sha256(is1.diagnostic_v3),'hex')='71921b95c3e2f78993d8bac4c73c6c040829518d51ac722eeb7c66d51044f54d'
      AND substring(is1.diagnostic_v3 FROM 18 FOR 16)=uuid_send('fbbfa56d-060e-4f59-925f-0e8683ff57f4'::uuid)
      AND substring(is1.diagnostic_v3 FROM 34 FOR 8)=int8send(extract(epoch FROM '2026-12-24 16:47:00+00'::timestamptz)::bigint)
      AND substring(is1.diagnostic_v3 FROM 42 FOR 4)=int4send(0)
      AND substring(is1.diagnostic_v3 FROM 47 FOR 16)=uuid_send(is1.attempt)
      AND substring(is1.diagnostic_v3 FROM 63 FOR 16)=uuid_send(is1.owner)
      AND substring(is1.diagnostic_v3 FROM 79 FOR 8)=int8send(is1.epoch::bigint)
      AND get_byte(is1.diagnostic_v3,86)=1
      AND get_byte(is1.diagnostic_v3,87)=1
      AND get_byte(is1.diagnostic_v3,88)=3
      AND (get_byte(is1.diagnostic_v3,97)*256+get_byte(is1.diagnostic_v3,98))=200
      AND get_byte(is1.diagnostic_v3,99)=0
      AND (get_byte(is1.diagnostic_v3,96)&64)<>0
      AND get_byte(is1.diagnostic_v3,100)=0
      AND substring(is1.diagnostic_v3 FROM 102 FOR 8)=int8send(0)
      AND get_byte(is1.diagnostic_v3,109)=0
      AND get_byte(is1.diagnostic_v3,110)=0) ELSE false END
  AND CASE WHEN octet_length(i2.diagnostic_v3)=176 THEN (
      get_byte(i2.diagnostic_v3,0)=3
      AND get_byte(i2.diagnostic_v3,45)=2
      AND encode(sha256(substring(i2.diagnostic_v3 FROM 2 FOR 16)),'hex')='247a2faf51a2c3650d4592f0adf07982a5afd0a128f1913b6ffa761ee1088341'
      AND encode(sha256(i2.diagnostic_v3),'hex')='b9db32ec640049caf03294d8b8d71bde71a7503ad44ff3c9f2b7e644ff51a722'
      AND substring(i2.diagnostic_v3 FROM 18 FOR 16)=uuid_send('fbbfa56d-060e-4f59-925f-0e8683ff57f4'::uuid)
      AND substring(i2.diagnostic_v3 FROM 34 FOR 8)=int8send(extract(epoch FROM '2026-12-24 16:47:00+00'::timestamptz)::bigint)
      AND substring(i2.diagnostic_v3 FROM 42 FOR 4)=int4send(0)
      AND substring(i2.diagnostic_v3 FROM 47 FOR 16)=uuid_send(i2.attempt)
      AND substring(i2.diagnostic_v3 FROM 63 FOR 16)=uuid_send(i2.owner)
      AND substring(i2.diagnostic_v3 FROM 79 FOR 8)=int8send(i2.epoch::bigint)
      AND get_byte(i2.diagnostic_v3,86)=2
      AND get_byte(i2.diagnostic_v3,87)=1
      AND get_byte(i2.diagnostic_v3,88)=1
      AND (get_byte(i2.diagnostic_v3,97)*256+get_byte(i2.diagnostic_v3,98))=200
      AND get_byte(i2.diagnostic_v3,99)=0
      AND (get_byte(i2.diagnostic_v3,96)&64)<>0
      AND get_byte(i2.diagnostic_v3,100)=0
      AND substring(i2.diagnostic_v3 FROM 102 FOR 8)=int8send(0)
      AND get_byte(i2.diagnostic_v3,109)=0
      AND get_byte(i2.diagnostic_v3,110)=0
      AND substring(i2.diagnostic_v3 FROM 112 FOR 16)=uuid_send(i2.attempt)
      AND substring(i2.diagnostic_v3 FROM 128 FOR 16)=uuid_send(i2.owner)
      AND substring(i2.diagnostic_v3 FROM 144 FOR 8)=int8send(i2.epoch::bigint)
      AND get_byte(i2.diagnostic_v3,151)=2
      AND get_byte(i2.diagnostic_v3,152)=1
      AND get_byte(i2.diagnostic_v3,153)=2
      AND (get_byte(i2.diagnostic_v3,162)*256+get_byte(i2.diagnostic_v3,163))=405
      AND get_byte(i2.diagnostic_v3,164)=1
      AND (get_byte(i2.diagnostic_v3,161)&64)<>0
      AND get_byte(i2.diagnostic_v3,165)=0
      AND substring(i2.diagnostic_v3 FROM 167 FOR 8)=int8send(0)
      AND get_byte(i2.diagnostic_v3,174)=0
      AND get_byte(i2.diagnostic_v3,175)=0
      AND substring(i2.diagnostic_v3 FROM 155 FOR 4)=int4send(190)
      AND (get_byte(i2.diagnostic_v3,160)&3)=3
      AND (get_byte(i2.diagnostic_v3,160)&12)=0) ELSE false END
  AND (SELECT count(*) FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))=3
  AND NOT EXISTS (SELECT FROM catruler_admin_prep.revoked_v1 x WHERE x.approval=g.approval)
  AND NOT EXISTS (SELECT FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.expiry_audit x WHERE (x.target,x.due)=(a.target,a.due))
  AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(a.target,a.due))
  AND (SELECT count(*) FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))=4
  AND EXISTS (SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due,x.ordinal)=(a.target,a.due,1)
       AND x.saved AND x.photo_owner<>0 AND x.photo_id>0 AND x.requires_access_key IS NOT NULL)
  AND NOT EXISTS (SELECT FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due)
       AND (x.frame_hash IS DISTINCT FROM a.frame_hashes[x.ordinal] OR (x.ordinal<>1 AND (x.saved OR num_nonnulls(x.photo_owner,x.photo_id,x.requires_access_key)<>0))))
  AND NOT EXISTS(SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(a.target,a.due) AND x.state='reserved')
  AND (SELECT count(*) FROM publication_f6.generation_item x WHERE (x.target,x.due)=(a.target,a.due))=5
  AND NOT EXISTS (SELECT FROM publication_f6.generation_item x WHERE (x.target,x.due)=(a.target,a.due) AND (
        x.status<>'ready' OR x.reserved_owner IS DISTINCT FROM c.owner OR x.reserved_at IS NULL OR x.reserved_at<c.claimed_at OR x.reserved_at>=c.lease_until
        OR x.utc_day IS DISTINCT FROM g.utc_day OR x.account<>g.account OR x.payload_hash IS DISTINCT FROM CASE WHEN x.ordinal=0 THEN r.caption_hash ELSE a.frame_hashes[x.ordinal] END))
  AND (SELECT array_agg(x.seq ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due))=ARRAY[27,28,29,30,31,32]::bigint[]
  AND (SELECT array_agg(x.kind ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due))=ARRAY['scheduled','preparing','prepare_started','ready','uploading','upload_unknown']::text[]
  AND EXISTS (SELECT FROM publication_f6.event x WHERE (x.target,x.due,x.seq)=(a.target,a.due,32) AND x.at=i2.finished_at)
  AND NOT EXISTS (SELECT FROM publication_f6.event x WHERE (x.target,x.due)=(a.target,a.due) AND (x.at>i2.finished_at OR x.diagnostic_v3 IS NOT NULL));

CREATE TABLE catruler_admin_prep.prewall_partial_admission_v1 (
    approval uuid PRIMARY KEY REFERENCES catruler_admin_prep.consumed_v1(approval),
    occurrence uuid NOT NULL UNIQUE,
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL,
    config_hash text NOT NULL,
    prep_owner uuid NOT NULL,
    prep_lease timestamptz NOT NULL,
    vk_owner uuid NOT NULL,
    send_lease timestamptz NOT NULL,
    attempt uuid NOT NULL,
    history_sha text NOT NULL CHECK (history_sha ~ '^[0-9a-f]{64}$'),
    owner_scope_sha text NOT NULL CHECK (owner_scope_sha ~ '^[0-9a-f]{64}$'),
    checker_scope_sha text NOT NULL CHECK (checker_scope_sha ~ '^[0-9a-f]{64}$'),
    after_restore_sha text NOT NULL CHECK (after_restore_sha ~ '^[0-9a-f]{64}$'),
    db_marker_sha text NOT NULL CHECK (db_marker_sha ~ '^[0-9a-f]{64}$'),
    admitted_by name NOT NULL CHECK (admitted_by='catruler_pilot'),
    quiescence_at timestamptz NOT NULL,
    admitted_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    UNIQUE (target,due), UNIQUE (approval,owner_scope_sha,checker_scope_sha,after_restore_sha,history_sha),
    FOREIGN KEY (target,due,plan_hash) REFERENCES publication_f6.runtime_arm(target,due,plan_hash),
    CHECK (owner_scope_sha NOT IN (checker_scope_sha,after_restore_sha,history_sha,db_marker_sha)
       AND checker_scope_sha NOT IN (after_restore_sha,history_sha,db_marker_sha)
       AND after_restore_sha NOT IN (history_sha,db_marker_sha) AND history_sha<>db_marker_sha),
    CHECK (quiescence_at<=admitted_at AND admitted_at<expires_at
       AND expires_at<=quiescence_at+interval '5 minutes')
);
CREATE TRIGGER prewall_partial_admission_append_only
BEFORE UPDATE OR DELETE ON catruler_admin_prep.prewall_partial_admission_v1
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();

CREATE TABLE catruler_admin_prep.prewall_partial_archive_v1 (
    approval uuid PRIMARY KEY,
    owner_scope_sha text NOT NULL,
    checker_scope_sha text NOT NULL,
    after_restore_sha text NOT NULL,
    history_sha text NOT NULL,
    retired_at timestamptz NOT NULL,
    actor name NOT NULL CHECK (actor='catruler_queue_admin'),
    FOREIGN KEY(approval,owner_scope_sha,checker_scope_sha,after_restore_sha,history_sha)
      REFERENCES catruler_admin_prep.prewall_partial_admission_v1
       (approval,owner_scope_sha,checker_scope_sha,after_restore_sha,history_sha)
);
CREATE TRIGGER prewall_partial_archive_append_only
BEFORE UPDATE OR DELETE ON catruler_admin_prep.prewall_partial_archive_v1
FOR EACH ROW EXECUTE FUNCTION catruler_admin_prep.append_only_v1();

-- A bounded immutable occurrence projection; no output contains protected payloads.
CREATE VIEW catruler_admin_prep.prewall_partial_history_v1 AS
 SELECT c.target,c.due,encode(sha256(convert_to(jsonb_build_object(
   'candidate',jsonb_build_array(c.approval,c.occurrence,c.target,c.due AT TIME ZONE 'UTC',c.plan_hash,c.config_hash,c.group_id,c.epoch,c.account,c.model,c.worker,c.prepare_at AT TIME ZONE 'UTC',c.deadline AT TIME ZONE 'UTC',c.prep_owner,c.prep_lease AT TIME ZONE 'UTC',c.vk_owner,c.send_lease AT TIME ZONE 'UTC',c.attempt,c.finished_at AT TIME ZONE 'UTC',c.reserved_at AT TIME ZONE 'UTC'),
   'appointment',(SELECT jsonb_build_array(x.target,x.due AT TIME ZONE 'UTC',
      x.prepare_at AT TIME ZONE 'UTC',x.deadline AT TIME ZONE 'UTC',x.predecessor AT TIME ZONE 'UTC',
      x.state,x.owner,x.epoch,x.lease_until AT TIME ZONE 'UTC',x.prep_attempts,x.frame_hashes,
      x.prepare_started,x.dispatch_started,x.wall_group_id,x.accepted_at AT TIME ZONE 'UTC',x.post_id)
    FROM publication_f6.appointment x WHERE (x.target,x.due)=(c.target,c.due)),
   'events',(SELECT jsonb_agg(jsonb_build_array(x.seq,x.target,x.due AT TIME ZONE 'UTC',x.at AT TIME ZONE 'UTC',x.kind,encode(sha256(x.diagnostic_v3),'hex')) ORDER BY x.seq) FROM publication_f6.event x WHERE (x.target,x.due)=(c.target,c.due)),
   'generation',(SELECT jsonb_agg(jsonb_build_array(x.ordinal,x.recipe_hash,x.account,x.route,x.model,x.seed,x.status,x.reserved_at AT TIME ZONE 'UTC',x.utc_day,x.reserved_owner,x.payload_hash,encode(sha256(convert_to(x.prompt,'UTF8')),'hex')) ORDER BY x.ordinal) FROM publication_f6.generation_item x WHERE (x.target,x.due)=(c.target,c.due)),
   'generation_diagnostic',(SELECT jsonb_agg(jsonb_build_array(x.ordinal,x.claim_owner,x.observed_at AT TIME ZONE 'UTC',x.stage,x.reason,x.handler_entered,x.http_status) ORDER BY x.ordinal,x.claim_owner) FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(c.target,c.due)),
   'caption_attempt',(SELECT jsonb_agg(jsonb_build_array(x.ordinal,x.rank,x.profile_hash,x.recipe_hash,x.route,x.provider,x.account_ref,x.model,x.owner,x.reserved_at AT TIME ZONE 'UTC',x.valid_until AT TIME ZONE 'UTC',x.state,x.finished_at AT TIME ZONE 'UTC',x.stage,x.reason,x.handler_entered,x.http_status,x.atomic_rank0) ORDER BY x.rank) FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(c.target,c.due)),
   'vk_run',(SELECT jsonb_build_array(x.attempt,x.lease_until AT TIME ZONE 'UTC',x.owner,x.epoch,x.group_id,x.caption_hash) FROM publication_f6.vk_run x WHERE (x.target,x.due)=(c.target,c.due)),
   'vk_items',(SELECT jsonb_agg(jsonb_build_array(x.ordinal,x.frame_hash,x.saved,x.photo_owner,x.photo_id,x.requires_access_key) ORDER BY x.ordinal) FROM publication_f6.vk_item x WHERE (x.target,x.due)=(c.target,c.due)),
   'vk_intent',(SELECT jsonb_agg(jsonb_build_array(x.stage,x.ordinal,x.seq,x.attempt,x.owner,x.epoch,x.reserved_at AT TIME ZONE 'UTC',x.finished_at AT TIME ZONE 'UTC',x.outcome,x.grant_outcome,x.wire_started,x.post_id,x.diagnostic_reason,encode(sha256(x.diagnostic_v3),'hex')) ORDER BY x.reserved_at,x.stage,x.ordinal,x.seq) FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(c.target,c.due)),
   'expiry_scope',(SELECT jsonb_build_array(x.target,x.due AT TIME ZONE 'UTC',x.plan_hash,x.occurrence,x.epoch,x.prepare_at AT TIME ZONE 'UTC',x.deadline AT TIME ZONE 'UTC') FROM publication_f6.expiry_scope x WHERE (x.target,x.due)=(c.target,c.due)),
   'grant',(SELECT jsonb_build_array(x.approval,x.occurrence,x.epoch,x.group_id,x.account,x.model,x.source_sha,x.installed_oci,x.config_hash,x.plan_hash,x.worker,x.utc_day,x.expires_at AT TIME ZONE 'UTC',x.issued_at AT TIME ZONE 'UTC',x.issuer) FROM catruler_admin_prep.grant_v1 x WHERE (x.target,x.due)=(c.target,c.due)),
   'consume',(SELECT jsonb_build_array(x.approval,x.owner,x.claimed_at AT TIME ZONE 'UTC',x.lease_until AT TIME ZONE 'UTC',x.claim_tx) FROM catruler_admin_prep.consumed_v1 x WHERE x.approval=c.approval),
   'send',(SELECT jsonb_build_array(x.approval,x.vk_owner,x.admitted_at AT TIME ZONE 'UTC',x.claim_tx) FROM catruler_admin_prep.send_admitted_v1 x WHERE x.approval=c.approval)
 )::text,'UTF8')),'hex') AS history_sha
 FROM catruler_admin_prep.prewall_partial_candidate_v1 c
 WHERE (SELECT count(*) FROM publication_f6.event x WHERE (x.target,x.due)=(c.target,c.due)) =6;

CREATE FUNCTION catruler_admin_prep.prewall_partial_history_sha_v1(p_target text,p_due timestamptz)
RETURNS text LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
 SELECT h.history_sha FROM catruler_admin_prep.prewall_partial_history_v1 h
 WHERE (h.target,h.due)=(p_target,p_due)
$$;

ALTER TABLE publication_f6.retired_control
  DROP CONSTRAINT retired_control_reason_check,
  ADD CONSTRAINT retired_control_reason_check CHECK
     (reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved','admin_prep_consumed_unstarted',
       'admin_prep_phase_order_missed','prewall_temp_upload_unknown_quarantined','prewall_partial_upload_unknown_quarantined'));

CREATE VIEW catruler_admin_prep.prewall_partial_valid_v1 AS
SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
FROM publication_f6.retired_control r
JOIN publication_f6.runtime_arm a USING(target,due,plan_hash)
JOIN catruler_admin_prep.prewall_partial_admission_v1 p USING(target,due,plan_hash,occurrence)
JOIN catruler_admin_prep.prewall_partial_archive_v1 x
  USING(approval,owner_scope_sha,checker_scope_sha,after_restore_sha,history_sha)
JOIN catruler_admin_prep.prewall_partial_candidate_v1 c USING(approval,occurrence,target,due,plan_hash,config_hash,
  prep_owner,prep_lease,vk_owner,send_lease,attempt)
WHERE NOT a.enabled AND r.retired_at=x.retired_at AND r.retired_at>greatest(c.deadline,c.prep_lease,c.send_lease)
  AND r.reason='prewall_partial_upload_unknown_quarantined'
  AND EXISTS (SELECT FROM catruler_admin_prep.prewall_partial_history_v1 h
    WHERE (h.target,h.due,h.history_sha)=(r.target,r.due,x.history_sha));

CREATE OR REPLACE VIEW publication_f6.retired_control_valid AS
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.retire_control_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='missed'
      AND r.retired_at>=safe.deadline AND r.reason='pre_dispatch_unstarted'
    UNION ALL
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.generation_quarantine_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='prep_unknown'
      AND r.retired_at>=greatest(safe.deadline,safe.lease_until)
      AND r.reason='prepublication_generation_unresolved'
    UNION ALL
    SELECT target,due,plan_hash,occurrence,retired_at
    FROM catruler_admin_prep.unstarted_valid_v1
    UNION ALL
    SELECT target,due,plan_hash,occurrence,retired_at
    FROM catruler_admin_prep.admin02_valid_v1
    UNION ALL
    SELECT target,due,plan_hash,occurrence,retired_at
    FROM catruler_admin_prep.prewall_temp_valid_v1
    UNION ALL
    SELECT target,due,plan_hash,occurrence,retired_at
    FROM catruler_admin_prep.prewall_partial_valid_v1;

CREATE FUNCTION catruler_admin_prep.prewall_partial_lock_v1(p_target text,p_due timestamptz)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF NOT (p_target='catruler-pilot-live' AND p_due='2026-12-24 16:47:00+00'::timestamptz)
    OR current_setting('transaction_isolation')<>'read committed' THEN RETURN false; END IF;
 PERFORM 1 FROM publication_f6.target WHERE name=p_target FOR UPDATE NOWAIT;
 IF NOT FOUND THEN RETURN false; END IF;
 IF NOT pg_try_advisory_xact_lock(publication_f6.expiry_key(p_target,p_due)) THEN RETURN false; END IF;
 PERFORM FROM publication_f6.runtime_arm a JOIN publication_f6.appointment b USING(target,due)
   WHERE (a.target,a.due)=(p_target,p_due) AND a.enabled FOR UPDATE OF a,b NOWAIT;
 IF NOT FOUND THEN RETURN false; END IF;
 LOCK TABLE publication_f6.appointment,publication_f6.runtime_arm,publication_f6.expiry_scope,
   publication_f6.expiry_audit,publication_f6.retired_control,publication_f6.event,
   publication_f6.generation_item,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,
   publication_f6.fixture_item,publication_f6.vk_verify_observation,publication_f6.caption_attempt,publication_f6.generation_diagnostic,publication_f6.free_policy,publication_f6.prep_budget,
   catruler_admin_prep.grant_v1,catruler_admin_prep.consumed_v1,
   catruler_admin_prep.revoked_v1,catruler_admin_prep.send_admitted_v1,
   catruler_admin_prep.unstarted_admission_v1,catruler_admin_prep.unstarted_retirement_v1,
   catruler_admin_prep.admin02_admission_v1,catruler_admin_prep.admin02_retirement_v1,
   catruler_admin_prep.prewall_temp_admission_v1,catruler_admin_prep.prewall_temp_archive_v1,
   catruler_admin_prep.prewall_partial_admission_v1,catruler_admin_prep.prewall_partial_archive_v1
   IN SHARE ROW EXCLUSIVE MODE NOWAIT;
 RETURN true;
END
$$;

CREATE FUNCTION catruler_admin_prep.prewall_partial_current_v1(p_target text,p_due timestamptz,p_marker text)
RETURNS boolean LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
 WITH prior_valid AS MATERIALIZED (SELECT target,due,plan_hash,occurrence,retired_at FROM publication_f6.retired_control_valid WHERE target=p_target AND due<p_due)
 SELECT current_database()='catruler_queue' AND NOT pg_is_in_recovery()
    AND p_marker ~ '^[0-9a-f]{64}$'
    AND p_marker=(SELECT encode(sha256(convert_to(shobj_description(d.oid,'pg_database'),'UTF8')),'hex')
                   FROM pg_database d WHERE d.datname=current_database())
    AND EXISTS (SELECT FROM catruler_admin_prep.prewall_partial_candidate_v1 c
      JOIN publication_f6.target t ON t.name=c.target
      WHERE (c.target,c.due)=(p_target,p_due) AND t.armed AND t.legacy_stopped AND t.restore_verified
        AND NOT t.bridge_fixture AND (t.epoch,t.wall_group_id,t.free_account,t.free_model)=
          (c.epoch,c.group_id,c.account,c.model)
        AND clock_timestamp()>greatest(c.deadline,c.send_lease,c.prep_lease))
    AND NOT EXISTS (SELECT FROM publication_f6.generation_item i
       WHERE (i.target,i.due)=(p_target,p_due) AND i.payload_hash IS DISTINCT FROM encode(sha256(i.payload),'hex'))
    AND (SELECT count(*) FROM publication_f6.runtime_arm a WHERE a.enabled)=1
    AND (SELECT count(*) FROM prior_valid v WHERE v.target=p_target)=9
    AND (SELECT count(*) FROM publication_f6.appointment a WHERE a.target=p_target AND a.due<p_due)=9
    AND (SELECT count(*) FROM publication_f6.retired_control r WHERE r.target=p_target AND r.due<p_due)=9
    AND NOT EXISTS(SELECT FROM publication_f6.retired_control r WHERE r.target=p_target AND r.due<p_due AND NOT (SELECT count(*)=1 AND coalesce(bool_and((v.plan_hash,v.occurrence,v.retired_at)=(r.plan_hash,r.occurrence,r.retired_at)),false) FROM prior_valid v WHERE (v.target,v.due)=(r.target,r.due)))
    AND NOT EXISTS(SELECT FROM publication_f6.retired_control r WHERE (r.target,r.due)=(p_target,p_due))
    AND EXISTS(SELECT FROM catruler_admin_prep.prewall_partial_candidate_v1 c JOIN publication_f6.free_policy f ON f.account=c.account WHERE (c.target,c.due)=(p_target,p_due) AND f.daily_prep_limit=4 AND NOT EXISTS(SELECT FROM publication_f6.prep_budget b WHERE b.account=c.account AND b.utc_day=(c.due AT TIME ZONE 'UTC')::date))
    AND NOT EXISTS (
      SELECT FROM publication_f6.appointment a
      WHERE a.target=p_target AND (a.predecessor=p_due OR a.due>p_due OR (a.due<p_due AND NOT EXISTS
        (SELECT FROM prior_valid v WHERE (v.target,v.due)=(a.target,a.due))))
    )
    AND NOT EXISTS (
      SELECT FROM publication_f6.runtime_arm a
      LEFT JOIN publication_f6.appointment b USING(target,due)
      LEFT JOIN publication_f6.expiry_scope s USING(target,due,plan_hash)
      WHERE a.target=p_target AND (b.due IS NULL OR a.due>p_due OR (a.due<p_due AND a.enabled) OR (s.due IS NULL AND NOT (
        a.due<p_due AND NOT a.enabled AND EXISTS (
          SELECT FROM publication_f6.retired_control r
          WHERE (r.target,r.due,r.plan_hash)=(a.target,a.due,a.plan_hash)
            AND r.reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved')
            AND (SELECT count(*)=1 AND coalesce(bool_and((v.plan_hash,v.occurrence,v.retired_at)=
                      (r.plan_hash,r.occurrence,r.retired_at)),false)
                 FROM prior_valid v WHERE (v.target,v.due)=(r.target,r.due))
        )
      )))
    )
    AND NOT EXISTS (
      SELECT FROM publication_f6.expiry_scope s LEFT JOIN publication_f6.runtime_arm a USING(target,due,plan_hash)
      WHERE s.target=p_target AND (a.due IS NULL OR s.due>p_due)
    )
$$;
CREATE FUNCTION catruler_admin_prep.admit_prewall_partial_v1(
    p_config text,p_prep_owner uuid,p_prep_lease timestamptz,p_vk_owner uuid,p_send_lease timestamptz,
    p_attempt uuid,p_history text,p_owner text,p_checker text,p_restore text,p_marker text,
    p_quiescence timestamptz,p_expires timestamptz)
RETURNS boolean LANGUAGE plpgsql
SET search_path=pg_catalog,pg_temp SET lock_timeout='3s' SET statement_timeout='5s' AS $$
DECLARE
 v_target constant text := 'catruler-pilot-live';
 v_due constant timestamptz := '2026-12-24 16:47:00+00';
 v_now timestamptz;
BEGIN
 IF current_user<>session_user OR session_user<>'catruler_pilot'
    OR inet_server_addr() IS NOT NULL OR inet_client_addr() IS NOT NULL
    OR p_history IS NULL OR p_history !~ '^[0-9a-f]{64}$' OR p_quiescence IS NULL OR p_expires IS NULL
    OR NOT coalesce(catruler_admin_prep.prewall_partial_lock_v1(v_target,v_due),false)
    OR NOT coalesce(catruler_admin_prep.prewall_partial_current_v1(v_target,v_due,p_marker),false)
 THEN RETURN false; END IF;
 v_now:=clock_timestamp();
 IF NOT (p_quiescence<=v_now AND v_now<p_expires AND p_expires<=p_quiescence+interval '5 minutes') THEN RETURN false; END IF;
 IF NOT EXISTS (
    SELECT FROM catruler_admin_prep.prewall_partial_candidate_v1 c WHERE (c.target,c.due)=(v_target,v_due)
      AND (c.config_hash,c.prep_owner,c.prep_lease,c.vk_owner,c.send_lease,c.attempt)=
          (p_config,p_prep_owner,p_prep_lease,p_vk_owner,p_send_lease,p_attempt)
      AND greatest(c.deadline,c.prep_lease,c.send_lease)<p_quiescence
      AND c.finished_at<p_quiescence)
    OR p_history IS DISTINCT FROM catruler_admin_prep.prewall_partial_history_sha_v1(v_target,v_due)
 THEN RETURN false; END IF;
 INSERT INTO catruler_admin_prep.prewall_partial_admission_v1
 SELECT c.approval,c.occurrence,c.target,c.due,c.plan_hash,c.config_hash,c.prep_owner,
        c.prep_lease,c.vk_owner,c.send_lease,c.attempt,p_history,p_owner,p_checker,p_restore,p_marker,
        session_user,p_quiescence,v_now,p_expires
 FROM catruler_admin_prep.prewall_partial_candidate_v1 c WHERE (c.target,c.due)=(v_target,v_due)
 ON CONFLICT DO NOTHING;
 RETURN FOUND;
END
$$;

CREATE FUNCTION catruler_admin_prep.archive_prewall_partial_v1(p_owner text,p_checker text,p_restore text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,pg_temp SET lock_timeout='3s' SET statement_timeout='5s' AS $$
DECLARE
 v_target constant text := 'catruler-pilot-live';
 v_due constant timestamptz := '2026-12-24 16:47:00+00';
 p catruler_admin_prep.prewall_partial_admission_v1%ROWTYPE;
 v_now timestamptz;
 v_rows integer; v_prior_valid text; v_after_prior text; v_total bigint; v_exact_new bigint;
BEGIN
 IF session_user<>'catruler_queue_admin'
    OR NOT coalesce(catruler_admin_prep.prewall_partial_lock_v1(v_target,v_due),false) THEN RETURN false; END IF;
 SELECT * INTO p FROM catruler_admin_prep.prewall_partial_admission_v1
 WHERE (target,due,owner_scope_sha,checker_scope_sha,after_restore_sha)=(v_target,v_due,p_owner,p_checker,p_restore);
 IF NOT FOUND OR NOT coalesce(catruler_admin_prep.prewall_partial_current_v1(v_target,v_due,p.db_marker_sha),false)
    OR p.history_sha IS DISTINCT FROM catruler_admin_prep.prewall_partial_history_sha_v1(v_target,v_due)
 THEN RETURN false; END IF;
 v_now:=clock_timestamp();
 IF NOT (p.admitted_at<=v_now AND v_now<p.expires_at) THEN RETURN false; END IF;
 v_prior_valid:=(SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(v.target,v.due AT TIME ZONE 'UTC',v.plan_hash,v.occurrence,v.retired_at AT TIME ZONE 'UTC') ORDER BY v.due)::text,'UTF8')),'hex') FROM publication_f6.retired_control_valid v WHERE v.target=v_target AND v.due<v_due);
 IF v_prior_valid IS NULL THEN RETURN false; END IF;
 INSERT INTO publication_f6.retired_control(target,due,plan_hash,occurrence,retired_at,reason)
 VALUES (p.target,p.due,p.plan_hash,p.occurrence,v_now,'prewall_partial_upload_unknown_quarantined');
 INSERT INTO catruler_admin_prep.prewall_partial_archive_v1
 VALUES (p.approval,p.owner_scope_sha,p.checker_scope_sha,p.after_restore_sha,p.history_sha,v_now,session_user);
 UPDATE publication_f6.runtime_arm SET enabled=false WHERE (target,due,plan_hash)=(p.target,p.due,p.plan_hash) AND enabled;
 GET DIAGNOSTICS v_rows=ROW_COUNT;
 WITH v AS MATERIALIZED (SELECT target,due,plan_hash,occurrence,retired_at FROM publication_f6.retired_control_valid WHERE target=v_target)
 SELECT encode(sha256(convert_to((jsonb_agg(jsonb_build_array(v.target,v.due AT TIME ZONE 'UTC',v.plan_hash,v.occurrence,v.retired_at AT TIME ZONE 'UTC') ORDER BY v.due) FILTER(WHERE v.due<v_due))::text,'UTF8')),'hex'),
        count(*), count(*) FILTER(WHERE (v.target,v.due,v.plan_hash,v.occurrence,v.retired_at)=(p.target,p.due,p.plan_hash,p.occurrence,v_now))
 INTO v_after_prior,v_total,v_exact_new FROM v;
 IF v_rows<>1 OR v_prior_valid IS DISTINCT FROM v_after_prior OR v_total<>10 OR v_exact_new<>1
 THEN RAISE check_violation USING MESSAGE='prewall archive invariant'; END IF;
 RETURN true;
END
$$;

CREATE FUNCTION catruler_admin_prep.confirm_prewall_partial_v1(p_owner text,p_checker text,p_restore text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
 SELECT session_user='catruler_queue_admin' AND EXISTS (
   SELECT FROM catruler_admin_prep.prewall_partial_valid_v1 v
   JOIN catruler_admin_prep.prewall_partial_admission_v1 p USING(target,due,plan_hash,occurrence)
   WHERE (p.owner_scope_sha,p.checker_scope_sha,p.after_restore_sha)=(p_owner,p_checker,p_restore)
 )
$$;

REVOKE ALL ON catruler_admin_prep.prewall_partial_admission_v1,
  catruler_admin_prep.prewall_partial_archive_v1,catruler_admin_prep.prewall_partial_candidate_v1,
  catruler_admin_prep.prewall_partial_valid_v1,catruler_admin_prep.prewall_partial_history_v1 FROM PUBLIC,catruler_queue_admin;
-- Incumbent owner of retired_control_valid must see exactly its new five-field
-- union member, already visible in the stock view. Never grant private witnesses.
GRANT SELECT ON catruler_admin_prep.prewall_partial_valid_v1 TO catruler_queue_admin;
REVOKE ALL ON FUNCTION catruler_admin_prep.prewall_partial_history_sha_v1(text,timestamptz),
  catruler_admin_prep.prewall_partial_lock_v1(text,timestamptz),
  catruler_admin_prep.prewall_partial_current_v1(text,timestamptz,text),
  catruler_admin_prep.admit_prewall_partial_v1(text,uuid,timestamptz,uuid,timestamptz,uuid,text,text,text,text,text,timestamptz,timestamptz),
  catruler_admin_prep.archive_prewall_partial_v1(text,text,text),
  catruler_admin_prep.confirm_prewall_partial_v1(text,text,text) FROM PUBLIC,catruler_queue_admin;
GRANT EXECUTE ON FUNCTION catruler_admin_prep.archive_prewall_partial_v1(text,text,text),
  catruler_admin_prep.confirm_prewall_partial_v1(text,text,text) TO catruler_queue_admin;

DO $acl$
DECLARE queue_admin oid;
BEGIN
 SELECT oid INTO STRICT queue_admin FROM pg_roles WHERE rolname='catruler_queue_admin';
 IF EXISTS (SELECT FROM pg_class c CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
  WHERE c.relnamespace='catruler_admin_prep'::regnamespace AND c.relname LIKE 'prewall_partial_%'
    AND a.grantee<>c.relowner AND NOT (
      c.relname='prewall_partial_valid_v1' AND a.grantee=queue_admin
      AND a.privilege_type='SELECT' AND NOT a.is_grantable)) OR NOT EXISTS (
   SELECT FROM pg_class c CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a
   WHERE c.oid='catruler_admin_prep.prewall_partial_valid_v1'::regclass AND a.grantee=queue_admin
      AND a.privilege_type='SELECT' AND NOT a.is_grantable) OR EXISTS (
  SELECT FROM pg_proc p CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
  WHERE p.pronamespace='catruler_admin_prep'::regnamespace
    AND (p.proname LIKE 'prewall_partial_%' OR p.proname IN ('admit_prewall_partial_v1','archive_prewall_partial_v1','confirm_prewall_partial_v1'))
    AND a.grantee<>p.proowner AND NOT (p.proname IN ('archive_prewall_partial_v1','confirm_prewall_partial_v1')
        AND a.grantee=queue_admin AND a.privilege_type='EXECUTE' AND NOT a.is_grantable)
 ) THEN RAISE check_violation USING MESSAGE='prewall archive privilege drift'; END IF;
END
$acl$;
COMMIT;
