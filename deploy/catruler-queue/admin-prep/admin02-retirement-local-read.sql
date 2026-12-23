-- Fixed local DBA scope. Never report raw SQL, arguments or capsule.
BEGIN READ ONLY;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';
WITH hex AS MATERIALIZED (SELECT :'capsule'::text AS v),
normalized AS MATERIALIZED (
  SELECT CASE WHEN length(v) BETWEEN 2 AND 8192 AND length(v)%2=0 AND v~'^[0-9a-f]+$'
              THEN convert_from(decode(v,'hex'),'UTF8') ELSE NULL END AS raw FROM hex
), parsed AS MATERIALIZED (
  SELECT CASE WHEN octet_length(raw)=length(raw) AND raw~'^[ -~]+$'
                   AND raw IS JSON OBJECT WITH UNIQUE KEYS
              THEN raw::jsonb ELSE NULL END AS j FROM normalized
), exact AS MATERIALIZED (
  SELECT j FROM parsed WHERE j IS NOT NULL
    AND (SELECT array_agg(k ORDER BY k COLLATE "C") FROM jsonb_object_keys(j) AS keys(k))=
      ARRAY['approval','attestation','audit','authority_expires','claim','config','dba_identity_sha','due','lease','marker','marker_sha','occurrence','owner','owner_oid','plan','quiescence','role','scheduled','target']
    AND jsonb_typeof(j->'owner_oid')='number' AND (j->>'owner_oid')~'^[1-9][0-9]{0,9}$'
    AND NOT EXISTS (SELECT FROM jsonb_each(j) AS pair(k,v)
                    WHERE k<>'owner_oid' AND jsonb_typeof(v)<>'string')
    AND j->>'role'~'^[A-Za-z_][A-Za-z0-9_]{0,62}$'
    AND j->>'marker'~'^[a-zA-Z0-9_.:-]{1,128}$'
    AND j->>'target'~'^[A-Za-z0-9_.:-]{1,128}$'
    AND NOT EXISTS (SELECT FROM unnest(ARRAY['plan','config','attestation','dba_identity_sha','marker_sha']) k
                    WHERE j->>k !~ '^[0-9a-f]{64}$')
    AND NOT EXISTS (SELECT FROM unnest(ARRAY['occurrence','approval','owner']) k
                    WHERE j->>k !~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$')
    AND NOT EXISTS (SELECT FROM unnest(ARRAY['due','claim','lease','audit','quiescence','authority_expires','scheduled']) k
                    WHERE j->>k !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[.][0-9]{6}Z$')
), gated AS MATERIALIZED (
  SELECT j FROM exact
   WHERE current_database()='catruler_queue' AND NOT pg_is_in_recovery()
     AND inet_server_addr() IS NULL AND inet_client_addr() IS NULL AND current_setting('port')='5432'
     AND current_user=session_user AND session_user=j->>'role' AND session_user<>'catruler_queue_admin'
     AND (SELECT shobj_description(d.oid,'pg_database') FROM pg_database d
          WHERE d.datname=current_database())=j->>'marker'
     AND EXISTS (SELECT FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
         WHERE c.oid=to_regclass('catruler_admin_prep.admin02_admission_v1')
           AND r.rolname=session_user AND c.relowner::text=j->>'owner_oid')
)
SELECT CASE WHEN EXISTS (
    SELECT FROM gated g JOIN catruler_admin_prep.admin02_admission_v1 x ON
      (x.target,x.due,x.plan_hash,x.occurrence,x.approval,x.owner,x.claimed_at,x.lease_until,
       x.audit_at,x.scheduled_at,x.marker_sha,x.config_hash,x.attestation_sha,x.dba_identity_sha,x.quiescence_at,x.expires_at,x.admitted_by)=
      (j->>'target',(j->>'due')::timestamptz,j->>'plan',(j->>'occurrence')::uuid,(j->>'approval')::uuid,
       (j->>'owner')::uuid,(j->>'claim')::timestamptz,(j->>'lease')::timestamptz,(j->>'audit')::timestamptz,(j->>'scheduled')::timestamptz,j->>'marker_sha',
       j->>'config',j->>'attestation',j->>'dba_identity_sha',(j->>'quiescence')::timestamptz,
       (j->>'authority_expires')::timestamptz,session_user)
  ) THEN 'admission_present' ELSE 'admission_not_found' END AS outcome
\gset
COMMIT;
\echo :outcome
