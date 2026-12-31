-- This executes only generated SELECTs against fixed catalog scopes. Stable
-- bytewise row order and JSON escapes prevent delimiter/collation ambiguity.
-- A same-snapshot raw/JSON budget precedes this small fixed-digest sort.
-- A count of 16385 is a mandatory caller rejection, never a partial match.
WITH cols AS (
 SELECT n.nspname,c.relname,a.attname,a.attnum,t.typname
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
 JOIN pg_catalog.pg_type t ON t.oid=a.atttypid
 WHERE n.nspname IN ('public','publication_f6','catruler_admin_prep','catruler_scope')
   AND c.relkind='r' AND a.attnum>0 AND NOT a.attisdropped
), code AS (
 SELECT nspname,relname, string_agg(
 format($tag$CASE WHEN t.%1$I IS NULL THEN jsonb_build_array('sql_null')
      ELSE jsonb_build_array('present',%2$s) END$tag$,attname,CASE
  WHEN typname='bytea' THEN format(
   $scalar$CASE WHEN t.%1$I IS NULL THEN NULL ELSE jsonb_build_array(octet_length(t.%1$I),encode(sha256(t.%1$I),'hex')) END$scalar$,attname)
  WHEN typname='_bytea' AND (nspname,relname,attname)=('publication_f6','appointment','frames') THEN
   format($frames$
    CASE WHEN t.%1$I IS NULL THEN NULL ELSE jsonb_build_array(array_dims(t.%1$I),
     (SELECT coalesce(jsonb_agg(CASE WHEN f.v IS NULL THEN NULL ELSE
      jsonb_build_array(octet_length(f.v),encode(sha256(f.v),'hex')) END ORDER BY f.n),'[]'::jsonb)
      FROM unnest(t.%1$I) WITH ORDINALITY f(v,n))) END
   $frames$,attname)
  WHEN typname='json' THEN format($json$to_jsonb(t.%1$I::text)$json$,attname)
  WHEN left(typname,1)='_' THEN format(
   $arr$jsonb_build_array(array_dims(t.%1$I),to_jsonb(t.%1$I))$arr$,attname)
  ELSE format('to_jsonb(t.%I)',attname)
 END),',' ORDER BY attnum) AS fields
 FROM cols GROUP BY nspname,relname
)
SELECT format($fmt$
 SELECT jsonb_build_object('kind','table','name',%L,'rows',count(*),
  'sha256',encode(sha256(convert_to(coalesce(string_agg(h,E'\n' ORDER BY h COLLATE "C"),''),'UTF8')),'hex'))::text
 FROM (SELECT encode(sha256(convert_to(jsonb_build_array(%s)::text,'UTF8')),'hex') AS h
       FROM %I.%I AS t LIMIT 16385) bounded
 $fmt$,nspname||'.'||relname,fields,nspname,relname)
FROM code ORDER BY nspname COLLATE "C",relname COLLATE "C"
\gexec

-- PostgreSQL sequences are not MVCC snapshot state. A separate bounded
-- source-before/source-after and restored equality check is required.
SELECT format($fmt$
 SELECT jsonb_build_object('kind','sequence','name',%L,'last_value',last_value,'is_called',is_called)::text
 FROM %I.%I
 $fmt$,n.nspname||'.'||c.relname,n.nspname,c.relname)
FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE n.nspname IN ('public','publication_f6','catruler_admin_prep','catruler_scope') AND c.relkind='S'
ORDER BY n.nspname COLLATE "C",c.relname COLLATE "C"
\gexec
