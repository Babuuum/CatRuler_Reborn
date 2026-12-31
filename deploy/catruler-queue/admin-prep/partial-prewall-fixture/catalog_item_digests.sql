WITH s AS (
 SELECT oid,nspname,nspowner,nspacl FROM pg_namespace
 WHERE nspname IN ('public','publication_f6','catruler_admin_prep','catruler_scope')
), rel AS (
 SELECT c.*,s.nspname FROM pg_class c JOIN s ON s.oid=c.relnamespace
), db AS (
 SELECT oid,datname,datdba,datacl FROM pg_database WHERE datname=current_database()
), items AS (
 SELECT jsonb_build_array('db',datname,pg_get_userbyid(datdba),(SELECT coalesce(jsonb_agg(jsonb_build_array(a.grantor_name,a.grantee_name,a.privilege_type,a.is_grantable)
             ORDER BY a.grantor_name COLLATE "C",a.grantee_name COLLATE "C",a.privilege_type COLLATE "C",a.is_grantable),'[]'::jsonb)
           FROM (SELECT pg_get_userbyid(g.grantor)::text AS grantor_name,
             CASE WHEN g.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(g.grantee)::text END AS grantee_name,
             g.privilege_type,g.is_grantable FROM aclexplode(NULLIF(coalesce(datacl,acldefault('d',datdba)),'{}'::aclitem[])) g) a),
                          shobj_description(oid,'pg_database')) AS v FROM db
 UNION ALL SELECT jsonb_build_array('schema',nspname,pg_get_userbyid(nspowner),(SELECT coalesce(jsonb_agg(jsonb_build_array(a.grantor_name,a.grantee_name,a.privilege_type,a.is_grantable)
             ORDER BY a.grantor_name COLLATE "C",a.grantee_name COLLATE "C",a.privilege_type COLLATE "C",a.is_grantable),'[]'::jsonb)
           FROM (SELECT pg_get_userbyid(g.grantor)::text AS grantor_name,
             CASE WHEN g.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(g.grantee)::text END AS grantee_name,
             g.privilege_type,g.is_grantable FROM aclexplode(NULLIF(coalesce(nspacl,acldefault('n',nspowner)),'{}'::aclitem[])) g) a)) FROM s
 UNION ALL SELECT jsonb_build_array('relation',nspname,relname,relkind,pg_get_userbyid(relowner),(SELECT coalesce(jsonb_agg(jsonb_build_array(a.grantor_name,a.grantee_name,a.privilege_type,a.is_grantable)
             ORDER BY a.grantor_name COLLATE "C",a.grantee_name COLLATE "C",a.privilege_type COLLATE "C",a.is_grantable),'[]'::jsonb)
           FROM (SELECT pg_get_userbyid(g.grantor)::text AS grantor_name,
             CASE WHEN g.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(g.grantee)::text END AS grantee_name,
             g.privilege_type,g.is_grantable FROM aclexplode(NULLIF(coalesce(relacl,acldefault((CASE WHEN relkind='S' THEN 's' ELSE 'r' END)::"char",relowner)),'{}'::aclitem[])) g) a),
                           relrowsecurity,relforcerowsecurity,reloptions,
                           CASE WHEN relkind='v' THEN pg_get_viewdef(oid,true) END,
                           CASE WHEN relkind='i' THEN pg_get_indexdef(oid) END)
   FROM rel WHERE relkind IN ('r','v','S','i')
 UNION ALL SELECT jsonb_build_array('column',r.nspname,r.relname,a.attnum,a.attname,
                               format_type(a.atttypid,a.atttypmod),a.attnotnull,a.attidentity,a.attgenerated,
                               (SELECT coalesce(jsonb_agg(jsonb_build_array(a.grantor_name,a.grantee_name,a.privilege_type,a.is_grantable)
             ORDER BY a.grantor_name COLLATE "C",a.grantee_name COLLATE "C",a.privilege_type COLLATE "C",a.is_grantable),'[]'::jsonb)
           FROM (SELECT pg_get_userbyid(g.grantor)::text AS grantor_name,
             CASE WHEN g.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(g.grantee)::text END AS grantee_name,
             g.privilege_type,g.is_grantable FROM aclexplode(NULLIF(coalesce(a.attacl,'{}'::aclitem[]),'{}'::aclitem[])) g) a),pg_get_expr(d.adbin,d.adrelid))
   FROM pg_attribute a JOIN rel r ON r.oid=a.attrelid
   LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
   WHERE a.attnum>0 AND NOT a.attisdropped AND r.relkind IN ('r','v')
 UNION ALL SELECT jsonb_build_array('constraint',r.nspname,r.relname,c.conname,c.convalidated,pg_get_constraintdef(c.oid,true))
   FROM pg_constraint c JOIN rel r ON r.oid=c.conrelid
 UNION ALL SELECT jsonb_build_array('trigger',r.nspname,r.relname,t.tgname,t.tgenabled,pg_get_triggerdef(t.oid))
   FROM pg_trigger t JOIN rel r ON r.oid=t.tgrelid WHERE NOT t.tgisinternal
 UNION ALL SELECT jsonb_build_array('function',s.nspname,p.proname,pg_get_function_identity_arguments(p.oid),
                               pg_get_userbyid(p.proowner),(SELECT coalesce(jsonb_agg(jsonb_build_array(a.grantor_name,a.grantee_name,a.privilege_type,a.is_grantable)
             ORDER BY a.grantor_name COLLATE "C",a.grantee_name COLLATE "C",a.privilege_type COLLATE "C",a.is_grantable),'[]'::jsonb)
           FROM (SELECT pg_get_userbyid(g.grantor)::text AS grantor_name,
             CASE WHEN g.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(g.grantee)::text END AS grantee_name,
             g.privilege_type,g.is_grantable FROM aclexplode(NULLIF(coalesce(p.proacl,acldefault('f',p.proowner)),'{}'::aclitem[])) g) a),pg_get_functiondef(p.oid))
   FROM pg_proc p JOIN s ON s.oid=p.pronamespace WHERE p.prokind IN ('f','p')
 UNION ALL SELECT jsonb_build_array('policy',schemaname,tablename,policyname,permissive,roles,cmd,qual,with_check)
   FROM pg_policies WHERE schemaname IN ('public','publication_f6','catruler_admin_prep','catruler_scope')
 UNION ALL SELECT jsonb_build_array('defaultacl',coalesce(s.nspname,''),pg_get_userbyid(a.defaclrole),a.defaclobjtype,(SELECT coalesce(jsonb_agg(jsonb_build_array(a.grantor_name,a.grantee_name,a.privilege_type,a.is_grantable)
             ORDER BY a.grantor_name COLLATE "C",a.grantee_name COLLATE "C",a.privilege_type COLLATE "C",a.is_grantable),'[]'::jsonb)
           FROM (SELECT pg_get_userbyid(g.grantor)::text AS grantor_name,
             CASE WHEN g.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(g.grantee)::text END AS grantee_name,
             g.privilege_type,g.is_grantable FROM aclexplode(NULLIF(coalesce(a.defaclacl,'{}'::aclitem[]),'{}'::aclitem[])) g) a))
   FROM pg_default_acl a LEFT JOIN s ON s.oid=a.defaclnamespace
   WHERE a.defaclnamespace=0 OR s.oid IS NOT NULL
 UNION ALL SELECT jsonb_build_array('sequence_parameters',r.nspname,r.relname,
                               format_type(q.seqtypid,NULL),q.seqstart,q.seqincrement,q.seqmax,
                               q.seqmin,q.seqcache,q.seqcycle)
   FROM pg_sequence q JOIN rel r ON r.oid=q.seqrelid
)
SELECT jsonb_build_object('key',CASE v->>0 WHEN 'db' THEN jsonb_build_array(v->0,v->1) WHEN 'schema' THEN jsonb_build_array(v->0,v->1) WHEN 'relation' THEN jsonb_build_array(v->0,v->1,v->2) WHEN 'sequence_parameters' THEN jsonb_build_array(v->0,v->1,v->2) ELSE jsonb_build_array(v->0,v->1,v->2,v->3) END,'digest',encode(sha256(convert_to(v::text,'UTF8')),'hex'),'viewmeta',CASE WHEN v->>0='relation' AND v->>3='v' THEN encode(sha256(convert_to((v - 9)::text,'UTF8')),'hex') END,'viewdef',CASE WHEN v->>0='relation' AND v->>3='v' THEN encode(sha256(convert_to(v->>9,'UTF8')),'hex') END)::text FROM items ORDER BY v::text COLLATE "C";
