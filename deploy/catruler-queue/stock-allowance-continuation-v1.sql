-- Owner supplies queue_database, queue_oid, queue_marker and queue_owner from the protected target record.
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';
SET LOCAL catruler.queue_database = :'queue_database';
SET LOCAL catruler.queue_oid = :'queue_oid';
SET LOCAL catruler.queue_marker = :'queue_marker';
SET LOCAL catruler.queue_owner = :'queue_owner';
DO $$ BEGIN
 IF NOT EXISTS (SELECT FROM pg_database WHERE datname=current_database()
   AND datname=current_setting('catruler.queue_database')
   AND oid=current_setting('catruler.queue_oid')::oid
   AND shobj_description(oid,'pg_database')=current_setting('catruler.queue_marker')
   AND current_user=session_user
   AND current_user=current_setting('catruler.queue_owner')
   AND current_user=pg_get_userbyid(datdba)
   AND current_user=(SELECT pg_get_userbyid(relowner) FROM pg_class
                     WHERE oid=to_regclass('publication_f6.stock_allowance'))
   AND NOT pg_is_in_recovery())
 THEN RAISE EXCEPTION 'continuation migration identity denied'; END IF;
END $$;

-- BEGIN STOCK CONTINUATION V1
CREATE TABLE publication_f6.stock_allowance_continuation (
    operation_id uuid PRIMARY KEY,
    input_digest text NOT NULL CHECK (input_digest ~ '^[0-9a-f]{64}$'),
    continuation_digest text UNIQUE NOT NULL CHECK (continuation_digest ~ '^[0-9a-f]{64}$'),
    provider text NOT NULL, account text NOT NULL, pool text NOT NULL, utc_day date NOT NULL,
    target text NOT NULL, old_due timestamptz NOT NULL, new_due timestamptz NOT NULL,
    base_digest text NOT NULL, old_plan text NOT NULL, new_plan text NOT NULL,
    old_occurrence uuid NOT NULL, new_occurrence uuid NOT NULL,
    old_tree text NOT NULL, new_tree text NOT NULL, old_image text NOT NULL, new_image text NOT NULL,
    old_profile text NOT NULL, new_profile text NOT NULL, units text NOT NULL,
    cost_digest text NOT NULL CHECK (cost_digest ~ '^[0-9a-f]{64}$'),
    image_cost bigint NOT NULL CHECK (image_cost=420),
    caption_cost bigint NOT NULL CHECK (caption_cost=730),
    evidence_digest text NOT NULL CHECK (evidence_digest ~ '^[0-9a-f]{64}$'),
    coverage text NOT NULL CHECK (coverage IN ('isolated','all_consumers')),
    observed_at timestamptz NOT NULL, effective_expiry timestamptz NOT NULL,
    grant_digest text NOT NULL CHECK (grant_digest ~ '^[0-9a-f]{64}$'),
    UNIQUE(target,old_due), UNIQUE(target,new_due),
    FOREIGN KEY(provider,account,pool,utc_day) REFERENCES publication_f6.stock_allowance,
    FOREIGN KEY(target,old_due) REFERENCES publication_f6.retired_control,
    FOREIGN KEY(target,old_due) REFERENCES publication_f6.stock_scope,
    FOREIGN KEY(target,new_due) REFERENCES publication_f6.stock_scope,
    CHECK (old_due<new_due AND base_digest<>continuation_digest
      AND (old_due AT TIME ZONE 'UTC')::date=utc_day AND (new_due AT TIME ZONE 'UTC')::date=utc_day
      AND (observed_at AT TIME ZONE 'UTC')::date=utc_day AND observed_at<effective_expiry
      AND effective_expiry<=((utc_day+1)::timestamp AT TIME ZONE 'UTC'))
);

CREATE FUNCTION publication_f6.stock_continuation_guard_v1() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
 IF TG_OP <> 'INSERT' OR current_user <> pg_get_userbyid(
     (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='stock continuation is immutable';
 END IF;
 IF NOT EXISTS (
   SELECT FROM publication_f6.stock_allowance x
   JOIN publication_f6.stock_scope o USING(provider,account,pool,utc_day)
   JOIN publication_f6.stock_scope s USING(provider,account,pool,utc_day)
   JOIN publication_f6.retired_control_valid v ON (v.target,v.due,v.occurrence,v.plan_hash)=
       (o.target,o.due,o.occurrence,o.plan_hash)
   JOIN publication_f6.retired_control h ON (h.target,h.due)=(o.target,o.due)
   JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(s.target,s.due,s.plan_hash)
   JOIN publication_f6.appointment a ON (a.target,a.due)=(s.target,s.due)
   JOIN publication_f6.target t ON t.name=s.target
   WHERE (x.provider,x.account,x.pool,x.utc_day,x.units,x.allocation_digest,x.profile,x.image_cost,x.caption_cost)=
         (NEW.provider,NEW.account,NEW.pool,NEW.utc_day,NEW.units,NEW.base_digest,NEW.old_profile,NEW.image_cost,NEW.caption_cost)
     AND (o.target,o.due,o.plan_hash,o.occurrence,o.source_tree,o.installed_oci,o.units,o.allocation_digest,o.profile)=
         (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.old_tree,NEW.old_image,NEW.units,NEW.base_digest,NEW.old_profile)
     AND (s.target,s.due,s.plan_hash,s.occurrence,s.source_tree,s.installed_oci,s.units,s.allocation_digest,s.profile,s.grant_digest)=
         (NEW.target,NEW.new_due,NEW.new_plan,NEW.new_occurrence,NEW.new_tree,NEW.new_image,NEW.units,NEW.continuation_digest,NEW.new_profile,NEW.grant_digest)
     AND h.reason='pre_dispatch_unstarted' AND o.claim IS NULL AND o.run IS NULL AND NOT o.held
     AND r.enabled AND a.state='pending' AND a.predecessor IS NULL AND a.owner IS NULL
     AND t.armed AND t.free_account=x.account AND t.legacy_stopped AND t.restore_verified
     AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
     AND x.balance=5770 AND x.spent=0 AND NOT x.denied AND x.expires_at<=NEW.observed_at
     AND o.grant_expires<=NEW.observed_at
     AND NEW.observed_at<=clock_timestamp() AND clock_timestamp()<a.prepare_at
     AND a.prepare_at<s.grant_expires AND s.grant_expires<=least(NEW.effective_expiry,a.deadline)
   FOR UPDATE OF x
 ) THEN
   RAISE check_violation USING MESSAGE='stock continuation binding denied';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER stock_continuation_guard BEFORE INSERT OR UPDATE OR DELETE
 ON publication_f6.stock_allowance_continuation FOR EACH ROW
 EXECUTE FUNCTION publication_f6.stock_continuation_guard_v1();
CREATE TRIGGER stock_continuation_no_truncate BEFORE TRUNCATE
 ON publication_f6.stock_allowance_continuation FOR EACH STATEMENT
 EXECUTE FUNCTION publication_f6.stock_continuation_guard_v1();
REVOKE ALL ON publication_f6.stock_allowance_continuation FROM PUBLIC;
REVOKE ALL ON FUNCTION publication_f6.stock_continuation_guard_v1() FROM PUBLIC;
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_roles WHERE rolname='catruler_queue_worker') THEN
   REVOKE ALL ON publication_f6.stock_allowance_continuation FROM catruler_queue_worker;
   GRANT SELECT ON publication_f6.stock_allowance_continuation TO catruler_queue_worker;
 END IF;
 IF EXISTS (
   SELECT FROM pg_class r, LATERAL aclexplode(r.relacl) acl
   WHERE r.oid='publication_f6.stock_allowance_continuation'::regclass
     AND acl.grantee<>r.relowner
     AND (acl.grantee=0 OR acl.privilege_type<>'SELECT' OR acl.is_grantable)
 ) THEN RAISE EXCEPTION 'continuation migration ACL denied';
 END IF;
END $$;
-- END STOCK CONTINUATION V1
DO $$ BEGIN
 IF NOT has_table_privilege('catruler_queue_worker','publication_f6.stock_allowance_continuation','SELECT')
   OR has_table_privilege('catruler_queue_worker','publication_f6.stock_allowance_continuation','INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
   OR has_any_column_privilege('catruler_queue_worker','publication_f6.stock_allowance_continuation','INSERT,UPDATE,REFERENCES')
 THEN RAISE EXCEPTION 'continuation migration ACL denied'; END IF;
END $$;
COMMIT;
