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

DO $$ BEGIN
 IF encode(sha256(convert_to(pg_get_functiondef('publication_f6.stock_daily_regrant_guard_v2()'::regprocedure),'UTF8')),'hex')
       <> 'd15b2f56907a88ccc6f94aee0b8437e046d019c4e32dde8b96c6b2155103dc98'
   OR (SELECT pg_get_constraintdef(oid) FROM pg_constraint
       WHERE conrelid='publication_f6.stock_daily_regrant_v2'::regclass
         AND conname='stock_daily_regrant_v2_predecessor_mode_check')
       IS DISTINCT FROM 'CHECK ((predecessor_mode = ANY (ARRAY[''marked_quarantined''::text, ''confirmed_exact''::text])))'
   OR current_user<>(SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid='publication_f6.stock_daily_regrant_v2'::regclass)
   OR current_user<>(SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE oid='publication_f6.stock_daily_regrant_guard_v2()'::regprocedure)
 THEN RAISE EXCEPTION 'unstarted regrant migration preimage denied'; END IF;
END $$;

-- BEGIN STOCK UNSTARTED REGRANT V3
-- Preserve the existing daily root, old receipts, and role boundaries.
ALTER TABLE publication_f6.stock_daily_regrant_v2
 DROP CONSTRAINT stock_daily_regrant_v2_predecessor_mode_check,
 ADD CONSTRAINT stock_daily_regrant_v2_predecessor_mode_check
 CHECK (predecessor_mode IN ('marked_quarantined','confirmed_exact','unstarted_exact'));
CREATE OR REPLACE FUNCTION publication_f6.stock_daily_regrant_guard_v2() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE root publication_f6.stock_allowance%ROWTYPE; evidence text;
BEGIN
 IF TG_OP<>'INSERT' OR current_user<>session_user OR current_user<>pg_get_userbyid(
   (SELECT relowner FROM pg_class WHERE oid=TG_RELID)) THEN
   RAISE check_violation USING MESSAGE='daily regrant is immutable';
 END IF;
 SELECT * INTO STRICT root FROM publication_f6.stock_allowance x
 WHERE (x.provider,x.account,x.pool,x.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day) FOR UPDATE;
 PERFORM 1 FROM publication_f6.target WHERE name=NEW.target FOR UPDATE;
 IF root.denied OR root.allocation_digest<>NEW.base_digest
 OR (root.units,root.caption_cost,root.image_cost) IS DISTINCT FROM (NEW.units,NEW.caption_cost,NEW.image_cost)
 OR root.spent<>NEW.opening_spent OR NEW.absolute_ceiling>root.balance
 OR root.spent<>(SELECT coalesce(sum(a.charge),0) FROM publication_f6.stock_attempt a
 JOIN publication_f6.stock_scope s USING(target,due)
 WHERE (s.provider,s.account,s.pool,s.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day))
 OR EXISTS (SELECT FROM publication_f6.stock_allowance_continuation c WHERE c.target=NEW.target AND (c.old_due=NEW.old_due OR c.new_due=NEW.new_due))
 OR EXISTS (SELECT FROM publication_f6.stock_scope s WHERE s.target=NEW.target AND s.due>NEW.old_due AND s.due<>NEW.new_due)
 OR NOT EXISTS (
 SELECT FROM publication_f6.stock_scope o JOIN publication_f6.stock_scope n USING(provider,account,pool,utc_day)
 JOIN publication_f6.appointment a ON (a.target,a.due)=(n.target,n.due)
 JOIN publication_f6.runtime_arm r ON (r.target,r.due,r.plan_hash)=(n.target,n.due,n.plan_hash)
 JOIN publication_f6.target t ON t.name=n.target
 WHERE (o.provider,o.account,o.pool,o.utc_day)=(NEW.provider,NEW.account,NEW.pool,NEW.utc_day)
 AND (o.target,o.due,o.plan_hash,o.occurrence,o.source_tree,o.installed_oci,o.profile,o.units)=
 (NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence,NEW.old_tree,NEW.old_image,NEW.old_profile,NEW.units)
 AND (n.target,n.due,n.plan_hash,n.occurrence,n.source_tree,n.installed_oci,n.profile,n.units,n.allocation_digest,n.grant_digest)=
 (NEW.target,NEW.new_due,NEW.new_plan,NEW.new_occurrence,NEW.new_tree,NEW.new_image,NEW.new_profile,NEW.units,NEW.regrant_digest,NEW.grant_digest)
 AND n.claim IS NULL AND n.run IS NULL AND NOT n.held AND NOT o.held
 AND a.state='pending' AND a.owner IS NULL AND NOT a.prepare_started AND NOT a.dispatch_started AND r.enabled
 AND t.armed AND t.legacy_stopped AND t.restore_verified AND t.free_account=NEW.account
 AND NEW.observed_at<=clock_timestamp() AND clock_timestamp()<NEW.effective_expiry
 AND clock_timestamp()<a.prepare_at AND a.prepare_at<n.grant_expires
 AND n.grant_expires<=least(NEW.effective_expiry,a.deadline)
 ) THEN RAISE check_violation USING MESSAGE='daily regrant binding denied'; END IF;
 IF NEW.predecessor_mode='marked_quarantined' THEN
 SELECT encode(sha256(convert_to(to_jsonb(m)::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.marked_retirement_v2 m
 JOIN publication_f6.marked_retirement_valid_v2 v USING(target,due)
 WHERE (m.target,m.due)=(NEW.target,NEW.old_due);
 ELSIF NEW.predecessor_mode='unstarted_exact' THEN
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(r),to_jsonb(s))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.retired_control r
 JOIN publication_f6.retired_control_valid v USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.retire_control_candidate a USING(target,due)
 JOIN publication_f6.stock_scope s USING(target,due,plan_hash,occurrence)
 WHERE (r.target,r.due,r.plan_hash,r.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND r.reason='pre_dispatch_unstarted' AND a.state='missed'
 AND r.retired_at>=a.deadline AND a.deadline<=NEW.observed_at AND s.grant_expires<=NEW.observed_at
 AND s.claim IS NULL AND s.run IS NULL AND NOT s.held
 AND NOT EXISTS (SELECT FROM publication_f6.stock_attempt x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.stock_probe x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.caption_attempt x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.generation_diagnostic x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_verify_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_observation x WHERE (x.target,x.due)=(s.target,s.due))
 AND NOT EXISTS (SELECT FROM publication_f6.vk_identity_read_lifecycle x WHERE (x.target,x.due)=(s.target,s.due));
 ELSE
 SELECT encode(sha256(convert_to(jsonb_build_array(to_jsonb(c),to_jsonb(p))::text,'UTF8')),'hex') INTO evidence
 FROM publication_f6.vk_identity_confirmed c
 JOIN publication_f6.vk_identity_policy p USING(target,due,plan_hash,occurrence)
 JOIN publication_f6.appointment a USING(target,due)
 WHERE (c.target,c.due,c.plan_hash,c.occurrence)=(NEW.target,NEW.old_due,NEW.old_plan,NEW.old_occurrence)
 AND c.content_status='exact_ref_match' AND a.state='confirmed';
 END IF;
 IF evidence IS NULL OR evidence<>NEW.proof_digest THEN
 RAISE check_violation USING MESSAGE='daily regrant predecessor proof denied'; END IF;
 RETURN NEW;
END $$;
-- END STOCK UNSTARTED REGRANT V3
COMMIT;
