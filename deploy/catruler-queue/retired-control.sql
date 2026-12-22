-- Additive migration for the exact existing publication_f6 schema.
-- Run through psql -X -v ON_ERROR_STOP=1 as the existing queue schema owner.
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';

-- BEGIN RETIRED CONTROL SCHEMA
ALTER TABLE publication_f6.runtime_arm
    ADD CONSTRAINT runtime_arm_plan_identity UNIQUE (target,due,plan_hash);

CREATE TABLE publication_f6.retired_control (
    target text NOT NULL,
    due timestamptz NOT NULL,
    plan_hash text NOT NULL CHECK (plan_hash ~ '^[0-9a-f]{64}$'),
    occurrence uuid NOT NULL UNIQUE,
    retired_at timestamptz NOT NULL CHECK (retired_at > due),
    reason text NOT NULL CHECK (reason = 'pre_dispatch_unstarted'),
    PRIMARY KEY (target,due),
    FOREIGN KEY (target,due) REFERENCES publication_f6.appointment(target,due),
    FOREIGN KEY (target,due,plan_hash) REFERENCES publication_f6.runtime_arm(target,due,plan_hash)
);

-- A marker alone never excuses a prior occurrence. Recheck all durable
-- no-effect evidence; a corrupted/inconsistent archive fails closed.
CREATE VIEW publication_f6.retire_control_candidate AS
    SELECT a.target,a.due,a.prepare_at,a.deadline,a.state
    FROM publication_f6.appointment a
    WHERE a.state IN ('pending','missed') AND a.predecessor IS NULL
      AND a.owner IS NULL AND a.epoch IS NULL AND a.lease_until IS NULL
      AND a.prep_attempts=0 AND NOT a.prepare_started AND NOT a.dispatch_started
      AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
      AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
      AND a.bridge_refs IS NULL AND a.wall_group_id IS NULL
      AND a.accepted_at IS NULL AND a.post_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM publication_f6.appointment x
                      WHERE x.target=a.target AND x.predecessor=a.due)
      AND NOT EXISTS (SELECT 1 FROM publication_f6.generation_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='missed')<=1
      AND NOT EXISTS (SELECT 1 FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
                      AND NOT (e.kind='scheduled' OR (a.state='missed' AND e.kind='missed' AND e.at>=a.deadline)));

CREATE VIEW publication_f6.retired_control_valid AS
    SELECT r.target,r.due,r.plan_hash,r.occurrence,r.retired_at
    FROM publication_f6.retired_control r
    JOIN publication_f6.runtime_arm arm USING (target,due,plan_hash)
    JOIN publication_f6.retire_control_candidate safe USING (target,due)
    WHERE NOT arm.enabled AND safe.state='missed'
      AND r.retired_at>=safe.deadline AND r.reason='pre_dispatch_unstarted';

REVOKE ALL ON publication_f6.retired_control,
    publication_f6.retire_control_candidate,publication_f6.retired_control_valid FROM PUBLIC;

CREATE OR REPLACE VIEW publication_f6.operator_slots AS
    SELECT a.target,a.due,a.prepare_at,a.deadline,a.state,a.dispatch_started,
           a.post_id IS NOT NULL AS has_receipt,
           CASE WHEN a.state IN ('pending','preparing','ready','uploading') AND (
             (a.predecessor IS NOT NULL AND NOT EXISTS (
                 SELECT 1 FROM publication_f6.appointment expected
                 WHERE expected.target=a.target AND expected.due=a.predecessor AND expected.state='confirmed'
             )) OR EXISTS (
                 SELECT 1 FROM publication_f6.appointment prior
                 WHERE prior.target=a.target AND prior.due<a.due AND prior.state<>'confirmed'
                   AND NOT EXISTS (SELECT 1 FROM publication_f6.retired_control_valid r
                                   WHERE (r.target,r.due)=(prior.target,prior.due))
             )
           ) THEN 'predecessor_unverified' END AS blocker
    FROM publication_f6.appointment a;
-- END RETIRED CONTROL SCHEMA
COMMIT;
