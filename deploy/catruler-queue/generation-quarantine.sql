-- Additive upgrade after retired-control.sql. Execute as queue schema owner.
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='5s';

-- BEGIN GENERATION QUARANTINE SCHEMA
ALTER TABLE publication_f6.retired_control
    DROP CONSTRAINT retired_control_reason_check,
    ADD CONSTRAINT retired_control_reason_check CHECK
      (reason IN ('pre_dispatch_unstarted','prepublication_generation_unresolved'));

CREATE TABLE publication_f6.generation_diagnostic (
    target text NOT NULL,
    due timestamptz NOT NULL,
    ordinal smallint NOT NULL,
    claim_owner uuid NOT NULL,
    observed_at timestamptz NOT NULL,
    stage text NOT NULL CHECK (stage IN ('pre_wire','transport','response','storage')),
    reason text NOT NULL CHECK (reason IN (
        'pre_wire_unconfirmed','connect_timeout','read_timeout','write_timeout','pool_timeout',
        'operation_timeout','transport_error','upstream_http','response_invalid_or_unconfirmed',
        'storage_or_ack_unconfirmed','free_cap_exhausted'
    )),
    handler_entered boolean NOT NULL,
    http_status smallint CHECK (http_status BETWEEN 100 AND 599),
    PRIMARY KEY (target,due,ordinal,claim_owner),
    FOREIGN KEY (target,due,ordinal) REFERENCES publication_f6.generation_item(target,due,ordinal),
    CHECK ((stage='pre_wire' AND NOT handler_entered AND http_status IS NULL)
        OR (stage='transport' AND handler_entered)
        OR (stage IN ('response','storage') AND handler_entered AND http_status IS NOT NULL))
);
REVOKE ALL ON publication_f6.generation_diagnostic FROM PUBLIC;

CREATE VIEW publication_f6.generation_quarantine_candidate AS
    SELECT a.target,a.due,a.prepare_at,a.deadline,a.lease_until,a.state,a.epoch,a.wall_group_id,
           (SELECT min(x.account) FROM publication_f6.generation_item x
            WHERE (x.target,x.due)=(a.target,a.due) AND x.status='reserved') AS generation_account
    FROM publication_f6.appointment a
    WHERE a.state IN ('preparing','prep_unknown') AND a.predecessor IS NULL
      AND a.owner IS NOT NULL AND a.epoch IS NOT NULL AND a.lease_until IS NOT NULL
      AND a.wall_group_id IS NOT NULL AND a.prep_attempts BETWEEN 1 AND 2
      AND a.prepare_started AND NOT a.dispatch_started
      AND a.fixture_checkpoint IS NULL AND a.fixture_recipe IS NULL
      AND a.caption IS NULL AND a.frames IS NULL AND a.frame_hashes IS NULL
      AND a.bridge_refs IS NULL AND a.accepted_at IS NULL AND a.post_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM publication_f6.appointment x
                      WHERE x.target=a.target AND x.predecessor=a.due)
      AND NOT EXISTS (SELECT 1 FROM publication_f6.fixture_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_run x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_item x WHERE (x.target,x.due)=(a.target,a.due))
      AND NOT EXISTS (SELECT 1 FROM publication_f6.vk_intent x WHERE (x.target,x.due)=(a.target,a.due))
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='scheduled')=1
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='preparing')=a.prep_attempts
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prepare_started') BETWEEN 1 AND a.prep_attempts
      AND (SELECT count(*) FROM publication_f6.event e
           WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prep_unknown')<=1
      AND NOT EXISTS (
          SELECT 1 FROM publication_f6.event e WHERE (e.target,e.due)=(a.target,a.due)
          AND NOT (e.kind IN ('scheduled','preparing','prepare_started')
                   OR (e.kind='prep_unknown' AND a.state='prep_unknown'
                       AND e.at>=least(a.deadline,a.lease_until)))
      )
      AND (SELECT count(*) FROM publication_f6.generation_item x
           WHERE (x.target,x.due)=(a.target,a.due))=5
      AND (SELECT count(*) FROM publication_f6.generation_item x
           WHERE (x.target,x.due)=(a.target,a.due) AND x.status='reserved')=1
      AND EXISTS (
          SELECT 1 FROM publication_f6.generation_item z
          WHERE (z.target,z.due)=(a.target,a.due) AND z.status='reserved'
            AND z.reserved_owner=a.owner AND z.reserved_at>=a.prepare_at
            AND z.reserved_at<least(a.deadline,a.lease_until)
            AND NOT EXISTS (
              SELECT 1 FROM publication_f6.generation_item x
              WHERE (x.target,x.due)=(a.target,a.due)
                AND (x.account<>z.account OR (x.ordinal<z.ordinal AND x.status<>'ready')
                     OR (x.ordinal>z.ordinal AND x.status<>'planned'))
            )
      );
REVOKE ALL ON publication_f6.generation_quarantine_candidate FROM PUBLIC;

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
      AND r.reason='prepublication_generation_unresolved';
-- END GENERATION QUARANTINE SCHEMA
COMMIT;
