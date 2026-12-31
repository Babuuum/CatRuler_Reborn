"""D2 common-only materializer for the exact isolated synthetic fixture.

The trusted authority callable is deliberately not wired to API, host, or live
operator configuration. Only the controlled fixture supplies it. No digest or
claim UUID authenticates a user. An append creates a dormant slot, never prep.
"""

import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import text

from .deployment_resolver import RESOLVER
from .domain import Slot, digest
from .repository import Queue
from .runtime import RuntimeSpec


class DerivativeAdmissionError(Exception):
    """Closed internal result; never include a credential or supplied proof."""


def require(value):
    if not value:
        raise DerivativeAdmissionError("derivative_not_admitted")


def _hash(values):
    return digest(json.dumps([str(v) for v in values], separators=(",", ":")).encode())


def _scope(spec):
    return (
        spec.owner,
        spec.channel,
        spec.target,
        spec.group,
        spec.generation_account,
        spec.photo_account,
    )


def _utc(value):
    return type(value) is datetime and value.tzinfo is UTC


@dataclass(frozen=True, repr=False)
class CurrentOwnerApprovalV2:
    approval_id: UUID
    request_id: UUID
    mode: str
    source_plan_hash: str
    source_occurrence: UUID
    source_invocation: UUID
    owner: UUID
    channel: UUID
    target: str
    group: int
    generation_account: str
    photo_account: str
    destination_occurrence: UUID
    destination_due: datetime
    observed_at: datetime
    expires_at: datetime
    approved_destination: RuntimeSpec

    def matches(self, original, spec, now):
        return (
            all(
                type(value) is UUID and bool(value.int)
                for value in (
                    self.approval_id,
                    self.request_id,
                    self.source_occurrence,
                    self.source_invocation,
                    self.owner,
                    self.channel,
                    self.destination_occurrence,
                )
            )
            and type(self.group) in (int,)
            and type(self.approved_destination) is RuntimeSpec
            and self.approved_destination.stock()
            and self.approved_destination.valid()
            and self.approved_destination
            == replace(
                spec,
                derivative_version=None,
                derivative_mode=None,
                derivative_request_id=None,
                derivative_request_digest=None,
                derivative_approval_id=None,
            )
            and all(
                _utc(value)
                for value in (self.destination_due, self.observed_at, self.expires_at)
            )
            and self.observed_at
            <= now
            < self.expires_at
            <= self.observed_at + timedelta(minutes=5)
            and (
                self.approval_id,
                self.request_id,
                self.mode,
                self.destination_occurrence,
                self.destination_due,
            )
            == (
                spec.derivative_approval_id,
                spec.derivative_request_id,
                spec.derivative_mode,
                spec.occurrence,
                spec.due,
            )
            and (self.source_plan_hash, self.source_occurrence)
            == (original.plan_hash(), original.occurrence)
            and (
                self.owner,
                self.channel,
                self.target,
                self.group,
                self.generation_account,
                self.photo_account,
            )
            == _scope(spec)
            == _scope(original)
        )

    def commitment(self):
        # Approval commits typed intent and scope before the final plan hash;
        # the request digest commits this value, so there is no hash cycle.
        return _hash(
            (
                "derivative-owner-approval-v2",
                self.approval_id,
                self.request_id,
                self.mode,
                self.source_plan_hash,
                self.source_occurrence,
                self.source_invocation,
                self.owner,
                self.channel,
                self.target,
                self.group,
                self.generation_account,
                self.photo_account,
                self.destination_occurrence,
                self.destination_due.isoformat(),
                self.observed_at.isoformat(),
                self.expires_at.isoformat(),
                self.approved_destination.plan_hash(),
            )
        )


@dataclass(frozen=True, repr=False)
class TrustedDerivativeScopeV2:
    """Value returned by the trusted fixture adapter, not a public request."""

    original: RuntimeSpec
    destination: RuntimeSpec
    approval: CurrentOwnerApprovalV2


@dataclass(frozen=True)
class DerivativeJobPlanV2:
    destination: RuntimeSpec

    def validate(self):
        spec = self.destination
        require(
            type(spec) is RuntimeSpec
            and spec.valid()
            and not spec.stock()
            and spec.entry_source == RESOLVER
            and spec.database == "cancellation_fixture"
            and spec.host == "synthetic-host"
            and spec.schema == "publication_f6"
            and spec.db_role == "catruler_queue_worker"
        )
        return self


async def _fixture(conn):
    current = (
        await conn.execute(
            text(
                """
        SELECT current_database(),current_user,session_user,pg_is_in_recovery(),
          inet_client_addr() IS NULL AND inet_server_addr() IS NULL,
          current_setting('server_version_num'),shobj_description(d.oid,'pg_database'),
          to_regclass('publication_f6.derivative_admission_v2') IS NOT NULL
        FROM pg_database d WHERE d.datname=current_database()
    """
            )
        )
    ).one()
    require(
        tuple(current)
        == (
            "cancellation_fixture",
            "cancellation_fixture_owner",
            "cancellation_fixture_owner",
            False,
            True,
            "160013",
            "synthetic-derivative-common-v2",
            True,
        )
    )


async def _target(conn, spec, *, locked):
    row = (
        await conn.execute(
            text(
                """
      SELECT epoch,wall_group_id,armed,legacy_stopped,restore_verified,free_account,free_model,bridge_fixture
      FROM publication_f6.target WHERE name=:target
    """
                + (" FOR UPDATE NOWAIT" if locked else "")
            ),
            dict(target=spec.target),
        )
    ).one_or_none()
    require(
        row is not None
        and tuple(row)
        == (
            spec.epoch,
            spec.group,
            True,
            True,
            True,
            spec.generation_account,
            "cf_flux_klein",
            False,
        )
    )


async def _roster(conn, spec, now, *, locked, exclude_own):
    # Lock complete exact target roster after target lock, before source/dest
    # checks. Old terminal arms remain enabled; retired arms remain disabled.
    count = (
        await conn.execute(
            text(
                """
      SELECT (SELECT count(*) FROM publication_f6.appointment WHERE target=:target),
        (SELECT count(*) FROM publication_f6.runtime_arm WHERE target=:target),
        (SELECT count(*) FROM publication_f6.retired_control WHERE target=:target),
        (SELECT count(*) FROM publication_f6.expiry_scope WHERE target=:target),
        (SELECT count(*) FROM publication_f6.vk_identity_policy WHERE target=:target)
    """
            ),
            dict(target=spec.target),
        )
    ).one()
    require(
        count[0] == count[1]
        and 1 <= count[0] <= 336
        and all(0 <= c <= count[0] for c in count[2:])
    )
    rows = (
        await conn.execute(
            text(
                """
      SELECT a.due,a.prepare_at,a.deadline,a.predecessor,a.state,a.lease_until,a.epoch,a.wall_group_id,a.post_id,
        arm.plan_hash,arm.enabled,r.occurrence retired_occurrence,v.occurrence valid_retired,
        e.occurrence expiry_occurrence,e.plan_hash expiry_plan,e.epoch expiry_epoch,e.prepare_at expiry_prepare,e.deadline expiry_deadline,
        p.occurrence policy_occurrence,p.plan_hash policy_plan,p.policy_version,p.source_sha,p.source_tree,p.installed_oci,
        c.invocation confirmed_invocation,c.known_post confirmed_post,c.group_id confirmed_group,c.plan_hash confirmed_plan,
        c.occurrence confirmed_occurrence,c.policy_version confirmed_version,c.source_sha confirmed_source,c.source_tree confirmed_tree,c.installed_oci confirmed_oci
      FROM publication_f6.appointment a JOIN publication_f6.runtime_arm arm USING(target,due)
      LEFT JOIN publication_f6.retired_control r USING(target,due)
      LEFT JOIN publication_f6.retired_control_valid v USING(target,due)
      LEFT JOIN publication_f6.expiry_scope e USING(target,due)
      LEFT JOIN publication_f6.vk_identity_policy p USING(target,due)
      LEFT JOIN publication_f6.vk_identity_confirmed c USING(target,due)
      WHERE a.target=:target ORDER BY a.due
    """
                + (" FOR UPDATE OF a,arm NOWAIT" if locked else "")
            ),
            dict(target=spec.target),
        )
    ).all()
    require(
        len(rows) == count[0]
        and sum(r.retired_occurrence is not None for r in rows) == count[2]
        and sum(r.expiry_occurrence is not None for r in rows) == count[3]
        and sum(r.policy_occurrence is not None for r in rows) == count[4]
    )
    historical = []
    confirmed = []
    removed = 0
    for row in rows:
        if exclude_own and row.due == spec.due:
            require(
                row.plan_hash == spec.plan_hash()
                and row.state == "pending"
                and row.enabled is True
            )
            removed += 1
            continue
        require(
            row.deadline <= now and (row.lease_until is None or row.lease_until <= now)
        )
        if row.expiry_occurrence is not None:
            require(
                (row.expiry_plan, row.expiry_prepare, row.expiry_deadline)
                == (row.plan_hash, row.prepare_at, row.deadline)
            )
        if row.policy_occurrence is not None:
            require(
                (row.policy_occurrence, row.policy_plan, row.policy_version)
                == (row.expiry_occurrence, row.plan_hash, 1)
            )
        if row.retired_occurrence is not None:
            require(
                row.retired_occurrence == row.valid_retired
                and row.enabled is False
                and row.state == "missed"
            )
            require(
                row.expiry_occurrence is None
                or row.expiry_occurrence == row.retired_occurrence
            )
        else:
            require(
                row.state == "confirmed"
                and row.enabled is True
                and row.post_id is not None
                and row.epoch == row.expiry_epoch == spec.epoch
                and row.wall_group_id == spec.group
                and row.policy_occurrence is not None
                and row.confirmed_invocation is not None
                and (
                    row.confirmed_post,
                    row.confirmed_group,
                    row.confirmed_plan,
                    row.confirmed_occurrence,
                    row.confirmed_version,
                    row.confirmed_source,
                    row.confirmed_tree,
                    row.confirmed_oci,
                )
                == (
                    row.post_id,
                    row.wall_group_id,
                    row.plan_hash,
                    row.policy_occurrence,
                    row.policy_version,
                    row.source_sha,
                    row.source_tree,
                    row.installed_oci,
                )
            )
            require(row.predecessor is None or row.predecessor in confirmed)
            confirmed.append(row.due)
        historical.append(row)
    require(
        removed == int(exclude_own)
        and confirmed
        and historical
        and spec.prepare_at >= max(r.deadline for r in historical)
    )
    return (
        historical,
        confirmed[-1],
        _hash(("derivative-roster-v2", *(_hash(tuple(r)) for r in historical))),
    )


async def _source(conn, spec, proof, historical, now, *, locked):
    original, approval = proof.original, proof.approval
    require(
        type(original) is RuntimeSpec
        and original.valid()
        and original.stock()
        and original.identity_policy_version == 1
        and original.entry_source == RESOLVER
    )
    require(
        type(approval) is CurrentOwnerApprovalV2
        and approval.matches(original, spec, now)
    )
    request = (
        await conn.execute(
            text(
                """
        SELECT q.*,s.reuse_metadata,s.regenerate_metadata,s.material_sha,s.recipe_sha
        FROM publication_f6.derivative_request_v1 q
        JOIN publication_f6.derivative_source_metadata_v1 s ON
        (s.target,s.due,s.occurrence,s.known_post,s.invocation,s.plan_hash,s.policy_version,s.source_sha,s.source_tree,s.installed_oci,s.group_id,s.content_status)
        =(q.source_target,q.source_due,q.source_occurrence,q.source_post,q.source_invocation,q.source_plan_hash,q.source_policy_version,q.source_sha,q.source_tree,q.installed_oci,q.source_group,q.source_content_status)
        WHERE q.request_id=:request_id
    """
                + (" FOR SHARE OF q NOWAIT" if locked else "")
            ),
            dict(request_id=spec.derivative_request_id),
        )
    ).one_or_none()
    require(
        request is not None
        and (
            request.request_digest,
            request.approval_digest,
            request.mode,
            request.destination_target,
            request.destination_due,
            UUID(str(request.destination_occurrence)),
        )
        == (
            spec.derivative_request_digest,
            approval.commitment(),
            spec.derivative_mode,
            spec.target,
            spec.due,
            spec.occurrence,
        )
    )
    require(
        (
            request.source_target,
            request.source_due,
            UUID(str(request.source_occurrence)),
            request.source_plan_hash,
            request.source_policy_version,
            request.source_sha,
            request.source_tree,
            request.installed_oci,
            request.source_group,
            UUID(str(request.source_invocation)),
        )
        == (
            original.target,
            original.due,
            original.occurrence,
            original.plan_hash(),
            original.identity_policy_version,
            original.source,
            original.identity_source_tree,
            original.image,
            original.group,
            approval.source_invocation,
        )
    )
    require(
        (
            request.mode == "reuse"
            and request.reuse_metadata == "metadata_candidate_only"
            and request.material_sha == request.source_material_sha
        )
        or (
            request.mode == "regenerate"
            and request.regenerate_metadata == "metadata_candidate_only"
            and request.recipe_sha == request.source_recipe_sha
        )
    )
    matched = [r for r in historical if r.due == original.due]
    require(len(matched) == 1)
    row = matched[0]
    require(
        row.state == "confirmed"
        and (
            row.plan_hash,
            row.prepare_at,
            row.deadline,
            row.epoch,
            row.wall_group_id,
            row.post_id,
            UUID(str(row.policy_occurrence)),
            UUID(str(row.confirmed_invocation)),
        )
        == (
            original.plan_hash(),
            original.prepare_at,
            original.deadline,
            original.epoch,
            original.group,
            request.source_post,
            original.occurrence,
            approval.source_invocation,
        )
    )
    return request


def _parameters(spec, proof, previous, roster):
    approval = proof.approval
    return dict(
        target=spec.target,
        due=spec.due,
        prepare_at=spec.prepare_at,
        deadline=spec.deadline,
        predecessor=previous,
        occurrence=spec.occurrence,
        plan_hash=spec.plan_hash(),
        epoch=spec.epoch,
        policy_version=spec.identity_policy_version,
        source_sha=spec.source,
        source_tree=spec.identity_source_tree,
        installed_oci=spec.image,
        mode=spec.derivative_mode,
        request_id=spec.derivative_request_id,
        request_digest=spec.derivative_request_digest,
        approval_id=spec.derivative_approval_id,
        approval_digest=approval.commitment(),
        app_owner=spec.owner,
        app_channel=spec.channel,
        group_id=spec.group,
        generation_account=spec.generation_account,
        photo_account=spec.photo_account,
        source_plan_hash=proof.original.plan_hash(),
        source_invocation=approval.source_invocation,
        roster_digest=roster,
        observed_at=approval.observed_at,
        expires_at=approval.expires_at,
    )


async def _exact_receipt(conn, params):
    row = (
        (
            await conn.execute(
                text(
                    """SELECT d.*,p.pristine FROM publication_f6.derivative_admission_v2 d
        JOIN publication_f6.derivative_pending_pristine_v2 p USING(target,due,occurrence,mode,request_id,plan_hash)
        WHERE d.request_id=:request_id"""
                ),
                dict(request_id=params["request_id"]),
            )
        )
        .mappings()
        .one_or_none()
    )
    require(row is not None and row["pristine"] is True)
    for key, value in params.items():
        got = row[key]
        if type(value) is UUID:
            got = UUID(str(got))
        require(got == value)
    return True


async def _admit(engine, plan, trusted_authority, *, create):
    require(
        type(plan) is DerivativeJobPlanV2
        and not engine.echo
        and engine.sync_engine.hide_parameters
    )
    spec = plan.validate().destination
    async with engine.begin() as conn:
        if not create:
            await conn.execute(
                text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            )
        await conn.execute(text("SET LOCAL lock_timeout='3s'"))
        await conn.execute(text("SET LOCAL statement_timeout='5s'"))
        await conn.execute(text("SET LOCAL timezone='UTC'"))
        await _fixture(conn)
        # The trusted fixture is invoked only after proving an exact disposable
        # DB endpoint. No actual publisher/owner adapter is registered.
        proof = await trusted_authority(plan)
        require(
            type(proof) is TrustedDerivativeScopeV2
            and type(proof.destination) is RuntimeSpec
            and proof.destination == spec
            and proof.destination.plan_hash() == spec.plan_hash()
        )
        await _target(conn, spec, locked=create)
        now = await Queue(engine)._now(conn)
        existing = (
            (
                await conn.execute(
                    text(
                        """SELECT request_id FROM publication_f6.derivative_admission_v2
            WHERE target=:target OR occurrence=:occurrence OR request_id=:request_id OR request_digest=:request_digest OR approval_id=:approval_id"""
                    ),
                    dict(
                        target=spec.target,
                        occurrence=spec.occurrence,
                        request_id=spec.derivative_request_id,
                        request_digest=spec.derivative_request_digest,
                        approval_id=spec.derivative_approval_id,
                    ),
                )
            )
            .scalars()
            .all()
        )
        require(
            len(existing) <= 1
            and (not existing or UUID(str(existing[0])) == spec.derivative_request_id)
        )
        historical, previous, roster = await _roster(
            conn, spec, now, locked=create, exclude_own=bool(existing)
        )
        await _source(conn, spec, proof, historical, now, locked=create)
        params = _parameters(spec, proof, previous, roster)
        if existing:
            await _exact_receipt(conn, params)
            return "already_materialized"
        if not create:
            return "absent_hold"
        require(now < spec.prepare_at and spec.due > previous)
        collision = (
            await conn.execute(
                text(
                    """SELECT EXISTS(SELECT FROM publication_f6.expiry_scope WHERE occurrence=:occurrence)
            OR EXISTS(SELECT FROM publication_f6.retired_control WHERE occurrence=:occurrence)
            OR EXISTS(SELECT FROM publication_f6.vk_identity_policy WHERE occurrence=:occurrence)
            OR EXISTS(SELECT FROM catruler_admin_prep.grant_v1 WHERE approval=:approval_id OR occurrence=:occurrence)"""
                ),
                params,
            )
        ).scalar_one()
        require(collision is False)
        require(
            await Queue(engine).schedule_locked(
                conn,
                (
                    Slot(
                        spec.target, spec.due, spec.prepare_at, spec.deadline, previous
                    ),
                ),
            )
            == 1
        )
        await conn.execute(
            text(
                "INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled) VALUES(:target,:due,:plan_hash,true)"
            ),
            params,
        )
        await conn.execute(
            text(
                """INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
            VALUES(:target,:due,:prepare_at,:deadline,:plan_hash,:epoch,:occurrence)"""
            ),
            params,
        )
        await conn.execute(
            text(
                """INSERT INTO publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci)
            VALUES(:target,:due,:plan_hash,:occurrence,:policy_version,:source_sha,:source_tree,:installed_oci)"""
            ),
            params,
        )
        # Field list is fixed in source, not caller text. Atomic with the new
        # roster; no worker can see the new slot before its private guard row.
        await conn.execute(
            text(
                """INSERT INTO publication_f6.derivative_admission_v2(target,due,prepare_at,deadline,predecessor,occurrence,plan_hash,epoch,policy_version,source_sha,source_tree,installed_oci,mode,request_id,request_digest,approval_id,approval_digest,app_owner,app_channel,group_id,generation_account,photo_account,source_plan_hash,source_invocation,roster_digest,observed_at,expires_at)
          VALUES(:target,:due,:prepare_at,:deadline,:predecessor,:occurrence,:plan_hash,:epoch,:policy_version,:source_sha,:source_tree,:installed_oci,:mode,:request_id,:request_digest,:approval_id,:approval_digest,:app_owner,:app_channel,:group_id,:generation_account,:photo_account,:source_plan_hash,:source_invocation,:roster_digest,:observed_at,:expires_at)"""
            ),
            params,
        )
        await _exact_receipt(conn, params)
    return "materialized_dormant"


async def materialize_derivative_v2(engine, plan, trusted_authority):
    """One app-owned synthetic append. On lost ACK, reconcile; never retry."""
    return await _admit(engine, plan, trusted_authority, create=True)


async def reconcile_derivative_v2(engine, plan, trusted_authority):
    """Read-only exact receipt, or absent HOLD; no creation after unknown ACK."""
    return await _admit(engine, plan, trusted_authority, create=False)
