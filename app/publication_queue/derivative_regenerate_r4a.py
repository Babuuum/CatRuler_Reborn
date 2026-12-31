"""Synthetic archived canonical regeneration seal and one claim; no generation."""

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from itertools import islice
from pathlib import Path
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from .derivative_admission import (
    CurrentOwnerApprovalV2,
    DerivativeAdmissionError,
    DerivativeJobPlanV2,
    TrustedDerivativeScopeV2,
    _fixture,
    _parameters,
    _roster,
    _target,
    require,
)
from .derivative_guard import DerivativeHoldError, derivative_key
from .derivative_reuse_r1 import _worker_fixture
from .domain import digest
from .generation_adapter import Recipe
from .repository import Queue
from .runtime import RuntimeSpec

_ARCHIVE_SOURCE = "d5827590af9de6434fee1e71c93ef155205b175a"
_ARCHIVE_TREE = "ec240f2208d348a98e35496c8207ef85c46d3500"
_ARCHIVE_PINS = {
    "app/publication_queue/generation_adapter.py": "2ca01f643398737b82294b93fd59f7606fb3e3ada62fc3de34a66f5623e23232",
    "app/services/catruler_daily.py": "fab9af20fb239ded8f6d632a65ac6113d1a75089ec15ae71f6735e6da383b703",
    "app/services/catruler_prompts.py": "da91362810fdaee4a825f54ea537ee7db67eebd2353ab21468bb1b43396ee97e",
    "app/core/services/generation/provider_foundation/routes.py": "a77b265fe37b391c8a111ed7d7cb6050a01abf799d4b5b8b1f08301f97157960",
    "app/services/catruler_workers_free.py": "331fa958ed198fe93ab3db2b678ae4ca4854d455060722bbfa778ea5af82f4b8",
    "app/publication_queue/caption_fallback.py": "31424cbd4673ae79dc75eb7b4dbb9f75102d405e58df0d49ad24033257bdded4",
    "app/publication_queue/prep_worker.py": "5e7bb654649730fdfa1c4f59fee3f5a0cb11893fd74f224d5dfbfbe1e2877838",
}
_ROOT = Path(__file__).resolve().parents[2]
_CATALOG_QUERY_SHA = "ce771cb1135f4c58421ce496d8aa406e7f434f14797f9b8f4e59d485e44c6db3"
# Set exclusively after independent catalog-only synthetic capture; fail closed.
_RAW_R4A_SHA = "7cc877fa6cc9503ce433869618c6f810b9a9354c69c394619cc54036a54fe2a9"
_WORKER_R4A_SHA = "0a3b9ae0e668febaeabf260c44c96dfc7935c0143196ba44addb5cc02124a0bb"
# Separate exact B1 synthetic catalogue pins, filled only after independent capture.
_RAW_R4B1_SHA = "1d4d507f709eaa4ab4cf57c704c5857d9c9ed949d9bdff2f64227c6e49e35048"
_WORKER_R4B1_SHA = "f0ad2c9e6aa93ca1fcf87081f5a7687b8ff0a4c513eef2f6dea5db21313be892"
_RAW_R4B2_SHA = "5817994e38111ac87aadfb6bfd46e73bc34547c814e43bbf960952282327ecd5"
_WORKER_R4B2_SHA = "7b5e0e7919e243ab0ebd75e4704ff5de4d12380b142311fa6a23354a5290e27c"
# Exact R4C raw/worker full overlay pins: held until independent capture.
_RAW_R4C_SHA = "9b813c2e4e0c24fe9516664a5100f2a8f37a33034416d3b5581969813ba23dab"
_WORKER_R4C_SHA = "94e6af1c35da55da60e08b86140fc8e5f58bb4091a71a6ddcd412e63243e9d22"
_MAX = 2147483647
_SEED_DOMAIN = b"catruler-derivative-regenerate-seed-v4\x00"
_ARGS = ":target,:due,:scope,:occurrence,:plan,:request,:approval,:digest"


def _hex(v):
    return (
        type(v) in (str,) and len(v) == 64 and all(c in "0123456789abcdef" for c in v)
    )


def _uuid(v):
    return type(v) is UUID and bool(v.int)


def _compact(values):
    return digest(
        json.dumps(values, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    )


def _first_available(candidates, forbidden):
    # Pure bounded selector. No injected hash function in derive or seal.
    for seed in islice(candidates, 32):
        require(type(seed) in (int,) and 1 <= seed <= _MAX)
        if seed not in forbidden:
            return seed
    raise DerivativeAdmissionError("regeneration_seed_exhaustion_hold")


def derive_seeds_v4(occurrence, source_recipe_sha, old_seeds):
    require(
        _uuid(occurrence)
        and _hex(source_recipe_sha)
        and type(old_seeds) in (tuple,)
        and len(old_seeds) == 4
        and all(type(x) in (int,) and 1 <= x <= _MAX for x in old_seeds)
        and len(set(old_seeds)) == 4
    )
    prefix = _SEED_DOMAIN + occurrence.bytes + bytes.fromhex(source_recipe_sha)
    selected = []
    for ordinal in range(1, 5):
        candidates = (
            1
            + int.from_bytes(
                hashlib.sha256(
                    prefix + bytes([ordinal]) + counter.to_bytes(2, "big")
                ).digest(),
                "big",
            )
            % _MAX
            for counter in range(32)
        )
        selected.append(_first_available(candidates, set(old_seeds) | set(selected)))
    return tuple(selected)


def current_policy(account):
    require(
        type(account) in (str,)
        and len(account) == 32
        and all(c in "0123456789abcdef" for c in account)
    )
    return (
        "cloudflare-direct-free-v4",
        account,
        ("text", "cf_glm_flash", "@cf/zai-org/glm-4.7-flash"),
        ("image", "cf_flux_klein", "@cf/black-forest-labs/flux-2-klein-4b"),
        "no_fallback",
        _MAX,
    )


def new_recipe_sha_v4(
    source_recipe_sha,
    source_plan_hash,
    source_occurrence,
    old_slot,
    prompt_sha,
    policy,
    seeds,
    destination,
):
    require(
        _hex(source_recipe_sha)
        and _hex(source_plan_hash)
        and _uuid(source_occurrence)
        and type(destination) is RuntimeSpec
        and destination.valid()
        and destination.derivative_mode == "regenerate"
        and type(old_slot) in (str,)
        and re.fullmatch(r"[0-9]{8}-[0-9]{2}", old_slot) is not None
        and type(prompt_sha) in (tuple,)
        and len(prompt_sha) == 5
        and all(_hex(v) for v in prompt_sha)
        and policy == current_policy(destination.generation_account)
        and type(seeds) in (tuple,)
        and len(seeds) == 4
        and all(type(x) in (int,) and 1 <= x <= _MAX for x in seeds)
        and len(set(seeds)) == 4
    )
    return _compact(
        (
            "catruler-derivative-regeneration-recipe-v4",
            4,
            source_recipe_sha,
            source_plan_hash,
            str(source_occurrence),
            old_slot,
            prompt_sha,
            policy,
            seeds,
            str(destination.occurrence),
            destination.plan_hash(),
        )
    )


@dataclass(frozen=True, repr=False)
class RegenerationPolicyApprovalV4:
    policy_approval_id: UUID
    request_id: UUID
    approval_id: UUID
    source_plan_hash: str
    source_occurrence: UUID
    source_invocation: UUID
    source_recipe_sha: str
    destination_occurrence: UUID
    destination_plan_hash: str
    app_owner: UUID
    app_channel: UUID
    target: str
    group: int
    account: str
    prompt_sha: tuple[str, ...]
    policy: tuple
    seeds: tuple[int, ...]
    new_recipe_sha: str
    observed_at: datetime
    expires_at: datetime

    def commitment(self):
        require(
            type(self.observed_at) is datetime
            and self.observed_at.tzinfo is UTC
            and type(self.expires_at) is datetime
            and self.expires_at.tzinfo is UTC
        )
        return _compact(
            (
                "catruler-derivative-regen-policy-approval-v4",
                str(self.policy_approval_id),
                str(self.request_id),
                str(self.approval_id),
                self.source_plan_hash,
                str(self.source_occurrence),
                str(self.source_invocation),
                self.source_recipe_sha,
                str(self.destination_occurrence),
                self.destination_plan_hash,
                str(self.app_owner),
                str(self.app_channel),
                self.target,
                self.group,
                self.account,
                self.prompt_sha,
                self.policy,
                self.seeds,
                self.new_recipe_sha,
                self.observed_at.isoformat(timespec="microseconds"),
                self.expires_at.isoformat(timespec="microseconds"),
            )
        )


@dataclass(frozen=True, repr=False)
class TrustedRegenerationScopeV4:
    derivative: TrustedDerivativeScopeV2
    policy_approval: RegenerationPolicyApprovalV4


@dataclass(frozen=True, repr=False)
class RegenerationScopeTicketV4:
    target: str
    due: datetime
    scope_id: UUID
    occurrence: UUID
    plan_hash: str
    request_id: UUID
    approval_id: UUID
    scope_digest: str

    def params(self):
        require(
            type(self.target) in (str,)
            and 0 < len(self.target) <= 128
            and type(self.due) is datetime
            and self.due.tzinfo is UTC
            and all(
                _uuid(x)
                for x in (
                    self.scope_id,
                    self.occurrence,
                    self.request_id,
                    self.approval_id,
                )
            )
            and all(_hex(x) for x in (self.plan_hash, self.scope_digest))
        )
        return dict(
            target=self.target,
            due=self.due,
            scope=self.scope_id,
            occurrence=self.occurrence,
            plan=self.plan_hash,
            request=self.request_id,
            approval=self.approval_id,
            digest=self.scope_digest,
        )


@dataclass(frozen=True, repr=False)
class RegenerationClaimTicketV4:
    scope: RegenerationScopeTicketV4
    owner: UUID
    claimed_at: datetime
    lease_until: datetime
    deployment_until: datetime
    quota_day: date
    quota_used: int


@dataclass(frozen=True, repr=False)
class _ArchivedRecipe:
    prompts: tuple[str, ...] = field(repr=False)
    prompt_sha: tuple[str, ...]
    fingerprints: tuple[str, ...]
    seeds: tuple[int, ...]
    generation_owner: UUID
    profile_hash: str
    winner: int
    caption_meta_sha: str
    recipe_sha: str
    slot: str


async def _catalog(conn, *, worker, catalog_version="r4a"):
    query = (
        _ROOT / "deploy/catruler-queue/derivative-fixture/catalog.sql"
    ).read_bytes()
    require(
        type(catalog_version) in (str,)
        and catalog_version in ("r4a", "r4b1", "r4b2", "r4c")
    )
    raw, worker_pin = {
        "r4a": (_RAW_R4A_SHA, _WORKER_R4A_SHA),
        "r4b1": (_RAW_R4B1_SHA, _WORKER_R4B1_SHA),
        "r4b2": (_RAW_R4B2_SHA, _WORKER_R4B2_SHA),
        "r4c": (_RAW_R4C_SHA, _WORKER_R4C_SHA),
    }[catalog_version]
    expected = worker_pin if worker else raw
    require(expected is not None and digest(query) == _CATALOG_QUERY_SHA)
    require((await conn.execute(text(query.decode()))).scalar_one() == expected)


async def _configure(conn, *, worker, read_only=False, catalog_version="r4a"):
    if read_only:
        await conn.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        )
    for stmt in (
        "SET LOCAL lock_timeout='500ms'",
        "SET LOCAL statement_timeout='5s'",
        "SET LOCAL timezone='UTC'",
        "SET LOCAL search_path=pg_catalog,pg_temp",
    ):
        await conn.execute(text(stmt))
    if worker:
        await _worker_fixture(conn)
    else:
        await _fixture(conn)
    await _catalog(conn, worker=worker, catalog_version=catalog_version)


async def _archive(conn, spec, proof, historical, now):
    original, approval = proof.original, proof.approval
    require(
        type(original) is RuntimeSpec
        and original.valid()
        and original.stock()
        and original.identity_policy_version == 1
        and original.source == _ARCHIVE_SOURCE
        and original.identity_source_tree == _ARCHIVE_TREE
        and original.entry_source == spec.entry_source
        and type(approval) is CurrentOwnerApprovalV2
        and approval.matches(original, spec, now)
    )
    require(
        all(
            digest((_ROOT / path).read_bytes()) == want
            for path, want in _ARCHIVE_PINS.items()
        )
    )
    p = dict(
        request_id=spec.derivative_request_id, target=original.target, due=original.due
    )
    request = (
        await conn.execute(
            text(
                """
      SELECT q.* FROM publication_f6.derivative_request_v1 q
      JOIN publication_f6.vk_identity_confirmed c ON (c.target,c.due,c.occurrence,c.known_post,c.invocation,c.plan_hash,c.policy_version,c.source_sha,c.source_tree,c.installed_oci,c.group_id,c.content_status)
       =(q.source_target,q.source_due,q.source_occurrence,q.source_post,q.source_invocation,q.source_plan_hash,q.source_policy_version,q.source_sha,q.source_tree,q.installed_oci,q.source_group,q.source_content_status)
      WHERE q.request_id=:request_id AND (q.source_target,q.source_due)=(:target,:due)
    """
            ),
            p,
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
            "regenerate",
            spec.target,
            spec.due,
            spec.occurrence,
        )
        and (
            request.source_plan_hash,
            UUID(str(request.source_occurrence)),
            request.source_policy_version,
            request.source_sha,
            request.source_tree,
            request.installed_oci,
            request.source_group,
            UUID(str(request.source_invocation)),
        )
        == (
            original.plan_hash(),
            original.occurrence,
            1,
            original.source,
            original.identity_source_tree,
            original.image,
            original.group,
            approval.source_invocation,
        )
        and request.source_material_sha is None
        and _hex(request.source_recipe_sha)
    )
    old = [row for row in historical if row.due == original.due]
    require(
        len(old) == 1
        and (
            old[0].state,
            old[0].plan_hash,
            old[0].prepare_at,
            old[0].deadline,
            old[0].epoch,
            old[0].wall_group_id,
            old[0].post_id,
        )
        == (
            "confirmed",
            original.plan_hash(),
            original.prepare_at,
            original.deadline,
            original.epoch,
            original.group,
            request.source_post,
        )
    )
    meta = (
        await conn.execute(
            text(
                "SELECT * FROM publication_f6.regeneration_archive_meta_v4(:target,:due)"
            ),
            p,
        )
    ).one_or_none()
    require(
        meta is not None
        and meta.recipe_sha == request.source_recipe_sha
        and type(meta.winner) in (int,)
        and 0 <= meta.winner <= 2
        and _hex(meta.profile_hash)
        and _hex(meta.caption_meta_sha)
    )
    canonical = Recipe.from_due(
        original.generation_account, original.due, caption_version=2
    )
    prompts = tuple(canonical.item_prompt(i) for i in range(5))
    fingerprints = tuple(canonical.fingerprint(i) for i in range(5))
    hashes = tuple(digest(x.encode("utf-8")) for x in prompts)
    require(
        (
            tuple(meta.prompts),
            tuple(meta.prompt_sha),
            tuple(meta.recipe_hashes),
            tuple(meta.seeds),
        )
        == (prompts, hashes, fingerprints, canonical.seeds)
        and all(0 < len(x.encode("utf-8")) <= 16384 for x in prompts)
    )
    rows = (
        await conn.execute(
            text(
                "SELECT ordinal,recipe_hash,account,prompt,route,model,seed,status,reserved_owner FROM publication_f6.generation_item WHERE (target,due)=(:target,:due) ORDER BY ordinal"
            ),
            p,
        )
    ).all()
    require(len(rows) == 5)
    for n, row in enumerate(rows):
        _, route, model, seed = canonical.item(n)
        require(
            (
                row.ordinal,
                row.recipe_hash,
                row.account,
                row.prompt,
                row.route,
                row.model,
                row.seed,
                row.status,
                UUID(str(row.reserved_owner)),
            )
            == (
                n,
                fingerprints[n],
                canonical.account,
                prompts[n],
                route,
                model,
                seed,
                "ready",
                UUID(str(meta.generation_owner)),
            )
        )
    return request, _ArchivedRecipe(
        prompts,
        hashes,
        fingerprints,
        canonical.seeds,
        UUID(str(meta.generation_owner)),
        meta.profile_hash,
        meta.winner,
        meta.caption_meta_sha,
        meta.recipe_sha,
        canonical.slot,
    )


async def seal_regeneration_scope_r4a(
    engine, plan, trusted_authority, *, catalog_version="r4a"
):
    """Synthetic fixture owner only; canonical reconstruction and typed adjunct."""
    require(
        type(plan) is DerivativeJobPlanV2
        and not engine.echo
        and engine.sync_engine.hide_parameters
    )
    spec = plan.validate().destination
    require(spec.derivative_mode == "regenerate")
    async with engine.begin() as conn:
        await _configure(conn, worker=False, catalog_version=catalog_version)
        require(await derivative_key(conn, spec.target, spec.due))
        authority = await trusted_authority(plan)
        require(
            type(authority) is TrustedRegenerationScopeV4
            and type(authority.derivative) is TrustedDerivativeScopeV2
            and type(authority.derivative.destination) is RuntimeSpec
            and authority.derivative.destination == spec
            and type(authority.policy_approval) is RegenerationPolicyApprovalV4
        )
        proof = authority.derivative
        adj = authority.policy_approval
        limit = (
            await conn.execute(
                text("SELECT publication_f6.regeneration_lock_v4(:target,:due)"),
                dict(target=spec.target, due=spec.due),
            )
        ).scalar_one()
        require(type(limit) in (int,) and limit > 0)
        await _target(conn, spec, locked=False)
        now = await Queue(engine)._now(conn)
        require(now < spec.prepare_at)
        historical, predecessor, roster = await _roster(
            conn, spec, now, locked=False, exclude_own=True
        )
        request, arch = await _archive(conn, spec, proof, historical, now)
        params = _parameters(spec, proof, predecessor, roster)
        old = (
            (
                await conn.execute(
                    text(
                        "SELECT * FROM publication_f6.derivative_admission_v2 WHERE request_id=:request_id"
                    ),
                    params,
                )
            )
            .mappings()
            .one()
        )
        for k, v in params.items():
            value = UUID(str(old[k])) if type(v) is UUID else old[k]
            require(value == v)
        policy = current_policy(spec.generation_account)
        seeds = derive_seeds_v4(spec.occurrence, arch.recipe_sha, arch.seeds)
        recipe = new_recipe_sha_v4(
            arch.recipe_sha,
            proof.original.plan_hash(),
            proof.original.occurrence,
            arch.slot,
            arch.prompt_sha,
            policy,
            seeds,
            spec,
        )
        require(
            all(
                _uuid(x)
                for x in (
                    adj.policy_approval_id,
                    adj.request_id,
                    adj.approval_id,
                    adj.source_occurrence,
                    adj.source_invocation,
                    adj.destination_occurrence,
                    adj.app_owner,
                    adj.app_channel,
                )
            )
            and all(
                _hex(x)
                for x in (
                    adj.source_plan_hash,
                    adj.source_recipe_sha,
                    adj.destination_plan_hash,
                    adj.new_recipe_sha,
                )
            )
            and type(adj.prompt_sha) is tuple
            and type(adj.policy) is tuple
            and adj.policy_approval_id
            not in (
                spec.derivative_approval_id,
                spec.derivative_request_id,
                spec.occurrence,
            )
            and type(adj.observed_at) is datetime
            and adj.observed_at.tzinfo is UTC
            and type(adj.expires_at) is datetime
            and adj.expires_at.tzinfo is UTC
            and proof.approval.observed_at
            <= adj.observed_at
            <= now
            < adj.expires_at
            <= proof.approval.expires_at
            and type(adj.group) in (int,)
            and type(adj.seeds) in (tuple,)
            and all(type(x) in (int,) for x in adj.seeds)
        )
        expected = RegenerationPolicyApprovalV4(
            adj.policy_approval_id,
            spec.derivative_request_id,
            spec.derivative_approval_id,
            proof.original.plan_hash(),
            proof.original.occurrence,
            proof.approval.source_invocation,
            arch.recipe_sha,
            spec.occurrence,
            spec.plan_hash(),
            spec.owner,
            spec.channel,
            spec.target,
            spec.group,
            spec.generation_account,
            arch.prompt_sha,
            policy,
            seeds,
            recipe,
            adj.observed_at,
            adj.expires_at,
        )
        require(adj == expected)
        sql_roster = (
            await conn.execute(
                text("SELECT publication_f6.reuse_roster_sha_v2(:target,:due)"), params
            )
        ).scalar_one()
        require(_hex(sql_roster))
        values = dict(
            target=spec.target,
            due=spec.due,
            occurrence=spec.occurrence,
            request_id=spec.derivative_request_id,
            request_digest=spec.derivative_request_digest,
            approval_id=spec.derivative_approval_id,
            approval_digest=proof.approval.commitment(),
            plan_hash=spec.plan_hash(),
            app_owner=spec.owner,
            app_channel=spec.channel,
            epoch=spec.epoch,
            group_id=spec.group,
            account=spec.generation_account,
            photo_account=spec.photo_account,
            prepare_at=spec.prepare_at,
            deadline=spec.deadline,
            source_due=proof.original.due,
            source_occurrence=proof.original.occurrence,
            source_plan_hash=proof.original.plan_hash(),
            source_invocation=proof.approval.source_invocation,
            source_post=request.source_post,
            source_recipe_sha=arch.recipe_sha,
            old_slot=arch.slot,
            old_prompts=list(arch.prompts),
            old_prompt_sha=list(arch.prompt_sha),
            old_recipe_hashes=list(arch.fingerprints),
            old_seeds=list(arch.seeds),
            old_generation_owner=arch.generation_owner,
            old_profile_hash=arch.profile_hash,
            old_caption_winner=arch.winner,
            old_caption_meta_sha=arch.caption_meta_sha,
            policy_approval_id=adj.policy_approval_id,
            policy_approval_digest=adj.commitment(),
            policy_observed_at=adj.observed_at,
            policy_expires_at=adj.expires_at,
            new_seeds=list(seeds),
            new_recipe_sha=recipe,
            roster_sha=sql_roster,
            observed_at=proof.approval.observed_at,
            expires_at=proof.approval.expires_at,
        )
        row = (
            (
                await conn.execute(
                    text(
                        "SELECT * FROM publication_f6.regeneration_scope_v4 WHERE (target,due)=(:target,:due)"
                    ),
                    values,
                )
            )
            .mappings()
            .one_or_none()
        )
        if row is not None:
            for k, v in values.items():
                require((UUID(str(row[k])) if type(v) is UUID else row[k]) == v)
            require(
                (
                    await conn.execute(
                        text(
                            "SELECT publication_f6.regeneration_pending_v4(s) FROM publication_f6.regeneration_scope_v4 s WHERE (s.target,s.due)=(:target,:due)"
                        ),
                        values,
                    )
                ).scalar_one()
                is True
            )
            sid, sd = row["scope_id"], row["scope_digest"]
        else:
            # Fixed field list from the private implementation, never caller SQL.
            columns = ",".join(values)
            placeholders = ",".join(":" + k for k in values)
            sid, sd = (
                await conn.execute(
                    text(
                        f"INSERT INTO publication_f6.regeneration_scope_v4({columns},scope_id,scope_digest,sealed_at) VALUES({placeholders},gen_random_uuid(),repeat('0',64),clock_timestamp()) RETURNING scope_id,scope_digest"
                    ),
                    values,
                )
            ).one()
        if catalog_version in ("r4b2", "r4c"):
            if row is None:
                await conn.execute(
                    text(
                        """
                        INSERT INTO publication_f6.regeneration_b2_scope_protocol_v4
                            (target,due,protocol_id,scope_id,scope_digest,occurrence,
                             request_id,approval_id,plan_hash,source_recipe_sha,new_recipe_sha,
                             marker_xid,sealed_at)
                        VALUES (:target,:due,gen_random_uuid(),:sid,:sd,:occurrence,
                                :request_id,:approval_id,:plan_hash,:source_recipe_sha,:new_recipe_sha,
                                pg_current_xact_id()::text,clock_timestamp())
                    """
                    ),
                    values | dict(sid=sid, sd=sd),
                )
            require(
                (
                    await conn.execute(
                        text(
                            """
                SELECT publication_f6.regeneration_b2_protocol_binding_v4(s,p)
                FROM publication_f6.regeneration_scope_v4 s
                JOIN publication_f6.regeneration_b2_scope_protocol_v4 p USING(target,due)
                WHERE (s.target,s.due) = (:target,:due)
            """
                        ),
                        values,
                    )
                ).scalar_one_or_none()
                is True
            )
        if catalog_version == "r4c":
            if row is None:
                source = (
                    (
                        await conn.execute(
                            text(
                                """
                    SELECT x.*,p.protocol_id
                    FROM publication_f6.regeneration_scope_v4 s
                    JOIN publication_f6.regeneration_b2_scope_protocol_v4 p USING(target,due)
                    CROSS JOIN LATERAL publication_f6.regeneration_r4c_source_v4(s) x
                    WHERE (s.target,s.due)=(:target,:due)
                    """
                            ),
                            values,
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                require(source is not None)
                descriptor = source["source_descriptor"]
                saved = tuple(source["saved_flat"])
                observed = tuple(source["observed_flat"])
                union = tuple(source["union_flat"])

                def pairs(flat):
                    require(len(flat) == 8 and all(type(v) in (int,) for v in flat))
                    result = tuple(zip(flat[::2], flat[1::2], strict=True))
                    require(
                        len(set(result)) == 4
                        and all(
                            -(2**63) < owner < 2**63
                            and owner != 0
                            and 0 < photo < 2**63
                            for owner, photo in result
                        )
                    )
                    return result

                saved_pairs, observed_pairs = pairs(saved), pairs(observed)
                expected_union = tuple(sorted(set(saved_pairs) | set(observed_pairs)))
                require(
                    type(descriptor) in (list,)
                    and len(descriptor) == 18
                    and descriptor[0] == "catruler-regeneration-r4c-source-identity-v4"
                    and tuple(descriptor[1:8])
                    == (
                        values["target"],
                        values["source_due"]
                        .astimezone(UTC)
                        .strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        str(values["source_occurrence"]),
                        values["source_plan_hash"],
                        str(values["source_invocation"]),
                        values["source_post"],
                        values["group_id"],
                    )
                    and descriptor[9] == "confirmed"
                    and descriptor[10] in ("exact_ref_match", "unverified")
                    and _hex(descriptor[8])
                    and len(descriptor[14]) == 4
                    and all(_hex(v) for v in descriptor[14])
                    and tuple(tuple(v) for v in descriptor[13]) == saved_pairs
                    and tuple(tuple(v) for v in descriptor[15]) == observed_pairs
                    and descriptor[16]
                    == hashlib.sha256(
                        b"".join(v.to_bytes(8, "big", signed=True) for v in saved)
                    ).hexdigest()
                    and tuple(tuple(v) for v in descriptor[17]) == expected_union
                    and union == tuple(v for pair in expected_union for v in pair)
                    and (saved_pairs == observed_pairs)
                    == (descriptor[10] == "exact_ref_match")
                    and _compact(descriptor) == source["source_digest"]
                )
                await conn.execute(
                    text(
                        """
                    INSERT INTO publication_f6.regeneration_r4c_publication_scope_v4
                    (target,due,publication_scope_id,scope_id,protocol_id,scope_digest,occurrence,request_id,approval_id,plan_hash,new_recipe_sha,group_id,account,photo_account,deadline,source_digest,saved_flat,observed_flat,union_flat,marker_xid,sealed_at)
                    VALUES (:target,:due,gen_random_uuid(),:sid,:protocol_id,:sd,:occurrence,:request_id,:approval_id,:plan_hash,:new_recipe_sha,:group_id,:account,:photo_account,:deadline,:source_digest,:saved_flat,:observed_flat,:union_flat,pg_current_xact_id()::text,clock_timestamp())
                """
                    ),
                    values
                    | dict(
                        sid=sid,
                        sd=sd,
                        protocol_id=source["protocol_id"],
                        source_digest=source["source_digest"],
                        saved_flat=list(saved),
                        observed_flat=list(observed),
                        union_flat=list(union),
                    ),
                )
            require(
                (
                    await conn.execute(
                        text(
                            """
                SELECT publication_f6.regeneration_r4c_marker_binding_v4(s,p,m)
                FROM publication_f6.regeneration_scope_v4 s
                JOIN publication_f6.regeneration_b2_scope_protocol_v4 p USING(target,due)
                JOIN publication_f6.regeneration_r4c_publication_scope_v4 m USING(target,due)
                WHERE (s.target,s.due)=(:target,:due)
            """
                        ),
                        values,
                    )
                ).scalar_one_or_none()
                is True
            )

        result = RegenerationScopeTicketV4(
            spec.target,
            spec.due,
            UUID(str(sid)),
            spec.occurrence,
            spec.plan_hash(),
            spec.derivative_request_id,
            spec.derivative_approval_id,
            sd,
        )
        result.params()
    return result


async def _worker_call(
    engine,
    scope,
    kind,
    ticket=None,
    current_deployment_until=None,
    *,
    catalog_version="r4a",
):
    require(
        type(scope) is RegenerationScopeTicketV4
        and not engine.echo
        and engine.sync_engine.hide_parameters
    )
    p = scope.params()
    if kind == "claim":
        if (
            type(current_deployment_until) is not datetime
            or current_deployment_until.tzinfo is not UTC
        ):
            return "regeneration_hold", None
        p["current_until"] = current_deployment_until
    try:
        async with engine.begin() as conn:
            await _configure(
                conn,
                worker=True,
                read_only=kind != "claim",
                catalog_version=catalog_version,
            )
            require(await derivative_key(conn, scope.target, scope.due))
            if catalog_version in ("r4b2", "r4c") and kind != "claim":
                report_name = (
                    "report_regeneration_r4c_prep_v4"
                    if catalog_version == "r4c"
                    else "report_regeneration_b2_v4"
                )
                stage = (
                    await conn.execute(
                        text(
                            f"SELECT stage FROM publication_f6.{report_name}({_ARGS})"
                        ),
                        p,
                    )
                ).scalar_one_or_none()
                require(stage == "claimed")
            if kind == "verify":
                require(
                    type(ticket) is RegenerationClaimTicketV4 and ticket.scope == scope
                )
                return (
                    await conn.execute(
                        text(
                            f"SELECT publication_f6.verify_regeneration_r4a_v4({_ARGS},:owner,:claimed,:lease,:deployment_until,:day,:used)"
                        ),
                        p
                        | dict(
                            owner=ticket.owner,
                            claimed=ticket.claimed_at,
                            lease=ticket.lease_until,
                            deployment_until=ticket.deployment_until,
                            day=ticket.quota_day,
                            used=ticket.quota_used,
                        ),
                    )
                ).scalar_one() is True
            name = {
                "claim": (
                    {
                        "r4c": "claim_regeneration_r4c_prep_v4",
                        "r4b2": "claim_regeneration_b2_v4",
                    }.get(catalog_version, "claim_regeneration_r4a_v4")
                ),
                "proof": "proof_regeneration_r4a_v4",
            }[kind]
            args = _ARGS + (",:current_until" if kind == "claim" else "")
            row = (
                await conn.execute(
                    text(f"SELECT * FROM publication_f6.{name}({args})"), p
                )
            ).one_or_none()
            if row is None:
                result = ("regeneration_hold", None)
            elif row.result == "prep_budget_exhausted" and kind == "claim":
                require(row.claim_owner is None and row.lease_until is None)
                result = (row.result, None)
            else:
                require(
                    row.result
                    == (
                        "regen-prep-claimed-r4a"
                        if kind == "claim"
                        else "regen-prep-current-r4a"
                    )
                    and row.claim_owner is not None
                    and row.claimed_at < row.lease_until <= scope.due
                    and row.deployment_until <= row.claimed_at + timedelta(minutes=5)
                    and row.lease_until
                    == min(
                        row.claimed_at + timedelta(seconds=150),
                        scope.due,
                        row.deployment_until,
                    )
                    and row.quota_day == row.claimed_at.astimezone(UTC).date()
                    and (
                        kind != "claim"
                        or row.deployment_until == current_deployment_until
                    )
                    and row.quota_used >= 1
                )
                result = (
                    row.result,
                    RegenerationClaimTicketV4(
                        scope,
                        UUID(str(row.claim_owner)),
                        row.claimed_at,
                        row.lease_until,
                        row.deployment_until,
                        row.quota_day,
                        row.quota_used,
                    ),
                )
        return result
    except (DerivativeAdmissionError, DerivativeHoldError, DBAPIError):
        return False if kind == "verify" else ("regeneration_hold", None)


async def claim_regeneration_r4a(
    engine, scope, current_deployment_until=None, *, catalog_version="r4a"
):
    return await _worker_call(
        engine,
        scope,
        "claim",
        current_deployment_until=current_deployment_until,
        catalog_version=catalog_version,
    )


async def reconcile_regeneration_r4a(engine, scope, *, catalog_version="r4a"):
    return await _worker_call(engine, scope, "proof", catalog_version=catalog_version)


async def verify_regeneration_r4a(engine, ticket, *, catalog_version="r4a"):
    if type(ticket) is not RegenerationClaimTicketV4:
        return False
    return await _worker_call(
        engine, ticket.scope, "verify", ticket, catalog_version=catalog_version
    )
