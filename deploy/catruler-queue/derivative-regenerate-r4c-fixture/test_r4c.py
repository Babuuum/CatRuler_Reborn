"""Owned synthetic fresh B2 preparation and generated-content VK fixture."""

# ruff: noqa: E402
import asyncio
import hashlib
import importlib.util
import json
import logging
import sys
from collections import deque
from contextlib import ExitStack
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email import policy as email_policy
from email.parser import BytesParser
from pathlib import Path
from traceback import extract_tb
from urllib.parse import parse_qsl
from uuid import UUID, uuid4

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))
from unittest.mock import AsyncMock, patch

import httpx
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.publication_queue import derivative_regenerate_r4b2 as b2
from app.publication_queue import derivative_regenerate_r4c as r4c
from app.publication_queue.derivative_admission import (
    CurrentOwnerApprovalV2,
    DerivativeAdmissionError,
    DerivativeJobPlanV2,
    TrustedDerivativeScopeV2,
    materialize_derivative_v2,
)
from app.publication_queue.derivative_regenerate_r4a import (
    RegenerationScopeTicketV4,
    _configure,
    claim_regeneration_r4a,
    seal_regeneration_scope_r4a,
)
from app.publication_queue.domain import Evidence
from app.publication_queue.prep_worker import DirectFreeAuthority
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import (
    DeploymentProof,
    RoleBindings,
    Runtime,
)
from app.publication_queue.vk_queue import BlockedError, VKQueue
from app.services.cloudflare_billing_evidence import BillingFreeProof

sp = importlib.util.spec_from_file_location(
    "b2_fixture", D.parent / "derivative-regenerate-r4b2-fixture/test_b2.py"
)
b2f = importlib.util.module_from_spec(sp)
sp.loader.exec_module(b2f)
b1 = b2f.b1
r4a = b2f.r4a
common = b1.common
EXTRA_A = (
    "r4c-old-observed-save",
    "r4c-old-saved-save",
    "r4c-old-observed-read",
    "r4c-read-timeout",
    "r4c-temp-unknown",
    "r4c-save-unknown",
    "r4c-wall-unknown",
    "r4c-old-post",
    "r4c-retry",
    "r4c-malformed-save",
    "r4c-duplicate-save",
    "r4c-read-diff",
    "r4c-wrong-post",
    "r4c-started-noop",
)
EXTRA_B = (
    "r4c-claim-ack",
    "r4c-start-ack",
    "r4c-terminal-ack",
    "r4c-intent-ack",
    "r4c-save-intent-ack",
    "r4c-save-finish-ack",
    "r4c-wall-finish-ack",
    "r4c-temp-intent-ack",
    "r4c-race",
    "r4c-deferred-early",
    "r4c-deferred-expire",
    "r4c-gate",
    "r4c-concurrent",
    "r4c-drift",
    "r4c-ready-noop",
    "r4c-origin-fault",
    "r4c-photo-stale",
    "r4c-photo-delayed",
)
NAMES = r4a.NAMES[:11] + EXTRA_A + EXTRA_B + ("r4c-old-b2-ready",)
r4a.NAMES = b1.r1.NAMES = common.NAMES = NAMES
ACCOUNT = b1.ACCOUNT
uid = b1.uid
engine = b1.engine
scalar = b1.scalar
exec_sql = b1.exec_sql
rejected = b1.rejected
expect_sqlstate = b1.expect_sqlstate
wait_until = b1.wait_until
authority = b1.authority
PHOTO = "vk1.a.synthetic-r4c-photo"
WALL = "vk1.a.synthetic-r4c-wall"
READER = "vk1.a.synthetic-r4c-reader"


def seed_sql(due):
    sql = r4a.seed_sql(due)
    # Genuine stock positive historical remap on two synthetic new sources;
    # all four observed refs differ from saved: union of eight valid pairs.
    for name in ("r4c-old-observed-save", "r4c-old-observed-read"):
        begin = sql.index("WHERE a.target='" + name + "' AND w.stage='wall'")
        end = sql.index("RESET SESSION AUTHORIZATION;", begin)
        block = sql[begin:end]
        before = "ARRAY[-(:'src_groupid')::bigint,1,-(:'src_groupid')::bigint,2,-(:'src_groupid')::bigint,3,-(:'src_groupid')::bigint,4],\n 'confirmed','exact_ref_match','exact_refs'"
        after = "ARRAY[-(:'src_groupid')::bigint,11,-(:'src_groupid')::bigint,12,-(:'src_groupid')::bigint,13,-(:'src_groupid')::bigint,14],\n 'confirmed','unverified','refs_differ'"
        assert block.count(before) == 1
        sql = sql[:begin] + block.replace(before, after, 1) + sql[end:]
    return sql


async def make_request(e, orig, mode, n, due, *, seconds=300):
    now = (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
    source_invocation = UUID(
        str(
            await scalar(
                e,
                "SELECT invocation FROM publication_f6.derivative_source_metadata_v1 WHERE target=:target",
                {"target": orig.target},
            )
        )
    )
    approved_destination = replace(
        orig, occurrence=uid(500 + n), due=due, deadline=due + timedelta(minutes=5)
    )
    approval = CurrentOwnerApprovalV2(
        uid(300 + n),
        uid(400 + n),
        mode,
        orig.plan_hash(),
        orig.occurrence,
        source_invocation,
        orig.owner,
        orig.channel,
        orig.target,
        orig.group,
        ACCOUNT,
        orig.photo_account,
        uid(500 + n),
        due,
        now,
        now + timedelta(seconds=seconds),
        approved_destination,
    )
    # Reuse exact phase-one canonical SQL commitment; bind values via SQL args.
    sql = (D.parent / "derivative-fixture/insert.sql").read_text()
    sql = sql.split("WITH p AS (", 1)[1]
    sql = "WITH p AS (" + sql
    sql = sql.format(n=n, key=n, mode=mode, target=orig.target)
    sql = sql.replace(
        "('00000000-0000-4001-8000-'||lpad(" + str(n) + "::text,12,'0'))::uuid",
        "CAST(:request AS uuid)",
    )
    sql = sql.replace(
        "s.due+interval '1 day'+" + str(n) + "*interval '1 hour'",
        "CAST(:destination_due AS timestamptz)",
    )
    sql = sql.replace(
        "('00000000-0000-4000-8000-'||lpad(" + str(n) + "::text,12,'0'))::uuid",
        "CAST(:occurrence AS uuid)",
    )
    sql = sql.replace(
        "encode(sha256(convert_to('synthetic approval '||"
        + str(n)
        + "::text,'UTF8')),'hex')",
        "CAST(:approval_digest AS text)",
    )
    async with e.begin() as c:
        await c.execute(
            text(sql),
            dict(
                request=approval.request_id,
                destination_due=due,
                occurrence=approval.destination_occurrence,
                approval_digest=approval.commitment(),
            ),
        )
    request_digest = await scalar(
        e,
        "SELECT request_digest FROM publication_f6.derivative_request_v1 WHERE request_id=:request",
        {"request": approval.request_id},
    )
    destination = replace(
        approved_destination,
        derivative_version=2,
        derivative_mode=mode,
        derivative_request_id=approval.request_id,
        derivative_request_digest=request_digest,
        derivative_approval_id=approval.approval_id,
    )
    return DerivativeJobPlanV2(destination), TrustedDerivativeScopeV2(
        orig, destination, approval
    )


class Stream(httpx.AsyncByteStream):
    def __init__(self, body):
        self.body = body

    async def __aiter__(self):
        yield self.body

    async def aclose(self):
        pass


def vk_response(value):
    raw = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
    return httpx.Response(
        200,
        headers={"content-type": "application/json", "content-length": str(len(raw))},
        stream=Stream(raw),
    )


def form(req):
    items = parse_qsl(
        req.content.decode("utf-8"), strict_parsing=True, keep_blank_values=True
    )
    parsed = dict(items)
    assert len(parsed) == len(items)
    return parsed


class GenMock:
    def __init__(self, old_prompts, seeds):
        self.prompts = tuple(old_prompts)
        self.seeds = tuple(seeds)
        self.calls = []
        self.fail_first = False

    async def __call__(self, req):
        k = len(self.calls)
        await b2f.independent_request(req, k, ACCOUNT, self.prompts, self.seeds)
        self.calls.append(req.url.path)
        if self.fail_first:
            assert k == 0
            raise httpx.ReadTimeout("synthetic generation unknown")
        return b2f.response(k)


class VKMock:
    def __init__(self, spec, old_post, union, old_saved, old_observed, mode):
        self.spec = spec
        self.old_post = old_post
        self.union = set(union)
        self.old_saved = set(old_saved)
        self.old_observed = set(old_observed)
        self.mode = mode
        self.calls = []
        self.saved = []
        self.post = old_post + 30000
        self.wall_date = None
        self.frames = None
        self.caption = None
        self.guid = None
        self.uploaded = []
        self.observed = None
        self.factory_count = 0

    def bind_generated(self, caption, frames):
        assert self.frames is None
        self.caption = caption
        self.frames = tuple(frames)

    async def __call__(self, req):
        method = req.url.path.split("/")[-1]
        assert (
            req.method == "POST"
            and req.url.scheme == "https"
            and not req.headers.get("authorization")
        )
        assert self.frames is not None
        self.calls.append(method)
        n = self.calls.count(method)
        if method == "photos.getWallUploadServer":
            assert str(req.url) == "https://api.vk.ru/method/photos.getWallUploadServer"
            assert form(req) == {
                "group_id": str(self.spec.group),
                "access_token": PHOTO,
                "v": "5.199",
            }
            return vk_response(
                {
                    "response": {
                        "upload_url": f"https://up.vk.com/upload-{n}?cap=SYNTHETIC"
                    }
                }
            )
        if method.startswith("upload-"):
            assert req.url.host == "up.vk.com"
            ordinal = len(self.saved)
            raw = await req.aread()
            ct = req.headers.get("content-type", "")
            assert ct.startswith("multipart/form-data;")
            msg = BytesParser(policy=email_policy.default).parsebytes(
                b"Content-Type: "
                + ct.encode("ascii")
                + b"\r\nMIME-Version: 1.0\r\n\r\n"
                + raw
            )
            assert msg.is_multipart() and not msg.defects
            parts = list(msg.iter_parts())
            assert (
                len(parts) == 1
                and not parts[0].defects
                and parts[0].get_param("name", header="Content-Disposition") == "photo"
            )
            part = parts[0]
            is_png = self.frames[ordinal].startswith(b"\x89PNG")
            assert part.get_filename() == ("image.png" if is_png else "image.jpg")
            assert part.get_content_type() == (
                "image/png" if is_png else "application/octet-stream"
            )
            assert part.get_payload(decode=True) == self.frames[ordinal]
            self.uploaded.append(
                hashlib.sha256(part.get_payload(decode=True)).hexdigest()
            )
            if self.mode == "temp-unknown":
                raise httpx.ReadTimeout("synthetic temp unknown")
            if self.mode == "retry" and len(self.uploaded) == 1:
                return httpx.Response(
                    503, headers={"content-length": "0"}, stream=Stream(b"")
                )
            return vk_response(
                {
                    "photo": "synthetic-photo-result",
                    "server": 1,
                    "hash": "synthetic-hash",
                }
            )
        data = form(req)
        if method == "photos.saveWallPhoto":
            assert str(req.url) == "https://api.vk.ru/method/photos.saveWallPhoto"
            assert data == {
                "group_id": str(self.spec.group),
                "access_token": PHOTO,
                "v": "5.199",
                "photo": "synthetic-photo-result",
                "server": "1",
                "hash": "synthetic-hash",
            }
            if self.mode == "save-unknown":
                raise httpx.ReadTimeout("synthetic save unknown")
            if self.mode == "malformed-save":
                return vk_response({"response": [{"owner_id": True, "id": 1}]})
            if self.mode == "old-observed-save":
                ref = sorted(self.old_observed - self.old_saved)[0]
            elif self.mode == "old-saved-save":
                ref = sorted(self.old_saved)[0]
            elif self.mode == "duplicate-save" and self.saved:
                ref = self.saved[0]
            else:
                ref = (12345, 10000 + n)
            self.saved.append(ref)
            return vk_response({"response": [{"owner_id": ref[0], "id": ref[1]}]})
        if method == "wall.post":
            assert str(req.url) == "https://api.vk.com/method/wall.post"
            assert data == {
                "owner_id": f"-{self.spec.group}",
                "from_group": "1",
                "message": self.caption,
                "attachments": ",".join(f"photo{o}_{p}" for o, p in self.saved),
                "guid": data["guid"],
                "access_token": WALL,
                "v": "5.199",
            }
            assert (
                len(self.saved) == 4
                and len(set(self.saved)) == 4
                and not set(self.saved) & self.union
            )
            self.guid = data["guid"]
            assert UUID(hex=self.guid).hex == self.guid
            if self.mode == "wall-unknown":
                raise httpx.ReadTimeout("synthetic wall unknown")
            self.wall_date = int(datetime.now(UTC).timestamp())
            return vk_response(
                {
                    "response": {
                        "post_id": (
                            self.old_post if self.mode == "old-post" else self.post
                        )
                    }
                }
            )
        assert (
            method == "wall.getById"
            and str(req.url) == "https://api.vk.com/method/wall.getById"
        )
        assert data == {
            "posts": f"-{self.spec.group}_{self.post}",
            "access_token": READER,
            "v": "5.199",
        }
        if self.mode == "read-timeout":
            raise httpx.ReadTimeout("synthetic independent read unknown")
        refs = list(self.saved)
        if self.mode == "read-diff":
            refs = [(o, p + 700) for o, p in refs]
        if self.mode == "old-observed-read":
            refs[0] = sorted(self.old_observed - self.old_saved)[0]
        self.observed = tuple(refs)
        return vk_response(
            {
                "response": [
                    {
                        "owner_id": -self.spec.group,
                        "id": self.post + (1 if self.mode == "wrong-post" else 0),
                        "date": self.wall_date,
                        "text": self.caption,
                        "attachments": [
                            {"type": "photo", "photo": {"owner_id": o, "id": p}}
                            for o, p in refs
                        ],
                    }
                ]
            }
        )


async def original_metadata(e, scope, source_due):
    async with e.begin() as q:
        c = (
            await q.execute(
                text(
                    """
           SELECT i.target,i.due,i.occurrence,i.plan_hash,i.invocation,i.known_post,i.group_id,i.caption_sha,i.publication_status,i.content_status,i.attempt,i.owner,i.observed_refs,i.expected_ref_digest,a.frame_hashes
           FROM publication_f6.vk_identity_confirmed ic JOIN publication_f6.vk_identity_observation i ON i.invocation=ic.invocation JOIN publication_f6.appointment a ON (a.target,a.due)=(ic.target,ic.due)
           WHERE (ic.target,ic.due)=(:target,:due)
           """
                ),
                dict(target=scope.target, due=source_due),
            )
        ).one()
        saved = tuple(
            tuple(r)
            for r in (
                await q.execute(
                    text(
                        "SELECT photo_owner,photo_id FROM publication_f6.vk_item WHERE (target,due)=(:target,:due) AND saved ORDER BY ordinal"
                    ),
                    dict(target=scope.target, due=source_due),
                )
            ).all()
        )
        observed = tuple(zip(c.observed_refs[::2], c.observed_refs[1::2], strict=True))
        union = tuple(sorted(set(saved) | set(observed)))
        independent_ref = hashlib.sha256(
            b"".join(v.to_bytes(8, "big", signed=True) for pair in saved for v in pair)
        ).hexdigest()
        assert independent_ref == bytes(c.expected_ref_digest).hex()
        descriptor = [
            "catruler-regeneration-r4c-source-identity-v4",
            c.target,
            c.due.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            str(c.occurrence),
            c.plan_hash,
            str(c.invocation),
            c.known_post,
            c.group_id,
            c.caption_sha,
            c.publication_status,
            c.content_status,
            str(c.attempt),
            str(c.owner),
            saved,
            c.frame_hashes,
            observed,
            independent_ref,
            union,
        ]
        marker = (
            await q.execute(
                text(
                    "SELECT source_digest,saved_flat,observed_flat,union_flat FROM publication_f6.regeneration_r4c_publication_scope_v4 WHERE (target,due)=(:target,:due)"
                ),
                scope.params(),
            )
        ).one()
        assert marker.source_digest == r4a.compact(descriptor)
        assert tuple(marker.saved_flat) == tuple(v for pair in saved for v in pair)
        assert tuple(marker.observed_flat) == tuple(
            v for pair in observed for v in pair
        )
        assert tuple(marker.union_flat) == tuple(v for pair in union for v in pair)
        assert len(saved) == len(observed) == 4 and 4 <= len(union) <= 8
        sealed = (
            await q.execute(
                text(
                    "SELECT old_prompts,old_seeds,source_recipe_sha,new_recipe_sha FROM publication_f6.regeneration_scope_v4 WHERE (target,due)=(:target,:due)"
                ),
                scope.params(),
            )
        ).one()
        seeds = r4a.independent_seeds(
            scope.occurrence, sealed.source_recipe_sha, sealed.old_seeds
        )
        return (
            c.known_post,
            saved,
            observed,
            union,
            sealed.old_prompts,
            seeds,
            marker.source_digest,
        )


def runtime(worker, plan, scope, stamp, gen, wire):
    spec = plan.destination
    roles = r4c.SyntheticRegenerationVKRoles(spec)
    switches = {"wrong": None}

    async def prove(wanted):
        assert wanted == spec
        p = DeploymentProof(
            spec.plan_hash(),
            spec.source,
            spec.image,
            spec.host,
            spec.restore_floor,
            True,
            True,
            datetime.now(UTC) + timedelta(minutes=4),
            spec.identity_source_tree,
        )
        return replace(p, **switches["wrong"]) if switches["wrong"] else p

    rt = Runtime(
        spec,
        worker,
        prove,
        roles,
        transport_factory=r4c.SyntheticRegenerationVKTransportFactory(wire),
    )
    fixture = b2.SyntheticB2Fixture(
        b2.SyntheticBillingObservationV4(
            "cloudflare", ACCOUNT, "free", "unverified", stamp, False
        ),
        BillingFreeProof(
            ACCOUNT, spec.plan_hash(), stamp, stamp + timedelta(minutes=4)
        ),
        DirectFreeAuthority(
            ACCOUNT, stamp + timedelta(minutes=4), True, True, True, True
        ),
        gen,
    )
    rt.bind_regeneration_r4c_scope(scope, fixture)
    rt.bind_diagnostic_run(uuid4())
    return rt, switches


async def prepare(e, rt, scope, gen, wire):
    # Pass-through only. No added DB calls on the successful path, no new
    # authority, time/lease changes, retries, or secret-bearing exception text.
    from contextlib import ExitStack
    from time import monotonic
    from traceback import extract_tb

    controller = rt._regeneration_b2
    began = monotonic()
    stamp = controller.fixture.observation.dashboard_observed_at
    phases = []
    failure = []
    known = {"claim": None, "verify": None, "prepare": None}
    allowed_phases = {
        "pending",
        "claimed",
        "attempt_db_only",
        "planned",
        "next",
        "reserved",
        "possible_wire",
        "all_stored",
        "ready",
    }
    allowed_sqlstate = {
        "23514",
        "23505",
        "55P03",
        "57014",
        "42501",
        "40001",
        "40P01",
        "25P02",
        "08006",
        "08003",
    }

    def instrument(name, actual):
        async def pass_through(*args, **kwargs):
            marker = {"phase": name, "elapsed_ms": round((monotonic() - began) * 1000)}
            if (
                name == "gate"
                and args
                and type(args[0]) in (str,)
                and args[0] in allowed_phases
            ):
                marker["gate"] = args[0]
                if len(args) > 1 and type(args[1]) in (int,) and 0 <= args[1] <= 5:
                    marker["prefix"] = args[1]
            phases.append(marker)
            try:
                return await actual(*args, **kwargs)
            except Exception as err:
                if not failure:
                    chain = extract_tb(err.__traceback__)
                    last = chain[-1] if chain else None
                    code = getattr(getattr(err, "orig", None), "sqlstate", None)
                    failure.append(
                        marker
                        | {
                            "exception_type": type(err).__name__,
                            "file": Path(last.filename).name if last else None,
                            "function": last.name if last else None,
                            "line": last.lineno if last else None,
                            "sqlstate": code if code in allowed_sqlstate else None,
                        }
                    )
                raise

        return pass_through

    try:
        with ExitStack() as stack:
            for name in (
                "claim",
                "verify",
                "start",
                "reserve",
                "generate",
                "store",
                "finish",
                "gate",
            ):
                stack.enter_context(
                    patch.object(
                        controller, name, instrument(name, getattr(controller, name))
                    )
                )
            status, cap = await rt.prepare_claim()
            known["claim"] = status
            assert status == "prep_claimed"
            known["verify"] = await rt.verify_prepare_claim(cap)
            assert known["verify"] == "prep_claim_current"
            known["prepare"] = await rt.prepare_from_claim(cap)
            assert known["prepare"] == "prepared"
    except Exception:
        diagnostic = {
            "scope": scope.target,
            "db_start": stamp.isoformat(),
            "elapsed_ms": round((monotonic() - began) * 1000),
            "due": scope.due.isoformat(),
            "status": known,
            "mock_handler_count": len(gen.calls),
            "last_phases": phases[-12:],
            "exception": failure[-1] if failure else None,
        }
        try:
            async with e.begin() as q:
                row = (
                    await q.execute(
                        text(
                            "SELECT clock_timestamp() AS db_now,state,prepare_started,lease_until,deadline FROM publication_f6.appointment WHERE (target,due)=(:target,:due)"
                        ),
                        scope.params(),
                    )
                ).one()
                diagnostic |= {
                    "db_now": row.db_now.isoformat(),
                    "appointment_state": row.state,
                    "prepare_started": row.prepare_started,
                    "seconds_to_due": round(
                        (scope.due - row.db_now).total_seconds(), 3
                    ),
                    "seconds_to_deadline": round(
                        (row.deadline - row.db_now).total_seconds(), 3
                    ),
                    "seconds_to_lease": (
                        round((row.lease_until - row.db_now).total_seconds(), 3)
                        if row.lease_until
                        else None
                    ),
                    "seconds_to_free_proof": round(
                        (
                            controller.fixture.authority.valid_until - row.db_now
                        ).total_seconds(),
                        3,
                    ),
                    "seconds_to_billing_proof": round(
                        (
                            controller.fixture.billing.expires - row.db_now
                        ).total_seconds(),
                        3,
                    ),
                }
                table_counts = {}
                for table in (
                    "regeneration_claim_witness_v4",
                    "regeneration_b2_prepare_attempt_v4",
                    "regeneration_b2_start_witness_v4",
                    "regeneration_b2_reservation_v4",
                    "regeneration_b2_wire_v4",
                    "regeneration_b2_result_v4",
                    "regeneration_generated_origin_v4",
                ):
                    table_counts[table] = (
                        await q.execute(
                            text(
                                f"SELECT count(*) FROM publication_f6.{table} WHERE (target,due)=(:target,:due)"
                            ),
                            scope.params(),
                        )
                    ).scalar_one()
                diagnostic["counts"] = table_counts
                diagnostic["generation_statuses"] = [
                    (r.ordinal, r.status)
                    for r in (
                        await q.execute(
                            text(
                                "SELECT ordinal,status FROM publication_f6.generation_item WHERE (target,due)=(:target,:due) ORDER BY ordinal"
                            ),
                            scope.params(),
                        )
                    ).all()
                ]
            report = await controller.report()
            diagnostic["report"] = {
                "stage": report.stage,
                "prefix": report.prefix,
                "within_window": report.within_window,
            }
        except Exception as err:
            diagnostic["metadata_read_failure_type"] = type(err).__name__
        print(
            json.dumps({"R4C_PREPARATION_DIAGNOSTIC_HOLD": diagnostic}, sort_keys=True),
            flush=True,
        )
        raise
    print(
        json.dumps(
            {
                "R4C_PREPARATION_SCOPE": {
                    "scope": scope.target,
                    "db_start": stamp.isoformat(),
                    "elapsed_ms": round((monotonic() - began) * 1000),
                    "status": known,
                    "mock_handler_count": len(gen.calls),
                }
            },
            sort_keys=True,
        ),
        flush=True,
    )
    assert len(gen.calls) == 5 and not rt.roles.hits and not wire.calls
    assert await rt.preparation_ready_proof() == "ready_proven"
    async with e.begin() as q:
        a = (
            await q.execute(
                text(
                    "SELECT state,caption,frames,frame_hashes FROM publication_f6.appointment WHERE (target,due)=(:target,:due)"
                ),
                scope.params(),
            )
        ).one()
        o = (
            await q.execute(
                text(
                    "SELECT payload_hashes,payload_lengths,pixel_hashes FROM publication_f6.regeneration_generated_origin_v4 WHERE (target,due)=(:target,:due)"
                ),
                scope.params(),
            )
        ).one()
        assert a.state == "ready"
        frames = tuple(bytes(v) for v in a.frames)
        expected = tuple(
            b2f.output_image(k, "JPEG" if k == 2 else "PNG") for k in range(1, 5)
        )
        assert frames == expected and a.caption == "Кот и дебют."
        assert (
            tuple(a.frame_hashes)
            == tuple(hashlib.sha256(v).hexdigest() for v in frames)
            == tuple(o.payload_hashes[1:])
        )
        assert tuple(o.payload_lengths) == (len(a.caption.encode()),) + tuple(
            len(v) for v in frames
        )
        assert (
            tuple(o.pixel_hashes) == tuple(b2f.independent_pixel(v) for v in frames)
            and len(set(o.pixel_hashes)) == 4
        )
        wire.bind_generated(a.caption, frames)


async def before_r4c(socket, due):
    """Actual old B2 READY (five mock generation calls) before R4C DDL."""
    e = engine(socket)
    w = None
    granted = False
    try:
        await wait_until(e, due + timedelta(seconds=31), 45)
        # Exact same isolated synthetic quota fixture selection as B2 full
        # test; cap50 for >30 fresh targets. Prior source/real quotas untouched.
        await exec_sql(
            e,
            "UPDATE publication_f6.free_policy SET daily_prep_limit=50 WHERE account=:a",
            dict(a=ACCOUNT),
        )
        assert (
            await scalar(
                e,
                "SELECT daily_prep_limit FROM publication_f6.free_policy WHERE account=:a",
                dict(a=ACCOUNT),
            )
            == 50
        )
        raw = await b1.catalog_counter(e)
        name = "r4c-old-b2-ready"
        n = NAMES.index(name) + 1
        future = await b1.now(e) + timedelta(minutes=10, seconds=25)
        plan, proof = await r4a.make_request(
            e, r4a.original(due, n), "regenerate", n, future
        )
        adj = await r4a.adjunct(e, proof, n)
        assert (
            await materialize_derivative_v2(e, plan, authority(proof))
            == "materialized_dormant"
        )
        scope = await seal_regeneration_scope_r4a(
            e, plan, authority(adj), catalog_version="r4b2"
        )
        await exec_sql(
            e, "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker"
        )
        granted = True
        w = engine(socket, "catruler_queue_worker")
        await wait_until(e, future - timedelta(minutes=10) + timedelta(seconds=1), 40)
        called = []

        async def handler(req):
            k = len(called)
            called.append(req.url.path)
            return b2f.response(k)

        rt, poison = b2f.runtime(w, plan, scope, await b1.now(e), handler)
        status, cap = await rt.prepare_claim()
        assert status == "prep_claimed"
        assert await rt.prepare_from_claim(cap) == "prepared" and len(called) == 5
        assert (
            await rt.preparation_ready_proof() == "ready_proven"
            and poison.await_count == 0
        )
        print("E01_ACTUAL_PRIOR_B2_MOCK_READY_BEFORE_R4C_DDL", flush=True)
    finally:
        if w is not None:
            await w.dispose()
        try:
            if granted:
                await exec_sql(
                    e,
                    "REVOKE USAGE ON SCHEMA publication_f6 FROM catruler_queue_worker",
                )
                assert await b1.catalog_counter(e) == raw
                print("E01_PRIOR_B2_NAMESPACE_EXACT_RAW_COUNTER_RESTORED", flush=True)
        finally:
            await e.dispose()


async def counts(e, scope):
    names = (
        "regeneration_send_witness_v4",
        "vk_run",
        "vk_item",
        "vk_intent",
        "vk_identity_read_lifecycle",
        "vk_identity_observation",
        "generation_item",
        "caption_attempt",
        "regeneration_generated_origin_v4",
    )
    async with e.begin() as q:
        result = []
        for name in names:
            result.append(
                (
                    await q.execute(
                        text(
                            f"SELECT count(*) FROM publication_f6.{name} WHERE (target,due)=(:target,:due)"
                        ),
                        scope.params(),
                    )
                ).scalar_one()
            )
        return tuple(result)


async def snapshot(e, scope):
    names = (
        "appointment",
        "event",
        "regeneration_r4c_publication_scope_v4",
        "regeneration_send_witness_v4",
        "vk_run",
        "vk_item",
        "vk_intent",
        "vk_identity_read_lifecycle",
        "vk_identity_observation",
        "generation_item",
        "caption_attempt",
        "regeneration_claim_witness_v4",
        "regeneration_b2_prepare_attempt_v4",
        "regeneration_b2_start_witness_v4",
        "regeneration_b2_reservation_v4",
        "regeneration_b2_wire_v4",
        "regeneration_b2_result_v4",
        "regeneration_generated_origin_v4",
        "expiry_audit",
        "retired_control",
    )
    parts = [
        "SELECT to_jsonb(x) AS item FROM publication_f6."
        + name
        + " x WHERE (target,due)=(:target,:due)"
        for name in names
    ]
    return await scalar(
        e,
        "SELECT encode(sha256(convert_to(jsonb_agg(item ORDER BY item::text)::text,'UTF8')),'hex') FROM ("
        + " UNION ALL ".join(parts)
        + ") r",
        scope.params(),
    )


async def generic_rejected(call):
    try:
        await call
    except BlockedError:
        return
    raise AssertionError("generic generated VK consumer unexpectedly admitted")


async def publish(rt):
    actual_factory = r4c.SyntheticRegenerationVKTransportFactory.__call__

    def measured_factory(self):
        if type(self.handler) is VKMock:
            self.handler.factory_count += 1
        return actual_factory(self)

    # Already-generated paths cannot resolve a generation provider or billing,
    # even if a real old proof has expired. Only typed synthetic VK roles.
    with (
        patch.object(
            r4c.SyntheticRegenerationVKTransportFactory, "__call__", measured_factory
        ),
        patch.object(
            rt._regeneration_b2.policy,
            "status",
            side_effect=AssertionError("provider policy after READY"),
        ),
        patch.object(
            rt._regeneration_b2.policy,
            "authorize",
            side_effect=AssertionError("provider authorization after READY"),
        ),
        patch.object(
            rt._regeneration_b2,
            "_billing",
            side_effect=AssertionError("billing after READY"),
        ),
        patch.object(
            b2.MockOnlyPostGenerator,
            "_make_client",
            side_effect=AssertionError("generation after READY"),
        ),
        patch.object(
            httpx,
            "AsyncHTTPTransport",
            side_effect=AssertionError("real transport construction"),
        ),
    ):
        return await rt.publish_once()


async def proof_without_effects(e, rt, scope):
    from contextlib import ExitStack

    before = await snapshot(e, scope)
    hits = rt.roles.hits
    with ExitStack() as stack:
        for cls, name in (
            (r4c.SyntheticRegenerationVKRoles, "reader"),
            (r4c.SyntheticRegenerationVKRoles, "community"),
            (r4c.SyntheticRegenerationVKRoles, "photo"),
            (r4c.SyntheticRegenerationVKRoles, "provider"),
            (r4c.SyntheticRegenerationVKTransportFactory, "__call__"),
            (b2.MockOnlyPostGenerator, "_make_client"),
        ):
            stack.enter_context(
                patch.object(
                    cls, name, side_effect=AssertionError("read-only proof callback")
                )
            )
        for obj, name in (
            (rt._regeneration_b2.policy, "status"),
            (rt._regeneration_b2.policy, "authorize"),
            (rt._regeneration_b2, "_billing"),
            (rt._regeneration_b2, "_read"),
        ):
            stack.enter_context(
                patch.object(
                    obj,
                    name,
                    side_effect=AssertionError("read-only proof spending callback"),
                )
            )
        result = await rt.publication_proof()
        report = await rt.regeneration_publication_report()
        ready = await rt.preparation_ready_proof()
    assert await snapshot(e, scope) == before and rt.roles.hits == hits
    return result, report, ready


async def no_repeat(rt, wire):
    before = len(wire.calls), rt.roles.hits, wire.factory_count
    proof = await rt.publication_proof()
    assert await publish(rt) == "not_admitted"
    assert (len(wire.calls), rt.roles.hits, wire.factory_count) == before
    return proof


CLAIM_SQL = (
    "SELECT * FROM publication_f6.claim_regeneration_send_v4("
    ":target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until,:invocation)"
)
BIND_SQL = (
    "SELECT publication_f6.bind_regeneration_send_v4("
    ":target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until,:invocation,"
    ":owner,:attempt,:state,:stage,:ordinal,:seq)"
)
REPORT_SQL = (
    "SELECT * FROM publication_f6.report_regeneration_send_v4("
    ":target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until)"
)


async def claim_args(e, rt, scope, seconds=100):
    return scope.params() | dict(
        current_until=await b1.now(e) + timedelta(seconds=seconds),
        invocation=rt._diagnostic_run,
    )


async def exercise_claim_boundaries(e, w1, w2, scopes, runtimes, wires):
    name = "r4c-race"
    rt, _ = runtimes[name]
    args = await claim_args(e, rt, scopes[name])
    async with w1.connect() as q:
        tx = await q.begin()
        try:
            await _configure(q, worker=True, catalog_version="r4c")
            assert (
                await q.execute(text("SELECT pg_backend_pid()"))
            ).scalar_one() != await scalar(w2, "SELECT pg_backend_pid()")
            row = (await q.execute(text(CLAIM_SQL), args)).one()
            assert row.send_owner is not None
            await expect_sqlstate(
                exec_sql(w2, CLAIM_SQL, args | dict(invocation=uuid4())),
                "55P03",
            )
            await tx.commit()
        finally:
            await q.rollback()
    assert await counts(e, scopes[name]) == (1, 1, 4, 0, 0, 0, 5, 1, 1)
    exact = args | dict(
        owner=row.send_owner,
        attempt=row.attempt,
        state="uploading",
        stage=None,
        ordinal=None,
        seq=None,
    )
    assert row.lease_until <= args["current_until"]
    assert await scalar(w2, BIND_SQL, exact) is True
    for changes in (
        dict(owner=uuid4()),
        dict(attempt=uuid4()),
        dict(invocation=uuid4()),
        dict(scope=uuid4()),
        dict(state="intent"),
        dict(current_until=await b1.now(e)),
    ):
        assert await scalar(w2, BIND_SQL, exact | changes) is False
    # Rollback-only sentinel: neither generated send bind nor source identity
    # report may call the old source material helper.
    async with e.connect() as q:
        tx = await q.begin()
        try:
            await q.execute(
                text(
                    "CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$ BEGIN RAISE check_violation USING MESSAGE='synthetic old bytes inaccessible'; END $$"
                )
            )
            await q.execute(
                text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
            )
            assert (await q.execute(text(BIND_SQL), exact)).scalar_one() is True
            assert (await q.execute(text(REPORT_SQL), exact)).one().state == "uploading"
        finally:
            await tx.rollback()
    assert await no_repeat(rt, wires[name]) == "not_admitted" and not rt.roles.hits
    for name in ("r4c-deferred-early", "r4c-deferred-expire"):
        rt, _ = runtimes[name]
        scope = scopes[name]
        before = await snapshot(e, scope)
        args = await claim_args(e, rt, scope, 4 if name.endswith("expire") else 100)
        async with w1.connect() as q:
            tx = await q.begin()
            try:
                await _configure(q, worker=True, catalog_version="r4c")
                if name.endswith("early"):
                    await q.execute(text("SET CONSTRAINTS ALL IMMEDIATE"))
                    await expect_sqlstate(q.execute(text(CLAIM_SQL), args), "23514")
                else:
                    created = (await q.execute(text(CLAIM_SQL), args)).one()
                    await wait_until(
                        e, created.lease_until + timedelta(milliseconds=50), 8
                    )
                    await expect_sqlstate(tx.commit(), "23514")
            finally:
                await q.rollback()
                assert not q.in_transaction() and q.get_transaction() is None
        assert await snapshot(e, scope) == before
        assert not rt.roles.hits and not wires[name].calls
    print(
        "E04_ACTUAL_DISTINCT_BACKEND_SEND_CLAIM_NOWAIT_DEFERRED_ROLLBACK_NO_RECLAIM",
        flush=True,
    )


async def exercise_ack(e, name, rt, wire, scope):
    method, desired = {
        "r4c-claim-ack": ("acquire", None),
        "r4c-start-ack": ("identity_read_ticket", None),
        "r4c-terminal-ack": ("record_identity", None),
        "r4c-intent-ack": ("reserve", "wall"),
        "r4c-save-intent-ack": ("reserve", "save"),
        "r4c-save-finish-ack": ("finish", "save"),
        "r4c-wall-finish-ack": ("finish", "wall"),
        "r4c-temp-intent-ack": ("reserve", "temp"),
    }[name]
    actual = getattr(r4c._GeneratedVKQueue, method)
    dropped = []

    async def lost(self, *a, **k):
        value = await actual(self, *a, **k)
        if desired is not None and a[1].stage != desired:
            return value
        dropped.append(1)
        raise RuntimeError("synthetic committed ACK loss")

    with patch.object(r4c._GeneratedVKQueue, method, lost):
        result = await publish(rt)
    assert dropped == [1], (name, result)
    assert result != "confirmed" and "provider" not in rt.roles.hits
    calls = wire.calls
    if name == "r4c-claim-ack":
        assert not calls and not rt.roles.hits
    if name == "r4c-start-ack":
        assert calls.count("wall.post") == 1 and calls.count("wall.getById") == 0
    if name == "r4c-terminal-ack":
        assert (
            calls.count("wall.getById") == 1
            and await rt.publication_proof() == "confirmed"
        )
    if name == "r4c-intent-ack":
        assert calls.count("wall.post") == 0
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                scope.params(),
            )
            == "intent"
        )
    if name == "r4c-temp-intent-ack":
        assert not any(v.startswith("upload-") for v in calls)
    if name == "r4c-save-intent-ack":
        assert calls.count("photos.saveWallPhoto") == 0
        assert calls.count("wall.post") == 0
    if name == "r4c-save-finish-ack":
        assert (
            calls.count("photos.saveWallPhoto") == 1 and calls.count("wall.post") == 0
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.vk_item WHERE (target,due)=(:target,:due) AND saved",
                scope.params(),
            )
            == 1
        )
    if name == "r4c-wall-finish-ack":
        assert calls.count("wall.post") == 1 and calls.count("wall.getById") == 0
        assert (await rt.regeneration_publication_report()).state == "accepted"
    await no_repeat(rt, wire)


async def exercise_wire_race(rt, wire, *, failure=False):
    queue = r4c._GeneratedVKQueue
    actual = queue.gate_wire
    evidence = queue._current_evidence
    entered = asyncio.Event()
    release = asyncio.Event()
    checked = []
    seen = []

    async def check(self):
        checked.append(1)
        if failure:
            raise DerivativeAdmissionError()
        entered.set()
        await release.wait()
        return await evidence(self)

    async def overlap(self, gate, req, *tokens):
        if (
            str(req.url).endswith("/photos.saveWallPhoto")
            or str(req.url).endswith("/wall.post")
            or str(req.url).endswith("/wall.getById")
        ):
            url = str(req.url)
            if url not in seen:
                seen.append(url)
                entered.clear()
                release.clear()
                n = len(checked)
                with patch.object(queue, "_current_evidence", check):
                    if failure:
                        await rejected(actual(self, gate, req, *tokens))
                        await rejected(actual(self, gate, req, *tokens))
                        assert len(checked) == n + 1
                        raise DerivativeAdmissionError()
                    a = asyncio.create_task(actual(self, gate, req, *tokens))
                    try:
                        await asyncio.wait_for(entered.wait(), 5)
                        await rejected(actual(self, gate, req, *tokens))
                        assert len(checked) == n + 1
                    finally:
                        release.set()
                        await a
                return
        return await actual(self, gate, req, *tokens)

    with patch.object(queue, "gate_wire", overlap):
        result = await publish(rt)
    if failure:
        assert len(seen) == 1 and wire.calls.count("photos.saveWallPhoto") == 0
        assert wire.calls.count("wall.post") == 0 and result != "confirmed"
    else:
        assert result == "confirmed" and len(seen) == 3
        assert wire.calls.count("photos.saveWallPhoto") == 4
        assert wire.calls.count("wall.post") == wire.calls.count("wall.getById") == 1
    await no_repeat(rt, wire)


EXPECTED_PUBLICATION_RESULT = {
    "exact": "confirmed",
    "remap": "confirmed",
    "r4c-old-observed-save": "upload_unknown",
    "r4c-old-saved-save": "upload_unknown",
    "r4c-read-timeout": "accepted_unverified",
    "r4c-old-observed-read": "confirmed_unverified",
    "r4c-temp-unknown": "upload_unknown",
    "r4c-save-unknown": "upload_unknown",
    "r4c-wall-unknown": "unknown",
    "r4c-old-post": "unknown",
    "r4c-retry": "confirmed",
    "r4c-malformed-save": "upload_unknown",
    "r4c-duplicate-save": "upload_unknown",
    "r4c-read-diff": "confirmed_unverified",
    "r4c-wrong-post": "accepted_unverified",
}


async def exercise_result(e, rt, wire, scope, name, info):
    expected = EXPECTED_PUBLICATION_RESULT[name]
    result = await publish(rt)
    assert result == expected, (name, result, tuple(wire.calls))
    assert "provider" not in rt.roles.hits
    assert wire.calls.count("wall.post") <= 1 and wire.calls.count("wall.getById") <= 1
    if expected in ("confirmed", "confirmed_unverified"):
        report = await rt.regeneration_publication_report()
        assert report.state == "confirmed" and report.known_post == wire.post
        assert report.source_digest == info[-1]
        assert report.publication_status == "confirmed"
        assert report.content_status == (
            "exact_ref_match" if expected == "confirmed" else "unverified"
        )
        if name == "r4c-old-observed-read":
            assert report.content_reason == "old_ref_collision"
        assert (
            len(wire.saved) == 4
            and len(set(wire.saved)) == 4
            and not wire.union.intersection(wire.saved)
        )
        assert wire.calls.count("wall.post") == wire.calls.count("wall.getById") == 1
        assert wire.uploaded[-4:] == [
            hashlib.sha256(v).hexdigest() for v in wire.frames
        ]
        if name == "r4c-retry":
            assert len(wire.uploaded) == 5 and wire.uploaded[0] == wire.uploaded[1]
        assert await scalar(
            e,
            "SELECT attempt::text FROM publication_f6.vk_run WHERE (target,due)=(:target,:due)",
            scope.params(),
        ) == str(UUID(hex=wire.guid))
        async with e.begin() as q:
            saved = (
                await q.execute(
                    text(
                        "SELECT photo_owner,photo_id FROM publication_f6.vk_item WHERE (target,due)=(:target,:due) ORDER BY ordinal"
                    ),
                    scope.params(),
                )
            ).all()
            assert [tuple(x) for x in saved] == wire.saved
            row = (
                await q.execute(
                    text(
                        "SELECT observed_refs,known_post,caption_sha FROM publication_f6.vk_identity_observation WHERE (target,due)=(:target,:due)"
                    ),
                    scope.params(),
                )
            ).one()
            assert (
                row.known_post == wire.post
                and row.caption_sha == hashlib.sha256(wire.caption.encode()).hexdigest()
            )
            assert tuple(row.observed_refs) == tuple(
                n for ref in wire.observed for n in ref
            )
            if expected == "confirmed":
                assert tuple(wire.observed) == tuple(wire.saved)
            elif name == "r4c-old-observed-read":
                assert set(wire.observed).intersection(wire.union) == {
                    sorted(wire.old_observed - wire.old_saved)[0]
                }
            else:
                assert not set(wire.observed).intersection(wire.union) and tuple(
                    wire.observed
                ) != tuple(wire.saved)
    elif name in ("r4c-wall-unknown", "r4c-old-post"):
        assert (
            wire.calls.count("wall.post") == 1 and wire.calls.count("wall.getById") == 0
        )
    elif expected == "upload_unknown":
        assert (
            wire.calls.count("wall.post") == 0 and wire.calls.count("wall.getById") == 0
        )
        assert wire.calls.count("photos.saveWallPhoto") == (
            0
            if name.endswith("temp-unknown")
            else 2 if name.endswith("duplicate-save") else 1
        )
    elif expected == "accepted_unverified":
        report = await rt.regeneration_publication_report()
        assert (
            report.state == "accepted"
            and report.publication_status == "accepted_unverified"
            and report.content_status == "unverified"
        )
        assert (
            report.known_post == wire.post
            and wire.calls.count("wall.getById") == wire.calls.count("wall.post") == 1
        )
    proof, report, ready = await proof_without_effects(e, rt, scope)
    assert ready == "not_admitted"
    if expected in ("confirmed", "confirmed_unverified", "accepted_unverified"):
        assert proof == expected
    await no_repeat(rt, wire)


SEND_DIAG_METHODS = (
    "acquire",
    "_before_role",
    "_current_evidence",
    "_bind_fields",
    "_bind",
    "reserve",
    "reconcile_save",
    "finish",
    "known",
    "identity_read_ticket",
    "record_identity",
    "finish_identity_unknown",
    "gate_wire",
)
SEND_DIAG_RESULTS = set(EXPECTED_PUBLICATION_RESULT.values()) | {
    "not_admitted",
    "idle",
    "save_intent_unresolved",
    "temp_observed/save_unconfirmed",
    "no_known_receipt",
}
SEND_DIAG_CLASSES = {
    "DerivativeAdmissionError",
    "RuntimeDeniedError",
    "BlockedError",
    "AssertionError",
    "ValueError",
    "TypeError",
    "TimeoutError",
    "ReadTimeout",
    "ConnectTimeout",
    "IntegrityError",
    "DBAPIError",
    "OperationalError",
    "ProgrammingError",
    "InterfaceError",
    "UndefinedColumnError",
    "AmbiguousColumnError",
    "RuntimeError",
    "ConnectionError",
    "ProviderError",
}
SEND_DIAG_SQLSTATES = {
    "23514",
    "23505",
    "55P03",
    "57014",
    "42501",
    "40001",
    "40P01",
    "25P02",
    "08006",
    "08003",
    "42702",
    "42703",
    "42883",
    "42P01",
    "42804",
}
SEND_DIAG_FILES = {
    "derivative_admission.py",
    "derivative_regenerate_r4a.py",
    "derivative_regenerate_r4b2.py",
    "derivative_regenerate_r4c.py",
    "derivative_reuse_r3.py",
    "runtime.py",
    "runtime_vk.py",
    "vk_queue.py",
    "vk_worker.py",
    "poster.py",
    "test_r4c.py",
}


def send_diag_exception(err, phase):
    kind = type(err).__name__
    if kind not in SEND_DIAG_CLASSES:
        kind = "other"
    code = None
    pending, seen = [err], set()
    for _ in range(8):
        if not pending:
            break
        current = pending.pop(0)
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        current_kind = type(current).__name__
        if kind == "other" and current_kind in SEND_DIAG_CLASSES:
            kind = current_kind
        for attr in ("sqlstate", "pgcode"):
            candidate = getattr(current, attr, None)
            if type(candidate) in (str,) and candidate in SEND_DIAG_SQLSTATES:
                code = candidate
                break
        if code is not None:
            break
        pending.extend(
            (getattr(current, "orig", None), getattr(current, "__cause__", None))
        )
    source = next(
        (
            x
            for x in reversed(extract_tb(err.__traceback__))
            if Path(x.filename).name in SEND_DIAG_FILES
        ),
        None,
    )
    return {
        "phase": phase,
        "exception_type": kind,
        "sqlstate": code,
        "file": Path(source.filename).name if source else None,
        "function": source.name if source else None,
        "line": source.lineno if source else None,
    }


async def observe_send_case(e, rt, wire, scope, key, expected, operation):
    """Failure-only scoped evidence; original calls/assertions and no retries."""
    traces, phases, results = deque(maxlen=8), deque(maxlen=48), deque(maxlen=4)
    actual_publish = publish

    def wrap(label, method):
        async def call(*args, **kwargs):
            phases.append(label)
            try:
                return await method(*args, **kwargs)
            except Exception as err:
                traces.append(send_diag_exception(err, label))
                raise

        return call

    async def observed_publish(wanted):
        result = await actual_publish(wanted)
        results.append(
            result
            if type(result) in (str,) and result in SEND_DIAG_RESULTS
            else "other"
        )
        return result

    try:
        with ExitStack() as stack:
            for method in SEND_DIAG_METHODS:
                cls = r4c._GeneratedVKQueue
                stack.enter_context(
                    patch.object(cls, method, wrap(method, getattr(cls, method)))
                )
            stack.enter_context(
                patch.object(VKMock, "__call__", wrap("mock_handler", VKMock.__call__))
            )
            stack.enter_context(
                patch.object(
                    sys.modules[__name__], "publish", wrap("publish", observed_publish)
                )
            )
            return await operation()
    except Exception as err:
        traces.append(send_diag_exception(err, "case"))
        state, census = None, []
        try:
            state = await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                scope.params(),
            )
            census = list(await counts(e, scope))
        except Exception as diagnostic_error:
            traces.append(send_diag_exception(diagnostic_error, "diagnostic"))
        record = {
            "scope": key,
            "expected": expected,
            "results": list(results),
            "state": state,
            "factory_count": wire.factory_count,
            "roles": list(rt.roles.hits),
            "wire_counts": {
                "grant": wire.calls.count("photos.getWallUploadServer"),
                "upload": sum(v.startswith("upload-") for v in wire.calls),
                "save": wire.calls.count("photos.saveWallPhoto"),
                "wall": wire.calls.count("wall.post"),
                "read": wire.calls.count("wall.getById"),
            },
            "census": census,
            "phases": list(phases),
            "exceptions": list(traces),
        }
        print(
            json.dumps({"R4C_SEND_DIAGNOSTIC_HOLD": record}, sort_keys=True), flush=True
        )
        raise


async def exercise(socket, due):
    e = engine(socket)
    w1 = w2 = None
    records = []

    class Probe(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    log = logging.getLogger("httpx")
    probe = Probe()
    previous_level = log.level
    log.addHandler(probe)
    log.setLevel(logging.INFO)
    try:
        common.golden()
        old = await b1.old_history(e, due)
        initial_quota = await b1.quota(e)
        raw = await b1.catalog_counter(e)
        # Exact older B2 READY already exists in this synthetic DB, built by
        # actual separate prelude before R4C DDL.
        old_name = "r4c-old-b2-ready"
        n = NAMES.index(old_name) + 1
        async with e.begin() as q:
            old_row = (
                (
                    await q.execute(
                        text(
                            "SELECT * FROM publication_f6.regeneration_scope_v4 WHERE target=:target"
                        ),
                        dict(target=old_name),
                    )
                )
                .mappings()
                .one()
            )
            old_spec = replace(
                r4a.original(due, n),
                due=old_row["due"],
                deadline=old_row["deadline"],
                occurrence=UUID(str(old_row["occurrence"])),
                derivative_version=2,
                derivative_mode="regenerate",
                derivative_request_id=UUID(str(old_row["request_id"])),
                derivative_request_digest=old_row["request_digest"],
                derivative_approval_id=UUID(str(old_row["approval_id"])),
            )
            assert old_spec.plan_hash() == old_row["plan_hash"]
            old_scope = RegenerationScopeTicketV4(
                old_name,
                old_spec.due,
                UUID(str(old_row["scope_id"])),
                old_spec.occurrence,
                old_spec.plan_hash(),
                old_spec.derivative_request_id,
                old_spec.derivative_approval_id,
                old_row["scope_digest"],
            )
        old_ready = await b2f.scoped_digest(e, old_scope)
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                old_scope.params(),
            )
            == "ready"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.regeneration_r4c_publication_scope_v4 WHERE (target,due)=(:target,:due)",
                old_scope.params(),
            )
            == 0
        )
        async with e.begin() as q:
            await _configure(q, worker=False, catalog_version="r4c")
            try:
                async with q.begin_nested():
                    await q.execute(
                        text(
                            """
                     INSERT INTO publication_f6.regeneration_r4c_publication_scope_v4(target,due,publication_scope_id,scope_id,protocol_id,scope_digest,occurrence,request_id,approval_id,plan_hash,new_recipe_sha,group_id,account,photo_account,deadline,source_digest,saved_flat,observed_flat,union_flat,marker_xid,sealed_at)
                     SELECT s.target,s.due,gen_random_uuid(),s.scope_id,p.protocol_id,s.scope_digest,s.occurrence,s.request_id,s.approval_id,s.plan_hash,s.new_recipe_sha,s.group_id,s.account,s.photo_account,s.deadline,x.source_digest,x.saved_flat,x.observed_flat,x.union_flat,pg_current_xact_id()::text,clock_timestamp()
                     FROM publication_f6.regeneration_scope_v4 s JOIN publication_f6.regeneration_b2_scope_protocol_v4 p USING(target,due)
                     CROSS JOIN LATERAL publication_f6.regeneration_r4c_source_v4(s) x WHERE (s.target,s.due)=(:target,:due)
                    """
                        ),
                        old_scope.params(),
                    )
            except DBAPIError as err:
                assert getattr(
                    err.orig, "sqlstate", None
                ) == "23514" and "newly sealed same transaction only" in str(err.orig)
            else:
                raise AssertionError("old B2 READY unexpectedly adopted")
        await exec_sql(
            e,
            "UPDATE publication_f6.free_policy SET daily_prep_limit=40 WHERE account=:a",
            dict(a=ACCOUNT),
        )
        # Fixed, disjoint actual prep windows. Diagnostic run showed serial
        # 30–36s preparations; 34 before either send expired the second lease.
        # Each next prep begins 30s after the preceding 5m send deadline.
        future = await b1.now(e) + timedelta(minutes=11)
        spacing = timedelta(minutes=15, seconds=30)
        future_a2 = future + spacing
        future_b = future_a2 + spacing
        future_c = future_b + spacing
        positive = ("exact", "remap", *EXTRA_A)
        assert positive[-1] == "r4c-started-noop" and len(positive) == 16
        cohort_a1 = ("r4c-started-noop", *positive[:7])
        cohort_a2 = positive[7:-1]
        cohort_b = EXTRA_B[:8]
        cohort_c = EXTRA_B[8:]
        groups = (
            (cohort_a1, future),
            (cohort_a2, future_a2),
            (cohort_b, future_b),
            (cohort_c, future_c),
        )
        assert tuple(len(xs) for xs, _ in groups) == (8, 8, 8, 10)
        schedule = {key: when for xs, when in groups for key in xs}
        assert len(schedule) == 34
        scopes, plans, metadata = {}, {}, {}
        for key in schedule:
            n = NAMES.index(key) + 1
            plan, proof = await make_request(
                e,
                r4a.original(due, n),
                "regenerate",
                n,
                schedule[key],
            )
            adjunct = await r4a.adjunct(e, proof, n)
            assert (
                await materialize_derivative_v2(e, plan, authority(proof))
                == "materialized_dormant"
            )
            if key == "exact":
                for version in ("r4a", "r4b1", "r4b2", "unknown"):
                    await rejected(
                        seal_regeneration_scope_r4a(
                            e, plan, authority(adjunct), catalog_version=version
                        )
                    )
                from sqlalchemy.ext.asyncio import AsyncConnection

                actual = AsyncConnection.execute

                async def marker_fault(conn, stmt, *args, **kwargs):
                    if (
                        "INSERT INTO publication_f6.regeneration_r4c_publication_scope_v4"
                        in str(stmt)
                    ):
                        raise RuntimeError("synthetic R4C marker fault")
                    return await actual(conn, stmt, *args, **kwargs)

                with patch.object(AsyncConnection, "execute", marker_fault):
                    try:
                        await seal_regeneration_scope_r4a(
                            e, plan, authority(adjunct), catalog_version="r4c"
                        )
                    except RuntimeError as err:
                        assert str(err) == "synthetic R4C marker fault"
                    else:
                        raise AssertionError(
                            "atomic marker fault unexpectedly committed"
                        )
                for name in (
                    "regeneration_scope_v4",
                    "regeneration_b2_scope_protocol_v4",
                    "regeneration_r4c_publication_scope_v4",
                ):
                    assert (
                        await scalar(
                            e,
                            f"SELECT count(*) FROM publication_f6.{name} WHERE (target,due)=(:target,:due)",
                            dict(target=key, due=plan.destination.due),
                        )
                        == 0
                    )
            scopes[key] = await seal_regeneration_scope_r4a(
                e, plan, authority(adjunct), catalog_version="r4c"
            )
            plans[key] = plan
            metadata[key] = await original_metadata(e, scopes[key], due)
            assert await counts(e, scopes[key]) == (0,) * 9
        assert len(metadata["exact"][3]) == 4 and len(metadata["remap"][3]) == 5
        assert (
            len(metadata["r4c-old-observed-save"][3])
            == len(metadata["r4c-old-observed-read"][3])
            == 8
        )
        assert (
            await b1.old_history(e, due) == old and await b1.quota(e) == initial_quota
        )
        # Explicit committed fixture overlay after all raw-owner fresh scopes.
        overlay = (D.parent / "derivative-reuse-r3-fixture/stock-acl.sql").read_bytes()
        assert (
            hashlib.sha256(overlay).hexdigest()
            == "79fd45252b0c9bdfe422cf454c4df342fc9541a8bcff9391083155532bb0c00f"
        )
        statements = "\n".join(
            line for line in overlay.decode().splitlines() if not line.startswith("--")
        ).split(";")
        async with e.begin() as q:
            for stmt in statements:
                if stmt.strip():
                    await q.execute(text(stmt))
        overlay_catalog = await b1.catalog_counter(e)
        assert (
            len(list((overlay_catalog - raw).elements()))
            == len(list((raw - overlay_catalog).elements()))
            == 57
        )
        w1 = engine(socket, "catruler_queue_worker")
        w2 = engine(socket, "catruler_queue_worker")
        for worker in (w1, w2):
            assert (
                await scalar(
                    worker,
                    "SELECT current_user=session_user AND session_user='catruler_queue_worker'",
                )
                is True
            )
            async with worker.begin() as q:
                await _configure(q, worker=True, read_only=True, catalog_version="r4c")
        # Previous exact B2 READY cannot authorize R4C even with identical spec.
        old_gen = AsyncMock(side_effect=AssertionError("old B2 cannot regenerate"))
        old_wire = AsyncMock(side_effect=AssertionError("old B2 cannot publish"))
        old_plan = DerivativeJobPlanV2(old_spec)
        old_rt, _ = runtime(w1, old_plan, old_scope, await b1.now(e), old_gen, old_wire)
        assert await old_rt.preparation_ready_proof() == "not_admitted"
        assert (
            await publish(old_rt) == "not_admitted"
            and not old_rt.roles.hits
            and old_wire.await_count == 0
        )
        assert await claim_regeneration_r4a(
            w1,
            old_scope,
            await b1.now(e) + timedelta(seconds=30),
            catalog_version="r4c",
        ) == ("regeneration_hold", None)
        assert await b2f.scoped_digest(e, old_scope) == old_ready
        print(
            "E01_FRESH_MARKER_ATOMIC_OLD_ACTUAL_B2_READY_NO_ADOPTION_EXACT_ACL_UNION",
            flush=True,
        )

        # Proven stock host entrypoints must still reject any derivative
        # before provisioning, supervisor effect fence, or legacy grant.
        from types import SimpleNamespace

        from app.publication_queue.derivative_reuse_r1 import _catalog as legacy_catalog
        from tools import catruler_queue_run as cli
        from tools import catruler_queue_supervisor as supervisor

        deny = AsyncMock(side_effect=AssertionError("unexpected provisioning"))
        d = plans["exact"].destination
        with (
            patch.object(cli, "read_spec", return_value=d),
            patch.object(cli, "_diagnostic_sender", return_value=None),
            patch.object(cli, "resolve_runtime", deny),
        ):
            assert (
                await cli.execute(
                    SimpleNamespace(
                        mode="run-once",
                        spec_fd=3,
                        provision_fd=4,
                        resolver=None,
                        ticks=1,
                    )
                )
                == "not_admitted"
            )
            assert deny.await_count == 0
        with patch.object(
            supervisor,
            "_effect_fence",
            side_effect=AssertionError("unexpected supervisor fence"),
        ):
            assert supervisor.run_tick(d) == "not_admitted"
        async with e.connect() as q:
            await q.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
            for version in (1, 2, 3):
                await rejected(legacy_catalog(q, version=version))
        for version in ("r4a", "r4b1", "r4b2"):
            async with w1.begin() as q:
                await rejected(_configure(q, worker=True, catalog_version=version))
        admin = engine(socket, "catruler_queue_admin")
        try:
            assert (
                await scalar(
                    admin,
                    "SELECT catruler_admin_prep.issue_v1(:approval,:occurrence,:target,:due,:epoch,CAST(:group AS bigint),:account,:sha,:image,:config,:plan,'catruler_queue_worker'::name,:deadline)",
                    dict(
                        approval=uid(801),
                        occurrence=d.occurrence,
                        target=d.target,
                        due=d.due,
                        epoch=d.epoch,
                        group=d.group,
                        account=ACCOUNT,
                        sha=d.source,
                        image=d.image,
                        config="f" * 64,
                        plan=d.plan_hash(),
                        deadline=d.deadline,
                    ),
                )
                is False
            )
        finally:
            await admin.dispose()
        print("E07_ACTUAL_CLI_SUPERVISOR_ADMIN_V1_AND_LEGACY_CATALOG_HOLD", flush=True)

        runtimes = {}
        wires = {}
        generators = {}

        async def prepare_cohort(cohort, when, label):
            await wait_until(
                e, when - timedelta(minutes=10) + timedelta(seconds=1), 360
            )
            previous = len(runtimes)
            for key in cohort:
                stamp = await b1.now(e)
                if stamp + timedelta(seconds=45) >= when:
                    print(
                        json.dumps(
                            {
                                "R4C_COHORT_CAPACITY_HOLD": {
                                    "scope": key,
                                    "group": label,
                                    "db_now": stamp.isoformat(),
                                    "due": when.isoformat(),
                                }
                            }
                        ),
                        flush=True,
                    )
                    raise AssertionError("fixture remaining prep window less than 45s")
                old_post, saved, observed, union, prompts, seeds, _ = metadata[key]
                mode = (
                    key.removeprefix("r4c-")
                    if key not in ("exact", "remap")
                    else "happy"
                )
                gen = GenMock(prompts, seeds)
                wire = VKMock(
                    plans[key].destination, old_post, union, saved, observed, mode
                )
                rt, switch = runtime(w1, plans[key], scopes[key], stamp, gen, wire)
                if key == "exact":
                    from app.publication_queue.admin_prep import AdminEnvelope
                    from app.publication_queue.runtime import RuntimeDeniedError

                    envelope = AdminEnvelope(
                        uid(801), rt.spec.plan_hash(), "f" * 64, rt.spec.deadline
                    )
                    assert envelope.matches(rt.spec)
                    try:
                        rt.bind_admin_prep(envelope)
                    except RuntimeDeniedError:
                        assert rt._admin_prep is None
                    else:
                        raise AssertionError("derivative admin envelope admitted")
                    assert (
                        await publish(rt) == "not_admitted"
                        and not rt.roles.hits
                        and not wire.calls
                    )
                    with patch.object(
                        rt,
                        "roles",
                        RoleBindings(
                            AsyncMock(side_effect=AssertionError("generic provider")),
                            AsyncMock(side_effect=AssertionError("generic photo")),
                            AsyncMock(side_effect=AssertionError("generic community")),
                            AsyncMock(side_effect=AssertionError("generic reader")),
                        ),
                    ):
                        assert await rt.prepare_claim() == ("prep_unresolved", None)
                    with patch.object(
                        rt,
                        "transport_factory",
                        AsyncMock(side_effect=AssertionError("wrong factory")),
                    ):
                        assert await rt.prepare_claim() == ("prep_unresolved", None)
                if key == "r4c-started-noop":
                    gen.fail_first = True
                    status, cap = await rt.prepare_claim()
                    assert status == "prep_claimed"
                    assert await rt.prepare_from_claim(cap) != "prepared"
                    assert len(gen.calls) == 1 and not wire.calls and not rt.roles.hits
                    assert (
                        await scalar(
                            e,
                            "SELECT state='preparing' AND prepare_started FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                            scopes[key].params(),
                        )
                        is True
                    )
                else:
                    await prepare(e, rt, scopes[key], gen, wire)
                    if key == "exact":
                        proof, report, ready = await proof_without_effects(
                            e, rt, scopes[key]
                        )
                        assert (
                            proof == "not_admitted"
                            and report is None
                            and ready == "ready_proven"
                        )
                        async with e.connect() as q:
                            tx = await q.begin()
                            try:
                                await q.execute(
                                    text(
                                        "CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$ BEGIN RAISE check_violation USING MESSAGE='synthetic original material inaccessible'; END $$"
                                    )
                                )
                                await q.execute(
                                    text(
                                        "SET LOCAL SESSION AUTHORIZATION catruler_queue_worker"
                                    )
                                )
                                row = (
                                    await q.execute(
                                        text(
                                            "SELECT * FROM publication_f6.report_regeneration_r4c_prep_v4(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest)"
                                        ),
                                        scopes[key].params(),
                                    )
                                ).one()
                                assert row.stage == "ready" and row.prefix == 5
                            finally:
                                await tx.rollback()
                runtimes[key] = (rt, switch)
                wires[key] = wire
                generators[key] = gen
            assert len(runtimes) == previous + len(cohort)
            assert await b1.quota(e) == initial_quota + len(runtimes)
            assert await b1.old_history(e, due) == old
            now = await b1.now(e)
            assert now < when
            print(
                json.dumps(
                    {
                        "R4C_COHORT_PREPARED": {
                            "group": label,
                            "prepared_count": len(cohort),
                            "total_claimed": len(runtimes),
                            "db_now": now.isoformat(),
                            "due": when.isoformat(),
                            "seconds_remaining": round((when - now).total_seconds(), 3),
                        }
                    }
                ),
                flush=True,
            )

        await prepare_cohort(cohort_a1, future, "A1")
        async with e.begin() as q:
            await q.execute(
                text("INSERT INTO publication_f6.free_policy VALUES(:account,3)"),
                dict(account="e" * 32),
            )
            await q.execute(
                text(
                    "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES('r4c-stock',1,true,true,true,:account,'cf_flux_klein',990)"
                ),
                dict(account="e" * 32),
            )
            await q.execute(
                text(
                    "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES('r4c-stock',:due,:prepare,:deadline)"
                ),
                dict(
                    due=future_c,
                    prepare=future_c - timedelta(minutes=10),
                    deadline=future_c + timedelta(minutes=5),
                ),
            )

        # Independently real stock lease expiry while the generated-content
        # partial prep remains recognized and unchanged.
        async with e.begin() as q:
            await q.execute(
                text(
                    "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES('r4c-stock-lease',1,true,true,true,:account,'cf_flux_klein',991)"
                ),
                dict(account="e" * 32),
            )
            await q.execute(
                text(
                    "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES('r4c-stock-lease',:due,:prepare,:deadline)"
                ),
                dict(
                    due=future,
                    prepare=future - timedelta(minutes=10),
                    deadline=future + timedelta(minutes=5),
                ),
            )
            await q.execute(
                text(
                    "INSERT INTO publication_f6.event(target,due,at,kind) VALUES('r4c-stock-lease',:due,clock_timestamp(),'scheduled')"
                ),
                dict(due=future),
            )
        ev = Evidence(
            "r4c-stock-lease", 1, "e" * 32, "cf_flux_klein", future, True, True, 991
        )
        stock_claim = await Queue(e).claim_prep(ev, lease=timedelta(seconds=30))
        assert stock_claim is not None and await Queue(e).prep_fence(stock_claim, ev)
        started = scopes["r4c-started-noop"]
        before_lease = await snapshot(e, started)
        last = await scalar(
            e,
            "SELECT max(lease_until) FROM publication_f6.appointment WHERE (target,due)=(:target,:due) OR target='r4c-stock-lease'",
            started.params(),
        )
        assert last < future
        await wait_until(e, last + timedelta(seconds=1), 175)
        assert await b1.now(e) < future
        earlier = await scalar(
            e,
            "SELECT count(*) FROM publication_f6.appointment WHERE target LIKE 'unrelated-%' AND due<:due AND state='pending' AND deadline<=clock_timestamp()",
            dict(due=future),
        )
        assert earlier == 100
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.appointment WHERE target LIKE 'unrelated-%' AND due<:due AND state='pending' AND deadline<=clock_timestamp()",
                dict(due=future),
            )
            == 0
        )
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE target='r4c-stock-lease'",
            )
            == "prep_unknown"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE target='r4c-stock-lease' AND kind='prep_unknown'",
            )
            == 1
        )
        assert await snapshot(e, started) == before_lease
        print(
            "E07_ACTUAL_LEASE_ONLY_MIXED_STOCK_PREP_UNKNOWN_DERIVATIVE_UNCHANGED",
            flush=True,
        )
        await wait_until(e, future + timedelta(seconds=1), 680)
        rt, switch = runtimes["exact"]
        wire = wires["exact"]
        before = await snapshot(e, scopes["exact"])
        for fields in (
            dict(source="e" * 40),
            dict(plan_hash="f" * 64),
            dict(valid_until=await b1.now(e) - timedelta(seconds=1)),
            dict(exclusive_authority=False),
        ):
            switch["wrong"] = fields
            assert await publish(rt) == "not_admitted"
        switch["wrong"] = None
        with patch.object(
            rt,
            "roles",
            RoleBindings(
                *[
                    AsyncMock(side_effect=AssertionError("generic resolver"))
                    for _ in range(4)
                ]
            ),
        ):
            assert await publish(rt) == "not_admitted"
        with patch.object(
            rt,
            "transport_factory",
            AsyncMock(side_effect=AssertionError("generic transport")),
        ):
            assert await publish(rt) == "not_admitted"
        assert (
            not rt.roles.hits
            and not wire.calls
            and await snapshot(e, scopes["exact"]) == before
        )

        # Actual generic consumers using arguments of the active generated
        # invocation; the private marker denies ordinary stock operations.
        methods = (
            "reserve",
            "reconcile_save",
            "finish",
            "known",
            "identity_read_ticket",
            "record_identity",
            "finish_identity_unknown",
        )
        probes = set()

        def generic_probe(name, actual):
            async def wrapped(self, *args, **kwargs):
                generic = VKQueue(
                    w1,
                    self._current_evidence,
                    diagnostic_scope=self._diagnostic_scope,
                    identity_policy=self.identity_policy,
                    identity_close_until=self._identity_close_until,
                )
                snap = await snapshot(e, self._scope)
                try:
                    value = await getattr(generic, name)(*args, **kwargs)
                except (BlockedError, DerivativeAdmissionError):
                    pass
                except ValueError as err:
                    # An ordinary queue has no private ticket mint. Only this
                    # explicit identity-evidence denial is acceptable.
                    assert (
                        name == "record_identity"
                        and str(err) == "identity evidence not admitted"
                    )
                else:
                    assert name == "finish_identity_unknown" and value is False
                assert await snapshot(e, self._scope) == snap
                probes.add(name)
                return await actual(self, *args, **kwargs)

            return wrapped

        async def send_positive(cohort, when, label):
            with ExitStack() as stack:
                for name in methods:
                    stack.enter_context(
                        patch.object(
                            r4c._GeneratedVKQueue,
                            name,
                            generic_probe(name, getattr(r4c._GeneratedVKQueue, name)),
                        )
                    )
                for key in cohort:
                    if key == "r4c-started-noop":
                        continue
                    await observe_send_case(
                        e,
                        runtimes[key][0],
                        wires[key],
                        scopes[key],
                        key,
                        EXPECTED_PUBLICATION_RESULT[key],
                        lambda: exercise_result(
                            e,
                            runtimes[key][0],
                            wires[key],
                            scopes[key],
                            key,
                            metadata[key],
                        ),
                    )
            now = await b1.now(e)
            assert now < when + timedelta(minutes=5)
            print(
                json.dumps(
                    {
                        "R4C_COHORT_SEND_ASSERTIONS_PASS_SYNTHETIC": {
                            "group": label,
                            "db_now": now.isoformat(),
                            "due": when.isoformat(),
                            "synthetic_only": True,
                        }
                    }
                ),
                flush=True,
            )

        await send_positive(cohort_a1, future, "A1")
        await prepare_cohort(cohort_a2, future_a2, "A2")
        await wait_until(e, future_a2 + timedelta(seconds=1), 600)
        await send_positive(cohort_a2, future_a2, "A2")
        # These ordinary calls are reached on positive and negative paths.
        assert {
            "reserve",
            "finish",
            "known",
            "identity_read_ticket",
            "record_identity",
        } <= probes, probes
        print(
            "E02_E05_E06_ACTUAL_GENERATED_BYTES_VK_MULTIPART_EXACT_NEW_POST_ONE_READ_REMAP_COLLISION_UNKNOWN",
            flush=True,
        )

        await prepare_cohort(cohort_b, future_b, "B_ACK")
        await wait_until(e, future_b + timedelta(seconds=1), 600)
        with ExitStack() as stack:
            for name in methods:
                stack.enter_context(
                    patch.object(
                        r4c._GeneratedVKQueue,
                        name,
                        generic_probe(name, getattr(r4c._GeneratedVKQueue, name)),
                    )
                )
            for key in cohort_b:
                await observe_send_case(
                    e,
                    runtimes[key][0],
                    wires[key],
                    scopes[key],
                    key,
                    "not_confirmed",
                    lambda: exercise_ack(
                        e, key, runtimes[key][0], wires[key], scopes[key]
                    ),
                )
        assert await b1.now(e) < future_b + timedelta(minutes=5)
        print(
            "E05_E06_ACTUAL_CLAIM_TEMP_SAVE_WALL_START_TERMINAL_ACK_LOSS_NO_REPLAY",
            flush=True,
        )
        print("R4C_COHORT_B_ACK_ASSERTIONS_PASS_SYNTHETIC", flush=True)
        await prepare_cohort(cohort_c, future_c, "C")
        assert await b1.quota(e) == initial_quota + len(scopes)
        assert await b1.old_history(e, due) == old
        print(
            "E02_FRESH_B2_MOCK_FIVE_REQUESTS_READY_EXCEPT_ONE_STARTED_UNKNOWN_ONE_DEBIT_EACH",
            flush=True,
        )
        await wait_until(e, future_c + timedelta(seconds=1), 600)
        rt, _ = runtimes["r4c-drift"]
        before = await snapshot(e, scopes["r4c-drift"])
        await exec_sql(
            e, "UPDATE publication_f6.target SET armed=false WHERE name='r4c-drift'"
        )
        try:
            assert (
                await publish(rt) == "not_admitted"
                and not rt.roles.hits
                and not wires["r4c-drift"].calls
            )
        finally:
            await exec_sql(
                e, "UPDATE publication_f6.target SET armed=true WHERE name='r4c-drift'"
            )
        assert await snapshot(e, scopes["r4c-drift"]) == before
        # Prior source arm is mutable stock configuration, but changing it
        # invalidates exact historical roster/source binding for regenerated send.
        await exec_sql(
            e,
            "UPDATE publication_f6.runtime_arm SET enabled=false WHERE target='r4c-drift' AND due=:due",
            dict(due=due),
        )
        try:
            assert (
                await publish(rt) == "not_admitted"
                and not rt.roles.hits
                and not wires["r4c-drift"].calls
            )
        finally:
            await exec_sql(
                e,
                "UPDATE publication_f6.runtime_arm SET enabled=true WHERE target='r4c-drift' AND due=:due",
                dict(due=due),
            )
        assert await rt.preparation_ready_proof() == "ready_proven"
        print("E03_STALE_SCOPE_ROLE_PROOF_TARGET_HISTORY_NO_VK_CALLBACK", flush=True)
        # Fresh proof valid when handed out but expires during a controlled
        # await; no synthetic VK roles/leaf may start after the await.
        actual_proof = rt.prove
        entered = []

        async def late_proof(spec):
            proof = await actual_proof(spec)
            short = await b1.now(e) + timedelta(seconds=2)
            entered.append(short)
            await wait_until(e, short + timedelta(milliseconds=30), 4)
            return replace(proof, valid_until=short)

        with patch.object(rt, "prove", late_proof):
            assert await publish(rt) == "not_admitted"
        assert len(entered) == 1 and await b1.now(e) >= entered[0]
        assert (
            not rt.roles.hits
            and not wires["r4c-drift"].calls
            and await snapshot(e, scopes["r4c-drift"]) == before
        )

        # Current typed photo role false and real proof expiry during a
        # post-claim callback: claim persists, no any leaf factory or wire.
        for key in ("r4c-photo-stale", "r4c-photo-delayed"):
            one, sw = runtimes[key]
            wire = wires[key]
            role_cls = r4c.SyntheticRegenerationVKRoles
            actual = role_cls.photo
            entered = []
            if key.endswith("stale"):
                one.roles = role_cls(one.spec, False)
                assert await publish(one) == "not_admitted"
            else:

                async def delayed(self):
                    result = await actual(self)
                    short = await b1.now(e) + timedelta(seconds=2)
                    entered.append(short)
                    sw["wrong"] = dict(valid_until=short)
                    await wait_until(e, short + timedelta(milliseconds=40), 4)
                    assert await b1.now(e) >= short
                    return result

                with patch.object(role_cls, "photo", delayed):
                    assert await publish(one) == "not_admitted"
                assert len(entered) == 1 and await b1.now(e) >= entered[0]
                sw["wrong"] = None
            assert one.roles.hits == ("reader", "community", "photo")
            assert not wire.calls and wire.factory_count == 0
            assert await counts(e, scopes[key]) == (1, 1, 4, 0, 0, 0, 5, 1, 1)
            assert await no_repeat(one, wire) == "not_admitted"
        print("E03_KNOWN_CLAIM_TYPED_PHOTO_STALE_AND_DELAYED_PROOF_NO_LEAF", flush=True)
        await exercise_claim_boundaries(e, w1, w2, scopes, runtimes, wires)
        with ExitStack() as stack:
            for name in methods:
                stack.enter_context(
                    patch.object(
                        r4c._GeneratedVKQueue,
                        name,
                        generic_probe(name, getattr(r4c._GeneratedVKQueue, name)),
                    )
                )
            # Explicit failed independent read BEFORE receipt then generic
            # finish_identity_unknown cannot consume another queue's START.
            from app.publication_queue.runtime_vk import WallRead

            read_fault = []

            async def fail_read(self, ticket):
                read_fault.append(ticket.invocation)
                raise DerivativeAdmissionError()

            with patch.object(WallRead, "read_identity", fail_read):
                assert await publish(runtimes["r4c-drift"][0]) == "accepted_unverified"
            assert read_fault == [runtimes["r4c-drift"][0]._diagnostic_run]
            assert (
                wires["r4c-drift"].calls.count("wall.post") == 1
                and wires["r4c-drift"].calls.count("wall.getById") == 0
            )
            await no_repeat(runtimes["r4c-drift"][0], wires["r4c-drift"])
        assert set(methods) == probes, probes
        print("E06_ACTUAL_NO_READ_RECEIPT_GENERIC_FINISH_UNKNOWN_NO_MINT", flush=True)
        for key in ("r4c-concurrent", "r4c-gate"):
            await observe_send_case(
                e,
                runtimes[key][0],
                wires[key],
                scopes[key],
                key,
                "not_confirmed" if key.endswith("gate") else "confirmed",
                lambda: exercise_wire_race(
                    runtimes[key][0], wires[key], failure=key.endswith("gate")
                ),
            )
        print("E05_CONCURRENT_ONE_USE_SAVE_WALL_READ_DENIED_FIRST_BURNS", flush=True)

        key = "r4c-origin-fault"
        rt, _ = runtimes[key]
        actual = r4c._GeneratedVKQueue.gate_wire
        bad = []

        async def wrong_leaf(self, gate, req, *tokens):
            if str(req.url).endswith("/photos.saveWallPhoto"):
                bad.append(1)
                forged = httpx.Request(
                    "POST", req.url, data=form(req) | dict(hash="wrong-synthetic-hash")
                )
                return await actual(self, gate, forged, *tokens)
            return await actual(self, gate, req, *tokens)

        with patch.object(r4c._GeneratedVKQueue, "gate_wire", wrong_leaf):
            assert await publish(rt) != "confirmed"
        assert bad == [1] and wires[key].calls.count("photos.saveWallPhoto") == 0
        assert wires[key].calls.count("wall.post") == 0
        await no_repeat(rt, wires[key])
        assert await b1.now(e) < future_c + timedelta(minutes=5)
        print("R4C_COHORT_C_ASSERTIONS_PASS_SYNTHETIC", flush=True)

        # Worker sees only exact narrow functions, not owner-private ledger.
        for table in (
            "regeneration_r4c_publication_scope_v4",
            "regeneration_send_witness_v4",
            "regeneration_generated_origin_v4",
            "vk_identity_observation",
            "vk_identity_read_lifecycle",
        ):
            for query in (
                f"SELECT * FROM publication_f6.{table} LIMIT 1",
                f"DELETE FROM publication_f6.{table} WHERE false",
                f"TRUNCATE publication_f6.{table}",
            ):
                await expect_sqlstate(exec_sql(w1, query), "42501")
        for key in ("r4c-ready-noop", "r4c-race", "r4c-intent-ack"):
            rs = plans[key].destination
            await expect_sqlstate(
                exec_sql(
                    e,
                    "UPDATE publication_f6.appointment SET state='missed',owner=NULL WHERE (target,due)=(:target,:due)",
                    scopes[key].params(),
                ),
                "23514",
            )
            assert (
                await scalar(
                    e,
                    "SELECT count(*) FROM publication_f6.expiry_audit WHERE (target,due)=(:target,:due)",
                    scopes[key].params(),
                )
                == 0
            )
        assert await b1.old_history(e, due) == old and await b1.quota(
            e
        ) == initial_quota + len(scopes)
        frozen = {key: await snapshot(e, scope) for key, scope in scopes.items()}
        await wait_until(e, future_c + timedelta(minutes=5, seconds=1), 310)
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE target='r4c-stock'",
            )
            == "missed"
        )
        assert (
            await scalar(
                e,
                "SELECT count(*) FROM publication_f6.event WHERE target='r4c-stock' AND kind='missed'",
            )
            == 1
        )
        expiry = engine(socket, "catruler_queue_expiry")
        try:
            for key, state in (
                ("r4c-ready-noop", "ready"),
                ("r4c-race", "uploading"),
                ("r4c-intent-ack", "intent"),
            ):
                rs = plans[key].destination
                assert (
                    await scalar(
                        e,
                        "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
                        scopes[key].params(),
                    )
                    == state
                )
                assert (
                    await scalar(
                        expiry,
                        "SELECT publication_f6.expiry_transition(:target,:due,:prepare,:deadline,:plan,:epoch,:occurrence)",
                        dict(
                            target=rs.target,
                            due=rs.due,
                            prepare=rs.prepare_at,
                            deadline=rs.deadline,
                            plan=rs.plan_hash(),
                            epoch=rs.epoch,
                            occurrence=rs.occurrence,
                        ),
                    )
                    == "expiry_deferred"
                )
        finally:
            await expiry.dispose()
        # Raw authorized child drift must HOLD the next read/gate, but
        # cannot turn a recognized elapsed generated READY or send witness
        # into a stock terminal mutation. All injected drift rolled back.
        for key, state in (
            ("r4c-ready-noop", "missed"),
            ("r4c-race", "upload_unknown"),
            ("r4c-intent-ack", "unknown"),
        ):
            scope = scopes[key]
            async with e.connect() as q:
                tx = await q.begin()
                try:
                    await q.execute(
                        text(
                            "INSERT INTO publication_f6.event(target,due,at,kind) VALUES(:target,:due,clock_timestamp(),'scheduled')"
                        ),
                        scope.params(),
                    )
                    changed = await q.execute(
                        text(
                            "UPDATE publication_f6.appointment SET state=:state WHERE (target,due)=(:target,:due)"
                        ),
                        scope.params() | dict(state=state),
                    )
                    assert changed.rowcount == 0
                finally:
                    await tx.rollback()
            assert await snapshot(e, scope) == frozen[key]
        for key, scope in scopes.items():
            assert await snapshot(e, scope) == frozen[key]
        assert await b2f.scoped_digest(e, old_scope) == old_ready
        assert await b1.old_history(e, due) == old and await b1.quota(
            e
        ) == initial_quota + len(scopes)
        final_proof, final_report, _ = await proof_without_effects(
            e, runtimes["exact"][0], scopes["exact"]
        )
        assert (
            final_proof == "confirmed"
            and final_report.content_status == "exact_ref_match"
        )
        assert all(
            len(value.calls) == (1 if key == "r4c-started-noop" else 5)
            for key, value in generators.items()
        )
        assert await b1.catalog_counter(e) == overlay_catalog
        print(
            "E07_E08_ELAPSED_MIXED_STOCK_SWEEP_EXACT_NO_MUTATION_READ_ONLY_AND_ACL_PARITY",
            flush=True,
        )
    finally:
        log.removeHandler(probe)
        log.setLevel(previous_level)
        assert not any(
            secret in line
            for line in records
            for secret in (
                PHOTO,
                WALL,
                READER,
                "cap=SYNTHETIC",
                "synthetic-photo-result",
                "synthetic-hash",
            )
        )
        if w1 is not None:
            await w1.dispose()
        if w2 is not None:
            await w2.dispose()
        await e.dispose()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "seed":
        print(seed_sql(datetime.fromisoformat(sys.argv[2])))
    elif len(sys.argv) == 4 and sys.argv[1] in ("prelude", "test"):
        with common.exact_socket_fence(sys.argv[2]):
            asyncio.run(
                (before_r4c if sys.argv[1] == "prelude" else exercise)(
                    sys.argv[2], datetime.fromisoformat(sys.argv[3])
                )
            )
    else:
        raise SystemExit(2)
