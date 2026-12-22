"""Private queue composition only; never selected by a public model string."""

import asyncio
import hashlib
import json
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum

import httpx
from sqlalchemy import text

from .expansion import ExperimentPolicy, ProtectedAccount, _route
from .modelscope_resume import (
    _MAX_JSON,
    _TASK_ID,
    MAX_IMAGE,
    TASK_API,
    _decoded_image,
    _download_url,
    _get,
    _unique_pairs,
)
from .modelscope_submit import Dispatch, DurableSubmitStore, bound_payload, submit_once
from .text import CredentialRouteError, _credential, _text_input

PROFILE = "modelscope_ai_ranked"
RANKS = ("Qwen/Qwen-Image", "Qwen/Qwen-Image-2.1-Turbo", "Tongyi-MAI/Z-Image-Turbo")
CDN = "modelscope-studios.oss-cn-zhangjiakou.aliyuncs.com"
_NEXT = frozenset({"no_wire", "failed", "invalid", "duplicate"})


class RankedReason(StrEnum):
    NOT_ADMITTED = "not_admitted"
    AUTHORITY_DENIED = "authority_denied"
    DEADLINE = "deadline"
    UNCERTAIN = "uncertain"
    FAILED = "failed"
    INVALID = "invalid"
    DUPLICATE = "duplicate"
    WINNER = "winner"


@dataclass(frozen=True)
class RankReport:
    frame: int
    rank: int
    phase: str
    reason: RankedReason


@dataclass(frozen=True)
class RankedImage:
    model: str
    pixel_sha: str
    data: bytes = field(repr=False)


@dataclass(frozen=True)
class RankedResult:
    images: tuple[RankedImage, ...]
    reports: tuple[RankReport, ...]

    @property
    def ready(self):
        return len(self.images) == 4


def _utc():
    return datetime.now(UTC)


class RankedModelScope:
    """Trusted server opt-in with private queue-sealed operation and exact policy.

    Uses one coroutine, existing account/model holds and a monotonic frame/rank
    journal. In-flight ambiguous work bars all further sends for this operation.
    """

    def __init__(
        self,
        store,
        account,
        policy,
        *,
        enabled=False,
        clock=_utc,
        transport_factory=None,
        delay=3.0,
        fixture_placeholder_sha=None,
        fixture_terminal_contract=False,
        fixture_ack_contract=False,
    ):
        self._store = store
        self._account = account
        self._policy = policy
        self._enabled = enabled is True
        self._clock = clock
        self._transport_factory = transport_factory
        self._delay = delay
        # No approved authoritative real ranked ACK shape. This explicit test
        # construction must never admit a real transport.
        self._fixture_ack_contract = fixture_ack_contract is True
        self._fixture_terminal_contract = fixture_terminal_contract is True
        self._fixture_placeholder_sha = (
            fixture_placeholder_sha if self._fixture_terminal_contract else None
        )

    def _transport(self):
        transport = self._transport_factory() if self._transport_factory else None
        if self._fixture_ack_contract and type(transport) is not httpx.MockTransport:
            raise CredentialRouteError("generation_not_authorized")
        return transport

    def _values(self, dispatch, prompt_sha, frame=0, rank=0):
        return dict(
            operation=dispatch.operation,
            owner=dispatch.owner,
            epoch=dispatch.epoch,
            deadline=dispatch.deadline,
            window_id=dispatch.window_id,
            account=self._account.identity,
            prompt_sha=prompt_sha,
            frame=frame,
            rank=rank,
            item=frame * 3 + rank,
        )

    async def _lock(self, conn, v):
        row = await conn.execute(
            text(
                """
            SELECT operation FROM modelscope_durable.ranked_operation
            WHERE operation=:operation AND owner=:owner AND epoch=:epoch
              AND account=:account AND window_id=:window_id AND prompt_sha=:prompt_sha
              AND deadline=:deadline AND clock_timestamp()<deadline
            FOR UPDATE
        """
            ),
            v,
        )
        return row.scalar_one_or_none() is not None

    async def _state(self, dispatch, prompt_sha, frame, rank, digest):
        v = dict(
            self._values(dispatch, prompt_sha, frame, rank),
            model=RANKS[rank],
            payload_sha=digest,
        )
        async with self._store.engine.begin() as conn:
            if not await self._lock(conn, v):
                return ("denied", None, None)
            listed = await conn.execute(
                text(
                    """
                SELECT a.operation FROM modelscope_durable.assignment a
                WHERE a.operation=:operation AND a.item=:item AND a.owner=:owner
                  AND a.epoch=:epoch AND a.deadline=:deadline AND a.account=:account
                  AND a.window_id=:window_id AND a.model=:model AND a.payload_sha=:payload_sha
                  AND a.audience='private' AND a.action='image_generation' AND a.egress_approved
            """
                ),
                v,
            )
            if listed.scalar_one_or_none() is None:
                return ("denied", None, None)
            current = (
                await conn.execute(
                    text(
                        """
                SELECT r.state,r.pixel_sha,r.artifact FROM modelscope_durable.ranked_step r
                WHERE r.operation=:operation AND r.frame=:frame AND r.rank=:rank
            """
                    ),
                    v,
                )
            ).one_or_none()
            if current is not None:
                return tuple(current)
            inserted = await conn.execute(
                text(
                    """
                INSERT INTO modelscope_durable.ranked_step(operation,frame,rank,state)
                SELECT :operation,:frame,:rank,'started'
                WHERE NOT EXISTS (
                    SELECT 1 FROM modelscope_durable.job
                    WHERE operation=:operation AND item=:item
                ) AND NOT EXISTS (
                    SELECT 1 FROM modelscope_durable.ranked_step
                    WHERE operation=:operation AND state='started'
                )
                RETURNING rank
            """
                ),
                v,
            )
            if inserted.scalar_one_or_none() is None:
                return ("denied", None, None)
        return ("new", None, None)

    async def _finish(
        self, dispatch, prompt_sha, frame, rank, state, pixel=None, data=None
    ):
        v = self._values(dispatch, prompt_sha, frame, rank)
        async with self._store.engine.begin() as conn:
            if not await self._lock(conn, v):
                return None
            if pixel is not None:
                present = await conn.execute(
                    text(
                        """
                    SELECT 1 FROM modelscope_durable.ranked_step
                    WHERE operation=:operation AND pixel_sha=:pixel
                """
                    ),
                    dict(v, pixel=pixel),
                )
                if present.scalar_one_or_none() is not None:
                    state, pixel, data = "duplicate", None, None
            result = await conn.execute(
                text(
                    """
                UPDATE modelscope_durable.ranked_step
                SET state=:state,pixel_sha=:pixel,artifact=:data
                WHERE operation=:operation AND frame=:frame AND rank=:rank AND state='started'
                  AND (:state <> 'no_wire' OR NOT EXISTS (
                      SELECT 1 FROM modelscope_durable.job
                      WHERE operation=:operation AND item=:item
                  ))
                RETURNING state
            """
                ),
                dict(v, state=state, pixel=pixel, data=data),
            )
            written = result.scalar_one_or_none()
        return written

    async def _phase(self, dispatch, prompt_sha, frame, rank, phase):
        v = self._values(dispatch, prompt_sha, frame, rank)
        async with self._store.engine.begin() as conn:
            if not await self._lock(conn, v):
                return False
            state = await conn.execute(
                text(
                    """
                SELECT state FROM modelscope_durable.ranked_step
                WHERE operation=:operation AND frame=:frame AND rank=:rank
            """
                ),
                v,
            )
            active = state.scalar_one_or_none() == "started"
        if not active or self._clock() >= dispatch.deadline:
            return False
        _route("modelscope", RANKS[rank], self._account, self._policy, "private", phase)
        return True

    async def _read(self, d, prompt_sha, frame, rank, task_id):
        """Only a sealed, exact mock-only terminal contract can authorize FAILED fallback."""
        model = RANKS[rank]
        if (
            not self._fixture_ack_contract
            or type(task_id) not in (str,)
            or not _TASK_ID.fullmatch(task_id)
        ):
            return "uncertain", None, None, "poll"
        while await self._phase(d, prompt_sha, frame, rank, "poll"):
            # No await between fresh policy check and construction of this request.
            bearer = _credential(self._account.key, "invalid_api_token")
            raw, _ = await _get(
                TASK_API + task_id,
                self._transport(),
                {
                    "Authorization": f"Bearer {bearer}",
                    "X-ModelScope-Task-Type": "image_generation",
                },
                _MAX_JSON,
                exact_full_response=True,
            )
            if not await self._phase(d, prompt_sha, frame, rank, "poll"):
                return "uncertain", None, None, "poll"
            payload = json.loads(raw, object_pairs_hook=_unique_pairs)
            if (
                type(payload) not in (dict,)
                or payload.get("task_id") != task_id
                or payload.get("model") != model
            ):
                return "uncertain", None, None, "poll"
            state = payload.get("task_status")
            identity_fields = {"task_id", "model", "task_status"}
            if state == "FAILED":
                if (
                    self._fixture_terminal_contract
                    and payload.keys() == identity_fields | {"terminal_code"}
                    and payload["terminal_code"] == "fixture_job_failed_no_artifact"
                ):
                    return "failed", None, None, "poll"
                return "uncertain", None, None, "poll"
            if (
                state in ("PENDING", "RUNNING", "QUEUED")
                and payload.keys() == identity_fields
            ):
                await asyncio.sleep(self._delay)
                continue
            if state not in (
                "SUCCEED",
                "SUCCEEDED",
                "SUCCESS",
            ) or payload.keys() != identity_fields | {"output_images"}:
                return "uncertain", None, None, "poll"
            urls = payload.get("output_images")
            if type(urls) not in (list,) or len(urls) != 1:
                return "uncertain", None, None, "poll"
            phase = "download"
            try:
                url = _download_url(urls[0], frozenset({CDN}))
                if not await self._phase(d, prompt_sha, frame, rank, "download"):
                    return "uncertain", None, None, phase
                data, media = await _get(
                    url,
                    self._transport(),
                    {"Accept": "image/*"},
                    MAX_IMAGE,
                    exact_full_response=True,
                )
                if not await self._phase(d, prompt_sha, frame, rank, "download"):
                    return "uncertain", None, None, phase
                pixel = _decoded_image(data, media, digest=True)
                if pixel is None or pixel == self._fixture_placeholder_sha:
                    return "invalid", None, None, phase
                return "winner", pixel, data, phase
            except CredentialRouteError as exc:
                if exc.args == ("generation_not_authorized",):
                    return "authority_denied", None, None, phase
                return "uncertain", None, None, phase
        return "uncertain", None, None, "poll"

    async def generate(self, prompt, dispatch, *, profile=PROFILE):
        _text_input(prompt)
        if (
            not self._enabled
            or not self._fixture_ack_contract
            or profile != PROFILE
            or type(self._store) is not DurableSubmitStore
            or type(self._account) is not ProtectedAccount
            or type(self._policy) is not ExperimentPolicy
            or type(dispatch) is not Dispatch
            or not dispatch.valid()
            or dispatch.item != 0
        ):
            raise CredentialRouteError("generation_not_authorized")
        prompt_sha = hashlib.sha256(prompt.encode("utf-8")).hexdigest()
        remaining = (dispatch.deadline - self._clock()).total_seconds()
        if not 0 < remaining <= 900:
            raise CredentialRouteError("generation_not_authorized")
        images, reports = [], []
        frame = rank = 0
        phase = "admission"
        try:
            async with asyncio.timeout(remaining):
                for frame in range(4):
                    for rank, model in enumerate(RANKS):
                        phase = "admission"
                        d = replace(dispatch, item=frame * 3 + rank)
                        _, digest = bound_payload(model, prompt)
                        state, pixel, artifact = await self._state(
                            d, prompt_sha, frame, rank, digest
                        )
                        if state == "winner":
                            images.append(RankedImage(model, pixel, artifact))
                            break
                        if state in _NEXT:
                            continue
                        if state == "denied":
                            reports.append(
                                RankReport(
                                    frame, rank, phase, RankedReason.NOT_ADMITTED
                                )
                            )
                            return RankedResult((), tuple(reports))
                        if state == "new":
                            phase = "submit"
                            # A new owner never re-submits started work; only ACK recovery below.
                            status = await submit_once(
                                prompt,
                                model,
                                self._account,
                                d,
                                store=self._store,
                                policy=self._policy,
                                transport_factory=self._transport,
                                clock=self._clock,
                                _ranked=True,
                                _fixture_ack_contract=self._fixture_ack_contract,
                            )
                            if status == "not_admitted":
                                written = await self._finish(
                                    d, prompt_sha, frame, rank, "no_wire"
                                )
                                if written == "no_wire":
                                    reports.append(
                                        RankReport(
                                            frame,
                                            rank,
                                            phase,
                                            RankedReason.NOT_ADMITTED,
                                        )
                                    )
                                    continue
                            if status != "accepted":
                                reports.append(
                                    RankReport(
                                        frame, rank, phase, RankedReason.UNCERTAIN
                                    )
                                )
                                return RankedResult((), tuple(reports))
                        phase = "poll"
                        task = await self._store.known(
                            d, self._account.identity, model, digest
                        )
                        result, pixel, artifact, phase = await self._read(
                            d, prompt_sha, frame, rank, task
                        )
                        if result in {"uncertain", "authority_denied"}:
                            reports.append(
                                RankReport(frame, rank, phase, RankedReason(result))
                            )
                            return RankedResult((), tuple(reports))
                        written = await self._finish(
                            d, prompt_sha, frame, rank, result, pixel, artifact
                        )
                        if written is None:
                            reports.append(
                                RankReport(frame, rank, phase, RankedReason.UNCERTAIN)
                            )
                            return RankedResult((), tuple(reports))
                        reports.append(
                            RankReport(frame, rank, phase, RankedReason(written))
                        )
                        if written == "winner":
                            images.append(RankedImage(model, pixel, artifact))
                            break
                    else:
                        return RankedResult((), tuple(reports))
        except TimeoutError:
            reports.append(RankReport(frame, rank, phase, RankedReason.DEADLINE))
            return RankedResult((), tuple(reports))
        except CredentialRouteError as exc:
            reason = (
                RankedReason.AUTHORITY_DENIED
                if exc.args == ("generation_not_authorized",)
                else RankedReason.UNCERTAIN
            )
            reports.append(RankReport(frame, rank, phase, reason))
            return RankedResult((), tuple(reports))
        except Exception:
            reports.append(RankReport(frame, rank, phase, RankedReason.UNCERTAIN))
            return RankedResult((), tuple(reports))
        return RankedResult(tuple(images), tuple(reports))
