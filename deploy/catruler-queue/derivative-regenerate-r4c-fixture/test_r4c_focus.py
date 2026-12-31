"""One exact fresh generated-content mock publication; NOT the full suite."""

# ruff: noqa: E402
import asyncio
import importlib.util
import json
import sys
from contextlib import ExitStack
from datetime import datetime, timedelta
from pathlib import Path
from traceback import extract_tb
from unittest.mock import patch

D = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("r4c_full", D / "test_r4c.py")
f = importlib.util.module_from_spec(spec)
spec.loader.exec_module(f)
from sqlalchemy import text

EXPECTED = "confirmed"
RESULTS = {
    "confirmed",
    "confirmed_unverified",
    "accepted_unverified",
    "not_admitted",
    "upload_unknown",
    "unknown",
    "idle",
    "save_intent_unresolved",
    "temp_observed/save_unconfirmed",
    "no_known_receipt",
}
SOURCE_FILES = {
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
    "test_r4c_focus.py",
}
EXCEPTIONS = {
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
SQLSTATES = {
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


def safe_db_exception(err):
    """Only known class and structured SQLSTATE; never message/args/context."""
    kind = type(err).__name__
    if kind not in EXCEPTIONS:
        kind = "other"
    queue = [err]
    seen = set()
    for _ in range(8):
        if not queue:
            break
        current = queue.pop(0)
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        current_kind = type(current).__name__
        if kind == "other" and current_kind in EXCEPTIONS:
            kind = current_kind
        for attr in ("sqlstate", "pgcode"):
            code = getattr(current, attr, None)
            if type(code) in (str,) and code in SQLSTATES:
                return kind, code
        queue.extend((getattr(current, "orig", None), current.__cause__))
    return kind, None


async def diagnostic_publish(e, rt, scope, wire, actual):
    # Observe the exact ordinary private path, never manufacture an ACK or
    # change authority. The stock worker catches several lower-stage errors;
    # pass-through methods preserve the original outcome.
    hits = []
    failures = []

    def wrap(label, method):
        async def call(*args, **kwargs):
            hits.append(label)
            try:
                return await method(*args, **kwargs)
            except Exception as err:
                trace = extract_tb(err.__traceback__)
                source = next(
                    (
                        x
                        for x in reversed(trace)
                        if Path(x.filename).name in SOURCE_FILES
                    ),
                    None,
                )
                kind, code = safe_db_exception(err)
                failures.append(
                    {
                        "phase": label,
                        "exception_type": kind,
                        "file": Path(source.filename).name if source else None,
                        "function": source.name if source else None,
                        "line": source.lineno if source else None,
                        "sqlstate": code,
                    }
                )
                raise

        return call

    cls = f.r4c._GeneratedVKQueue
    with ExitStack() as stack:
        for name in (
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
        ):
            stack.enter_context(patch.object(cls, name, wrap(name, getattr(cls, name))))
        stack.enter_context(
            patch.object(f.VKMock, "__call__", wrap("mock_handler", f.VKMock.__call__))
        )
        stack.enter_context(
            patch.object(
                f.r4c,
                "publish_regeneration_r4c",
                wrap("publish", f.r4c.publish_regeneration_r4c),
            )
        )
        result = await actual(rt)
    state = await f.scalar(
        e,
        "SELECT state FROM publication_f6.appointment WHERE (target,due)=(:target,:due)",
        scope.params(),
    )
    census = await f.counts(e, scope)
    record = {
        "scope": "exact",
        "expected": EXPECTED,
        "result": result if type(result) in (str,) and result in RESULTS else "other",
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
        "census": list(census),
        "phases": hits[-48:],
        "exceptions": failures[-8:],
    }
    print(json.dumps({"R4C_FOCUS_SEND_DIAGNOSTIC": record}, sort_keys=True), flush=True)
    return result


async def exercise(socket, due):
    e = f.engine(socket)
    w = None
    try:
        f.common.golden()
        old = await f.b1.old_history(e, due)
        raw = await f.b1.catalog_counter(e)
        before = await f.b1.quota(e)
        future = await f.b1.now(e) + timedelta(minutes=11)
        n = f.NAMES.index("exact") + 1
        plan, proof = await f.make_request(
            e, f.r4a.original(due, n), "regenerate", n, future
        )
        adjunct = await f.r4a.adjunct(e, proof, n)
        assert (
            await f.materialize_derivative_v2(e, plan, f.authority(proof))
            == "materialized_dormant"
        )
        scope = await f.seal_regeneration_scope_r4a(
            e, plan, f.authority(adjunct), catalog_version="r4c"
        )
        metadata = await f.original_metadata(e, scope, due)
        assert len(metadata[3]) == 4 and await f.counts(e, scope) == (0,) * 9
        overlay = (D.parent / "derivative-reuse-r3-fixture/stock-acl.sql").read_bytes()
        assert (
            f.hashlib.sha256(overlay).hexdigest()
            == "79fd45252b0c9bdfe422cf454c4df342fc9541a8bcff9391083155532bb0c00f"
        )
        statements = "\n".join(
            line for line in overlay.decode().splitlines() if not line.startswith("--")
        ).split(";")
        async with e.begin() as q:
            for stmt in statements:
                if stmt.strip():
                    await q.execute(text(stmt))
        composed = await f.b1.catalog_counter(e)
        assert (
            len(list((composed - raw).elements()))
            == len(list((raw - composed).elements()))
            == 57
        )
        w = f.engine(socket, "catruler_queue_worker")
        assert (
            await f.scalar(
                w,
                "SELECT current_user=session_user AND session_user='catruler_queue_worker'",
            )
            is True
        )
        async with w.begin() as q:
            await f._configure(q, worker=True, read_only=True, catalog_version="r4c")
        print("R4C_FOCUS_EXACT_OWNER_MARKER_AND_ACL", flush=True)
        await f.wait_until(
            e, future - timedelta(minutes=10) + timedelta(seconds=1), 150
        )
        old_post, saved, observed, union, prompts, seeds, _ = metadata
        gen = f.GenMock(prompts, seeds)
        wire = f.VKMock(plan.destination, old_post, union, saved, observed, "happy")
        rt, _ = f.runtime(w, plan, scope, await f.b1.now(e), gen, wire)
        await f.prepare(e, rt, scope, gen, wire)
        proof_status, report, ready = await f.proof_without_effects(e, rt, scope)
        assert (
            proof_status == "not_admitted"
            and report is None
            and ready == "ready_proven"
        )
        assert await f.b1.quota(e) == before + 1
        assert await f.b1.old_history(e, due) == old
        print("R4C_FOCUS_ONE_DEBIT_FIVE_MOCK_GENERATION_READY", flush=True)
        await f.wait_until(e, future + timedelta(seconds=1), 680)
        actual = f.publish
        first = True

        async def first_publish(wanted):
            nonlocal first
            if first:
                first = False
                return await diagnostic_publish(e, wanted, scope, wire, actual)
            return await actual(wanted)

        with patch.object(f, "publish", first_publish):
            # Original full-suite exact positive assertions include independent
            # wall read, ordered four refs, exact generated bytes, post ID,
            # read-only proof with poison callbacks and denied repeat.
            await f.exercise_result(e, rt, wire, scope, "exact", metadata)
        assert not first
        assert await f.b1.quota(e) == before + 1
        assert await f.b1.old_history(e, due) == old
        assert await f.b1.catalog_counter(e) == composed
        assert len(gen.calls) == 5
        print("R4C_FOCUS_EXACT_POSITIVE_INDEPENDENT_WALL_READ_NO_REPLAY", flush=True)
    finally:
        if w is not None:
            await w.dispose()
        await e.dispose()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "seed":
        print(f.seed_sql(datetime.fromisoformat(sys.argv[2])))
    elif len(sys.argv) == 4 and sys.argv[1] in ("prelude", "focus"):
        with f.common.exact_socket_fence(sys.argv[2]):
            asyncio.run(
                (f.before_r4c if sys.argv[1] == "prelude" else exercise)(
                    sys.argv[2], datetime.fromisoformat(sys.argv[3])
                )
            )
    else:
        raise SystemExit(2)
