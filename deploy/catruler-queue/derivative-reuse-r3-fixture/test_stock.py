"""Existing ordinary stock VKQueue actual DB fixture, no R3 overlay."""

# ruff: noqa: E402
import asyncio
import importlib.util
import sys
from pathlib import Path

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))
from sqlalchemy import URL

from f6_tests.test_vk_durable import PACK, REFS, scenario

m = importlib.util.spec_from_file_location(
    "stock_socket_fence", D.parent / "derivative-common-fixture/test_common.py"
)
common = importlib.util.module_from_spec(m)
m.loader.exec_module(common)


async def exercise(socket):
    url = URL.create(
        "postgresql+asyncpg",
        username="vk_owner",
        database="vk_test",
        query={"host": socket, "port": "5432"},
    )

    async def positive(f):
        assert await f.worker().send_once(f.due) == "confirmed"
        assert (
            f.calls == ["grant", "upload", "save"] * 4 + ["wall"] and len(f.reads) == 1
        )
        rows = await f.sql(
            "SELECT photo_owner,photo_id,frame_hash FROM publication_f6.vk_item ORDER BY ordinal"
        )
        assert rows.all() == [
            (r.owner, r.photo, h) for r, h in zip(REFS, PACK.hashes())
        ]
        assert (
            await f.sql("SELECT state FROM publication_f6.appointment")
        ).scalar_one() == "confirmed"
        await f.restart()
        assert f.calls.count("wall") == 1

    async def unknown(f):
        f.fault = ("wall", 1)
        assert await f.worker().send_once(f.due) == "unknown"
        assert f.calls == ["grant", "upload", "save"] * 4 + ["wall"] and not f.reads
        assert (
            await f.sql("SELECT state FROM publication_f6.appointment")
        ).scalar_one() == "unknown"
        await f.restart()
        assert f.calls.count("wall") == 1

    await scenario((url, None), positive)
    await scenario((url, None), unknown)
    print("R3_STOCK_ACTUAL_ORDINARY_VKQUEUE_BOUND_POSITIVE_UNKNOWN_OK", flush=True)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("exact owned socket only")
    with common.exact_socket_fence(sys.argv[1]):
        asyncio.run(exercise(sys.argv[1]))
