"""Explicit dedicated-group check. Never retries an ambiguous wall.post."""

import argparse
import asyncio
import json
import os

from app.core.services.posters.poster import ADAPTERS, Platform


async def run(group_id: str, token: str, *, dedicated: bool, registry=None):
    if (
        not dedicated
        or not group_id.isascii()
        or not group_id.isdecimal()
        or int(group_id) <= 0
        or not token
    ):
        raise ValueError("dedicated positive group ID and scoped token required")
    adapter = (registry or ADAPTERS)["vk"](
        Platform("vk", group_id, token), request_timeout=30
    )
    report = {
        "result": "failed",
        "post_id": None,
        "cleanup": "not_possible",
        "absence": None,
    }
    post_id = None
    try:
        result = await adapter.publish("CatRuler dedicated functional check")
        if (
            result.platform == "vk"
            and result.channel_id == group_id
            and isinstance(result.post_id, str)
            and result.post_id
            and result.post_id.isascii()
            and result.post_id.isdecimal()
            and int(result.post_id) > 0
        ):
            post_id = result.post_id
            report["post_id"] = post_id
        report["result"] = (
            "created"
            if result.success and post_id
            else "ambiguous" if result.unknown_outcome or result.success else "failed"
        )
    except Exception:
        report["result"] = "ambiguous"
    finally:
        if post_id:
            try:
                report["cleanup"] = (
                    "deleted" if await adapter.delete_post(post_id) else "failed"
                )
                report["absence"] = await adapter.post_absent(post_id)
            except Exception:
                report["cleanup"] = "unverified"
    return report


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--opt-in-dedicated-group", action="store_true", required=True)
    args = parser.parse_args()
    report = asyncio.run(
        run(
            os.environ.get("CATRULER_VK_TEST_GROUP_ID", ""),
            os.environ.get("CATRULER_VK_TEST_TOKEN", ""),
            dedicated=args.opt_in_dedicated_group,
        )
    )
    print(json.dumps(report))
    return (
        0
        if report["result"] == "created"
        and report["cleanup"] == "deleted"
        and report["absence"] is True
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
