"""Private CatRuler billing evidence; no API calls and no dispatch authority."""

import argparse
import asyncio
import json
import os

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.repositories.provider_account_billing_repo import (
    ProviderAccountBillingRepository,
)
from app.services.provider_account_billing import (
    CLOUDFLARE_DIAGNOSTIC_ROUTES,
    DASHBOARD_STATES,
    diagnose,
    record_dashboard,
)


async def run(args):
    account_id = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
    engine = create_async_engine(
        os.environ["DATABASE_URL"], hide_parameters=True, echo=False
    )
    try:
        sessions = async_sessionmaker(engine)
        async with sessions.begin() as session:
            repo = ProviderAccountBillingRepository(session)
            if args.command == "status":
                return await diagnose(repo, "cloudflare", account_id, args.route)
            return await record_dashboard(repo, "cloudflare", account_id, args.status)
    finally:
        await engine.dispose()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    subcommands = parser.add_subparsers(dest="command", required=True)
    status = subcommands.add_parser("status", allow_abbrev=False)
    status.add_argument(
        "--route", choices=sorted(CLOUDFLARE_DIAGNOSTIC_ROUTES), required=True
    )
    observation = subcommands.add_parser(
        "record-dashboard-observation", allow_abbrev=False
    )
    observation.add_argument(
        "--status", choices=sorted(DASHBOARD_STATES), required=True
    )
    args = parser.parse_args(argv)
    try:
        result = asyncio.run(run(args))
    except Exception:
        result = {"dispatch_allowed": False, "reason": "database_unavailable"}
    print(json.dumps(result))
    return 2 if result["reason"] in {"database_unavailable", "invalid_account"} else 0


if __name__ == "__main__":
    raise SystemExit(main())
