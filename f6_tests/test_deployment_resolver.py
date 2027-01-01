"""Literal resolver, protected-FD parser, real app role joins and disposable PG."""

import asyncio
import json
import os
import socket
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from urllib.parse import parse_qs
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue.child_protocol import read_prep_ticket, send_prep_ticket
from app.publication_queue.deployment_resolver import RESOLVER
from app.publication_queue.runtime import RuntimeSpec
from f6_tests.test_cloudflare_billing_evidence import BILLING_TOKEN, CANONICAL
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN
from f6_tests.test_generation_adapter import runtime_response as response
from f6_tests.test_runtime_queue import PHOTO, READER, WALL, candidate
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401
from tools.catruler_queue_run import execute, parse


@pytest.mark.parametrize(
    "reason", ["disabled", "unknown_resolver", "wrong_fd", "too_many_ticks"]
)
def test_cli_rejects_before_resolving(reason):
    if reason == "disabled":
        args = []
    else:
        args = ["preflight", "--spec-fd", "99999", "--provision-fd", "99998"]
    if reason == "unknown_resolver":
        args.extend(["--resolver", "sys:exit"])
    if reason == "too_many_ticks":
        args.extend(["--ticks", "21"])
    assert asyncio.run(execute(parse(args))) == (
        "disabled" if reason == "disabled" else "not_admitted"
    )


def test_raw_photo_proof_expires_without_oauth_metadata(tmp_path):
    now = [100]
    calls = []

    async def verify(scope, secret):
        calls.append(secret)
        return scope

    path, tracker = candidate(tmp_path, verify)
    tracker._clock = lambda: now[0]
    os.utime(path, (1, 1))

    async def run():
        from app.publication_queue.photo_grant_candidate import Active

        proof = await tracker.resolve(
            Active.ABSENT, operation_deadline=850, initial=True
        )
        assert proof.still_current()
        now[0] = 399
        assert proof.still_current()
        now[0] = 400
        assert not proof.still_current()
        assert await tracker.resolve(Active.GOOD, operation_deadline=850) is None
        new = await tracker.resolve(Active.ABSENT, operation_deadline=410, initial=True)
        assert new.still_current()
        now[0] = 410
        assert not new.still_current()
        assert (
            await tracker.resolve(Active.ABSENT, operation_deadline=410, initial=True)
            is None
        )

    asyncio.run(run())
    assert calls == [PHOTO, PHOTO]


@pytest.mark.parametrize(
    "mode",
    [
        "shared",
        "separate",
        "protected_dotenv",
        "preflight_no_roles",
        "no_reader",
        "anchor_denied",
        "anchor_unknown",
        "actor",
        "replace_photo",
        "ack",
        "race",
        "paid",
        "unknown_free",
        "wrong_channel",
        "marker",
        "old_running",
        "stale_epoch",
        "billing_live",
        "billing_missing",
        "billing_paid",
        "billing_ambiguous",
        "billing_denied_scope",
        "billing_predecessor_unknown",
        "billing_base_column",
        "billing_inherited_write",
        "billing_set_role_select",
        "billing_public_column",
    ],
)
def test_literal_cli_pg_and_mock_wire(
    cluster, tmp_path, monkeypatch, mode  # noqa: F811
):  # noqa: F811
    async def check(f):
        live_billing = mode.startswith("billing_")
        if live_billing:
            original_dns = socket.getaddrinfo

            def fixture_dns(host, *args, **kwargs):
                if host != "127.0.0.1":
                    pytest.fail("unapproved DNS in disposable Billing fixture")
                return original_dns(host, *args, **kwargs)

            monkeypatch.setattr(socket, "getaddrinfo", fixture_dns)
        app_role = "app_ro_" + uuid4().hex if live_billing else None
        app_password = uuid4().hex
        app_parent = (
            "app_broad_" + uuid4().hex
            if mode in ("billing_inherited_write", "billing_set_role_select")
            else None
        )
        await f.sql("DELETE FROM publication_f6.appointment")
        await f.sql(
            "INSERT INTO publication_f6.free_policy VALUES (:account,10)",
            account=ACCOUNT,
        )
        await f.sql(
            "UPDATE publication_f6.target SET free_account=:account,free_model='cf_flux_klein'",
            account=ACCOUNT,
        )
        url, marker = cluster
        assert marker is not None
        # Literal CLI must exercise the same restricted runtime identity as
        # production, never the seed/readback schema-owner connection.
        queue_role = "runtime_" + uuid4().hex
        queue_password = uuid4().hex
        queue_engine = create_async_engine(
            url.set(username=queue_role, password=queue_password),
            hide_parameters=True,
            connect_args={"timeout": 3},
        )
        await f.sql(
            f"CREATE ROLE {queue_role} LOGIN NOINHERIT PASSWORD '{queue_password}'"
        )
        f.runtime_resources.append((queue_role, queue_engine))
        for statement in (
            f"GRANT USAGE ON SCHEMA publication_f6 TO {queue_role}",
            f"GRANT SELECT ON publication_f6.target,publication_f6.free_policy,publication_f6.runtime_arm,publication_f6.appointment,publication_f6.prep_budget,publication_f6.event,publication_f6.retired_control_valid,publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.generation_item,publication_f6.generation_diagnostic,publication_f6.caption_attempt TO {queue_role}",
            f"GRANT INSERT ON publication_f6.appointment,publication_f6.prep_budget,publication_f6.event,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.generation_item,publication_f6.generation_diagnostic,publication_f6.caption_attempt,publication_f6.vk_verify_observation TO {queue_role}",
            f"GRANT UPDATE ON publication_f6.appointment,publication_f6.prep_budget,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.generation_item,publication_f6.caption_attempt TO {queue_role}",
            f"GRANT USAGE ON ALL SEQUENCES IN SCHEMA publication_f6 TO {queue_role}",
            f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {queue_role}",
        ):
            await f.sql(statement)
        from app.publication_queue.vk_queue import diagnostic_schema_ready

        async with f.engine.begin() as conn:
            assert not await diagnostic_schema_ready(conn)
        async with queue_engine.begin() as conn:
            from sqlalchemy import text

            identity = (
                await conn.execute(text("SELECT current_user,session_user"))
            ).one()
            assert tuple(identity) == (queue_role, queue_role)
            assert await diagnostic_schema_ready(conn)
        # The real database clock window starts only once the fixture is
        # provisioned below, not while tables/roles/files are being prepared.
        due = datetime.now(UTC)
        owner, channel = uuid4(), uuid4()
        spec = RuntimeSpec(
            source="b" * 40,
            image="sha256:" + "c" * 64,
            host=socket.gethostname(),
            schema="publication_f6",
            database="vk_test",
            db_role=queue_role,
            restore_floor=3,
            target="one",
            owner=owner,
            channel=channel,
            group=7,
            photo_account="42",
            generation_account=ACCOUNT,
            occurrence=uuid4(),
            due=due,
            deadline=due + timedelta(seconds=30),
            epoch=1,
            photo_source="photo",
            wall_source="wall",
            reader_source="reader",
            entry_source=RESOLVER,
            enabled=True,
        )
        if mode in ("stale_epoch", "billing_denied_scope"):
            await f.sql("UPDATE publication_f6.target SET epoch=2")
        fixture_root = tmp_path / "synthetic-root"
        fixture_root.mkdir(mode=0o700)
        photos = tmp_path / "synthetic-photo"
        photos.mkdir(mode=0o700)
        token = photos / "token.txt"
        token.write_text(PHOTO + "\n")
        token.chmod(0o600)
        os.utime(token, (1, 1))
        anchor = photos.stat()
        key = Fernet.generate_key()
        fds = set()
        files = []

        def fd(name, data):
            path = fixture_root / name
            path.write_bytes(data)
            path.chmod(0o600)
            file = path.open("rb")
            files.append(file)
            fds.add(file.fileno())
            return file.fileno()

        original_stat = os.fstat

        def fixture_stat(file):
            result = original_stat(file)
            if file not in fds:
                return result
            fields = {
                name: getattr(result, name)
                for name in (
                    "st_uid",
                    "st_mode",
                    "st_nlink",
                    "st_size",
                    "st_dev",
                    "st_ino",
                    "st_ctime_ns",
                    "st_mtime_ns",
                )
            }
            fields["st_uid"] = (
                0  # Synthetic supervisor boundary only; real modes/stamps checked.
            )
            return SimpleNamespace(**fields)

        monkeypatch.setattr(os, "fstat", fixture_stat)

        def encode(data):
            return json.dumps(
                data,
                default=lambda item: (
                    item.isoformat() if isinstance(item, datetime) else str(item)
                ),
            ).encode()

        sqls = [
            "CREATE TYPE platform_enum AS ENUM ('vk','telegram')",
            "CREATE TABLE channels (id uuid primary key,user_id uuid,platform platform_enum,name text,is_active bool,created_at timestamp)",
            "CREATE TABLE vk_channel_configs (id uuid primary key,channel_id uuid,group_id text,community_token text)",
            "CREATE TABLE tg_channel_configs (id uuid primary key,channel_id uuid,chat_id text)",
            """CREATE TABLE provider_account_billing (provider text,account_id text,zero_cost_guaranteed bool,
                dashboard_status text,dashboard_observed_at timestamptz,machine_status text,machine_source text,
                machine_verified_at timestamptz,machine_expires_at timestamptz, PRIMARY KEY(provider,account_id))""",
        ]
        for sql in sqls:
            await f.sql(sql)
        now = datetime.now(UTC)
        db = {
            "host": url.host,
            "port": url.port,
            "database": url.database,
            "role": queue_role,
            "password_fd": fd("queue-password", queue_password.encode()),
            "marker": marker,
        }
        config = {
            "plan_hash": spec.plan_hash(),
            "source": spec.source,
            "image": spec.image,
            "host": spec.host,
            "restore_generation": 3,
            "old_publisher_disabled": mode != "old_running",
            "exclusive_authority": True,
            "verified_at": now,
            "valid_until": now + timedelta(minutes=2),
            "queue_db": db
            | ({"marker": "wrong-instance-marker"} if mode == "marker" else {}),
            "app_db": db
            | {
                "role": url.username,
                "password_fd": (
                    None
                    if live_billing or mode == "preflight_no_roles"
                    else fd("app-password", url.password.encode())
                ),
            },
            "community_key_fd": (
                None if mode == "preflight_no_roles" else fd("community-key", key)
            ),
            "photo": {
                "path": str(
                    photos / "not-present" if mode == "preflight_no_roles" else photos
                ),
                "uid": anchor.st_uid,
                "dev": anchor.st_dev,
                "ino": anchor.st_ino,
                "initial": True,
            },
            "provider": {
                "account": ACCOUNT,
                "token_fd": (
                    None
                    if mode == "preflight_no_roles"
                    else fd(
                        "provider",
                        (
                            (
                                f"CLOUDFLARE_API_TOKEN=SYNTHETIC-projected-token\n"
                                f"CLOUDFLARE_ACCOUNT_ID={ACCOUNT}\n"
                            ).encode()
                            if mode == "protected_dotenv"
                            else TOKEN.encode()
                        ),
                    )
                ),
                "direct_workers_ai": True,
                "hard_free_cap": 10000,
                "plan_change_controlled": True,
                "allow_unknown_headroom": True,
                "known_exhausted": None,
                "verified_at": now,
                "valid_until": now + timedelta(minutes=2),
            },
            "reader": {
                "group": 7,
                "anchor": 0 if mode == "no_reader" else 71,
                "source": "reader",
                "token_fd": (
                    fd("reader", READER.encode()) if mode == "separate" else None
                ),
            },
        }
        if live_billing:
            await f.sql(f"CREATE ROLE {app_role} LOGIN PASSWORD '{app_password}'")
            config["app_db"] = db | dict(
                role=app_role, password_fd=fd("app-password", app_password.encode())
            )
            config["provider"].update(
                billing_mode="free_inferred_no_subscription",
                billing_fd=fd("billing-read", BILLING_TOKEN.encode()),
                verified_at=None,
                valid_until=None,
            )
        if mode == "protected_dotenv":
            config["provider"]["protected_dotenv"] = True
        calls = []

        async def physical(req):
            method = req.url.path.split("/")[-1]
            calls.append(method)
            form = (
                parse_qs(req.content.decode(errors="replace"))
                if not req.headers.get("content-type", "").startswith("multipart/")
                else {}
            )
            if req.url.host == "api.cloudflare.com":
                if method == "subscriptions":
                    assert live_billing and req.method == "GET"
                    assert not req.url.query
                    assert req.headers["authorization"] == "Bearer " + BILLING_TOKEN
                    if mode == "billing_ambiguous":
                        return httpx.Response(
                            200,
                            json=CANONICAL
                            | {
                                "result_info": {
                                    "page": 1,
                                    "per_page": 25,
                                    "cursor": "unknown",
                                }
                            },
                        )
                    return httpx.Response(200, json=CANONICAL)
                if live_billing:
                    assert req.headers["authorization"] == "Bearer " + TOKEN
                return response(
                    sum(
                        name.startswith("@") or name.endswith(("-flash", "-4b"))
                        for name in calls
                    )
                    - 1
                )
            if method == "wall.getById":
                assert form["access_token"] == [READER if mode == "separate" else WALL]
                if form["posts"] == ["-7_71"]:
                    if mode == "anchor_unknown":
                        raise httpx.ReadTimeout("SYNTHETIC")
                    if mode == "anchor_denied":
                        return httpx.Response(200, json={"error": {"error_code": 15}})
                    return httpx.Response(
                        200,
                        json={
                            "response": [{"owner_id": -7, "id": 71, "text": "anchor"}]
                        },
                    )
                assert form["posts"] == ["-7_11"]
                return httpx.Response(
                    200,
                    json={
                        "response": [
                            {
                                "owner_id": -7,
                                "id": 11,
                                "text": "Кот и дебют.",
                                "attachments": [
                                    {
                                        "type": "photo",
                                        "photo": {"owner_id": 42, "id": n},
                                    }
                                    for n in range(1, 5)
                                ],
                            }
                        ]
                    },
                )
            if method == "photos.getWallUploadServer":
                assert form["access_token"] == [PHOTO]
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "upload_url": f"https://up.vk.com/upload-{calls.count(method)}"
                        }
                    },
                )
            if method.startswith("upload-"):
                return httpx.Response(
                    200, json={"photo": "synthetic", "server": 1, "hash": "fixture"}
                )
            if method == "photos.saveWallPhoto":
                assert form["access_token"] == [PHOTO]
                return httpx.Response(
                    200,
                    json={"response": [{"owner_id": 42, "id": calls.count(method)}]},
                )
            assert method == "wall.post" and form["access_token"] == [WALL]
            return httpx.Response(200, json={"response": {"post_id": 11}})

        def verify_photo(req):
            method = req.url.path.split("/")[-1]
            calls.append("probe:" + method)
            assert parse_qs(req.content.decode())["access_token"] == [PHOTO]
            if method == "users.get":
                return httpx.Response(
                    200, json={"response": [{"id": 43 if mode == "actor" else 42}]}
                )
            if mode == "replace_photo":
                replacement = token.with_name("new")
                replacement.write_text("vk1.a.synthetic-new-photo-token")
                replacement.chmod(0o600)
                replacement.replace(token)
            return httpx.Response(
                200, json={"response": {"upload_url": "https://up.vk.com/fixture"}}
            )

        monkeypatch.setattr(
            httpx, "AsyncHTTPTransport", lambda **kwargs: httpx.MockTransport(physical)
        )
        # Queue photo authorization is now truly asynchronous. Bind the
        # actual verifier's own transport, not the general publication wire.
        from app.publication_queue import deployment_resolver as resolver

        real_photo_verifier = resolver.VKPhotoVerifier
        monkeypatch.setattr(
            resolver,
            "VKPhotoVerifier",
            lambda **kwargs: real_photo_verifier(
                lambda: httpx.MockTransport(verify_photo), **kwargs
            ),
        )
        try:
            actual_channel = uuid4() if mode == "wrong_channel" else channel
            await f.sql(
                """INSERT INTO channels VALUES (:channel,:owner,'vk','fixture',true,localtimestamp)""",
                channel=actual_channel,
                owner=owner,
            )
            await f.sql(
                "INSERT INTO vk_channel_configs VALUES (:id,:channel,'7',:token)",
                id=uuid4(),
                channel=actual_channel,
                token=Fernet(key).encrypt(WALL.encode()).decode(),
            )
            if mode != "billing_missing":
                await f.sql(
                    """INSERT INTO provider_account_billing VALUES
                    ('cloudflare',:account,false,:status,
                      clock_timestamp() - make_interval(days=>:age),
                      'unverified',NULL,NULL,NULL)""",
                    account=ACCOUNT,
                    status={
                        "paid": "paid",
                        "billing_paid": "paid",
                        "unknown_free": "unknown",
                    }.get(mode, "free"),
                    age=3 if live_billing else 0,
                )
            if live_billing:
                from pathlib import Path

                from sqlalchemy import text
                from sqlalchemy.exc import DBAPIError

                unrelated = uuid4()
                await f.sql(
                    "INSERT INTO channels VALUES (:channel,:owner,'vk','unrelated',true,localtimestamp)",
                    channel=unrelated,
                    owner=owner,
                )
                await f.sql(
                    "INSERT INTO vk_channel_configs VALUES (:id,:channel,'8','not-authorized')",
                    id=uuid4(),
                    channel=unrelated,
                )
                await f.sql(
                    """
                    INSERT INTO provider_account_billing VALUES
                    ('cloudflare',:account,false,'paid',clock_timestamp(),'unverified',NULL,NULL,NULL)
                """,
                    account="f" * 32,
                )
                # Execute the shipped corrected scope template with synthetic
                # typed psql literals expanded without touching real credentials.
                script = Path("deploy/catruler-queue/app-scope.sql").read_text()
                for name, val in dict(
                    owner_id=owner,
                    channel_id=channel,
                    group_id=7,
                    cloudflare_account=ACCOUNT,
                ).items():
                    script = script.replace(":'" + name + "'", f"'{val}'")
                script = script.replace(':"app_role"', f'"{app_role}"')
                async with f.engine.begin() as conn:
                    statements = "\n".join(
                        line
                        for line in script.splitlines()
                        if not line.startswith("--")
                    ).split(";")
                    for command in statements:
                        if command.strip() not in ("BEGIN", "COMMIT", ""):
                            await conn.execute(text(command))
                for base in (
                    "channels",
                    "tg_channel_configs",
                    "vk_channel_configs",
                    "provider_account_billing",
                ):
                    with pytest.raises(DBAPIError):
                        async with f.engine.begin() as conn:
                            await conn.execute(text(f"SET LOCAL ROLE {app_role}"))
                            await conn.execute(text(f"SELECT * FROM {base}"))
                async with f.engine.begin() as conn:
                    await conn.execute(text(f"SET LOCAL ROLE {app_role}"))
                    assert (
                        await conn.execute(
                            text("SELECT id FROM catruler_scope.vk_publication_channel")
                        )
                    ).all() == [(channel,)]
                    accounts = (
                        await conn.execute(
                            text(
                                "SELECT account_id FROM catruler_scope.cloudflare_billing_evidence"
                            )
                        )
                    ).all()
                    assert accounts == (
                        [] if mode == "billing_missing" else [(ACCOUNT,)]
                    )
                if mode == "billing_base_column":
                    await f.sql(
                        f"GRANT SELECT(community_token) ON vk_channel_configs TO {app_role}"
                    )
                if mode == "billing_public_column":
                    await f.sql(
                        "GRANT SELECT(community_token) ON vk_channel_configs TO PUBLIC"
                    )
                if app_parent is not None:
                    await f.sql(f"CREATE ROLE {app_parent} NOLOGIN")
                    if mode == "billing_inherited_write":
                        await f.sql(
                            f"GRANT UPDATE(dashboard_status) ON provider_account_billing TO {app_parent}"
                        )
                        await f.sql(f"GRANT {app_parent} TO {app_role}")
                    else:
                        await f.sql(
                            f"GRANT SELECT(community_token) ON vk_channel_configs TO {app_parent}"
                        )
                        await f.sql(
                            f"GRANT {app_parent} TO {app_role} WITH INHERIT FALSE, SET TRUE"
                        )
                snapshot = (
                    await f.sql(
                        "SELECT * FROM provider_account_billing ORDER BY account_id"
                    )
                ).all()

            due = (
                await f.sql(
                    "SELECT clock_timestamp()+make_interval(secs=>:seconds)",
                    seconds=8 if live_billing else 5,
                )
            ).scalar_one()
            spec = replace(spec, due=due, deadline=due + timedelta(seconds=30))
            config["plan_hash"] = spec.plan_hash()
            await f.sql(
                "INSERT INTO publication_f6.runtime_arm VALUES('one',:due,:hash,true)",
                due=due,
                hash=spec.plan_hash(),
            )
            if live_billing:
                predecessor = (
                    due - timedelta(hours=1)
                    if mode == "billing_predecessor_unknown"
                    else None
                )
                if predecessor:
                    await f.sql(
                        """
                        INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state)
                        VALUES('one',:prev,:prev,:prev_end,'unknown')
                    """,
                        prev=predecessor,
                        prev_end=predecessor + timedelta(minutes=1),
                    )
                await f.sql(
                    """
                    INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,predecessor)
                    VALUES('one',:due,:prep,:end,:predecessor)
                """,
                    due=due,
                    prep=spec.prepare_at,
                    end=spec.deadline,
                    predecessor=predecessor,
                )
            args = [
                "--spec-fd",
                str(fd("spec", encode(spec.protected_fields()))),
                "--provision-fd",
                str(fd("provision", encode(config))),
            ]
            if live_billing:
                preflight_provider = config["provider"] | {"billing_fd": None}
                preflight_config = config | {
                    "provider": preflight_provider,
                    "app_db": config["app_db"] | {"password_fd": None},
                    "community_key_fd": None,
                }
                preflight_args = args[:3] + [
                    str(fd("preflight", encode(preflight_config)))
                ]
            else:
                preflight_args = args

            async def prepare_child(mode, provision, ticket=None):
                parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
                with parent, child:
                    if ticket is not None:
                        send_prep_ticket(parent, ticket)
                    # execute mirrors a standalone process owning its passed endpoint.
                    scoped = os.dup(child.fileno())
                    try:
                        result = await execute(
                            parse([mode, *provision, "--claim-fd", str(scoped)])
                        )
                    finally:
                        try:
                            os.close(scoped)
                        except OSError:
                            pass
                    child.close()
                    return result

            async def prepared():
                parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
                with parent, child:
                    scoped = os.dup(child.fileno())
                    try:
                        result = await execute(
                            parse(
                                [
                                    "prepare-claim",
                                    *preflight_args,
                                    "--claim-fd",
                                    str(scoped),
                                ]
                            )
                        )
                    finally:
                        try:
                            os.close(scoped)
                        except OSError:
                            pass
                    child.close()
                    if result != "prep_claimed":
                        return result
                    ticket = read_prep_ticket(parent)
                assert (
                    await prepare_child("prepare-verify", preflight_args, ticket)
                    == "prep_claim_current"
                )
                return await prepare_child("prepare-run", args, ticket)

            preflight = await execute(parse(["preflight", *preflight_args]))
            assert calls == []
            if not live_billing:
                assert (
                    await f.sql("SELECT count(*) FROM publication_f6.appointment")
                ).scalar_one() == 0
            if mode in (
                "no_reader",
                "marker",
                "old_running",
                "stale_epoch",
                "billing_denied_scope",
            ):
                assert preflight == "not_admitted"
                assert await prepare_child("prepare-claim", preflight_args) in (
                    "not_admitted",
                    "prep_unresolved",
                )
                assert calls == []
                return
            assert preflight == "preflight_ok"
            if mode == "preflight_no_roles":
                assert calls == []
                return
            assert await execute(parse(["run-once", *args])) == "standby"
            assert not calls
            if not live_billing:
                await f.sql(
                    """
                    INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
                    VALUES('one',:due,:prep,:end)
                    """,
                    due=due,
                    prep=spec.prepare_at,
                    end=spec.deadline,
                )
            if live_billing:
                prep = await execute(parse(["prepare-preflight", *preflight_args]))
                assert prep == (
                    "not_admitted"
                    if mode == "billing_predecessor_unknown"
                    else "preflight_ok"
                )
                assert not calls
            if mode == "race":
                results = await asyncio.gather(
                    prepared(),
                    prepared(),
                )
                assert results.count("ready") == 1
                assert all(
                    result in ("ready", "prep_busy", "prep_unresolved", "standby")
                    for result in results
                )
                status = "ready"
            else:
                status = await prepared()
            if mode in ("paid", "unknown_free", "billing_predecessor_unknown"):
                assert status == "not_admitted" and calls == []
                return
            if mode in (
                "billing_missing",
                "billing_paid",
                "billing_base_column",
                "billing_inherited_write",
                "billing_set_role_select",
                "billing_public_column",
            ):
                assert status == "billing_blocked" and calls == []
                return
            if mode == "billing_ambiguous":
                assert status == "billing_blocked" and calls == ["subscriptions"]
                return
            if live_billing:
                assert (
                    status == "ready"
                    and len(calls) == 6
                    and calls.count("subscriptions") == 1
                )
                assert (
                    await f.sql(
                        "SELECT * FROM provider_account_billing ORDER BY account_id"
                    )
                ).all() == snapshot
            else:
                assert status == "ready" and len(calls) == 5, (
                    status,
                    len(calls),
                    (due - datetime.now(UTC)).total_seconds(),
                )
            await asyncio.sleep(
                max(0, (due - datetime.now(UTC)).total_seconds()) + 0.02
            )
            if mode == "ack":
                from app.publication_queue.vk_queue import VKQueue

                reserve = VKQueue.reserve

                async def lost(self, lease, request, prev):
                    ack = await reserve(self, lease, request, prev)
                    if request.stage == "wall":
                        raise TimeoutError("SYNTHETIC")
                    return ack

                monkeypatch.setattr(VKQueue, "reserve", lost)
            status = await execute(parse(["run-once", *args]))
            if mode in ("anchor_denied", "anchor_unknown", "wrong_channel"):
                assert status == "not_admitted" and calls.count("wall.post") == 0
                assert not any(name.startswith("probe:") for name in calls)
            elif mode in ("actor", "replace_photo"):
                assert status == "not_admitted"
                assert not any(name.startswith("upload-") for name in calls)
                assert calls.count("wall.post") == 0
            elif mode == "ack":
                assert status == "unknown" and calls.count("wall.post") == 0
                assert (
                    await f.sql(
                        "SELECT count(*) FROM publication_f6.vk_intent WHERE stage='wall'"
                    )
                ).scalar_one() == 1
                assert await execute(parse(["run-once", *args])) == "standby"
                assert calls.count("wall.post") == 0
            else:
                assert status == "confirmed", calls
                assert (
                    calls.count("wall.post") == 1 and calls.count("wall.getById") == 2
                )
                assert calls.count("photos.saveWallPhoto") == 4
        finally:
            if app_role is not None:
                await f.sql("DROP SCHEMA IF EXISTS catruler_scope CASCADE")
                await f.sql(f"DROP OWNED BY {app_role}")
                await f.sql(f"DROP ROLE {app_role}")
                if app_parent is not None:
                    await f.sql(f"DROP OWNED BY {app_parent}")
                    await f.sql(f"DROP ROLE {app_parent}")
            for file in files:
                file.close()
            for table in (
                "provider_account_billing",
                "tg_channel_configs",
                "vk_channel_configs",
                "channels",
            ):
                await f.sql(f"DROP TABLE {table}")
            await f.sql("DROP TYPE platform_enum")

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("source", ["PGPASSWORD", "PGPASSFILE"])
def test_unix_no_fd_stops_ambient_password_at_actual_driver(
    tmp_path, monkeypatch, source
):
    import asyncpg
    from asyncpg import connect_utils

    from app.publication_queue.deployment_resolver import _engine

    password = "SYNTHETIC-only-password"
    if source == "PGPASSWORD":
        monkeypatch.setenv("PGPASSWORD", password)
    if source == "PGPASSFILE":
        monkeypatch.delenv("PGPASSWORD", raising=False)
        passfile = tmp_path / "synthetic.pgpass"
        passfile.write_text(f"*:5432:vk_test:vk_owner:{password}\n")
        passfile.chmod(0o600)
        monkeypatch.setenv("PGPASSFILE", str(passfile))

    observations = []
    needs_password = True

    class SyntheticAuthenticationError(Exception):
        pass

    async def unix_boundary(*, addr, params, **kwargs):
        assert addr == str(tmp_path / ".s.PGSQL.5432")
        credential_ok = params.password == password
        observations.append((credential_ok, params.password == ""))
        if needs_password and not credential_ok:
            raise SyntheticAuthenticationError("password_required")
        raise SyntheticAuthenticationError("peer_or_correct_password")

    # Public asyncpg and SQLAlchemy invoke the real asyncpg connection-option
    # parser. Only the exact Unix endpoint's authentication is synthetic.
    monkeypatch.setattr(connect_utils, "_connect_addr", unix_boundary)

    async def check_driver():
        nonlocal needs_password
        with pytest.raises(
            SyntheticAuthenticationError, match="peer_or_correct_password"
        ):
            await asyncpg.connect(
                host=str(tmp_path), port=5432, user="vk_owner", database="vk_test"
            )
        engine = _engine(
            {
                "host": str(tmp_path),
                "port": 5432,
                "role": "vk_owner",
                "database": "vk_test",
                "password_fd": None,
            }
        )
        try:
            with pytest.raises(SyntheticAuthenticationError, match="password_required"):
                async with engine.connect():
                    pytest.fail("password-required endpoint authenticated")
            needs_password = False
            with pytest.raises(
                SyntheticAuthenticationError, match="peer_or_correct_password"
            ):
                async with engine.connect():
                    pytest.fail("synthetic authentication did not intercept")
        finally:
            await engine.dispose()

    asyncio.run(check_driver())
    assert observations == [(True, False), (False, True), (False, True)]
