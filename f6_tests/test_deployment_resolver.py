"""Literal resolver, protected-FD parser, real app role joins and disposable PG."""

import asyncio
import json
import os
import socket
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from urllib.parse import parse_qs
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet

from app.publication_queue.deployment_resolver import RESOLVER
from app.publication_queue.runtime import RuntimeSpec
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN, response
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
    ],
)
def test_literal_cli_pg_and_mock_wire(
    cluster, tmp_path, monkeypatch, mode  # noqa: F811
):  # noqa: F811
    async def check(f):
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
        due = (
            await f.sql("SELECT clock_timestamp()+interval '3 seconds'")
        ).scalar_one()
        owner, channel = uuid4(), uuid4()
        spec = RuntimeSpec(
            source="b" * 40,
            image="sha256:" + "c" * 64,
            host=socket.gethostname(),
            schema="publication_f6",
            database="vk_test",
            db_role="vk_owner",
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
        await f.sql(
            "INSERT INTO publication_f6.runtime_arm VALUES('one',:due,:hash,true)",
            due=due,
            hash=spec.plan_hash(),
        )
        if mode == "stale_epoch":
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
            "role": url.username,
            "password_fd": fd("queue-password", url.password.encode()),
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
            | ({"password_fd": None} if mode == "preflight_no_roles" else {}),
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
        if mode == "protected_dotenv":
            config["provider"]["protected_dotenv"] = True
        args = [
            "--spec-fd",
            str(fd("spec", encode(vars(spec)))),
            "--provision-fd",
            str(fd("provision", encode(config))),
        ]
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
        monkeypatch.setattr(
            httpx, "HTTPTransport", lambda **kwargs: httpx.MockTransport(verify_photo)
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
            await f.sql(
                """INSERT INTO provider_account_billing VALUES
                ('cloudflare',:account,false,:status,clock_timestamp(),'unverified',NULL,NULL,NULL)""",
                account=ACCOUNT,
                status={"paid": "paid", "unknown_free": "unknown"}.get(mode, "free"),
            )
            preflight = await execute(parse(["preflight", *args]))
            assert calls == []
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.appointment")
            ).scalar_one() == 0
            if mode in ("no_reader", "marker", "old_running", "stale_epoch"):
                assert preflight == "not_admitted"
                assert await execute(parse(["run-once", *args])) == "not_admitted"
                assert calls == []
                return
            assert preflight == "preflight_ok"
            if mode == "preflight_no_roles":
                assert calls == []
                return
            if mode == "race":
                results = await asyncio.gather(
                    execute(parse(["run-once", *args])),
                    execute(parse(["run-once", *args])),
                )
                assert results.count("ready") == 1
                assert all(result in ("ready", "idle", "standby") for result in results)
                status = "ready"
            else:
                status = await execute(parse(["run-once", *args]))
            if mode in ("paid", "unknown_free"):
                assert status == "not_admitted" and calls == []
                return
            assert status == "ready" and len(calls) == 5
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
