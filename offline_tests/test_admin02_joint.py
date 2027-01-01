"""Actual protected child + live resolver + owned socket-only PostgreSQL.

Only the HTTP transport constructors in the disposable worker launcher are
replaced. The worker imports and executes the real, copied CLI entry point;
the supervisor hands it real sealed descriptors, never a fake ACK.
"""

import asyncio
import json
import os
import re
import shutil
import stat
import sys
import tempfile
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from cryptography.fernet import Fernet
from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue import admin_prep
from f6_tests.test_admin_prep_pg import budget, scope
from f6_tests.test_cloudflare_billing_evidence import BILLING_TOKEN
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN
from f6_tests.test_runtime_queue import PHOTO, WALL
from f6_tests.test_vk_durable import Fixture, legacy_vk_schema
from tools import catruler_queue_supervisor as supervisor

ROOT = Path(__file__).resolve().parents[1]
WORKER, SOURCE = 65534, 65533

# Isolated test launcher. Source modules are the candidate itself, copied
# unchanged; no production test option or modified CLI is involved.
LAUNCHER = r'''
import asyncio, base64, io, json, os, runpy, signal, sys
from email import policy
from email.parser import BytesParser
from hashlib import sha256
from pathlib import Path
from urllib.parse import parse_qs

root = Path(__file__).resolve().parent
sys.path[:0] = [str(root), str(root / "deps")]
assert os.geteuid() == 65534
assert sys.argv[1:5] == ["-s", "-B", "-m", "tools.catruler_queue_run"]
sys.argv = ["tools.catruler_queue_run", *sys.argv[5:]]
from PIL import Image
import asyncpg
import httpx
from app.core.services.generation.provider_foundation.routes import ROUTES

fixture = json.loads((root / "leaf.json").read_text())
assert os.readlink("/proc/self/ns/net") == fixture["namespace"]
trace = root / "trace"
wall_state=root / "wall-state"

def store(name,data):
    path=wall_state/name
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    try:
        raw=json.dumps(data,sort_keys=True).encode()
        assert os.write(fd,raw)==len(raw)
        os.fsync(fd)
    finally:
        os.close(fd)

def record(event):
    assert isinstance(event, str) and len(event)<60
    fd = os.open(trace, os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
    try:
        assert os.write(fd, (event+"\n").encode()) == len(event)+1
        os.fsync(fd)
    finally:
        os.close(fd)

async def observe():
    conn = await asyncpg.connect(host=fixture["socket"],port=5432,
        database="vk_test",user=fixture["observer"],password=fixture["observer_pass"],
        ssl=False,timeout=3)
    try:
        assert await conn.fetchval("SELECT inet_server_addr() IS NULL")
        return await conn.fetchrow("""
            SELECT a.state, a.prepare_started, a.dispatch_started,
                (SELECT count(*) FROM publication_f6.event e
                 WHERE (e.target,e.due)=(a.target,a.due) AND e.kind='prepare_started') AS starts,
                (SELECT count(*) FROM publication_f6.generation_item i
                 WHERE (i.target,i.due)=(a.target,a.due)) AS items,
                (SELECT count(*) FROM publication_f6.generation_item i
                 WHERE (i.target,i.due)=(a.target,a.due) AND i.status='reserved') AS reserved,
                (SELECT count(*) FROM publication_f6.caption_attempt c
                 WHERE (c.target,c.due)=(a.target,a.due) AND c.rank=0 AND c.state='reserved') AS caption_reserved,
                a.frame_hashes
            FROM publication_f6.appointment a WHERE a.target='one'
        """)
    finally:
        await conn.close()

async def observe_first_temp():
    conn=await asyncpg.connect(host=fixture["socket"],port=5432,
        database="vk_test",user=fixture["observer"],password=fixture["observer_pass"],
        ssl=False,timeout=3)
    try:
        rows=await conn.fetch("""SELECT stage,ordinal,outcome,wire_started,
                                      finished_at IS NULL
                                FROM publication_f6.vk_intent ORDER BY ordinal,stage""")
        assert [tuple(row) for row in rows]==[("temp",1,"unknown",None,True)]
        row=await observe()
        assert row["state"]=="uploading" and not row["dispatch_started"]
    finally:
        await conn.close()

n = 0
async def wire(req):
    global n
    host = req.url.host
    method = req.url.path.split("/")[-1]
    form = parse_qs(req.content.decode(errors="replace")) if not req.headers.get("content-type","").startswith("multipart/") else {}
    if host == "api.cloudflare.com":
        row = await observe()
        if method == "subscriptions":
            assert req.method == "GET" and not req.url.query
            assert req.headers["authorization"] == "Bearer " + fixture["billing"]
            assert tuple(row[:7]) == ("preparing",False,False,0,0,0,0)
            record("billing_get_before_fence")
            return httpx.Response(200,json={"success":True,"errors":[],"result":[],"result_info":{"page":1,"per_page":25}})
        assert req.method == "POST"
        assert req.headers["authorization"] == "Bearer " + fixture["provider"]
        assert tuple(row[:7]) == ("preparing",True,False,1,5,1,int(n==0))
        record("generation_after_fence")
        if n == 0:
            assert req.url.path.endswith("/ai/run/"+ROUTES["cf_glm_flash"].model)
            n += 1
            if fixture["fault"]=="caption-lost-ack":
                raise httpx.ReadTimeout("synthetic caption response lost")
            return httpx.Response(200,json={"success":True,"result":{"choices":[{"message":{"content":"Кот и дебют."},"finish_reason":"stop"}]}})
        assert req.url.path.endswith("/ai/run/"+ROUTES["cf_flux_klein"].model)
        out=io.BytesIO()
        Image.new("RGB",(2,2),(n*30,20,50)).save(out,format="PNG")
        n += 1
        return httpx.Response(200,json={"success":True,"result":{"image":base64.b64encode(out.getvalue()).decode()}})
    assert host in ("api.vk.com","api.vk.ru","up.vk.com")
    if method=="photos.getWallUploadServer" and fixture["fault"]=="kill-before-upload-wire":
        # Actual distinct-UID process dies at the first wire leaf, after the
        # independent observer proves the committed reservation, before any
        # simulated provider acceptance or return to the queue.
        await observe_first_temp()
        record("interrupt_before_upload_wire")
        os.kill(os.getpid(),signal.SIGKILL)
    record(method)
    if method=="wall.getById":
        assert form["access_token"] == [fixture["wall"]]
        if form["posts"]==["-7_71"]:
            return httpx.Response(200,json={"response":[{"owner_id":-7,"id":71,"text":"anchor"}]})
        assert form["posts"]==["-7_11"]
        path=wall_state/"post.json"
        if not path.exists():
            return httpx.Response(200,json={"response":[]})
        post=json.loads(path.read_text())
        if fixture["fault"]=="wrong-wall":
            post["text"]="synthetic_wrong_readback"
        return httpx.Response(200,json={"response":[post]})
    if method=="photos.getWallUploadServer":
        assert form["access_token"] == [fixture["photo"]]
        assert form.get("group_id")==["7"]
        i=trace.read_text().splitlines().count(method)
        return httpx.Response(200,json={"response":{"upload_url":f"https://up.vk.com/upload-{i}"}})
    if method.startswith("upload-"):
        ordinal=int(method.split("-")[1])
        assert 1<=ordinal<=4
        multipart=BytesParser(policy=policy.default).parsebytes(
            b"Content-Type: "+req.headers["content-type"].encode()+b"\r\n\r\n"+req.content)
        parts=list(multipart.iter_parts())
        assert len(parts)==1
        data=parts[0].get_payload(decode=True)
        row=await observe()
        assert sha256(data).hexdigest()==row["frame_hashes"][ordinal-1]
        store(f"upload-{ordinal}.json",{"ordinal":ordinal,"hash":sha256(data).hexdigest()})
        if ordinal==1 and fixture["fault"]=="kill-after-first-upload-receipt":
            # Effect accepted and durably recorded by the synthetic leaf;
            # worker dies before it receives/commits the HTTP receipt.
            await observe_first_temp()
            record("accepted_upload_receipt_lost")
            os.kill(os.getpid(),signal.SIGKILL)
        return httpx.Response(200,json={"photo":f"synthetic-{ordinal}","server":ordinal,"hash":f"fixture-{ordinal}"})
    if method=="photos.saveWallPhoto":
        assert form["access_token"] == [fixture["photo"]]
        assert form.get("group_id")==["7"]
        i=trace.read_text().splitlines().count(method)
        assert form["photo"]==[f"synthetic-{i}"] and form["server"]==[str(i)] and form["hash"]==[f"fixture-{i}"]
        assert (wall_state/f"upload-{i}.json").exists()
        store(f"save-{i}.json",{"owner_id":42,"id":i})
        return httpx.Response(200,json={"response":[{"owner_id":42,"id":i}]})
    assert method=="wall.post" and form["access_token"] == [fixture["wall"]]
    row=await observe()
    assert row["dispatch_started"]
    photos=[json.loads((wall_state/f"save-{i}.json").read_text()) for i in range(1,5)]
    refs=",".join(f"photo{item['owner_id']}_{item['id']}" for item in photos)
    assert len(set(refs.split(",")))==4
    assert form["owner_id"]==["-7"] and form["from_group"]==["1"]
    assert form["message"]==["Кот и дебют."] and form["attachments"]==[refs]
    store("post.json",{"owner_id":int(form["owner_id"][0]),"id":11,
        "text":form["message"][0],"attachments":[{"type":"photo","photo":item} for item in photos]})
    if fixture["fault"]=="lost-ack":
        raise httpx.ReadTimeout("synthetic response lost after recorded post")
    return httpx.Response(200,json={"response":{"post_id":11}})

def photo(req):
    method=req.url.path.split("/")[-1]
    assert req.url.host in ("api.vk.com","api.vk.ru")
    assert parse_qs(req.content.decode())["access_token"] == [fixture["photo"]]
    record("probe:"+method)
    if method=="users.get":
        return httpx.Response(200,json={"response":[{"id":42}]})
    assert method=="photos.getWallUploadServer"
    return httpx.Response(200,json={"response":{"upload_url":"https://up.vk.com/fixture"}})

# Both production routes now use async HTTP. Keep the read-only capability
# probe separate from the effect-producing wire fixture by injecting the
# actual verifier's transport factory, not by guessing from a shared VK URL.
httpx.AsyncHTTPTransport=lambda **kw:httpx.MockTransport(wire)
from functools import partial
from app.publication_queue import deployment_resolver
from app.publication_queue.runtime_vk import VKPhotoVerifier
deployment_resolver.VKPhotoVerifier=partial(
    VKPhotoVerifier, transport_factory=lambda:httpx.MockTransport(photo))
runpy.run_module("tools.catruler_queue_run",run_name="__main__")
'''


def write_json(path, data, mode=0o600):
    path.write_text(json.dumps(data, default=str), encoding="utf-8")
    path.chmod(mode)


def setup_boundary(root, monkeypatch):
    # The disposable mount is independent of the host filesystem and only
    # fixture path validation is adapted. All descriptor checks remain real.
    assert os.geteuid() == 0 and stat.S_IMODE(Path("/run").stat().st_mode) == 0o755
    root.chmod(0o755)
    for package in ("app", "tools"):
        shutil.copytree(
            ROOT / package, root / package, ignore=shutil.ignore_patterns("__pycache__")
        )
    deps = root / "deps"
    deps.mkdir()
    paths = []
    for value in sys.path:
        if not value:
            continue
        path = Path(value).resolve()
        if path.is_dir() and (
            path.name == "site-packages" or (path / "sqlalchemy").is_dir()
        ):
            paths.append(path)
    assert paths
    for path in dict.fromkeys(paths):
        shutil.copytree(
            path, deps, dirs_exist_ok=True, ignore=shutil.ignore_patterns("__pycache__")
        )
    for package in (deps, root / "app", root / "tools"):
        for path in (package, *package.rglob("*")):
            path.chmod(0o755 if path.is_dir() else 0o644)
    launcher = root / "actual-child"
    launcher.write_text("#!" + os.path.realpath(sys.executable) + "\n" + LAUNCHER)
    launcher.chmod(0o755)
    private = root / "private"
    private.mkdir(mode=0o700)
    token = private / "token.txt"
    token.write_text(PHOTO + "\n")
    token.chmod(0o600)
    os.chown(token, SOURCE, SOURCE)
    os.chown(private, SOURCE, SOURCE)
    photo = private.stat()
    real_directory = supervisor._photo_directory
    monkeypatch.setattr(
        supervisor,
        "_photo_directory",
        lambda cfg: real_directory(cfg | {"path": str(private)}),
    )

    def protected(path):
        assert path.is_relative_to(root)
        for parent in path.parents:
            if parent == Path("/"):
                break
            info = parent.lstat()
            assert (
                stat.S_ISDIR(info.st_mode)
                and info.st_uid == 0
                and not info.st_mode & 0o022
            )
        return path

    monkeypatch.setattr(supervisor, "protected_path", protected)
    state = root / "state"
    state.mkdir(mode=0o700)
    (state / supervisor._EFFECT_LOCK).touch(mode=0o600, exist_ok=False)
    config = root / "config"
    config.mkdir(mode=0o700)
    monkeypatch.setattr(supervisor, "CONFIG", config)
    monkeypatch.setattr(supervisor, "BILLING_STATE", state)
    monkeypatch.setattr(supervisor, "STATE", root)
    monkeypatch.setattr(supervisor, "BUNDLE", root)
    monkeypatch.setattr(supervisor, "PYTHON", launcher)
    monkeypatch.setattr(
        supervisor.pwd,
        "getpwnam",
        lambda name: SimpleNamespace(
            pw_uid=SOURCE if name == "babuuum" else WORKER,
            pw_gid=SOURCE if name == "babuuum" else WORKER,
        ),
    )
    trace = root / "trace"
    trace.touch(mode=0o600)
    os.chown(trace, WORKER, WORKER)
    wall_state = root / "wall-state"
    wall_state.mkdir(mode=0o700)
    os.chown(wall_state, WORKER, WORKER)
    return (
        config,
        state,
        trace,
        {
            "path": "/home/babuuum/.config/catruler-private",
            "uid": SOURCE,
            "dev": photo.st_dev,
            "ino": photo.st_ino,
            "initial": True,
        },
    )


async def seed_app(f, spec, role, password, key):
    # Same official application-view DDL as the deployed resolver.
    for sql in (
        "CREATE TYPE platform_enum AS ENUM ('vk','telegram')",
        "CREATE TABLE channels (id uuid primary key,user_id uuid,platform platform_enum,name text,is_active bool,created_at timestamp)",
        "CREATE TABLE vk_channel_configs (id uuid primary key,channel_id uuid,group_id text,community_token text)",
        "CREATE TABLE tg_channel_configs (id uuid primary key,channel_id uuid,chat_id text,bot_token text)",
        """CREATE TABLE provider_account_billing (provider text,account_id text,zero_cost_guaranteed bool,
            dashboard_status text,dashboard_observed_at timestamptz,machine_status text,machine_source text,
            machine_verified_at timestamptz,machine_expires_at timestamptz, PRIMARY KEY(provider,account_id))""",
    ):
        await f.sql(sql)
    await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
    await f.sql(
        "INSERT INTO channels VALUES (:channel,:owner,'vk','fixture',true,localtimestamp)",
        channel=spec.channel,
        owner=spec.owner,
    )
    await f.sql(
        "INSERT INTO vk_channel_configs VALUES (:id,:channel,'7',:token)",
        id=uuid4(),
        channel=spec.channel,
        token=Fernet(key).encrypt(WALL.encode()).decode(),
    )
    await f.sql(
        """INSERT INTO provider_account_billing VALUES
        ('cloudflare',:account,false,'free',clock_timestamp(),'unverified',NULL,NULL,NULL)""",
        account=ACCOUNT,
    )
    sql = (ROOT / "deploy/catruler-queue/app-scope.sql").read_text()
    for name, value in dict(
        owner_id=spec.owner,
        channel_id=spec.channel,
        group_id=spec.group,
        cloudflare_account=ACCOUNT,
    ).items():
        sql = sql.replace(":'" + name + "'", f"'{value}'")
    sql = sql.replace(':"app_role"', f'"{role}"')
    async with f.engine.begin() as conn:
        raw = await conn.get_raw_connection()
        await raw.driver_connection.execute(
            "\n".join(
                line for line in sql.splitlines() if line not in ("BEGIN;", "COMMIT;")
            )
        )


def test_one_exact_admin_real_supervisor_cli_pg_and_leaf(monkeypatch):
    assert os.environ["FR6_ADMIN02_PARENT_NET"] != os.readlink("/proc/self/ns/net")
    fault = os.environ.get("FR6_ADMIN02_CASE", "good")
    assert fault in (
        "good",
        "wrong-wall",
        "lost-ack",
        "caption-lost-ack",
        "kill-before-upload-wire",
        "kill-after-first-upload-receipt",
    )
    socket = os.environ["FR6_ADMIN02_SOCKET"]
    assert re.fullmatch(r"/tmp/catruler-admin02-joint\.[A-Za-z0-9]+/socket", socket)
    passw, marker = (
        os.environ[key] for key in ("FR6_ADMIN02_PASSWORD", "FR6_ADMIN02_MARKER")
    )
    assert (
        all(re.fullmatch(r"[a-f0-9]{48}", value) for value in (passw, marker))
        and passw != marker
    )
    url = URL.create(
        "postgresql+asyncpg",
        username="vk_owner",
        password=passw,
        database="vk_test",
        query={"host": socket, "port": "5432"},
    )
    engine = create_async_engine(
        url, hide_parameters=True, connect_args={"ssl": False, "timeout": 3}
    )

    async def run(root):
        try:
            async with engine.begin() as conn:
                row = (
                    await conn.execute(
                        text(
                            """SELECT current_user,session_user,current_database(),
                    current_setting('server_version_num')::int/10000,inet_server_addr(),inet_server_port(),
                    shobj_description(d.oid,'pg_database') FROM pg_database d WHERE d.datname=current_database()"""
                        )
                    )
                ).one()
                assert tuple(row) == (
                    "vk_owner",
                    "vk_owner",
                    "vk_test",
                    16,
                    None,
                    None,
                    marker,
                )
                raw = await conn.get_raw_connection()
                await raw.driver_connection.execute(legacy_vk_schema())
            f = Fixture(engine, engine)
            await f.seed()
            config, state, trace, photo = setup_boundary(root, monkeypatch)
            # A real admin grant's preparation and due must be on the
            # same UTC day. Wait at most 11 minutes near midnight instead
            # of changing the DB clock or constructing an impossible grant.
            db_now = (
                (await f.sql("SELECT clock_timestamp()")).scalar_one().astimezone(UTC)
            )
            if (db_now + timedelta(minutes=11)).date() != db_now.date():
                next_day = (db_now + timedelta(days=1)).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                await asyncio.sleep((next_day - db_now).total_seconds() + 0.2)
            async with scope(f, 4) as (administrator, worker, _, spec, e, env):
                role = spec.db_role
                # Fresh composition has both independently installed schemas.
                # Qualify the exact additive compatibility migration, rather than
                # removing the historical admin fence to satisfy readiness.
                compat = (
                    ROOT / "deploy/catruler-queue/photo-retention-admin-compat-v1.sql"
                ).read_text()
                async with f.engine.begin() as conn:
                    raw = await conn.get_raw_connection()
                    await raw.driver_connection.execute(
                        "\n".join(
                            line
                            for line in compat.splitlines()
                            if line not in ("BEGIN;", "COMMIT;")
                        )
                    )
                app_role = "app_" + uuid4().hex
                app_password = uuid4().hex
                key = Fernet.generate_key()
                db = dict(
                    host=socket,
                    port=5432,
                    database="vk_test",
                    role=role,
                    password_fd="queue-password",
                    marker=marker,
                )
                record = dict(
                    queue_db=db,
                    app_db=db | dict(role=app_role, password_fd="app-password"),
                    photo=photo,
                    provider="provider",
                    community_key_fd="community-key",
                    reader=dict(
                        group=7, anchor=71, source=spec.reader_source, token_fd=None
                    ),
                    billing_evidence=dict(
                        mode="free_inferred_no_subscription",
                        account=ACCOUNT,
                        plan_change_controlled=True,
                    ),
                    caption_fallback=dict(gigachat=None, openrouter=None),
                )
                envelope = replace(
                    env, configuration=admin_prep.role_configuration_digest(record)
                )
                initial = await budget(f)
                assert await admin_prep.issue(administrator, spec, envelope)
                role = spec.db_role
                for statement in (
                    f"GRANT UPDATE(caption,frames,frame_hashes,dispatch_started,post_id,accepted_at) ON publication_f6.appointment TO {role}",
                    f"GRANT INSERT ON publication_f6.generation_item,publication_f6.caption_attempt,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent TO {role}",
                    f"GRANT UPDATE(status,reserved_at,utc_day,reserved_owner,payload,payload_hash) ON publication_f6.generation_item TO {role}",
                    f"GRANT UPDATE(state,finished_at,stage,reason,handler_entered,http_status) ON publication_f6.caption_attempt TO {role}",
                    f"GRANT UPDATE(saved,photo_owner,photo_id,requires_access_key) ON publication_f6.vk_item TO {role}",
                    f"GRANT UPDATE ON publication_f6.vk_intent TO {role}",
                    f"REVOKE SELECT ON publication_f6.vk_verify_observation FROM {role}",
                    f"REVOKE SELECT ON publication_f6.vk_identity_observation,publication_f6.vk_identity_read_lifecycle,publication_f6.vk_identity_promotion_observed FROM {role}",
                    f"REVOKE SELECT ON publication_f6.photo_retention_scope,publication_f6.photo_retention_hold,publication_f6.photo_retention_receipt,publication_f6.photo_retention_confirmed_proof FROM {role}",
                    f"GRANT INSERT ON publication_f6.vk_verify_observation TO {role}",
                    f"GRANT INSERT ON publication_f6.generation_diagnostic TO {role}",
                ):
                    await f.sql(statement)
                async with worker.begin() as conn:
                    from app.publication_queue.vk_queue import identity_schema_ready

                    identity_grants = (
                        await conn.execute(
                            text(
                                """SELECT
                            current_user=session_user,
                            has_table_privilege('publication_f6.vk_identity_policy','SELECT'),
                            has_table_privilege('publication_f6.vk_identity_confirmed','SELECT'),
                            has_table_privilege('publication_f6.vk_identity_observation','SELECT'),
                            has_any_column_privilege('publication_f6.vk_identity_observation','SELECT'),
                            has_table_privilege('publication_f6.vk_identity_read_lifecycle','SELECT'),
                            has_any_column_privilege('publication_f6.vk_identity_read_lifecycle','SELECT'),
                            has_table_privilege('publication_f6.vk_identity_promotion_observed','SELECT'),
                            has_any_column_privilege('publication_f6.vk_identity_promotion_observed','SELECT')"""
                            )
                        )
                    ).one()
                    assert tuple(identity_grants) == (
                        True,
                        True,
                        True,
                        False,
                        False,
                        False,
                        False,
                        False,
                        False,
                    )
                    assert (
                        await conn.execute(text("SELECT current_user"))
                    ).scalar_one() == role
                    retention_grants = (
                        await conn.execute(
                            text(
                                """SELECT c.relname,
                            has_table_privilege(c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES'),
                            has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
                            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                            WHERE n.nspname='publication_f6' AND c.relname IN
                              ('photo_retention_scope','photo_retention_hold','photo_retention_receipt','photo_retention_confirmed_proof')
                            ORDER BY c.relname"""
                            )
                        )
                    ).all()
                    assert [tuple(row) for row in retention_grants] == [
                        ("photo_retention_confirmed_proof", False, False),
                        ("photo_retention_hold", False, False),
                        ("photo_retention_receipt", False, False),
                        ("photo_retention_scope", False, False),
                    ]
                    assert await identity_schema_ready(conn, require_writer=False)
                    grants = (
                        await conn.execute(
                            text(
                                """SELECT
                        has_table_privilege('publication_f6.caption_attempt','UPDATE'),
                        has_column_privilege('publication_f6.caption_attempt','state','UPDATE'),
                        has_column_privilege('publication_f6.caption_attempt','owner','UPDATE'),
                        has_table_privilege('publication_f6.generation_item','UPDATE'),
                        has_column_privilege('publication_f6.generation_item','status','UPDATE'),
                        has_column_privilege('publication_f6.generation_item','recipe_hash','UPDATE')
                    """
                            )
                        )
                    ).one()
                    assert tuple(grants) == (False, True, False, False, True, False)
                await seed_app(f, spec, app_role, app_password, key)
                observer = "observer_" + uuid4().hex
                observer_pass = uuid4().hex
                await f.sql(
                    f"CREATE ROLE {observer} LOGIN NOINHERIT PASSWORD '{observer_pass}'"
                )
                await f.sql(f"GRANT USAGE ON SCHEMA publication_f6 TO {observer}")
                await f.sql(
                    f"GRANT SELECT ON publication_f6.appointment,publication_f6.event,publication_f6.generation_item,publication_f6.caption_attempt,publication_f6.vk_intent TO {observer}"
                )
                write_json(
                    root / "leaf.json",
                    dict(
                        namespace=os.readlink("/proc/self/ns/net"),
                        socket=socket,
                        observer=observer,
                        observer_pass=observer_pass,
                        billing=BILLING_TOKEN,
                        provider=TOKEN,
                        photo=PHOTO,
                        wall=WALL,
                        fault=fault,
                    ),
                    0o644,
                )
                write_json(
                    config / "plan.json",
                    {"control": spec.protected_fields(), "run": []},
                )
                write_json(config / "roles.json", record)
                write_json(config / "admin-prep.json", envelope.payload())

                roles = config / "roles"
                roles.mkdir(mode=0o700)
                if fault.startswith("kill-"):
                    from app.publication_queue.expiry import ROLE

                    expiry_password = uuid4().hex
                    await f.sql(
                        f"CREATE ROLE {ROLE} LOGIN NOINHERIT PASSWORD '{expiry_password}'"
                    )
                    async with f.engine.begin() as conn:
                        raw = await conn.get_raw_connection()
                        await raw.driver_connection.execute(
                            (
                                ROOT / "deploy/catruler-queue/queue-expiry-acl.sql"
                            ).read_text()
                        )
                    expiry_path = roles / "expiry-password"
                    expiry_path.write_text(expiry_password)
                    expiry_path.chmod(0o600)
                    write_json(
                        config / "expiry.json",
                        dict(
                            host=socket,
                            port=5432,
                            database="vk_test",
                            role=ROLE,
                            password_fd="expiry-password",
                            marker=marker,
                        ),
                    )
                for name, data in {
                    "queue-password": worker.url.password.encode(),
                    "app-password": app_password.encode(),
                    "billing-read": BILLING_TOKEN.encode(),
                    "provider": TOKEN.encode(),
                    "community-key": key,
                }.items():
                    path = roles / name
                    path.write_bytes(data)
                    path.chmod(0o600)
                write_json(
                    config / "local.json",
                    dict(
                        legacy_units=["fixture-legacy.service"],
                        legacy_containers=["fixture-legacy"],
                        legacy_user="fixture",
                        legacy_user_units=[],
                        restore_generation=spec.restore_floor,
                        queue_marker=marker,
                    ),
                )
                files = {}
                for folder in (root / "app", root / "tools"):
                    for path in folder.rglob("*.py"):
                        files[path.relative_to(root).as_posix()] = sha256(
                            path.read_bytes()
                        ).hexdigest()
                write_json(
                    config / "bundle.json",
                    dict(source=spec.source, image=spec.image, files=files),
                )

                # Only external host command observations are synthetic. Real
                # check_local, bundle_identity and _provision validate every
                # fixture file, scope and descriptor, then open actual roles.
                def host_observation(argv):
                    if argv == [
                        "/usr/bin/timedatectl",
                        "show",
                        "-p",
                        "NTPSynchronized",
                        "--value",
                    ]:
                        return "yes\n"
                    if argv in (
                        [
                            "/usr/bin/systemctl",
                            "--user",
                            "--machine=fixture@.host",
                            "list-unit-files",
                            "--no-legend",
                            "--no-pager",
                        ],
                        [
                            "/usr/bin/systemctl",
                            "--user",
                            "--machine=fixture@.host",
                            "list-units",
                            "--all",
                            "--plain",
                            "--no-legend",
                            "--no-pager",
                        ],
                    ):
                        return ""
                    if argv == [
                        "/usr/bin/systemctl",
                        "show",
                        "-p",
                        "LoadState",
                        "-p",
                        "ActiveState",
                        "-p",
                        "UnitFileState",
                        "--",
                        "fixture-legacy.service",
                    ]:
                        return "LoadState=masked\nActiveState=inactive\nUnitFileState=masked\n"
                    if argv == [
                        "/usr/bin/docker",
                        "inspect",
                        "--type=container",
                        "-f",
                        "{{.State.Status}} {{.HostConfig.RestartPolicy.Name}}",
                        "--",
                        "fixture-legacy",
                    ]:
                        return "exited no\n"
                    raise AssertionError("unexpected host observation request")

                monkeypatch.setattr(supervisor, "check_output", host_observation)

                # All real process calls run synchronously in parent; independent
                # leaf connections prove committed DB state from the worker.
                def tick():
                    with supervisor._effect_fence() as fence:
                        return supervisor.run_tick(spec, fence=fence)

                await asyncio.sleep(
                    max(0, (spec.prepare_at - datetime.now(UTC)).total_seconds()) + 0.1
                )
                result = tick()
                if fault == "caption-lost-ack":
                    assert result == "prep_unresolved", (
                        result,
                        trace.read_text().splitlines(),
                    )
                    assert trace.read_text().splitlines() == [
                        "billing_get_before_fence",
                        "generation_after_fence",
                    ]
                    assert (
                        await f.sql(
                            "SELECT ordinal,status FROM publication_f6.generation_item ORDER BY ordinal"
                        )
                    ).all() == [
                        (0, "reserved"),
                        (1, "planned"),
                        (2, "planned"),
                        (3, "planned"),
                        (4, "planned"),
                    ]
                    attempts = (
                        await f.sql(
                            """SELECT rank,state,handler_entered,stage,reason,http_status
                            FROM publication_f6.caption_attempt ORDER BY rank"""
                        )
                    ).all()
                    assert attempts == [
                        (0, "unknown", True, "transport", "read_timeout", None),
                        (1, "skipped", False, "pre_wire", "caption_role_missing", None),
                        (2, "skipped", False, "pre_wire", "caption_role_missing", None),
                    ]
                    assert (
                        await f.sql(
                            "SELECT state,prepare_started,dispatch_started,caption IS NULL FROM publication_f6.appointment"
                        )
                    ).one() == ("preparing", True, False, True)
                    assert tick() == "admin_control_halted"
                    assert trace.read_text().splitlines() == [
                        "billing_get_before_fence",
                        "generation_after_fence",
                    ]
                    assert await budget(f) == initial
                    return
                assert result == "ready", (result, trace.read_text().splitlines())
                assert (
                    trace.read_text().splitlines()
                    == ["billing_get_before_fence"] + ["generation_after_fence"] * 5
                )
                assert await budget(f) == initial
                row = (
                    await f.sql(
                        """SELECT state,prepare_started,dispatch_started,caption,
                    cardinality(frame_hashes), (SELECT count(DISTINCT h) FROM unnest(frame_hashes) h)
                    FROM publication_f6.appointment"""
                    )
                ).one()
                assert tuple(row) == ("ready", True, False, "Кот и дебют.", 4, 4)
                assert (
                    await f.sql("SELECT count(*) FROM catruler_admin_prep.consumed_v1")
                ).scalar_one() == 1
                assert (
                    await f.sql(
                        "SELECT rank,state,reason FROM publication_f6.caption_attempt"
                    )
                ).all() == [(0, "winner", "caption_accepted")]
                assert tick() == "standby"
                # Actual due time, never manipulate database clocks or grant windows.
                await asyncio.sleep(
                    max(0, (spec.due - datetime.now(UTC)).total_seconds()) + 0.05
                )
                result = tick()
                transcript = trace.read_text().splitlines()
                if fault.startswith("kill-"):
                    assert result == "child_unresolved", (result, transcript)
                    assert transcript.count("wall.getById") == 1
                    assert transcript.count("wall.post") == 0
                    assert transcript.count("photos.saveWallPhoto") == 0
                    assert transcript.count("generation_after_fence") == 5
                    if fault == "kill-before-upload-wire":
                        assert transcript.count("interrupt_before_upload_wire") == 1
                        assert transcript.count("photos.getWallUploadServer") == 0
                        assert not list((root / "wall-state").iterdir())
                    else:
                        assert transcript.count("accepted_upload_receipt_lost") == 1
                        assert transcript.count("photos.getWallUploadServer") == 1
                        assert transcript.count("upload-1") == 1
                        assert [p.name for p in (root / "wall-state").iterdir()] == [
                            "upload-1.json"
                        ]
                    row = (
                        await f.sql(
                            "SELECT state,dispatch_started,post_id,prep_attempts FROM publication_f6.appointment"
                        )
                    ).one()
                    assert row == ("uploading", False, None, 1)
                    intents = (
                        await f.sql(
                            """SELECT stage,ordinal,outcome,wire_started,finished_at IS NULL
                        FROM publication_f6.vk_intent ORDER BY ordinal,stage"""
                        )
                    ).all()
                    assert intents == [("temp", 1, "unknown", None, True)]
                    assert (
                        await f.sql(
                            "SELECT count(*) FROM catruler_admin_prep.send_admitted_v1"
                        )
                    ).scalar_one() == 1
                    assert not (state / supervisor._INFLIGHT).exists()
                    assert tick() == "admin_control_halted"
                    assert trace.read_text().splitlines() == transcript
                    assert await budget(f) == initial
                    # Actual restarted supervisor may do DB-only expiry
                    # after a genuinely elapsed deadline and quiescent child.
                    await asyncio.sleep(
                        max(0, (spec.deadline - datetime.now(UTC)).total_seconds())
                        + 0.1
                    )
                    assert supervisor.serve() == supervisor._HALT
                    assert (
                        await f.sql(
                            "SELECT state,post_id FROM publication_f6.appointment"
                        )
                    ).one() == ("upload_unknown", None)
                    assert (
                        await f.sql("SELECT result FROM publication_f6.expiry_audit")
                    ).all() == [("upload_unknown",)]
                    assert (
                        await f.sql(
                            "SELECT stage,ordinal,outcome,wire_started,finished_at IS NULL FROM publication_f6.vk_intent"
                        )
                    ).all() == intents
                    assert (
                        await f.sql(
                            "SELECT count(*) FROM catruler_admin_prep.consumed_v1"
                        )
                    ).scalar_one() == 1
                    assert (
                        await f.sql(
                            "SELECT count(*) FROM catruler_admin_prep.send_admitted_v1"
                        )
                    ).scalar_one() == 1
                    assert trace.read_text().splitlines() == transcript
                    assert await budget(f) == initial
                    return
                assert transcript.count("wall.post") == 1
                assert transcript.count("photos.saveWallPhoto") == 4
                expected = {
                    "good": "confirmed",
                    "wrong-wall": "accepted_unverified",
                    "lost-ack": "unknown",
                }[fault]
                assert result == expected, (result, transcript)
                row = (
                    await f.sql("SELECT state,post_id FROM publication_f6.appointment")
                ).one()
                if fault == "good":
                    assert row == ("confirmed", 11)
                    # Fresh supervisor tick with durable send intent reconstructs
                    # local confirmation without any HTTP read, much less POST.
                    assert tick() == "confirmed"
                elif fault == "wrong-wall":
                    assert row == ("accepted", 11)
                    assert tick() == "admin_control_halted"
                else:
                    assert tuple(row) in (("unknown", None), ("intent", None))
                    assert tick() == "admin_control_halted"
                assert (
                    await f.sql(
                        "SELECT count(*) FROM catruler_admin_prep.send_admitted_v1"
                    )
                ).scalar_one() == 1
                assert (
                    await f.sql(
                        "SELECT count(*) FROM publication_f6.vk_intent WHERE stage='wall'"
                    )
                ).scalar_one() == 1
                assert (
                    await f.sql(
                        "SELECT dispatch_started FROM publication_f6.appointment"
                    )
                ).scalar_one() is True
                post = json.loads((root / "wall-state" / "post.json").read_text())
                assert post == dict(
                    owner_id=-7,
                    id=11,
                    text="Кот и дебют.",
                    attachments=[
                        {"type": "photo", "photo": {"owner_id": 42, "id": n}}
                        for n in range(1, 5)
                    ],
                )
                assert transcript.count("wall.getById") == (
                    1 if fault == "lost-ack" else 2
                )
                assert trace.read_text().splitlines() == transcript
                assert await budget(f) == initial
                assert not (state / supervisor._INFLIGHT).exists()
        finally:
            await engine.dispose()

    with tempfile.TemporaryDirectory(
        prefix="catruler-real-admin02-", dir="/run"
    ) as temp:
        asyncio.run(run(Path(temp)))
