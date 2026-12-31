#!/usr/bin/env python3
"""One explicit disposable socket-only PG16.13 test; no production sources/data."""
import hashlib
import importlib
import json
import os
import re
import signal
import stat
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parents[2]
HELPERS = HERE.parent / "admin-prep" / "partial-prewall-fixture"
EXPECTED_INPUTS = {
    HERE
    / "old-schema.sql": "6cfd302a9aba05a37e4137676cc0b807a1dc2bf78c14c871a54e7f68f9970cc7",
    HERE
    / "diagnostic-query.sql": "37803a0cdd2060f4d3167942cc37ec914242b664b19f8b6aeac852c3eb427d01",
    HELPERS
    / "fixture_pg.py": "ca66a7a107e5f42c00e4b3d04796a70efde95fd8a38b97fd5524711122821dcf",
    HELPERS
    / "transaction_frame_v3.py": "a37627591b638e78ef789133dab72d10254e575a68356fc9768f4b8c9ac08532",
    HELPERS
    / "catalog_item_digests.sql": "ef271f80cfd3827b5476fbeb4157a5514aa0250324a10de3012c50614c5bc2f9",
    HELPERS
    / "row_digests.sql": "ef0bd8bc25760ea623187d359499f9b080ef76d5fca01247edc2894000469d18",
    HERE.parent
    / "vk-identity-ledger-v1.sql": "d2674f6444abc747fb74b2e03b9d5859502b5c930cf3c917ac27963a2f1488ac",
    HERE.parent
    / "vk-identity-catalog-v1.sql": "36dd0b1c896e904aa896b7913564645ed386c97d46f37bb3671a3a122855ce97",
}
if os.geteuid() == 0 or not __debug__:
    raise SystemExit("fixture requires unprivileged assertions")
if sys.argv[1:] not in (["--preflight"], ["--run"]):
    raise SystemExit("use exactly --preflight or --run")
for path, digest in EXPECTED_INPUTS.items():
    if (
        not path.is_file()
        or path.is_symlink()
        or hashlib.sha256(path.read_bytes()).hexdigest() != digest
    ):
        raise SystemExit("IDENTITY_FIXTURE_INPUT_HOLD:" + path.name)
if sys.argv[1:] == ["--preflight"]:
    print("IDENTITY_FIXTURE_PREFLIGHT_OK", len(EXPECTED_INPUTS))
    raise SystemExit(0)
mem = Path("/proc/meminfo").read_text()
match = re.search(r"^MemAvailable:\s+(\d+) kB$", mem, re.M)
if not match or int(match.group(1)) < 1572864:
    raise SystemExit("IDENTITY_FIXTURE_MEMORY_HOLD")
sys.path.insert(0, str(HELPERS))
p = importlib.import_module("fixture_pg")
fr = importlib.import_module("transaction_frame_v3")
assert Path(p.__file__).resolve() == (HELPERS / "fixture_pg.py").resolve()
assert Path(fr.__file__).resolve() == (HELPERS / "transaction_frame_v3.py").resolve()
D = HERE
R = HELPERS

P = ("/usr/bin/podman", "--remote=false")
IMG = "sha256:667495ca2ac33180ad3690178da1bf274f481d0c43849d4c1941f0176983bd2e"
ENV = {x: os.environ[x] for x in ("HOME", "XDG_RUNTIME_DIR") if x in os.environ} | {
    "PATH": "/usr/bin:/bin",
    "LANG": "C",
}
p.ENV = ENV

OUT = Path(tempfile.mkdtemp(prefix="catruler-identity-v1-pg-", dir="/dev/shm"))
os.umask(0o077)
SOCK = OUT / "private-pg-socket"
SOCK.mkdir(mode=0o700)
os.chmod(SOCK, 0o777)
PORT = 5432
_sock_initial = SOCK.lstat()
assert (
    stat.S_ISDIR(_sock_initial.st_mode)
    and _sock_initial.st_uid == os.getuid()
    and stat.S_IMODE(_sock_initial.st_mode) == 0o777
    and OUT.lstat().st_uid == os.getuid()
    and stat.S_IMODE(OUT.lstat().st_mode) == 0o700
)
fd = os.open(OUT, p.ODIR)
CID = None
MARKER = "IDENTITY_V1_SYNTHETIC_ONLY"
ROLE = "catruler_queue_worker"
NAME = "catruler-identity-v1-" + OUT.name.rsplit("-", 1)[-1]
LABEL = "io.catruler.identity-v1-fixture=" + OUT.name.rsplit("-", 1)[-1]


def sha(b):
    return hashlib.sha256(b).hexdigest()


def compact(x):
    return (
        json.dumps(
            x, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
        )
        + "\n"
    ).encode()


def raw(*args, inp=None, timeout=20):
    z = subprocess.run(
        [*P, *args], input=inp, capture_output=True, timeout=timeout, env=ENV
    )
    if z.returncode:
        raise RuntimeError("OWNED_PODMAN_COMMAND_FAILED:" + args[0])
    return z.stdout


def verify(cid):
    a = json.loads(raw("inspect", "--type", "container", cid))[0]
    h = a["HostConfig"]
    assert (
        a["Id"] == cid
        and a["Image"] == IMG.removeprefix("sha256:")
        and a["Name"] in (NAME, "/" + NAME)
        and a["Config"]["Labels"][LABEL.split("=")[0]] == LABEL.split("=")[1]
    )
    assert (
        h["NetworkMode"] == "none"
        and h["ReadonlyRootfs"]
        and not h["Privileged"]
        and len(h["Binds"]) == 1
        and h["Binds"][0].split(":")[:2] == [str(SOCK), "/var/run/postgresql"]
        and not h["PortBindings"]
        and set(h.get("Tmpfs") or {}) == {"/var/lib/postgresql/data"}
        and "size=128m" in h["Tmpfs"]["/var/lib/postgresql/data"]
        and sum(
            x["Type"] == "bind"
            and x["Source"] == str(SOCK)
            and x["Destination"] == "/var/run/postgresql"
            and x.get("RW") is True
            for x in a["Mounts"]
        )
        == 1
        and all(
            (
                x["Type"] == "bind"
                and x["Source"] == str(SOCK)
                and x["Destination"] == "/var/run/postgresql"
            )
            or (x["Type"] == "tmpfs" and x["Destination"] == "/var/lib/postgresql/data")
            for x in a["Mounts"]
        )
        and stat.S_ISDIR(SOCK.lstat().st_mode)
        and (SOCK.lstat().st_dev, SOCK.lstat().st_ino)
        == (_sock_initial.st_dev, _sock_initial.st_ino)
        and OUT.lstat().st_uid == os.getuid()
        and stat.S_IMODE(OUT.lstat().st_mode) == 0o700
    )


def start():
    global CID
    assert raw("info", "--format", "{{.Host.Security.Rootless}}").strip() == b"true"
    c = (
        raw(
            "run",
            "--detach",
            "--pull=never",
            "--name",
            NAME,
            "--label",
            LABEL,
            "--network=none",
            "--ipc=private",
            "--restart=no",
            "--log-driver=none",
            "--security-opt=no-new-privileges",
            "--cap-drop=ALL",
            "--pids-limit=64",
            "--memory=768m",
            "--read-only",
            "--user=postgres",
            "--tmpfs",
            "/var/lib/postgresql/data:rw,nosuid,nodev,noexec,size=128m,mode=1777",
            "--volume",
            str(SOCK) + ":/var/run/postgresql:rw,Z,U",
            "--cidfile",
            str(OUT / "cid"),
            "--env=PGDATA=/var/lib/postgresql/data/pbackup",
            "--env=POSTGRES_USER=catruler_pilot",
            "--env=POSTGRES_DB=postgres",
            "--env=POSTGRES_HOST_AUTH_METHOD=trust",
            IMG,
            "-c",
            "listen_addresses=",
            timeout=35,
        )
        .decode()
        .strip()
    )
    assert re.fullmatch("[a-f0-9]{64}", c) and (OUT / "cid").read_text().strip() == c
    CID = c
    verify(c)
    return p.Postgres(P, c, "catruler_pilot", fd, b"", b"", capacity=b"")


def direct(user, sql, cap=524288, timeout=20):
    argv = (
        *P,
        "exec",
        "-i",
        CID,
        "/usr/local/bin/psql",
        "-w",
        "-h",
        p.PGSOCK,
        "-p",
        "5432",
        "-U",
        user,
        "--dbname=catruler_queue",
        "-X",
        "-qAt",
        "-v",
        "ON_ERROR_STOP=1",
        "-v",
        "VERBOSITY=verbose",
    )
    return p.with_stdin(
        argv, "SYNTHETIC_PARTIAL", fd, sql, cap=cap, timeout=timeout, sql_diag=True
    )


def session(user="catruler_pilot", seconds=40):
    argv = (
        *P,
        "exec",
        "-i",
        CID,
        "/usr/local/bin/psql",
        "-w",
        "-h",
        p.PGSOCK,
        "-p",
        "5432",
        "-U",
        user,
        "--dbname=catruler_queue",
        "-X",
        "-qAt",
        "-v",
        "ON_ERROR_STOP=1",
        "-v",
        "VERBOSITY=verbose",
    )
    return fr.Session(argv, ENV, seconds=seconds)


B = b"BEGIN; SET LOCAL search_path=pg_catalog,pg_temp; SET LOCAL TIME ZONE 'UTC'; SET LOCAL jit=off;"
RR = b"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL search_path=pg_catalog,pg_temp; SET LOCAL TIME ZONE 'UTC'; SET LOCAL jit=off;"
CAT = (R / "catalog_item_digests.sql").read_bytes()
ROWS = (R / "row_digests.sql").read_bytes()


def parse(b):
    return [json.loads(x) for x in b.splitlines()]


def capture(sql):
    return parse(direct("catruler_pilot", RR + sql + b"\nROLLBACK;", timeout=30))


def rmap(x):
    return {q["name"]: q for q in x}


def cmap(x):
    return {tuple(q["key"]): q for q in x}


def q(x):
    return x.encode() if type(x) in (str,) else x


def cut(label, user, queries, phase):
    # Test-only one dispatch marker, then real client/host SIGKILL before/after commit.
    # No automatic re-execution. Parent independently reconciles exact state.
    j = OUT / label
    j.mkdir(mode=0o700)
    marker = j / "dispatch"
    f = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    os.write(f, label.encode())
    os.fsync(f)
    os.close(f)
    d = os.open(j, os.O_DIRECTORY | os.O_RDONLY)
    os.fsync(d)
    os.close(d)
    pid = os.fork()
    if pid == 0:
        try:
            if phase == "marker":
                os.kill(os.getpid(), signal.SIGKILL)
            with session(user, seconds=40) as ss:
                for query, expected in queries:
                    assert ss.exchange(query) == expected
                if phase == "pending":
                    os.kill(os.getpid(), signal.SIGKILL)
                assert phase == "lost_ack"
                ss.commit_once()
                os.kill(os.getpid(), signal.SIGKILL)
        except BaseException:
            os._exit(5)
        os._exit(6)
    _, status = os.waitpid(pid, 0)
    assert os.WIFSIGNALED(status) and os.WTERMSIG(status) == signal.SIGKILL, (
        label,
        status,
    )
    # Actual client connection closure proved before comparing durable state.
    for _ in range(40):
        z = direct(
            "catruler_pilot",
            b"SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND backend_type='client backend' AND pid<>pg_backend_pid();",
        )
        if z == b"0\n":
            break
        time.sleep(0.1)
    else:
        raise AssertionError("CUT_CLIENT_NOT_GONE")
    assert list(j.iterdir()) == [marker]
    try:
        os.close(os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
    except FileExistsError:
        pass
    else:
        raise AssertionError("CUT_MARKER_REPLAY_RESERVED")
    print("B17_REAL_SIGKILL_CUT_NO_REPLAY", label, phase, flush=True)


def synthetic_restore_proof(oldcat, oldrows):
    # Actual separate no-network clone, independent role shells + full logical
    # dump/restore comparison. No production backups or roles accessed.
    verify(CID)
    name = NAME + "-restore"
    label = LABEL + "-restore"
    cidpath = OUT / "restore.cid"
    cl = None

    def cv(c):
        a = json.loads(raw("inspect", "--type", "container", c))[0]
        h = a["HostConfig"]
        assert (
            c != CID
            and a["Id"] == c
            and a["Image"] == IMG.removeprefix("sha256:")
            and a["Name"] in (name, "/" + name)
            and a["Config"]["Labels"][label.split("=")[0]] == label.split("=")[1]
            and h["NetworkMode"] == "none"
            and h["ReadonlyRootfs"]
            and not h["Privileged"]
            and not h["Binds"]
            and not h["PortBindings"]
            and all(
                x["Type"] == "tmpfs"
                and x["Destination"]
                in ("/var/lib/postgresql/data", "/var/run/postgresql")
                for x in a["Mounts"]
            )
        )

    try:
        cl = (
            raw(
                "run",
                "--detach",
                "--pull=never",
                "--name",
                name,
                "--label",
                label,
                "--network=none",
                "--ipc=private",
                "--restart=no",
                "--log-driver=none",
                "--security-opt=no-new-privileges",
                "--cap-drop=ALL",
                "--pids-limit=64",
                "--memory=512m",
                "--read-only",
                "--user=postgres",
                "--tmpfs",
                "/var/lib/postgresql/data:rw,nosuid,nodev,noexec,size=128m,mode=1777",
                "--tmpfs",
                "/var/run/postgresql:rw,nosuid,nodev,noexec,size=16m,mode=1777",
                "--cidfile",
                str(cidpath),
                "--env=PGDATA=/var/lib/postgresql/data/pbackup",
                "--env=POSTGRES_USER=catruler_pilot",
                "--env=POSTGRES_DB=postgres",
                "--env=POSTGRES_HOST_AUTH_METHOD=trust",
                IMG,
                "-c",
                "listen_addresses=",
                timeout=35,
            )
            .decode()
            .strip()
        )
        assert re.fullmatch("[a-f0-9]{64}", cl) and cidpath.read_text().strip() == cl
        cv(cl)
        pg = p.Postgres(P, cl, "catruler_pilot", fd, b"", b"", capacity=b"")
        p.final_postmaster(pg, source.identity(b"160013", "postgres")[0])
        role_sql = "".join(
            'CREATE ROLE "'
            + n
            + '" '
            + (
                "LOGIN NOINHERIT"
                if n in ("catruler_queue_admin", "catruler_queue_worker")
                else "NOLOGIN NOINHERIT"
            )
            + " NOSUPERUSER NOREPLICATION NOBYPASSRLS;\n"
            for n in (
                "catruler_queue_admin",
                "catruler_queue_worker",
                "catruler_expiry_owner",
            )
        )
        pg.sql(role_sql.encode(), "postgres", step="SYNTHETIC_CLONE_ROLE_SHELLS")
        with source.snapshot() as (snap, _):
            archive = p.bounded(
                p.dbargs(
                    P,
                    CID,
                    "pg_dump",
                    p.DB,
                    "catruler_pilot",
                    "--format=custom",
                    "--create",
                    "--snapshot=" + snap,
                ),
                "SYNTHETIC_PARTIAL_DUMP",
                timeout=30,
                cap=8388608,
            )
        assert archive.startswith(b"PGDMP")
        cv(cl)
        p.with_stdin(
            p.dbargs(
                P,
                cl,
                "pg_restore",
                "postgres",
                "catruler_pilot",
                "--create",
                "--exit-on-error",
            ),
            "SYNTHETIC_PARTIAL_RESTORE",
            fd,
            archive,
            cap=524288,
            timeout=45,
        )
        aftercat = parse(
            pg.sql(
                RR + CAT + b"\nROLLBACK;",
                step="CLONE_COMPLETE_CATALOG",
                cap=524288,
                timeout=30,
            )
        )
        afterrows = parse(
            pg.sql(
                RR + ROWS + b"\nROLLBACK;",
                step="CLONE_COMPLETE_ROWS",
                cap=524288,
                timeout=30,
            )
        )
        assert aftercat == oldcat and afterrows == oldrows
        roles = q(
            "SELECT jsonb_agg(jsonb_build_array(rolname,rolsuper,rolinherit,rolcreaterole,rolcreatedb,rolcanlogin,rolreplication,rolbypassrls) ORDER BY rolname)::text FROM pg_roles WHERE rolname IN ('catruler_pilot','catruler_queue_admin','catruler_queue_worker','catruler_expiry_owner','catruler_expiry_caption_owner','catruler_queue_expiry');"
        )
        assert (
            direct("catruler_pilot", roles)
            == pg.sql(roles, step="CLONE_ROLE_ATTRIBUTES")
            and direct(
                "catruler_pilot",
                b"SELECT count(*) FROM pg_auth_members WHERE roleid IN (SELECT oid FROM pg_roles WHERE rolname LIKE 'catruler_%') OR member IN (SELECT oid FROM pg_roles WHERE rolname LIKE 'catruler_%');",
            )
            == pg.sql(
                b"SELECT count(*) FROM pg_auth_members WHERE roleid IN (SELECT oid FROM pg_roles WHERE rolname LIKE 'catruler_%') OR member IN (SELECT oid FROM pg_roles WHERE rolname LIKE 'catruler_%');",
                step="CLONE_ROLE_MEMBERSHIP",
            )
            == b"0\n"
        )
        assert capture(CAT) == oldcat and capture(ROWS) == oldrows
        print(
            "B13_REAL_SYNTHETIC_DUMP_RESTORE_ALL_CATALOG_ROWS_SEQUENCE_ROLES_MATCH",
            len(archive),
            sha(archive),
            flush=True,
        )
    finally:
        if cl:
            cv(cl)
            raw("rm", "--force", cl)
            assert not raw("ps", "-aq", "--filter", "id=" + cl).strip()
            print("OWNED_PARTIAL_RESTORE_REMOVED", flush=True)


# Synthetic only, loaded by reviewed owned PG fixture.
def u(x):
    return str(uuid5(NAMESPACE_URL, "synthetic-vk-identity-" + x))


def sqlstr(x):
    return "'" + str(x).replace("'", "''") + "'"


ADMIN = "catruler_queue_admin"
WORKER = "catruler_queue_worker"
EXPIRY = "catruler_expiry_owner"


def as_admin(x):
    return direct(ADMIN, x.encode() if isinstance(x, str) else x, timeout=30)


def as_worker(x):
    return direct(WORKER, x.encode() if isinstance(x, str) else x, timeout=30)


def deny(user, x, code):
    assert user in (ADMIN, WORKER, "catruler_identity_stranger") and re.fullmatch(
        "[a-f0-9]{64}", CID
    )
    verify(CID)
    argv = (
        *P,
        "exec",
        "-i",
        CID,
        "/usr/local/bin/psql",
        "-w",
        "-h",
        p.PGSOCK,
        "-p",
        "5432",
        "-U",
        user,
        "--dbname=catruler_queue",
        "-X",
        "-qAt",
        "-v",
        "ON_ERROR_STOP=1",
        "-v",
        "VERBOSITY=verbose",
    )
    z = subprocess.run(argv, input=x.encode(), capture_output=True, env=ENV, timeout=20)
    assert z.returncode != 0 and (code + ":").encode() in z.stderr, (
        code,
        z.returncode,
        z.stderr[-500:],
    )
    return True


def roster(name, due, group, new):
    a = sqlstr(name)
    t = sqlstr(due) + "::timestamptz"
    o = sqlstr(u(name + "occ"))
    plan = sqlstr("a" * 64)
    s = f"""BEGIN;
      INSERT INTO publication_f6.target(name,epoch,bridge_fixture,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES({a},1,false,true,true,true,'identity-fixture','free-synthetic',{group});
      INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES({a},{t},{t},{t}+interval '20 minutes');
      INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled) VALUES({a},{t},{plan},true);
      INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence) VALUES({a},{t},{t},{t}+interval '20 minutes',{plan},1,{o});
    """
    if new:
        s += f"INSERT INTO publication_f6.vk_identity_policy VALUES({a},{t},{plan},{o},1,'{'b'*40}','{'c'*40}','sha256:{'d'*64}');"
    as_admin(s + "COMMIT;")


def accepted(name, due, group, post, lease_seconds=1200, incomplete=False):
    a = sqlstr(name)
    t = sqlstr(due) + "::timestamptz"
    owner = sqlstr(u(name + "owner"))
    attempt = sqlstr(u(name + "attempt"))
    h = hashlib.sha256(b"synthetic caption").hexdigest()
    frames = [bytes([i]) for i in range(1, 5)]
    f = "ARRAY[" + ",".join(f"decode('{x.hex()}','hex')" for x in frames) + "]"
    hashes = "ARRAY[" + ",".join(sqlstr(sha(x)) for x in frames) + "]"
    s = f"""BEGIN; SET LOCAL search_path=pg_catalog,pg_temp;
    UPDATE publication_f6.appointment SET state='uploading',owner={owner},epoch=1,lease_until={t}+interval '{lease_seconds} seconds',caption='synthetic caption',frames={f},frame_hashes={hashes},prepare_started=true,wall_group_id={group}
    WHERE (target,due)=({a},{t});
    INSERT INTO publication_f6.vk_run VALUES({a},{t},{attempt},{t}+interval '{lease_seconds} seconds',{owner},1,{group},'{h}');
    """
    for i, b in enumerate(frames, 1):
        s += f"INSERT INTO publication_f6.vk_item(target,due,ordinal,frame_hash) VALUES({a},{t},{i},'{sha(b)}');"
        if incomplete and i == 4:
            continue
        s += f"""INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch) VALUES({a},{t},'save',{i},1,{attempt},{owner},1);
      UPDATE publication_f6.vk_intent SET finished_at=clock_timestamp(),outcome='ok',wire_started=true WHERE (target,due,stage,ordinal,seq)=({a},{t},'save',{i},1);
      UPDATE publication_f6.vk_item SET saved=true,photo_owner=-{group},photo_id={100+i},requires_access_key=false WHERE (target,due,ordinal)=({a},{t},{i});
      """
    s += f"""INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch) VALUES({a},{t},'wall',0,1,{attempt},{owner},1);
    UPDATE publication_f6.vk_intent SET finished_at=clock_timestamp(),outcome='ok',wire_started=true,post_id={post} WHERE (target,due,stage)=({a},{t},'wall');
    UPDATE publication_f6.appointment SET state='accepted',dispatch_started=true,post_id={post},accepted_at=(SELECT finished_at FROM publication_f6.vk_intent WHERE (target,due,stage)=({a},{t},'wall')) WHERE (target,due)=({a},{t});
    INSERT INTO publication_f6.event(target,due,at,kind) SELECT target,due,accepted_at,'accepted' FROM publication_f6.appointment WHERE (target,due)=({a},{t});
    COMMIT;"""
    as_admin(s)


read_times = {}


def call(name, due, group, post, invocation, kind="positive", variant=None):
    a = sqlstr(name)
    t = sqlstr(due) + "::timestamptz"
    v = sqlstr(invocation) + "::uuid"
    refs = [x for i in range(1, 5) for x in [-group, 100 + i]]
    digest = sha(b"".join(struct.pack(">q", x) for x in refs))
    obs = refs[:] if kind == "positive" else None
    content = "exact_ref_match" if kind == "positive" else "unverified"
    reason = "exact_refs" if kind == "positive" else "unverified_read"
    if variant == "remap":
        obs = [x for i in range(1, 5) for x in [-group - 5, 200 + i]]
        content = "unverified"
        reason = "refs_differ"
    if variant == "duplicate":
        obs = refs[:2] * 4
    if variant == "zero":
        obs[0] = 0
    arg = {
        "owner": "a.owner",
        "occurrence": "p.occurrence",
        "source_tree": "p.source_tree",
        "digest": f"decode('{digest}','hex')",
        "bits": "15" if kind == "positive" else "0",
        "provider": (
            "floor(extract(epoch FROM w.reserved_at))::bigint"
            if kind == "positive"
            else "NULL::bigint"
        ),
        "read_start": "a.accepted_at",
        "read_finish": "clock_timestamp()",
        "elapsed": "round(extract(epoch FROM clock_timestamp()-a.accepted_at)*1000)::integer",
    }
    if variant == "wrong_occ":
        arg["occurrence"] = sqlstr(u("foreignocc")) + "::uuid"
    if variant == "wrong_tree":
        arg["source_tree"] = sqlstr("e" * 40)
    if variant == "wrong_digest":
        arg["digest"] = "decode('" + "0" * 64 + "','hex')"
    if variant == "wrong_bits":
        arg["bits"] = "14"
    if variant == "bad_date":
        arg["provider"] = "floor(extract(epoch FROM w.reserved_at))::bigint-5"
    # Timestamp expressions are captured once, separate from read simulation; no external call.
    if variant == "stale":
        arg["read_finish"] = "a.accepted_at-interval '1 second'"
    payload = (
        "NULL::bigint[]"
        if obs is None
        else "ARRAY[" + ",".join(map(str, obs)) + "]::bigint[]"
    )
    # Bind fixed synthetic read time once, for exact invocation reconciliation.
    if invocation not in read_times:
        read_times[invocation] = (
            as_admin("SELECT clock_timestamp()::text;").decode().strip()
        )
    read_time = sqlstr(read_times[invocation]) + "::timestamptz"
    if variant != "stale":
        arg["read_start"] = read_time
        arg["read_finish"] = read_time
    return f"""SELECT publication_f6.record_vk_identity_v1({a},{t},{v},r.attempt,{arg['owner']},a.epoch,{group}::bigint,{post}::bigint,p.plan_hash,{arg['occurrence']},p.policy_version,p.source_sha,{arg['source_tree']},p.installed_oci,{arg['digest']},{payload},'{('confirmed' if kind=='positive' else 'unverified')}','{content}','{reason}',w.reserved_at,a.accepted_at,w.finished_at,{arg['read_start']},{arg['read_finish']},0,{arg['provider']},{arg['bits']}::smallint,r.caption_hash)
    FROM publication_f6.appointment a JOIN publication_f6.vk_run r USING(target,due) JOIN publication_f6.vk_intent w USING(target,due) JOIN publication_f6.vk_identity_policy p USING(target,due)
    WHERE (a.target,a.due)=({sqlstr(name)},{t}) AND w.stage='wall';"""


def reserve(name, due, group, post, invocation, variant=None, boolean=False):
    a = sqlstr(name)
    t = sqlstr(due) + "::timestamptz"
    v = sqlstr(invocation) + "::uuid"
    args = {
        "attempt": "r.attempt",
        "owner": "r.owner",
        "epoch": "r.epoch",
        "group": str(group) + "::bigint",
        "post": str(post) + "::bigint",
        "plan": "p.plan_hash",
        "occurrence": "p.occurrence",
        "version": "p.policy_version",
        "source": "p.source_sha",
        "tree": "p.source_tree",
        "oci": "p.installed_oci",
    }
    wrong = {
        "wrong_attempt": ("attempt", sqlstr(u("foreign-attempt")) + "::uuid"),
        "wrong_owner": ("owner", sqlstr(u("foreign-owner")) + "::uuid"),
        "wrong_epoch": ("epoch", "2"),
        "wrong_group": ("group", "999::bigint"),
        "wrong_post": ("post", "999::bigint"),
        "wrong_plan": ("plan", sqlstr("e" * 64)),
        "wrong_occ": ("occurrence", sqlstr(u("foreignocc")) + "::uuid"),
        "wrong_policy": ("version", "2::smallint"),
        "wrong_source": ("source", sqlstr("e" * 40)),
        "wrong_tree": ("tree", sqlstr("e" * 40)),
        "wrong_oci": ("oci", sqlstr("sha256:" + "e" * 64)),
    }
    if variant in wrong:
        k, val = wrong[variant]
        args[k] = val
    return (
        f"SELECT publication_f6.reserve_vk_identity_read_v1({a},{t},{v},{','.join(args.values())})"
        + (" IS NOT NULL" if boolean else "")
        + f" FROM publication_f6.vk_run r JOIN publication_f6.vk_identity_policy p USING(target,due) WHERE (r.target,r.due)=({a},{t});"
    )


def unknown(name, due, invocation):
    return f"SELECT publication_f6.finish_vk_identity_read_unknown_v1({sqlstr(name)},{sqlstr(due)}::timestamptz,{sqlstr(invocation)}::uuid);"


def lifecycle(name):
    value = (
        as_admin(
            f"SELECT coalesce(string_agg(phase||':'||status,',' ORDER BY phase),'') FROM publication_f6.vk_identity_read_lifecycle WHERE target={sqlstr(name)};"
        )
        .decode()
        .strip()
    )
    return value


source = None
try:
    source = start()
    p.final_postmaster(source, "0" * 18)
    source.sql(
        b"CREATE ROLE catruler_queue_admin LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE catruler_queue_worker LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE catruler_expiry_owner NOLOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE DATABASE catruler_queue OWNER catruler_queue_admin;",
        "postgres",
        step="IDENTITY_DB",
    )
    as_admin((D / "old-schema.sql").read_bytes())
    direct(
        "catruler_pilot",
        b"ALTER TABLE publication_f6.expiry_scope OWNER TO catruler_expiry_owner; GRANT USAGE ON SCHEMA publication_f6 TO catruler_expiry_owner,catruler_queue_worker; GRANT SELECT,INSERT ON publication_f6.expiry_scope TO catruler_queue_admin; GRANT SELECT,UPDATE ON publication_f6.appointment TO catruler_queue_worker; GRANT SELECT ON publication_f6.vk_run,publication_f6.vk_intent TO catruler_queue_worker; GRANT INSERT ON publication_f6.event,publication_f6.vk_verify_observation TO catruler_queue_worker; GRANT USAGE ON SEQUENCE publication_f6.event_seq_seq TO catruler_queue_worker;",
    )
    assert (
        as_admin(
            "SELECT has_table_privilege(current_user,'publication_f6.expiry_scope','SELECT'),has_table_privilege(current_user,'publication_f6.expiry_scope','INSERT'),has_table_privilege(current_user,'publication_f6.expiry_scope','UPDATE'),has_table_privilege(current_user,'publication_f6.expiry_scope','REFERENCES');"
        ).strip()
        == b"t|t|f|f"
    )
    as_admin("INSERT INTO publication_f6.free_policy VALUES('identity-fixture',99);")
    due = (
        as_admin("SELECT (clock_timestamp()+interval '10 seconds')::text;")
        .decode()
        .strip()
    )
    roster("legacy", due, 101, False)
    before = rmap(capture(ROWS))
    oldcat = cmap(capture(CAT))
    diag = (D / "diagnostic-query.sql").read_bytes()
    assert (
        as_admin(b"SET search_path=pg_catalog;" + diag).strip()
        == b"9b8aaff2e73bcf032e9c9f4302500a14e26fc6bb75df6c183a317287eed0d4cf"
    )
    as_admin((SOURCE / "deploy/catruler-queue/vk-identity-ledger-v1.sql").read_bytes())
    after = rmap(capture(ROWS))
    newcat = cmap(capture(CAT))
    assert {k: after[k] for k in before} == before
    assert set(after) - set(before) == {
        "publication_f6.vk_identity_policy",
        "publication_f6.vk_identity_observation",
        "publication_f6.vk_identity_read_lifecycle",
    }
    assert all(after[k]["rows"] == 0 for k in set(after) - set(before))
    assert all(newcat.get(k) == v for k, v in oldcat.items())
    print("MIGRATION_OLD_ROWS_CATALOG_SEQ_SAME", len(oldcat), len(newcat), flush=True)
    actual_diag = as_admin(b"SET search_path=pg_catalog;" + diag).strip().decode()
    actual_identity = (
        as_admin(
            b"SET search_path=pg_catalog;"
            + (SOURCE / "deploy/catruler-queue/vk-identity-catalog-v1.sql").read_bytes()
        )
        .strip()
        .decode()
    )
    assert (
        actual_diag
        == "4e2c471a7b6fceb6bd1b320dbb756bdec691f5a8b8a1ad75fb8cb9cdc403dbdd"
    )
    assert (
        actual_identity
        == "9962c8f17fc8f8fec54b58b15b3a26415ed9cb76d623e127cc29085e9a136a78"
    )
    print("DIAGNOSTIC_NEW", actual_diag, flush=True)
    print("IDENTITY_NEW", actual_identity, flush=True)
    t = sqlstr(due) + "::timestamptz"
    assert deny(
        ADMIN,
        f"INSERT INTO publication_f6.vk_identity_policy VALUES('legacy',{t},'{ 'a'*64}','{u('legacyocc')}',1,'{'b'*40}','{'c'*40}','sha256:{'d'*64}');",
        "23514",
    )
    legacy_due = due
    legacy_t = t
    due = (
        as_admin("SELECT (clock_timestamp()+interval '12 seconds')::text;")
        .decode()
        .strip()
    )
    t = sqlstr(due) + "::timestamptz"
    slots = [
        ("exact", 102),
        ("remap", 103),
        ("negative", 104),
        ("recordcut", 105),
        ("recordlost", 106),
        ("startcut", 107),
        ("startlost", 108),
        ("unknown", 109),
        ("race", 110),
        ("expiredlease", 111),
        ("badrefs", 112),
        ("capboundary", 113),
    ]
    for name, g in slots:
        roster(name, due, g, True)
    delay = as_admin(
        f"SELECT greatest(0,extract(epoch FROM {t}-clock_timestamp()));"
    ).strip()
    time.sleep(float(delay) + 0.1)
    accepted("legacy", legacy_due, 101, 801)
    for name, g in slots:
        accepted(
            name,
            due,
            g,
            700 + g,
            lease_seconds=-1 if name == "expiredlease" else 1200,
            incomplete=name == "badrefs",
        )
    assert (
        as_worker("SELECT count(*) FROM publication_f6.vk_identity_policy;").strip()
        == b"12"
    )
    for table in ("vk_identity_observation", "vk_identity_read_lifecycle"):
        assert deny(WORKER, f"SELECT count(*) FROM publication_f6.{table};", "42501")
        assert deny(
            WORKER, f"INSERT INTO publication_f6.{table} DEFAULT VALUES;", "42501"
        )
        assert deny(WORKER, f"UPDATE publication_f6.{table} SET epoch=1;", "42501")
        assert deny(WORKER, f"DELETE FROM publication_f6.{table};", "42501")
        assert deny(WORKER, f"TRUNCATE publication_f6.{table};", "42501")
        assert deny(
            ADMIN, f"INSERT INTO publication_f6.{table} DEFAULT VALUES;", "42501"
        )
    assert deny(
        ADMIN, "UPDATE publication_f6.vk_identity_policy SET policy_version=1;", "23514"
    )
    assert deny(
        WORKER,
        "UPDATE publication_f6.appointment SET state='confirmed' WHERE target='exact';",
        "23514",
    )
    assert deny(
        WORKER,
        f"INSERT INTO publication_f6.event(target,due,at,kind) VALUES('exact',{t},clock_timestamp(),'confirmed');",
        "23514",
    )
    badv3 = "decode('03'||repeat('00',44)||'01'||repeat('00',65),'hex')"
    assert deny(
        WORKER,
        f"INSERT INTO publication_f6.vk_verify_observation(target,due,slot,invocation,attempt,owner,epoch,known_post,at,diagnostic_v3) SELECT target,due,1,'{u('v3')}',attempt,owner,epoch,802,clock_timestamp(),{badv3} FROM publication_f6.vk_run WHERE target='exact';",
        "23514",
    )
    print("ROLE_NO_FORGE_NO_UPGRADE", flush=True)
    i = u("exact-read")
    assert deny(WORKER, call("exact", due, 102, 802, i), "23514")
    variants = (
        "wrong_attempt",
        "wrong_owner",
        "wrong_epoch",
        "wrong_group",
        "wrong_post",
        "wrong_plan",
        "wrong_occ",
        "wrong_policy",
        "wrong_source",
        "wrong_tree",
        "wrong_oci",
    )
    for variant in variants:
        assert deny(WORKER, reserve("exact", due, 102, 802, i, variant), "23514")
    assert lifecycle("exact") == ""
    # Existing immutable run vs appointment lease drift and exact expired lease.
    as_admin(
        "UPDATE publication_f6.appointment SET lease_until=lease_until+interval '1 second' WHERE target='exact';"
    )
    assert deny(WORKER, reserve("exact", due, 102, 802, i), "23514")
    as_admin(
        "UPDATE publication_f6.appointment SET lease_until=lease_until-interval '1 second' WHERE target='exact';"
    )
    as_admin(
        "UPDATE publication_f6.appointment SET deadline=deadline+interval '1 second' WHERE target='exact';"
    )
    assert deny(WORKER, reserve("exact", due, 102, 802, i), "23514")
    as_admin(
        "UPDATE publication_f6.appointment SET deadline=deadline-interval '1 second' WHERE target='exact';"
    )
    assert deny(
        WORKER, reserve("expiredlease", due, 111, 811, u("expired-read")), "23514"
    )
    assert (
        as_worker(
            f"SELECT publication_f6.vk_identity_read_available_v1('expiredlease',{t},'{u('expired-read')}');"
        ).strip()
        == b"f"
    )
    assert deny(
        WORKER, reserve("badrefs", due, 112, 812, u("invalid-refs-read")), "23514"
    )
    assert lifecycle("badrefs") == ""
    # The joint cap is defence-in-depth: normal new policy forbids legacy V3
    # rows. Create the impossible mixed cohort only inside one rollback-only
    # synthetic DBA transaction, re-enable exact trigger before worker attempt.
    cap_before = capture(ROWS)
    cap_cat = capture(CAT)
    cap_sql = "BEGIN; ALTER TABLE publication_f6.vk_verify_observation DISABLE TRIGGER vk_identity_legacy_guard;"
    for n in range(1, 9):
        cap_sql += f"INSERT INTO publication_f6.vk_verify_observation(target,due,slot,invocation,attempt,owner,epoch,known_post,at,diagnostic_v3) SELECT target,due,{n},'{u('cap-old-'+str(n))}',attempt,owner,epoch,813,clock_timestamp(),{badv3} FROM publication_f6.vk_run WHERE target='capboundary';"
    cap_sql += "ALTER TABLE publication_f6.vk_verify_observation ENABLE TRIGGER vk_identity_legacy_guard; SET SESSION AUTHORIZATION catruler_queue_worker;"
    cap_sql += reserve("capboundary", due, 113, 813, u("cap-boundary-read"))
    verify(CID)
    z = subprocess.run(
        p.psql_args(P, CID, p.DB, "catruler_pilot"),
        input=cap_sql.encode(),
        capture_output=True,
        env=ENV,
        timeout=20,
    )
    assert (
        z.returncode != 0
        and b"23514:" in z.stderr
        and b"VK identity joint observation cap" in z.stderr
    )
    assert (
        capture(ROWS) == cap_before
        and capture(CAT) == cap_cat
        and lifecycle("capboundary") == ""
    )
    # One deliberately granted synthetic role tests internal role guard, then exact grants removed.
    signature = "publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text)"
    direct(
        "catruler_pilot",
        f"CREATE ROLE catruler_identity_stranger LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; GRANT USAGE ON SCHEMA publication_f6 TO catruler_identity_stranger; GRANT EXECUTE ON FUNCTION {signature} TO catruler_identity_stranger;".encode(),
    )
    stranger_call = f"SELECT publication_f6.reserve_vk_identity_read_v1('exact',{t},'{i}'::uuid,'{u('exactattempt')}'::uuid,'{u('exactowner')}'::uuid,1,102::bigint,802::bigint,'{'a'*64}','{u('exactocc')}'::uuid,1::smallint,'{'b'*40}','{'c'*40}','sha256:{'d'*64}');"
    assert deny("catruler_identity_stranger", stranger_call, "42501")
    direct(
        "catruler_pilot",
        f"REVOKE EXECUTE ON FUNCTION {signature} FROM catruler_identity_stranger; REVOKE USAGE ON SCHEMA publication_f6 FROM catruler_identity_stranger; DROP ROLE catruler_identity_stranger;".encode(),
    )
    assert deny(ADMIN, reserve("exact", due, 102, 802, i), "42501")
    assert (
        as_worker(
            f"SELECT publication_f6.vk_identity_read_available_v1('exact',{t},'{i}');"
        ).strip()
        == b"t"
    )
    assert as_worker(reserve("exact", due, 102, 802, i, boolean=True)).strip() == b"t"
    read_times.pop(i, None)
    assert lifecycle("exact") == "START:started"
    assert deny(WORKER, reserve("exact", due, 102, 802, i), "23514")
    assert deny(WORKER, reserve("exact", due, 102, 802, u("other-read")), "23514")
    assert (
        as_worker(
            f"SELECT publication_f6.vk_identity_read_available_v1('exact',{t},'{u('other-read')}');"
        ).strip()
        == b"f"
    )
    for variant in (
        "wrong_occ",
        "wrong_tree",
        "wrong_digest",
        "wrong_bits",
        "duplicate",
        "zero",
        "bad_date",
        "stale",
    ):
        assert deny(WORKER, call("exact", due, 102, 802, i, variant=variant), "23514")
    assert (
        as_admin("SELECT count(*) FROM publication_f6.vk_identity_observation;").strip()
        == b"0"
    )
    read_times.pop(i, None)
    positive = call("exact", due, 102, 802, i)
    assert as_worker(positive).strip() == b"confirmed"
    assert as_worker(positive).strip() == b"already_recorded"
    assert lifecycle("exact") == "START:started,TERMINAL:recorded_confirmed"
    assert deny(WORKER, unknown("exact", due, i), "23514")
    assert deny(WORKER, call("exact", due, 102, 802, i, variant="remap"), "23514")
    i = u("remap-read")
    assert as_worker(reserve("remap", due, 103, 803, i, boolean=True)).strip() == b"t"
    assert (
        as_worker(call("remap", due, 103, 803, i, variant="remap")).strip()
        == b"confirmed"
    )
    assert lifecycle("remap") == "START:started,TERMINAL:recorded_confirmed"
    assert (
        as_worker(
            "SELECT string_agg(content_status,',' ORDER BY target) FROM publication_f6.vk_identity_confirmed;"
        ).strip()
        == b"exact_ref_match,unverified"
    )
    assert (
        as_admin(
            "SELECT count(*) FROM publication_f6.vk_identity_promotion_observed WHERE proof_lifecycle='historical_observed' AND NOT currently_verified AND NOT promotion_eligible;"
        ).strip()
        == b"2"
    )
    i = u("negative-read")
    assert (
        as_worker(reserve("negative", due, 104, 804, i, boolean=True)).strip() == b"t"
    )
    assert (
        as_worker(call("negative", due, 104, 804, i, kind="negative")).strip()
        == b"recorded"
    )
    assert lifecycle("negative") == "START:started,TERMINAL:recorded_unverified"
    assert deny(
        WORKER, reserve("negative", due, 104, 804, u("negative-other")), "23514"
    )
    assert deny(WORKER, unknown("negative", due, i), "23514")
    assert (
        as_admin(
            "SELECT state FROM publication_f6.appointment WHERE target='negative';"
        ).strip()
        == b"accepted"
    )
    i = u("unknown-read")
    assert as_worker(reserve("unknown", due, 109, 809, i, boolean=True)).strip() == b"t"
    assert deny(WORKER, unknown("unknown", due, u("foreign-unknown")), "23514")
    assert as_worker(unknown("unknown", due, i)).strip() == b"t"
    assert as_worker(unknown("unknown", due, i)).strip() == b"t"
    assert lifecycle("unknown") == "START:started,TERMINAL:unverified_no_receipt"
    assert deny(WORKER, call("unknown", due, 109, 809, i), "23514")
    assert deny(WORKER, reserve("unknown", due, 109, 809, u("unknown-other")), "23514")
    print("START_ONE_PER_OCCURRENCE_EXACT_TYPED_TERMINALS_AND_NEGATIVES", flush=True)
    # Two distinct UUIDs contend while genuine authenticated reserve transaction is held.
    i = u("race-read")
    with session(WORKER) as s:
        assert s.exchange(b"BEGIN;") == b""
        assert (
            s.exchange(reserve("race", due, 110, 810, i, boolean=True).encode())
            == b"t\n"
        )
        assert deny(WORKER, reserve("race", due, 110, 810, u("race-other")), "23514")
        s.commit_once()
    assert lifecycle("race") == "START:started"
    with session(WORKER) as s:
        assert s.exchange(b"BEGIN;") == b""
        assert s.exchange(unknown("race", due, i).encode()) == b"t\n"
        assert deny(WORKER, call("race", due, 110, 810, i), "23514")
        s.commit_once()
    assert lifecycle("race") == "START:started,TERMINAL:unverified_no_receipt"
    print("CONCURRENT_START_AND_UNKNOWN_RECORD_SERIALIZE", flush=True)
    # START cuts: no wire or second reservation after uncertain dispatch.
    for name, g, phase in [
        ("startcut", 107, "pending"),
        ("startlost", 108, "lost_ack"),
    ]:
        i = u(name + "-read")
        statement = reserve(name, due, g, 700 + g, i, boolean=True)
        cut(
            "identity-" + name,
            WORKER,
            [(b"BEGIN;", b""), (statement.encode(), b"t\n")],
            phase,
        )
        assert lifecycle(name) == ("" if phase == "pending" else "START:started")
        assert (
            as_admin(
                f"SELECT count(*) FROM publication_f6.vk_identity_observation WHERE target='{name}';"
            ).strip()
            == b"0"
        )
        if phase == "lost_ack":
            assert deny(
                WORKER, reserve(name, due, g, 700 + g, u(name + "-other")), "23514"
            )
    # Recorder cuts: distinct STARTs; no replay after unknown terminal outcome.
    for name, g, phase in [
        ("recordcut", 105, "pending"),
        ("recordlost", 106, "lost_ack"),
    ]:
        i = u(name + "-read")
        assert (
            as_worker(reserve(name, due, g, 700 + g, i, boolean=True)).strip() == b"t"
        )
        statement = call(name, due, g, 700 + g, i)
        cut(
            "identity-" + name,
            WORKER,
            [(b"BEGIN;", b""), (statement.encode(), b"confirmed\n")],
            phase,
        )
        expect = "accepted|0|0" if phase == "pending" else "confirmed|1|1"
        assert (
            as_admin(
                f"SELECT state,(SELECT count(*) FROM publication_f6.vk_identity_observation WHERE target='{name}'),(SELECT count(*) FROM publication_f6.event WHERE target='{name}' AND kind='confirmed') FROM publication_f6.appointment WHERE target='{name}';"
            ).strip()
            == expect.encode()
        )
        assert lifecycle(name) == (
            "START:started"
            if phase == "pending"
            else "START:started,TERMINAL:recorded_confirmed"
        )
        assert deny(WORKER, reserve(name, due, g, 700 + g, u(name + "-other")), "23514")
    as_worker(
        "UPDATE publication_f6.appointment SET state='confirmed' WHERE target='legacy';"
    )
    as_worker(
        f"INSERT INTO publication_f6.event(target,due,at,kind,diagnostic_v3) VALUES('legacy',{legacy_t},clock_timestamp(),'confirmed',{badv3});"
    )
    assert (
        as_admin(
            "SELECT count(*) FROM publication_f6.vk_identity_read_lifecycle WHERE target='legacy';"
        ).strip()
        == b"0"
    )
    assert (
        as_admin(
            "SELECT count(*) FROM publication_f6.vk_identity_observation WHERE target='legacy';"
        ).strip()
        == b"0"
    )
    assert (
        as_worker(
            "SELECT count(*) FROM publication_f6.vk_identity_confirmed WHERE target='legacy';"
        ).strip()
        == b"0"
    )
    print("LIFECYCLE_REAL_SIGKILL_RECONCILE_LEGACY_V3_PASS", flush=True)
    synthetic_restore_proof(capture(CAT), capture(ROWS))
    print("IDENTITY_RESTORE_ALL_ROWS_CATALOG_ROLES_SEQ_PASS", flush=True)
finally:
    if CID:
        verify(CID)
        raw("rm", "--force", CID)
        assert not raw("ps", "-aq", "--filter", "id=" + CID).strip()
        print("OWNED_PARTIAL_FIXTURE_REMOVED", flush=True)
    for name in (
        "identity-startcut",
        "identity-startlost",
        "identity-recordcut",
        "identity-recordlost",
    ):
        d = OUT / name
        if d.exists():
            assert list(d.iterdir()) == [d / "dispatch"]
            (d / "dispatch").unlink()
            d.rmdir()
    os.close(fd)
    if SOCK.exists():
        assert not any(SOCK.iterdir()), "OWNED_SOCKET_NOT_EMPTY"
        SOCK.rmdir()
    if (OUT / "cid").exists():
        (OUT / "cid").unlink()
    # Some earlier exact harness temp files may remain; delete only known empty fixture directory.
    if not any(OUT.iterdir()):
        OUT.rmdir()
