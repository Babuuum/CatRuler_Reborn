#!/usr/bin/env python3
"""One explicit owned socket-only PG16.13 retention fixture, no real data or external network."""
import asyncio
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
    SOURCE
    / "app/publication_queue/repository.py": "b34a9ef3dafdd6eaaabed9286b05480ce5d2b68bc80104174a9b91e271fb3df9",
    SOURCE
    / "app/publication_queue/vk_queue.py": "65900b09e842abb885d92ba08b0dd6aa1218479a90612538b5d07d27a5a639bf",
    HERE.parent
    / "photo-retention-catalog-v1.sql": "0a7b8555aad09ea4d506335c52197df092beca61a29864395de47feff5f710fd",
    SOURCE
    / "app/publication_queue/schema.sql": "eb8218a7053d1a31c50ccb0ecf00b18a9b4ce0e06e3da9653b7bb4b981855475",
    SOURCE
    / "tools/catruler_photo_retention.py": "6d643c026257c1c5a0c59f404a028ca08185551eef40b1d307520503d7070a93",
    HERE
    / "runner_actual_owned.py": "edd20032f4bea809f380cf81b663603d1c21137a25c6a8403a568443361d49a0",
    HERE.parent
    / "photo-retention-v1.sql": "01e793acdfe230ee5f345613ef571cfdf3c6a8037889cb60a926b49159e7bb0a",
    HERE.parent
    / "photo-retention-admin-compat-v1.sql": "2f41f5e3fbdffef35ba7341e8afcd3c757e09a9afcf246a5c4cf12df43255030",
    HERE.parent
    / "admin-prep/v1.sql": "956a42c8395d6618fd8a6a6dc02c952f8acb890d0558e484c93d3dff5a26b98b",
    HERE.parent
    / "admin-prep/v1-acl.sql": "67e3cf2ab1458bed4ca5b2478d6b9b93ce475a816b2b49a1fc7bbc6ae240e1c8",
    HERE.parent
    / "photo-retention-acl-v1.sql": "b1ce0e0ddf654e795b664d605dae6c2a4f4f2f4387cc8c9c79803b22de21f3ea",
    HERE.parent
    / "identity-fixture"
    / "old-schema.sql": "6cfd302a9aba05a37e4137676cc0b807a1dc2bf78c14c871a54e7f68f9970cc7",
    HERE.parent
    / "identity-fixture"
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
if sys.argv[1:] != ["--preflight"] and (
    len(sys.argv) != 3
    or sys.argv[1] != "--run"
    or sys.argv[2]
    not in ("broad", "runner", "readiness-cap", "admin-compat", "wall-alias-fix")
):
    raise SystemExit(
        "use exactly --preflight or --run {broad,runner,readiness-cap,admin-compat,wall-alias-fix}"
    )
for path, digest in EXPECTED_INPUTS.items():
    if (
        not path.is_file()
        or path.is_symlink()
        or hashlib.sha256(path.read_bytes()).hexdigest() != digest
    ):
        raise SystemExit("IDENTITY_FIXTURE_INPUT_HOLD:" + path.name)
git_env = {k: os.environ[k] for k in ("HOME", "XDG_RUNTIME_DIR") if k in os.environ} | {
    "PATH": "/usr/bin:/bin",
    "LANG": "C",
    "GIT_NO_LAZY_FETCH": "1",
    "GIT_ALLOW_PROTOCOL": "file",
    "GIT_OPTIONAL_LOCKS": "0",
}
base_ref = "a379d677862210d6bc09a39e295ffdec249a0f6c:app/publication_queue/schema.sql"
assert (
    subprocess.check_output(
        ["git", "-C", str(SOURCE), "rev-parse", base_ref], env=git_env
    ).strip()
    == b"f7f6b538c703aeb97b50d6966f5d90c74a3def0f"
)
baseline = subprocess.check_output(
    ["git", "-C", str(SOURCE), "show", base_ref], env=git_env
)
assert (
    hashlib.sha256(baseline).hexdigest()
    == "13cfbe017c6caec5bf0371ad5283f07584490a19ba6a5c63706a92c2f42c8595"
)
if sys.argv[1:] == ["--preflight"]:
    print("IDENTITY_FIXTURE_PREFLIGHT_OK", len(EXPECTED_INPUTS))
    raise SystemExit(0)
mem = Path("/proc/meminfo").read_text()
match = re.search(r"^MemAvailable:\s+(\d+) kB$", mem, re.M)
if not match or int(match.group(1)) < 2097152:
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

OUT = Path(tempfile.mkdtemp(prefix="catruler-photo-retention-pg-", dir="/dev/shm"))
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
MARKER = "PHOTO_RETENTION_SYNTHETIC_ONLY"
ROLE = "catruler_queue_worker"
NAME = "catruler-photo-retention-" + OUT.name.rsplit("-", 1)[-1]
LABEL = "io.catruler.photo-retention-fixture=" + OUT.name.rsplit("-", 1)[-1]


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
        and h["Memory"] == 805306368
        and h["PidsLimit"] == 64
        and len(h["Binds"]) == 1
        and h["Binds"][0].split(":")[:2] == [str(SOCK), "/var/run/postgresql"]
        and not h["PortBindings"]
        and set(h.get("Tmpfs") or {}) == {"/var/lib/postgresql/data"}
        and "size=512m" in h["Tmpfs"]["/var/lib/postgresql/data"]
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
    mem_now = re.findall(
        r"^MemAvailable:\s+(\d+) kB$", Path("/proc/meminfo").read_text(), re.M
    )
    assert (
        len(mem_now) == 1 and int(mem_now[0]) >= 2097152
    ), "PHOTO_RETENTION_MEMORY_HOLD"
    for path, digest in EXPECTED_INPUTS.items():
        assert hashlib.sha256(path.read_bytes()).hexdigest() == digest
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
            "/var/lib/postgresql/data:rw,nosuid,nodev,noexec,size=512m,mode=1777",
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


def direct(user, sql, cap=524288, timeout=20, database="catruler_queue"):
    assert database in ("catruler_queue", "catruler_queue_fresh")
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
        "--dbname=" + database,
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


# Synthetic proof seeding only. Replica setting limited to this private disposable DB
# creates independently specified old timestamps without changing product clocks.
def uid(x):
    return str(uuid5(NAMESPACE_URL, "synthetic-photo-retention-" + x))


def lit(x):
    return "'" + str(x).replace("'", "''") + "'"


def admin(sql):
    return direct("catruler_queue_admin", q(sql), timeout=30)


def root(sql):
    return direct("catruler_pilot", q(sql), timeout=30)


def seed(
    name,
    group,
    age=31,
    remap=False,
    state="confirmed",
    hold=False,
    target=None,
    frame_size=8,
    admin_marked=False,
):
    due_clock = (
        "date_trunc('day', clock_timestamp()) + interval '12 hours'"
        if admin_marked
        else "clock_timestamp()"
    )
    due = root(f"SELECT ({due_clock}-interval '{age} days')::text;").decode().strip()
    t = lit(due) + "::timestamptz"
    a = lit(target or name)
    occ = uid(name + "occ")
    inv = uid(name + "inv")
    attempt = uid(name + "attempt")
    owner = uid(name + "send")
    prep_owner = uid(name + "prep")
    plan = "a" * 64
    src = "b" * 40
    tree = "c" * 40
    image = "sha256:" + "d" * 64
    caption = b"synthetic retention caption"
    ch = sha(caption)
    frames = [bytes([i]) * frame_size for i in range(1, 5)]
    hashes = [sha(x) for x in frames]
    post = 5000 + int(sha(name.encode())[:7], 16)
    frame_sql = (
        "ARRAY["
        + ",".join(f"decode(repeat('{i:02x}',{frame_size}),'hex')" for i in range(1, 5))
        + "]"
    )
    hash_sql = "ARRAY[" + ",".join(lit(x) for x in hashes) + "]"
    refs = [x for i in range(1, 5) for x in (-group, 100 + i)]
    obs = (
        refs[:]
        if not remap
        else [x for i in range(1, 5) for x in (-group - 10, 200 + i)]
    )
    digest = sha(b"".join(struct.pack(">q", x) for x in refs))
    obs_sql = "ARRAY[" + ",".join(map(str, obs)) + "]::bigint[]"

    def at(mins):
        return f"({t}+interval '{mins} minutes')"

    prepare_at = at(-10) if admin_marked else t
    deadline = at(5 if admin_marked else 20)
    lease = at(5 if admin_marked else 10)
    sql = f"""BEGIN; SET LOCAL session_replication_role=replica; SET LOCAL TIME ZONE 'UTC';
    INSERT INTO publication_f6.target(name,epoch,bridge_fixture,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES({a},1,false,true,true,true,'retention-fixture','free-synthetic',{group}) ON CONFLICT(name) DO NOTHING;
    INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state,owner,epoch,lease_until,prep_attempts,caption,frames,frame_hashes,prepare_started,dispatch_started,wall_group_id,accepted_at,post_id) VALUES({a},{t},{prepare_at},{deadline},'{state}','{owner}',1,{lease},1,{lit(caption.decode())},{frame_sql},{hash_sql},true,true,{group},{at(2)},{post});
    INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled) VALUES({a},{t},'{plan}',true);
    INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence) VALUES({a},{t},{prepare_at},{deadline},'{plan}',1,'{occ}');
    INSERT INTO publication_f6.vk_identity_policy VALUES({a},{t},'{plan}','{occ}',1,'{src}','{tree}','{image}');
    INSERT INTO publication_f6.vk_run VALUES({a},{t},'{attempt}',{lease},'{owner}',1,{group},'{ch}');
    """
    for i, b in enumerate([caption] + frames):
        payload_sql = (
            f"decode('{b.hex()}','hex')"
            if i == 0
            else f"decode(repeat('{i:02x}',{frame_size}),'hex')"
        )
        sql += f"INSERT INTO publication_f6.generation_item(target,due,ordinal,recipe_hash,account,prompt,route,model,seed,status,reserved_at,utc_day,reserved_owner,payload,payload_hash) VALUES({a},{t},{i},'{plan}','retention-fixture','synthetic','test','free-synthetic',{'NULL' if i==0 else i},'ready',{t},({t} AT TIME ZONE 'UTC')::date,'{prep_owner}',{payload_sql},'{sha(b)}');\n"
        if i:
            sql += f"INSERT INTO publication_f6.vk_item VALUES({a},{t},{i},'{sha(b)}',true,-{group},{100+i},false);\nINSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch,reserved_at,finished_at,outcome,wire_started) VALUES({a},{t},'save',{i},1,'{attempt}','{owner}',1,{t},{at(1)},'ok',true);\n"
    sql += f"""INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch,reserved_at,finished_at,outcome,wire_started,post_id) VALUES({a},{t},'wall',0,1,'{attempt}','{owner}',1,{at(1)},{at(2)},'ok',true,{post});
    INSERT INTO publication_f6.event(target,due,at,kind) VALUES({a},{t},{at(2)},'accepted'),({a},{t},{at(4)},'confirmed');
    INSERT INTO publication_f6.vk_identity_observation(target,due,slot,invocation,attempt,owner,epoch,group_id,known_post,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci,expected_ref_digest,observed_refs,publication_status,content_status,reason,wall_reserved_at,accepted_at,wall_finished_at,read_started_at,read_finished_at,read_elapsed_ms,provider_post_date,proof_bits,caption_sha,observed_at) VALUES({a},{t},1,'{inv}','{attempt}','{owner}',1,{group},{post},'{plan}','{occ}',1,'{src}','{tree}','{image}',decode('{digest}','hex'),{obs_sql},'confirmed',{'\'unverified\'' if remap else '\'exact_ref_match\''},{'\'refs_differ\'' if remap else '\'exact_refs\''},{at(1)},{at(2)},{at(2)},{at(3)},{at(3)},0,floor(extract(epoch FROM {at(1)}))::bigint,15,'{ch}',{at(4)});
    """
    for phase, status, when in [
        ("START", "started", 3),
        ("TERMINAL", "recorded_confirmed", 4),
    ]:
        sql += f"INSERT INTO publication_f6.vk_identity_read_lifecycle(target,due,phase,slot,invocation,attempt,owner,epoch,group_id,known_post,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci,reader_role,lease_until,expected_ref_digest,caption_sha,wall_reserved_at,accepted_at,wall_finished_at,started_at,at,status) VALUES({a},{t},'{phase}',1,'{inv}','{attempt}','{owner}',1,{group},{post},'{plan}','{occ}',1,'{src}','{tree}','{image}','catruler_queue_worker',{lease},decode('{digest}','hex'),'{ch}',{at(1)},{at(2)},{at(2)},{at(3)},{at(when)},'{status}');\n"
    root(sql + "COMMIT;")
    return dict(
        target=target or name,
        due=due,
        occurrence=occ,
        refs=refs,
        obs=obs,
        hashes=hashes,
        ch=ch,
        bytes=8 * frame_size,
    )


def seed_admin_marked(
    name, group, *, wrong=None, age=31, remap=False, state="confirmed", target=None
):
    item = seed(
        name, group, age=age, remap=remap, state=state, admin_marked=True, target=target
    )
    target, due, occurrence = (lit(item[k]) for k in ("target", "due", "occurrence"))
    approval = lit(uid(name + "admin"))
    owner = lit(uid(name + "send"))
    prep_owner = lit(uid(name + "prep"))
    send_owner = lit(uid(name + "wrong-send")) if wrong == "send_owner" else owner
    source = "e" * 40 if wrong == "source" else "b" * 40
    installed = "sha256:" + ("e" if wrong == "installed" else "d") * 64
    root(
        f"""BEGIN;
      INSERT INTO catruler_admin_prep.grant_v1(approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,account,model,source_sha,installed_oci,config_hash,plan_hash,worker,utc_day,expires_at,issued_at,issuer)
      VALUES({approval},{occurrence},{target},{due},{due}::timestamptz-interval '10 minutes',{due}::timestamptz+interval '5 minutes',1,{group},'{"a"*32}','cf_flux_klein','{source}','{installed}','{"f"*64}','{"a"*64}','catruler_queue_worker',({due}::timestamptz AT TIME ZONE 'UTC')::date,{due}::timestamptz+interval '5 minutes',{due}::timestamptz-interval '11 minutes','catruler_queue_admin');
      INSERT INTO catruler_admin_prep.consumed_v1(approval,owner,claimed_at,lease_until,claim_tx) VALUES({approval},{prep_owner},{due}::timestamptz-interval '9 minutes',{due}::timestamptz,1);
      INSERT INTO catruler_admin_prep.send_admitted_v1(approval,vk_owner,admitted_at,claim_tx) VALUES({approval},{send_owner},{due}::timestamptz,2);
      COMMIT;"""
    )
    return item


def admin_projection():
    return {
        table: scalar(
            "catruler_pilot",
            f"SELECT encode(sha256(convert_to(coalesce(jsonb_agg(to_jsonb(x) ORDER BY approval)::text,'[]'),'UTF8')),'hex') FROM catruler_admin_prep.{table} x;",
        )
        for table in ("grant_v1", "consumed_v1", "send_admitted_v1", "revoked_v1")
    }


def scalar(user, s):
    return direct(user, q(s), timeout=30).decode().strip()


def add_scope(item):
    admin(
        f"INSERT INTO publication_f6.photo_retention_scope(target,enabled) VALUES({lit(item['target'])},true) ON CONFLICT(target) DO NOTHING;"
    )


def slot_sql(item, host="clock_timestamp()", occurrence=None):
    t = lit(item["target"])
    d = lit(item["due"])
    o = lit(item["occurrence"] if occurrence is None else occurrence)
    return f"SELECT publication_f6.photo_retention_run_lock_v1({t}); SELECT * FROM publication_f6.expire_photo_bytes_v1({t},{d},{o},{host}); SELECT publication_f6.photo_retention_run_unlock_v1({t});"


def denied(user, sql, code):
    try:
        scalar(user, sql)
    except p.HoldError as e:
        assert str(e).endswith("_SQLSTATE_" + code), (user, str(e), code)
    else:
        raise AssertionError(("expected denial", user, code))


def receipt(item):
    return scalar(
        "catruler_photo_retention_runner",
        f"SELECT publication_f6.photo_retention_receipt_v1({lit(item['target'])},{lit(item['due'])},{lit(item['occurrence'])});",
    )


def projection():
    result = {}
    for table, omit, order in [
        ("appointment", "- 'frames' - 'frames_erased_at'", "target,due"),
        ("generation_item", "- 'payload' - 'payload_erased_at'", "target,due,ordinal"),
        ("event", "", "seq"),
        ("vk_item", "", "target,due,ordinal"),
        ("vk_run", "", "target,due"),
        ("vk_intent", "", "target,due,stage,ordinal,seq"),
        ("vk_identity_policy", "", "target,due"),
        ("vk_identity_observation", "", "target,due,slot"),
        ("vk_identity_read_lifecycle", "", "target,due,phase"),
        ("runtime_arm", "", "target,due"),
        ("expiry_scope", "", "target,due"),
        ("target", "", "name"),
        ("prep_budget", "", "account,utc_day"),
    ]:
        result[table] = scalar(
            "catruler_pilot",
            f"SELECT encode(sha256(convert_to(coalesce(jsonb_agg(to_jsonb(x) {omit} ORDER BY {order})::text,'[]'),'UTF8')),'hex') FROM publication_f6.{table} x;",
        )
    result["event_seq"] = scalar(
        "catruler_pilot",
        "SELECT last_value,is_called FROM publication_f6.event_seq_seq;",
    )
    return result


def catalog(database="catruler_queue"):
    return (
        direct(
            "catruler_queue_admin",
            b"SET search_path=pg_catalog;"
            + (
                SOURCE / "deploy/catruler-queue/photo-retention-catalog-v1.sql"
            ).read_bytes(),
            database=database,
        )
        .decode()
        .strip()
    )


def exact_unpurged(item):
    t = lit(item["target"])
    d = lit(item["due"])
    assert (
        scalar(
            "catruler_pilot",
            f"SELECT (frames IS NOT NULL AND frames_erased_at IS NULL) FROM publication_f6.appointment WHERE (target,due)=({t},{d});",
        )
        == "t"
    )
    assert (
        scalar(
            "catruler_pilot",
            f"SELECT count(*) FROM publication_f6.generation_item WHERE (target,due)=({t},{d}) AND payload IS NOT NULL AND payload_erased_at IS NULL;",
        )
        == "5"
    )
    assert receipt(item) == "absent"


def corrupt_seed(item, statement):
    root(
        "BEGIN; SET LOCAL session_replication_role=replica; " + statement + "; COMMIT;"
    )


def cut_fixture(item, label, phase):
    t = lit(item["target"])
    d = lit(item["due"])
    o = lit(item["occurrence"])
    user = "catruler_photo_retention_runner"
    pid = os.fork()
    if pid == 0:
        try:
            with session(user, seconds=30) as ss:
                assert (
                    ss.exchange(
                        q(f"SELECT publication_f6.photo_retention_run_lock_v1({t});")
                    )
                    == b"t\n"
                )
                assert ss.exchange(b"BEGIN;") == b""
                assert (
                    ss.exchange(
                        q(
                            f"SELECT * FROM publication_f6.expire_photo_bytes_v1({t},{d},{o},clock_timestamp());"
                        )
                    )
                    == b"purged|64\n"
                )
                if phase == "lost_ack":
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
    for _ in range(40):
        if (
            scalar(
                "catruler_pilot",
                "SELECT count(*) FROM pg_stat_activity WHERE usename='catruler_photo_retention_runner';",
            )
            == "0"
        ):
            break
        time.sleep(0.1)
    else:
        raise AssertionError("CUT_CLIENT_NOT_GONE")
    if phase == "lost_ack":
        assert receipt(item) == "purged"
    else:
        exact_unpurged(item)
    print("REAL_SIGKILL_TRANSACTION_CUT", label, phase, flush=True)


def cut_midstatement(item, stage):
    t = lit(item["target"])
    d = lit(item["due"])
    o = lit(item["occurrence"])
    tag = "retention-cut-" + stage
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
        "catruler_photo_retention_runner",
        "--dbname=catruler_queue",
        "-X",
        "-qAt",
        "-v",
        "ON_ERROR_STOP=1",
    )
    with session("catruler_pilot", seconds=30) as blocker:
        blocker.exchange(b"SELECT pg_advisory_lock(778899001);")
        proc = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=ENV,
            close_fds=True,
        )
        try:
            query = f"SET application_name={lit(tag)}; SELECT publication_f6.photo_retention_run_lock_v1({t}); BEGIN; SET LOCAL catruler.synthetic_retention_cut={lit(stage)}; SELECT * FROM publication_f6.expire_photo_bytes_v1({t},{d},{o},clock_timestamp()); COMMIT;"
            proc.stdin.write(q(query))
            proc.stdin.close()
            backend = None
            for _ in range(40):
                x = scalar(
                    "catruler_pilot",
                    f"SELECT pid FROM pg_stat_activity WHERE application_name={lit(tag)} AND usename='catruler_photo_retention_runner' AND wait_event_type='Lock' AND wait_event='advisory';",
                )
                if x:
                    backend = int(x)
                    break
                if proc.poll() is not None:
                    raise AssertionError("CUT_NOT_REACHED")
                time.sleep(0.1)
            assert backend is not None and backend > 0, "EXACT_CUT_WAIT_NOT_OBSERVED"
            proc.kill()
            proc.wait(timeout=3)
            assert proc.returncode == -signal.SIGKILL
            # Only the exact owned waiting backend in the disposable DB may be terminated.
            root(
                f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid={backend} AND application_name={lit(tag)} AND usename='catruler_photo_retention_runner';"
            )
            for _ in range(30):
                if (
                    scalar(
                        "catruler_pilot",
                        f"SELECT count(*) FROM pg_stat_activity WHERE pid={backend} AND application_name={lit(tag)};",
                    )
                    == "0"
                ):
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("CUT_BACKEND_NOT_GONE")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=3)
            proc.stdout.close()
            proc.stderr.close()
            blocker.exchange(b"SELECT pg_advisory_unlock(778899001);")
    exact_unpurged(item)
    print("REAL_SIGKILL_MIDSTATEMENT_ROLLBACK", stage, flush=True)


def socket_scope():
    verify(CID)
    a = json.loads(raw("inspect", "--type", "container", CID))[0]
    assert (
        a["Config"]["Entrypoint"] == ["docker-entrypoint.sh"]
        and a["State"]["Running"] is True
    )
    pid = a["State"]["Pid"]
    assert isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
    assert raw("exec", CID, "/bin/cat", "/proc/1/comm") == b"postgres\n"
    entry = raw("exec", CID, "/bin/cat", "/usr/local/bin/docker-entrypoint.sh")
    assert len(entry) < 65536 and entry.count(b"chmod 03775 /var/run/postgresql") == 1
    assert (
        scalar(
            "catruler_pilot",
            "SELECT current_setting('unix_socket_directories'),current_setting('listen_addresses'),inet_server_addr() IS NULL;",
        )
        == p.PGSOCK + "||t"
    )
    unix = raw("exec", CID, "/bin/cat", "/proc/net/unix")
    assert len(unix) < 131072
    listen = [
        line.split()
        for line in unix.decode("ascii").splitlines()[1:]
        if len(line.split()) == 8
        and line.split()[3] == "00010000"
        and line.split()[4] == "0001"
    ]
    assert len(listen) == 1 and listen[0][-1] == p.PGSOCK + "/.s.PGSQL.5432"

    def mapping(kind):
        rows = [
            tuple(map(int, line.split()))
            for line in Path(f"/proc/{pid}/{kind}_map").read_text().splitlines()
        ]
        assert rows and all(len(r) == 3 and r[2] > 0 for r in rows)
        return rows

    maps = {k: mapping(k) for k in ("uid", "gid")}

    def mapped(kind, n):
        hit = [
            outside + n - inside
            for inside, outside, count in maps[kind]
            if inside <= n < inside + count
        ]
        assert len(hit) == 1
        return hit[0]

    def exact(path, container, typ, mode):
        h = path.lstat()
        rawstat = (
            raw("exec", CID, "/bin/stat", "-c", "%F|%a|%u|%g|%d|%i|%h", container)
            .decode()
            .strip()
            .split("|")
        )
        assert len(rawstat) == 7
        ctype, cmode, cu, cg, cd, ci, cn = rawstat
        values = tuple(map(int, (cu, cg, cd, ci, cn)))
        assert (
            stat.S_ISDIR(h.st_mode) if typ == "directory" else stat.S_ISSOCK(h.st_mode)
        ) and ctype == typ
        result = {
            "type": typ,
            "host_mode": oct(stat.S_IMODE(h.st_mode)),
            "container_mode": cmode,
            "host_uid": h.st_uid,
            "host_gid": h.st_gid,
            "container_uid": values[0],
            "container_gid": values[1],
            "dev_match": h.st_dev == values[2],
            "inode_match": h.st_ino == values[3],
            "nlink": h.st_nlink,
            "container_nlink": values[4],
        }
        print("SOCKET_TYPED_METADATA", json.dumps(result, sort_keys=True), flush=True)
        assert (
            stat.S_IMODE(h.st_mode) == int(cmode, 8) == mode
            and mapped("uid", values[0]) == h.st_uid
            and mapped("gid", values[1]) == h.st_gid
        )
        assert (
            h.st_dev == values[2] and h.st_ino == values[3] and h.st_nlink == values[4]
        )
        return (
            h.st_dev,
            h.st_ino,
            h.st_uid,
            h.st_gid,
            h.st_nlink,
            stat.S_IMODE(h.st_mode),
        )

    parent = OUT.lstat()
    assert (
        stat.S_ISDIR(parent.st_mode)
        and parent.st_uid == os.getuid()
        and stat.S_IMODE(parent.st_mode) == 0o700
        and OUT.resolve() == OUT
    )
    directory = exact(SOCK, p.PGSOCK, "directory", 0o3775)
    assert directory[:2] == (_sock_initial.st_dev, _sock_initial.st_ino)
    endpoint = exact(
        SOCK / ".s.PGSQL.5432", p.PGSOCK + "/.s.PGSQL.5432", "socket", 0o777
    )
    print(
        "PINNED_ENTRYPOINT_MODE_MATCH_PRIVATE_PARENT_SOLE_LISTENER",
        sha(entry),
        len(entry),
        flush=True,
    )
    return (
        pid,
        (
            parent.st_dev,
            parent.st_ino,
            parent.st_uid,
            parent.st_gid,
            parent.st_nlink,
            stat.S_IMODE(parent.st_mode),
        ),
        directory,
        endpoint,
    )


def actual_identity_ready(expect, *, database="catruler_queue"):
    import socket

    sys.path.insert(0, str(SOURCE))
    import asyncpg
    from sqlalchemy import URL, text
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.publication_queue import vk_queue

    assert (
        asyncpg.__version__ == "0.31.0"
        and Path(vk_queue.__file__).resolve()
        == SOURCE / "app/publication_queue/vk_queue.py"
    )
    expected_socket = str(SOCK / ".s.PGSQL.5432")
    orig = (socket.socket.connect, socket.socket.connect_ex, socket.getaddrinfo)

    def permit(sock, address):
        return (
            sock.family == socket.AF_UNIX
            and isinstance(address, str | bytes)
            and os.fsdecode(address) == expected_socket
        )

    def connect(sock, address):
        assert permit(sock, address), "synthetic readiness socket only"
        return orig[0](sock, address)

    def connect_ex(sock, address):
        assert permit(sock, address), "synthetic readiness socket only"
        return orig[1](sock, address)

    def dns(*args, **kw):
        raise AssertionError("synthetic readiness DNS denied")

    async def actual():
        eng = create_async_engine(
            URL.create(
                "postgresql+asyncpg",
                username="catruler_queue_worker",
                password="synthetic-only-retention-fixture",
                database=database,
            ),
            hide_parameters=True,
            connect_args={
                "host": str(SOCK),
                "port": 5432,
                "ssl": False,
                "timeout": 5,
                "command_timeout": 5,
                "server_settings": {
                    "statement_timeout": "5000",
                    "lock_timeout": "1000",
                    "timezone": "UTC",
                },
            },
        )
        try:
            async with eng.begin() as conn:
                assert tuple(
                    (
                        await conn.execute(
                            text(
                                "SELECT session_user,current_user,current_database(),current_setting('server_version_num'),inet_server_addr(),inet_server_port(),inet_client_addr(),inet_client_port(),shobj_description(oid,'pg_database') FROM pg_database WHERE datname=current_database()"
                            )
                        )
                    ).one()
                ) == (
                    "catruler_queue_worker",
                    "catruler_queue_worker",
                    database,
                    "160013",
                    None,
                    None,
                    None,
                    None,
                    (
                        "synthetic-photo-retention-T01"
                        if sys.argv[2] in ("admin-compat", "wall-alias-fix")
                        else None
                    ),
                )
                async with asyncio.timeout(2):
                    assert await vk_queue.identity_schema_ready(conn) is expect
        finally:
            await eng.dispose()

    try:
        socket.socket.connect = connect
        socket.socket.connect_ex = connect_ex
        socket.getaddrinfo = dns
        asyncio.run(actual())
    finally:
        socket.socket.connect, socket.socket.connect_ex, socket.getaddrinfo = orig


def actual_runner_ready(expect, *, exercise=False, database="catruler_queue"):
    import socket

    sys.path.insert(0, str(SOURCE))
    from tools import catruler_photo_retention as runner

    assert (
        Path(runner.__file__).resolve() == SOURCE / "tools/catruler_photo_retention.py"
    )
    expected_socket = str(SOCK / ".s.PGSQL.5432")
    orig = (socket.socket.connect, socket.socket.connect_ex, socket.getaddrinfo)

    def guard(fn):
        def connect(sock, address):
            assert (
                sock.family == socket.AF_UNIX
                and isinstance(address, str | bytes)
                and os.fsdecode(address) == expected_socket
            ), "synthetic runner readiness socket only"
            return fn(sock, address)

        return connect

    def dns(*args, **kw):
        raise AssertionError("synthetic runner readiness DNS denied")

    async def actual():
        cfg = dict(
            host=str(SOCK),
            port=5432,
            database=database,
            marker="synthetic-photo-retention-T01",
            password="synthetic-only-retention-fixture",
            target=runner.TARGET,
        )
        if exercise:

            async def sync():
                return True

            result = await runner.run(
                lambda: runner.connect_local(cfg), synchronized=sync
            )
            summary = result.summary()
            assert expect and summary == dict(
                status="cycle_complete",
                examined=3,
                successful=2,
                logical_bytes=128,
                advanced=3,
                cycle_complete=True,
                outcomes={"held": 1, "purged": 2},
                receipt="not_checked",
                backlog_present=True,
                more_pages=False,
            ), summary
            print(
                "ACTUAL_COMPAT_RUNNER_MARKED_EXACT_REMAP_HOLD_PASS",
                json.dumps(summary, sort_keys=True),
                flush=True,
            )
            return
        try:
            admitted = await runner.connect_local(cfg)
        except runner.HoldError:
            assert not expect
        else:
            try:
                assert expect
            finally:
                await admitted.close()

    try:
        socket.socket.connect = guard(orig[0])
        socket.socket.connect_ex = guard(orig[1])
        socket.getaddrinfo = dns
        asyncio.run(actual())
    finally:
        socket.socket.connect, socket.socket.connect_ex, socket.getaddrinfo = orig


if sys.argv[2] == "broad":
    source = None
    try:
        source = start()
        p.final_postmaster(source, "0" * 18)
        source.sql(
            b"CREATE ROLE catruler_queue_admin LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE catruler_queue_worker LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE DATABASE catruler_queue OWNER catruler_queue_admin;",
            "postgres",
            step="PHOTO_RETENTION_DB",
        )
        assert b"-- BEGIN PHOTO RETENTION V1" not in baseline
        admin(baseline)
        root(
            "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker; GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO catruler_queue_worker;"
        )
        admin("INSERT INTO publication_f6.free_policy VALUES('retention-fixture',99);")
        seeds = [
            seed("retention-exact", 101),
            seed("retention-remap", 102, remap=True),
            seed("retention-held", 103),
            seed("retention-young", 104, age=29),
            seed("retention-unknown", 105, state="accepted"),
        ]
        assert (
            scalar(
                "catruler_queue_worker",
                "SELECT count(*) FROM publication_f6.vk_identity_confirmed;",
            )
            == "4"
        )
        old_hash = scalar(
            "catruler_queue_admin",
            b"SET search_path=pg_catalog;"
            + (
                SOURCE / "deploy/catruler-queue/vk-identity-catalog-v1.sql"
            ).read_bytes(),
        )
        assert (
            old_hash
            == "9962c8f17fc8f8fec54b58b15b3a26415ed9cb76d623e127cc29085e9a136a78"
        )
        print("BASELINE_TYPED_PROOF_PASS", old_hash, flush=True)
        before_projection = projection()
        old_retention_catalog = catalog()
        print("RETENTION_PRECATALOG", old_retention_catalog, flush=True)
        mig = (SOURCE / "deploy/catruler-queue/photo-retention-v1.sql").read_bytes()
        assert (
            old_retention_catalog
            == "d3230458d4a696dbe435a579ddc1cbb1962f8e98894c1d479f7a51a16bb61a66"
        )
        for exact_pin in (
            old_retention_catalog,
            "dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de",
        ):
            assert mig.count(exact_pin.encode()) == 1
            wrong = mig.replace(exact_pin.encode(), b"0" * 64)
            denied("catruler_queue_admin", wrong, "23514")
            assert (
                projection() == before_projection and catalog() == old_retention_catalog
            )
            assert (
                scalar(
                    "catruler_queue_admin",
                    "SELECT to_regclass('publication_f6.photo_retention_receipt') IS NULL;",
                )
                == "t"
            )
        print("T09_ACTUAL_PRE_AND_POST_CATALOG_GUARD_ROLLBACK_PASS", flush=True)
        admin(mig)
        print("ADDITIVE_MIGRATION_APPLIED", flush=True)
        root((SOURCE / "deploy/catruler-queue/photo-retention-acl-v1.sql").read_bytes())
        assert (
            scalar(
                "catruler_pilot",
                "SELECT has_table_privilege('catruler_photo_retention_owner','publication_f6.vk_identity_policy','SELECT'),(SELECT array_agg(attname::text ORDER BY attname) FROM pg_attribute WHERE attrelid='publication_f6.vk_identity_policy'::regclass AND attnum>0 AND NOT attisdropped AND has_column_privilege('catruler_photo_retention_owner',attrelid,attnum,'SELECT'))=ARRAY['due','occurrence','target'];",
            )
            == "f|t"
        )
        denied(
            "catruler_photo_retention_runner",
            "SELECT target,due,occurrence FROM publication_f6.vk_identity_policy;",
            "42501",
        )
        print("ACTUAL_DEF_INER_POLICY_THREE_COLUMNS_ONLY_PASS", flush=True)
        print("ACL_APPLIED", flush=True)
        new_retention_catalog = catalog()
        print("RETENTION_POSTCATALOG", new_retention_catalog, flush=True)
        assert (
            scalar(
                "catruler_photo_retention_runner",
                "SELECT publication_f6.photo_retention_catalog_sha_v1();",
            )
            == new_retention_catalog
        )
        assert (
            projection() == before_projection
        ), "metadata projection drift on migration"
        new_hash = scalar(
            "catruler_queue_admin",
            b"SET search_path=pg_catalog;"
            + (
                SOURCE / "deploy/catruler-queue/vk-identity-catalog-v1.sql"
            ).read_bytes(),
        )
        print("IDENTITY_NEW_CATALOG", new_hash, flush=True)
        plan = direct(
            "catruler_queue_worker",
            b"BEGIN READ ONLY; SET LOCAL statement_timeout='5s'; EXPLAIN (FORMAT JSON) SELECT count(*) FROM publication_f6.vk_identity_confirmed; ROLLBACK;",
            cap=1048576,
            timeout=10,
        )
        obj = json.loads(plan)
        assert "Plan" in obj[0]
        print("DEFAULT_PLANNER_CASE_PASS", len(plan), sha(plan), flush=True)
        assert (
            scalar(
                "catruler_queue_worker",
                "SELECT count(*) FROM publication_f6.vk_identity_confirmed;",
            )
            == "4"
        )
        admin(
            "INSERT INTO publication_f6.photo_retention_scope(target,enabled) SELECT name,true FROM publication_f6.target;"
        )
        h = seeds[2]
        admin(
            f"INSERT INTO publication_f6.photo_retention_hold(target,due,occurrence,reason) VALUES({lit(h['target'])},{lit(h['due'])},'{h['occurrence']}','forensic');"
        )
        assert (
            scalar(
                "catruler_queue_admin",
                "SET jit=off; SET join_collapse_limit=1; SET from_collapse_limit=1; SET max_parallel_workers_per_gather=0; SELECT count(*) FROM publication_f6.photo_retention_confirmed_proof;",
            )
            == "4"
        )
        print("NEW_PROOF_EXACT_AND_REMAP_PASS", flush=True)
        for item, expected in zip(
            seeds, ["purged", "purged", "held", "ineligible", "ineligible"]
        ):
            t = lit(item["target"])
            d = lit(item["due"])
            o = lit(item["occurrence"])
            sql = f"SELECT publication_f6.photo_retention_run_lock_v1({t}); SELECT * FROM publication_f6.expire_photo_bytes_v1({t},{d},{o},clock_timestamp()); SELECT publication_f6.photo_retention_run_unlock_v1({t});"
            actual = scalar("catruler_photo_retention_runner", sql).splitlines()
            assert actual == [
                "t",
                expected + "|" + ("64" if expected == "purged" else "0"),
                "t",
            ], (item["target"], actual)
            status = scalar(
                "catruler_photo_retention_runner",
                f"SELECT publication_f6.photo_retention_receipt_v1({t},{d},{o});",
            )
            assert status == ("purged" if expected == "purged" else "absent")
        assert (
            scalar(
                "catruler_queue_worker",
                "SELECT count(*) FROM publication_f6.vk_identity_confirmed;",
            )
            == "4"
        )
        assert (
            scalar(
                "catruler_queue_admin",
                "SELECT count(*) FROM publication_f6.appointment WHERE frames IS NULL AND frames_erased_at IS NOT NULL;",
            )
            == "2"
        )
        assert (
            scalar(
                "catruler_queue_admin",
                "SELECT count(*) FROM publication_f6.generation_item WHERE payload IS NULL AND payload_erased_at IS NOT NULL;",
            )
            == "8"
        )
        assert (
            scalar(
                "catruler_queue_admin",
                "SELECT count(*) FROM publication_f6.generation_item WHERE ordinal=0 AND payload IS NOT NULL AND payload_erased_at IS NULL;",
            )
            == "5"
        )
        assert (
            projection() == before_projection
        ), "metadata projection drift after exact and remap purge"
        print(
            "PHOTO_RETENTION_REAL_ROLE_EXACT_REMAP_HOLD_FUTURE_UNKNOWN_PASS", flush=True
        )
        print("FULL_OLD_METADATA_PROJECTION_AND_SEQUENCE_EXACT", flush=True)
        # T01: exact DB implementation boundary at fixed synthetic UTC, plus actual age holds.
        age_sql = """SET TIME ZONE 'America/New_York'; SELECT publication_f6.photo_retention_age_ok(timestamptz '2026-03-01 00:00:00+00',timestamptz '2026-03-01 00:20:00+00',timestamptz '2026-03-01 00:02:00+00',timestamptz '2026-03-01 00:04:00+00',timestamptz '2026-03-01 00:10:00+00',timestamptz '2026-03-01 00:20:00+00'+interval '720 hours'-interval '1 microsecond'),publication_f6.photo_retention_age_ok(timestamptz '2026-03-01 00:00:00+00',timestamptz '2026-03-01 00:20:00+00',timestamptz '2026-03-01 00:02:00+00',timestamptz '2026-03-01 00:04:00+00',timestamptz '2026-03-01 00:10:00+00',timestamptz '2026-03-01 00:20:00+00'+interval '720 hours'),publication_f6.photo_retention_age_ok(timestamptz '2026-03-01 00:00:00+00',timestamptz '2026-03-01 00:20:00+00',timestamptz '2026-03-01 00:02:00+00',timestamptz '2026-03-01 00:04:00+00',timestamptz '2026-03-01 00:10:00+00',timestamptz '2026-03-01 00:20:00+00'+interval '720 hours'+interval '1 microsecond');"""
        assert scalar("catruler_queue_admin", age_sql) == "f|t|t"
        assert (
            scalar(
                "catruler_queue_admin",
                "SELECT publication_f6.photo_retention_age_ok('2026-01-01','2026-01-02','2026-01-01','2026-01-01','infinity','2026-02-02'),publication_f6.photo_retention_age_ok('2026-01-01','2026-01-02','2026-01-01','2026-01-01','2026-01-02','infinity'),publication_f6.photo_retention_age_ok('2026-01-01','2026-01-02',NULL,'2026-01-01','2026-01-02','2026-02-02') IS NULL;",
            )
            == "f|f|t"
        )
        print("T01_DB_720H_EXACT_MICROSECOND_DST_INFINITY_NULL_PASS", flush=True)
        # T03/T04/T05/T06/T12/T13 actual negatives and immutable metadata.
        runner = "catruler_photo_retention_runner"
        old = seeds[0]
        t = lit(old["target"])
        d = lit(old["due"])
        for query in [
            "SELECT * FROM publication_f6.photo_retention_receipt;",
            "INSERT INTO publication_f6.photo_retention_receipt DEFAULT VALUES;",
            f"UPDATE publication_f6.appointment SET frames=NULL WHERE (target,due)=({t},{d});",
            "SET ROLE catruler_photo_retention_owner;",
            "SELECT publication_f6.photo_retention_age_ok(now(),now(),now(),now(),now(),now());",
        ]:
            denied(runner, query, "42501")
        denied(
            "catruler_queue_admin",
            f"UPDATE publication_f6.photo_retention_receipt SET logical_bytes=logical_bytes WHERE (target,due)=({t},{d});",
            "23514",
        )
        denied(
            "catruler_queue_admin",
            f"DELETE FROM publication_f6.photo_retention_receipt WHERE (target,due)=({t},{d});",
            "23514",
        )
        denied(
            "catruler_queue_admin",
            f"UPDATE publication_f6.appointment SET frames_erased_at=NULL WHERE (target,due)=({t},{d});",
            "23514",
        )
        root(
            "GRANT SELECT,UPDATE ON publication_f6.appointment,publication_f6.generation_item TO catruler_queue_worker;"
        )
        denied(
            "catruler_queue_worker",
            f"UPDATE publication_f6.appointment SET frames_erased_at=NULL WHERE (target,due)=({t},{d});",
            "23514",
        )
        assert scalar(runner, slot_sql(old)).splitlines() == [
            "t",
            "already_purged|0",
            "t",
        ]
        assert (
            scalar(
                "catruler_pilot",
                "SELECT count(*) FROM pg_auth_members WHERE roleid IN (SELECT oid FROM pg_roles WHERE rolname IN ('catruler_photo_retention_owner','catruler_photo_retention_runner')) OR member IN (SELECT oid FROM pg_roles WHERE rolname IN ('catruler_photo_retention_owner','catruler_photo_retention_runner'));",
            )
            == "0"
        )
        print(
            "T06_ACTUAL_ACL_RECEIPT_IMMUTABLE_UNPURGE_DENIED_RECONCILE_PASS", flush=True
        )
        digest = sha(b"".join(struct.pack(">q", x) for x in old["refs"]))
        corrupt_seed(
            old,
            f"UPDATE publication_f6.photo_retention_receipt SET expected_ref_digest=decode('{'0'*64}','hex') WHERE (target,due)=({t},{d})",
        )
        assert (
            scalar(
                "catruler_queue_worker",
                f"SELECT count(*) FROM publication_f6.vk_identity_confirmed WHERE (target,due)=({t},{d});",
            )
            == "0"
        )
        denied(
            runner,
            f"SELECT publication_f6.photo_retention_receipt_v1({t},{d},{lit(old['occurrence'])});",
            "23514",
        )
        corrupt_seed(
            old,
            f"UPDATE publication_f6.photo_retention_receipt SET expected_ref_digest=decode('{digest}','hex') WHERE (target,due)=({t},{d})",
        )
        assert (
            scalar(
                "catruler_queue_worker",
                f"SELECT count(*) FROM publication_f6.vk_identity_confirmed WHERE (target,due)=({t},{d});",
            )
            == "1"
        )
        print("T12_ARCHIVED_PROOF_CORRUPTED_RECEIPT_FAIL_CLOSED_PASS", flush=True)
        cases = [
            (
                "bad-digest",
                "UPDATE publication_f6.vk_identity_observation SET expected_ref_digest=decode('"
                + "0" * 64
                + "','hex') WHERE target='bad-digest'",
                False,
            ),
            (
                "bad-group",
                "UPDATE publication_f6.vk_identity_observation SET group_id=9999 WHERE target='bad-group'",
                False,
            ),
            (
                "bad-lifecycle",
                "UPDATE publication_f6.vk_identity_read_lifecycle SET status='recorded_unverified' WHERE target='bad-lifecycle' AND phase='TERMINAL'",
                False,
            ),
            (
                "bad-event",
                "INSERT INTO publication_f6.event(target,due,at,kind) SELECT target,due,accepted_at,'confirmed' FROM publication_f6.appointment WHERE target='bad-event'",
                False,
            ),
            (
                "bad-bits",
                "UPDATE publication_f6.vk_identity_observation SET publication_status='unverified',content_status='unverified',reason='unverified_read',observed_refs=NULL,provider_post_date=NULL,proof_bits=14 WHERE target='bad-bits'",
                False,
            ),
            (
                "bad-caption",
                "UPDATE publication_f6.generation_item SET payload=decode('61','hex'),payload_hash=encode(sha256(decode('61','hex')),'hex') WHERE target='bad-caption' AND ordinal=0",
                True,
            ),
            (
                "bad-frame",
                "UPDATE publication_f6.generation_item SET payload=decode('62','hex'),payload_hash=encode(sha256(decode('62','hex')),'hex') WHERE target='bad-frame' AND ordinal=1",
                True,
            ),
        ]
        for ix, (name, change, raises) in enumerate(cases, 201):
            item = seed(name, ix)
            add_scope(item)
            corrupt_seed(item, change)
            if raises:
                denied(runner, slot_sql(item), "23514")
            else:
                assert scalar(runner, slot_sql(item)).splitlines() == [
                    "t",
                    "ineligible|0",
                    "t",
                ]
            exact_unpurged(item)
        future = seed("future", 220, age=-31)
        add_scope(future)
        assert scalar(runner, slot_sql(future)).splitlines() == [
            "t",
            "ineligible|0",
            "t",
        ]
        exact_unpurged(future)
        skew = seed("skew", 221)
        add_scope(skew)
        denied(
            runner, slot_sql(skew, "clock_timestamp()-interval '10 seconds'"), "23514"
        )
        exact_unpurged(skew)
        for ix, state in enumerate(
            ("unknown", "rejected", "missed", "prep_unknown", "upload_unknown"), 260
        ):
            item = seed("state-" + state, ix, state=state)
            add_scope(item)
            assert scalar(runner, slot_sql(item)).splitlines() == [
                "t",
                "ineligible|0",
                "t",
            ]
            exact_unpurged(item)
        legacy = seed("legacy-confirmed", 270)
        add_scope(legacy)
        corrupt_seed(
            legacy,
            "DELETE FROM publication_f6.vk_identity_read_lifecycle WHERE target='legacy-confirmed'; DELETE FROM publication_f6.vk_identity_observation WHERE target='legacy-confirmed'; DELETE FROM publication_f6.vk_identity_policy WHERE target='legacy-confirmed'",
        )
        assert scalar(runner, slot_sql(legacy)).splitlines() == [
            "t",
            "ineligible|0",
            "t",
        ]
        exact_unpurged(legacy)
        assert scalar(
            runner,
            "SELECT publication_f6.photo_retention_run_lock_v1('legacy-confirmed'); SELECT occurrence IS NULL FROM publication_f6.photo_retention_page_v1('legacy-confirmed',24); SELECT publication_f6.photo_retention_run_unlock_v1('legacy-confirmed');",
        ).splitlines() == ["t", "t", "t"]
        print(
            "T03_T05_T13_MALFORMED_PROOF_CAPTION_FRAME_FUTURE_CLOCK_LEGACY_STATES_HOLD_PASS",
            flush=True,
        )
        # T02: actual two-session races using the same advisory and row lock order.
        lock_item = seed("busy-locks", 222)
        add_scope(lock_item)
        t = lit(lock_item["target"])
        d = lit(lock_item["due"])
        for label, qry in [
            (
                "target",
                f"SELECT 1 FROM publication_f6.target WHERE name={t} FOR UPDATE;",
            ),
            (
                "advisory",
                f"SELECT pg_advisory_xact_lock(publication_f6.expiry_key({t},{d}));",
            ),
            (
                "appointment",
                f"SELECT 1 FROM publication_f6.appointment WHERE (target,due)=({t},{d}) FOR UPDATE;",
            ),
            (
                "generation",
                f"SELECT 1 FROM publication_f6.generation_item WHERE (target,due,ordinal)=({t},{d},3) FOR UPDATE;",
            ),
        ]:
            with session("catruler_pilot", seconds=30) as blocker:
                blocker.exchange(b"BEGIN;")
                blocker.exchange(q(qry))
                assert scalar(runner, slot_sql(lock_item)).splitlines() == [
                    "t",
                    "busy|0",
                    "t",
                ]
                blocker.rollback()
            exact_unpurged(lock_item)
        with session(runner, seconds=30) as one:
            assert (
                one.exchange(
                    q(f"SELECT publication_f6.photo_retention_run_lock_v1({t});")
                )
                == b"t\n"
            )
            assert (
                scalar(
                    runner, f"SELECT publication_f6.photo_retention_run_lock_v1({t});"
                )
                == "f"
            )
            assert (
                one.exchange(
                    q(f"SELECT publication_f6.photo_retention_run_unlock_v1({t});")
                )
                == b"t\n"
            )
        print(
            "T02_ACTUAL_TARGET_ADVISORY_APPOINTMENT_GENERATION_SINGLETON_RACES_PASS",
            flush=True,
        )
        # T07 actual transaction cuts, trigger only on owned synthetic fixture, removed before final catalog/runner.
        root(
            """CREATE FUNCTION publication_f6.synthetic_retention_cut() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$ DECLARE label text; BEGIN IF TG_TABLE_NAME='photo_retention_receipt' THEN label=CASE WHEN TG_WHEN='BEFORE' THEN 'before-receipt' ELSE 'after-receipt' END; ELSIF TG_TABLE_NAME='appointment' THEN label='appointment'; ELSE label='generation-'||NEW.ordinal::text; END IF; IF current_setting('catruler.synthetic_retention_cut',true)=label THEN PERFORM pg_advisory_xact_lock(778899001); END IF; RETURN NEW; END $$; CREATE TRIGGER synthetic_before_receipt BEFORE INSERT ON publication_f6.photo_retention_receipt FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_retention_cut(); CREATE TRIGGER synthetic_after_receipt AFTER INSERT ON publication_f6.photo_retention_receipt FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_retention_cut(); CREATE TRIGGER synthetic_appointment AFTER UPDATE ON publication_f6.appointment FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_retention_cut(); CREATE TRIGGER synthetic_generation AFTER UPDATE ON publication_f6.generation_item FOR EACH ROW EXECUTE FUNCTION publication_f6.synthetic_retention_cut();"""
        )
        for ix, stage in enumerate(
            (
                "before-receipt",
                "after-receipt",
                "appointment",
                "generation-1",
                "generation-2",
                "generation-3",
                "generation-4",
            ),
            230,
        ):
            item = seed("mid-" + stage, ix)
            add_scope(item)
            cut_midstatement(item, stage)
        root(
            "DROP TRIGGER synthetic_before_receipt ON publication_f6.photo_retention_receipt; DROP TRIGGER synthetic_after_receipt ON publication_f6.photo_retention_receipt; DROP TRIGGER synthetic_appointment ON publication_f6.appointment; DROP TRIGGER synthetic_generation ON publication_f6.generation_item; DROP FUNCTION publication_f6.synthetic_retention_cut();"
        )
        for ix, phase in enumerate(("precommit", "lost_ack"), 240):
            item = seed("cut-" + phase, ix)
            add_scope(item)
            cut_fixture(item, phase, phase)
        print("T07_ACTUAL_ALL_MIDROW_PRECOMMIT_LOST_ACK_RO_RECONCILE_PASS", flush=True)
        # T09 fresh schema/catalog equivalence, same global role shells with ACL body exact.
        source.sql(
            b"CREATE DATABASE catruler_queue_fresh OWNER catruler_queue_admin;",
            "postgres",
            step="PHOTO_RETENTION_FRESH_DB",
        )
        direct(
            "catruler_queue_admin",
            (SOURCE / "app/publication_queue/schema.sql").read_bytes(),
            database="catruler_queue_fresh",
            timeout=30,
        )
        assert catalog("catruler_queue_fresh") == new_retention_catalog
        fresh_identity = (
            direct(
                "catruler_queue_admin",
                b"SET search_path=pg_catalog;"
                + (
                    SOURCE / "deploy/catruler-queue/vk-identity-catalog-v1.sql"
                ).read_bytes(),
                database="catruler_queue_fresh",
            )
            .decode()
            .strip()
        )
        assert fresh_identity == new_hash
        acl = (SOURCE / "deploy/catruler-queue/photo-retention-acl-v1.sql").read_bytes()
        prefix = b"GRANT USAGE ON SCHEMA publication_f6"
        idx = acl.index(prefix)
        direct(
            "catruler_pilot",
            b"BEGIN; SET LOCAL search_path=pg_catalog,pg_temp;" + acl[idx:],
            database="catruler_queue_fresh",
            timeout=30,
        )
        for database in ("catruler_queue", "catruler_queue_fresh"):
            assert (
                direct(
                    runner,
                    b"SELECT has_table_privilege(current_user,'publication_f6.photo_retention_receipt','SELECT'),has_function_privilege(current_user,'publication_f6.expire_photo_bytes_v1(text,timestamptz,uuid,timestamptz)','EXECUTE');",
                    database=database,
                ).strip()
                == b"f|t"
            )
        print("T09_FRESH_UPGRADE_EXACT_CATALOG_AND_ROLE_ACL_PASS", flush=True)

    finally:
        if CID:
            verify(CID)
            try:
                print(
                    "OWNED_RESOURCE_FINAL",
                    raw("exec", CID, "/bin/cat", "/sys/fs/cgroup/memory.events")
                    .decode()
                    .replace("\n", " "),
                    flush=True,
                )
            except Exception:
                print("OWNED_RESOURCE_FINAL_UNAVAILABLE", flush=True)
            raw("rm", "--force", CID)
            assert not raw("ps", "-aq", "--filter", "id=" + CID).strip()
            print("OWNED_PHOTO_RETENTION_FIXTURE_REMOVED", flush=True)
        os.close(fd)
        if SOCK.exists():
            assert not any(SOCK.iterdir())
            SOCK.rmdir()
        if (OUT / "cid").exists():
            (OUT / "cid").unlink()
        if not any(OUT.iterdir()):
            OUT.rmdir()

elif sys.argv[2] == "runner":
    source = None
    try:
        source = start()
        p.final_postmaster(source, "0" * 18)
        source.sql(
            b"CREATE ROLE catruler_queue_admin LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE catruler_queue_worker LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE DATABASE catruler_queue OWNER catruler_queue_admin;",
            "postgres",
            step="PHOTO_RETENTION_DB",
        )
        admin(baseline)
        root(
            "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker; GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO catruler_queue_worker;"
        )
        admin("INSERT INTO publication_f6.free_policy VALUES('retention-fixture',99);")
        assert (
            catalog()
            == "d3230458d4a696dbe435a579ddc1cbb1962f8e98894c1d479f7a51a16bb61a66"
        )
        admin((HERE.parent / "photo-retention-v1.sql").read_bytes())
        root((HERE.parent / "photo-retention-acl-v1.sql").read_bytes())
        assert (
            catalog()
            == "dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de"
        )
        runner = "catruler_photo_retention_runner"
        socket_before = socket_scope()
        # T10 real intended runner, private Unix DB role and marker; synthetic host sync only.
        target = "catruler-pilot-live"
        group = 251
        runner_items = [
            seed("runner-held", group, age=45, target=target, frame_size=1048576)
        ] + [
            seed(
                "runner-" + str(i), group, age=44 - i, target=target, frame_size=1048576
            )
            for i in range(7)
        ]
        add_scope(runner_items[0])
        item = runner_items[0]
        admin(
            f"INSERT INTO publication_f6.photo_retention_hold(target,due,occurrence,reason) VALUES({lit(target)},{lit(item['due'])},'{item['occurrence']}','explicit_owner_hold');"
        )
        source.sql(
            b"COMMENT ON DATABASE catruler_queue IS 'synthetic-photo-retention-T01';",
            "postgres",
            step="SYNTHETIC_MARKER",
        )
        sys.path.insert(0, str(SOURCE))
        sys.path.insert(0, str(HERE))
        import asyncpg

        assert asyncpg.__version__ == "0.31.0"
        import runner_actual_owned

        summary = runner_actual_owned.run_owned(
            SOCK,
            "synthetic-photo-retention-T01",
            "synthetic-only-retention-fixture",
            (_sock_initial.st_dev, _sock_initial.st_ino),
        )
        assert summary["successful"] == 6 and summary["logical_bytes"] == 50331648
        assert socket_scope() == socket_before
        exact_unpurged(runner_items[0])
        exact_unpurged(runner_items[-1])
        assert all(receipt(x) == "purged" for x in runner_items[1:7])
        assert (
            scalar(
                "catruler_pilot",
                f"SELECT run_purged,run_bytes,cursor_due IS NOT NULL FROM publication_f6.photo_retention_scope WHERE target={lit(target)};",
            )
            == "6|50331648|t"
        )
        denied(
            runner,
            f"SELECT publication_f6.photo_retention_run_lock_v1({lit(target)}); SELECT * FROM publication_f6.photo_retention_page_v1({lit(target)},25);",
            "42501",
        )
        print(
            "T10_ACTUAL_RUNNER_UNIX_ROLE_BOUNDARY_HELD_FAIRNESS_6_48MIB_PASS",
            json.dumps(summary, sort_keys=True),
            flush=True,
        )

    finally:
        if CID:
            verify(CID)
            try:
                print(
                    "OWNED_RESOURCE_FINAL",
                    raw("exec", CID, "/bin/cat", "/sys/fs/cgroup/memory.events")
                    .decode()
                    .replace("\n", " "),
                    flush=True,
                )
            except Exception:
                print("OWNED_RESOURCE_FINAL_UNAVAILABLE", flush=True)
            raw("rm", "--force", CID)
            assert not raw("ps", "-aq", "--filter", "id=" + CID).strip()
            print("OWNED_PHOTO_RETENTION_FIXTURE_REMOVED", flush=True)
        os.close(fd)
        if SOCK.exists():
            assert not any(SOCK.iterdir())
            SOCK.rmdir()
        if (OUT / "cid").exists():
            (OUT / "cid").unlink()
        if not any(OUT.iterdir()):
            OUT.rmdir()

elif sys.argv[2] == "admin-compat":
    source = None
    try:
        source = start()
        p.final_postmaster(source, "0" * 18)
        source.sql(
            b"CREATE ROLE catruler_queue_admin LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE catruler_queue_worker LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE synthetic_drift_owner NOLOGIN NOINHERIT; CREATE DATABASE catruler_queue OWNER catruler_pilot;",
            "postgres",
            step="PHOTO_RETENTION_COMPAT_DB",
        )
        source.sql(
            b"COMMENT ON DATABASE catruler_queue IS 'synthetic-photo-retention-T01';",
            "postgres",
            step="SYNTHETIC_COMPAT_MARKER",
        )
        root(baseline)
        root(
            "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker; GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO catruler_queue_worker; GRANT EXECUTE ON FUNCTION publication_f6.vk_identity_read_available_v1(text,timestamptz,uuid),publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),publication_f6.finish_vk_identity_read_unknown_v1(text,timestamptz,uuid),publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) TO catruler_queue_worker;"
        )
        original_admin = (HERE.parent / "admin-prep/v1.sql").read_bytes()
        admin_acl = (
            (HERE.parent / "admin-prep/v1-acl.sql")
            .read_text()
            .replace(":'queue_worker'", "'catruler_queue_worker'")
            .replace(':"queue_worker"', '"catruler_queue_worker"')
        )
        ttl = (HERE.parent / "photo-retention-v1.sql").read_bytes()
        ttl_acl = (HERE.parent / "photo-retention-acl-v1.sql").read_bytes()
        compatibility = (
            HERE.parent / "photo-retention-admin-compat-v1.sql"
        ).read_bytes()
        bare = "dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de"
        raw_admin = "fc85c4bbb77f21312b7a4334a59b14c81826b011582d6bce4c05f6911417e5aa"
        final_admin = "756bf8309d24fe306c87a02dc78ba5439d495a423947e5677999f4151c72cc49"
        runner = "catruler_photo_retention_runner"
        before_socket = socket_scope()
        assert (
            catalog()
            == "d3230458d4a696dbe435a579ddc1cbb1962f8e98894c1d479f7a51a16bb61a66"
        )
        actual_identity_ready(True)
        root(original_admin)
        root(admin_acl)
        assert (
            catalog()
            == "8238092528c09b973cf5a530f391397cddd77a0901928f64c2b0cc72815330ed"
        )
        actual_identity_ready(True)
        # Unmodified admin V1 remains operational before TTL; exact TTL guard allows this overlay.
        root(ttl)
        root(ttl_acl)
        assert catalog() == raw_admin
        actual_identity_ready(False)
        actual_runner_ready(False)
        assert before_socket == socket_scope()
        before_ledger = admin_projection()
        # Wrong exact post pin must roll back replacement; old raw state and admin history survive.
        wrong_post = compatibility.replace(final_admin.encode(), ("0" * 64).encode())
        assert (
            wrong_post != compatibility
            and compatibility.count(final_admin.encode()) == 1
        )
        denied("catruler_pilot", wrong_post, "23514")
        assert catalog() == raw_admin and admin_projection() == before_ledger
        # Pre-guard rejects property-only drift even when raw full digest is unchanged.
        fn = "catruler_admin_prep.appointment_fence_v1()"
        root(f"ALTER FUNCTION {fn} SET search_path=pg_catalog;")
        assert catalog() == raw_admin
        denied("catruler_pilot", compatibility, "23514")
        root(f"ALTER FUNCTION {fn} SET search_path=pg_catalog,pg_temp;")
        root(
            "ALTER TABLE catruler_admin_prep.revoked_v1 RENAME TO synthetic_revoked_backup;"
        )
        assert catalog() == raw_admin
        denied("catruler_pilot", compatibility, "23514")
        root(
            "ALTER TABLE catruler_admin_prep.synthetic_revoked_backup RENAME TO revoked_v1;"
        )
        root(compatibility)
        assert catalog() == final_admin and admin_projection() == before_ledger
        actual_identity_ready(True)
        actual_runner_ready(True)
        denied("catruler_pilot", compatibility, "23514")
        assert catalog() == final_admin
        print("COMPAT_ADMIN_THEN_TTL_RAW_GATES_FINAL_AND_ROLLBACK_PASS", flush=True)
        # Metadata and unfiltered full-catalog drift. Restore each exact own mutation.
        trigger = "admin_prep_appointment_fence_v1"
        for mutate, restore in (
            (
                f"ALTER FUNCTION {fn} SET search_path=pg_catalog;",
                f"ALTER FUNCTION {fn} SET search_path=pg_catalog,pg_temp;",
            ),
            (
                f"ALTER FUNCTION {fn} SECURITY INVOKER;",
                f"ALTER FUNCTION {fn} SECURITY DEFINER;",
            ),
            (
                f"GRANT EXECUTE ON FUNCTION {fn} TO PUBLIC;",
                f"REVOKE EXECUTE ON FUNCTION {fn} FROM PUBLIC;",
            ),
            (
                f"ALTER TABLE publication_f6.appointment DISABLE TRIGGER {trigger};",
                f"ALTER TABLE publication_f6.appointment ENABLE TRIGGER {trigger};",
            ),
            (
                f"DROP TRIGGER {trigger} ON publication_f6.appointment;",
                f"CREATE TRIGGER {trigger} BEFORE UPDATE ON publication_f6.appointment FOR EACH ROW EXECUTE FUNCTION {fn};",
            ),
            (
                f"GRANT USAGE,CREATE ON SCHEMA catruler_admin_prep TO synthetic_drift_owner; ALTER FUNCTION {fn} OWNER TO synthetic_drift_owner;",
                f"ALTER FUNCTION {fn} OWNER TO catruler_pilot; REVOKE USAGE,CREATE ON SCHEMA catruler_admin_prep FROM synthetic_drift_owner;",
            ),
        ):
            root(mutate)
            if mutate.startswith("DROP TRIGGER"):
                assert catalog() == bare
            actual_identity_ready(False)
            actual_runner_ready(False)
            root(restore)
            assert catalog() == final_admin
            actual_identity_ready(True)
            actual_runner_ready(True)
        # Required admin V1 relation names/identity/owner/private ACL must be
        # present even though the separate admin relations are not in the retention digest.
        for mutate, restore in (
            (
                "ALTER TABLE catruler_admin_prep.revoked_v1 RENAME TO synthetic_revoked_backup;",
                "ALTER TABLE catruler_admin_prep.synthetic_revoked_backup RENAME TO revoked_v1;",
            ),
            (
                "ALTER TABLE catruler_admin_prep.revoked_v1 RENAME TO synthetic_revoked_backup; CREATE VIEW catruler_admin_prep.revoked_v1 AS SELECT * FROM catruler_admin_prep.synthetic_revoked_backup;",
                "DROP VIEW catruler_admin_prep.revoked_v1; ALTER TABLE catruler_admin_prep.synthetic_revoked_backup RENAME TO revoked_v1;",
            ),
            (
                "GRANT SELECT ON catruler_admin_prep.grant_v1 TO PUBLIC;",
                "REVOKE SELECT ON catruler_admin_prep.grant_v1 FROM PUBLIC;",
            ),
            (
                "GRANT SELECT(approval) ON catruler_admin_prep.grant_v1 TO catruler_queue_worker;",
                "REVOKE SELECT(approval) ON catruler_admin_prep.grant_v1 FROM catruler_queue_worker;",
            ),
            (
                "GRANT USAGE,CREATE ON SCHEMA catruler_admin_prep TO synthetic_drift_owner; ALTER TABLE catruler_admin_prep.revoked_v1 OWNER TO synthetic_drift_owner;",
                "ALTER TABLE catruler_admin_prep.revoked_v1 OWNER TO catruler_pilot; REVOKE USAGE,CREATE ON SCHEMA catruler_admin_prep FROM synthetic_drift_owner;",
            ),
        ):
            root(mutate)
            assert catalog() == final_admin
            actual_identity_ready(False)
            actual_runner_ready(False)
            root(restore)
            assert catalog() == final_admin
            actual_identity_ready(True)
            actual_runner_ready(True)
        # Exact scoped shape also binds CHECK/key/index/append trigger definitions,
        # not only table identities or ACL. Restore the exact observed pinned state.
        original_check = scalar(
            "catruler_pilot",
            "SET search_path=pg_catalog; SELECT pg_get_constraintdef(oid,false) FROM pg_constraint WHERE conrelid='catruler_admin_prep.grant_v1'::regclass AND conname='grant_v1_model_check';",
        )
        assert original_check.startswith("CHECK")
        for mutate, restore in (
            (
                "ALTER TABLE catruler_admin_prep.grant_v1 DROP CONSTRAINT grant_v1_model_check;",
                "ALTER TABLE catruler_admin_prep.grant_v1 ADD CONSTRAINT grant_v1_model_check "
                + original_check
                + ";",
            ),
            (
                "ALTER TABLE catruler_admin_prep.grant_v1 ADD COLUMN synthetic_shape_drift integer;",
                "ALTER TABLE catruler_admin_prep.grant_v1 DROP COLUMN synthetic_shape_drift;",
            ),
            (
                "ALTER TABLE catruler_admin_prep.send_admitted_v1 DISABLE TRIGGER send_append_only;",
                "ALTER TABLE catruler_admin_prep.send_admitted_v1 ENABLE TRIGGER send_append_only;",
            ),
        ):
            root(mutate)
            assert catalog() == final_admin
            actual_identity_ready(False)
            actual_runner_ready(False)
            root(restore)
            assert catalog() == final_admin
            actual_identity_ready(True)
            actual_runner_ready(True)
        print(
            "COMPAT_ADMIN_REQUIRED_RELATION_IDENTITY_ACL_FAIL_CLOSED_PASS", flush=True
        )
        # Tampering with the runner's catalog function cannot impersonate an approved digest.
        full_schema = (SOURCE / "app/publication_queue/schema.sql").read_text()
        exact_oracle = re.search(
            r"CREATE FUNCTION publication_f6\.photo_retention_catalog_sha_v1\(\).*?\$\$;",
            full_schema,
            re.S,
        )
        assert exact_oracle
        exact_oracle = exact_oracle.group(0).replace(
            "CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1
        )
        oracle = "publication_f6.photo_retention_catalog_sha_v1()"
        root(
            f"CREATE OR REPLACE FUNCTION {oracle} RETURNS text LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$ SELECT '{final_admin}'::text $$;"
        )
        assert scalar(runner, f"SELECT {oracle};") == final_admin
        actual_identity_ready(False)
        actual_runner_ready(False)
        root(exact_oracle)
        assert catalog() == final_admin
        for mutate, restore in (
            (
                f"ALTER FUNCTION {oracle} SET search_path=pg_catalog;",
                f"ALTER FUNCTION {oracle} SET search_path=pg_catalog,pg_temp;",
            ),
            (
                f"GRANT EXECUTE ON FUNCTION {oracle} TO PUBLIC;",
                f"REVOKE EXECUTE ON FUNCTION {oracle} FROM PUBLIC;",
            ),
            (
                f"GRANT USAGE,CREATE ON SCHEMA publication_f6 TO synthetic_drift_owner; ALTER FUNCTION {oracle} OWNER TO synthetic_drift_owner;",
                f"ALTER FUNCTION {oracle} OWNER TO catruler_pilot; REVOKE USAGE,CREATE ON SCHEMA publication_f6 FROM synthetic_drift_owner;",
            ),
        ):
            root(mutate)
            actual_runner_ready(False)
            root(restore)
            assert catalog() == final_admin
            actual_runner_ready(True)
        actual_identity_ready(True)
        print("COMPAT_EXACT_TRIGGER_METADATA_MODE_AND_ORACLE_DRIFT_PASS", flush=True)
        # Both deployment orders: fresh TTL schema first, then exact admin V1+ACL and compat.
        source.sql(
            b"CREATE DATABASE catruler_queue_fresh OWNER catruler_pilot;",
            "postgres",
            step="PHOTO_RETENTION_COMPAT_FRESH_DB",
        )

        def fresh(sql):
            return direct(
                "catruler_pilot", q(sql), database="catruler_queue_fresh", timeout=30
            )

        fresh(full_schema)
        assert catalog("catruler_queue_fresh") == bare
        fresh(
            "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker; GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO catruler_queue_worker; GRANT EXECUTE ON FUNCTION publication_f6.vk_identity_read_available_v1(text,timestamptz,uuid),publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),publication_f6.finish_vk_identity_read_unknown_v1(text,timestamptz,uuid),publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) TO catruler_queue_worker;"
        )
        # Roles already created globally by the first sequence; only exact ACL body is repeated in fresh DB.
        idx = ttl_acl.index(b"GRANT USAGE ON SCHEMA publication_f6")
        fresh(b"BEGIN; SET LOCAL search_path=pg_catalog,pg_temp;" + ttl_acl[idx:])
        fresh(
            "COMMENT ON DATABASE catruler_queue_fresh IS 'synthetic-photo-retention-T01';"
        )
        actual_identity_ready(True, database="catruler_queue_fresh")
        actual_runner_ready(True, database="catruler_queue_fresh")
        fresh(original_admin)
        fresh(admin_acl)
        assert catalog("catruler_queue_fresh") == raw_admin
        actual_identity_ready(False, database="catruler_queue_fresh")
        actual_runner_ready(False, database="catruler_queue_fresh")
        fresh(compatibility)
        assert catalog("catruler_queue_fresh") == final_admin
        actual_identity_ready(True, database="catruler_queue_fresh")
        actual_runner_ready(True, database="catruler_queue_fresh")
        fresh_id = (
            fresh(
                b"SET search_path=pg_catalog;"
                + (HERE.parent / "vk-identity-catalog-v1.sql").read_bytes()
            )
            .decode()
            .strip()
        )
        assert (
            fresh_id
            == "270592677334c468319b236276f3aa02deec43403104116b69d1f127e385c212"
        )
        print("COMPAT_TTL_THEN_ADMIN_FRESH_EXACT_PASS", flush=True)
        root("INSERT INTO publication_f6.free_policy VALUES ('retention-fixture',99);")
        ordinary = seed("compat-ordinary", 300)
        target = "catruler-pilot-live"
        marked = [
            seed_admin_marked("compat-admin-exact", 301, age=32, target=target),
            seed_admin_marked(
                "compat-admin-remap", 301, age=31, remap=True, target=target
            ),
        ]
        young = seed_admin_marked("compat-admin-young", 303, age=29)
        held = seed_admin_marked("compat-admin-held", 301, age=33, target=target)
        unknown = seed_admin_marked("compat-admin-unknown", 305, state="accepted")
        invalid = [
            seed_admin_marked("compat-admin-wrong-" + wrong, 306 + i, wrong=wrong)
            for i, wrong in enumerate(("send_owner", "source", "installed"))
        ]
        for i, (field, value) in enumerate(
            (
                ("occurrence", lit(uid("wrong-admin-occurrence"))),
                ("plan_hash", lit("e" * 64)),
                ("epoch", "2"),
                ("group_id", "999"),
            )
        ):
            item = seed_admin_marked("compat-admin-wrong-" + field, 310 + i)
            corrupt_seed(
                item,
                f"UPDATE catruler_admin_prep.grant_v1 SET {field}={value} WHERE (target,due)=({lit(item['target'])},{lit(item['due'])})",
            )
            invalid.append(item)
        root(
            "INSERT INTO publication_f6.photo_retention_scope(target,enabled) SELECT name,true FROM publication_f6.target;"
        )
        root(
            f"INSERT INTO publication_f6.photo_retention_hold(target,due,occurrence,reason) VALUES({lit(held['target'])},{lit(held['due'])},{lit(held['occurrence'])},'forensic');"
        )
        before_rows = projection()
        before_admin = admin_projection()
        actual_runner_ready(True, exercise=True)
        for item in marked:
            assert receipt(item) == "purged"
            assert (
                scalar(
                    "catruler_queue_worker",
                    f"SELECT count(*) FROM publication_f6.vk_identity_confirmed WHERE (target,due)=({lit(item['target'])},{lit(item['due'])});",
                )
                == "1"
            )
        exact_unpurged(held)
        for item, expected in [
            (ordinary, "purged"),
            (young, "ineligible"),
            (unknown, "ineligible"),
        ]:
            actual = scalar(runner, slot_sql(item)).splitlines()
            assert actual == [
                "t",
                expected + "|" + ("64" if expected == "purged" else "0"),
                "t",
            ]
            if expected == "purged":
                assert receipt(item) == "purged"
                assert (
                    scalar(
                        "catruler_queue_worker",
                        f"SELECT count(*) FROM publication_f6.vk_identity_confirmed WHERE (target,due)=({lit(item['target'])},{lit(item['due'])});",
                    )
                    == "1"
                )
            else:
                exact_unpurged(item)
        for item in invalid:
            denied(runner, slot_sql(item), "23514")
            exact_unpurged(item)
        assert projection() == before_rows and admin_projection() == before_admin
        assert (
            scalar(
                "catruler_pilot",
                "SELECT count(*) FROM publication_f6.appointment WHERE frames IS NULL AND frames_erased_at IS NOT NULL;",
            )
            == "3"
        )
        assert (
            scalar(
                "catruler_pilot",
                "SELECT count(*) FROM publication_f6.generation_item WHERE ordinal BETWEEN 1 AND 4 AND payload IS NULL AND payload_erased_at IS NOT NULL;",
            )
            == "12"
        )
        assert (
            scalar(
                "catruler_pilot",
                "SELECT count(*) FROM publication_f6.generation_item WHERE ordinal=0 AND (payload IS NULL OR payload_erased_at IS NOT NULL);",
            )
            == "0"
        )
        print(
            "COMPAT_MARKED_EXACT_REMAP_ORDINARY_AND_NEGATIVE_IDENTITY_PROJECTION_PASS",
            flush=True,
        )
        x = invalid[0]
        where = f"WHERE (target,due)=({lit(x['target'])},{lit(x['due'])})"
        denied(
            runner,
            f"UPDATE publication_f6.appointment SET frames=NULL,frames_erased_at=clock_timestamp() {where};",
            "42501",
        )
        denied(
            "catruler_pilot",
            f"SET ROLE catruler_photo_retention_owner; UPDATE publication_f6.appointment SET frames=NULL,frames_erased_at=clock_timestamp() {where};",
            "23514",
        )
        exact_unpurged(x)
        assert admin_projection() == before_admin and projection() == before_rows
        print("COMPAT_MARKED_DIRECT_FORGERY_NO_PARTIAL_EFFECT_PASS", flush=True)
        for i, phase in enumerate(("precommit", "lost_ack")):
            item = seed_admin_marked("compat-marked-cut-" + phase, 330 + i)
            root(
                f"INSERT INTO publication_f6.photo_retention_scope(target,enabled) VALUES({lit(item['target'])},true);"
            )
            admin_before_cut = admin_projection()
            rows_before_cut = projection()
            cut_fixture(item, phase, phase)
            assert (
                admin_projection() == admin_before_cut
                and projection() == rows_before_cut
            )
        assert before_socket == socket_scope()
        print("COMPAT_MARKED_REAL_ROLLBACK_POSTCOMMIT_CUT_READBACK_PASS", flush=True)
    finally:
        if CID:
            verify(CID)
            resource = (
                raw(
                    "exec",
                    CID,
                    "/bin/sh",
                    "-c",
                    "cat /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.events",
                )
                .decode()
                .splitlines()
            )
            peak, maximum = map(int, resource[:2])
            events = dict(x.split() for x in resource[2:])
            assert (
                0 < peak <= maximum == 805306368
                and set(events)
                == {
                    "low",
                    "high",
                    "max",
                    "oom",
                    "oom_kill",
                    "oom_group_kill",
                    "sock_throttled",
                }
                and set(events.values()) == {"0"}
            )
            print("OWNED_COMPAT_RESOURCE", peak, maximum, events, flush=True)
            raw("rm", "--force", CID)
            assert (
                not raw("ps", "-aq", "--filter", "id=" + CID).strip()
                and not raw("ps", "-aq", "--filter", "label=" + LABEL).strip()
                and NAME
                not in raw("ps", "-a", "--format", "{{.Names}}").decode().splitlines()
            )
            print("OWNED_COMPAT_FIXTURE_REMOVED", flush=True)
        elif (
            raw("ps", "-aq", "--filter", "label=" + LABEL).strip()
            or NAME in raw("ps", "-a", "--format", "{{.Names}}").decode().splitlines()
        ):
            raise RuntimeError("OWNED_COMPAT_START_UNKNOWN_PRESERVED")
        os.close(fd)
        if SOCK.exists():
            assert not any(SOCK.iterdir())
            SOCK.rmdir()
        if (OUT / "cid").exists():
            (OUT / "cid").unlink()
        assert not any(OUT.iterdir())
        OUT.rmdir()
        print("OWNED_COMPAT_SCRATCH_ABSENT", flush=True)

elif sys.argv[2] == "wall-alias-fix":
    source = None
    try:
        source = start()
        p.final_postmaster(source, "0" * 18)
        source.sql(
            b"CREATE ROLE catruler_queue_admin LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE catruler_queue_worker LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE synthetic_drift_owner NOLOGIN NOINHERIT; CREATE DATABASE catruler_queue OWNER catruler_pilot;",
            "postgres",
            step="PHOTO_RETENTION_COMPAT_DB",
        )
        source.sql(
            b"COMMENT ON DATABASE catruler_queue IS 'synthetic-photo-retention-T01';",
            "postgres",
            step="SYNTHETIC_COMPAT_MARKER",
        )
        root(baseline)
        root(
            "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker; GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO catruler_queue_worker; GRANT EXECUTE ON FUNCTION publication_f6.vk_identity_read_available_v1(text,timestamptz,uuid),publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),publication_f6.finish_vk_identity_read_unknown_v1(text,timestamptz,uuid),publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) TO catruler_queue_worker;"
        )
        original_admin = (HERE.parent / "admin-prep/v1.sql").read_bytes()
        admin_acl = (
            (HERE.parent / "admin-prep/v1-acl.sql")
            .read_text()
            .replace(":'queue_worker'", "'catruler_queue_worker'")
            .replace(':"queue_worker"', '"catruler_queue_worker"')
        )
        ttl = (HERE.parent / "photo-retention-v1.sql").read_bytes()
        ttl_acl = (HERE.parent / "photo-retention-acl-v1.sql").read_bytes()
        compatibility = (
            HERE.parent / "photo-retention-admin-compat-v1.sql"
        ).read_bytes()
        bare = "dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de"
        raw_admin = "fc85c4bbb77f21312b7a4334a59b14c81826b011582d6bce4c05f6911417e5aa"
        final_admin = "756bf8309d24fe306c87a02dc78ba5439d495a423947e5677999f4151c72cc49"
        runner = "catruler_photo_retention_runner"
        before_socket = socket_scope()
        assert (
            catalog()
            == "d3230458d4a696dbe435a579ddc1cbb1962f8e98894c1d479f7a51a16bb61a66"
        )
        actual_identity_ready(True)
        root(original_admin)
        root(admin_acl)
        assert (
            catalog()
            == "8238092528c09b973cf5a530f391397cddd77a0901928f64c2b0cc72815330ed"
        )
        actual_identity_ready(True)
        # Unmodified admin V1 remains operational before TTL; exact TTL guard allows this overlay.
        root(ttl)
        root(ttl_acl)
        assert catalog() == raw_admin
        actual_identity_ready(False)
        actual_runner_ready(False)
        assert before_socket == socket_scope()
        root(compatibility)
        assert catalog() == final_admin
        actual_identity_ready(True)
        actual_runner_ready(True)
        # The previous exact incompatible final pin is not authority after the fix.
        fixed_function = re.search(
            rb"CREATE OR REPLACE FUNCTION catruler_admin_prep\.appointment_fence_v1\(\).*? AS \$\$(.*?)\$\$;",
            compatibility,
            re.S,
        )
        assert fixed_function is not None
        previous_function, changes = re.subn(
            rb"\bretention_receipt\b", b"r", fixed_function.group(0)
        )
        previous_body = re.sub(rb"\bretention_receipt\b", b"r", fixed_function.group(1))
        assert (
            changes == 14
            and sha(previous_body)
            == "855a4d925b1a721c2aeda13ef30ba6eb0bb57068876e88cee6f36ddf38ee5335"
        )
        root(previous_function)
        assert (
            catalog()
            == "81ce25f03156ee874c6ad72751118bd61f5e4d626bdcac54821660900f14ebf0"
        )
        actual_identity_ready(False)
        actual_runner_ready(False)
        root(fixed_function.group(0))
        assert catalog() == final_admin
        actual_identity_ready(True)
        actual_runner_ready(True)
        print("WALL_ALIAS_FORMER_FINAL_PIN_DENIED_PASS", flush=True)
        root(
            "GRANT SELECT(target,due,state,dispatch_started),UPDATE(state,dispatch_started) ON publication_f6.appointment TO catruler_queue_worker;"
        )
        print("WALL_ALIAS_FINAL_MIGRATION_READY_PASS", flush=True)
        target = lit("synthetic-wall-alias")
        due = (
            lit(
                scalar(
                    "catruler_pilot",
                    "SELECT (clock_timestamp()-interval '10 seconds')::text;",
                )
            )
            + "::timestamptz"
        )
        prep = f"({due}-interval '10 minutes')"
        lease = f"({due}+interval '2 minutes')"
        deadline = f"({due}+interval '5 minutes')"
        approval, occ, owner, prep_owner, attempt = map(
            lambda x: lit(uid("wall-alias-" + x)),
            ("approval", "occ", "owner", "prep", "attempt"),
        )
        plan = "a" * 64
        hashes = [sha(bytes([i]) * 8) for i in range(1, 5)]
        frame_sql = (
            "ARRAY["
            + ",".join(f"decode(repeat('{i:02x}',8),'hex')" for i in range(1, 5))
            + "]"
        )
        hash_sql = "ARRAY[" + ",".join(lit(h) for h in hashes) + "]"
        assert (
            scalar(
                "catruler_pilot",
                f"SELECT ({prep} AT TIME ZONE 'UTC')::date=({due} AT TIME ZONE 'UTC')::date AND ({deadline} AT TIME ZONE 'UTC')::date=({due} AT TIME ZONE 'UTC')::date;",
            )
            == "t"
        )
        sql = f"""BEGIN; SET LOCAL session_replication_role=replica; SET LOCAL TIME ZONE 'UTC';
        INSERT INTO publication_f6.free_policy VALUES ('retention-fixture',99) ON CONFLICT DO NOTHING;
        INSERT INTO publication_f6.target(name,epoch,bridge_fixture,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES({target},1,false,true,true,true,'retention-fixture','free-synthetic',399);
        INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state,owner,epoch,lease_until,prep_attempts,caption,frames,frame_hashes,prepare_started,dispatch_started,wall_group_id) VALUES({target},{due},{prep},{deadline},'uploading',{owner},1,{lease},1,'synthetic wall alias',{frame_sql},{hash_sql},true,false,399);
        INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled) VALUES({target},{due},'{plan}',true);
        INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence) VALUES({target},{due},{prep},{deadline},'{plan}',1,{occ});
        INSERT INTO publication_f6.vk_identity_policy VALUES({target},{due},'{plan}',{occ},1,'{'b'*40}','{'c'*40}','sha256:{'d'*64}');
        INSERT INTO publication_f6.vk_run VALUES({target},{due},{attempt},{lease},{owner},1,399,'{sha(b'synthetic wall alias')}');
        INSERT INTO catruler_admin_prep.grant_v1 VALUES({approval},{occ},{target},{due},{prep},{deadline},1,399,'{'a'*32}','cf_flux_klein','{'b'*40}','sha256:{'d'*64}','{'f'*64}','{plan}','catruler_queue_worker',({due} AT TIME ZONE 'UTC')::date,{deadline},{prep}-interval '1 minute','catruler_queue_admin');
        INSERT INTO catruler_admin_prep.consumed_v1 VALUES({approval},{prep_owner},{prep}+interval '1 minute',{due},1);
        INSERT INTO catruler_admin_prep.send_admitted_v1 VALUES({approval},{owner},{due},2);
        """
        for i, h in enumerate(hashes, 1):
            sql += f"INSERT INTO publication_f6.vk_item VALUES({target},{due},{i},'{h}',true,-399,{100+i},false);\nINSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch,reserved_at,finished_at,outcome,wire_started) VALUES({target},{due},'save',{i},1,{attempt},{owner},1,{due},{due},'ok',true);\n"
        root(sql + "COMMIT;")
        assert (
            scalar(
                "catruler_pilot",
                f"SELECT count(*)=4 AND bool_and(i.saved AND i.frame_hash=a.frame_hashes[i.ordinal]) FROM publication_f6.vk_item i JOIN publication_f6.vk_run r USING(target,due) JOIN publication_f6.appointment a USING(target,due) JOIN catruler_admin_prep.grant_v1 g USING(target,due) JOIN catruler_admin_prep.send_admitted_v1 v USING(approval) WHERE a.target={target} AND a.due={due} AND (r.owner,r.epoch,r.group_id,r.lease_until)=(a.owner,a.epoch,a.wall_group_id,a.lease_until) AND a.owner=v.vk_owner AND a.state='uploading' AND NOT a.dispatch_started AND a.lease_until>clock_timestamp() AND g.expires_at>clock_timestamp();",
            )
            == "t"
        )
        assert (
            scalar(
                "catruler_queue_worker",
                "SELECT current_user=session_user AND current_user='catruler_queue_worker' AND NOT (SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname=current_user) AND current_database()='catruler_queue' AND current_setting('server_version_num')='160013' AND inet_server_addr() IS NULL AND inet_server_port() IS NULL AND inet_client_addr() IS NULL AND inet_client_port() IS NULL AND shobj_description((SELECT oid FROM pg_database WHERE datname=current_database()),'pg_database')='synthetic-photo-retention-T01';",
            )
            == "t"
        )
        before = projection()
        ledger = admin_projection()
        transition = f"BEGIN; SET LOCAL statement_timeout='5s'; UPDATE publication_f6.appointment SET state='intent',dispatch_started=true WHERE target={target} AND due={due} RETURNING state='intent' AND dispatch_started; ROLLBACK;"
        assert scalar("catruler_queue_worker", transition) == "t"
        assert projection() == before and admin_projection() == ledger
        print("WALL_ALIAS_FIXED_FOUR_SAVED_ROLLBACK_PASS", flush=True)

        # Only synthetic seed changes; normal actual worker transition remains unmodified.
        def fixture_mutate(sql):
            root("BEGIN; SET LOCAL session_replication_role=replica;" + sql + "COMMIT;")

        for label, mutate, restore in (
            (
                "wrong-owner",
                f"UPDATE catruler_admin_prep.send_admitted_v1 SET vk_owner={lit(uid('wall-alias-wrong-owner'))} WHERE approval={approval};",
                f"UPDATE catruler_admin_prep.send_admitted_v1 SET vk_owner={owner} WHERE approval={approval};",
            ),
            (
                "three-saved",
                f"UPDATE publication_f6.vk_item SET saved=false,photo_owner=NULL,photo_id=NULL,requires_access_key=NULL WHERE target={target} AND due={due} AND ordinal=4;",
                f"UPDATE publication_f6.vk_item SET saved=true,photo_owner=-399,photo_id=104,requires_access_key=false WHERE target={target} AND due={due} AND ordinal=4;",
            ),
            (
                "no-admission",
                f"DELETE FROM catruler_admin_prep.send_admitted_v1 WHERE approval={approval};",
                f"INSERT INTO catruler_admin_prep.send_admitted_v1 VALUES({approval},{owner},{due},2);",
            ),
        ):
            fixture_mutate(mutate)
            negative_projection = projection()
            negative_ledger = admin_projection()
            denied("catruler_queue_worker", transition, "23514")
            assert (
                projection() == negative_projection
                and admin_projection() == negative_ledger
            )
            fixture_mutate(restore)
            assert projection() == before and admin_projection() == ledger
            print("WALL_ALIAS_FIXED_NEGATIVE_ROLLBACK_PASS", label, flush=True)
        assert before_socket == socket_scope()
        target = "catruler-pilot-live"
        marked = [
            seed_admin_marked("compat-admin-exact", 301, age=32, target=target),
            seed_admin_marked(
                "compat-admin-remap", 301, age=31, remap=True, target=target
            ),
        ]
        held = seed_admin_marked("compat-admin-held", 301, age=33, target=target)
        invalid = [
            seed_admin_marked("compat-admin-wrong-" + wrong, 306 + i, wrong=wrong)
            for i, wrong in enumerate(("send_owner", "source", "installed"))
        ]
        for i, (field, value) in enumerate(
            (
                ("occurrence", lit(uid("wrong-admin-occurrence"))),
                ("plan_hash", lit("e" * 64)),
                ("epoch", "2"),
                ("group_id", "999"),
            )
        ):
            item = seed_admin_marked("compat-admin-wrong-" + field, 310 + i)
            corrupt_seed(
                item,
                f"UPDATE catruler_admin_prep.grant_v1 SET {field}={value} WHERE (target,due)=({lit(item['target'])},{lit(item['due'])})",
            )
            invalid.append(item)
        root(
            "INSERT INTO publication_f6.photo_retention_scope(target,enabled) SELECT name,true FROM publication_f6.target;"
        )
        root(
            f"INSERT INTO publication_f6.photo_retention_hold(target,due,occurrence,reason) VALUES({lit(held['target'])},{lit(held['due'])},{lit(held['occurrence'])},'forensic');"
        )
        before_rows = projection()
        before_admin = admin_projection()
        actual_runner_ready(True, exercise=True)
        for item in marked:
            assert receipt(item) == "purged"
            assert (
                scalar(
                    "catruler_queue_worker",
                    f"SELECT count(*) FROM publication_f6.vk_identity_confirmed WHERE (target,due)=({lit(item['target'])},{lit(item['due'])});",
                )
                == "1"
            )
        exact_unpurged(held)
        for item in invalid:
            denied(runner, slot_sql(item), "23514")
            exact_unpurged(item)
        assert projection() == before_rows and admin_projection() == before_admin
        assert (
            scalar(
                "catruler_pilot",
                "SELECT count(*) FROM publication_f6.appointment WHERE frames IS NULL AND frames_erased_at IS NOT NULL;",
            )
            == "2"
        )
        assert (
            scalar(
                "catruler_pilot",
                "SELECT count(*) FROM publication_f6.generation_item WHERE ordinal BETWEEN 1 AND 4 AND payload IS NULL AND payload_erased_at IS NOT NULL;",
            )
            == "8"
        )
        assert (
            scalar(
                "catruler_pilot",
                "SELECT count(*) FROM publication_f6.generation_item WHERE ordinal=0 AND (payload IS NULL OR payload_erased_at IS NOT NULL);",
            )
            == "0"
        )
        print(
            "WALL_ALIAS_MARKED_EXACT_REMAP_AND_NEGATIVE_IDENTITY_PROJECTION_PASS",
            flush=True,
        )
        x = invalid[0]
        where = f"WHERE (target,due)=({lit(x['target'])},{lit(x['due'])})"
        denied(
            runner,
            f"UPDATE publication_f6.appointment SET frames=NULL,frames_erased_at=clock_timestamp() {where};",
            "42501",
        )
        denied(
            "catruler_pilot",
            f"SET ROLE catruler_photo_retention_owner; UPDATE publication_f6.appointment SET frames=NULL,frames_erased_at=clock_timestamp() {where};",
            "23514",
        )
        exact_unpurged(x)
        assert admin_projection() == before_admin and projection() == before_rows
        print("WALL_ALIAS_MARKED_DIRECT_FORGERY_NO_PARTIAL_EFFECT_PASS", flush=True)
        for i, phase in enumerate(("precommit", "lost_ack")):
            item = seed_admin_marked("compat-marked-cut-" + phase, 330 + i)
            root(
                f"INSERT INTO publication_f6.photo_retention_scope(target,enabled) VALUES({lit(item['target'])},true);"
            )
            admin_before_cut = admin_projection()
            rows_before_cut = projection()
            cut_fixture(item, phase, phase)
            assert (
                admin_projection() == admin_before_cut
                and projection() == rows_before_cut
            )
        assert before_socket == socket_scope()
        print(
            "WALL_ALIAS_MARKED_REAL_ROLLBACK_POSTCOMMIT_CUT_READBACK_PASS", flush=True
        )
    finally:
        if CID:
            verify(CID)
            resource = (
                raw(
                    "exec",
                    CID,
                    "/bin/sh",
                    "-c",
                    "cat /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.events",
                )
                .decode()
                .splitlines()
            )
            peak, maximum = map(int, resource[:2])
            events = dict(x.split() for x in resource[2:])
            assert (
                0 < peak <= maximum == 805306368
                and set(events)
                == {
                    "low",
                    "high",
                    "max",
                    "oom",
                    "oom_kill",
                    "oom_group_kill",
                    "sock_throttled",
                }
                and set(events.values()) == {"0"}
            )
            print("OWNED_COMPAT_RESOURCE", peak, maximum, events, flush=True)
            raw("rm", "--force", CID)
            assert (
                not raw("ps", "-aq", "--filter", "id=" + CID).strip()
                and not raw("ps", "-aq", "--filter", "label=" + LABEL).strip()
                and NAME
                not in raw("ps", "-a", "--format", "{{.Names}}").decode().splitlines()
            )
            print("OWNED_COMPAT_FIXTURE_REMOVED", flush=True)
        elif (
            raw("ps", "-aq", "--filter", "label=" + LABEL).strip()
            or NAME in raw("ps", "-a", "--format", "{{.Names}}").decode().splitlines()
        ):
            raise RuntimeError("OWNED_COMPAT_START_UNKNOWN_PRESERVED")
        os.close(fd)
        if SOCK.exists():
            assert not any(SOCK.iterdir())
            SOCK.rmdir()
        if (OUT / "cid").exists():
            (OUT / "cid").unlink()
        assert not any(OUT.iterdir())
        OUT.rmdir()
        print("OWNED_COMPAT_SCRATCH_ABSENT", flush=True)

else:
    source = None
    try:
        source = start()
        p.final_postmaster(source, "0" * 18)
        source.sql(
            b"CREATE ROLE catruler_queue_admin LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE ROLE catruler_queue_worker LOGIN NOINHERIT NOSUPERUSER NOREPLICATION NOBYPASSRLS; CREATE DATABASE catruler_queue OWNER catruler_queue_admin;",
            "postgres",
            step="PHOTO_RETENTION_DB",
        )
        admin(baseline)
        root(
            "GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_worker; GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO catruler_queue_worker; GRANT EXECUTE ON FUNCTION publication_f6.vk_identity_read_available_v1(text,timestamptz,uuid),publication_f6.reserve_vk_identity_read_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text),publication_f6.finish_vk_identity_read_unknown_v1(text,timestamptz,uuid),publication_f6.record_vk_identity_v1(text,timestamptz,uuid,uuid,uuid,integer,bigint,bigint,text,uuid,smallint,text,text,text,bytea,bigint[],text,text,text,timestamptz,timestamptz,timestamptz,timestamptz,timestamptz,integer,bigint,smallint,text) TO catruler_queue_worker;"
        )
        admin("INSERT INTO publication_f6.free_policy VALUES('retention-fixture',99);")
        assert (
            catalog()
            == "d3230458d4a696dbe435a579ddc1cbb1962f8e98894c1d479f7a51a16bb61a66"
        )
        before = socket_scope()
        actual_identity_ready(True)
        admin((HERE.parent / "photo-retention-v1.sql").read_bytes())
        root((HERE.parent / "photo-retention-acl-v1.sql").read_bytes())
        assert (
            catalog()
            == "dd7f6d560c19bf4833cd70714722875a1de591da23a07bbc8801df82e852a6de"
        )
        actual_identity_ready(True)
        root(
            "REVOKE EXECUTE ON FUNCTION publication_f6.photo_retention_archived_valid(text,timestamptz) FROM catruler_queue_worker;"
        )
        actual_identity_ready(False)
        root(
            "GRANT EXECUTE ON FUNCTION publication_f6.photo_retention_archived_valid(text,timestamptz) TO catruler_queue_worker; GRANT SELECT ON publication_f6.photo_retention_receipt TO catruler_queue_worker;"
        )
        actual_identity_ready(False)
        root(
            "REVOKE SELECT ON publication_f6.photo_retention_receipt FROM catruler_queue_worker;"
        )
        actual_identity_ready(True)
        assert socket_scope() == before
        print("ACTUAL_RUNTIME_IDENTITY_READY_OLD_NEW_DENY_DRIFT_PASS", flush=True)
        runner = "catruler_photo_retention_runner"
        # Direct SQL cannot exceed the server's 24 examined cap even when caller ignores runner limits.
        cap_item = seed("server-cap", 271, age=29)
        add_scope(cap_item)
        t = lit(cap_item["target"])
        d = lit(cap_item["due"])
        o = lit(cap_item["occurrence"])
        one = f"SELECT * FROM publication_f6.expire_photo_bytes_v1({t},{d},{o},clock_timestamp());"
        try:
            with session(runner, seconds=40) as ss:
                assert (
                    ss.exchange(
                        q(f"SELECT publication_f6.photo_retention_run_lock_v1({t});")
                    )
                    == b"t\n"
                )
                assert ss.exchange(q(one * 24)).splitlines() == [b"ineligible|0"] * 24
                ss.exchange(q(one))
        except fr.HoldError as e:
            assert str(e) == "FRAME_SQLSTATE_23514" and ss.cleanup_status in (
                "FRAME_PROCESS_EXIT_HOLD",
                "FRAME_SQLSTATE_23514",
            )
        else:
            raise AssertionError("server examined cap")
        assert (
            scalar(
                "catruler_pilot",
                f"SELECT run_examined,run_purged,run_bytes FROM publication_f6.photo_retention_scope WHERE target={t};",
            )
            == "24|0|0"
        )
        exact_unpurged(cap_item)
        print("T10_SERVER_EXAMINED_24_25_PASS", flush=True)

    finally:
        if CID:
            verify(CID)
            try:
                print(
                    "OWNED_RESOURCE_FINAL",
                    raw("exec", CID, "/bin/cat", "/sys/fs/cgroup/memory.events")
                    .decode()
                    .replace("\n", " "),
                    flush=True,
                )
            except Exception:
                print("OWNED_RESOURCE_FINAL_UNAVAILABLE", flush=True)
            raw("rm", "--force", CID)
            assert not raw("ps", "-aq", "--filter", "id=" + CID).strip()
            print("OWNED_PHOTO_RETENTION_FIXTURE_REMOVED", flush=True)
        os.close(fd)
        if SOCK.exists():
            assert not any(SOCK.iterdir())
            SOCK.rmdir()
        if (OUT / "cid").exists():
            (OUT / "cid").unlink()
        if not any(OUT.iterdir()):
            OUT.rmdir()
