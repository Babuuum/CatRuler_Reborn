#!/usr/bin/env python3
"""One explicit disposable socket-only PG16.13 test; no production sources/data."""
import hashlib
import json
import os
import re
import signal
import struct
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import fixture_pg as p
import transaction_frame_v3 as fr

D = Path(__file__).resolve().parent
S = D.parents[3]
R = FIX = D
if os.geteuid() == 0 or not __debug__:
    raise SystemExit("fixture requires unprivileged assertions")
if sys.argv[1:] not in ([], ["--combined-v4"]):
    raise SystemExit("invalid fixture arguments")

P = ("/usr/bin/podman", "--remote=false")
IMG = "sha256:667495ca2ac33180ad3690178da1bf274f481d0c43849d4c1941f0176983bd2e"
ENV = {x: os.environ[x] for x in ("HOME", "XDG_RUNTIME_DIR") if x in os.environ} | {
    "PATH": "/usr/bin:/bin",
    "LANG": "C",
}
p.ENV = ENV

OUT = Path(
    tempfile.mkdtemp(prefix="catruler-partial-prewall-B-Uy0030-pg-", dir="/dev/shm")
)
os.umask(0o077)
fd = os.open(OUT, p.ODIR)
CID = None
MARKER = "PARTIAL_PREWALL_SYNTHETIC_Uy0030"
ROLE = "catruler_queue_worker"
NAME = "catruler-partial-prewall-B-" + OUT.name.rsplit("-", 1)[-1]
LABEL = "io.catruler.partial-prewall-fixture=" + OUT.name.rsplit("-", 1)[-1]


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
        and not h["Binds"]
        and not h["PortBindings"]
        and all(
            x["Type"] == "tmpfs"
            and x["Destination"] in ("/var/lib/postgresql/data", "/var/run/postgresql")
            for x in a["Mounts"]
        )
    )


def start():
    global CID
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
            "--memory=512m",
            "--read-only",
            "--user=postgres",
            "--tmpfs",
            "/var/lib/postgresql/data:rw,nosuid,nodev,noexec,size=128m,mode=1777",
            "--tmpfs",
            "/var/run/postgresql:rw,nosuid,nodev,noexec,size=16m,mode=1777",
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


OLD_DUE = "2026-12-23 14:34+00"
DUE = "2026-12-24 16:47+00"
T = "catruler-pilot-live"
OCC = "fbbfa56d-060e-4f59-925f-0e8683ff57f4"
APP = "61b002ac-ab90-4013-8664-22f602e15516"
PLAN = "6103fcb9df52ddb131f30d641ffce513b8c82599df849e23ae2631c51c5ba14c"
PREP = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
OWNER = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
ATTEMPT = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
SYSTEMD_INVOCATION = "6ab670c0-2034-4dfb-9142-63bc23a2da74"
RUN = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
assert RUN != SYSTEMD_INVOCATION
SYN_CAPTION = "Synthetic B caption, no real content"
SYN_CAPTION_SHA = sha(SYN_CAPTION.encode())
MK = sha(MARKER.encode())


def capture_old_valid(s=None):
    sql = b"SELECT row_to_json(v)::text FROM (SELECT * FROM publication_f6.retired_control_valid WHERE due<'2026-12-24 16:47+00' ORDER BY due) v;"
    return parse(s.exchange(sql) if s else direct("catruler_pilot", sql))


def legacy(n, date, shift, missing=False):
    b = (
        (FIX / "fixture-four-legacy.sql")
        .read_text()
        .split("SELECT r.reason,count(*)", 1)[0]
        .replace("temp-archive-no-egress-rehearsal-qzasRm2V", MARKER)
        .replace("temp_upload_fixture_worker", ROLE)
        .replace("FOR n IN 1..4 LOOP", f"FOR n IN {n} LOOP")
        .replace("2026-12-20", date)
        .replace("repeat(n::text,64)", f"repeat(({shift}+n)::text,64)")
        .replace(
            "v_attest:=repeat((n+3)::text,64);",
            "v_attest:=encode(sha256(convert_to(v_due::text,'UTF8')),'hex');",
        )
    )
    if missing:
        b = b.replace(
            "  INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)\n    VALUES(v_target,v_due,v_prep,v_deadline,v_plan,1,v_occurrence);\n",
            "",
        )
    return (b + "COMMIT;").encode()


def capsule(ops, ordinal):
    h = struct.pack(
        "!B16s16sqIB",
        3,
        UUID(RUN).bytes,
        UUID(OCC).bytes,
        int(datetime(2026, 12, 24, 16, 47, tzinfo=UTC).timestamp()),
        0,
        len(ops),
    )
    out = [h]
    for op, status, fail in ops:
        marks = (1 << 6) | (1 << 7) | (1 << 8) | (1 << 9)
        if status == 200:
            marks |= (1 << 10) | (1 << 11) | (1 << 15)
        out.append(
            struct.pack(
                "!16s16sQBBBIIHBBQBB",
                UUID(ATTEMPT).bytes,
                UUID(OWNER).bytes,
                1,
                ordinal,
                1,
                op,
                190 if status == 405 else 100,
                marks,
                status,
                fail,
                0,
                0,
                0,
                0,
            )
        )
    return b"".join(out)


def seed_partial():
    diag1 = capsule([(1, 200, 0), (2, 200, 0)], 1)
    diag_s = capsule([(3, 200, 0)], 1)
    diag2 = capsule([(1, 200, 0), (2, 405, 1)], 2)
    assert [len(x) for x in (diag1, diag_s, diag2)] == [176, 111, 176]
    sql = f"""BEGIN;
 INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,state,owner,epoch,lease_until,prep_attempts,caption,frames,frame_hashes,prepare_started,dispatch_started,wall_group_id)
 SELECT '{T}','{DUE}','2026-12-24 16:37+00','2026-12-24 16:52+00','uploading','{OWNER}',1,'2026-12-24 16:49:30+00',1,'{SYN_CAPTION}',frames,ARRAY(SELECT encode(sha256(frame),'hex') FROM unnest(frames) AS x(frame)),true,false,209710041 FROM (SELECT ARRAY[decode('110001','hex'),decode('220002','hex'),decode('330003','hex'),decode('440004','hex')] AS frames) s;
 INSERT INTO publication_f6.runtime_arm VALUES('{T}','{DUE}','{PLAN}',true);
 INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence) SELECT a.target,a.due,a.prepare_at,a.deadline,r.plan_hash,a.epoch,'{OCC}' FROM publication_f6.appointment a JOIN publication_f6.runtime_arm r USING(target,due) WHERE a.due='{DUE}';
 INSERT INTO catruler_admin_prep.grant_v1(approval,occurrence,target,due,prepare_at,deadline,epoch,group_id,account,model,source_sha,installed_oci,config_hash,plan_hash,worker,utc_day,expires_at,issued_at,issuer)
 SELECT '{APP}',occurrence,target,due,prepare_at,deadline,epoch,209710041,repeat('f',32),'cf_flux_klein','cfd3adba39c861106a7ca3e8a9b2cdef3a1e1cad','sha256:6105289eeb9df8e4d7e3ef4cac9c290f37250dd706c7343c3d75d1cf3a50a67f',repeat('c',64),plan_hash,'{ROLE}','2026-12-24',deadline,prepare_at-interval '15 seconds','catruler_queue_admin' FROM publication_f6.expiry_scope WHERE due='{DUE}';
 INSERT INTO catruler_admin_prep.consumed_v1 VALUES('{APP}','{PREP}','2026-12-24 16:37:05+00','2026-12-24 16:39:30+00',txid_current());
 INSERT INTO catruler_admin_prep.send_admitted_v1 VALUES('{APP}','{OWNER}','2026-12-24 16:47:16+00',txid_current());
 INSERT INTO publication_f6.generation_item(target,due,ordinal,recipe_hash,account,prompt,route,model,seed) SELECT target,due,n,repeat('a',64),repeat('f',32),'synthetic prompt','fixture route','fixture model',CASE WHEN n>0 THEN n END FROM publication_f6.appointment CROSS JOIN generate_series(0,4)n WHERE due='{DUE}';
 UPDATE publication_f6.generation_item SET status='reserved',reserved_at='2026-12-24 16:37:06+00',utc_day='2026-12-24',reserved_owner='{PREP}' WHERE due='{DUE}';
 UPDATE publication_f6.generation_item x SET status='ready',payload=CASE WHEN x.ordinal=0 THEN convert_to(a.caption,'UTF8') ELSE a.frames[x.ordinal] END,payload_hash=CASE WHEN x.ordinal=0 THEN encode(sha256(convert_to(a.caption,'UTF8')),'hex') ELSE a.frame_hashes[x.ordinal] END FROM publication_f6.appointment a WHERE (x.target,x.due)=(a.target,a.due) AND x.due='{DUE}';
 INSERT INTO publication_f6.vk_run SELECT target,due,'{ATTEMPT}',lease_until,owner,epoch,wall_group_id,encode(sha256(convert_to(caption,'UTF8')),'hex') FROM publication_f6.appointment WHERE due='{DUE}';
 INSERT INTO publication_f6.vk_item(target,due,ordinal,frame_hash) SELECT target,due,n,frame_hashes[n] FROM publication_f6.appointment CROSS JOIN generate_series(1,4)n WHERE due='{DUE}';
 INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch,reserved_at) VALUES('{T}','{DUE}','temp',1,1,'{ATTEMPT}','{OWNER}',1,'2026-12-24 16:47:17.359207+00');
 UPDATE publication_f6.vk_intent SET finished_at='2026-12-24 16:47:23.385523+00',outcome='ok',grant_outcome='ok',wire_started=true,diagnostic_reason='success',diagnostic_v3=decode('{diag1.hex()}','hex') WHERE due='{DUE}' AND stage='temp' AND ordinal=1;
 INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch,reserved_at) VALUES('{T}','{DUE}','save',1,1,'{ATTEMPT}','{OWNER}',1,'2026-12-24 16:47:23.392408+00');
 UPDATE publication_f6.vk_intent SET finished_at='2026-12-24 16:47:24.353454+00',outcome='ok',wire_started=true,diagnostic_reason='success',diagnostic_v3=decode('{diag_s.hex()}','hex') WHERE due='{DUE}' AND stage='save';
 UPDATE publication_f6.vk_item SET saved=true,photo_owner=-123456,photo_id=321,requires_access_key=false WHERE due='{DUE}' AND ordinal=1;
 INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch,reserved_at) VALUES('{T}','{DUE}','temp',2,1,'{ATTEMPT}','{OWNER}',1,'2026-12-24 16:47:25.13313+00');
 UPDATE publication_f6.vk_intent SET finished_at='2026-12-24 16:47:26.227413+00',outcome='unknown',grant_outcome='ok',wire_started=true,diagnostic_reason='ambiguous',diagnostic_v3=decode('{diag2.hex()}','hex') WHERE due='{DUE}' AND stage='temp' AND ordinal=2;
 UPDATE publication_f6.appointment SET state='upload_unknown' WHERE due='{DUE}';
 INSERT INTO publication_f6.event(target,due,at,kind) VALUES('{T}','{DUE}','2026-12-24 16:36:59+00','scheduled'),('{T}','{DUE}','2026-12-24 16:37:05+00','preparing'),('{T}','{DUE}','2026-12-24 16:37:06+00','prepare_started'),('{T}','{DUE}','2026-12-24 16:38:00+00','ready'),('{T}','{DUE}','2026-12-24 16:47:16+00','uploading'),('{T}','{DUE}','2026-12-24 16:47:26.227413+00','upload_unknown'); COMMIT;"""
    direct("catruler_pilot", q(sql))
    seq = (
        direct(
            "catruler_pilot",
            q(
                f"SELECT array_agg(seq ORDER BY seq)::text FROM publication_f6.event WHERE due='{DUE}';"
            ),
        )
        .decode()
        .strip()
    )
    return seq.strip("{}")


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
                else "NOLOGIN"
            )
            + " NOSUPERUSER NOREPLICATION NOBYPASSRLS;\n"
            for n in sorted(p.LIVE_ROLES - {"catruler_pilot"})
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


def adm_args(hist, owner="a" * 64, checker="b" * 64, restore="c" * 64):
    return q(
        f"SELECT catruler_admin_prep.admit_prewall_partial_v1(c.config_hash,c.prep_owner,c.prep_lease,c.vk_owner,c.send_lease,c.attempt,'{hist}','{owner}','{checker}','{restore}','{MK}',clock_timestamp(),clock_timestamp()+interval '90 seconds') FROM catruler_admin_prep.prewall_partial_candidate_v1 c;"
    )


def arc(owner="a" * 64, checker="b" * 64, restore="c" * 64):
    return q(
        f"SELECT catruler_admin_prep.archive_prewall_partial_v1('{owner}','{checker}','{restore}');"
    )


def confirm(owner="a" * 64, checker="b" * 64, restore="c" * 64):
    return q(
        f"SELECT catruler_admin_prep.confirm_prewall_partial_v1('{owner}','{checker}','{restore}');"
    )


def hist(s=None):
    o = q(f"SELECT catruler_admin_prep.prewall_partial_history_sha_v1('{T}','{DUE}');")
    z = (s.exchange(o) if s else direct("catruler_pilot", o)).decode().strip()
    assert re.fullmatch("[a-f0-9]{64}", z), z
    return z


CURRENT = q(
    f"SELECT catruler_admin_prep.prewall_partial_current_v1('{T}','{DUE}','{MK}');"
)
CAND = b"SELECT count(*) FROM catruler_admin_prep.prewall_partial_candidate_v1;"
VIEW = b"SELECT jsonb_build_array(pg_get_userbyid(c.relowner),c.relacl::text,c.reloptions,(SELECT jsonb_agg(jsonb_build_array(attname,attnum,format_type(atttypid,atttypmod),attacl::text) ORDER BY attnum) FROM pg_attribute WHERE attrelid=c.oid AND attnum>0 AND NOT attisdropped))::text FROM pg_class c WHERE c.oid='publication_f6.retired_control_valid'::regclass;"
source = None
try:
    source = start()
    p.final_postmaster(source, "0" * 18)
    roles = "".join(
        'CREATE ROLE "' + n + '" NOLOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS;\n'
        for n in sorted(p.LIVE_ROLES - {"catruler_pilot"})
    )
    source.sql(
        (
            roles + "CREATE DATABASE catruler_queue OWNER catruler_queue_admin;\n"
        ).encode(),
        "postgres",
        step="FIXTURE_DB",
    )
    A = S / "deploy/catruler-queue/admin-prep"
    schema = (D / "fixture-pre-v4-schema.sql").read_bytes()
    marker = b"-- BEGIN VK INTENT DIAGNOSTICS V1"
    assert schema.count(marker) == 1 and schema.rstrip().endswith(
        b"-- END VK INTENT DIAGNOSTICS V1"
    )
    source.sql(
        schema.split(marker, 1)[0], step="FIXTURE_PRE_DIAGNOSTIC_SCHEMA", timeout=30
    )
    for f in (
        A / "v1.sql",
        A / "unstarted-retirement.sql",
        A / "admin02-retirement.sql",
    ):
        source.sql(f.read_bytes(), step="FIXTURE_SCHEMA", timeout=30)
    seed = (
        (FIX / "fixture-seed-r3.sql")
        .read_text()
        .replace("temp-archive-no-egress-rehearsal-qzasRm2V", MARKER)
        .replace("temp_upload_fixture_worker", ROLE)
    )
    source.sql(seed.encode(), step="OLD_SYNTHETIC_ATTEMPT")
    source.sql(
        b"""ALTER SCHEMA publication_f6 OWNER TO catruler_queue_admin;
 ALTER TABLE publication_f6.caption_attempt OWNER TO catruler_expiry_caption_owner;
 ALTER TABLE publication_f6.expiry_scope OWNER TO catruler_expiry_owner;
 GRANT USAGE ON SCHEMA publication_f6 TO catruler_queue_expiry,catruler_expiry_owner,catruler_expiry_caption_owner;
 GRANT SELECT ON publication_f6.operator_slots TO catruler_queue_expiry;
 ALTER ROLE catruler_queue_admin LOGIN NOINHERIT; ALTER ROLE catruler_queue_worker LOGIN NOINHERIT;
 SET search_path=pg_catalog,pg_temp;
 SELECT format('ALTER %s %I.%I OWNER TO catruler_queue_admin;',CASE c.relkind WHEN 'r' THEN 'TABLE' WHEN 'v' THEN 'VIEW' WHEN 'S' THEN 'SEQUENCE' END,n.nspname,c.relname)
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_roles r ON r.oid=c.relowner WHERE n.nspname='publication_f6' AND c.relkind IN ('r','v','S') AND r.rolname='catruler_pilot' AND c.relname NOT IN ('caption_attempt','expiry_scope') ORDER BY CASE c.relkind WHEN 'r' THEN 0 WHEN 'S' THEN 1 ELSE 2 END,c.relname \\gexec
 ALTER FUNCTION publication_f6.vk_seal() OWNER TO catruler_queue_admin;
 GRANT USAGE ON SCHEMA catruler_admin_prep TO catruler_queue_admin;
 GRANT SELECT ON catruler_admin_prep.admin02_valid_v1,catruler_admin_prep.unstarted_valid_v1 TO catruler_queue_admin;""",
        step="SPLIT_OWNER_FIXTURE",
    )
    # Four historical missing-scope legal rows (prior prepublication reasons),
    # plus four other valid legacy scope rows. Preserve actual prior R3 class.
    for args in [
        ("1..2", "2026-12-19", 0, True),
        ("1..2", "2026-12-20", 2, True),
        ("3..4", "2026-12-21", 2, False),
        ("3..4", "2026-12-22", 4, False),
    ]:
        print("SYNTHETIC_LEGACY_STAGE", args, flush=True)
        out = subprocess.run(
            p.psql_args(P, CID, p.DB, "catruler_pilot"),
            input=legacy(*args),
            capture_output=True,
            env=ENV,
            timeout=20,
        )
        if out.returncode:
            print("SYNTHETIC_ONLY_SQL_ERROR", out.stderr.decode()[-1500:], flush=True)
            raise RuntimeError("SYNTHETIC_LEGACY_FIXTURE_FAILED")
    assert (
        direct(
            "catruler_queue_admin",
            b"SELECT count(*) FROM publication_f6.retired_control_valid;",
        )
        == b"8\n"
    )
    source.sql(
        (R / "prewall-temp-retirement-r2.sql").read_bytes(),
        step="EXACT_R2_SCHEMA",
        timeout=30,
    )
    source.sql(
        (R / "prewall-temp-history-guard-r3.sql").read_bytes(),
        step="EXACT_R3_GUARD",
        timeout=30,
    )
    oldadm = q(
        f"SELECT catruler_admin_prep.admit_prewall_temp_v1(c.config_hash,c.prep_owner,c.prep_lease,c.vk_owner,c.send_lease,c.attempt,h.history_sha,repeat('a',64),repeat('b',64),repeat('e',64),'{MK}',clock_timestamp(),clock_timestamp()+interval '90 seconds') FROM catruler_admin_prep.prewall_temp_candidate_v1 c JOIN catruler_admin_prep.prewall_temp_history_v1 h USING(target,due);"
    )
    assert direct("catruler_pilot", b"SET jit=off;" + oldadm, timeout=30) == b"t\n"
    assert (
        direct(
            "catruler_queue_admin",
            b"SET jit=off;SELECT catruler_admin_prep.archive_prewall_temp_v1(repeat('a',64),repeat('b',64),repeat('e',64));",
            timeout=30,
        )
        == b"t\n"
    )
    assert (
        direct(
            "catruler_queue_admin",
            b"SET jit=off;SELECT count(*) FROM publication_f6.retired_control_valid;",
        )
        == b"9\n"
    )
    # Recreate exact cfd3 native diagnostic schema as authentic incumbent owner.
    direct(
        "catruler_queue_admin",
        (S / "deploy/catruler-queue/vk-intent-diagnostics-v1.sql").read_bytes(),
        timeout=30,
    )
    direct(
        "catruler_queue_admin",
        b"GRANT INSERT ON publication_f6.vk_verify_observation TO catruler_queue_worker;",
    )
    seq = seed_partial()
    print("B12_SYNTHETIC_EVENT_IDS", seq, flush=True)
    assert (
        direct(
            "catruler_pilot",
            b"SELECT count(*) FROM publication_f6.vk_item WHERE due='2026-12-24 16:47+00' AND saved;",
        )
        == b"1\n"
    )
    # Synthetic caption, event IDs and runtime capsule digests only;
    # systemd and diagnostic invocation are intentionally distinct.
    prod = (A / "partial-prewall-retirement.sql").read_bytes()
    assert (
        prod.count(b"7d1109ea96349e61168a55df1450c599b9302735b79dfd180c30f7171d2c6b11")
        == 1
        and prod.count(b"ARRAY[27,28,29,30,31,32]::bigint[]") == 1
        and prod.count(b"(a.target,a.due,32)") == 1
    )
    fixture = (
        prod.replace(
            b"7d1109ea96349e61168a55df1450c599b9302735b79dfd180c30f7171d2c6b11",
            SYN_CAPTION_SHA.encode(),
        )
        .replace(
            b"ARRAY[27,28,29,30,31,32]::bigint[]", q("ARRAY[" + seq + "]::bigint[]")
        )
        .replace(
            b"(a.target,a.due,32)", q("(a.target,a.due," + seq.split(",")[-1] + ")")
        )
    )
    expected_runtime = {
        "247a2faf51a2c3650d4592f0adf07982a5afd0a128f1913b6ffa761ee1088341": sha(
            UUID(RUN).bytes
        ),
        "39255495dbd172d41a660511f87859fe9bc53caecbbc40f0fabe7f7e20111a71": sha(
            capsule([(1, 200, 0), (2, 200, 0)], 1)
        ),
        "71921b95c3e2f78993d8bac4c73c6c040829518d51ac722eeb7c66d51044f54d": sha(
            capsule([(3, 200, 0)], 1)
        ),
        "b9db32ec640049caf03294d8b8d71bde71a7503ad44ff3c9f2b7e644ff51a722": sha(
            capsule([(1, 200, 0), (2, 405, 1)], 2)
        ),
    }
    for actual_digest, synthetic_digest in expected_runtime.items():
        assert fixture.count(actual_digest.encode()) == (
            3
            if actual_digest
            == "247a2faf51a2c3650d4592f0adf07982a5afd0a128f1913b6ffa761ee1088341"
            else 1
        )
        fixture = fixture.replace(actual_digest.encode(), synthetic_digest.encode())
    assert fixture != prod
    print(
        "B11_FIXTURE_ONLY_SUBSTITUTIONS caption_sha,event_ids,runtime_header_and_capsules; PROD_SHA",
        sha(prod),
        "FIXTURE_SHA",
        sha(fixture),
        flush=True,
    )
    before_cat = capture(CAT)
    before_rows = capture(ROWS)
    prior = capture_old_valid()
    assert len(prior) == 9
    vmeta = direct("catruler_pilot", VIEW)
    assert (
        direct(
            "catruler_pilot",
            b"SELECT count(*) FROM publication_f6.runtime_arm a JOIN publication_f6.retired_control_valid v USING(target,due,plan_hash) LEFT JOIN publication_f6.expiry_scope q USING(target,due,plan_hash) WHERE q.due IS NULL AND NOT a.enabled;",
        )
        == b"4\n"
    )
    synthetic_restore_proof(before_cat, before_rows)

    def prove_ddl(cat, rows):
        a, b = cmap(before_cat), cmap(cat)
        assert set(a) <= set(b)
        changed = {k for k in a if a[k] != b[k]}
        assert changed == {
            ("relation", "publication_f6", "retired_control_valid"),
            (
                "constraint",
                "publication_f6",
                "retired_control",
                "retired_control_reason_check",
            ),
        }, changed
        assert (
            a[("relation", "publication_f6", "retired_control_valid")]["viewmeta"]
            == b[("relation", "publication_f6", "retired_control_valid")]["viewmeta"]
        )
        added = set(b) - set(a)
        assert added and all(
            k[1] == "catruler_admin_prep" and ("prewall_partial_" in str(k))
            for k in added
        ), added
        x, y = rmap(before_rows), rmap(rows)
        new = {
            "catruler_admin_prep.prewall_partial_admission_v1",
            "catruler_admin_prep.prewall_partial_archive_v1",
        }
        assert (
            set(y) - set(x) == new
            and all(y[k] == v for k, v in x.items())
            and all(y[k]["rows"] == 0 for k in new)
        )
        return {
            "added_count": len(added),
            "replaced": sorted(changed),
            "new_empty": sorted(new),
        }

    assert (
        sha(prod) == "f1e8ae5f932cdc374c6ee8b2fc37a28c3b5c48dbafc44f3115783342c320cad7"
        and sha(fixture)
        == "6ac8fab2cbff7477e31850f23fd8291685d031f880b6c87860859a4d562b2e5d"
        and fixture.endswith(b"\nCOMMIT;\n")
        and fixture.count(b"\nCOMMIT;\n") == 1
    )
    # Exact product DDL catalog oracle uses actual incident constants unchanged;
    # candidate is intentionally false in synthetic data (no actual capsule/caption/IDs).
    with session() as so:
        assert so.exchange(prod[: -len(b"COMMIT;\n")]) == b""
        pc = parse(so.exchange(CAT))
        pr = parse(so.exchange(ROWS))
        prove_ddl(pc, pr)
        assert (
            so.exchange(CAND) == b"0\n"
            and capture_old_valid(so) == prior
            and so.exchange(VIEW) == vmeta
        )
        a, b = cmap(before_cat), cmap(pc)
        x, y = rmap(before_rows), rmap(pr)
        oracle_exact = {
            "added": sorted((b[k] for k in set(b) - set(a)), key=lambda z: z["key"]),
            "replaced": [
                {"key": list(k), "before": a[k], "after": b[k]}
                for k in sorted(a)
                if a[k] != b[k]
            ],
            "new_empty_tables": [y[k] for k in sorted(set(y) - set(x))],
        }
        so.rollback()
    oracle_file = D / "catalog-oracle.json"
    raworacle = compact(oracle_exact)
    assert oracle_file.read_bytes() == raworacle
    print("B16_EXACT_PROD_CATALOG_ORACLE", len(raworacle), sha(raworacle), flush=True)
    body = fixture[: -len(b"COMMIT;\n")]
    # Isolated fixture-only syntax diagnostic. Exact body and rollback, never apply live.
    z = subprocess.run(
        p.psql_args(P, CID, p.DB, "catruler_pilot"),
        input=body + b"\nROLLBACK;\n",
        capture_output=True,
        env=ENV,
        timeout=30,
    )
    if z.returncode:
        print("SYNTHETIC_ONLY_DDL_ERROR", z.stderr.decode()[-1500:], flush=True)
        raise RuntimeError("SYNTHETIC_DDL_FAILED")
    with session() as s:
        assert s.exchange(body) == b""
        oracle = prove_ddl(parse(s.exchange(CAT)), parse(s.exchange(ROWS)))
        assert (
            s.exchange(VIEW) == vmeta
            and capture_old_valid(s) == prior
            and s.exchange(CAND) == b"1\n"
            and s.exchange(CURRENT) == b"t\n"
        )
        s.rollback()
    assert capture(CAT) == before_cat and capture(ROWS) == before_rows
    print("B16_DDL_PRECOMMIT_ROLLBACK_PASS", oracle, flush=True)
    cut("ddl-marker", "catruler_pilot", [], "marker")
    assert capture(CAT) == before_cat and capture(ROWS) == before_rows
    cut("ddl-pending", "catruler_pilot", [(body, b"")], "pending")
    assert capture(CAT) == before_cat and capture(ROWS) == before_rows
    cut("ddl-lost-ack", "catruler_pilot", [(body, b"")], "lost_ack")
    assert (
        prove_ddl(capture(CAT), capture(ROWS)) == oracle
        and capture_old_valid() == prior
    )
    print("B16_DDL_ADDITIVE_PRIOR_EXACT_NINE_AND_EMPTY_NEW_TABLES_PASS", flush=True)
    # Actual distinct role boundaries; private witness reads denied.
    for role in ("catruler_queue_admin", "catruler_queue_worker"):
        for table in (
            "prewall_partial_admission_v1",
            "prewall_partial_archive_v1",
            "prewall_partial_candidate_v1",
            "prewall_partial_history_v1",
        ):
            try:
                with session(role) as s:
                    s.exchange(
                        q("SELECT count(*) FROM catruler_admin_prep." + table + ";")
                    )
            except fr.HoldError as e:
                assert e.args == ("FRAME_SQLSTATE_42501",), (role, table, e.args)
            else:
                raise AssertionError(("PRIVATE_READ", role, table))
        if role == "catruler_queue_worker":
            try:
                with session(role) as s:
                    s.exchange(arc())
            except fr.HoldError as e:
                assert e.args == ("FRAME_SQLSTATE_42501",), e.args
            else:
                raise AssertionError("WORKER_ARCHIVE_EXECUTE")
    assert (
        direct(
            "catruler_queue_admin",
            b"SELECT count(*) FROM catruler_admin_prep.prewall_partial_valid_v1;",
        )
        == b"0\n"
    )
    assert (
        direct(
            "catruler_pilot",
            b"SELECT count(*) FROM pg_class c CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) a WHERE c.relnamespace='catruler_admin_prep'::regnamespace AND c.relname LIKE 'prewall_partial_%' AND a.grantee<>c.relowner;",
        )
        == b"1\n"
    )
    print(
        "B14_SPLIT_ROLE_PRIVATE_AND_WORKER_DENIED_MINIMAL_VALIDITY_SELECT_PASS",
        flush=True,
    )
    baseline_cat = capture(CAT)
    baseline_rows = capture(ROWS)
    actual_h = hist()
    # Isolated fixture-only tampering of sealed rows; rollback every case.
    # Saved-ref changes valid shape but must alter the pinned history digest.
    neg = {
        "SAVED_REF": (
            f"ALTER TABLE publication_f6.vk_item DISABLE TRIGGER vk_item_sealed; UPDATE publication_f6.vk_item SET photo_id=322 WHERE due='{DUE}' AND ordinal=1;",
            True,
        ),
        "UNSAVED_REF": (
            f"ALTER TABLE publication_f6.vk_item DISABLE TRIGGER vk_item_sealed; UPDATE publication_f6.vk_item SET saved=false,photo_owner=NULL,photo_id=NULL,requires_access_key=NULL WHERE due='{DUE}' AND ordinal=1;",
            False,
        ),
        "SECOND_SAVED": (
            f"ALTER TABLE publication_f6.vk_item DISABLE TRIGGER vk_item_sealed; UPDATE publication_f6.vk_item SET saved=true,photo_owner=-123456,photo_id=999,requires_access_key=false WHERE due='{DUE}' AND ordinal=2;",
            False,
        ),
        "CAPSULE_WRONG_STATUS": (
            f"ALTER TABLE publication_f6.vk_intent DISABLE TRIGGER vk_intent_sealed; UPDATE publication_f6.vk_intent SET diagnostic_v3=set_byte(diagnostic_v3,163,148) WHERE due='{DUE}' AND stage='temp' AND ordinal=2;",
            False,
        ),
        "CAPSULE_WRONG_ASSOCIATION": (
            f"ALTER TABLE publication_f6.vk_intent DISABLE TRIGGER vk_intent_sealed; UPDATE publication_f6.vk_intent SET diagnostic_v3=set_byte(diagnostic_v3,87,2) WHERE due='{DUE}' AND stage='temp' AND ordinal=2;",
            False,
        ),
        "CAPSULE_SAME_PATTERN_DIFFERENT_HASH": (
            f"ALTER TABLE publication_f6.vk_intent DISABLE TRIGGER vk_intent_sealed; UPDATE publication_f6.vk_intent SET diagnostic_v3=set_byte(diagnostic_v3,92,101) WHERE due='{DUE}' AND stage='temp' AND ordinal=1;",
            False,
        ),
        "CAPSULE_HEADER_SYSTEMD_NOT_RUNTIME": (
            f"ALTER TABLE publication_f6.vk_intent DISABLE TRIGGER vk_intent_sealed; UPDATE publication_f6.vk_intent SET diagnostic_v3=overlay(diagnostic_v3 PLACING uuid_send('{SYSTEMD_INVOCATION}'::uuid) FROM 2 FOR 16) WHERE due='{DUE}' AND stage='temp' AND ordinal=1;",
            False,
        ),
        "CAPSULE_HEADER_OTHER_RUNTIME": (
            f"ALTER TABLE publication_f6.vk_intent DISABLE TRIGGER vk_intent_sealed; UPDATE publication_f6.vk_intent SET diagnostic_v3=set_byte(diagnostic_v3,1,get_byte(diagnostic_v3,1)#1) WHERE due='{DUE}' AND stage='save';",
            False,
        ),
        "FOREIGN_GROUP": (
            f"ALTER TABLE publication_f6.appointment DISABLE TRIGGER admin_prep_appointment_fence_v1; ALTER TABLE publication_f6.appointment DISABLE TRIGGER appointment_sealed_manifest; UPDATE publication_f6.appointment SET wall_group_id=209710042 WHERE due='{DUE}';",
            False,
        ),
        "DISPATCH_STARTED": (
            f"ALTER TABLE publication_f6.appointment DISABLE TRIGGER admin_prep_appointment_fence_v1; ALTER TABLE publication_f6.appointment DISABLE TRIGGER appointment_sealed_manifest; UPDATE publication_f6.appointment SET dispatch_started=true WHERE due='{DUE}';",
            False,
        ),
        "CAP_CONSUMED": (
            "INSERT INTO publication_f6.prep_budget VALUES(repeat('f',32),'2026-12-24',1);",
            False,
        ),
        "OLD_RETIREMENT_MISSING": (
            "DELETE FROM publication_f6.retired_control WHERE due='2026-12-19 13:00+00';",
            False,
        ),
        "OLD_ENABLED": (
            "UPDATE publication_f6.runtime_arm SET enabled=true WHERE due='2026-12-19 13:00+00';",
            False,
        ),
        "FUTURE_ARM": (
            f"INSERT INTO publication_f6.runtime_arm VALUES('{T}','2026-12-25 16:47+00',repeat('9',64),false);",
            False,
        ),
        "WALL_INTENT": (
            f"INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch,reserved_at) VALUES('{T}','{DUE}','wall',0,1,'{ATTEMPT}','{OWNER}',1,'2026-12-24 16:48+00');",
            False,
        ),
    }
    for tag, (sql, shape) in neg.items():
        with session() as s:
            assert s.exchange(B + q(sql)) == b""
            if shape:
                assert (
                    s.exchange(CAND) == b"1\n"
                    and hist(s) != actual_h
                    and s.exchange(adm_args(actual_h)) == b"f\n"
                ), tag
            else:
                assert s.exchange(CURRENT) == b"f\n" and s.exchange(
                    adm_args(actual_h)
                ) in (b"f\n", b""), tag
            s.rollback()
        print("B12_NEGATIVE_PASS", tag, flush=True)
    assert (
        capture(ROWS) == baseline_rows
        and capture(CAT) == baseline_cat
        and capture_old_valid() == prior
    )
    # Actual separate transactions; precommit rollback then commit exact once.
    with session() as s:
        assert s.exchange(B) == b"" and s.exchange(adm_args(actual_h)) == b"t\n"
        assert (
            s.exchange(
                b"SELECT count(*) FROM catruler_admin_prep.prewall_partial_admission_v1;"
            )
            == b"1\n"
        )
        s.rollback()
    assert capture(ROWS) == baseline_rows
    print("B17_ADMISSION_PRECOMMIT_ROLLBACK_PASS", flush=True)
    cut("admission-marker", "catruler_pilot", [], "marker")
    assert capture(ROWS) == baseline_rows
    cut(
        "admission-pending",
        "catruler_pilot",
        [(B, b""), (adm_args(actual_h), b"t\n")],
        "pending",
    )
    assert capture(ROWS) == baseline_rows
    with session() as blocker:
        assert blocker.exchange(B) == b""
        blocker.exchange(
            q(
                f"SELECT pg_advisory_xact_lock(publication_f6.expiry_key('{T}','{DUE}'));"
            )
        )
        with session() as attempt:
            assert (
                attempt.exchange(B) == b""
                and attempt.exchange(adm_args(actual_h)) == b"f\n"
            )
            attempt.rollback()
        blocker.rollback()
    assert capture(ROWS) == baseline_rows
    print("B17_CONCURRENT_LOCK_DENIED", flush=True)
    cut(
        "admission-lost-ack",
        "catruler_pilot",
        [(B, b""), (adm_args(actual_h), b"t\n")],
        "lost_ack",
    )
    print(
        "SYNTHETIC_NEXT_STAGE_NEW_FIXTURE_AUTHORITY_NOT_LIVE_CONTINUATION", flush=True
    )
    after_adm = capture(ROWS)
    x, y = rmap(baseline_rows), rmap(after_adm)
    assert (
        all(
            y[k] == v
            for k, v in x.items()
            if k != "catruler_admin_prep.prewall_partial_admission_v1"
        )
        and y["catruler_admin_prep.prewall_partial_admission_v1"]["rows"] == 1
    )
    print("B17_ADMISSION_COMMIT_EXACT_ONE_PASS", flush=True)
    with session("catruler_queue_admin") as s:
        assert (
            s.exchange(B) == b""
            and s.exchange(arc()) == b"t\n"
            and s.exchange(confirm()) == b"t\n"
        )
        s.rollback()
    assert capture(ROWS) == after_adm
    print("B17_ARCHIVE_PRECOMMIT_ROLLBACK_PASS", flush=True)
    cut("archive-marker", "catruler_queue_admin", [], "marker")
    assert capture(ROWS) == after_adm
    cut(
        "archive-pending",
        "catruler_queue_admin",
        [(B, b""), (arc(), b"t\n"), (confirm(), b"t\n")],
        "pending",
    )
    assert capture(ROWS) == after_adm
    # Exact archive commit, independently compare old row sets and intended delta.
    old_arm = direct(
        "catruler_pilot",
        q(
            f"SELECT row_to_json(x)::text FROM (SELECT * FROM publication_f6.runtime_arm WHERE due<>'{DUE}' ORDER BY due) x;"
        ),
    )
    old_ret = direct(
        "catruler_pilot",
        q(
            f"SELECT row_to_json(x)::text FROM (SELECT * FROM publication_f6.retired_control WHERE due<>'{DUE}' ORDER BY due) x;"
        ),
    )
    saved = direct(
        "catruler_pilot",
        q(
            f"SELECT row_to_json(x)::text FROM (SELECT * FROM publication_f6.vk_item WHERE due='{DUE}' ORDER BY ordinal) x;"
        ),
    )
    cut(
        "archive-lost-ack",
        "catruler_queue_admin",
        [
            (B, b""),
            (
                b"SELECT current_user,session_user;",
                b"catruler_queue_admin|catruler_queue_admin\n",
            ),
            (arc(), b"t\n"),
            (confirm(), b"t\n"),
        ],
        "lost_ack",
    )
    after_arc = capture(ROWS)
    x, y = rmap(after_adm), rmap(after_arc)
    changed = {
        "publication_f6.runtime_arm",
        "publication_f6.retired_control",
        "catruler_admin_prep.prewall_partial_archive_v1",
    }
    assert (
        set(x) == set(y)
        and {k for k in x if x[k] != y[k]} == changed
        and y["catruler_admin_prep.prewall_partial_archive_v1"]["rows"] == 1
        and y["publication_f6.retired_control"]["rows"]
        == x["publication_f6.retired_control"]["rows"] + 1
        and y["publication_f6.runtime_arm"]["rows"]
        == x["publication_f6.runtime_arm"]["rows"]
    )
    assert (
        capture(CAT) == baseline_cat
        and capture_old_valid() == prior
        and direct("catruler_pilot", VIEW) == vmeta
    )
    assert (
        direct(
            "catruler_pilot",
            q(
                f"SELECT row_to_json(x)::text FROM (SELECT * FROM publication_f6.runtime_arm WHERE due<>'{DUE}' ORDER BY due) x;"
            ),
        )
        == old_arm
        and direct(
            "catruler_pilot",
            q(
                f"SELECT row_to_json(x)::text FROM (SELECT * FROM publication_f6.retired_control WHERE due<>'{DUE}' ORDER BY due) x;"
            ),
        )
        == old_ret
        and direct(
            "catruler_pilot",
            q(
                f"SELECT row_to_json(x)::text FROM (SELECT * FROM publication_f6.vk_item WHERE due='{DUE}' ORDER BY ordinal) x;"
            ),
        )
        == saved
    )
    assert (
        direct(
            "catruler_queue_admin",
            b"SET jit=off;SELECT count(*) FROM publication_f6.retired_control_valid;",
        )
        == b"10\n"
        and direct(
            "catruler_pilot",
            q(f"SELECT enabled FROM publication_f6.runtime_arm WHERE due='{DUE}';"),
        )
        == b"f\n"
    )
    assert (
        direct(
            "catruler_pilot",
            q(f"SELECT state FROM publication_f6.appointment WHERE due='{DUE}';"),
        )
        == b"upload_unknown\n"
    )
    assert direct("catruler_queue_admin", b"SET jit=off;" + confirm()) == b"t\n"
    print(
        "B18_EXACT_ARCHIVE_NEW_WITNESS_ARM_FALSE_HISTORY9_TO10_SAVED_REF_AND_ALL_OTHER_ROWS_PRESERVED_PASS",
        flush=True,
    )
    # Actual source was isolated; no effect was sent. No retries after uncertain
    # commit are permitted; additional harness covers real killed clients below.
    if sys.argv[1:]:
        v4 = (S / "deploy/catruler-queue/vk-temp-diagnostics-v4.sql").read_bytes()
        assert (
            sha(v4)
            == "2484784859b3a6def897213160ad504ceb2bf2558f03eced58229e6ecc3214fb"
        )
        c0, r0 = capture(CAT), capture(ROWS)
        role_sql = b"SELECT jsonb_agg(jsonb_build_array(rolname,rolsuper,rolinherit,rolcreaterole,rolcreatedb,rolcanlogin,rolreplication,rolbypassrls) ORDER BY rolname)::text FROM pg_roles WHERE rolname LIKE 'catruler_%';"
        roles0 = direct("catruler_pilot", role_sql)
        old10 = direct(
            "catruler_pilot",
            b"SET jit=off;SELECT row_to_json(v)::text FROM (SELECT * FROM publication_f6.retired_control_valid ORDER BY due) v;",
        )
        assert len(old10.splitlines()) == 10
        direct("catruler_queue_admin", v4, timeout=30)
        c1, r1 = capture(CAT), capture(ROWS)
        a, b = cmap(c0), cmap(c1)
        assert (
            set(a) == set(b)
            and r0 == r1
            and roles0 == direct("catruler_pilot", role_sql)
        )
        changed = {k for k in a if a[k] != b[k]}
        assert changed == {
            ("constraint", "publication_f6", "vk_intent", "vk_intent_diagnostic_v1")
        }, changed
        assert (
            direct(
                "catruler_pilot",
                b"SET jit=off;SELECT row_to_json(v)::text FROM (SELECT * FROM publication_f6.retired_control_valid ORDER BY due) v;",
            )
            == old10
        )
        key = next(iter(changed))
        print(
            "B_TO_A_V4_EXACT_CATALOG_ORACLE "
            + compact({"before": a[key], "after": b[key]}).decode().strip(),
            flush=True,
        )
        print(
            "B_TO_A_V4_COMBINED_EXACT_CATALOG_SINGLE_CHECK_AND_ALL_ROWS_HISTORY10_PRESERVED_PASS",
            flush=True,
        )
    print("PARTIAL_PREWALL_PG16_CORE_PASS", flush=True)
finally:
    if CID:
        verify(CID)
        raw("rm", "--force", CID)
        assert not raw("ps", "-aq", "--filter", "id=" + CID).strip()
        print("OWNED_PARTIAL_FIXTURE_REMOVED", flush=True)
    os.close(fd)
