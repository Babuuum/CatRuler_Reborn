"""One local rootless PG16 synthetic derivative metadata schema test; no user database or archive."""

import hashlib
import json
import os
import re
import secrets
import stat
import subprocess
import sys
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

P = ("/usr/bin/podman", "--remote=false")
IMG = "sha256:667495ca2ac33180ad3690178da1bf274f481d0c43849d4c1941f0176983bd2e"
D = Path(__file__).parent
REPO = D.parents[2]
PINS = {
    "admin-prep/v1.sql": "956a42c8395d6618fd8a6a6dc02c952f8acb890d0558e484c93d3dff5a26b98b",
    "admin-prep/v1-acl.sql": "67e3cf2ab1458bed4ca5b2478d6b9b93ce475a816b2b49a1fc7bbc6ae240e1c8",
    "queue-expiry-acl.sql": "5d6596d061268027128696245c8155c2d91ae491fd4ab490c562931b0ed56430",
}
ENV = {k: os.environ[k] for k in ("HOME", "XDG_RUNTIME_DIR") if k in os.environ} | {
    "PATH": "/usr/bin:/bin",
    "LANG": "C",
    "LC_ALL": "C",
}


def need(c, t):
    if not c:
        raise RuntimeError(t)


def cmd(*args, inp=None, timeout=12, cap=16384):
    z = subprocess.run(
        (*P, *args),
        input=inp,
        capture_output=True,
        timeout=timeout,
        env=ENV,
    )
    need(
        z.returncode == 0 and len(z.stdout) <= cap,
        "LOCAL_SYNTHETIC_COMMAND_HOLD_" + args[0].upper(),
    )
    return z.stdout


def main():
    need(
        os.geteuid() != 0 and sys.argv[1:] == ["test"],
        "EXACT_LOCAL_UNPRIVILEGED",
    )
    original = (REPO / "app/publication_queue/schema.sql").read_bytes()
    marker = b"-- BEGIN PHOTO RETENTION V1"
    need(original.count(marker) == 1, "EXACT_BASELINE_MARKER")
    sql = original.split(marker)[0]
    need(
        len(sql) == 101501
        and hashlib.sha256(sql).hexdigest()
        == "558ca9fc397deec5f632408353fba4526c3740b03ae1def98feb48f3667c4033",
        "EXACT_BASELINE_SCHEMA",
    )
    scripts = {k: (D.parent / k).read_bytes() for k in PINS}
    need(
        all(hashlib.sha256(v).hexdigest() == PINS[k] for k, v in scripts.items()),
        "EXACT_OVERLAY_PINS",
    )
    catalog = (D / "catalog.sql").read_bytes()
    need(
        hashlib.sha256(catalog).hexdigest()
        == "ce771cb1135f4c58421ce496d8aa406e7f434f14797f9b8f4e59d485e44c6db3",
        "EXACT_SHARED_CATALOG_QUERY",
    )
    need(
        cmd("info", "--format", "{{.Host.Security.Rootless}}").strip() == b"true",
        "ROOTLESS_LOCAL_ONLY",
    )
    image = json.loads(cmd("image", "inspect", IMG))[0]
    need(
        image["Id"].removeprefix("sha256:") == IMG.removeprefix("sha256:"),
        "EXACT_LOCAL_NO_PULL_IMAGE",
    )
    available = next(
        int(line.split()[1]) * 1024
        for line in Path("/proc/meminfo").read_text().splitlines()
        if line.startswith("MemAvailable:")
    )
    need(available >= 1610612736, "HOST_MEMORY_GUARD")
    nonce = secrets.token_hex(8)
    name = "catruler-synthetic-derivative-v1-" + nonce
    key = "io.catruler.synthetic-derivative-v1"
    label = key + "=" + nonce
    cid = None

    def owned(c):
        a = json.loads(cmd("inspect", "--type", "container", c))[0]
        need(
            a["Id"] == c
            and a["Name"] in (name, "/" + name)
            and a["Config"]["Labels"][key] == nonce
            and a["Image"].removeprefix("sha256:") == IMG.removeprefix("sha256:"),
            "EXACT_OWNED_SYNTHETIC_ID",
        )
        return a

    def fence(c, sock, sock_anchor, parent):
        a = owned(c)
        h = a["HostConfig"]
        m = a["Mounts"]
        tmp = h.get("Tmpfs") or {}
        binds = h.get("Binds") or []
        parent_stat = parent.lstat()
        sock_stat = sock.lstat()
        size = tmp.get("/var/lib/postgresql/data", "")
        opts = size.split(",") if isinstance(size, str) else []
        gates = {
            "running": a["State"]["Running"] is True,
            "network_none": h["NetworkMode"] == "none",
            "read_only": h["ReadonlyRootfs"] is True,
            "unprivileged": h["Privileged"] is False,
            "no_ports": not h.get("PortBindings"),
            "one_owned_bind": len(binds) == 1
            and binds[0].split(":")[:2] == [str(sock), "/var/run/postgresql"],
            "exact_data_tmpfs": set(tmp) == {"/var/lib/postgresql/data"}
            and any(
                x in opts
                for x in (
                    "size=128m",
                    "size=128M",
                    "size=134217728",
                    "size=131072k",
                    "size=131072K",
                )
            )
            and all(x in opts for x in ("rw", "nosuid", "nodev", "noexec")),
            "only_owned_mounts": sum(
                x["Type"] == "bind"
                and x["Source"] == str(sock)
                and x["Destination"] == "/var/run/postgresql"
                and x.get("RW") is True
                for x in m
            )
            == 1
            and all(
                (
                    x["Type"] == "bind"
                    and x["Source"] == str(sock)
                    and x["Destination"] == "/var/run/postgresql"
                )
                or (
                    x["Type"] == "tmpfs"
                    and x["Destination"] == "/var/lib/postgresql/data"
                )
                for x in m
            ),
            "socket_inode": stat.S_ISDIR(sock_stat.st_mode)
            and (sock_stat.st_dev, sock_stat.st_ino) == sock_anchor,
            "private_parent": stat.S_ISDIR(parent_stat.st_mode)
            and parent_stat.st_uid == os.getuid()
            and stat.S_IMODE(parent_stat.st_mode) == 0o700,
        }
        print(
            json.dumps({"synthetic_inspect_gates": gates}, sort_keys=True), flush=True
        )
        need(
            all(gates.values()),
            "EXACT_SYNTHETIC_ISOLATION_"
            + ",".join(k for k, v in gates.items() if not v),
        )
        # Resource and process safety from actual owned container kernel values, not
        # equivalent-but-version-specific Podman HostConfig formatting.
        raw = cmd(
            "exec",
            c,
            "/bin/sh",
            "-c",
            'cat /sys/fs/cgroup/memory.max /sys/fs/cgroup/pids.max; grep -E "^(CapEff|NoNewPrivs):" /proc/self/status',
            timeout=5,
            cap=256,
        )
        lines = raw.decode("ascii").splitlines()
        fields = dict(line.split(":", 1) for line in lines[2:])
        resource = {
            "memory_exact": len(lines) == 4 and lines[0] == "805306368",
            "pids_exact": len(lines) == 4 and lines[1] == "64",
            "effective_caps_zero": fields.get("CapEff", "").strip()
            == "0000000000000000",
            "no_new_privs": fields.get("NoNewPrivs", "").strip() == "1",
        }
        print(
            json.dumps({"synthetic_resource_gates": resource}, sort_keys=True),
            flush=True,
        )
        need(
            all(resource.values()),
            "EXACT_SYNTHETIC_RESOURCE_"
            + ",".join(k for k, v in resource.items() if not v),
        )

    result = None
    cleanup = False
    dispatched = False
    with tempfile.TemporaryDirectory(
        prefix="catruler-synthetic-derivative-v1-r2-", dir="/dev/shm"
    ) as tmp:
        parent = Path(tmp)
        cf = parent / "cid"
        sock = parent / "private-pg-socket"
        sock.mkdir(mode=0o700)
        os.chmod(sock, 0o777)
        st = sock.lstat()
        sock_anchor = (st.st_dev, st.st_ino)
        need(
            stat.S_IMODE(parent.stat().st_mode) == 0o700
            and parent.stat().st_uid == os.getuid()
            and st.st_uid == os.getuid()
            and stat.S_IMODE(st.st_mode) == 0o777,
            "EXACT_PRIVATE_CID_SOCKET_DIRECTORY",
        )
        try:
            dispatched = True
            raw = cmd(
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
                "--memory=768m",
                "--read-only",
                "--user=postgres",
                "--tmpfs",
                "/var/lib/postgresql/data:rw,nosuid,nodev,noexec,size=128m,mode=1777",
                "--volume",
                str(sock) + ":/var/run/postgresql:rw,Z,U",
                "--cidfile",
                str(cf),
                "--env=PGDATA=/var/lib/postgresql/data/synthetic",
                "--env=POSTGRES_USER=cancellation_fixture_owner",
                "--env=POSTGRES_DB=cancellation_fixture",
                "--env=POSTGRES_HOST_AUTH_METHOD=trust",
                "--env=POSTGRES_INITDB_ARGS=--locale=C --encoding=UTF8",
                IMG,
                "-c",
                "listen_addresses=",
                timeout=35,
            )
            cid = raw.decode("ascii").strip()
            need(
                re.fullmatch("[a-f0-9]{64}", cid) is not None
                and cf.read_text().strip() == cid,
                "EXACT_OWNED_CID",
            )
            fence(cid, sock, sock_anchor, parent)
            prefix = (
                "exec",
                "-i",
                cid,
                "/usr/local/bin/psql",
                "-w",
                "-h",
                "/var/run/postgresql",
                "-p",
                "5432",
                "-U",
                "cancellation_fixture_owner",
                "--dbname=cancellation_fixture",
                "-X",
                "-qAt",
                "-v",
                "ON_ERROR_STOP=1",
            )
            deadline = time.monotonic() + 15
            while True:
                try:
                    v = cmd(
                        *prefix,
                        inp=b"SELECT current_setting('server_version_num'),inet_client_addr() IS NULL AND inet_server_addr() IS NULL;\n",
                        timeout=3,
                        cap=128,
                    )
                    break
                except RuntimeError:
                    need(time.monotonic() < deadline, "SYNTHETIC_READY_TIMEOUT")
                    time.sleep(0.4)
            need(v.strip() == b"160013|t", "EXACT_PG16_13_PRIVATE_SOCKET")
            fence(cid, sock, sock_anchor, parent)

            def pg(data, timeout=20, expect=None):
                z = subprocess.run(
                    (
                        *P,
                        *prefix,
                        "-v",
                        "queue_worker=catruler_queue_worker",
                        "-v",
                        "VERBOSITY=verbose",
                    ),
                    input=data,
                    capture_output=True,
                    timeout=timeout,
                    env=ENV,
                )
                if expect is not None:
                    need(
                        z.returncode != 0 and expect in z.stderr,
                        "LOCAL_SYNTHETIC_EXPECTED_REJECTION",
                    )
                    return b""
                if z.returncode != 0:
                    # Only locally generated SQL/fixture values; bounded errors for diagnostics.
                    print(
                        z.stderr.decode("utf-8", "replace")[-1600:],
                        file=sys.stderr,
                        flush=True,
                    )
                    raise RuntimeError("LOCAL_SYNTHETIC_SQL_HOLD")
                need(len(z.stdout) < 1048576, "LOCAL_SYNTHETIC_SQL_LIMIT")
                return z.stdout

            session = b"SET search_path=pg_catalog,pg_temp; SET timezone='UTC';\n"
            pg(sql)
            pg(
                b"CREATE ROLE catruler_queue_admin LOGIN NOINHERIT; CREATE ROLE catruler_queue_worker LOGIN NOINHERIT; CREATE ROLE catruler_queue_expiry LOGIN NOINHERIT;"
            )
            pg(scripts["admin-prep/v1.sql"])
            pg(scripts["admin-prep/v1-acl.sql"])
            pg(scripts["queue-expiry-acl.sql"])
            digest = pg(session + catalog).decode().strip()
            need(
                re.fullmatch("[a-f0-9]{64}", digest) is not None,
                "EXACT_BASELINE_DIGEST",
            )
            print(
                json.dumps(
                    {
                        "baseline_catalog_sha256": digest,
                        "baseline_sql_sha256": hashlib.sha256(sql).hexdigest(),
                        "catalog_query_sha256": hashlib.sha256(catalog).hexdigest(),
                    },
                    sort_keys=True,
                ),
                flush=True,
            )
            need(
                digest
                == "cb9d789068b269f2896fb98400755a569728ec8fd889dd10c2c2dfcfbad016e7",
                "EXACT_INDEPENDENT_BASELINE_PIN",
            )
            # Existing DB recording routines, synthetic refs only. No transport calls.
            pg((D / "seed.sql").read_bytes(), timeout=30)
            need(
                pg(session + catalog).decode().strip() == digest,
                "EXACT_PREFLIGHT_CATALOG_AFTER_SYNTHETIC_HISTORY",
            )
            final = b"SELECT encode(sha256(convert_to(jsonb_agg(item ORDER BY item::text COLLATE \"C\")::text,'UTF8')),'hex') FROM objects;"
            need(catalog.count(final) == 1, "EXACT_CATALOG_QUERY_SUFFIX")
            catalog_rows = catalog.replace(
                final,
                b'SELECT item::text FROM objects ORDER BY item::text COLLATE "C";',
            )

            def catalog_snapshot():
                return Counter(pg(session + catalog_rows).decode().splitlines())

            def row_snapshot():
                # Only hashes of local synthetic old table contents; no raw payload output.
                return pg(
                    session
                    + b"""SELECT format('SELECT %L, count(*), encode(sha256(convert_to(coalesce(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text COLLATE "C")::text,''[]''),''UTF8'')),''hex'') FROM %I.%I t;',n.nspname||'.'||c.relname,n.nspname,c.relname)
             FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname IN ('publication_f6','catruler_admin_prep') AND c.relkind='r' AND c.relname NOT LIKE 'derivative_%' ORDER BY n.nspname,c.relname \\gexec
             SELECT last_value,is_called FROM publication_f6.event_seq_seq;"""
                )

            before = catalog_snapshot()
            rows = row_snapshot()
            proposal = (D.parent / "derivative-metadata-v1.sql").read_bytes()
            need(proposal.count(b"COMMIT;") == 1, "EXACT_MIGRATION_TRANSACTION")
            # Unsupported overlay then a deliberately aborted DDL transaction.
            pg(b"CREATE TABLE publication_f6.synthetic_drift_fixture(id integer);")
            drift = catalog_snapshot()
            pg(proposal, expect=b"23514:")
            need(catalog_snapshot() == drift, "UNSUPPORTED_VARIANT_UNCHANGED")
            pg(b"DROP TABLE publication_f6.synthetic_drift_fixture;")
            need(
                catalog_snapshot() == before and row_snapshot() == rows,
                "EXACT_DRIFT_FIXTURE_CLEANUP",
            )
            pg(proposal.replace(b"COMMIT;", b"SELECT 1/0; COMMIT;"), expect=b"22012:")
            need(
                catalog_snapshot() == before and row_snapshot() == rows,
                "EXACT_DDL_ABORT_ROLLBACK",
            )
            with ThreadPoolExecutor(max_workers=1) as pool:
                holding = pool.submit(
                    pg,
                    b"BEGIN; LOCK TABLE publication_f6.appointment IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(5); ROLLBACK;",
                )
                deadline = time.monotonic() + 2
                while (
                    pg(
                        b"SELECT count(*) FROM pg_locks WHERE relation='publication_f6.appointment'::regclass AND mode='AccessExclusiveLock' AND granted;"
                    ).strip()
                    != b"1"
                ):
                    need(
                        time.monotonic() < deadline,
                        "EXACT_SYNTHETIC_CONTENTION_NOT_READY",
                    )
                    time.sleep(0.1)
                start = time.monotonic()
                pg(proposal, expect=b"55P03:")
                need(time.monotonic() - start < 4.5, "BOUNDED_MIGRATION_LOCK_TIMEOUT")
                holding.result(timeout=7)
            need(
                catalog_snapshot() == before and row_snapshot() == rows,
                "EXACT_CONTENTION_ROLLBACK",
            )
            pg(proposal)
            after = catalog_snapshot()
            need(before <= after, "ALL_OLD_CATALOG_PRESERVED")
            for item in (after - before).elements():
                value = json.loads(item)
                kind = value[0]
                need(
                    kind
                    in (
                        "relation",
                        "column",
                        "constraint",
                        "index",
                        "trigger",
                        "procedure",
                        "type",
                        "rule",
                    )
                    and value[1] == "publication_f6"
                    and any(
                        isinstance(v, str)
                        and (
                            v.startswith("derivative_") or v.startswith("_derivative_")
                        )
                        for v in value[2:4]
                    ),
                    "ONLY_NEW_DERIVATIVE_OBJECTS",
                )
            need(row_snapshot() == rows, "ALL_OLD_ROWS_PRESERVED")
            pg(proposal, expect=b"23514:")
            need(
                catalog_snapshot() == after and row_snapshot() == rows,
                "REAPPLY_FAIL_CLOSED",
            )
            # Exact source reports, immutable draft constraints, ACL and no runtime changes.
            pg((D / "verify.sql").read_bytes())
            insert_template = (D / "insert.sql").read_text()

            def draft(n, target="exact", mode="reuse", override=None, key=None):
                vals = {
                    "target": target,
                    "mode": mode,
                    "n": str(n),
                    "key": str(n if key is None else key),
                }
                data = insert_template.format(**vals)
                if override:
                    for old, new in override.items():
                        need(data.count(old) == 1, "EXACT_NEGATIVE_FIXTURE_FIELD")
                        data = data.replace(old, new)
                return data.encode()

            pg(draft(1))
            # A syntactically valid arbitrary digest derived from the VK claim
            # UUID cannot establish app owner/channel approval. Still HOLD.
            pg(
                draft(
                    2,
                    "remap",
                    "regenerate",
                    override={
                        "'synthetic approval '||2::text": "(SELECT owner::text FROM publication_f6.appointment WHERE target='remap')"
                    },
                )
            )

            # Same-key races, exact/conflicting duplicates, wrong source / mode / digests.
            def race_one(data):
                z = subprocess.run(
                    (*P, *prefix, "-v", "VERBOSITY=verbose"),
                    input=data,
                    capture_output=True,
                    timeout=12,
                    env=ENV,
                )
                return (z.returncode, b"23505:" in z.stderr)

            with ThreadPoolExecutor(max_workers=2) as pool:
                a = pool.submit(race_one, draft(3))
                b = pool.submit(race_one, draft(3))
                got = [a.result(), b.result()]
            need(
                sum(r == 0 for r, _ in got) == 1
                and sum(r != 0 and unique for r, unique in got) == 1,
                "EXACT_CONCURRENT_DUPLICATE",
            )
            pg(draft(4, key=3), expect=b"23505:")
            pg(draft(5, "remap", "reuse"), expect=b"23514:")
            pg(
                draft(
                    6,
                    override={
                        "s.known_post AS source_post": "s.known_post+1 AS source_post"
                    },
                ),
                expect=b"23514:",
            )
            pg(
                draft(
                    7,
                    override={
                        "s.invocation AS source_invocation": "'00000000-0000-0000-0000-000000000001'::uuid AS source_invocation"
                    },
                ),
                expect=b"23514:",
            )
            pg(
                draft(
                    8,
                    override={
                        "s.material_sha ELSE NULL END AS source_material_sha": "repeat('f',64) ELSE NULL END AS source_material_sha"
                    },
                ),
                expect=b"23514:",
            )
            pg(
                draft(9, override={"'reuse'::text AS mode": "'unknown'::text AS mode"}),
                expect=b"23514:",
            )
            pg(
                draft(
                    10,
                    override={
                        "1::smallint AS request_version": "2::smallint AS request_version"
                    },
                ),
                expect=b"23514:",
            )
            pg(
                draft(
                    11,
                    override={
                        "s.target AS destination_target": "'remap'::text AS destination_target"
                    },
                ),
                expect=b"23514:",
            )
            pg(
                draft(
                    12,
                    override={
                        "('00000000-0000-4000-8000-'||lpad(12::text,12,'0'))::uuid AS destination_occurrence": "s.occurrence AS destination_occurrence"
                    },
                ),
                expect=b"23514:",
            )
            pg(
                draft(
                    99,
                    override={
                        "('00000000-0000-4000-8000-'||lpad(99::text,12,'0'))::uuid AS destination_occurrence": "'00000000-0000-4000-8000-000000000099'::uuid AS destination_occurrence"
                    },
                ),
                expect=b"23514:",
            )
            # Simulate another normal appointment occupying the candidate due
            # within one rollback-only synthetic transaction: report must go
            # stale, and no existing state survives the check.
            pg(
                b"""BEGIN;
              INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
                SELECT destination_target,destination_due,destination_due-interval '10 minutes',destination_due+interval '2 minutes'
                FROM publication_f6.derivative_request_v1 WHERE request_id='00000000-0000-4001-8000-000000000001';
              DO $$ BEGIN IF (SELECT draft_metadata FROM publication_f6.derivative_request_report_v1 WHERE request_id='00000000-0000-4001-8000-000000000001')
                IS DISTINCT FROM 'source_or_destination_drift_hold' THEN RAISE EXCEPTION 'stale draft not held'; END IF; END $$;
              ROLLBACK;"""
            )
            pg(
                b"""BEGIN;
              UPDATE publication_f6.retired_control SET occurrence='00000000-0000-4000-8000-000000000001' WHERE target='old-retired';
              DO $$ BEGIN IF (SELECT draft_metadata FROM publication_f6.derivative_request_report_v1 WHERE request_id='00000000-0000-4001-8000-000000000001')
                IS DISTINCT FROM 'source_or_destination_drift_hold' THEN RAISE EXCEPTION 'legacy occurrence collision not held'; END IF; END $$;
              ROLLBACK;"""
            )
            pg(
                b"UPDATE publication_f6.derivative_request_v1 SET mode=mode;",
                expect=b"23514:",
            )
            pg(b"DELETE FROM publication_f6.derivative_request_v1;", expect=b"23514:")
            pg(b"TRUNCATE publication_f6.derivative_request_v1;", expect=b"23514:")
            pg(
                b"SET SESSION AUTHORIZATION catruler_queue_worker; SELECT * FROM publication_f6.derivative_request_report_v1;",
                expect=b"42501:",
            )
            pg(
                b"SET SESSION AUTHORIZATION catruler_queue_admin; DELETE FROM publication_f6.derivative_request_v1;",
                expect=b"42501:",
            )
            # Additional request inside an aborted transaction cannot leave an orphan.
            pg(b"BEGIN;" + draft(20) + b"ROLLBACK;")
            need(
                pg(
                    b"SELECT count(*) FROM publication_f6.derivative_request_v1;"
                ).strip()
                == b"3",
                "EXACT_DRAFT_COUNT_NO_ORPHANS",
            )
            need(
                pg(
                    b"SELECT count(*) FROM publication_f6.derivative_request_report_v1 WHERE draft_metadata='metadata_candidate_only' AND authorization_status='hold_owner_channel_unverified';"
                ).strip()
                == b"3",
                "EXACT_METADATA_ONLY_REPORTS",
            )
            need(
                catalog_snapshot() == after and row_snapshot() == rows,
                "EXACT_FINAL_OLD_CATALOG_DATA_PARITY",
            )
            result = {
                "baseline_catalog_sha256": digest,
                "old_catalog_rows": sum(before.values()),
                "new_catalog_rows": sum((after - before).values()),
                "old_row_snapshot_sha256": hashlib.sha256(rows).hexdigest(),
                "fixture_test": "PASS",
                "draft_rows": 3,
                "production_access": "NONE",
                "activation": "NOT_RUN",
                "B1_B5": "NOT_RUN",
            }

        finally:
            if dispatched:
                # Reconcile both exact independent selectors even if run output/cidfile
                # failed; no broad census and no removal without unique owned identity.
                by_name = cmd(
                    "ps",
                    "--all",
                    "--no-trunc",
                    "--filter",
                    "name=^/" + name + "$",
                    "--format",
                    "{{.ID}}",
                )
                by_label = cmd(
                    "ps",
                    "--all",
                    "--no-trunc",
                    "--filter",
                    "label=" + label,
                    "--format",
                    "{{.ID}}",
                )
                need(by_name == by_label, "EXACT_SYNTHETIC_CLEANUP_CENSUS")
                if by_name:
                    candidate = by_name.decode("ascii").strip()
                    need(
                        re.fullmatch("[a-f0-9]{64}", candidate) is not None
                        and (cid is None or cid == candidate),
                        "EXACT_SYNTHETIC_CLEANUP_CID",
                    )
                    if cf.is_file():
                        need(
                            cf.read_text().strip() == candidate,
                            "EXACT_SYNTHETIC_CLEANUP_CIDFILE",
                        )
                    owned(candidate)
                    cmd("rm", "--force", candidate, timeout=15)
                need(
                    cmd(
                        "ps",
                        "--all",
                        "--filter",
                        "name=^/" + name + "$",
                        "--format",
                        "{{.ID}}",
                    )
                    == b""
                    and cmd(
                        "ps",
                        "--all",
                        "--filter",
                        "label=" + label,
                        "--format",
                        "{{.ID}}",
                    )
                    == b"",
                    "EXACT_SYNTHETIC_CLEANUP",
                )
                cleanup = True
                print(
                    json.dumps({"synthetic_cleanup": "PROVEN"}, sort_keys=True),
                    flush=True,
                )
    need(cleanup and result is not None, "SYNTHETIC_NO_PROOF")
    print(
        json.dumps(
            result | {"cleanup": "PROVEN"},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
