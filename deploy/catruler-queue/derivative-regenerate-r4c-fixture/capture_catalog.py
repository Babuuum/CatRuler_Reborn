"""Exact local rootless PG16 regeneration R4C catalog-only composition fixture; no real data/services."""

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
        os.geteuid() != 0 and sys.argv[1:] == ["catalog"],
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
    catalog = (D.parent / "derivative-fixture/catalog.sql").read_bytes()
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
    name = "catruler-synthetic-derivative-regen-r4c-" + nonce
    key = "io.catruler.synthetic-derivative-regen-r4c"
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
        prefix="catruler-synthetic-derivative-common-run-r4c-", dir="/dev/shm"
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

            # Minimal ephemeral reproduction of both local k vs SQL alias
            # collisions, independent from any project data or worker calls.
            material_ambiguous = b"""BEGIN;
CREATE FUNCTION pg_temp.synthetic_material(k0 int[]) RETURNS bigint LANGUAGE plpgsql AS $f$
DECLARE k integer;
BEGIN
 FOR k IN 1..4 LOOP NULL; END LOOP;
 RETURN (SELECT count(*) FROM generate_series(1,4) k WHERE k0[k]>0);
END $f$;
SELECT pg_temp.synthetic_material(ARRAY[1,2,3,4]);
ROLLBACK;
"""
            union_ambiguous = b"""BEGIN;
CREATE FUNCTION pg_temp.synthetic_union(pairs bigint[]) RETURNS boolean LANGUAGE plpgsql AS $f$
DECLARE k integer;
BEGIN
 RETURN EXISTS(SELECT FROM (SELECT pairs AS union_flat) m
 CROSS JOIN LATERAL generate_series(1,cardinality(m.union_flat)-1,2) k
 WHERE (m.union_flat[k],m.union_flat[k+1])=(2,20));
END $f$;
SELECT pg_temp.synthetic_union(ARRAY[1,10,2,20]::bigint[]);
ROLLBACK;
"""
            pg(material_ambiguous, expect=b"42702:")
            pg(union_ambiguous, expect=b"42702:")
            fixed_material = material_ambiguous.replace(
                b"generate_series(1,4) k WHERE k0[k]",
                b"generate_series(1,4) AS frame_idx(idx) WHERE k0[frame_idx.idx]",
            )
            fixed_union = union_ambiguous.replace(
                b"generate_series(1,cardinality(m.union_flat)-1,2) k",
                b"generate_series(1,cardinality(m.union_flat)-1,2) AS ref_idx(idx)",
            ).replace(
                b"m.union_flat[k],m.union_flat[k+1]",
                b"m.union_flat[ref_idx.idx],m.union_flat[ref_idx.idx+1]",
            )
            need(pg(fixed_material).strip() == b"4", "SYNTHETIC_MATERIAL_ALIAS_RESULT")
            need(pg(fixed_union).strip() == b"t", "SYNTHETIC_UNION_ALIAS_RESULT")
            print(
                json.dumps(
                    {
                        "R4C_ALIAS_MICRO": "42702_BOTH_ORIGINAL_FIXED_PASS",
                        "material_count": 4,
                        "union_match": True,
                    },
                    sort_keys=True,
                ),
                flush=True,
            )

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
            phase1 = (D.parent / "derivative-metadata-v1.sql").read_bytes()
            need(
                hashlib.sha256(phase1).hexdigest()
                == "2ace89a1564a89f659562a46ee0d1d11515a9b93b933548d5f9596ebfcaf830f",
                "EXACT_PHASE1_COMMIT_SQL",
            )
            pg(phase1)
            observed = pg(session + catalog).decode().strip()
            need(
                re.fullmatch("[0-9a-f]{64}", observed) is not None,
                "EXACT_PHASE1_POSTCATALOG",
            )
            need(
                observed
                == "ed827e25b4f4535f2685a4cfad2a1cd4086b5e7993794930212de4bdd1c1c2ba",
                "EXACT_INDEPENDENT_PHASE1_POSTCATALOG_PIN",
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
                return pg(
                    session
                    + b"""SELECT format('SELECT %L, count(*), encode(sha256(convert_to(coalesce(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text COLLATE "C")::text,''[]''),''UTF8'')),''hex'') FROM %I.%I t;',n.nspname||'.'||c.relname,n.nspname,c.relname)
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname IN ('publication_f6','catruler_admin_prep') AND c.relkind='r' ORDER BY n.nspname,c.relname \\gexec
                """
                )

            phase1_rows = row_snapshot()
            d2 = (D.parent / "derivative-common-v2.sql").read_bytes()
            need(
                hashlib.sha256(d2).hexdigest()
                == "ce6ef70c988587654313b27f73bc17b83614d1130d005c0c40b35d6106af3fd1",
                "EXACT_D2_COMMIT_SQL",
            )
            pg(d2)
            d2_pin = pg(session + catalog).decode().strip()
            need(
                d2_pin
                == "d1ecf1ebb4a5eebca8b664e9b5de6cad3e782420271569352c4674ef855dbad9",
                "EXACT_INDEPENDENT_D2_CATALOG_PIN",
            )
            before = catalog_snapshot()
            rows = row_snapshot()
            need(
                sum(before.values()) == 1200
                and set(phase1_rows.splitlines()) <= set(rows.splitlines()),
                "EXACT_D2_BASELINE_ROWS",
            )
            print(
                json.dumps(
                    {"D2_BASELINE_PIN": d2_pin, "catalog_rows": sum(before.values())}
                ),
                flush=True,
            )
            d2_rows = rows
            # Exact synthetic endpoint marker from reviewed R2 runner, no seed rows.
            # Catalog digest intentionally omits shared-object comments.
            pg(
                b"COMMENT ON DATABASE cancellation_fixture IS 'synthetic-derivative-common-v2';"
            )
            need(
                pg(
                    b"SELECT shobj_description(d.oid,'pg_database') FROM pg_database d WHERE d.datname=current_database();"
                ).strip()
                == b"synthetic-derivative-common-v2",
                "EXACT_SYNTHETIC_DB_MARKER",
            )
            need(
                pg(session + catalog).decode().strip() == d2_pin
                and catalog_snapshot() == before
                and row_snapshot() == rows,
                "MARKER_NO_CATALOG_OR_ROW_CHANGE",
            )
            r1 = (D.parent / "derivative-reuse-r1-v2.sql").read_bytes()
            need(
                hashlib.sha256(r1).hexdigest()
                == "04c520fabedce69f73b0c2dee57117d3568024af2ab80d623193e19da5638562",
                "EXACT_R1_COMMIT_SQL",
            )
            pg(r1)
            r1_pin = pg(session + catalog).decode().strip()
            need(
                r1_pin
                == "2c9f83ed95cedcaba0e1a73fa7e319683c003e5771801262e5fbc94d0508592b",
                "EXACT_INDEPENDENT_R1_CATALOG_PIN",
            )
            before = catalog_snapshot()
            rows = row_snapshot()
            need(
                sum(before.values()) == 1356
                and set(d2_rows.splitlines()) <= set(rows.splitlines()),
                "EXACT_R1_BASELINE_ROWS",
            )
            print(
                json.dumps(
                    {"R1_BASELINE_PIN": r1_pin, "catalog_rows": sum(before.values())}
                ),
                flush=True,
            )
            r2 = (D.parent / "derivative-reuse-r2-v2.sql").read_bytes()
            need(
                hashlib.sha256(r2).hexdigest()
                == "7424badc3f9ced7bb47eeb25b08ecfaa563515e60b2225ce463315308cb0dd90",
                "EXACT_R2_SQL",
            )
            pg(r2)
            r2_pin = pg(session + catalog).decode().strip()
            need(
                r2_pin
                == "0e8dd640f9c731381dbe796e6e295ac02ed35176769d03a47edf1f94aa285f2e",
                "EXACT_R2_CATALOG_PIN",
            )
            before = catalog_snapshot()
            rows = row_snapshot()
            need(sum(before.values()) == 1512, "EXACT_R2_CATALOG_ROWS")
            print(
                json.dumps(
                    {"R2_BASELINE_PIN": r2_pin, "catalog_rows": sum(before.values())}
                ),
                flush=True,
            )
            r3 = (D.parent / "derivative-reuse-r3-v2.sql").read_bytes()
            need(
                hashlib.sha256(r3).hexdigest()
                == "88f8613394d4b1f7b0b03e1d50794140b144426bee24689841a0d13618b0a62c",
                "EXACT_R3_SQL",
            )
            pg(r3)
            r3_pin = pg(session + catalog).decode().strip()
            need(
                r3_pin
                == "721f9c09c269ad706637f00db44b874119cff8240de9918d36ffee5365822a70",
                "EXACT_RAW_R3_PIN",
            )
            old_rows = rows
            before = catalog_snapshot()
            rows = row_snapshot()
            need(
                sum(before.values()) == 1600
                and set(old_rows.splitlines()) <= set(rows.splitlines()),
                "EXACT_R3_BASELINE",
            )
            print(
                json.dumps(
                    {
                        "R3_RAW_BASELINE_PIN": r3_pin,
                        "catalog_rows": sum(before.values()),
                    }
                ),
                flush=True,
            )
            r4a = (D.parent / "derivative-regenerate-r4a-v2.sql").read_bytes()
            need(
                hashlib.sha256(r4a).hexdigest()
                == "d4a85c15aaa9a2c920dd45a1dba18ea40a20b37f1d597ac1ab527cebd24541b7",
                "EXACT_R4A_SQL",
            )
            pg(r4a)
            r4a_pin = pg(session + catalog).decode().strip()
            need(
                r4a_pin
                == "7cc877fa6cc9503ce433869618c6f810b9a9354c69c394619cc54036a54fe2a9",
                "EXACT_RAW_R4A_PIN",
            )
            old_rows = rows
            before = catalog_snapshot()
            rows = row_snapshot()
            need(
                sum(before.values()) == 1751
                and set(old_rows.splitlines()) <= set(rows.splitlines()),
                "EXACT_R4A_BASELINE",
            )
            print(
                json.dumps(
                    {
                        "R4A_RAW_BASELINE_PIN": r4a_pin,
                        "catalog_rows": sum(before.values()),
                    }
                ),
                flush=True,
            )
            b1 = (D.parent / "derivative-regenerate-r4b1-v4.sql").read_bytes()
            need(
                hashlib.sha256(b1).hexdigest()
                == "145a2b17571a815308fa1f21c754b0578fa89dc8fc0d751157f01cff0d7c5fc6",
                "EXACT_B1_SQL",
            )
            pg(b1)
            b1_pin = pg(session + catalog).decode().strip()
            need(
                b1_pin
                == "1d4d507f709eaa4ab4cf57c704c5857d9c9ed949d9bdff2f64227c6e49e35048",
                "EXACT_RAW_B1_PIN",
            )
            old_rows = rows
            before = catalog_snapshot()
            rows = row_snapshot()
            need(
                sum(before.values()) == 2051
                and set(old_rows.splitlines()) <= set(rows.splitlines()),
                "EXACT_B1_BASELINE",
            )
            print(
                json.dumps(
                    {
                        "R4B1_RAW_BASELINE_PIN": b1_pin,
                        "catalog_rows": sum(before.values()),
                    }
                ),
                flush=True,
            )
            b2_candidate = (D.parent / "derivative-regenerate-r4b2-v4.sql").read_bytes()
            need(
                hashlib.sha256(b2_candidate).hexdigest()
                == "e82594c14583a465f6be031cc6fe8fff24a2d014919c6440236e884cb7a21389",
                "EXACT_B2_SQL",
            )
            pg(b2_candidate)
            b2_pin = pg(session + catalog).decode().strip()
            old_rows = rows
            before = catalog_snapshot()
            rows = row_snapshot()
            need(
                b2_pin
                == "5817994e38111ac87aadfb6bfd46e73bc34547c814e43bbf960952282327ecd5"
                and sum(before.values()) == 2568
                and set(old_rows.splitlines()) <= set(rows.splitlines()),
                "EXACT_B2_RAW_BASELINE",
            )
            print(
                json.dumps(
                    {
                        "R4B2_RAW_BASELINE_PIN": b2_pin,
                        "catalog_rows": sum(before.values()),
                    }
                ),
                flush=True,
            )
            proposal = (D.parent / "derivative-regenerate-r4c-v4.sql").read_bytes()
            need(
                proposal.count(b"COMMIT;") == 1
                and hashlib.sha256(proposal).hexdigest()
                == "9cfe0e69a1b5dc8a66b19bffad585f68b06df66f2413ecbf443b160c7254d9e6",
                "EXACT_CANDIDATE_SINGLE_TX",
            )
            pg(b"CREATE TABLE publication_f6.synthetic_drift_fixture(id integer);")
            drift = catalog_snapshot()
            pg(proposal, expect=b"23514:")
            need(catalog_snapshot() == drift, "UNSUPPORTED_CATALOG_HOLD")
            pg(b"DROP TABLE publication_f6.synthetic_drift_fixture;")
            need(
                catalog_snapshot() == before and row_snapshot() == rows,
                "DRIFT_FIXTURE_REMOVED",
            )
            pg(
                proposal.replace(b"COMMIT;", b"SELECT 1/0; COMMIT;"),
                expect=b"22012:",
            )
            need(
                catalog_snapshot() == before and row_snapshot() == rows,
                "DDL_ABORT_ATOMIC",
            )
            with ThreadPoolExecutor(max_workers=1) as pool:
                holding = pool.submit(
                    pg,
                    b"BEGIN; LOCK TABLE publication_f6.appointment IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(5); ROLLBACK;",
                )
                lock_deadline = time.monotonic() + 2
                while (
                    pg(
                        b"SELECT count(*) FROM pg_locks WHERE relation='publication_f6.appointment'::regclass AND mode='AccessExclusiveLock' AND granted;"
                    ).strip()
                    != b"1"
                ):
                    need(time.monotonic() < lock_deadline, "SYNTHETIC_LOCK_NOT_READY")
                    time.sleep(0.1)
                pg(proposal, expect=b"55P03:")
                holding.result(timeout=7)
            need(
                catalog_snapshot() == before and row_snapshot() == rows,
                "DDL_LOCK_ATOMIC",
            )
            pg(proposal)
            after = catalog_snapshot()
            removed = list((before - after).elements())
            need(
                len(removed) == 1
                and json.loads(removed[0])[:3]
                == ["procedure", "publication_f6", "derivative_appointment_guard_v2"],
                "ONLY_EXPECTED_R1_GUARD_REPLACED",
            )
            implicit_arrays = {
                "_regeneration_r4c_publication_scope_v4",
                "_regeneration_send_witness_v4",
            }
            seen_arrays = set()
            for item in sorted((after - before).elements()):
                value = json.loads(item)
                if (
                    value[:2] == ["type", "publication_f6"]
                    and value[2] in implicit_arrays
                ):
                    need(
                        value[3:]
                        == ["b", "cancellation_fixture_owner", None, None, False],
                        "EXACT_IMPLICIT_ARRAY_TYPE_METADATA",
                    )
                    seen_arrays.add(value[2])
                    print(json.dumps({"IMPLICIT_ARRAY_TYPE": value}), flush=True)
                    continue
                valid = (
                    value[0]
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
                            v.startswith("regeneration_r4c_")
                            or v.startswith("regeneration_send_")
                            or v
                            in {
                                "claim_regeneration_r4c_prep_v4",
                                "claim_regeneration_send_v4",
                                "report_regeneration_r4c_prep_v4",
                                "report_regeneration_send_v4",
                                "bind_regeneration_send_v4",
                            }
                            or v == "derivative_appointment_guard_v2"
                        )
                        for v in value[2:4]
                    )
                )
                if not valid:
                    print(
                        json.dumps({"UNEXPECTED_SYNTHETIC_CATALOG_OBJECT": value[:3]})[
                            :512
                        ],
                        flush=True,
                    )
                need(valid, "ONLY_R4C_OBJECTS_AND_EXACT_GUARD")
            need(seen_arrays == implicit_arrays, "EXACT_TWO_IMPLICIT_ARRAY_TYPES")
            # Unlike phase-one runner, new empty owner-only admission appears in
            # this snapshot. Compare exact old table rows and single empty addition.
            after_rows = row_snapshot()
            need(
                set(rows.splitlines()) <= set(after_rows.splitlines()),
                "PRESERVE_ALL_PRIOR_ROWS",
            )
            pg(proposal, expect=b"23514:")
            need(
                catalog_snapshot() == after and row_snapshot() == after_rows,
                "REAPPLY_FAIL_CLOSED",
            )
            print(
                json.dumps(
                    {
                        "R4C_E01_DDL_CATALOG_OK": True,
                        "catalog_before": sum(before.values()),
                        "catalog_added": sum((after - before).values()),
                        "candidate_sql_sha": hashlib.sha256(proposal).hexdigest(),
                    }
                ),
                flush=True,
            )
            raw_pin = pg(session + catalog).decode().strip()
            overlay = (
                D.parent / "derivative-reuse-r3-fixture/stock-acl.sql"
            ).read_bytes()
            need(
                hashlib.sha256(overlay).hexdigest()
                == "79fd45252b0c9bdfe422cf454c4df342fc9541a8bcff9391083155532bb0c00f",
                "EXACT_REVIEWED_STOCK_ACL_OVERLAY",
            )
            pg(overlay)
            composed = catalog_snapshot()
            expected = {
                ("schema", "publication_f6", None): "U",
                ("relation", "event_seq_seq", None): "U",
            }
            for relation in (
                "appointment",
                "vk_run",
                "vk_item",
                "vk_intent",
                "vk_identity_policy",
                "vk_identity_confirmed",
            ):
                expected[("relation", relation, None)] = "r"
            for proc in (
                "claim_policy_limit",
                "vk_identity_read_available_v1",
                "reserve_vk_identity_read_v1",
                "finish_vk_identity_read_unknown_v1",
                "record_vk_identity_v1",
            ):
                expected[("procedure", proc, None)] = "X"
            for relation, columns, rights in (
                (
                    "appointment",
                    "state owner lease_until dispatch_started post_id accepted_at",
                    "w",
                ),
                (
                    "vk_run",
                    "target due owner lease_until epoch attempt group_id caption_hash",
                    "a",
                ),
                ("vk_item", "target due ordinal frame_hash", "a"),
                ("vk_item", "saved photo_owner photo_id requires_access_key", "w"),
                ("vk_intent", "target due stage ordinal seq attempt owner epoch", "a"),
                (
                    "vk_intent",
                    "finished_at outcome grant_outcome wire_started post_id diagnostic_reason diagnostic_v3",
                    "w",
                ),
                ("event", "target due at kind diagnostic_v3", "a"),
                ("retired_control_valid", "target due", "r"),
            ):
                for column in columns.split():
                    expected[("column", relation, column)] = rights
            need(len(expected) == 57, "EXACT_57_REVIEWED_STOCK_RIGHTS")
            removed = list((after - composed).elements())
            added = list((composed - after).elements())
            need(len(removed) == len(added) == 57, "EXACT_ONLY_57_ACL_REPLACEMENTS")

            def acl_key(item):
                value = json.loads(item)
                return (
                    value[0],
                    value[1] if value[0] == "schema" else value[2],
                    value[4] if value[0] == "column" else None,
                )

            old_map = {acl_key(r): json.loads(r) for r in removed}
            new_map = {acl_key(r): json.loads(r) for r in added}
            need(
                set(old_map) == set(new_map) == set(expected),
                "EXACT_ACL_OBJECT_RIGHTS_SET",
            )
            for k, rights in sorted(expected.items()):
                x, y = old_map[k], new_map[k]
                idx = {"schema": 3, "relation": 6, "column": 10, "procedure": 5}[k[0]]
                need(
                    x[:idx] + x[idx + 1 :] == y[:idx] + y[idx + 1 :],
                    "ACL_ONLY_NO_SCHEMA_BODY_CHANGE",
                )
                worker = (
                    "catruler_queue_worker=" + rights + "/cancellation_fixture_owner"
                )
                new_entries = y[idx].strip("{}").split(",")
                need(
                    worker in new_entries
                    and len(
                        [
                            q
                            for q in new_entries
                            if q.startswith("catruler_queue_worker=")
                        ]
                    )
                    == 1
                    and "*" not in y[idx],
                    "EXACT_WORKER_RIGHT_NO_GRANT",
                )
                rest = [q for q in new_entries if q != worker]
                if x[idx] is None:
                    need(
                        all(
                            q.startswith("cancellation_fixture_owner=")
                            and q.endswith("/cancellation_fixture_owner")
                            for q in rest
                        ),
                        "NULL_ACL_OWNER_ONLY_MATERIALIZATION",
                    )
                else:
                    need(
                        sorted(rest) == sorted(x[idx].strip("{}").split(",")),
                        "EXACT_OLD_ACL_UNCHANGED",
                    )
                print(
                    json.dumps({"ACL_OBJECT": list(k), "OLD": x[idx], "NEW": y[idx]}),
                    flush=True,
                )
            need(row_snapshot() == after_rows, "ACL_NO_ROWS_CHANGED")
            overlay_pin = pg(session + catalog).decode().strip()
            print(
                json.dumps(
                    {
                        "R4C_RAW_CATALOG": raw_pin,
                        "R4C_RAW_ROWS": sum(after.values()),
                        "R4C_WORKER_CATALOG": overlay_pin,
                        "R4C_WORKER_ROWS": sum(composed.values()),
                        "ACL_DELTA_COUNT": 57,
                        "OVERLAY_SHA": hashlib.sha256(overlay).hexdigest(),
                        "FIXTURE_DISPOSABLE_NO_RAW_REVOKE_CLAIM": True,
                    }
                ),
                flush=True,
            )
            result = {
                "phase1_postcatalog_sha256": observed,
                "baseline_catalog_sha256": digest,
                "phase1_sql_sha256": hashlib.sha256(phase1).hexdigest(),
                "catalog_query_sha256": hashlib.sha256(catalog).hexdigest(),
                "candidate_access": "OWNED_LOCAL_SYNTHETIC_ONLY",
                "production_access": "NONE",
                "activation": "NOT_RUN",
                "R4C_E01": "CATALOG_CAPTURE_ONLY",
                "active_send": "NOT_RUN",
                "d2_postcatalog_sha256": d2_pin,
                "r1_postcatalog_sha256": r1_pin,
                "r2_postcatalog_sha256": r2_pin,
                "r3_raw_catalog_sha256": r3_pin,
                "r4a_raw_catalog_sha256": r4a_pin,
                "r4b1_raw_catalog_sha256": b1_pin,
                "r4b2_raw_catalog_sha256": b2_pin,
                "r4c_raw_catalog_sha256": raw_pin,
                "r4c_worker_catalog_sha256": overlay_pin,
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
