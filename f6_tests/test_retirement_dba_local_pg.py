"""One exact owned disposable PG16 container, actual psql over a Unix socket."""

import asyncio
import hashlib
import json
import os
import re
import subprocess
from datetime import UTC, datetime, timedelta

import pytest

from f6_tests.test_admin_unstarted_pg import historical, original_rows
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401
from tools import catruler_queue_retirement_dba_local as local

PODMAN = ("/usr/bin/podman", "--remote=false")
DB = "catruler_queue"
MARKER = "fixture_catruler_retirement_local"


def rootless(argv, data=b""):
    proc = subprocess.run(
        (*PODMAN, *argv),
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env={"PATH": "/usr/bin:/bin", "HOME": os.environ["VK_DBA_PODMAN_HOME"]}
        | (
            {"XDG_RUNTIME_DIR": os.environ["VK_DBA_PODMAN_RUNTIME"]}
            if os.environ["VK_DBA_PODMAN_RUNTIME"]
            else {}
        ),
        timeout=15,
        check=False,
    )
    return proc.returncode, proc.stdout


def owned():
    active = os.environ.get("VK_DBA_SQL_FIXTURE_ID", "")
    held_img = os.environ.get("VK_DBA_SQL_IMAGE_ID", "")
    assert re.fullmatch(r"[a-f0-9]{64}", active)
    assert re.fullmatch(r"(?:sha256:)?[a-f0-9]{64}", held_img)
    rc, result = rootless(
        (
            "inspect",
            "--type",
            "container",
            "--format",
            '{{.Id}} {{.Image}} {{index .Config.Labels "io.catruler.test"}} {{.State.Running}}',
            active,
        )
    )
    assert rc == 0
    cid, image, label, running = result.decode("ascii").split()
    assert cid == active and image.removeprefix("sha256:") == held_img.removeprefix(
        "sha256:"
    )
    assert label == "vk-durable" and running == "true"
    return active, "sha256:" + image.removeprefix("sha256:")


def primitive(active, dbname, sql, *opts):
    assert dbname in ("postgres", "vk_test", DB)
    command = (
        "exec /usr/bin/env -i PATH=/usr/bin:/bin LANG=C /usr/local/bin/psql -X -w -q -At "
        '-v ON_ERROR_STOP=1 -h /var/run/postgresql -p 5432 -U "$POSTGRES_USER" --dbname='
        + dbname
    )
    return rootless(("exec", "-i", *opts, active, "/bin/sh", "-ec", command), sql)


def install_socket_db(active):
    rc, _ = primitive(active, "postgres", b"CREATE DATABASE catruler_queue;\n")
    assert rc == 0
    rc, source = rootless(
        (
            "exec",
            "-i",
            active,
            "/bin/sh",
            "-ec",
            "exec /usr/bin/env -i PATH=/usr/bin:/bin LANG=C /usr/local/bin/pg_dump -w "
            '-h /var/run/postgresql -p 5432 --dbname=vk_test -U "$POSTGRES_USER" '
            "--no-owner --no-acl --schema=publication_f6 --schema=catruler_admin_prep",
        )
    )
    assert rc == 0 and 0 < len(source) < 1_000_000
    rc, _ = primitive(
        active,
        DB,
        source
        + b"\nCOMMENT ON DATABASE catruler_queue IS 'fixture_catruler_retirement_local';\n",
    )
    assert rc == 0


def db_state(active):
    rc, value = primitive(
        active,
        DB,
        b"SELECT count(*) FROM catruler_admin_prep.unstarted_admission_v1;\nSELECT enabled FROM publication_f6.runtime_arm;\n",
    )
    assert rc == 0
    return tuple(value.splitlines())


@pytest.mark.parametrize(
    "fault", ["none", "precommit", "postcommit", "expired", "concurrent"]
)
def test_exact_actual_unix_psql_staging_and_readback(cluster, fault):  # noqa: F811
    async def check(f):
        async with historical(f) as (_, _, _, p):
            before = await original_rows(f)
            active, image = owned()
            rc, proof = rootless(
                (
                    "exec",
                    active,
                    "/bin/sh",
                    "-ec",
                    f"test ! -L {local.PSQL} && test -f {local.PSQL} && test -x {local.PSQL} && {local.PSQL} --version",
                )
            )
            assert rc == 0 and re.match(rb"^psql [(]PostgreSQL[)] 16[.]", proof)
            await asyncio.to_thread(install_socket_db, active)
            try:
                rc, value = primitive(
                    active,
                    DB,
                    b"""
                  SELECT session_user, current_user, (SELECT oid FROM pg_roles WHERE rolname=session_user),
                         inet_client_addr() IS NULL, inet_server_addr() IS NULL, NOT pg_is_in_recovery();
                """,
                )
                assert rc == 0
                session, current, oid, *flags = value.decode().strip().split("|")
                assert (
                    session == current
                    and flags == ["t", "t", "t"]
                    and session == "vk_owner"
                )
                d = local.descriptor(
                    json.dumps(
                        dict(
                            version=1,
                            container_id=active,
                            image_id=image,
                            role=session,
                            owner_oid=int(oid),
                            marker=MARKER,
                            daemon_sha256=hashlib.sha256(
                                b"11111111-2222-3333-4444-555555555555\n"
                            ).hexdigest(),
                        )
                    ).encode()
                )
                fixed = local.frame(p, d)
                stage, read = local._sql("stage"), local._sql("read")
                # Exact SQL must reject actual primary/Unix path with wrong logical identity.
                for mismatch in (
                    d | {"role": "not_owner"},
                    d | {"owner_oid": int(oid) + 1},
                    d | {"marker": "wrong_marker"},
                ):
                    assert primitive(active, DB, local.frame(p, mismatch) + stage) == (
                        0,
                        b"admission_not_staged\n",
                    )
                # Real Unix socket with the wrong database rejects the exact capsule.
                assert primitive(active, "vk_test", fixed + stage) == (
                    0,
                    b"admission_not_staged\n",
                )
                # The exact trusted SQL rejects duplicate escaped JSON keys even if
                # we deliberately bypass only the outer Python capsule validation.
                raw = bytes.fromhex(fixed.split()[2].decode())
                bad = raw[:-1] + b',"\\u0072ole":"vk_owner"}'
                direct_duplicate = b"\\set capsule " + bad.hex().encode() + b"\n"
                assert primitive(active, DB, direct_duplicate + stage) == (
                    0,
                    b"admission_not_staged\n",
                )
                assert db_state(active) == (b"0", b"t")
                if fault == "expired":
                    p = p | {
                        "authority_expires": datetime.now(UTC) - timedelta(seconds=1)
                    }
                    fixed = local.frame(p, d)
                if fault == "concurrent":
                    ran = await asyncio.gather(
                        *(
                            asyncio.to_thread(primitive, active, DB, fixed + stage)
                            for _ in range(2)
                        )
                    )
                    assert sorted(ran) == [
                        (0, b"admission_not_staged\n"),
                        (0, b"admission_staged\n"),
                    ]
                    assert primitive(active, DB, fixed + read) == (
                        0,
                        b"admission_present\n",
                    )
                else:
                    attempts = []

                    def run(argv, data=b""):
                        assert argv[:5] == (
                            local.DOCKER,
                            "--config",
                            "/run/fixture",
                            "--host",
                            local.DOCKER_HOST,
                        )
                        if argv[5] == "info":
                            return 0, b"11111111-2222-3333-4444-555555555555\n"
                        if argv[5] == "inspect":
                            return (
                                0,
                                f"{active} {image} /{local.CONTAINER_NAME} true\n".encode(),
                            )
                        attempts.append("stage" if data.endswith(stage) else "read")
                        assert argv[-1] == local.CMD_IN
                        # Run the production shell unchanged with poison ambient
                        # libpq settings; env -i must ignore all of them.
                        if fault == "precommit" and attempts[-1] == "stage":
                            assert b"\nCOMMIT;\n" in data
                            data = data.split(b"\nCOMMIT;\n", 1)[0] + b"\nROLLBACK;\n"
                        rc, result = rootless(
                            (
                                "exec",
                                "-i",
                                "-e",
                                "PGHOST=/unavailable",
                                "-e",
                                "PGPORT=9999",
                                "-e",
                                "PGUSER=invalid",
                                "-e",
                                "PGOPTIONS=invalid",
                                "-e",
                                "PGPASSFILE=/missing",
                                active,
                                "/bin/sh",
                                "-ec",
                                local.CMD_IN,
                            ),
                            data,
                        )
                        if (
                            fault in ("postcommit", "precommit")
                            and attempts[-1] == "stage"
                        ):
                            assert rc == 0
                            return -15, b""
                        return rc, result

                    from pathlib import Path

                    got = local.execute_once(
                        d,
                        fixed,
                        run,
                        config=Path("/run/fixture"),
                        socket_guard=lambda: (11,),
                        config_guard=lambda _: (13,),
                    )
                    assert (
                        got
                        == {
                            "none": "admission_staged",
                            "precommit": "admission_unknown",
                            "postcommit": "admission_present",
                            "expired": "admission_not_staged",
                        }[fault]
                    )
                    assert attempts == (
                        ["stage", "read"]
                        if fault in ("precommit", "postcommit")
                        else ["stage"]
                    )
                assert db_state(active) == (
                    (b"0" if fault in ("precommit", "expired") else b"1"),
                    b"t",
                )
                assert await original_rows(f) == before
            finally:
                assert (
                    primitive(active, "postgres", b"DROP DATABASE catruler_queue;\n")[0]
                    == 0
                )

    asyncio.run(scenario(cluster, check))
