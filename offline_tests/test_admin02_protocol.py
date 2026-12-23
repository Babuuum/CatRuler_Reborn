"""Private queue status pipe and VK log isolation, no external traffic."""

import asyncio
import base64
import os
import subprocess
import sys
import threading
from pathlib import Path

import httpx
import pytest

from app.core.services.posters import vk_logging
from tools import catruler_queue_run as cli
from tools import catruler_queue_supervisor as supervisor

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    "output,code,mode,expected",
    [
        (b"ready\n", 0, "prepare-run", "ready"),
        (b"confirmed\n", 0, "run-once", "confirmed"),
        (b"upload_unknown\n", 1, "run-once", "upload_unknown"),
        (b"diagnostic\nconfirmed\n", 0, "run-once", "child_unresolved"),
        (b"confirmed\ndiagnostic\n", 0, "run-once", "child_unresolved"),
        (b"standby\nconfirmed\n", 0, "run-once", "child_unresolved"),
        (b"confirmed", 0, "run-once", "child_unresolved"),
        (b"x" * 48 + b"\n", 0, "run-once", "child_unresolved"),
        (b"\xffconfirmed\n", 0, "run-once", "child_unresolved"),
        (b"confirmed\n", 1, "run-once", "child_unresolved"),
        (b"upload_unknown\n", 0, "run-once", "child_unresolved"),
    ],
)
def test_actual_strict_pipe_status(output, code, mode, expected):
    script = "import base64,os,sys;os.write(1,base64.b64decode(sys.argv[1]));sys.exit(int(sys.argv[2]))"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-B",
            "-c",
            script,
            base64.b64encode(output).decode(),
            str(code),
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    try:
        assert (
            supervisor.child_status(proc, mode=mode, budget=2, stop=threading.Event())
            == expected
        )
    finally:
        proc.stdout.close()


def test_actual_pipe_signal_and_timeout_remain_negative():
    killed = subprocess.Popen(
        [
            sys.executable,
            "-B",
            "-c",
            "import os,signal;os.write(1,b'confirmed\\n');os.kill(os.getpid(),signal.SIGKILL)",
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    try:
        assert (
            supervisor.child_status(
                killed, mode="run-once", budget=2, stop=threading.Event()
            )
            == "child_unresolved"
        )
    finally:
        killed.stdout.close()
    waiting = subprocess.Popen(
        [
            sys.executable,
            "-B",
            "-c",
            "import os,time;os.write(1,b'confirmed\\n');time.sleep(30)",
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    try:
        assert (
            supervisor.child_status(
                waiting, mode="run-once", budget=0.2, stop=threading.Event()
            )
            == "interrupted"
        )
    finally:
        waiting.stdout.close()
    assert waiting.poll() is not None


def test_queue_guard_precedes_logger_field_validation_and_preserves_nonqueue(
    monkeypatch, capsys
):
    events = []

    class Canary:
        def __hash__(self):
            pytest.fail("unvalidated field touched in private child")

        def __str__(self):
            pytest.fail("unvalidated field formatted in private child")

    class DenyLogger:
        def __getattribute__(self, name):
            # pytest's monkeypatch inspects __class__ while installing the
            # sentinel. Runtime logger access remains forbidden.
            if name == "__class__":
                return object.__getattribute__(self, name)
            pytest.fail("prebound logger touched in private child")

    class GoodLogger:
        def info(self, name, **fields):
            events.append((name, fields))

    monkeypatch.setattr(vk_logging, "logger", DenyLogger())
    with vk_logging.queue_child_no_io():
        vk_logging.vk_event(Canary(), Canary(), reason="SYNTHETIC_SECRET_CANARY")
        with vk_logging.queue_child_no_io():
            vk_logging.vk_event("upload_address", "dispatch", attempt=1)
        vk_logging.vk_event("wall", "response", http_status=200)
        assert capsys.readouterr() == ("", "")
    monkeypatch.setattr(vk_logging, "logger", GoodLogger())
    vk_logging.vk_event("wall", "dispatch", reason="SYNTHETIC_SECRET_CANARY")
    assert events == [
        ("catruler_vk_pipeline", {"stage": "wall", "outcome": "dispatch"})
    ]


@pytest.mark.parametrize("fault", [False, True])
def test_queue_logging_guard_does_not_change_transport_or_exception(
    monkeypatch, capsys, fault
):
    calls = []

    class Poison:
        def __getattribute__(self, name):
            # pytest's monkeypatch inspects __class__ while installing the
            # sentinel. Runtime logger access remains forbidden.
            if name == "__class__":
                return object.__getattribute__(self, name)
            pytest.fail("logger accessed before/after actual synthetic transport")

    monkeypatch.setattr(vk_logging, "logger", Poison())

    async def leaf(request):
        calls.append(request.method)
        if fault:
            raise httpx.ReadTimeout("SYNTHETIC_SECRET_CANARY")
        return httpx.Response(
            200, json={"response": {"upload_url": "https://up.vk.com/fixture"}}
        )

    async def run():
        with vk_logging.queue_child_no_io():
            async with httpx.AsyncClient(transport=httpx.MockTransport(leaf)) as client:
                if fault:
                    with pytest.raises(
                        httpx.ReadTimeout, match="SYNTHETIC_SECRET_CANARY"
                    ):
                        await vk_logging.vk_http_post(
                            client,
                            "upload_address",
                            "https://api.vk.ru/method/photos.getWallUploadServer",
                            data={"access_token": "SYNTHETIC_TOKEN"},
                        )
                else:
                    response = await vk_logging.vk_http_post(
                        client,
                        "upload_address",
                        "https://api.vk.ru/method/photos.getWallUploadServer",
                        data={"access_token": "SYNTHETIC_TOKEN"},
                    )
                    assert response.status_code == 200

    asyncio.run(run())
    assert calls == ["POST"] and capsys.readouterr() == ("", "")


def test_main_scope_precedes_parse_and_async_execute_with_closed_stderr(
    monkeypatch, capsys
):
    class NoIO:
        def __getattribute__(self, name):
            # pytest's monkeypatch inspects __class__ while installing the
            # sentinel. Runtime logger access remains forbidden.
            if name == "__class__":
                return object.__getattribute__(self, name)
            pytest.fail("logger/stderr touched in queue child")

    monkeypatch.setattr(vk_logging, "logger", NoIO())
    original = cli.parse

    def parse(argv):
        vk_logging.vk_event("authorization", "start")
        return original(argv)

    async def execute(args):
        vk_logging.vk_event("upload_address", "dispatch")
        vk_logging.vk_event("wall", "response", http_status=200)
        return "upload_unknown"

    monkeypatch.setattr(cli, "parse", parse)
    monkeypatch.setattr(cli, "execute", execute)
    with monkeypatch.context() as m:
        m.setattr(sys, "stderr", NoIO())
        assert cli.main(["run-once", "--spec-fd", "9", "--provision-fd", "10"]) == 1
    assert capsys.readouterr() == ("upload_unknown\n", "")


def test_actual_cli_bad_protected_descriptor_has_single_status():
    env = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1"}
    # Only existing test dependency paths (if provided by offline harness),
    # never credentials or unrelated inherited environment.
    if "PYTHONPATH" in os.environ:
        env["PYTHONPATH"] = os.environ["PYTHONPATH"]
    child = subprocess.run(
        [
            sys.executable,
            "-B",
            "-m",
            "tools.catruler_queue_run",
            "run-once",
            "--spec-fd",
            "99999",
            "--provision-fd",
            "99998",
        ],
        cwd=ROOT,
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=10,
    )
    assert (child.returncode, child.stdout, child.stderr) == (1, b"not_admitted\n", b"")
