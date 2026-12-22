"""Cron shell and real runner against per-test PostgreSQL, fake external HTTP."""

import asyncio
import json
import os
import shlex
import shutil
import stat
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import pytest

from app.core.db.models.models import User
from app.core.services.posters.vk_auth import write_grant
from app.core.settings import get_settings
from app.repositories import channel_repo
from app.services.model_availability_service import set_global_override

REPO = Path(__file__).resolve().parents[2]
BOOT = r"""
import json
import os
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs

import httpx
from app.core import settings
from app.services.catruler_daily import slot_image_seeds
settings._settings = settings.Settings(_env_file=None)
from tools import vk_daily

scenario = os.environ["E2E_SCENARIO"]
calls = Path(os.environ["E2E_EVENTS"])

def event(value):
    with calls.open("a", encoding="utf-8") as file:
        file.write(value + "\n")

class Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 12, 17, 9, 0, tzinfo=tz)

vk_daily.datetime = Clock

class FakeGeneration:
    supports_image_seed = True
    def __init__(self, _settings, *, text_model, image_model):
        assert (text_model, image_model) == ("cf_glm_flash", "cf_flux_klein")
        self.count = 0
        self.shared_prompt = None

    async def preflight_pair(self):
        event("quota")
        if scenario == "quota":
            raise ValueError("synthetic blocked quota")

    async def generate_image(self, prompt, *, seed=None):
        assert self.shared_prompt is not None and prompt == self.shared_prompt
        assert seed == slot_image_seeds("20261217-12")[self.count]
        self.count += 1
        event("generate_image")
        if scenario == "third_image" and self.count == 3:
            raise ValueError("synthetic third image failure")
        return b"\x89PNG\r\n\x1a\n" + str(self.count).encode(), "mock"

    async def generate_text(self, prompt):
        assert self.shared_prompt is None
        assert prompt == vk_daily.cat_prompt("20261217-12")
        self.shared_prompt = prompt
        event("generate_text")
        return ("" if scenario == "empty_caption" else "Четыре кота"), "mock"

vk_daily.PostGenerator = FakeGeneration
real_client = httpx.AsyncClient
photo_id = 0

def network(request):
    global photo_id
    path = request.url.path
    if request.url.host == "pu.vk.com":
        assert path == "/e2e-upload"
        event("upload")
        return httpx.Response(200, json={"photo": "blob", "server": 1, "hash": "h"})
    assert request.url.host == "api.vk.com" and not request.url.query
    fields = parse_qs(request.content.decode())
    if path == "/method/photos.getWallUploadServer":
        assert fields["access_token"] == ["synthetic.photo.token.e2e"]
        event("upload_url")
        return httpx.Response(200, json={"response": {"upload_url": "https://pu.vk.com/e2e-upload"}})
    if path == "/method/photos.saveWallPhoto":
        assert fields["access_token"] == ["synthetic.photo.token.e2e"]
        photo_id += 1
        event("save")
        return httpx.Response(200, json={"response": [{"owner_id": 321, "id": photo_id}]})
    assert path == "/method/wall.post"
    assert fields["access_token"] == ["synthetic.community.token"]
    assert fields["owner_id"] == ["-123"]
    assert fields["message"] == ["Четыре кота"]
    assert fields["attachments"] == ["photo321_1,photo321_2,photo321_3,photo321_4"]
    assert len(fields["guid"][0]) == 32
    event("wall")
    if scenario == "unknown":
        raise httpx.ReadTimeout("synthetic ambiguous publication")
    return httpx.Response(200, json={"response": {"post_id": 999}})

def client(**params):
    return real_client(transport=httpx.MockTransport(network), **params)

httpx.AsyncClient = client
raise SystemExit(vk_daily.main())
"""


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario,expected,expected_events",
    [
        (
            "ok",
            "published",
            ["quota", "generate_text"]
            + ["generate_image"] * 4
            + ["upload_url", "upload", "save"] * 4
            + ["wall"],
        ),
        (
            "unknown",
            "publication_outcome_unknown",
            ["quota", "generate_text"]
            + ["generate_image"] * 4
            + ["upload_url", "upload", "save"] * 4
            + ["wall"],
        ),
        ("expired", "vk_authorization_required", []),
        ("wrong_channel", "vk_authorization_required", []),
        ("wrong_owner", "channel_not_authorized", []),
        ("model_disabled", "pipeline_failed", []),
        ("quota", "pipeline_failed", ["quota"]),
        (
            "third_image",
            "pipeline_failed",
            ["quota", "generate_text"] + ["generate_image"] * 3,
        ),
        (
            "empty_caption",
            "invalid_caption",
            ["quota", "generate_text"],
        ),
    ],
)
async def test_real_cron_and_runner_e2e(
    scenario, expected, expected_events, session_maker, postgres_database, tmp_path
):
    async with session_maker() as db:
        user = User(telegram_id=142857)
        db.add(user)
        await db.flush()
        channel = await channel_repo.create_vk(
            db, user.id, "synthetic", "123", "synthetic.community.token"
        )
        channel_id, owner_id = channel.id, user.id
        await db.commit()
        await set_global_override(
            db, kind="text", model_key="cf_glm_flash", enabled=True, reason=None
        )
        if scenario != "model_disabled":
            await set_global_override(
                db, kind="image", model_key="cf_flux_klein", enabled=True, reason=None
            )

    grant = tmp_path / "grant"
    write_grant(
        grant,
        uuid4() if scenario == "wrong_channel" else channel_id,
        "123",
        "synthetic.photo.token.e2e",
        int(time.time()) + (20 if scenario == "expired" else 3600),
    )
    work = tmp_path / "sandbox"
    deploy = work / "deploy/catruler-daily"
    deploy.mkdir(parents=True)
    wrapper = deploy / "run-cron.sh"
    shutil.copyfile(REPO / "deploy/catruler-daily/run-cron.sh", wrapper)
    shim = tmp_path / "shim"
    shim.mkdir()
    date = shim / "date"
    date.write_text(
        '#!/bin/sh\n[ "$TZ" = Europe/Moscow ] || exit 1\nprintf "12:00\\n"\n'
    )
    date.chmod(0o700)
    boot = tmp_path / "boot.py"
    boot.write_text(BOOT)
    python_shim = work / ".venv/bin/python"
    python_shim.parent.mkdir(parents=True)
    python_shim.write_text(
        '#!/bin/sh\n[ "$*" = "-m tools.vk_daily" ] || exit 99\nexec '
        + shlex.quote(sys.executable)
        + " "
        + shlex.quote(str(boot))
        + "\n"
    )
    python_shim.chmod(0o700)
    log = tmp_path / "events"
    root = tmp_path.lstat()
    assert tmp_path.resolve(strict=True) == tmp_path
    assert stat.S_ISDIR(root.st_mode) and root.st_uid == os.geteuid()
    child_home = tmp_path / "home"
    child_home.mkdir(mode=0o700)
    current_root = tmp_path.lstat()
    assert (current_root.st_dev, current_root.st_ino) == (root.st_dev, root.st_ino)
    info = child_home.lstat()
    assert stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
    assert stat.S_IMODE(info.st_mode) == 0o700
    assert os.access(child_home, os.R_OK | os.X_OK)
    assert not any(child_home.iterdir())
    env = {
        "HOME": str(child_home),
        "PATH": f"{shim}:/usr/bin:/bin",
        "PYTHONPATH": f"{REPO}:" + os.environ.get("PYTHONPATH", ""),
        "PYTHONDONTWRITEBYTECODE": "1",
        "DATABASE_URL": postgres_database,
        "ENCRYPTION_KEY": get_settings().ENCRYPTION_KEY,
        "E2E_SCENARIO": scenario,
        "E2E_EVENTS": str(log),
        "VK_PHOTO_AUTH_FILE": str(grant),
        "CATRULER_DAILY_ENABLED": "true",
        "CATRULER_DAILY_STATE_DIR": str(tmp_path / "state"),
        "CATRULER_DAILY_OWNER_ID": str(
            uuid4() if scenario == "wrong_owner" else owner_id
        ),
        "CATRULER_DAILY_CHANNEL_ID": str(channel_id),
        "CATRULER_DAILY_GROUP_ID": "123",
        "CATRULER_DAILY_IMAGE_MODEL": "cf_flux_klein",
        "CATRULER_DAILY_TEXT_MODEL": "cf_glm_flash",
    }

    async def run():
        result = await asyncio.to_thread(
            subprocess.run,
            ["/bin/sh", str(wrapper)],
            env=env,
            capture_output=True,
            text=True,
            timeout=12,
        )
        return json.loads(result.stdout.splitlines()[-1]), result.returncode

    payload, rc = await run()
    assert payload["status"] == expected
    assert rc == (0 if scenario == "ok" else 1)
    events = log.read_text().splitlines() if log.exists() else []
    assert events == expected_events
    if scenario in {"ok", "unknown", "quota", "third_image", "empty_caption"}:
        assert (await run()) == ({"status": "slot_already_claimed"}, 0)
        assert log.read_text().splitlines() == expected_events
