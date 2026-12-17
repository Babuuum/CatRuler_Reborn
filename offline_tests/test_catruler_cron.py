import os
import shutil
import subprocess
from pathlib import Path

import pytest

DEPLOY = Path(__file__).resolve().parents[1] / "deploy" / "catruler-daily"


@pytest.mark.parametrize(
    "moscow_time,starts",
    [
        ("12:00", True),
        ("16:00", True),
        ("20:00", True),
        ("11:59", False),
        ("12:01", False),
        ("00:00", False),
    ],
)
def test_cron_launch_only_at_moscow_slots(tmp_path, moscow_time, starts):
    checkout = tmp_path / "checkout with spaces"
    script_dir = checkout / "deploy" / "catruler-daily"
    script_dir.mkdir(parents=True)
    wrapper = script_dir / "run-cron.sh"
    shutil.copyfile(DEPLOY / wrapper.name, wrapper)
    shim = tmp_path / "shim"
    shim.mkdir()
    date = shim / "date"
    date.write_text(
        "#!/bin/sh\n"
        '[ "$TZ" = Europe/Moscow ] && [ "$1" = +%H:%M ] || exit 1\n'
        'printf "%s\\n" "$FAKE_MOSCOW_TIME"\n'
    )
    date.chmod(0o700)
    python = checkout / ".venv" / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text('#!/bin/sh\nprintf "%s\\n" "$PWD" "$*" "$(umask)"\n')
    python.chmod(0o700)
    result = subprocess.run(
        ["/bin/sh", str(wrapper)],
        check=True,
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "PATH": f"{shim}:/usr/bin:/bin",
            "TZ": "UTC",
            "FAKE_MOSCOW_TIME": moscow_time,
        },
    )
    assert result.stdout.splitlines() == (
        [str(checkout), "-m tools.vk_daily", "0077"] if starts else []
    )


def test_cron_example_is_disabled_and_no_systemd_schedule_remains():
    template = (DEPLOY / "crontab.example").read_text().splitlines()
    assert all(not line.strip() or line.lstrip().startswith("#") for line in template)
    assert any(line.startswith("# * * * * * ") for line in template)
    assert not list(DEPLOY.glob("*.timer")) and not list(DEPLOY.glob("*.service"))


def test_dry_run_previews_one_prompt_for_all_four_images(monkeypatch, capsys):
    import json
    import sys

    from app.services.catruler_daily import cat_prompt
    from tools import vk_daily

    monkeypatch.setattr(sys, "argv", ["vk_daily", "--dry-run"])
    monkeypatch.setattr(
        vk_daily, "get_settings", lambda: pytest.fail("dry run used settings")
    )
    assert vk_daily.main() == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["status"] == "dry_run"
    assert preview["example_prompt"] == cat_prompt(
        preview["scheduled_slot"] or "preview"
    )
    assert preview["planned_images"] == 4
    assert "example_prompts" not in preview
