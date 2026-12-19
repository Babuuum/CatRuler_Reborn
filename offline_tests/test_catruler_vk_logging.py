import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import structlog
from structlog.testing import capture_logs

from app.core.services.posters.vk_logging import (
    classify_vk_parameter,
    vk_event,
    vk_http_post,
    vk_scope,
)
from offline_tests.test_vk_gallery_once import case
from tools import vk_gallery_once as gallery


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (
            "One of the parameters specified was missing or invalid: photo is invalid",
            ("photo", "invalid"),
        ),
        ("parameter group_id: missing", ("group_id", "missing")),
        ("invalid parameter hash=unknownsecret", ("hash", "invalid")),
        ("invalid parameter access_token=PRIVATE_TOKEN", (None, "not_classified")),
        ("token=PRIVATE_TOKEN&hash=PRIVATE_HASH", (None, "not_classified")),
        ("a" * 390 + "photo is invalid", (None, "not_classified")),
        (["photo is invalid"], (None, "not_classified")),
    ],
)
def test_safe_parameter_classification(message, expected):
    assert classify_vk_parameter(message) == expected


def test_http_stage_and_frame_never_contains_provider_payload():
    secret = "PRIVATE_PAYLOAD_OR_SIGNED_URL"
    job = "a" * 32

    async def probe():
        with vk_scope(guid=job):
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(
                    lambda _: httpx.Response(
                        200,
                        json={
                            "error": {
                                "error_code": 100,
                                "error_msg": f"photo is invalid: {secret}",
                                "request_params": [
                                    {"key": "access_token", "value": secret}
                                ],
                            }
                        },
                    )
                )
            ) as client:
                with vk_scope(frame=2):
                    await vk_http_post(
                        client,
                        "save",
                        f"https://vk.invalid/api?token={secret}",
                        data={"access_token": secret},
                    )
                vk_event("wall", "finish")

    with capture_logs() as logs:
        asyncio.run(probe())
    rejected = [item for item in logs if item["outcome"] == "api_rejected"]
    assert rejected == [
        {
            "stage": "save",
            "outcome": "api_rejected",
            "http_status": 200,
            "vk_code": 100,
            "parameter": "photo",
            "reason": "invalid",
            "job_guid": job,
            "frame": 2,
            "event": "catruler_vk_pipeline",
            "log_level": "warning",
        }
    ]
    assert "frame" not in logs[-1]
    assert secret not in json.dumps(logs)
    assert "request_params" not in json.dumps(logs)
    assert "access_token" not in json.dumps(logs)


def test_timeout_classification_and_context_restoration():
    async def probe():
        def fail(req):
            raise httpx.ReadTimeout("PRIVATE_URL_OR_TOKEN", request=req)

        async with httpx.AsyncClient(transport=httpx.MockTransport(fail)) as client:
            with pytest.raises(httpx.ReadTimeout), vk_scope(guid="b" * 32, frame=3):
                await vk_http_post(
                    client, "upload", "https://vk.invalid/?PRIVATE_TOKEN"
                )
        vk_event("job", "finish")

    with capture_logs() as logs:
        asyncio.run(probe())
    assert logs[1]["error_type"] == "ReadTimeout"
    assert logs[1]["frame"] == 3
    assert "PRIVATE" not in json.dumps(logs)
    assert "frame" not in logs[-1] and "job_guid" not in logs[-1]


def test_one_shot_keeps_json_stdout_and_stderr_diagnostics(
    tmp_path,
    monkeypatch,
    capsys,
):
    from app.core import logging as app_logging

    owner, channel, paths, argv = case(tmp_path)
    guid, _ = gallery.prepare(owner, channel, "123", "Коты", paths)
    previous = structlog.get_config()
    levels = {name: logging.getLogger(name).level for name in ("httpx", "httpcore")}
    log = SimpleNamespace(DEV_MODE=True, LOG_LEVEL="INFO")
    monkeypatch.setattr(app_logging, "get_settings", lambda: log)
    monkeypatch.setattr(
        gallery,
        "send",
        AsyncMock(return_value={"status": "gallery_pending", "pending_frames": [2]}),
    )
    tokens = structlog.contextvars.bind_contextvars(
        correlation_label="SECRET_CONTEXT",
        stack_info=True,
    )
    try:
        assert gallery.main(argv) == 0
        dry = capsys.readouterr()
        assert json.loads(dry.out)["status"] == "dry_run"
        assert not dry.err
        assert (
            gallery.main(
                argv
                + ["--state-dir", str(tmp_path / "state"), "--approve-gallery", guid]
            )
            == 2
        )
        executed = capsys.readouterr()
        assert json.loads(executed.out) == {
            "status": "gallery_pending",
            "pending_frames": [2],
        }
        events = [json.loads(line) for line in executed.err.splitlines()]
        assert [event["outcome"] for event in events] == ["start", "gallery_pending"]
        assert all(event["job_guid"] == guid for event in events)
        assert (
            "SECRET_CONTEXT" not in executed.out
            and "SECRET_CONTEXT" not in executed.err
        )
        assert all(
            "correlation_label" not in event and "stack" not in event
            for event in events
        )
        assert all(logging.getLogger(name).level == logging.WARNING for name in levels)
    finally:
        structlog.contextvars.reset_contextvars(**tokens)
        structlog.configure(**previous)
        for name, level in levels.items():
            logging.getLogger(name).setLevel(level)


def test_daily_early_outcome_and_warning_mode(monkeypatch, capsys):
    import sys
    from uuid import uuid4

    from app.core import logging as app_logging
    from tools import vk_daily

    before = structlog.get_config()
    levels = {name: logging.getLogger(name).level for name in ("httpx", "httpcore")}
    channel = uuid4()
    monkeypatch.setattr(
        vk_daily,
        "get_settings",
        lambda: SimpleNamespace(CATRULER_DAILY_CHANNEL_ID=str(channel)),
    )
    monkeypatch.setattr(
        vk_daily, "_run", AsyncMock(return_value={"status": "channel_not_authorized"})
    )
    monkeypatch.setattr(
        app_logging,
        "get_settings",
        lambda: SimpleNamespace(DEV_MODE=True, LOG_LEVEL="WARNING"),
    )
    try:
        app_logging.setup_logging(stream=sys.stderr, json_output=True)
        assert (
            asyncio.run(vk_daily.run("20261219-12"))["status"]
            == "channel_not_authorized"
        )
        with vk_scope(guid="c" * 32, frame=2):
            vk_event("upload", "retry", http_status=500)
        events = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
        assert [event["outcome"] for event in events] == [
            "channel_not_authorized",
            "retry",
        ]
        assert events[0]["job_guid"] == vk_daily.slot_guid(channel, "20261219-12")
        assert events[1]["frame"] == 2
        assert all(event["level"] == "warning" for event in events)
    finally:
        structlog.configure(**before)
        for name, level in levels.items():
            logging.getLogger(name).setLevel(level)
