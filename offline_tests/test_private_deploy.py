"""Test deployment config only; no image pulls, containers or network."""

import importlib.util
import json
import shutil
import subprocess
from pathlib import Path

import pytest

DEPLOY_DIR = Path(__file__).resolve().parents[1] / "deploy" / "catruler-private"
SPEC = importlib.util.spec_from_file_location(
    "private_preflight", DEPLOY_DIR / "preflight.py"
)
preflight = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(preflight)


def fixture_fields():
    return {
        "INSTANCE": "test-only",
        "APP_IMAGE": "example.invalid/app@sha256:" + "a" * 64,
        "POSTGRES_IMAGE": "docker.io/library/postgres@sha256:" + "b" * 64,
        "SOURCE_SHA": "c" * 40,
        "DB_PASSWORD": "d" * 32,
        "ENCRYPTION_KEY": "A" * 43 + "=",
        "JWT_SECRET": "j" * 32,
        "INTERNAL_SECRET": "i" * 32,
    }


def write_private(tmp_path, fields):
    path = tmp_path / "fixture.env"
    value = "\n".join(f"CATRULER_PRIVATE_{k}={v}" for k, v in fields.items())
    path.write_text(value)
    path.chmod(0o600)
    return path


@pytest.mark.parametrize(
    ("key", "bad"),
    [
        ("POSTGRES_IMAGE", "postgres:16-alpine"),
        ("SOURCE_SHA", "abcdef"),
        ("DB_PASSWORD", "has@unsafe&reserved;characters"),
        ("INSTANCE", "../main"),
        ("JWT_SECRET", "i" * 32),
        ("VK_PHOTO_AUTH_FILE", "not-allowed"),
    ],
)
def test_preflight_rejects_unpinned_or_unsafe_values(tmp_path, key, bad):
    fields = {**fixture_fields(), key: bad}
    with pytest.raises(ValueError) as exc:
        preflight.load_config(write_private(tmp_path, fields))
    assert bad not in str(exc.value)


def test_preflight_rejects_symlink_permissions_and_duplicates(tmp_path):
    file = write_private(tmp_path, fixture_fields())
    link = tmp_path / "link.env"
    link.symlink_to(file)
    with pytest.raises(OSError):
        preflight.load_config(link)
    file.chmod(0o644)
    with pytest.raises(ValueError, match="owner-only"):
        preflight.load_config(file)
    file.chmod(0o600)
    with file.open("a") as stream:
        stream.write("\nCATRULER_PRIVATE_INSTANCE=other")
    with pytest.raises(ValueError, match="duplicate"):
        preflight.load_config(file)


@pytest.mark.parametrize("local", [False, True])
def test_compose_renders_isolated_and_inert(tmp_path, monkeypatch, local):
    docker = shutil.which("docker")
    if (
        not docker
        or subprocess.run(
            [docker, "compose", "version"], capture_output=True, check=False
        ).returncode
    ):
        pytest.skip("Docker Compose plugin needed for config render only")
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "old-production")
    monkeypatch.setenv("VK_PHOTO_AUTH_FILE", "/do/not/load")
    raw = local_fixture_fields() if local else fixture_fields()
    fields = preflight.load_config(write_private(tmp_path, raw))
    command, env = preflight.render_command(fields)
    assert "VK_PHOTO_AUTH_FILE" not in env and "COMPOSE_PROJECT_NAME" not in env
    subprocess.run(command, env=env, cwd=tmp_path, check=True, capture_output=True)
    output = subprocess.check_output(
        [*command[:-1], "--format", "json"], env=env, cwd=tmp_path
    )
    cfg = json.loads(output)
    assert cfg["name"] == "catruler-private-test-only"
    assert set(cfg["services"]) == {"api", "db", "migrate"}
    assert cfg["services"]["db"]["image"] == raw["POSTGRES_IMAGE"]
    assert cfg["services"]["api"]["image"] == raw["APP_IMAGE"]
    assert cfg["networks"]["private"]["internal"] is True
    assert cfg["volumes"]["db-data"]["name"] == "catruler-private-test-only_db-data"
    assert cfg["services"]["api"]["profiles"] == ["review"]
    assert cfg["services"]["migrate"]["profiles"] == ["maintenance"]
    assert "migrate" not in cfg["services"]["api"]["depends_on"]
    for service in cfg["services"].values():
        assert not service.get("ports") and service["pull_policy"] == "never"
    for name in ("api", "migrate"):
        settings = cfg["services"][name]["environment"]
        assert settings["CATRULER_DAILY_ENABLED"] == "false"
        assert settings["VK_PHOTO_AUTH_FILE"] == ""
        assert settings["DATABASE_URL"].endswith("@db:5432/catruler_private")
        assert all(not key.endswith("_API_KEY") for key in settings)


def test_git_checkout_pin_checks_no_inherited_git_overrides(monkeypatch):
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_CONFIG_COUNT"):
        monkeypatch.setenv(key, "foreign-checkout")
    calls = []

    def fake_git(args, **options):
        calls.append(args)
        assert options["cwd"] == preflight.ROOT
        assert all(not key.startswith("GIT_") for key in options["env"])
        assert options["timeout"] == 5
        return "f" * 40 + "\n" if "rev-parse" in args else b""

    monkeypatch.setattr(preflight.subprocess, "check_output", fake_git)
    assert preflight.checkout_identity() == ("f" * 40, b"")
    assert calls == [
        ["git", "rev-parse", "HEAD"],
        ["git", "--no-optional-locks", "status", "--porcelain"],
    ]


def local_fixture_fields():
    fields = fixture_fields()
    source = fields["SOURCE_SHA"]
    return {
        **fields,
        "APP_IMAGE": f"localhost/catruler-private/app:{source}",
        "POSTGRES_IMAGE": f"localhost/catruler-private/postgres16:{source}",
        "APP_IMAGE_ID": "sha256:" + "e" * 64,
        "POSTGRES_IMAGE_ID": "sha256:" + "f" * 64,
    }


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("APP_IMAGE_ID", None),
        ("APP_IMAGE_ID", "unverified"),
        ("APP_IMAGE", "localhost/catruler-private/app:latest"),
        ("APP_IMAGE", "registry.test/app@sha256:" + "a" * 64),
        ("POSTGRES_IMAGE", "postgres:16-alpine"),
    ],
)
def test_offline_loading_rejects_partial_or_unbound_identity(tmp_path, field, value):
    fields = local_fixture_fields()
    if value is None:
        fields.pop(field)
    else:
        fields[field] = value
    with pytest.raises(ValueError):
        preflight.load_config(write_private(tmp_path, fields))


@pytest.mark.parametrize(
    "failure", [None, "id", "arch", "os", "revision", "bad-json", "unavailable"]
)
def test_offline_loading_inspects_local_docker_before_use(
    tmp_path, monkeypatch, failure
):
    fields = local_fixture_fields()
    config = preflight.load_config(write_private(tmp_path, fields))
    for key in ("DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "SSH_AUTH_SOCK"):
        monkeypatch.setenv(key, "not-the-test-engine")
    seen = []

    def inspect(command, **options):
        assert command[:3] == ["docker", "--host", "unix:///var/run/docker.sock"]
        assert command[3:7] == ["image", "inspect", "--format", "{{json .}}"]
        assert set(options["env"]) == {"HOME", "PATH"}
        assert options["stderr"] == subprocess.DEVNULL
        assert options["timeout"] == 10
        seen.append(command[-1])
        app_image = command[-1] == fields["APP_IMAGE"]
        result = {
            "Id": fields["APP_IMAGE_ID"] if app_image else fields["POSTGRES_IMAGE_ID"],
            "Os": "linux",
            "Architecture": "amd64",
            "Config": {
                "Labels": {"org.opencontainers.image.revision": fields["SOURCE_SHA"]}
            },
        }
        if app_image:
            if failure == "id":
                result["Id"] = "not-to-be-printed"
            elif failure == "arch":
                result["Architecture"] = "arm64"
            elif failure == "os":
                result["Os"] = "windows"
            elif failure == "revision":
                result["Config"]["Labels"] = None
            elif failure == "bad-json":
                return b"not-to-be-printed"
            elif failure == "unavailable":
                raise subprocess.CalledProcessError(1, command)
        return json.dumps(result).encode()

    monkeypatch.setattr(preflight.subprocess, "check_output", inspect)
    if failure:
        with pytest.raises(ValueError) as exc:
            preflight.verify_loaded_images(config)
        assert "not-to-be-printed" not in str(exc.value)
        assert seen == [fields["APP_IMAGE"]]
    else:
        preflight.verify_loaded_images(config)
        assert seen == [fields["APP_IMAGE"], fields["POSTGRES_IMAGE"]]


def test_digest_mode_does_not_add_live_daemon_dependency(tmp_path, monkeypatch):
    config = preflight.load_config(write_private(tmp_path, fixture_fields()))
    monkeypatch.setattr(
        preflight.subprocess,
        "check_output",
        lambda *_a, **_k: pytest.fail("digest render should not inspect a daemon"),
    )
    preflight.verify_loaded_images(config)
