"""Offline guard checks: no DNS, HTTP, SSH or systemd operations."""

import importlib.util
import json
import socket
import subprocess
import threading
from pathlib import Path
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "egress_guard", ROOT / "deploy/catruler-queue/egress/guard.py"
)
g = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(g)


def routes(monkeypatch, dev="tun0"):
    def output(args):
        if "link" in args:
            return b'[{"flags":["UP"]}]'
        return json.dumps([{"dev": dev}]).encode()

    monkeypatch.setattr(g.subprocess, "check_output", output)


def test_select_ipv4_ignores_unroutable_aaaa(monkeypatch):
    monkeypatch.setattr(g, "addresses", lambda: {"2606:4700::1", "1.1.1.1"})
    routes(monkeypatch)
    assert g.route("tun0") == "1.1.1.1"


def test_lost_pinned_route_never_resolves_again(monkeypatch):
    monkeypatch.setattr(g, "addresses", Mock(side_effect=AssertionError("DNS requery")))
    routes(monkeypatch, "eth0")
    with pytest.raises(ValueError):
        g.route("tun0", "1.1.1.1")


def test_no_route(monkeypatch):
    routes(monkeypatch)
    original = g.subprocess.check_output

    def output(args):
        if "route" in args:
            raise subprocess.CalledProcessError(2, args)
        return original(args)

    monkeypatch.setattr(g.subprocess, "check_output", output)
    with pytest.raises(ValueError):
        g.route("tun0", "1.1.1.1")


def test_fixed_ssh_binding(monkeypatch, tmp_path):
    files = {}
    for key, text in {
        "ssh_config": "Host relay\n HostName example.invalid\n User example\n",
        "identity": "dummy",
        "known_hosts": "dummy",
    }.items():
        path = tmp_path / key
        path.write_text(text)
        path.chmod(0o600)
        files[key] = str(path)
    cfg = tmp_path / "forward.json"
    cfg.write_text(json.dumps(dict(files, host="relay", tun_interface="tun0")))
    monkeypatch.setattr(g, "protected", lambda p: Path(p))
    monkeypatch.setattr(g, "route", lambda interface: "1.1.1.1")
    interface, address, args = g.ssh_args(str(cfg), "/run/user/1000/relay/api.sock")
    assert (interface, address) == ("tun0", "1.1.1.1")
    assert "-4" in args
    assert args[args.index("-R") + 1] == "127.0.0.1:18443:/run/user/1000/relay/api.sock"
    assert "StrictHostKeyChecking=yes" in args
    assert "UserKnownHostsFile=" + files["known_hosts"] in args


@pytest.mark.parametrize("kind", ["permissions", "symlink"])
def test_unsafe_file(tmp_path, kind):
    path = tmp_path / "file"
    path.write_text("dummy")
    path.chmod(0o666 if kind == "permissions" else 0o600)
    if kind == "symlink":
        link = tmp_path / "link"
        link.symlink_to(path)
        path = link
    with pytest.raises(ValueError):
        g.protected(str(path))


def test_queue_rejects_nonloopback(monkeypatch):
    monkeypatch.setattr(g, "protected", lambda *a, **k: None)
    monkeypatch.setattr(g, "addresses", lambda: {"127.0.0.1", "1.1.1.1"})
    with pytest.raises(ValueError):
        g.queue()


def test_redirect_denied():
    with pytest.raises(ValueError):
        g.NoRedirect().redirect_request(None)


@pytest.mark.parametrize("truncated", [False, True])
def test_queue_full_json(monkeypatch, truncated):
    body = json.dumps(
        {
            "success": True,
            "result": {"ipv4_cidrs": ["1.1.1.0/24"]},
            "padding": "x" * 46883,
        }
    ).encode()
    response = Mock(status=200, headers={"Content-Length": str(len(body))})
    response.read.return_value = body[:-1] if truncated else body
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    opener = Mock()
    opener.open.return_value = response
    monkeypatch.setattr(g, "protected", lambda *a, **k: None)
    monkeypatch.setattr(g, "addresses", lambda: {"127.0.0.1"})
    monkeypatch.setattr(g.urllib.request, "build_opener", lambda *a: opener)
    if truncated:
        with pytest.raises(ValueError):
            g.queue()
    else:
        g.queue()
        response.read.assert_called_once_with(1048577)
        opener.open.assert_called_once_with(
            "https://api.cloudflare.com/client/v4/ips", timeout=10
        )


def test_queue_unit_sealed_guard_and_base_directives():
    base = (ROOT / "deploy/catruler-queue/catruler-queue.service").read_text()
    optional = (
        ROOT / "deploy/catruler-queue/egress/catruler-queue.service"
    ).read_text()
    for line in base.splitlines():
        if line and not line.startswith("After="):
            assert line in optional
    assert (
        "ExecStartPre=/usr/bin/python3 -I -B /opt/catruler-queue/release/deploy/catruler-queue/egress/guard.py queue"
        in optional
    )


@pytest.mark.parametrize("mode", ["ok", "denied", "mismatch"])
def test_every_api_socket_is_kernel_bound_before_connect(monkeypatch, mode):
    monkeypatch.setattr(g, "route", lambda interface, address: address)
    conn = Mock()
    conn.getsockopt.return_value = b"tun0\0" if mode != "mismatch" else b"eth0\0"
    if mode == "denied":
        conn.setsockopt.side_effect = PermissionError("bind denied")
    monkeypatch.setattr(g.socket, "socket", Mock(return_value=conn))
    if mode == "ok":
        assert g.bound_connection("tun0", "1.1.1.1") is conn
        assert [x[0] for x in conn.method_calls] == [
            "setsockopt",
            "getsockopt",
            "settimeout",
            "connect",
        ]
        conn.setsockopt.assert_called_once_with(
            socket.SOL_SOCKET, socket.SO_BINDTODEVICE, b"tun0\0"
        )
        conn.connect.assert_called_once_with(("1.1.1.1", 443))
    else:
        with pytest.raises((ValueError, PermissionError)):
            g.bound_connection("tun0", "1.1.1.1")
        conn.connect.assert_not_called()
        conn.close.assert_called_once()


def test_bridge_transfers_bytes_and_half_closes():
    left, remote_left = socket.socketpair()
    right, remote_right = socket.socketpair()
    errors = []

    def run():
        try:
            g.bridge(left, right)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    with left, right, remote_left, remote_right:
        remote_left.settimeout(2)
        remote_right.settimeout(2)
        thread.start()
        remote_left.sendall(b"opaque-client")
        remote_left.shutdown(socket.SHUT_WR)
        assert remote_right.recv(100) == b"opaque-client"
        assert remote_right.recv(100) == b""
        remote_right.sendall(b"opaque-server")
        remote_right.shutdown(socket.SHUT_WR)
        assert remote_left.recv(100) == b"opaque-server"
        assert remote_left.recv(100) == b""
        thread.join(2)
        assert not thread.is_alive() and not errors


def test_forward_unit_private_runtime_directory():
    unit = (
        ROOT / "deploy/catruler-queue/egress/catruler-cloudflare-forward.service"
    ).read_text()
    assert "RuntimeDirectory=catruler-cloudflare-forward" in unit
    assert "RuntimeDirectoryMode=0700" in unit
    assert (
        "forward %h/.config/catruler-egress/forward.json %t/catruler-cloudflare-forward"
        in unit
    )
