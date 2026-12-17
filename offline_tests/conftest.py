"""Synthetic settings before collection; forbid accidental network/DB access."""

import os
import socket

import pytest

from tests.environment import DEFAULT_DATABASE_URL, configure_test_settings

# An inherited integration target is irrelevant to this standalone offline suite.
os.environ["TEST_DATABASE_URL"] = DEFAULT_DATABASE_URL
configure_test_settings()


@pytest.fixture(autouse=True)
def forbid_network(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("Offline suite forbids network and database connections")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
