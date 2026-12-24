"""Isolated VK peer broker candidate. Installation requires K2 qualification."""

import os
import selectors
import socket
import sqlite3
import stat
from contextlib import closing
from time import monotonic_ns

from app.publication_queue.vk_diagnostic_ipc import protected_leaf, protected_parent
from app.publication_queue.vk_diagnostic_peer import (
    CONTROL,
    DATA_SIZE,
    REQUEST_SIZE,
    RX_GRACE,
    SEQ,
    SPOOL,
    SUPERVISOR,
    decode_data,
    grant,
    live_peer,
    read_frame,
    validate_request,
)
from tools.catruler_vk_observer import append_observation, open_spool

_CONTROL_NS = 2 * 10**9
_MAX_CONTROLS = 8


def open_listener(*, fixture=None):
    path, uid = fixture or (CONTROL, 0)
    protected_parent(path, uid, ancestors=fixture is None)
    listener = socket.socket(socket.AF_UNIX, SEQ)
    try:
        # The root-only directory protects the socket during creation.
        listener.bind(str(path))
        path.chmod(0o600)
        protected_leaf(path, uid, stat.S_ISSOCK)
        listener.listen(_MAX_CONTROLS)
        return listener
    except BaseException:
        listener.close()
        raise


def store_data(receiver, db, body, invocation, drain_until, *, clock=monotonic_ns):
    if clock() >= drain_until:
        return False
    try:
        raw, _ = read_frame(receiver, DATA_SIZE)
        capsule, packet = decode_data(raw, body, invocation)
        return append_observation(db, capsule, packet)
    except (OSError, ValueError, sqlite3.Error):
        return False


def collect(listener, db, *, fixture=None):
    """Bounded selector broker. A process lifetime issues at most one grant."""
    expected, clock, stop = fixture or (SUPERVISOR, monotonic_ns, lambda: False)
    controls = {}
    receiver = None
    binding = None
    attempted = False
    with selectors.DefaultSelector() as selector:
        selector.register(listener, selectors.EVENT_READ)

        def drop(sock):
            selector.unregister(sock)
            sock.close()

        try:
            while not stop():
                now = clock()
                for conn, deadline in tuple(controls.items()):
                    if now >= deadline:
                        drop(conn)
                        del controls[conn]
                if receiver is not None and now >= binding[2]:
                    drop(receiver)
                    receiver = None

                for key, _ in selector.select(0.1):
                    sock = key.fileobj
                    if sock is listener:
                        try:
                            conn, _ = listener.accept()
                        except OSError:
                            continue
                        if attempted or len(controls) >= _MAX_CONTROLS:
                            conn.close()
                            continue
                        try:
                            conn.setblocking(False)
                            selector.register(conn, selectors.EVENT_READ)
                        except BaseException:
                            conn.close()
                            raise
                        controls[conn] = clock() + _CONTROL_NS
                    elif sock is receiver:
                        try:
                            store_data(sock, db, *binding, clock=clock)
                        finally:
                            drop(sock)
                            receiver = None
                    else:
                        try:
                            if attempted or clock() >= controls[sock]:
                                continue
                            raw, _ = read_frame(sock, REQUEST_SIZE)
                            live_peer(sock, expected)
                            body, expiry = validate_request(raw, clock())
                            attempted = True
                            pending, invocation = grant(sock, body)
                            try:
                                selector.register(pending, selectors.EVENT_READ)
                            except BaseException:
                                pending.close()
                                raise
                            receiver, binding = pending, (
                                body,
                                invocation,
                                expiry + RX_GRACE,
                            )
                        except (OSError, ValueError):
                            pass
                        finally:
                            drop(sock)
                            del controls[sock]
        finally:
            for conn in controls:
                conn.close()
            if receiver is not None:
                receiver.close()


def main():
    if os.geteuid() != 0 or os.getegid() != 0:
        return 1
    os.umask(0o177)
    try:
        with closing(open_spool(SPOOL)) as db, open_listener() as listener:
            collect(listener, db)
    except (OSError, ValueError, sqlite3.Error):
        return 1
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
