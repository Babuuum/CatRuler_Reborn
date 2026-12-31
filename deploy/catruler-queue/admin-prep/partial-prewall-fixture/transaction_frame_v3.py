"""One bounded SQL transaction transport with merged diagnostic stream.
No raw output emitted, one commit dispatch, final EOF proof, no replay.
Caller must hold exact original fenced source/authority. No entrypoint.
"""

import hashlib
import os
import re
import selectors
import subprocess
import time


class HoldError(RuntimeError):
    pass


SQL_SHA = "d181bf6349904f8cc85619bf2dfac8d669f81ed2d68d2ac951156f80035a4357"
MAX_IN = 65536
MAX_OUT = 524288
MAX_TAIL = 8192


def migration_body(raw):
    if (
        type(raw) not in (bytes,)
        or hashlib.sha256(raw).hexdigest() != SQL_SHA
        or not raw.endswith(b"\nCOMMIT;\n")
        or raw.count(b"\nCOMMIT;\n") != 1
    ):
        raise HoldError("MIGRATION_FRAME_PIN")
    return raw[: -len(b"COMMIT;\n")]


def diagnostic(raw):
    """Fixed typed message class only; never raw text, SQL, args or paths."""
    m = re.search(
        rb"(?m)^(?:psql: error: )?(?:ERROR|FATAL|PANIC):\s+([0-9A-Z]{5}):", raw
    )
    if m is not None:
        return "FRAME_SQLSTATE_" + m[1].decode("ascii")
    if b"prewall archive owner boundary" in raw:
        return "FRAME_OWNER_BOUNDARY"
    if any(
        v in raw
        for v in (
            b"connection to server on socket",
            b"server closed the connection unexpectedly",
            b"connection to server was lost",
            b"could not connect",
        )
    ):
        return "FRAME_CONNECTION_LOST"
    if re.search(
        rb"(?m)^(?:psql: error: |(?:ERROR|FATAL|PANIC|WARNING|NOTICE|DETAIL|HINT|CONTEXT):)",
        raw,
    ):
        return "FRAME_UNEXPECTED_DIAGNOSTIC"
    return None


class Session:
    def __init__(self, argv, env, seconds=25):
        self.argv, self.env, self.seconds = argv, env, seconds
        self.proc = None
        self.pending = b""
        self.serial = 0
        self.commit_entered = False
        self.committed = False
        self.cleanup_status = "NOT_STARTED"
        self.closed = False

    def __enter__(self):
        self.deadline = time.monotonic() + self.seconds
        try:
            self.proc = subprocess.Popen(
                self.argv,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                close_fds=True,
                cwd="/",
                env=self.env,
            )
            for x in (self.proc.stdin, self.proc.stdout):
                os.set_blocking(x.fileno(), False)
        except Exception:
            self._cleanup(primary=True)
            raise HoldError("FRAME_START_HOLD") from None
        return self

    def _cleanup(self, primary):
        if self.closed:
            return
        self.closed = True
        p = self.proc
        if p is None:
            return
        tail = self.pending
        self.pending = b""
        problem = None
        try:
            try:
                p.stdin.close()
            except Exception:
                problem = "FRAME_STDIN_CLOSE_HOLD"
            end = min(self.deadline, time.monotonic() + 3)
            try:
                with selectors.DefaultSelector() as sel:
                    sel.register(p.stdout, selectors.EVENT_READ)
                    while True:
                        rem = end - time.monotonic()
                        if rem <= 0 or not sel.select(rem):
                            problem = problem or "FRAME_FINAL_EOF_HOLD"
                            break
                        try:
                            b = os.read(p.stdout.fileno(), 4096)
                        except BlockingIOError:
                            continue
                        if not b:
                            break
                        tail += b
                        if len(tail) > MAX_TAIL:
                            problem = diagnostic(tail) or "FRAME_FINAL_OUTPUT_LIMIT"
                            break
            except Exception:
                problem = problem or "FRAME_FINAL_DRAIN_HOLD"
            try:
                status = p.wait(timeout=max(0.1, end - time.monotonic()))
                if status != 0:
                    problem = diagnostic(tail) or problem or "FRAME_PROCESS_EXIT_HOLD"
            except (subprocess.TimeoutExpired, OSError):
                problem = problem or "FRAME_PROCESS_EXIT_HOLD"
            finally:
                if p.poll() is None:
                    try:
                        p.kill()
                        p.wait(timeout=2)
                    except (subprocess.TimeoutExpired, OSError):
                        problem = "FRAME_CLEANUP_HOLD"
            if tail:
                problem = diagnostic(tail) or problem or "FRAME_TRAILING_OUTPUT_HOLD"
        except Exception:
            problem = problem or "FRAME_CLEANUP_HOLD"
        finally:
            for x in (p.stdin, p.stdout):
                try:
                    x.close()
                except Exception:
                    problem = problem or "FRAME_CLEANUP_HOLD"
            self.cleanup_status = problem or "FINAL_EOF_CLEAN"
        if problem and not primary:
            raise HoldError(problem)

    def __exit__(self, typ, value, trace):
        self._cleanup(primary=typ is not None)

    def left(self):
        rem = self.deadline - time.monotonic()
        if rem <= 0:
            raise HoldError("TRANSACTION_DEADLINE")
        return rem

    def exchange(self, command, max_out=MAX_OUT):
        if (
            self.closed
            or self.committed
            or type(command) not in (bytes,)
            or not 1 <= len(command) <= MAX_IN
        ):
            raise HoldError("TRANSACTION_COMMAND_BOUND")
        if self.pending:
            raise HoldError(
                diagnostic(self.pending) or "FRAME_UNEXPECTED_PENDING_OUTPUT"
            )
        self.serial += 1
        mark = ("CATRULER_FRAME_%08d" % self.serial).encode()
        if mark in command or b"\\echo" in command:
            raise HoldError("FRAME_COMMAND_COLLISION")
        msg = memoryview(command + b"\n\\echo " + mark + b"\n")
        p = self.proc
        out = b""
        input_failed = False
        with selectors.DefaultSelector() as sel:
            sel.register(p.stdin, selectors.EVENT_WRITE)
            sel.register(p.stdout, selectors.EVENT_READ)
            while True:
                split = out.find(mark + b"\n")
                if split >= 0 and (split == 0 or out[split - 1 : split] == b"\n"):
                    code = diagnostic(out[:split])
                    if code:
                        raise HoldError(code)
                    if input_failed:
                        raise HoldError("FRAME_INPUT_LOST")
                    if msg or split > max_out:
                        raise HoldError("INVALID_FRAME_OUTPUT")
                    self.pending = out[split + len(mark) + 1 :]
                    if self.pending:
                        raise HoldError(
                            diagnostic(self.pending) or "FRAME_TRAILING_OUTPUT_HOLD"
                        )
                    return out[:split]
                if len(out) > max_out + len(mark) + MAX_TAIL:
                    raise HoldError(diagnostic(out) or "FRAME_OUTPUT_BOUND")
                try:
                    ready = sel.select(self.left())
                except HoldError:
                    raise HoldError(diagnostic(out) or "TRANSACTION_DEADLINE") from None
                if not ready:
                    raise HoldError(diagnostic(out) or "TRANSACTION_DEADLINE")
                for k, events in ready:
                    if k.fileobj is p.stdin:
                        try:
                            n = os.write(p.stdin.fileno(), msg)
                        except BlockingIOError:
                            continue
                        except BrokenPipeError:
                            # Continue draining merged output for typed SQLSTATE
                            # or EOF. Never send more or reinterpret as commit.
                            sel.unregister(p.stdin)
                            msg = memoryview(b"")
                            input_failed = True
                            continue
                        msg = msg[n:]
                        if not msg:
                            sel.unregister(p.stdin)
                    elif k.fileobj is p.stdout:
                        try:
                            b = os.read(p.stdout.fileno(), 65536)
                        except BlockingIOError:
                            continue
                        if not b:
                            raise HoldError(diagnostic(out) or "FRAME_RESPONSE_LOST")
                        out += b

    def commit_once(self):
        if self.commit_entered:
            raise HoldError("COMMIT_NEVER_REPLAY")
        self.commit_entered = True
        if self.exchange(b"COMMIT;", max_out=0) != b"":
            raise HoldError("COMMIT_UNKNOWN")
        # Do not advertise a clean commit until the exact process reaches EOF
        # and all trailing diagnostics/exit status have been checked. Failure
        # stays commit-unknown, with no second dispatch.
        self._cleanup(primary=False)
        self.committed = True

    def rollback(self):
        if self.commit_entered:
            raise HoldError("NO_ROLLBACK_AFTER_COMMIT_DISPATCH")
        if self.exchange(b"ROLLBACK;", max_out=0) != b"":
            raise HoldError("ROLLBACK_UNKNOWN")
