"""Finite, secret-free diagnostic records for the optional F6 runtime CI run."""

import builtins
import os
import unittest

import pytest

_QUARANTINE = "f6_tests/test_generation_quarantine.py::"
_GROUPS = (
    (
        "test_quarantine_exact_expired_failure",
        ("fresh", "migration", "swept", "race", "lost_ack", "rolled_back_ack"),
    ),
    (
        "test_quarantine_refuses_ambiguous_or_mismatched_history",
        (
            "lease_not_expired",
            "deadline_not_expired",
            "two_reservations",
            "no_reservation",
            "wrong_owner",
            "wrong_account",
            "wrong_epoch",
            "wrong_group",
            "unknown_vk",
            "vk_event",
            "dispatch_flag",
            "wall_receipt",
            "references",
            "explicit_successor",
            "unmatched_plan",
            "bad_archive",
        ),
    ),
    (
        "test_durable_sanitized_generation_failure_receipt",
        (
            "before_wire",
            "timeout",
            "body_timeout",
            "http",
            "invalid",
            "storage",
            "lost_reserve_ack",
        ),
    ),
)
_NODES = {_QUARANTINE + "test_additive_schema_parity": "Q01"}
for _prefix, _cases in _GROUPS:
    for _case in _cases:
        _NODES[f"{_QUARANTINE}{_prefix}[{_case}]"] = f"Q{len(_NODES) + 1:02d}"

_CLASSES = (
    (builtins.AssertionError, "assertion"),
    (builtins.TimeoutError, "timeout"),
    (builtins.RuntimeError, "runtime"),
    (builtins.ValueError, "value"),
    (builtins.TypeError, "type"),
    (builtins.OSError, "os"),
    (unittest.SkipTest, "skip"),
    (pytest.fail.Exception, "pytest_fail"),
    (pytest.skip.Exception, "skip"),
)
_PHASES = {"setup": "setup", "call": "call", "teardown": "teardown"}
_CAP = 48


class SafeReporter:
    def __init__(self):
        self.records = []
        self.dropped = False

    def _record(self, label, phase, outcome, error="unknown"):
        if len(self.records) >= _CAP:
            self.dropped = True
        else:
            self.records.append((label, phase, outcome, error))

    @pytest.hookimpl(hookwrapper=True, tryfirst=True)
    def pytest_runtest_makereport(self, item, call):
        result = yield
        report = result.get_result()
        if report.passed and not hasattr(report, "wasxfail"):
            return
        phase = _PHASES.get(report.when, "unknown")
        label = _NODES.get(item.nodeid, "unmapped")
        if hasattr(report, "wasxfail"):
            outcome = "xpass" if report.passed else "xfail"
        elif report.skipped:
            outcome = "skip"
        elif report.failed:
            outcome = "fail"
        else:
            outcome = "unknown"
        typ = call.excinfo.type if call.excinfo is not None else None
        error = next((name for cls, name in _CLASSES if typ is cls), "unknown")
        self._record(label, phase, outcome, error)

    def pytest_collectreport(self, report):
        if report.failed or report.skipped:
            self._record("unmapped", "collection", "fail" if report.failed else "skip")

    def pytest_internalerror(self, excrepr, excinfo):
        self._record("unmapped", "internal", "fail")

    def pytest_keyboard_interrupt(self, excinfo):
        # Pytest uses this hook for collection errors as well as actual interrupts.
        if excinfo.type is KeyboardInterrupt:
            self._record("unmapped", "interrupt", "fail")


def seal_output():
    """Dedicated runner process: permanently route raw writes away from CI."""
    with open(os.devnull, "wb") as sink:
        output = os.fdopen(os.dup(1), "w", encoding="ascii", buffering=1)
        os.dup2(sink.fileno(), 1)
        os.dup2(sink.fileno(), 2)
    return output


def run(args, plugins, output):
    """Report only fixed tokens; never pass through exception or pytest text."""
    reporter = SafeReporter()

    def emit(line):
        print(f"F6_DIAG_V1 {line}", file=output, flush=True)

    emit("start")
    try:
        # Keep pytest's configured capture; its outside-capture sink is /dev/null.
        # Without the terminal plugin, its own -q/--tb options are not registered.
        safe_args = [
            "-p",
            "no:terminal",
            *[arg for arg in args if arg not in {"-q", "--tb=no"}],
        ]
        status = pytest.main(safe_args, plugins=[*plugins, reporter])
    except BaseException:
        emit("final status=plugin_or_runner_error")
        return pytest.ExitCode.INTERNAL_ERROR
    for label, phase, outcome, error in reporter.records:
        emit(f"case={label} phase={phase} outcome={outcome} class={error}")
    if reporter.dropped:
        emit("truncated")
    # Render only an exact public pytest exit enum, never arbitrary values.
    if type(status) is not pytest.ExitCode:
        emit("final status=incomplete")
        return pytest.ExitCode.INTERNAL_ERROR
    emit(f"final pytest_rc={int(status)}")
    return status
