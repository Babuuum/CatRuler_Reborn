"""Bounded parser for the owner runner's sealed, nonsecret CI receipts."""

import re
import sys
from pathlib import Path

from offline_tests import f6_ci_runtime_reporter as reporter

_COUNTS = {"A": 243, "B": 41, "C": 40}
_NATIVE = re.compile(r"(?:0|[1-9][0-9]{0,2})", re.ASCII)
_PREFIX = "F6_RUNTIME_V1"
_STAGE = r"[a-z0-9_]{1,48}"
_CONTEXT = r"(?:none|unknown|scenario|synthetic|owned_controller)"
_EVENT = re.compile(
    rf"{_PREFIX} event alias=(T[0-9]{{3}}) phase=(setup|call|teardown|collection|internal|unknown) "
    rf"outcome=(?:failed|skip|xfail|xpass|unknown|identity) "
    + " ".join(
        rf"{label}_stage=({_STAGE}) {label}_type=({_STAGE}) {label}_scope={_CONTEXT}"
        for label in ("primary", "prior1", "prior2")
    ),
    re.ASCII,
)
_RECOVERY = re.compile(
    r"F6_PG_RECOVERY gate=(?:available|disabled) (?:used=0 outcome=clean|used=[01] first=08003 "
    r"phase=(?:writer|observer)_(?:connect|identity) outcome=(?:denied|attempted|failed|recovered))",
    re.ASCII,
)
_FINAL = re.compile(
    rf"{_PREFIX} final outcome=(pass|failed|integrity) native_rc=([0-5]) expected=([0-9]{{1,3}}) ordinary_passed=([0-9]{{1,3}})",
    re.ASCII,
)
_IDENTITY = frozenset({"anchored", "unverified"})
_END = frozenset(
    {
        "same_running",
        "running_unverified",
        "stopped",
        "oom",
        "restarted",
        "changed",
        "unverified",
    }
)
_CLEANUP = frozenset({"removed", "not_created", "unverified"})
_MAX_RECEIPT = 8192

# Even an otherwise grammar-shaped stdout token is not safe unless it is
# a reviewed stage/class and (for cases) the pinned current cohort alias.
_POINTS = frozenset(
    """
none unknown writer_connect observer_connect writer_identity observer_identity
fresh_writer_connect fresh_observer_connect fresh_writer_identity fresh_observer_identity
proof_before proof_after synthetic_proof unwind unwind_dispose fixture_dispose recovery_record
recovery_gate pair_admit recovery_classify recovery_deadline schema_cleanup_identity
pair_enter pair_exit pair_context_unresolved schema_setup_unresolved schema_raw_checkout
schema_ddl_execute schema_file_read schema_ready_flag seed scenario_invoke postcondition
schema_cleanup generation_setup reserve_stub_setup worker_status diagnostic_query_or_cardinality
diagnostic_tuple wire_count reservation second_tick privacy synthetic_body_identity synthetic_body_row
synthetic_seed synthetic_gate_setup synthetic_body_ledger synthetic_recovery_assertion wrapper
""".split()
)


def _event_allowed(match, cohort):
    alias, phase, *labels = match.groups()
    if phase in reporter.PHASES:
        _, aliases = reporter.load_map()
        active = reporter.cohort_plan(aliases, cohort)
        if alias not in {aliases[node] for node in active}:
            return False
    elif alias != "T000":
        return False
    types = {name for _, name in reporter._trusted_classes()} | {"none", "unknown"}
    return all(
        stage in _POINTS and cls in types
        for stage, cls in zip(labels[::2], labels[1::2], strict=True)
    )


def parse(raw, cohort, native):
    if (
        cohort not in _COUNTS
        or not 0 <= native <= 255
        or len(raw) > _MAX_RECEIPT
        or b"\r" in raw
        or not raw.endswith(b"\n")
    ):
        return (), False
    try:
        # Split only on literal LF: no VT/FF/Unicode line handling.
        lines = raw[:-1].decode("ascii").split("\n")
    except UnicodeError:
        return (), False
    count = _COUNTS[cohort]
    expected_before = f"F6_RUNTIME_COHORT cohort={cohort} phase=before state="
    expected_after = f"F6_RUNTIME_COHORT cohort={cohort} phase=after state="
    expected_cleanup = f"F6_RUNTIME_COHORT cohort={cohort} phase=cleanup state="
    before, after, cleanup, final = None, None, None, None
    started, recovery, truncated = False, False, False
    event_count = 0
    for line in lines:
        if (
            line.startswith(expected_before)
            and before is None
            and not started
            and after is None
        ):
            before = line[len(expected_before) :]
            if before not in _IDENTITY:
                return (), False
        elif (
            line == f"{_PREFIX} start"
            and not started
            and before is not None
            and after is None
        ):
            started = True
        elif (
            (event := _EVENT.fullmatch(line))
            and started
            and not recovery
            and not truncated
            and final is None
            and after is None
        ):
            event_count += 1
            if event_count > 16 or not _event_allowed(event, cohort):
                return (), False
        elif (
            line == f"{_PREFIX} events=truncated"
            and started
            and event_count == 16
            and not truncated
            and not recovery
            and final is None
            and after is None
        ):
            truncated = True
        elif (
            _RECOVERY.fullmatch(line)
            and started
            and not recovery
            and final is None
            and after is None
        ):
            recovery = True
        elif (
            (match := _FINAL.fullmatch(line))
            and started
            and final is None
            and after is None
        ):
            outcome, pytest_rc, n, ordinary = match.groups()
            if int(n) != count or int(ordinary) > count:
                return (), False
            final = (outcome, int(pytest_rc), int(ordinary))
        elif (
            line == f"{_PREFIX} final outcome=bootstrap_error"
            and final is None
            and after is None
        ):
            final = ("bootstrap_error", 3, 0)
        elif line.startswith(expected_after) and after is None and cleanup is None:
            after = line[len(expected_after) :]
            if after not in _END:
                return (), False
        elif (
            line.startswith(expected_cleanup) and cleanup is None and after is not None
        ):
            cleanup = line[len(expected_cleanup) :]
            if cleanup not in _CLEANUP:
                return (), False
        else:
            return (), False
    # Teardown must be evidenced before an ordinary downstream cohort. Lack
    # of an independently matched after anchor cannot authorize a PASS.
    result = (
        native == 0
        and before == "anchored"
        and started
        and recovery
        and not event_count
        and not truncated
        and final == ("pass", 0, count)
        and after == "same_running"
        and cleanup == "removed"
    )
    return tuple(lines), result


def main(args):
    if len(args) != 3 or args[0] not in _COUNTS or not _NATIVE.fullmatch(args[1]):
        return 4
    cohort, status, filename = args
    try:
        with Path(filename).open("rb") as file:
            raw = file.read(_MAX_RECEIPT + 1)
        lines, ok = parse(raw, cohort, int(status))
    except (OSError, ValueError):
        return 4
    if not lines:
        print(f"F6_RUNTIME_COHORT cohort={cohort} phase=receipt state=unverified")
        return 4
    for line in lines:
        print(line)
    return 0 if ok else 4


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
