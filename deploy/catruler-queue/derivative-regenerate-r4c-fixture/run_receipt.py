"""Foreground wrapper for the exact owned R4C synthetic fixture only."""

import hashlib
import json
import math
import os
import re
import stat
import subprocess
import sys
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

D = Path(__file__).resolve().parent
REPO = D.parents[2]
PARENT = REPO.parent
RUNNER_SHA = "ffdbe20bc569f71cb2a4abc9e943b235d344001d93d2fe5e9135a673bd453cb9"
FIXTURE_SHA = "38c6a5a1836093fc85bca0116596aaa76fa19367f85a9176c03cad2575a5a5c6"
RAW = "9b813c2e4e0c24fe9516664a5100f2a8f37a33034416d3b5581969813ba23dab"
OVERLAY = "94e6af1c35da55da60e08b86140fc8e5f58bb4091a71a6ddcd412e63243e9d22"
MAX_LINE = 8192
MAX_PROGRESS = 256
MAX_BYTES = 262144
RESERVE_FINAL = 4096
GROUPS = {"A1", "A2", "B_ACK", "C"}
SCOPES = {
    "exact",
    "remap",
    "r4c-old-observed-save",
    "r4c-old-saved-save",
    "r4c-old-observed-read",
    "r4c-read-timeout",
    "r4c-temp-unknown",
    "r4c-save-unknown",
    "r4c-wall-unknown",
    "r4c-old-post",
    "r4c-retry",
    "r4c-malformed-save",
    "r4c-duplicate-save",
    "r4c-read-diff",
    "r4c-wrong-post",
    "r4c-started-noop",
    "r4c-claim-ack",
    "r4c-start-ack",
    "r4c-terminal-ack",
    "r4c-intent-ack",
    "r4c-save-intent-ack",
    "r4c-save-finish-ack",
    "r4c-wall-finish-ack",
    "r4c-temp-intent-ack",
    "r4c-race",
    "r4c-deferred-early",
    "r4c-deferred-expire",
    "r4c-gate",
    "r4c-concurrent",
    "r4c-drift",
    "r4c-ready-noop",
    "r4c-origin-fault",
    "r4c-photo-stale",
    "r4c-photo-delayed",
}
MARKERS = {
    "C01_GOLDEN_STOCK_OK",
    "E01_ACTUAL_PRIOR_B2_MOCK_READY_BEFORE_R4C_DDL",
    "E01_PRIOR_B2_NAMESPACE_EXACT_RAW_COUNTER_RESTORED",
    "E01_FRESH_MARKER_ATOMIC_OLD_ACTUAL_B2_READY_NO_ADOPTION_EXACT_ACL_UNION",
    "E07_ACTUAL_CLI_SUPERVISOR_ADMIN_V1_AND_LEGACY_CATALOG_HOLD",
    "E07_ACTUAL_LEASE_ONLY_MIXED_STOCK_PREP_UNKNOWN_DERIVATIVE_UNCHANGED",
    "E02_E05_E06_ACTUAL_GENERATED_BYTES_VK_MULTIPART_EXACT_NEW_POST_ONE_READ_REMAP_COLLISION_UNKNOWN",
    "E05_E06_ACTUAL_CLAIM_TEMP_SAVE_WALL_START_TERMINAL_ACK_LOSS_NO_REPLAY",
    "R4C_COHORT_B_ACK_ASSERTIONS_PASS_SYNTHETIC",
    "E02_FRESH_B2_MOCK_FIVE_REQUESTS_READY_EXCEPT_ONE_STARTED_UNKNOWN_ONE_DEBIT_EACH",
    "E03_STALE_SCOPE_ROLE_PROOF_TARGET_HISTORY_NO_VK_CALLBACK",
    "E03_KNOWN_CLAIM_TYPED_PHOTO_STALE_AND_DELAYED_PROOF_NO_LEAF",
    "E04_ACTUAL_DISTINCT_BACKEND_SEND_CLAIM_NOWAIT_DEFERRED_ROLLBACK_NO_RECLAIM",
    "E06_ACTUAL_NO_READ_RECEIPT_GENERIC_FINISH_UNKNOWN_NO_MINT",
    "E05_CONCURRENT_ONE_USE_SAVE_WALL_READ_DENIED_FIRST_BURNS",
    "R4C_COHORT_C_ASSERTIONS_PASS_SYNTHETIC",
    "E07_E08_ELAPSED_MIXED_STOCK_SWEEP_EXACT_NO_MUTATION_READ_ONLY_AND_ACL_PARITY",
}
STATUSES = {
    None,
    "prep_claimed",
    "prep_claim_current",
    "prepared",
    "prep_unresolved",
    "prep_budget_exhausted",
    "free_cap_exhausted",
}
PHASES = {
    "pending",
    "claimed",
    "attempt_db_only",
    "planned",
    "next",
    "reserved",
    "possible_wire",
    "all_stored",
    "ready",
}
FILES = {
    "derivative_admission.py",
    "derivative_regenerate_r4a.py",
    "derivative_regenerate_r4b2.py",
    "derivative_regenerate_r4c.py",
    "test_r4c.py",
    "runtime.py",
    "run_local.py",
}
EXCEPTIONS = {
    "DerivativeAdmissionError",
    "AssertionError",
    "DBAPIError",
    "IntegrityError",
    "OperationalError",
    "TimeoutError",
    "ConnectionError",
    "RuntimeError",
    "ValueError",
    "TypeError",
    "ProviderError",
}
SQLSTATES = {
    "23514",
    "23505",
    "55P03",
    "57014",
    "42501",
    "40001",
    "40P01",
    "25P02",
    "08006",
    "08003",
}
COUNTS = {
    "regeneration_claim_witness_v4",
    "regeneration_b2_prepare_attempt_v4",
    "regeneration_b2_start_witness_v4",
    "regeneration_b2_reservation_v4",
    "regeneration_b2_wire_v4",
    "regeneration_b2_result_v4",
    "regeneration_generated_origin_v4",
}


TRACE_PATHS = {
    str(D / "test_r4c.py"): "test_r4c.py",
    str(D / "run_local.py"): "run_local.py",
    str(REPO / "app/publication_queue/repository.py"): "repository.py",
    str(
        REPO / "app/publication_queue/derivative_admission.py"
    ): "derivative_admission.py",
    str(
        REPO / "app/publication_queue/derivative_regenerate_r4a.py"
    ): "derivative_regenerate_r4a.py",
    str(
        REPO / "app/publication_queue/derivative_regenerate_r4b2.py"
    ): "derivative_regenerate_r4b2.py",
    str(
        REPO / "app/publication_queue/derivative_regenerate_r4c.py"
    ): "derivative_regenerate_r4c.py",
    str(
        REPO / "app/publication_queue/derivative_reuse_r3.py"
    ): "derivative_reuse_r3.py",
    str(REPO / "app/publication_queue/runtime.py"): "runtime.py",
    str(REPO / "app/publication_queue/vk_queue.py"): "vk_queue.py",
    str(REPO / "app/publication_queue/runtime_vk.py"): "runtime_vk.py",
}
TRACE_FUNCTIONS = {
    "<module>",
    "main",
    "need",
    "exercise",
    "before_r4c",
    "prepare",
    "prepare_cohort",
    "send_positive",
    "exercise_result",
    "exercise_ack",
    "exercise_claim_boundaries",
    "exercise_wire_race",
    "publish",
    "no_repeat",
    "proof_without_effects",
    "snapshot",
    "sweep",
    "claim_prep",
    "prep_fence",
    "_claim",
    "_event",
    "_gate",
    "_bound",
    "_bound_stock_rows",
    "_bind",
    "_bind_fields",
    "acquire",
    "require",
    "gate_wire",
    "reserve",
    "reconcile_save",
    "finish",
    "known",
    "identity_read_ticket",
    "record_identity",
    "finish_identity_unknown",
    "_current_evidence",
    "_fresh",
    "report",
    "gate",
    "start",
    "generate",
    "store",
    "prepare_from_claim",
    "publish_once",
    "once",
}
TRACE_EXCEPTIONS = EXCEPTIONS | {
    "UniqueViolationError",
    "CheckViolationError",
    "ForeignKeyViolationError",
    "InsufficientPrivilegeError",
    "QueryCanceledError",
    "LockNotAvailableError",
    "ProgrammingError",
    "InterfaceError",
    "InvalidRequestError",
    "UndefinedColumnError",
    "NotNullViolationError",
    "DataError",
    "BlockedError",
    "RuntimeDeniedError",
}


class TraceCursor:
    """Only retain allowlisted exact source location plus exception class."""

    def __init__(self):
        self.frame = None

    def observe(self, raw):
        if len(raw) > MAX_LINE or not raw.endswith(b"\n"):
            return None
        try:
            s = raw[:-1].decode("ascii")
        except UnicodeDecodeError:
            return None
        if s == "Traceback (most recent call last):":
            self.frame = None
            return None
        match = re.fullmatch(
            r'  File "([^"]{1,512})", line ([0-9]{1,5}), in ([A-Za-z_][A-Za-z0-9_]{0,79}|<module>)',
            s,
        )
        if (
            match
            and match[1] in TRACE_PATHS
            and match[3] in TRACE_FUNCTIONS
            and 1 <= int(match[2]) <= 10000
        ):
            self.frame = {
                "file": TRACE_PATHS[match[1]],
                "function": match[3],
                "line": int(match[2]),
            }
            return None
        # Do not preserve prefixes or any text beyond the known class.
        match = re.match(
            r"^(?:[A-Za-z_][A-Za-z0-9_]*\.){0,10}([A-Za-z_][A-Za-z0-9_]{0,80})(?::|$)",
            s,
        )
        if not match or not self.frame or match[1] not in TRACE_EXCEPTIONS:
            return None
        value = self.frame | {"exception_type": match[1]}
        code = re.search(r"\bSQLSTATE(?:=|:| )+([0-9A-Z]{5})\b", s)
        if code and code[1] in SQLSTATES:
            value["sqlstate"] = code[1]
        self.frame = None
        return {"source_trace": value}


def number(v, low, high):
    return (
        type(v) in (int, float)
        and low <= v <= high
        and (type(v) in (int,) or math.isfinite(v))
    )


def integer(v, low, high):
    return type(v) in (int,) and low <= v <= high


def stamp(v):
    if type(v) not in (str,) or not re.fullmatch(
        r"202[6-9]-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?\+00:00", v
    ):
        return False
    try:
        return datetime.fromisoformat(v).utcoffset().total_seconds() == 0
    except ValueError:
        return False


def enum(v, allowed):
    return (v is None or type(v) in (str,)) and v in allowed


def unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate")
    return result


def scope_record(data):
    if (
        type(data) not in (dict,)
        or not enum(data.get("scope"), SCOPES)
        or not stamp(data.get("db_start"))
    ):
        return None
    if not integer(data.get("elapsed_ms"), 0, 600000) or not integer(
        data.get("mock_handler_count"), 0, 5
    ):
        return None
    status = data.get("status")
    if (
        type(status) not in (dict,)
        or set(status) != {"claim", "verify", "prepare"}
        or not all(enum(v, STATUSES) for v in status.values())
    ):
        return None
    return {
        k: data[k]
        for k in ("scope", "db_start", "elapsed_ms", "mock_handler_count", "status")
    }


SEND_PHASES = {
    "acquire",
    "_before_role",
    "_current_evidence",
    "_bind_fields",
    "_bind",
    "reserve",
    "reconcile_save",
    "finish",
    "known",
    "identity_read_ticket",
    "record_identity",
    "finish_identity_unknown",
    "gate_wire",
    "mock_handler",
    "publish",
    "case",
    "diagnostic",
}
SEND_RESULTS = {
    "confirmed",
    "confirmed_unverified",
    "accepted_unverified",
    "not_admitted",
    "upload_unknown",
    "unknown",
    "idle",
    "save_intent_unresolved",
    "temp_observed/save_unconfirmed",
    "no_known_receipt",
    "other",
}
SEND_STATES = {
    None,
    "pending",
    "preparing",
    "ready",
    "uploading",
    "intent",
    "accepted",
    "confirmed",
    "upload_unknown",
    "unknown",
    "missed",
    "prep_unknown",
}
SEND_SQLSTATES = SQLSTATES | {"42702", "42703", "42883", "42P01", "42804"}
SEND_CLASSES = TRACE_EXCEPTIONS | {
    "ReadTimeout",
    "ConnectTimeout",
    "AmbiguousColumnError",
    "other",
}
SEND_FILES = FILES | {
    "derivative_reuse_r3.py",
    "runtime_vk.py",
    "vk_queue.py",
    "vk_worker.py",
    "poster.py",
}
SEND_FUNCTIONS = (
    TRACE_FUNCTIONS
    | SEND_PHASES
    | {
        "exercise_result",
        "exercise_ack",
        "exercise_wire_race",
        "observe_send_case",
        "call",
        "observed_publish",
        "__call__",
        "_publish_scoped",
        "send_once",
        "handle_async_request",
        "_temp_once",
        "role_secret",
        "publish_regeneration_r4c",
        "wrap",
        "wrapped",
        "lost",
        "no_repeat",
        "proof_without_effects",
    }
)


def send_hold(v):
    if type(v) not in (dict,) or set(v) != {
        "scope",
        "expected",
        "results",
        "state",
        "factory_count",
        "roles",
        "wire_counts",
        "census",
        "phases",
        "exceptions",
    }:
        return None
    if (
        not enum(v["scope"], SCOPES)
        or not enum(v["expected"], SEND_RESULTS | {"not_confirmed"})
        or not enum(v["state"], SEND_STATES)
        or not integer(v["factory_count"], 0, 100)
    ):
        return None
    if (
        type(v["results"]) not in (list,)
        or len(v["results"]) > 4
        or not all(enum(x, SEND_RESULTS) for x in v["results"])
        or type(v["roles"]) not in (list,)
        or len(v["roles"]) > 8
        or not all(
            enum(x, {"reader", "community", "photo", "provider"}) for x in v["roles"]
        )
        or type(v["phases"]) not in (list,)
        or len(v["phases"]) > 48
        or not all(enum(x, SEND_PHASES) for x in v["phases"])
    ):
        return None
    c = v["wire_counts"]
    if (
        type(c) not in (dict,)
        or set(c) != {"grant", "upload", "save", "wall", "read"}
        or not all(integer(x, 0, 12) for x in c.values())
    ):
        return None
    if (
        type(v["census"]) not in (list,)
        or len(v["census"]) not in (0, 9)
        or not all(integer(x, 0, 30) for x in v["census"])
    ):
        return None
    errors = []
    if type(v["exceptions"]) not in (list,) or not 1 <= len(v["exceptions"]) <= 8:
        return None
    for item in v["exceptions"]:
        if type(item) not in (dict,) or set(item) != {
            "phase",
            "exception_type",
            "sqlstate",
            "file",
            "function",
            "line",
        }:
            return None
        if not enum(item["phase"], SEND_PHASES) or not enum(
            item["exception_type"], SEND_CLASSES
        ):
            return None
        x = {k: item[k] for k in ("phase", "exception_type")}
        x["sqlstate"] = (
            item["sqlstate"]
            if enum(item["sqlstate"], SEND_SQLSTATES | {None})
            else None
        )
        if (
            enum(item["file"], SEND_FILES)
            and enum(item["function"], SEND_FUNCTIONS)
            and integer(item["line"], 1, 10000)
        ):
            x.update({k: item[k] for k in ("file", "function", "line")})
        else:
            x.update({"file": None, "function": None, "line": None})
        errors.append(x)
    if not any(x["phase"] == "case" for x in errors):
        return None
    return v | {"exceptions": errors}


def _filter_line(raw):
    """Project trusted fixture markers, never preserve arbitrary strings."""
    if len(raw) > MAX_LINE or not raw.endswith(b"\n"):
        return None
    try:
        s = raw[:-1].decode("ascii")
    except UnicodeDecodeError:
        return None
    if s in MARKERS:
        return {"marker": s}
    try:
        d = json.loads(
            s,
            object_pairs_hook=unique,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError()),
        )
    except (ValueError, RecursionError):
        return None
    if type(d) not in (dict,):
        return None
    if d == {"synthetic_cleanup": "PROVEN"}:
        return {"cleanup_observed": True}
    if d == {
        "FINAL_CATALOG_PARITY": True,
        "catalog_rows": 2744,
        "catalog_sha": OVERLAY,
        "FIXTURE_DISPOSABLE_NO_RAW_REVOKE_CLAIM": True,
    }:
        return {"catalog_parity": OVERLAY}
    if (
        d.get("R4C_E01_E08"),
        d.get("candidate_access"),
        d.get("production_access"),
        d.get("activation"),
        d.get("active_send"),
        d.get("cleanup"),
        d.get("r4c_raw_catalog_sha256"),
        d.get("r4c_worker_catalog_sha256"),
    ) == (
        "LOCAL_SYNTHETIC_MOCK_ONLY",
        "OWNED_LOCAL_SYNTHETIC_ONLY",
        "NONE",
        "NOT_RUN",
        "NOT_RUN",
        "PROVEN",
        RAW,
        OVERLAY,
    ):
        return {
            "scope_complete": "LOCAL_SYNTHETIC_MOCK_ONLY",
            "raw": RAW,
            "overlay": OVERLAY,
        }
    for name in ("synthetic_inspect_gates", "synthetic_resource_gates"):
        keys = (
            {
                "exact_data_tmpfs",
                "network_none",
                "no_ports",
                "one_owned_bind",
                "only_owned_mounts",
                "private_parent",
                "read_only",
                "running",
                "socket_inode",
                "unprivileged",
            }
            if name == "synthetic_inspect_gates"
            else {"effective_caps_zero", "memory_exact", "no_new_privs", "pids_exact"}
        )
        if (
            set(d) == {name}
            and type(d[name]) in (dict,)
            and set(d[name]) == keys
            and all(v is True for v in d[name].values())
        ):
            return {"gates": name}
    if set(d) == {"R4C_SEND_DIAGNOSTIC_HOLD"}:
        value = send_hold(d["R4C_SEND_DIAGNOSTIC_HOLD"])
        return {"send_hold": value} if value is not None else None
    if set(d) == {"R4C_PREPARATION_SCOPE"}:
        p = scope_record(d["R4C_PREPARATION_SCOPE"])
        return {"preparation": p} if p else None
    if set(d) == {"R4C_PREPARATION_DIAGNOSTIC_HOLD"}:
        x = d["R4C_PREPARATION_DIAGNOSTIC_HOLD"]
        p = scope_record(x)
        if not p:
            return None
        for k in ("db_now", "due"):
            if stamp(x.get(k)):
                p[k] = x[k]
        for k in (
            "seconds_to_due",
            "seconds_to_deadline",
            "seconds_to_lease",
            "seconds_to_free_proof",
            "seconds_to_billing_proof",
        ):
            if number(x.get(k), -86400, 86400):
                p[k] = x[k]
        if enum(x.get("appointment_state"), {"pending", "preparing", "ready"}) and type(
            x.get("prepare_started")
        ) in (bool,):
            p["appointment_state"] = x["appointment_state"]
            p["prepare_started"] = x["prepare_started"]
        report = x.get("report")
        if (
            type(report) in (dict,)
            and enum(report.get("stage"), PHASES)
            and integer(report.get("prefix"), 0, 5)
            and type(report.get("within_window")) in (bool,)
        ):
            p["report"] = {k: report[k] for k in ("stage", "prefix", "within_window")}
        counts = x.get("counts")
        if (
            type(counts) in (dict,)
            and set(counts) == COUNTS
            and all(integer(v, 0, 5) for v in counts.values())
        ):
            p["counts"] = counts
        statuses = x.get("generation_statuses")
        if (
            type(statuses) in (list,)
            and len(statuses) <= 5
            and all(
                type(v) in (list,)
                and len(v) == 2
                and integer(v[0], 0, 4)
                and enum(v[1], {"planned", "reserved", "ready", "free_cap_exhausted"})
                for v in statuses
            )
        ):
            p["generation_statuses"] = statuses
        ex = x.get("exception")
        if type(ex) in (dict,):
            q = {}
            for k, allowed in (
                ("exception_type", EXCEPTIONS),
                ("file", FILES),
                ("sqlstate", SQLSTATES | {None}),
                (
                    "phase",
                    {
                        "claim",
                        "verify",
                        "start",
                        "reserve",
                        "generate",
                        "store",
                        "finish",
                        "gate",
                    },
                ),
            ):
                if enum(ex.get(k), allowed):
                    q[k] = ex[k]
            if integer(ex.get("line"), 1, 10000):
                q["line"] = ex["line"]
            p["exception"] = q
        return {"preparation_hold": p}
    for label, dest in (
        ("R4C_COHORT_PREPARED", "cohort_prepared"),
        ("R4C_COHORT_SEND_ASSERTIONS_PASS_SYNTHETIC", "cohort_send"),
        ("R4C_COHORT_CAPACITY_HOLD", "cohort_capacity_hold"),
    ):
        if set(d) != {label}:
            continue
        p = d[label]
        if (
            type(p) not in (dict,)
            or not enum(p.get("group"), GROUPS)
            or not stamp(p.get("db_now"))
            or not stamp(p.get("due"))
        ):
            return None
        result = {k: p[k] for k in ("group", "db_now", "due")}
        if dest == "cohort_prepared":
            if (
                not integer(p.get("prepared_count"), 1, 10)
                or not integer(p.get("total_claimed"), 1, 34)
                or not number(p.get("seconds_remaining"), 0, 600)
            ):
                return None
            result.update(
                {
                    k: p[k]
                    for k in ("prepared_count", "total_claimed", "seconds_remaining")
                }
            )
        elif dest == "cohort_send" and p.get("synthetic_only") is not True:
            return None
        elif dest == "cohort_capacity_hold":
            if not enum(p.get("scope"), SCOPES):
                return None
            result["scope"] = p["scope"]
        return {dest: result}
    return None


def filter_line(raw):
    try:
        return _filter_line(raw)
    except (ValueError, OverflowError, TypeError, KeyError, RecursionError):
        return None


def valid_projection(obj):
    if type(obj) not in (dict,):
        return False
    if set(obj) == {"marker"}:
        return enum(obj["marker"], MARKERS)
    if set(obj) == {"source_trace"}:
        t = obj["source_trace"]
        return (
            type(t) in (dict,)
            and set(t)
            in (
                {"file", "function", "line", "exception_type"},
                {"file", "function", "line", "exception_type", "sqlstate"},
            )
            and enum(t.get("file"), set(TRACE_PATHS.values()))
            and enum(t.get("function"), TRACE_FUNCTIONS)
            and integer(t.get("line"), 1, 10000)
            and enum(t.get("exception_type"), TRACE_EXCEPTIONS)
            and ("sqlstate" not in t or enum(t["sqlstate"], SQLSTATES))
        )
    if set(obj) == {"gates"}:
        return enum(
            obj["gates"], {"synthetic_inspect_gates", "synthetic_resource_gates"}
        )
    if obj in (
        {"cleanup_observed": True},
        {"catalog_parity": OVERLAY},
        {"scope_complete": "LOCAL_SYNTHETIC_MOCK_ONLY", "raw": RAW, "overlay": OVERLAY},
    ):
        return True
    for dest, label in (
        ("send_hold", "R4C_SEND_DIAGNOSTIC_HOLD"),
        ("preparation", "R4C_PREPARATION_SCOPE"),
        ("preparation_hold", "R4C_PREPARATION_DIAGNOSTIC_HOLD"),
        ("cohort_prepared", "R4C_COHORT_PREPARED"),
        ("cohort_send", "R4C_COHORT_SEND_ASSERTIONS_PASS_SYNTHETIC"),
        ("cohort_capacity_hold", "R4C_COHORT_CAPACITY_HOLD"),
    ):
        if set(obj) == {dest} and type(obj[dest]) in (dict,):
            source = dict(obj[dest])
            if dest == "cohort_send":
                source["synthetic_only"] = True
            try:
                raw = (
                    json.dumps(
                        {label: source}, ensure_ascii=True, allow_nan=False
                    ).encode("ascii")
                    + b"\n"
                )
                return filter_line(raw) == obj
            except (ValueError, TypeError, RecursionError):
                return False
    return False


class Evidence:
    def __init__(self):
        self.cleanup = self.parity = self.complete = 0
        self.markers = Counter()
        self.groups = Counter()
        self.gates = set()
        self.prepared = Counter()
        self.cohorts = Counter()
        self.cohort_details = {}
        self.invalid = False

    def add(self, obj):
        if not valid_projection(obj):
            self.invalid = True
            return
        self.cleanup += int(obj.get("cleanup_observed") is True)
        self.parity += int(obj.get("catalog_parity") == OVERLAY)
        self.complete += int(obj.get("scope_complete") == "LOCAL_SYNTHETIC_MOCK_ONLY")
        if "marker" in obj:
            self.markers[obj["marker"]] += 1
        if "gates" in obj:
            self.gates.add(obj["gates"])
        if "cohort_send" in obj:
            self.groups[obj["cohort_send"]["group"]] += 1
        if "cohort_prepared" in obj:
            row = obj["cohort_prepared"]
            key = row["group"]
            self.cohorts[key] += 1
            self.cohort_details[key] = (row["prepared_count"], row["total_claimed"])
        if "preparation" in obj:
            row = obj["preparation"]
            if (
                row["status"]
                != {
                    "claim": "prep_claimed",
                    "verify": "prep_claim_current",
                    "prepare": "prepared",
                }
                or row["mock_handler_count"] != 5
            ):
                self.invalid = True
            self.prepared[row["scope"]] += 1
        if (
            "send_hold" in obj
            or "preparation_hold" in obj
            or "cohort_capacity_hold" in obj
            or "source_trace" in obj
        ):
            self.invalid = True

    def passed(self, rc, truncated):
        return (
            rc == 0
            and not truncated
            and not self.invalid
            and self.cleanup == self.parity == self.complete == 1
            and self.markers == Counter({m: 1 for m in MARKERS})
            and self.groups == Counter({"A1": 1, "A2": 1})
            and self.gates == {"synthetic_inspect_gates", "synthetic_resource_gates"}
            and self.prepared
            == Counter({scope: 1 for scope in SCOPES - {"r4c-started-noop"}})
            and self.cohorts == Counter({k: 1 for k in GROUPS})
            and self.cohort_details
            == {"A1": (8, 8), "A2": (8, 16), "B_ACK": (8, 24), "C": (10, 34)}
        )


def lines(stream):
    while True:
        part = stream.readline(MAX_LINE + 1)
        if not part:
            return
        if len(part) > MAX_LINE or not part.endswith(b"\n"):
            while part and not part.endswith(b"\n"):
                part = stream.readline(MAX_LINE + 1)
            continue
        yield part


class Receipt:
    def __init__(self, fd):
        self.fd = fd
        self.count = 0
        self.size = 0
        self.truncated = False
        self.closed = False
        self.evidence = Evidence()

    def write(self, obj, final=False):
        if self.closed:
            raise RuntimeError("RECEIPT_CLOSED")
        raw = (
            json.dumps(obj, separators=(",", ":"), sort_keys=True).encode("ascii")
            + b"\n"
        )
        if not final and (
            self.count >= MAX_PROGRESS
            or self.size + len(raw) > MAX_BYTES - RESERVE_FINAL
        ):
            self.truncated = True
            return
        if self.size + len(raw) > MAX_BYTES:
            raise RuntimeError("RECEIPT_CAP")
        while raw:
            used = os.write(self.fd, raw)
            if used <= 0:
                raise RuntimeError("RECEIPT_WRITE")
            self.size += used
            raw = raw[used:]
        os.fsync(self.fd)
        self.count += 1

    def record(self, obj):
        self.evidence.add(obj)
        self.write(obj)

    def finish(self, rc):
        passed = self.evidence.passed(rc, self.truncated)
        result = {
            "terminal": True,
            "child_rc": rc,
            "cleanup": "PROVEN" if self.evidence.cleanup == 1 else "UNKNOWN",
            "functional": "SYNTHETIC_PASS" if passed else "HOLD",
            "truncated": self.truncated,
            "production": "NOT_RUN",
        }
        self.write(result, final=True)
        self.closed = True
        return result


def emit(obj):
    # The foreground console can disappear; receipt persistence happens first.
    try:
        print(json.dumps(obj, sort_keys=True), flush=True)
    except BrokenPipeError:
        pass


def read_summary(raw, nonce):
    """Read only a bounded receipt, never echo its arbitrary content."""
    unknown = {"receipt_id": nonce, "functional": "UNKNOWN", "cleanup": "UNKNOWN"}
    if len(raw) > MAX_BYTES or not re.fullmatch("[0-9a-f]{32}", nonce):
        return unknown
    parts = raw.splitlines(keepends=True)
    if not parts or len(parts) > MAX_PROGRESS + 1:
        return unknown
    records = []
    try:
        for part in parts:
            if not part.endswith(b"\n"):
                # A torn final record is not a final receipt.
                break
            records.append(json.loads(part.decode("ascii"), object_pairs_hook=unique))
    except (ValueError, UnicodeDecodeError, RecursionError):
        return unknown
    if (
        not records
        or type(records[0]) not in (dict,)
        or set(records[0]) != {"receipt_id", "runner_sha", "fixture_sha", "started_utc"}
    ):
        return unknown
    h = records[0]
    if (
        h["receipt_id"] != nonce
        or h["runner_sha"] != RUNNER_SHA
        or h["fixture_sha"] != FIXTURE_SHA
        or not stamp(h["started_utc"])
    ):
        return unknown
    ev = Evidence()
    terminal = []
    traces = []
    send_holds = []
    for i, obj in enumerate(records[1:], 1):
        if type(obj) not in (dict,):
            return unknown
        if obj.get("terminal") is True:
            terminal.append((i, obj))
        elif not valid_projection(obj):
            return unknown
        else:
            ev.add(obj)
            if "source_trace" in obj:
                traces.append(obj["source_trace"])
            if "send_hold" in obj:
                send_holds.append(obj["send_hold"])
    summary = unknown | {
        "source_traces": traces[-8:],
        "send_holds": send_holds[-3:],
        "prepared_count": len(ev.prepared),
        "markers": sorted(ev.markers),
        "cohort_send": sorted(ev.groups),
    }
    if (
        len(terminal) != 1
        or terminal[0][0] != len(records) - 1
        or not raw.endswith(b"\n")
    ):
        return summary
    t = terminal[0][1]
    if (
        set(t)
        != {"terminal", "child_rc", "cleanup", "functional", "truncated", "production"}
        or not integer(t["child_rc"], -255, 255)
        or type(t["truncated"]) not in (bool,)
        or t["production"] != "NOT_RUN"
        or not enum(t["functional"], {"HOLD", "SYNTHETIC_PASS"})
        or not enum(t["cleanup"], {"PROVEN", "UNKNOWN"})
    ):
        return summary
    passed = ev.passed(t["child_rc"], t["truncated"])
    if t["functional"] != ("SYNTHETIC_PASS" if passed else "HOLD") or t["cleanup"] != (
        "PROVEN" if ev.cleanup == 1 else "UNKNOWN"
    ):
        return summary
    return summary | {
        "child_rc": t["child_rc"],
        "functional": t["functional"],
        "cleanup": t["cleanup"],
        "truncated": t["truncated"],
    }


def drain(child, receipt):
    """Never wait with an unread owned child pipe after receipt failure."""
    failed = False
    trace = TraceCursor()
    for line in lines(child.stdout):
        if failed:
            continue
        try:
            obj = filter_line(line)
            if obj is None:
                obj = trace.observe(line)
            if obj is not None:
                receipt.record(obj)
                emit(obj)
        except Exception:
            # Continue draining even if disk/console/parser fails. No terminal
            # receipt is issued from an incomplete persistence interval.
            failed = True
    return child.wait(), failed


def status(nonce):
    if not re.fullmatch("[0-9a-f]{32}", nonce):
        raise SystemExit(2)
    pd = os.open(PARENT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        s = os.fstat(pd)
        if s.st_uid != os.geteuid() or stat.S_IMODE(s.st_mode) != 0o700:
            raise SystemExit("PRIVATE_PARENT_REQUIRED")
        dd = os.open(
            "receipt-r4c-" + nonce,
            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
            dir_fd=pd,
        )
        try:
            s = os.fstat(dd)
            if s.st_uid != os.geteuid() or stat.S_IMODE(s.st_mode) != 0o700:
                raise SystemExit("PRIVATE_RECEIPT_DIR_REQUIRED")
            fd = os.open(
                "receipt.jsonl", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dd
            )
            try:
                s = os.fstat(fd)
                if (
                    not stat.S_ISREG(s.st_mode)
                    or s.st_uid != os.geteuid()
                    or stat.S_IMODE(s.st_mode) != 0o600
                    or s.st_nlink != 1
                    or s.st_size > MAX_BYTES
                ):
                    raise SystemExit("PRIVATE_RECEIPT_FILE_REQUIRED")
                data = b""
                while len(data) <= MAX_BYTES:
                    chunk = os.read(fd, min(16384, MAX_BYTES + 1 - len(data)))
                    if not chunk:
                        break
                    data += chunk
                emit(read_summary(data, nonce))
            finally:
                os.close(fd)
        finally:
            os.close(dd)
    finally:
        os.close(pd)


def main():
    if os.geteuid() == 0:
        raise SystemExit(2)
    if (
        PARENT != Path("/var/tmp/catruler-reuse-r1-local.fujm0lvm")
        or REPO.name != "source"
    ):
        raise SystemExit("EXACT_PRIVATE_PARENT_REQUIRED")
    if len(sys.argv) == 3 and sys.argv[1] == "status":
        status(sys.argv[2])
        return
    if sys.argv[1:] != ["functional"]:
        raise SystemExit(2)
    for f, expected in (
        (D / "run_local.py", RUNNER_SHA),
        (D / "test_r4c.py", FIXTURE_SHA),
    ):
        if f.is_symlink() or hashlib.sha256(f.read_bytes()).hexdigest() != expected:
            raise SystemExit("EXACT_RUNNER_FIXTURE_REQUIRED")
    pd = os.open(PARENT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        s = os.fstat(pd)
        if (
            not stat.S_ISDIR(s.st_mode)
            or s.st_uid != os.geteuid()
            or stat.S_IMODE(s.st_mode) != 0o700
        ):
            raise SystemExit("PRIVATE_PARENT_REQUIRED")
        nonce = uuid4().hex
        name = "receipt-r4c-" + nonce
        os.mkdir(name, mode=0o700, dir_fd=pd)
        os.fsync(pd)
        dd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=pd)
        try:
            s = os.fstat(dd)
            if s.st_uid != os.geteuid() or stat.S_IMODE(s.st_mode) != 0o700:
                raise SystemExit("PRIVATE_RECEIPT_DIR_REQUIRED")
            fd = os.open(
                "receipt.jsonl",
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_APPEND,
                0o600,
                dir_fd=dd,
            )
            try:
                s = os.fstat(fd)
                if (
                    not stat.S_ISREG(s.st_mode)
                    or s.st_uid != os.geteuid()
                    or stat.S_IMODE(s.st_mode) != 0o600
                    or s.st_nlink != 1
                ):
                    raise SystemExit("PRIVATE_RECEIPT_FILE_REQUIRED")
                os.fsync(dd)
                r = Receipt(fd)
                header = {
                    "receipt_id": nonce,
                    "runner_sha": RUNNER_SHA,
                    "fixture_sha": FIXTURE_SHA,
                    "started_utc": datetime.now(UTC).isoformat(),
                }
                r.write(header)
                emit({"receipt": name, "started": header})
                with subprocess.Popen(
                    [sys.executable, "-I", "-B", str(D / "run_local.py"), "functional"],
                    cwd=REPO,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                ) as child:
                    rc, persistence_failed = drain(child, r)
                if persistence_failed:
                    emit(
                        {
                            "functional": "UNKNOWN",
                            "cleanup": "UNKNOWN",
                            "child_rc": rc,
                            "receipt_failed": True,
                        }
                    )
                    raise SystemExit(1)
                try:
                    result = r.finish(rc)
                except Exception:
                    emit(
                        {
                            "functional": "UNKNOWN",
                            "cleanup": "UNKNOWN",
                            "child_rc": rc,
                            "receipt_failed": True,
                        }
                    )
                    raise SystemExit(1) from None
                emit(result)
                raise SystemExit(0 if result["functional"] == "SYNTHETIC_PASS" else 1)
            finally:
                os.close(fd)
        finally:
            os.close(dd)
    finally:
        os.close(pd)


if __name__ == "__main__":
    main()
