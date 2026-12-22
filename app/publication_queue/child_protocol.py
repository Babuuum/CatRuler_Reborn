"""One strict status/exit-code contract shared by child and supervisor."""

import re

_MAX_TOKEN_BYTES = 48
_TOKEN = re.compile(rb"[a-z][a-z_/]{0,46}\n")
_RUN_OK = frozenset(
    {
        "confirmed",
        "closed",
        "no_catchup",
        "rejected",
        "prep_failed",
        "stale",
        "blocked",
        "standby",
        "ready",
        "idle",
        "prepared",
        "busy",
        "predecessor_unverified",
    }
)
_RUN_NEG = frozenset(
    {
        "not_admitted",
        "unknown",
        "upload_unknown",
        "save_intent_unresolved",
        "temp_observed/save_unconfirmed",
        "prep_unresolved",
        "free_cap_exhausted",
        "billing_blocked",
        "accepted_unverified",
        "no_known_receipt",
    }
)
EXPIRY_OK = frozenset(
    {
        "missed_no_appointment",
        "missed",
        "prep_unknown",
        "upload_unknown",
        "unknown",
        "expiry_untouched",
    }
)
_TABLE = {
    None: (frozenset({"disabled"}), _RUN_NEG),
    "run-once": (_RUN_OK, _RUN_NEG),
    "tick": (_RUN_OK, _RUN_NEG),
    "preflight": (frozenset({"preflight_ok"}), frozenset({"not_admitted"})),
    "prepare-preflight": (
        frozenset({"preflight_ok", "standby"}),
        frozenset({"not_admitted"}),
    ),
    "publication-proof": (frozenset({"confirmed"}), frozenset({"not_admitted"})),
    "expiry-reconcile": (
        EXPIRY_OK,
        frozenset(
            {
                "expiry_not_admitted",
                "expiry_deferred",
                "expiry_unresolved",
                "not_admitted",
            }
        ),
    ),
}


def exit_code(mode, value):
    yes, no = _TABLE.get(mode, ((), ()))
    return 0 if value in yes else 1 if value in no else None


def decode_status(mode, output, returncode):
    if len(output) > _MAX_TOKEN_BYTES or not _TOKEN.fullmatch(output):
        return "child_unresolved"
    status = output[:-1].decode("ascii")
    expected = exit_code(mode, status)
    return (
        status
        if expected is not None
        and type(returncode) in (int,)
        and returncode == expected
        else "child_unresolved"
    )
