"""Pure offline tests; never execute the focused runtime."""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "focus", Path(__file__).with_name("run_focus_receipt.py")
)
f = importlib.util.module_from_spec(spec)
spec.loader.exec_module(f)


def raw(x):
    return json.dumps(x).encode() + b"\n"


def diagnostic():
    return {
        "scope": "exact",
        "expected": "confirmed",
        "result": "confirmed",
        "state": "confirmed",
        "factory_count": 13,
        "roles": ["reader", "community", "photo"],
        "wire_counts": {"grant": 4, "upload": 4, "save": 4, "wall": 1, "read": 1},
        "census": [1, 1, 4, 9, 2, 1, 5, 1, 1],
        "phases": ["acquire", "mock_handler"],
        "exceptions": [],
    }


def populate(r):
    for marker in f.FOCUS_MARKERS:
        r.record({"marker": marker})
    for gate in ("synthetic_inspect_gates", "synthetic_resource_gates"):
        r.record({"gates": gate})
    r.record(
        {
            "preparation": {
                "scope": "exact",
                "db_start": "2026-12-27T08:00:00+00:00",
                "elapsed_ms": 30000,
                "mock_handler_count": 5,
                "status": {
                    "claim": "prep_claimed",
                    "verify": "prep_claim_current",
                    "prepare": "prepared",
                },
            }
        }
    )
    r.record({"send_diagnostic": diagnostic()})
    r.record({"cleanup_observed": True})
    r.record({"catalog_parity": f.base.OVERLAY})
    r.record(
        {
            "focus_complete": "LOCAL_SYNTHETIC_MOCK_ONLY",
            "raw": f.base.RAW,
            "overlay": f.base.OVERLAY,
        }
    )


class FocusReceiptTests(unittest.TestCase):
    def test_projection(self):
        d = diagnostic()
        projected = f.filter_line(raw({"R4C_FOCUS_SEND_DIAGNOSTIC": d}))
        self.assertEqual(projected, {"send_diagnostic": d})
        self.assertTrue(f.valid(projected))
        self.assertIsNone(
            f.filter_line(raw({"R4C_FOCUS_SEND_DIAGNOSTIC": d | {"scope": "secret"}}))
        )
        self.assertIsNone(
            f.filter_line(
                raw({"R4C_FOCUS_SEND_DIAGNOSTIC": d | {"factory_count": 10**400}})
            )
        )
        self.assertIsNone(
            f.filter_line(raw({"R4C_FOCUS_SEND_DIAGNOSTIC": d | {"payload": "secret"}}))
        )
        failure = d | {
            "exceptions": [
                {
                    "phase": "mock_handler",
                    "exception_type": "AssertionError",
                    "file": "test_r4c.py",
                    "function": "secret",
                    "line": 310,
                    "sqlstate": "secret",
                }
            ]
        }
        value = f.filter_line(raw({"R4C_FOCUS_SEND_DIAGNOSTIC": failure}))
        self.assertNotIn("secret", str(value))
        self.assertTrue(f.valid(value))

    def test_structured_sqlstate_projection(self):
        errors = [
            {
                "phase": "acquire",
                "exception_type": "ProgrammingError",
                "file": "derivative_regenerate_r4c.py",
                "function": "acquire",
                "line": 181,
                "sqlstate": "42702",
            }
        ]
        failure = diagnostic() | {"result": "not_admitted", "exceptions": errors}
        value = f.filter_line(raw({"R4C_FOCUS_SEND_DIAGNOSTIC": failure}))
        self.assertEqual(value, {"send_diagnostic": failure})
        self.assertTrue(f.valid(value))
        malformed = failure | {"exceptions": [errors[0] | {"sqlstate": "private"}]}
        value = f.filter_line(raw({"R4C_FOCUS_SEND_DIAGNOSTIC": malformed}))
        self.assertIsNone(value["send_diagnostic"]["exceptions"][0]["sqlstate"])
        self.assertNotIn("private", str(value))

    def test_terminal_focus_only(self):
        nonce = "a" * 32
        with tempfile.TemporaryFile(mode="w+b") as file:
            r = f.FocusReceipt(file.fileno())
            r.write(f.header(nonce))
            populate(r)
            file.seek(0)
            partial = file.read()
            self.assertEqual(f.summary(partial, nonce)["functional"], "UNKNOWN")
            self.assertEqual(r.finish(0)["functional"], "FOCUS_SYNTHETIC_PASS")
            file.seek(0)
            full = file.read()
        checked = f.summary(full, nonce)
        self.assertEqual(checked["functional"], "FOCUS_SYNTHETIC_PASS")
        self.assertEqual(checked["full_suite"], "NOT_RUN")
        self.assertEqual(f.summary(full[:-1], nonce)["functional"], "UNKNOWN")
        self.assertEqual(f.summary(full, "b" * 32)["functional"], "UNKNOWN")
        self.assertEqual(
            f.summary(full + full.splitlines(keepends=True)[-1], nonce)["functional"],
            "UNKNOWN",
        )

    def test_partial_fail(self):
        with tempfile.TemporaryFile(mode="w+b") as file:
            r = f.FocusReceipt(file.fileno())
            populate(r)
            r.record({"send_diagnostic": diagnostic() | {"result": "not_admitted"}})
            self.assertEqual(r.finish(0)["functional"], "HOLD")
        self.assertIsNone(
            f.filter_line(
                b"E07_E08_ELAPSED_MIXED_STOCK_SWEEP_EXACT_NO_MUTATION_READ_ONLY_AND_ACL_PARITY\n"
            )
        )


if __name__ == "__main__":
    unittest.main()
