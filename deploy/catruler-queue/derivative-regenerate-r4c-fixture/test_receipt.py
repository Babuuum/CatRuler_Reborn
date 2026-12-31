"""Pure offline receipt filter and durability checks; no runner/PG."""

import io
import json
import os
import tempfile
import unittest
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

spec = spec_from_file_location("receipt", Path(__file__).with_name("run_receipt.py"))
r = module_from_spec(spec)
spec.loader.exec_module(r)


def encoded(value):
    return json.dumps(value).encode("ascii") + b"\n"


def populate(value):
    now = "2026-12-27T05:00:00+00:00"
    for marker in r.MARKERS:
        value.record({"marker": marker})
    for gate in ("synthetic_inspect_gates", "synthetic_resource_gates"):
        value.record({"gates": gate})
    for group, prepared, total in (
        ("A1", 8, 8),
        ("A2", 8, 16),
        ("B_ACK", 8, 24),
        ("C", 10, 34),
    ):
        value.record(
            {
                "cohort_prepared": {
                    "group": group,
                    "db_now": now,
                    "due": now,
                    "prepared_count": prepared,
                    "total_claimed": total,
                    "seconds_remaining": 300,
                }
            }
        )
    for group in ("A1", "A2"):
        value.record({"cohort_send": {"group": group, "db_now": now, "due": now}})
    for scope in r.SCOPES - {"r4c-started-noop"}:
        value.record(
            {
                "preparation": {
                    "scope": scope,
                    "db_start": now,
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
    value.record({"cleanup_observed": True})
    value.record({"catalog_parity": r.OVERLAY})
    value.record(
        {
            "scope_complete": "LOCAL_SYNTHETIC_MOCK_ONLY",
            "raw": r.RAW,
            "overlay": r.OVERLAY,
        }
    )


class ReceiptTests(unittest.TestCase):
    def test_filter(self):
        self.assertEqual(
            r.filter_line(b"C01_GOLDEN_STOCK_OK\n"), {"marker": "C01_GOLDEN_STOCK_OK"}
        )
        for raw in (
            b" C01_GOLDEN_STOCK_OK\n",
            b"C01_GOLDEN_STOCK_OK TOKEN\n",
            b"C01_GOLDEN_STOCK_OK",
            b"\xff\n",
            b"{}\n",
            b'{"synthetic_cleanup":"PROVEN","secret":"fake"}\n',
            b'{"synthetic_cleanup":"PROVEN","synthetic_cleanup":"PROVEN"}\n',
        ):
            self.assertIsNone(r.filter_line(raw))
        good = {
            "scope": "exact",
            "db_start": "2026-12-27T05:00:00+00:00",
            "elapsed_ms": 30000,
            "mock_handler_count": 5,
            "status": {
                "claim": "prep_claimed",
                "verify": "prep_claim_current",
                "prepare": "prepared",
            },
            "secret": "never retain this",
        }
        p = r.filter_line(encoded({"R4C_PREPARATION_SCOPE": good}))
        self.assertNotIn("secret", p["preparation"])
        self.assertEqual(p["preparation"]["scope"], "exact")
        self.assertIsNone(
            r.filter_line(
                encoded({"R4C_PREPARATION_SCOPE": good | {"scope": "fake-token"}})
            )
        )
        self.assertIsNone(
            r.filter_line(
                encoded({"R4C_PREPARATION_SCOPE": good | {"elapsed_ms": float("nan")}})
            )
        )
        self.assertIsNone(
            r.filter_line(
                encoded({"R4C_PREPARATION_SCOPE": good | {"mock_handler_count": True}})
            )
        )

    def test_bounds_and_torn(self):
        payload = (
            b"x" * (r.MAX_LINE * 4)
            + b"C01_GOLDEN_STOCK_OK\nC01_GOLDEN_STOCK_OK\npartial"
        )
        self.assertEqual(list(r.lines(io.BytesIO(payload))), [b"C01_GOLDEN_STOCK_OK\n"])

    def test_terminal(self):
        with tempfile.TemporaryFile(mode="w+b") as f:
            value = r.Receipt(f.fileno())
            populate(value)
            self.assertEqual(value.finish(0)["functional"], "SYNTHETIC_PASS")
            f.seek(0)
            self.assertTrue(json.loads(f.readlines()[-1])["terminal"])
        for rc in (0, 1, -15):
            with tempfile.TemporaryFile(mode="w+b") as f:
                value = r.Receipt(f.fileno())
                terminal = value.finish(rc)
                self.assertEqual(terminal["functional"], "HOLD")
                self.assertEqual(terminal["cleanup"], "UNKNOWN")
                with self.assertRaises(RuntimeError):
                    value.finish(rc)

    def test_summary_identity_partial_and_terminal(self):
        nonce = "a" * 32
        header = {
            "receipt_id": nonce,
            "runner_sha": r.RUNNER_SHA,
            "fixture_sha": r.FIXTURE_SHA,
            "started_utc": "2026-12-27T05:00:00+00:00",
        }
        with tempfile.TemporaryFile(mode="w+b") as f:
            value = r.Receipt(f.fileno())
            value.write(header)
            populate(value)
            f.seek(0)
            partial = f.read()
            self.assertEqual(r.read_summary(partial, nonce)["functional"], "UNKNOWN")
            value.finish(0)
            f.seek(0)
            full = f.read()
        self.assertEqual(r.read_summary(full, nonce)["functional"], "SYNTHETIC_PASS")
        self.assertEqual(r.read_summary(full, "b" * 32)["functional"], "UNKNOWN")
        self.assertEqual(r.read_summary(full[:-1], nonce)["functional"], "UNKNOWN")
        self.assertEqual(
            r.read_summary(full + full.splitlines(keepends=True)[-1], nonce)[
                "functional"
            ],
            "UNKNOWN",
        )
        self.assertEqual(
            r.read_summary(full.replace(r.RUNNER_SHA.encode(), b"f" * 64), nonce)[
                "functional"
            ],
            "UNKNOWN",
        )

    def test_huge_and_failed_drain(self):
        now = "2026-12-27T05:00:00+00:00"
        self.assertIsNone(
            r.filter_line(
                encoded(
                    {
                        "R4C_COHORT_PREPARED": {
                            "group": "A1",
                            "db_now": now,
                            "due": now,
                            "prepared_count": 8,
                            "total_claimed": 8,
                            "seconds_remaining": 10**400,
                        }
                    }
                )
            )
        )

        class Child:
            stdout = io.BytesIO(b"C01_GOLDEN_STOCK_OK\n" * 1000)

            def wait(self):
                self.waited = True
                self.remaining = self.stdout.read()
                return 7

        class Broken:
            def record(self, obj):
                raise OSError("synthetic storage failure")

        child = Child()
        self.assertEqual(r.drain(child, Broken()), (7, True))
        self.assertTrue(child.waited)
        self.assertEqual(child.remaining, b"")

    def test_trace_safe_projection(self):
        cursor = r.TraceCursor()
        path = next(k for k, v in r.TRACE_PATHS.items() if v == "test_r4c.py")
        self.assertIsNone(cursor.observe(b"Traceback (most recent call last):\n"))
        self.assertIsNone(
            cursor.observe(b'  File "/fake/test_r4c.py", line 42, in exercise\n')
        )
        self.assertIsNone(cursor.observe(b"RuntimeError: secret-message\n"))
        self.assertIsNone(
            cursor.observe(f'  File "{path}", line 1935, in exercise\n'.encode())
        )
        trace = cursor.observe(
            b"sqlalchemy.exc.IntegrityError: secret-message SQLSTATE 23505\n"
        )
        self.assertEqual(
            trace,
            {
                "source_trace": {
                    "file": "test_r4c.py",
                    "function": "exercise",
                    "line": 1935,
                    "exception_type": "IntegrityError",
                    "sqlstate": "23505",
                }
            },
        )
        self.assertTrue(r.valid_projection(trace))
        self.assertNotIn("secret-message", str(trace))
        self.assertIsNone(cursor.observe(b"IntegrityError: another-secret\n"))
        self.assertFalse(
            r.valid_projection(
                {
                    "source_trace": {
                        "file": "test_r4c.py",
                        "function": "exercise",
                        "line": 1935,
                        "exception_type": "IntegrityError",
                        "message": "secret",
                    }
                }
            )
        )
        with tempfile.TemporaryFile(mode="w+b") as f:
            value = r.Receipt(f.fileno())
            populate(value)
            value.record(trace)
            self.assertEqual(value.finish(0)["functional"], "HOLD")

    def test_send_diagnostic_safe_and_invalidates_pass(self):
        error = {
            "phase": "case",
            "exception_type": "ProgrammingError",
            "sqlstate": "42702",
            "file": "derivative_regenerate_r4c.py",
            "function": "acquire",
            "line": 181,
        }
        diagnostic = {
            "scope": "r4c-save-unknown",
            "expected": "upload_unknown",
            "results": ["not_admitted"],
            "state": "ready",
            "factory_count": 0,
            "roles": [],
            "wire_counts": {"grant": 0, "upload": 0, "save": 0, "wall": 0, "read": 0},
            "census": [0, 0, 0, 0, 0, 0, 5, 1, 1],
            "phases": ["publish", "acquire"],
            "exceptions": [error],
        }

        def project(x):
            return r.filter_line(encoded({"R4C_SEND_DIAGNOSTIC_HOLD": x}))

        value = project(diagnostic)
        self.assertEqual(value, {"send_hold": diagnostic})
        self.assertTrue(r.valid_projection(value))
        self.assertIsNone(project(diagnostic | {"raw_prompt": "private"}))
        self.assertIsNone(project(diagnostic | {"factory_count": 10**400}))
        self.assertIsNone(project(diagnostic | {"scope": "private"}))
        malformed = diagnostic | {
            "exceptions": [error | {"sqlstate": "private", "function": "private"}]
        }
        self.assertNotIn("private", str(project(malformed)))
        self.assertIsNone(
            project(diagnostic | {"exceptions": [error | {"phase": "acquire"}]})
        )
        with tempfile.TemporaryFile(mode="w+b") as file:
            receipt = r.Receipt(file.fileno())
            populate(receipt)
            receipt.record(value)
            self.assertEqual(receipt.finish(0)["functional"], "HOLD")

    def test_cap_reserves_terminal(self):
        with tempfile.TemporaryFile(mode="w+b") as f:
            value = r.Receipt(f.fileno())
            for _ in range(r.MAX_PROGRESS + 4):
                value.record({"marker": "C01_GOLDEN_STOCK_OK"})
            terminal = value.finish(0)
            self.assertTrue(terminal["truncated"])
            self.assertEqual(terminal["functional"], "HOLD")
            self.assertLessEqual(os.fstat(f.fileno()).st_size, r.MAX_BYTES)
            f.seek(0)
            self.assertTrue(json.loads(f.readlines()[-1])["terminal"])


if __name__ == "__main__":
    unittest.main()
