"""Run with python3 -B .agents/skills/verify-stash/scripts/test_verify.py."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent


class VerifyTests(unittest.TestCase):
    def test_missing_linter_fails_the_real_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            # Exercise the PATH lookup even on machines with the pinned linter.
            root = Path(directory)
            for name in "awk bash cat dirname env git go mkdir mktemp sed".split():
                (root / name).symlink_to(shutil.which(name))
            env = dict(os.environ, PATH=directory, STASH_VERIFY_ARTIFACTS=directory)
            env.pop("GOLANGCI_LINT", None)
            gate = subprocess.run([HERE / "verify.sh", "gate"], env=env,
                                  capture_output=True, text=True)
            self.assertEqual(gate.returncode, 1, gate.stdout + gate.stderr)
            self.assertIn("RESULT: FAIL (gate)", gate.stdout)
            self.assertIn("'golangci-lint' was not found", (root / "gate.stderr").read_text())

    def test_required_cases_run_in_each_available_mode(self):
        package = "github.com/maltemindedal/stash/test"
        row = dict(id="REC-01", rule="replay", package="test", test="TestReplay")
        with tempfile.TemporaryDirectory() as directory:
            rules = Path(directory) / "requirements.json"
            rules.write_text(json.dumps([row]))
            log = Path(directory) / "test.json"
            names = ["TestReplay", "TestReplay/goroutine_per_connection"]
            if sys.platform in ("linux", "darwin"):
                names.append("TestReplay/event_loop")
            passes = [dict(Package=package, Action="pass", Test=name) for name in names]
            skip = dict(Package=package, Action="skip", Test=names[1] + "/restart")
            for events, status in [(passes, 0), (passes[:-1], 1), (passes + [skip], 1)]:
                with self.subTest(events=events):
                    log.write_text("".join(json.dumps(event) + "\n" for event in events))
                    result = subprocess.run([sys.executable, HERE / "results.py", log, rules],
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode, status, result.stdout + result.stderr)
                    self.assertIn("REC-01", result.stdout)

    def test_only_fresh_results_pass_and_skips_are_named(self):
        passed = dict(Action="pass", Test="TestRead")
        cases = [
            ([passed, dict(Action="skip")], 0, "0 skipped"),  # no test files
            ([passed, dict(Action="skip", Test="TestWrite")], 3, "SKIP pkg TestWrite"),
            ([passed, dict(Action="fail", Test="TestWrite")], 1, "FAIL pkg TestWrite"),
            ([passed, dict(Action="output", Output="ok  \tpkg\t(cached)\n")], 1, "FAIL cached"),
            ([], 1, "FAIL no passing tests"),
        ]
        for events, status, message in cases:
            with self.subTest(message=message), tempfile.TemporaryDirectory() as directory:
                log = Path(directory) / "test.json"
                log.write_text("".join(json.dumps(dict(event, Package="pkg")) + "\n"
                                       for event in events))
                result = subprocess.run([sys.executable, HERE / "results.py", log],
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, status, result.stdout + result.stderr)
                self.assertIn(message, result.stdout)


if __name__ == "__main__":
    unittest.main()
