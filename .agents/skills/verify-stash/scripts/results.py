"""Summarize go test -json. Exit 3 for skips and 1 for failed or missing tests."""
import json
import sys
from collections import Counter


def check_requirements(manifest, passed, skipped):
    with open(manifest, encoding="utf-8") as source:
        requirements = json.load(source)
    if not requirements:
        raise ValueError("empty requirements file")
    ids = set()
    ok = True
    for row in requirements:
        ident = row["id"]
        if not ident or ident in ids or not row["rule"]:
            raise ValueError(f"invalid or repeated requirement {ident!r}")
        ids.add(ident)
        package = "github.com/maltemindedal/stash/" + row["package"]
        test = row["test"]
        checks = [test]
        if row["package"] == "test":
            checks.append(test + "/goroutine_per_connection")
            if sys.platform in ("linux", "darwin"):
                checks.append(test + "/event_loop")
        for check in checks:
            if (package, check) not in passed:
                print(f"  FAIL {ident} missing pass for {package} {check}")
                ok = False
        for pkg, name in skipped:
            if pkg == package and name.startswith(test + "/"):
                print(f"  FAIL {ident} skipped {pkg} {name}")
                ok = False
    if ok:
        print(f"  PASS required checks: {', '.join(sorted(ids))}")
    return ok


def report(path, manifest=None):
    passed, skipped = set(), set()
    counts = Counter()
    with open(path, encoding="utf-8") as events:
        for line in events:
            event = json.loads(line)
            action = event["Action"]
            test = event.get("Test")
            package = event["Package"]
            if not test and action == "output" and event["Output"].rstrip().endswith("(cached)"):
                print(f"  FAIL cached result for {package}")
                counts["cached"] += 1
            if action not in ("pass", "fail", "skip"):
                continue
            if not test:
                # A package with no test files also emits a package-level skip.
                if action == "fail":
                    print(f"  FAIL package {package}")
                    counts["failed_packages"] += 1
                continue
            counts[action] += 1
            if action == "pass":
                passed.add((package, test))
            elif action == "skip":
                skipped.add((package, test))
            if action != "pass":
                print(f"  {action.upper()} {package} {test}")

    print(f"  {path}: {counts['pass']} passed, {counts['skip']} skipped, "
          f"{counts['fail']} failed (including subtests), "
          f"{counts['failed_packages']} failed packages, {counts['cached']} cached")
    if not counts["pass"]:
        print("  FAIL no passing tests recorded")
    if counts["fail"] or counts["failed_packages"] or counts["cached"] or not counts["pass"]:
        return 1
    if manifest and not check_requirements(manifest, passed, skipped):
        return 1
    return 3 if counts["skip"] else 0


if __name__ == "__main__":
    sys.exit(report(*sys.argv[1:]))
