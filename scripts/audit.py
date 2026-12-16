"""Fail closed on audit errors, vulnerabilities and warnings except the documented exceptions."""
import argparse
from datetime import date, datetime, timezone
import json
from pathlib import Path
import subprocess
import sys

# Each exception is one exact unmaintained advisory on one exact crate version,
# with an expiry that forces a re-review. None of these has a fixed release:
# - paste: proc-macro used at build time only.
# - chrono, humantime: pulled in by object_store and arrow/parquet, which have
#   not replaced them yet. Re-check those crates' releases before extending.
EXCEPTIONS = {
    ("RUSTSEC-2024-0436", "paste", "1.0.15"): date(2026, 12, 31),
    ("RUSTSEC-2026-0543", "chrono", "0.4.45"): date(2027, 3, 31),
    ("RUSTSEC-2026-0542", "humantime", "2.4.0"): date(2027, 3, 31),
}

# Unsound advisories accepted only for exact versions whose unsound code path is
# not compiled in, again with an expiry:
# - rand 0.7.3: reached only through tiberius' Windows-only `winauth` dependency
#   (SQL Server Windows sign-in). The advisory requires rand's optional `log`
#   feature, which Cargo.lock does not enable for this version (no `log` edge).
UNSOUND_EXCEPTIONS = {
    ("RUSTSEC-2026-0097", "rand", "0.7.3"): date(2027, 3, 31),
}

def findings(report, today):
    errors = []
    if report["settings"]["ignore"]:
        errors.append("Undocumented cargo-audit ignores are configured")
    if report["vulnerabilities"]["found"] or report["vulnerabilities"]["count"]:
        errors.append("Vulnerabilities are present")
    for kind, items in report["warnings"].items():
        for item in items:
            advisory = item.get("advisory") or {}
            package = item["package"]
            key = (advisory.get("id"), package["name"], package["version"])
            expires = (EXCEPTIONS if kind == "unmaintained" else UNSOUND_EXCEPTIONS if kind == "unsound" else {}).get(key)
            accepted = (kind in ("unmaintained", "unsound") and advisory.get("informational") == kind
                        and expires is not None and today <= expires)
            if not accepted:
                errors.append(kind + ": " + package["name"] + " " + package["version"])
    return errors

def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--audit-bin", default="cargo-audit")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run([args.audit_bin, "audit", "--json"], cwd=root, capture_output=True, text=True)
    output = root / "target" / "audit.json"
    output.parent.mkdir(exist_ok=True)
    output.write_text(result.stdout, encoding="utf-8")
    if result.returncode:
        print(result.stderr, file=sys.stderr)
        print(result.stdout, file=sys.stderr)
        raise SystemExit("cargo-audit failed (including possible network/registry failure); inspect target/audit.json and rerun cargo-audit for diagnostics")
    report = json.loads(result.stdout)
    errors = findings(report, datetime.now(timezone.utc).date())
    if errors:
        raise SystemExit("Audit blocked: " + "; ".join(errors))
    print("Audit passed: no vulnerabilities; only documented, unexpired warnings accepted. See docs/SECURITY_REVIEW.md and target/audit.json.")

if __name__ == "__main__":
    main()
