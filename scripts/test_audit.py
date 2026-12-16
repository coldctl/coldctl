import unittest
from datetime import date
from audit import findings

class AuditPolicy(unittest.TestCase):
    def report(self, kind="unmaintained", name="paste", version="1.0.15", advisory="RUSTSEC-2024-0436"):
        return {"settings": {"ignore": []}, "vulnerabilities": {"found": False, "count": 0},
                "warnings": {kind: [{"package": {"name": name, "version": version},
                                     "advisory": {"id": advisory, "informational": kind}}]}}
    def test_exact_exception_and_expiry(self):
        self.assertEqual(findings(self.report(), date(2026, 12, 31)), [])
        self.assertTrue(findings(self.report(), date(2027, 1, 1)))
    def test_each_exception_is_exact_and_expires(self):
        for advisory, name, version, last in [("RUSTSEC-2026-0543", "chrono", "0.4.45", date(2027, 3, 31)),
                                              ("RUSTSEC-2026-0542", "humantime", "2.4.0", date(2027, 3, 31))]:
            self.assertEqual(findings(self.report(name=name, version=version, advisory=advisory), last), [])
            self.assertTrue(findings(self.report(name=name, version=version, advisory=advisory), date(2027, 4, 1)))
            self.assertTrue(findings(self.report(name=name, version="0.0.1", advisory=advisory), last))
            self.assertTrue(findings(self.report(name=name, version=version, advisory="RUSTSEC-2024-0436"), last))
    def test_unsound_exception_is_exact_and_separate(self):
        rand = dict(kind="unsound", name="rand", version="0.7.3", advisory="RUSTSEC-2026-0097")
        self.assertEqual(findings(self.report(**rand), date(2027, 3, 31)), [])
        self.assertTrue(findings(self.report(**rand), date(2027, 4, 1)))
        self.assertTrue(findings(self.report(**{**rand, "version": "0.8.5"}), date(2027, 3, 31)))
        self.assertTrue(findings(self.report(**{**rand, "advisory": "RUSTSEC-2099-0001"}), date(2027, 3, 31)))
        # An unmaintained exception never covers an unsound finding, and vice versa.
        self.assertTrue(findings(self.report(**{**rand, "kind": "unmaintained"}), date(2027, 3, 31)))
        self.assertTrue(findings(self.report(kind="unsound"), date(2026, 12, 31)))
    def test_other_versions_and_warnings_fail(self):
        for changes in [{"version": "1.0.16"}, {"name": "other"}, {"kind": "yanked"}, {"advisory": "RUSTSEC-2099-0001"}]:
            self.assertTrue(findings(self.report(**changes), date(2026, 10, 5)))
    def test_vulnerabilities_always_fail(self):
        report = self.report()
        report["vulnerabilities"] = {"found": True, "count": 1}
        self.assertTrue(findings(report, date(2026, 10, 5)))
    def test_hidden_ignores_fail(self):
        report = self.report()
        report["settings"]["ignore"] = ["RUSTSEC-2000-0000"]
        self.assertTrue(findings(report, date(2026, 10, 5)))
    def test_missing_report_fields_fail_closed(self):
        with self.assertRaises(KeyError):
            findings({}, date(2026, 10, 5))

if __name__ == "__main__":
    unittest.main()
