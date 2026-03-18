import sys
import unittest
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

import generate_random_test_report as report


class GenerateRandomTestReportTest(unittest.TestCase):
    def test_structured_candidate_keeps_location_and_backtrace(self) -> None:
        text = (
            '[2026/03/17 12:34:56.789 +08:00] [CRIT] [lib.rs:631] ["panic payload"] '
            '[thread_name=raftstore] [current_region=1] '
            '[location=components/rfstore/src/store/fsm/store.rs:123] '
            '[backtrace="0: tikv::raftstore::apply\\n1: std::panicking::begin_panic"] '
            'interleaved trailing text'
        )

        candidate = report.collect_candidates(text)[0]
        parsed = report.parse_candidate_fields(candidate)

        self.assertEqual(
            "components/rfstore/src/store/fsm/store.rs",
            parsed["location_file"],
        )
        self.assertEqual(123, parsed["location_line"])
        self.assertEqual("tikv::raftstore::apply", parsed["frame"])
        self.assertNotIn("interleaved trailing text", candidate["text"])

    def test_collect_candidates_returns_every_structured_fatal(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [CRIT] [lib.rs:1] ["panic one"] '
                '[thread_name=t1] [location=src/a.rs:10] [backtrace="0: crate::one"]',
                '[2026/03/17 12:00:01.000 +08:00] [CRIT] [lib.rs:1] ["panic two"] '
                '[thread_name=t2] [location=src/b.rs:20] [backtrace="0: crate::two"]',
            ]
        )

        candidates = report.collect_candidates(text)

        self.assertEqual(2, len(candidates))
        self.assertEqual(1, candidates[0]["line"])
        self.assertEqual(2, candidates[1]["line"])

    def test_collect_candidates_returns_every_panic_when_structured_missing(self) -> None:
        text = "\n".join(
            [
                "thread 'test-1' panicked at src/a.rs:10:5:",
                "stack backtrace:",
                "   0: crate::one",
                "",
                "thread 'test-2' panicked at src/b.rs:20:7:",
                "stack backtrace:",
                "   0: crate::two",
            ]
        )

        candidates = report.collect_candidates(text)

        self.assertEqual(2, len(candidates))
        self.assertEqual(1, candidates[0]["line"])
        self.assertEqual(5, candidates[1]["line"])

    def test_collect_candidates_keeps_mixed_fatal_types_in_file_order(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [CRIT] [lib.rs:1] ["panic one"] '
                '[thread_name=t1] [location=src/a.rs:10] [backtrace="0: crate::one"]',
                "thread 'test-2' panicked at src/b.rs:20:7:",
                "stack backtrace:",
                "   0: crate::two",
            ]
        )

        candidates = report.collect_candidates(text)

        self.assertEqual(2, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertEqual("panic", candidates[1]["type"])
        self.assertEqual(1, candidates[0]["line"])
        self.assertEqual(2, candidates[1]["line"])


if __name__ == "__main__":
    unittest.main()
