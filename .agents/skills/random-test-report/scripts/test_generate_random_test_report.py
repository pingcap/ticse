import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock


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

    def test_collect_candidates_deduplicates_structured_lines_that_contain_panicked(self) -> None:
        text = (
            '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] '
            '["thread \'test-1\' panicked at src/a.rs:10:5:"] '
            '[thread_name=t1] [location=src/a.rs:10] [backtrace="0: crate::one"]'
        )

        candidates = report.collect_candidates(text)

        self.assertEqual(1, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertIn("panicked at src/a.rs:10:5", candidates[0]["text"])

    def test_collect_candidates_merges_adjacent_structured_and_panic_views(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] ["panic payload"] [thread_name=t1]',
                "thread 't1' panicked at 'panic payload', src/a.rs:10:5:",
                "stack backtrace:",
                "   0: crate::one",
            ]
        )

        candidates = report.collect_candidates(text)
        parsed = report.parse_candidate_fields(candidates[0])

        self.assertEqual(1, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertEqual("src/a.rs", parsed["location_file"])
        self.assertEqual(10, parsed["location_line"])
        self.assertEqual("crate::one", parsed["frame"])

    def test_collect_candidates_merges_panic_before_structured_view(self) -> None:
        text = "\n".join(
            [
                "thread 't1' panicked at 'panic payload', src/a.rs:10:5:",
                "stack backtrace:",
                "   0: crate::one",
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] ["panic payload"] '
                + '[thread_name=t1] [location=src/a.rs:10] [backtrace="0: crate::one"]',
            ]
        )

        candidates = report.collect_candidates(text)

        self.assertEqual(1, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertEqual(1, candidates[0]["panic_line"])

    def test_collect_candidates_merges_structured_and_panic_views_across_small_gap(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] ["panic payload"] [thread_name=t1]',
                '[2026/03/17 12:00:00.001 +08:00] [INFO] [server.rs:2] ["interleaved log line"]',
                "",
                "thread 't1' panicked at 'panic payload', src/a.rs:10:5:",
                "stack backtrace:",
                "   0: crate::one",
            ]
        )

        candidates = report.collect_candidates(text)
        parsed = report.parse_candidate_fields(candidates[0])

        self.assertEqual(1, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertEqual(4, candidates[0]["panic_line"])
        self.assertEqual("src/a.rs", parsed["location_file"])
        self.assertEqual(10, parsed["location_line"])
        self.assertEqual("crate::one", parsed["frame"])

    def test_collect_candidates_merges_at_most_one_panic_view_per_structured_fatal(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] ["panic payload"] [thread_name=t1]',
                "thread 't1' panicked at 'panic payload', src/a.rs:10:5:",
                "stack backtrace:",
                "   0: crate::one",
                "",
                "thread 't1' panicked at 'panic payload', src/a.rs:10:5:",
                "stack backtrace:",
                "   0: crate::one",
            ]
        )

        candidates = report.collect_candidates(text)
        first_parsed = report.parse_candidate_fields(candidates[0])
        second_parsed = report.parse_candidate_fields(candidates[1])

        self.assertEqual(2, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertEqual("panic", candidates[1]["type"])
        self.assertEqual(2, candidates[0]["panic_line"])
        self.assertEqual(6, candidates[1]["line"])
        self.assertEqual("src/a.rs", first_parsed["location_file"])
        self.assertEqual(10, first_parsed["location_line"])
        self.assertEqual("src/a.rs", second_parsed["location_file"])
        self.assertEqual(10, second_parsed["location_line"])

    def test_collect_candidates_does_not_merge_on_thread_name_alone(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] ["structured payload"] '
                "[thread_name=tokio-runtime-worker]",
                '[2026/03/17 12:00:00.001 +08:00] [INFO] [server.rs:2] ["interleaved log line"]',
                "thread 'tokio-runtime-worker' panicked at 'other payload', src/b.rs:20:7:",
                "stack backtrace:",
                "   0: crate::two",
            ]
        )

        candidates = report.collect_candidates(text)
        first_parsed = report.parse_candidate_fields(candidates[0])
        second_parsed = report.parse_candidate_fields(candidates[1])

        self.assertEqual(2, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertEqual("panic", candidates[1]["type"])
        self.assertNotIn("panic_text", candidates[0])
        self.assertIsNone(first_parsed["location_file"])
        self.assertEqual("src/b.rs", second_parsed["location_file"])
        self.assertEqual(20, second_parsed["location_line"])

    def test_collect_candidates_does_not_merge_on_frame_when_locations_conflict(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] ["panic payload"] '
                '[thread_name=t1] [location=src/a.rs:10] [backtrace="0: crate::foo"]',
                "thread 't1' panicked at src/a.rs:20:5:",
                "stack backtrace:",
                "   0: crate::foo",
            ]
        )

        candidates = report.collect_candidates(text)
        first_parsed = report.parse_candidate_fields(candidates[0])
        second_parsed = report.parse_candidate_fields(candidates[1])

        self.assertEqual(2, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertEqual("panic", candidates[1]["type"])
        self.assertEqual("src/a.rs", first_parsed["location_file"])
        self.assertEqual(10, first_parsed["location_line"])
        self.assertEqual("src/a.rs", second_parsed["location_file"])
        self.assertEqual(20, second_parsed["location_line"])

    def test_collect_candidates_does_not_merge_same_location_conflicting_crashes(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] ["first"] '
                + '[thread_name=t1] [location=src/a.rs:10] [backtrace="0: crate::one"]',
                "thread 't2' panicked at 'second', src/a.rs:10:5:",
                "stack backtrace:",
                "   0: crate::two",
            ]
        )

        candidates = report.collect_candidates(text)

        self.assertEqual(2, len(candidates))
        self.assertEqual(["structured", "panic"], [candidate["type"] for candidate in candidates])

    def test_collect_candidates_merges_when_panic_payload_is_multiline(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] '
                '["assertion failed: left: 1 right: 2"] [thread_name=t1]',
                "thread 't1' panicked at src/a.rs:10:5:",
                "assertion failed: left: 1 right: 2",
                "stack backtrace:",
                "   0: crate::one",
            ]
        )

        candidates = report.collect_candidates(text)
        parsed = report.parse_candidate_fields(candidates[0])

        self.assertEqual(1, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertIn("assertion failed: left: 1 right: 2", str(candidates[0]["panic_text"]))
        self.assertEqual("src/a.rs", parsed["location_file"])
        self.assertEqual(10, parsed["location_line"])
        self.assertEqual("crate::one", parsed["frame"])

    def test_collect_candidates_keeps_panicked_payload_in_one_candidate(self) -> None:
        text = "\n".join(
            [
                "thread 't1' panicked at src/a.rs:10:5:",
                "worker task panicked while applying request",
                "stack backtrace:",
                "   0: crate::one",
            ]
        )

        candidates = report.collect_candidates(text)

        self.assertEqual(1, len(candidates))
        self.assertIn("worker task panicked while applying request", str(candidates[0]["text"]))

    def test_collect_candidates_ignores_panic_text_inside_info_log(self) -> None:
        text = (
            '[2026/03/17 12:00:00.000 +08:00] [INFO] [worker.rs:1] '
            '["observed thread \'t1\' panicked at src/a.rs:10:5: earlier"]'
        )

        candidates = report.collect_candidates(text)

        self.assertEqual([], candidates)

    def test_collect_candidates_unescapes_structured_payload_for_message_match(self) -> None:
        text = "\n".join(
            [
                '[2026/03/17 12:00:00.000 +08:00] [FATAL] [lib.rs:1] '
                '["assertion failed: left: \\"a\\""] [thread_name=t1]',
                "thread 't1' panicked at 'assertion failed: left: \"a\"', src/a.rs:10:5:",
                "stack backtrace:",
                "   0: crate::one",
            ]
        )

        candidates = report.collect_candidates(text)
        parsed = report.parse_candidate_fields(candidates[0])

        self.assertEqual(1, len(candidates))
        self.assertEqual("structured", candidates[0]["type"])
        self.assertEqual("src/a.rs", parsed["location_file"])
        self.assertEqual(10, parsed["location_line"])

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

    def test_main_resolves_commit_hash_per_detail_log(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            logs_root = Path(tmp_dir) / "logs-root"
            run_dir = logs_root / "case-logs-20260317-120000-deadbeef"
            error_dir = run_dir / "error-logs"
            error_dir.mkdir(parents=True)
            (error_dir / "error.log").write_text("no fatal in summary log\n", encoding="utf-8")

            detail_dir = run_dir / "logs" / "error_tc"
            detail_dir.mkdir(parents=True)
            (detail_dir / "tikv-1.log").write_text(
                "\n".join(
                    [
                        "Git Commit Hash: aaaaaaa",
                        "thread 't1' panicked at src/a.rs:10:5:",
                        "stack backtrace:",
                        "   0: crate::one",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            (detail_dir / "tikv-2.log").write_text(
                "\n".join(
                    [
                        "Git Commit Hash: bbbbbbb",
                        "thread 't2' panicked at src/a.rs:10:5:",
                        "stack backtrace:",
                        "   0: crate::one",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            output_path = logs_root / "report.md"
            argv = [
                "generate_random_test_report.py",
                str(logs_root),
                "--output",
                str(output_path),
                "--repo-root",
                tmp_dir,
            ]

            resolver_instances = []

            class FakeResolver:
                def __init__(self, _repo_root: Path) -> None:
                    self.source_calls = []
                    resolver_instances.append(self)

                def resolve_commit(self, value):
                    mapping = {
                        "aaaaaaa": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "bbbbbbb": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    }
                    return mapping.get(value or "")

                def resolve_source(self, commit_hash, rel_path, line_no):
                    self.source_calls.append((commit_hash, rel_path, line_no))
                    return ("panic!(\"oops\")", f"fn_for_{commit_hash}")

            with mock.patch.object(report, "GitResolver", FakeResolver):
                with mock.patch.object(sys, "argv", argv):
                    with contextlib.redirect_stdout(io.StringIO()):
                        self.assertEqual(0, report.main())

            self.assertEqual(1, len(resolver_instances))
            source_commits = [call[0] for call in resolver_instances[0].source_calls]
            self.assertEqual(
                [
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                ],
                source_commits,
            )

    def test_main_uses_numeric_line_order_for_first_occurrence_ties(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            logs_root = Path(tmp_dir) / "logs-root"
            run_dir = logs_root / "case-logs-20260317-120000-deadbeef"
            error_dir = run_dir / "error-logs"
            error_dir.mkdir(parents=True)
            error_log = error_dir / "error.log"
            error_log.write_text(
                "\n".join(
                    [
                        "prefix line",
                        "thread 'first' panicked at src/a.rs:10:5:",
                        "stack backtrace:",
                        "   0: crate::same",
                        "",
                        "padding 1",
                        "padding 2",
                        "padding 3",
                        "padding 4",
                        "thread 'second' panicked at src/a.rs:10:5:",
                        "stack backtrace:",
                        "   0: crate::same",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            output_path = logs_root / "report.md"
            argv = [
                "generate_random_test_report.py",
                str(logs_root),
                "--output",
                str(output_path),
                "--repo-root",
                tmp_dir,
            ]

            with mock.patch.object(sys, "argv", argv):
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(0, report.main())

            content = output_path.read_text(encoding="utf-8")

            self.assertIn("thread 'first' panicked at src/a.rs:10:5:", content)
            self.assertNotIn("thread 'second' panicked at src/a.rs:10:5:", content)

    def test_render_report_keeps_omitted_occurrence_marker_visible(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            logs_root = Path(tmp_dir) / "logs-root"
            logs_root.mkdir()
            output_path = logs_root / "report.md"
            run_dt = report.dt.datetime(2026, 3, 17, 12, 0, 0)
            case_groups = {
                "case": {
                    ("crate::same", "src/a.rs", 'panic!("oops")'): {
                        "count": 7,
                        "first_dt": run_dt,
                        "first_path": "error.log:1",
                        "first_occurrence_key": ("error.log", 1),
                        "first_text": "thread 'first' panicked at src/a.rs:10:5:",
                        "title_name": "same",
                        "title_file": "src/a.rs",
                        "variants": {
                            ("crate::same", "src/a.rs", 10, 'panic!("oops")'): {
                                "commits": {"deadbeef"},
                                "signature": None,
                                "frame": "crate::same",
                                "file": "src/a.rs",
                                "line": 10,
                                "source_line": 'panic!("oops")',
                            }
                        },
                        "occ_paths": [f"error.log:{index}" for index in range(1, 8)],
                        "all_texts": None,
                    }
                }
            }

            report.render_report(
                logs_root,
                [{"path": logs_root / "case-logs-20260317-120000-deadbeef", "case": "case", "run_dt": run_dt}],
                case_groups,
                output_path,
                None,
                None,
            )

            content = output_path.read_text(encoding="utf-8")

            self.assertIn("- Logs path of 7 occurrences:", content)
            self.assertIn("`<omitted 1 occurrences>`", content)

    def test_markdown_code_span_uses_longer_delimiter_for_backticks(self) -> None:
        self.assertEqual("``case`tick``", report.markdown_code_span("case`tick"))
        self.assertEqual("`` ` ``", report.markdown_code_span("`"))

    def test_summarize_occurrence_paths_uses_total_occurrence_label(self) -> None:
        label, displayed_paths = report.summarize_occurrence_paths(["error.log:1", "error.log:2"])

        self.assertEqual("2 occurrences", label)
        self.assertEqual(["error.log:1", "error.log:2"], displayed_paths)


if __name__ == "__main__":
    unittest.main()
