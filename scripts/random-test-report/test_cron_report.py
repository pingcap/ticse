from __future__ import annotations

import json
import os
import signal
import subprocess
import unittest

from cron_report_card_assertions import CardView, decode_cards, reconstruct_sections, report_sections, scenario_summary
from cron_report_test_support import ENV_FILE, SUCCESS, CronReportTestCase, blocked_webhook, webhook
from feishu_card_markdown import format_report_markdown


BOUNDS = ("--since", "2026-08-09 00:00:00", "--until", "2026-08-09 23:59:59")
STRUCTURED_FATAL = (
    "prefix-to-remove [2026/08/09 12:00:00.000 +00:00] [FATAL] [module.rs:42] "
    '[message="boom"] [thread_name=worker] trailing-to-remove\n'
)


class CronReportStageTest(CronReportTestCase):
    def _assert_interruption(self, signal_to_send: signal.Signals) -> None:
        _ = self.create_run("case")
        with blocked_webhook() as blocked:
            process = self.start_exported(blocked.url, *BOUNDS)
            try:
                self.assertTrue(blocked.request_received.wait(20))
                self.assertEqual(1, len(blocked.received))

                blocked.events.append("terminate-sent")
                os.kill(process.pid, signal_to_send)
                try:
                    _ = process.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    self.fail(f"cron-report did not stop after parent-only {signal_to_send.name}")
                stdout, stderr = process.communicate()
                blocked.events.append("cron-exited")
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    _ = process.communicate()
                blocked.events.append("server-release-set")
                blocked.release_response.set()
            events = blocked.events

        self.assertEqual(130, process.returncode, (stdout, stderr))
        self.assertEqual(
            ["request-recorded", "terminate-sent", "cron-exited", "server-release-set", "response-released"],
            events,
        )
        self.assertFalse((self.bin_dir / "curl").exists())
        self.assertEqual(1, len(self.reports()))
        self.assert_runtime_teardown()
        print(
            f"INTERRUPTION signal={signal_to_send.name} curl=system request-count=1 sequence="
            + ">".join(events)
            + " returncode=130 cleanup=true"
        )

    def test_loads_env_for_missing_or_partial_exports_and_ignores_it_when_both_exist(self) -> None:
        # Given
        _ = self.create_run("case")
        with webhook([SUCCESS] * 6) as (url, received):
            self.write_env(url)

            # When
            from_env = self.run_script(None, *BOUNDS)
            partial = self.run_script({"RANDOM_TEST_LOGS_PATH": "/missing"}, *BOUNDS)
            _ = ENV_FILE.write_text("not-an-assignment\n", encoding="utf-8")
            exported = self.run_exported(url, *BOUNDS)

            # Then
            self.assertEqual((0, 0, 0), (from_env.returncode, partial.returncode, exported.returncode))
            self.assertEqual(6, len(received))
        self.assertEqual(3, self.hostname_lookups())

    def test_dotenv_is_data_only_and_requires_exact_assignments(self) -> None:
        # Given / When / Then
        sentinel = self.root / "dotenv-command-ran"
        valid = f"FEISHU_WEBHOOK_URL=http://127.0.0.1/unused\nRANDOM_TEST_LOGS_PATH={self.logs_root}\n"
        for content in (valid.replace(str(self.logs_root), f"$(touch {sentinel})"), f"{valid}UNEXPECTED=value\n", "not-an-assignment\n"):
            with self.subTest(content=content):
                _ = ENV_FILE.write_text(content, encoding="utf-8")
                result = self.run_script(None, *BOUNDS)
                self.assertNotEqual(0, result.returncode)
                self.assertFalse(sentinel.exists())
                self.assertEqual([], self.reports())

    def test_rejects_missing_variables_before_hostname_or_generation(self) -> None:
        # Given
        _ = ENV_FILE.unlink(missing_ok=True)

        # When / Then
        for environment, variable in (({"RANDOM_TEST_LOGS_PATH": str(self.logs_root)}, "FEISHU_WEBHOOK_URL"), ({"FEISHU_WEBHOOK_URL": "http://127.0.0.1/unused"}, "RANDOM_TEST_LOGS_PATH")):
            with self.subTest(variable=variable):
                result = self.run_script(environment)
                self.assertNotEqual(0, result.returncode)
                self.assertIn(variable, result.stderr)
        self.assertEqual(0, self.hostname_lookups())

    def test_rejects_invalid_hostname_before_generation(self) -> None:
        # Given / When / Then
        environment = {"FEISHU_WEBHOOK_URL": "http://127.0.0.1/unused", "RANDOM_TEST_LOGS_PATH": str(self.logs_root)}
        for hostname in ("", "line-one\nline-two", "control\x01host", "é" * 127):
            with self.subTest(hostname=repr(hostname)):
                result = self.run_script({**environment, "HOSTNAME_OUTPUT": hostname}, *BOUNDS)
                self.assertNotEqual(0, result.returncode)
                self.assertIn("hostname", result.stderr)
        self.assertEqual(4, self.hostname_lookups())

    def test_forwards_hostname_and_arguments_retains_report_and_cleans_transients(self) -> None:
        # Given
        _ = self.create_run("case")
        with webhook([SUCCESS] * 2) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(2, len(decode_cards(received)))
        self.assertIn("`2026-08-09 00:00:00` ~ `2026-08-09 23:59:59`", self.reports()[0].read_text(encoding="utf-8"))
        self.assert_no_transients()

    def test_rejection_preserves_report_and_cleans_transients(self) -> None:
        # Given
        _ = self.create_run("case")
        with webhook([(200, b'{"code":9499,"msg":"rejected"}')]) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            self.assertNotEqual(0, result.returncode)
            self.assertEqual(1, len(received))
            self.assertNotIn(url, result.stdout + result.stderr)
        self.assertEqual(1, len(self.reports()))
        self.assert_no_transients()

    def test_interruption_cleans_transients_and_preserves_report(self) -> None:
        self._assert_interruption(signal.SIGTERM)

    def test_sigint_stops_active_delivery(self) -> None:
        self._assert_interruption(signal.SIGINT)


class CronReportEndToEndTest(CronReportTestCase):
    def emit(self, name: str, cards: list[CardView]) -> None:
        self.assert_runtime_teardown()
        print(scenario_summary(name, cards, self.hostname_lookups(), self.reports()))

    def test_one_part_zero_fatal_report_with_explicit_bounds(self) -> None:
        # Given
        _ = self.create_run("zero-fatal")
        during_send: list[bytes] = []
        def observer(_body: bytes) -> None:
            if not during_send:
                during_send.append(self.reports()[0].read_bytes())

        with webhook([SUCCESS] * 2, observer) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            cards = decode_cards(received)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual([("Summary", 1, 1), ("zero-fatal", 1, 1)], [(card.section, card.part, card.total) for card in cards])
            self.assertEqual(during_send[0], self.reports()[0].read_bytes())
            report = self.reports()[0].read_text(encoding="utf-8")
            self.assertIn("Total fatal occurrences found: `0`", report)
            self.assertNotIn("random-runner-01", report)
            self.assertEqual(["0.7"], self.sleep_calls())
        self.assertEqual(1, self.hostname_lookups())
        self.assert_no_transients()
        self.emit("zero-fatal-explicit", cards)

    def test_multiple_cases_are_isolated_in_generator_source_order(self) -> None:
        # Given
        _ = self.create_run("zeta", error_text="thread 'zeta' panicked at src/zeta.rs:9:1: zeta-only\n")
        _ = self.create_run("alpha", "20260809-110000", STRUCTURED_FATAL)
        with webhook([SUCCESS] * 3) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            cards = decode_cards(received)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(["Summary", "alpha", "zeta"], [card.section for card in cards])
            self.assertNotIn("prefix-to-remove", self.reports()[0].read_text(encoding="utf-8"))
            self.assertNotIn("trailing-to-remove", self.reports()[0].read_text(encoding="utf-8"))
            self.assertTrue(all("### Test Case `zeta`" not in card.markdown for card in cards if card.section == "alpha"))
            self.assertTrue(all("### Test Case `alpha`" not in card.markdown for card in cards if card.section == "zeta"))
        self.assertEqual(1, self.hostname_lookups())
        self.emit("isolated-cases", cards)

    def test_backtick_case_name_is_delivered(self) -> None:
        # Given
        _ = self.create_run("case`tick")
        with webhook([SUCCESS] * 2) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            cards = decode_cards(received)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(["Summary", "case`tick"], [card.section for card in cards])
        self.assert_no_transients()

    def test_edge_space_backtick_case_name_is_delivered_losslessly(self) -> None:
        # Given
        _ = self.create_run(" ` ")
        with webhook([SUCCESS] * 2) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            cards = decode_cards(received)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(["Summary", " ` "], [card.section for card in cards])
        self.assert_no_transients()

    def test_large_fenced_multibyte_case_spans_parts_before_small_case(self) -> None:
        # Given
        fatal = "thread 'large' panicked at src/large.rs:77:5:\n" + (("界🙂" * 1_000) + "\n") * 8
        _ = self.create_run("large", error_text=fatal)
        _ = self.create_run("small", "20260809-130000", "thread 'small' panicked at src/small.rs:8:1: small-only\n")
        with webhook([SUCCESS] * 20) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            cards = decode_cards(received)
            large = [card for card in cards if card.section == "large"]
            small = [card for card in cards if card.section == "small"]
            report = self.reports()[0].read_text(encoding="utf-8")
            retained_sections = report_sections(report)
            expected_sections = report_sections(format_report_markdown(report))
            reconstructed_sections = reconstruct_sections(cards)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertGreater(len(large), 2)
            self.assertNotEqual(retained_sections, expected_sections)
            self.assertEqual(expected_sections, reconstructed_sections)
            self.assertEqual(
                [section.text.encode("utf-8") for section in expected_sections],
                [section.text.encode("utf-8") for section in reconstructed_sections],
            )
            self.assertIn("```text", report)
            self.assertTrue(any("界🙂" in card.markdown for card in large))
            self.assertEqual(list(range(1, len(large) + 1)), [card.part for card in large])
            self.assertTrue(all(card.total == len(large) for card in large))
            self.assertEqual([(1, 1)], [(card.part, card.total) for card in small])
            self.assertLess(max(card.request_bytes for card in cards), 20_000)
            self.assertLess(max(index for index, card in enumerate(cards) if card.section == "large"), min(index for index, card in enumerate(cards) if card.section == "small"))
            self.assertTrue(all("### Test Case `small`" not in card.markdown for card in large))
        self.assertEqual(1, self.hostname_lookups())
        print(
            f"RECONSTRUCTION sections={len(expected_sections)} "
            + f"characters={sum(len(section.text) for section in expected_sections)} "
            + f"bytes={sum(len(section.text.encode('utf-8')) for section in expected_sections)} exact=true"
        )
        self.emit("large-then-small", cards)

    def test_default_window_selects_yesterday(self) -> None:
        # Given
        _ = self.create_run("yesterday")
        _ = self.create_run("today", "20260810-120000")
        with webhook([SUCCESS] * 2) as (url, received):
            # When
            result = self.run_exported(url)

            # Then
            cards = decode_cards(received)
            report = self.reports()[0].read_text(encoding="utf-8")
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(["Summary", "yesterday"], [card.section for card in cards])
            self.assertIn("`2026-08-09 00:00:00` ~ `2026-08-09 23:59:59`", report)
            self.assertEqual(["-d yesterday +%F"], self.date_log.read_text(encoding="utf-8").splitlines())
        self.assertEqual(1, self.hostname_lookups())
        self.emit("default-yesterday", cards)

    def test_cron_tz_controls_default_window(self) -> None:
        # Given
        _ = self.create_run("shanghai-yesterday", "20260810-120000")
        with webhook([SUCCESS] * 2) as (url, received):
            # When
            result = self.run_exported(url, extra={"CRON_TZ": "Asia/Shanghai"})

            # Then
            cards = decode_cards(received)
            report = self.reports()[0].read_text(encoding="utf-8") if self.reports() else ""
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(["Summary", "shanghai-yesterday"], [card.section for card in cards])
            self.assertIn("`2026-08-10 00:00:00` ~ `2026-08-10 23:59:59`", report)
        self.assert_no_transients()

    def test_explicit_empty_tz_takes_precedence_over_cron_tz(self) -> None:
        # Given
        _ = self.create_run("utc-yesterday")
        with webhook([SUCCESS] * 2) as (url, received):
            # When
            result = self.run_exported(url, extra={"CRON_TZ": "Asia/Shanghai", "TZ": ""})

            # Then
            cards = decode_cards(received)
            report = self.reports()[0].read_text(encoding="utf-8") if self.reports() else ""
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(["Summary", "utc-yesterday"], [card.section for card in cards])
            self.assertIn("`2026-08-09 00:00:00` ~ `2026-08-09 23:59:59`", report)
        self.assert_no_transients()

    def test_no_matching_runs_sends_notification_card(self) -> None:
        # Given
        _ = self.create_run("outside-window", "20260810-120000")
        with webhook([SUCCESS, SUCCESS]) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            cards = decode_cards(received)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(["Summary", "No Runs Found"], [card.section for card in cards])
            self.assertEqual([(1, 1), (1, 1)], [(card.part, card.total) for card in cards])
            self.assertIn("no matching run directories", result.stderr)
            self.assertIn("sending notification", result.stderr)
            self.assertEqual([], self.reports())
            self.assertNotIn(url, result.stdout + result.stderr)
        self.assertEqual(1, self.hostname_lookups())
        self.assert_no_transients()
        self.emit("no-matching-runs", cards)

    def test_invalid_hostname_stops_before_generation_or_delivery(self) -> None:
        # Given
        _ = self.create_run("case")
        with webhook([SUCCESS]) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS, extra={"HOSTNAME_OUTPUT": "bad\nhost"})

            # Then
            self.assertNotEqual(0, result.returncode)
            self.assertIn("hostname is invalid", result.stderr)
            self.assertEqual([], received)
            self.assertEqual([], self.reports())
        self.assertEqual(1, self.hostname_lookups())
        self.emit("invalid-hostname", [])

    def test_rejection_on_second_case_stops_all_later_requests(self) -> None:
        # Given
        _ = self.create_run("alpha", error_text="thread 'alpha' panicked at src/alpha.rs:1:1: alpha-only\n")
        beta_fatal = "thread 'beta' panicked at src/beta.rs:2:1:\n" + (("拒🙂" * 1_000) + "\n") * 8
        _ = self.create_run("beta", "20260809-130000", beta_fatal)
        _ = self.create_run("gamma", "20260809-140000", "thread 'gamma' panicked at src/gamma.rs:3:1: gamma-only\n")
        rejection = (200, json.dumps({"code": 19024, "msg": "Key Words Not Found"}).encode())
        with webhook([SUCCESS, SUCCESS, rejection]) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            cards = decode_cards(received)
            self.assertNotEqual(0, result.returncode)
            self.assertEqual(["Summary", "alpha", "beta"], [card.section for card in cards])
            self.assertEqual((1, cards[-1].total), (cards[-1].part, cards[-1].total))
            self.assertGreater(cards[-1].total, 1)
            self.assertIn("code=19024", result.stderr)
            self.assertNotIn(url, result.stdout + result.stderr)
            self.assertEqual(["0.7", "0.7"], self.sleep_calls())
        self.assertEqual(1, self.hostname_lookups())
        self.assertEqual(1, len(self.reports()))
        self.assert_no_transients()
        self.emit("reject-second-case", cards)


if __name__ == "__main__":
    _ = unittest.main()
