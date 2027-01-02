#!/usr/bin/env python3

from __future__ import annotations

import shlex
import sys
import unittest

from cron_report_card_assertions import decode_cards
from cron_report_test_support import SUCCESS, CronReportTestCase, webhook


BOUNDS = ("--since", "2026-08-09 00:00:00", "--until", "2026-08-09 23:59:59")


class CronReportFailureNotificationTest(CronReportTestCase):
    def test_generator_failure_notifies_feishu_and_preserves_status(self) -> None:
        # Given
        python = shlex.quote(sys.executable)
        self.write_executable(
            "python3",
            f"""#!/usr/bin/env bash
if [[ "${{1:-}}" == *generate_random_test_report.py ]]; then
    printf '%s\n' 'Traceback: report write failed' 'OSError: [Errno 28] No space left on device' >&2
    exit 47
fi
exec {python} "$@"
""",
        )

        with webhook([SUCCESS, SUCCESS]) as (url, received):
            # When
            result = self.run_exported(url, *BOUNDS)

            # Then
            cards = decode_cards(received)
            self.assertEqual(47, result.returncode, result.stderr)
            self.assertEqual(["Summary", "Cron Report Failed"], [card.section for card in cards])
            self.assertTrue(any("No space left on device" in card.markdown for card in cards))
            self.assertIn("No space left on device", result.stderr)
            self.assertNotIn(url, result.stdout + result.stderr)

        self.assertEqual([], self.reports())
        self.assert_no_transients()


if __name__ == "__main__":
    _ = unittest.main()
