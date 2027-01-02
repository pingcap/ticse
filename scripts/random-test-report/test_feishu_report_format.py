from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from feishu_payload_test_support import parse_feishu_payload
from feishu_card_markdown import format_report_markdown


SCRIPT = Path(__file__).with_name("build_feishu_payloads.py")
REPORT = """# Summary
### Test Case `case`
#### Group 1: `apply@src/lib.rs`
- Number of occurrence: `1`
- Call site:
  - commits `deadbeef`: `crate::apply` at `src/lib.rs:42`
    source: `panic!(\"boom\");`
- Full fatal error line of first occurrence:
```text
thread 'worker' panicked at src/lib.rs:42:5:

stack backtrace:
   0: crate::apply
```
"""
EXPECTED_CASE = """### Test Case `case`
#### Group 1: `apply@src/lib.rs`
- Number of occurrence: `1`
- Call site:
  - commits `deadbeef` at `src/lib.rs:42`
    - Function:
```rust
crate::apply
```

  - Code line:
```rust
panic!(\"boom\");
```

- Full fatal error line of first occurrence:
> thread 'worker' panicked at src/lib.rs:42:5:
>
> stack backtrace:
>    0: crate::apply
"""


class FeishuReportFormatTest(unittest.TestCase):
    def test_formats_fatal_metadata_without_mutating_report(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            report = root / "report.md"
            output = root / "payloads"
            _ = report.write_text(REPORT, encoding="utf-8")
            output.mkdir()

            result = subprocess.run(
                [sys.executable, "-B", str(SCRIPT), "--hostname", "runner", str(report), str(output)],
                check=False,
                capture_output=True,
                text=True,
            )

            payload = parse_feishu_payload((output / "message-0002-part-0001.json").read_bytes())
            content = payload["card"]["body"]["elements"][0]["content"]
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual("Hostname: runner\n\n" + EXPECTED_CASE, content)
            self.assertEqual(REPORT, report.read_text(encoding="utf-8"))

    def test_formats_call_site_without_source_line(self) -> None:
        report = """- Call site:
  - commits `deadbeef`: `crate::apply` at `src/lib.rs:42`
"""
        expected = """- Call site:
  - commits `deadbeef` at `src/lib.rs:42`
    - Function:
```rust
crate::apply
```

"""

        self.assertEqual(expected, format_report_markdown(report))

    def test_leaves_generator_like_text_in_existing_fences_unchanged(self) -> None:
        report = """```text
  - commits `deadbeef`: `crate::apply` at `src/lib.rs:42`
    source: `panic!(\"boom\");`
- Full fatal error line of first occurrence:
```text
not a nested fence
```
"""

        self.assertEqual(report, format_report_markdown(report))


if __name__ == "__main__":
    _ = unittest.main()
