#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Report the calling agent's recorded settings through a harness adapter."""

import argparse
import json
import sys

import agy_runtime
import claude_code_runtime
import codex_runtime

READERS = {
    "agy": lambda args: agy_runtime.read_current(),
    "claude-code": lambda args: claude_code_runtime.read_current(args.call_id),
    "codex": lambda args: codex_runtime.read_current(),
}


def main() -> int:
    """Dispatch to an explicitly selected harness and emit JSON evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--harness", required=True, choices=sorted(READERS))
    parser.add_argument(
        "--call-id",
        help="claude-code only: a fresh literal token identifying this tool call",
    )
    args = parser.parse_args()
    if (args.harness == "claude-code") != (args.call_id is not None):
        parser.error("--call-id is required for claude-code and only valid there")
    try:
        result = READERS[args.harness](args)
    except (OSError, ValueError) as error:
        print(
            json.dumps({"harness": args.harness, "error": str(error)}), file=sys.stderr
        )
        return 1
    print(json.dumps({"harness": args.harness, **result}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
