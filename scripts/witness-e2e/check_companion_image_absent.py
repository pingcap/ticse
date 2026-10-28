#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Refuse publication unless an exact registry response proves tag absence."""

from __future__ import annotations

import re
import subprocess
import sys


def check_absent(image: str, run) -> None:
    """Probe only scoped immutable companion tags; never infer absence on errors."""
    match = re.fullmatch(
        r"hub[.]pingcap[.]net/sunxiaoguang/serverless/(pd|tidb):([a-z]+)-logonly-"
        r"([0-9a-f]{40})-amd64(?:-r[1-9][0-9]*)?", image)
    if match is None or match.group(1) != match.group(2):
        raise ValueError("expected a scoped PD or TiDB companion tag with an exact source SHA")
    result = run(["docker", "manifest", "inspect", image],
                 capture_output=True, text=True, check=False)
    if result.returncode == 0:
        raise RuntimeError("Immutable companion tag already exists; refusing to overwrite it.")
    missing = {
        "unknown: artifact " + image.split("/", 1)[1] + " not found",
        "no such manifest: " + image,
    }
    # Harbor returns the first form for a missing artifact; Docker may render
    # the second. Require the complete response, not an error substring that
    # could coexist with a 401/403, a transport failure, or another image name.
    if (result.returncode != 1 or (result.stdout or "").strip()
            or (result.stderr or "").strip() not in missing):
        raise RuntimeError("Registry lookup did not prove absence; refusing publication "
                           f"(docker exit {result.returncode}).")


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: check_companion_image_absent.py <immutable-companion-image>")
    check_absent(sys.argv[1], subprocess.run)
    print("Confirmed absent immutable tag: " + sys.argv[1])


if __name__ == "__main__":
    main()
