#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Validate a fixed public draft's exact TiDB source before publishing an image."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sys
import urllib.request


TIDB_REPOSITORY = "jiadebin/tidb"
REVIEWED_TIDB_SHA = "a5d81bc883742c66a38ab33a99bfd4bff17b36ef"
CLIENT_GO_SHA = "04e7c80322f31101702b8c431c0a7241a0ae5ff3"
CLIENT_GO_VERSION = "v2.0.8-0.20261027055253-04e7c80322f3"
UPSTREAM_PR = "repos/pingcap/tidb/pulls/72434"
IMAGE_REPOSITORY = "hub.pingcap.net/sunxiaoguang/serverless/tidb"


def resolve_sha(event_name: str, ref: str, requested_sha: str) -> str:
    """Derive push builds only from an exact, dedicated build-branch name."""
    if event_name == "workflow_dispatch":
        return requested_sha
    if event_name == "push":
        match = re.fullmatch(r"refs/heads/codex/witness-tidb-image-([0-9a-f]{40})", ref)
        if match is None or requested_sha:
            raise ValueError("push builds require only the dedicated exact-SHA branch")
        return match.group(1)
    raise ValueError("unsupported TiDB image build event")


def verify(sha: str, api) -> dict[str, str]:
    """Build only the reviewed pin, still the public draft head or its ancestor."""
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("tidb_sha must be exactly one lowercase 40-character commit SHA")
    if sha != REVIEWED_TIDB_SHA:
        raise ValueError("tidb_sha must be the reviewed dependency-integration commit")
    pull = api(UPSTREAM_PR)
    head = pull.get("head", {})
    repository = head.get("repo") or {}
    if (pull.get("number") != 72434 or pull.get("state") != "open"
            or pull.get("draft") is not True
            or repository.get("full_name") != TIDB_REPOSITORY
            or repository.get("private") is not False
            or pull.get("base", {}).get("ref") != "release-nextgen-202603"
            or pull.get("base", {}).get("repo", {}).get("full_name") != "pingcap/tidb"):
        raise ValueError("TiDB source must belong to the fixed, open public draft PR 72434")
    head_sha = head.get("sha", "")
    if not re.fullmatch(r"[0-9a-f]{40}", head_sha):
        raise ValueError("invalid public TiDB draft head SHA")
    if sha != head_sha:
        comparison = api(f"repos/{TIDB_REPOSITORY}/compare/{sha}...{head_sha}")
        if (comparison.get("status") != "ahead"
                or comparison.get("merge_base_commit", {}).get("sha") != sha):
            raise ValueError("tidb_sha is not the draft head or one of its ancestors")
    return {"tidb_sha": sha, "pr_head_sha": head_sha, "source_repository": TIDB_REPOSITORY,
            "client_go_sha": CLIENT_GO_SHA, "client_go_version": CLIENT_GO_VERSION,
            "image": IMAGE_REPOSITORY + ":tidb-logonly-" + sha + "-amd64-r2"}


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: verify_tidb_source.py <exact-tidb-sha>")
    token = os.environ.get("GH_TOKEN")
    if not token:
        raise SystemExit("GH_TOKEN is required for authenticated GitHub metadata reads")
    def api(path):
        request = urllib.request.Request("https://api.github.com/" + path,
            headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json",
                     "X-GitHub-Api-Version": "2022-11-28"})
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    sha = resolve_sha(os.environ.get("EVENT_NAME", "workflow_dispatch"), os.environ.get("SOURCE_REF", ""), sys.argv[1])
    result = verify(sha, api)
    # Public provenance only. Neither GH_TOKEN nor Harbor credentials are
    # included in build arguments, image layers, output metadata or artifacts.
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        for key, value in result.items():
            output.write(key + "=" + value + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
