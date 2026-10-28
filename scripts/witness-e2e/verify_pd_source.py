#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Validate a fixed public draft's exact PD source before publishing an image."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sys
import urllib.request


PD_REPOSITORY = "jiadebin/pd"
UPSTREAM_PR = "repos/tikv/pd/pulls/11370"
IMAGE_REPOSITORY = "hub.pingcap.net/sunxiaoguang/serverless/pd"
IMAGE_REVISION = 2


def resolve_sha(event_name: str, ref: str, requested_sha: str) -> str:
    """Derive push builds only from an exact, dedicated build-branch name."""
    if event_name == "workflow_dispatch":
        return requested_sha
    if event_name == "push":
        match = re.fullmatch(r"refs/heads/codex/witness-pd-image-([0-9a-f]{40})", ref)
        if match is None or requested_sha:
            raise ValueError("push builds require only the dedicated exact-SHA branch")
        return match.group(1)
    raise ValueError("unsupported PD image build event")


def verify(sha: str, api) -> dict[str, str]:
    """Accept only the open draft's public head or a proven ancestor."""
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("pd_sha must be exactly one lowercase 40-character commit SHA")
    pull = api(UPSTREAM_PR)
    head = pull.get("head", {})
    repository = head.get("repo") or {}
    if (pull.get("number") != 11370 or pull.get("state") != "open"
            or pull.get("draft") is not True
            or repository.get("full_name") != PD_REPOSITORY
            or repository.get("private") is not False
            or pull.get("base", {}).get("ref") != "master"):
        raise ValueError("PD source must belong to the fixed, open public draft PR 11370")
    head_sha = head.get("sha", "")
    if not re.fullmatch(r"[0-9a-f]{40}", head_sha):
        raise ValueError("invalid public PD draft head SHA")
    if sha != head_sha:
        comparison = api(f"repos/{PD_REPOSITORY}/compare/{sha}...{head_sha}")
        if (comparison.get("status") not in ("ahead", "identical")
                or comparison.get("merge_base_commit", {}).get("sha") != sha):
            raise ValueError("pd_sha is not the draft head or one of its ancestors")
    return {"pd_sha": sha, "pr_head_sha": head_sha, "source_repository": PD_REPOSITORY,
            "image": IMAGE_REPOSITORY + ":pd-logonly-" + sha + f"-amd64-r{IMAGE_REVISION}"}


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: verify_pd_source.py <exact-pd-sha>")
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
