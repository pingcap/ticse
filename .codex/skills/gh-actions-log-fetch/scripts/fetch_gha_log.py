#!/usr/bin/env python3
import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.parse
import zipfile


def run(cmd):
    try:
        completed = subprocess.run(
            cmd,
            check=True,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
    except subprocess.CalledProcessError as exc:
        sys.stderr.write(exc.stdout or "")
        sys.stderr.write("Command failed: {}\n".format(" ".join(cmd)))
        raise SystemExit(exc.returncode)
    return completed.stdout


def run_to_file(cmd, path):
    try:
        with open(path, "wb") as fh:
            subprocess.run(cmd, check=True, stdout=fh, stderr=subprocess.PIPE)
    except subprocess.CalledProcessError as exc:
        if exc.stderr:
            sys.stderr.write(exc.stderr.decode("utf-8", errors="replace"))
        sys.stderr.write("Command failed: {}\n".format(" ".join(cmd)))
        raise SystemExit(exc.returncode)


def parse_url(url):
    parsed = urllib.parse.urlparse(url)
    if not parsed.scheme or not parsed.netloc:
        raise ValueError(
            "Expected a full GitHub URL, e.g. https://github.com/OWNER/REPO/actions/runs/RUN_ID[/job/JOB_ID]"
        )
    if parsed.netloc not in ("github.com", "www.github.com"):
        raise ValueError("Unsupported host: {}".format(parsed.netloc))

    parts = [p for p in parsed.path.split("/") if p]
    if len(parts) < 5 or parts[2] != "actions" or parts[3] != "runs":
        raise ValueError(
            "URL must look like https://github.com/OWNER/REPO/actions/runs/RUN_ID or .../job/JOB_ID"
        )

    owner, repo, _, _, run_id = parts[:5]
    job_id = None
    if len(parts) >= 7 and parts[5] in ("job", "jobs"):
        job_id = parts[6]
    return owner, repo, run_id, job_id


def extract_artifact_ids(log_text):
    artifact_ids = []
    for line in log_text.splitlines():
        if "Artifact download URL:" not in line:
            continue
        match = re.search(r"/artifacts/(\d+)", line)
        if match:
            artifact_ids.append(match.group(1))
    return sorted(set(artifact_ids))


def download_and_unzip(repo, artifact_id, out_dir):
    zip_path = os.path.join(out_dir, "artifact-{}.zip".format(artifact_id))
    api_path = "/repos/{}/actions/artifacts/{}/zip".format(repo, artifact_id)
    run_to_file(["gh", "api", api_path], zip_path)

    dest_dir = os.path.join(out_dir, "artifact-{}".format(artifact_id))
    os.makedirs(dest_dir, exist_ok=True)
    with zipfile.ZipFile(zip_path, "r") as zf:
        zf.extractall(dest_dir)
    return dest_dir


def main():
    parser = argparse.ArgumentParser(
        description="Fetch GitHub Actions failed logs and download full log artifacts when available."
    )
    parser.add_argument("url", help="GitHub Actions run or job URL")
    parser.add_argument(
        "--out-dir",
        help="Output directory (default: /tmp/gh-run-<run_id>)",
        default=None,
    )
    args = parser.parse_args()

    if shutil.which("gh") is None:
        raise SystemExit("Missing 'gh' CLI. Install and auth it before running this script.")

    try:
        owner, repo, run_id, job_id = parse_url(args.url)
    except ValueError as exc:
        raise SystemExit(str(exc))

    if args.out_dir:
        out_dir = args.out_dir
    else:
        # Default to temp to avoid cluttering the repo.
        out_dir = os.path.join(tempfile.gettempdir(), "gh-run-{}".format(run_id))
    os.makedirs(out_dir, exist_ok=True)

    cmd = ["gh", "run", "view", run_id, "--repo", "{}/{}".format(owner, repo), "--log-failed"]
    if job_id:
        cmd += ["--job", job_id]
    log_text = run(cmd)

    failed_log_path = os.path.join(out_dir, "failed.log")
    with open(failed_log_path, "w", encoding="utf-8") as fh:
        fh.write(log_text)

    print("Saved failed log to {}".format(failed_log_path))

    artifact_ids = extract_artifact_ids(log_text)
    if not artifact_ids:
        print("No artifact URLs found in failed log output.")
        return 0

    for artifact_id in artifact_ids:
        dest_dir = download_and_unzip("{}/{}".format(owner, repo), artifact_id, out_dir)
        print("Extracted artifact {} to {}".format(artifact_id, dest_dir))

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
