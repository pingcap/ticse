#!/usr/bin/env python3

import hashlib
import json
import sys
from pathlib import Path


SEPARATOR = "-" * 57


def load_manifest(repo):
    path = repo / "third_party/sources.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("format_version") != 1:
        raise RuntimeError("unsupported third_party/sources.json format_version")
    if not data.get("entries"):
        raise RuntimeError("third_party/sources.json has no entries")
    return data


def read_verified_file(repo, file_entry):
    relative_path = file_entry["path"]
    path = repo / relative_path
    content = path.read_bytes()
    actual_hash = hashlib.sha256(content).hexdigest()
    expected_hash = file_entry["sha256"]
    if actual_hash != expected_hash:
        raise RuntimeError(
            "{} checksum mismatch: expected {}, got {}".format(
                relative_path, expected_hash, actual_hash
            )
        )
    return content.decode("utf-8").strip()


def render_entry(repo, entry):
    required = ("name", "license", "url", "sources", "license_files")
    missing = [field for field in required if not entry.get(field)]
    if missing:
        raise RuntimeError(
            "{} is missing fields: {}".format(entry.get("name", "entry"), ", ".join(missing))
        )

    title_parts = [entry["name"]]
    if entry.get("version"):
        title_parts.append(entry["version"])
    title = " ".join(title_parts) + " - " + entry["license"]
    lines = [SEPARATOR, "", title, entry["url"]]

    texts = [read_verified_file(repo, item) for item in entry["license_files"]]
    texts.extend(read_verified_file(repo, item) for item in entry.get("notice_files", []))
    lines.extend(("", "\n\n---\n\n".join(texts), SEPARATOR))
    return "\n".join(lines)


def render_notice(repo, manifest):
    entries = sorted(manifest["entries"], key=lambda entry: entry["name"].lower())
    sections = [render_entry(repo, entry) for entry in entries]
    header = (
        "NOTICES\n\n"
        "This repository incorporates material as listed below or described in the code."
    )
    return header + "\n\n\n\n" + "\n\n".join(sections) + "\n"


def main():
    repo = Path(__file__).resolve().parent.parent
    output_path = repo / "ThirdPartyNotices.txt"
    try:
        manifest = load_manifest(repo)
        notice = render_notice(repo, manifest)
    except (OSError, RuntimeError, ValueError) as error:
        print("error: {}".format(error), file=sys.stderr)
        return 1

    output_path.write_bytes(notice.encode("utf-8"))
    print("wrote {}".format(output_path))
    return 0


if __name__ == "__main__":
    sys.exit(main())
