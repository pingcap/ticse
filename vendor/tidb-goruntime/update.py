#!/usr/bin/env python3
"""Copies TiDB's goroutine scheduler into this directory.

    vendor/tidb-goruntime/update.py CHECKOUT COMMIT

CHECKOUT is a clone of https://github.com/ngaut/tidb that has COMMIT. The
modules are copied as they are, except for the edits in EDITS. Their unit
tests need the rest of TiDB's workspace and run there. Don't edit the copies:
change TiDB, or add an edit here.
"""

import json
import pathlib
import re
import subprocess
import sys

CRATE = "rust/crates/tidb-goruntime"
# The crate that has the scheduler's clock.
GOSTD = "rust/third_party/tikv-client-rs/gostd"
HERE = pathlib.Path(__file__).resolve().parent
SOURCES = HERE.parents[1] / "third_party/sources.json"

# `proc` and what it uses, in the order of `lib.rs`.
MODULES = {
    "block_profile": "mod",
    "cgroup": "mod",
    "chan": "#[allow(unsafe_code)]\npub mod",
    "golock": "#[allow(unsafe_code)]\nmod",
    "notify": "pub mod",
    "proc": "#[allow(unsafe_code)]\npub mod",
    "sched_latency": "mod",
    "sync": "pub mod",
    "time": "#[allow(unsafe_code)]\npub mod",
}
PARTS = ["proc/config", "proc/netpoll", "proc/timer_heap"]

# (file, original, replacement). Each original must occur exactly once.
EDITS = [
    ("proc.rs", "pub use gostd::time::nanotime;", "pub use crate::time::nanotime;"),
    # A store's requests need more than the default 2 MiB. The workers that run
    # them on Tokio have as much, see `STACK_SIZE` in cloud_server.
    (
        "proc.rs",
        '.name(format!("goroutine-worker-{index}"))\n',
        '.name(format!("goroutine-worker-{index}"))\n'
        "                    .stack_size(10 << 20)\n",
    ),
]

DEPENDENCIES = [
    "async-task",
    "corosensei",
    "crossbeam-channel",
    "event-listener",
    "libc",
    "lock_api",
    "mio",
    "parking_lot",
    "rustix",
    "stacker",
    "tokio",
]


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    checkout, commit = sys.argv[1:]

    def git(*args):
        return subprocess.check_output(["git", "-C", checkout, *args], text=True)

    commit = git("rev-parse", "--verify", commit + "^{commit}").strip()
    files = {
        f"{name}.rs": git(
            "show", f"{commit}:{GOSTD if name == 'time' else CRATE}/src/{name}.rs"
        )
        for name in [*MODULES, *PARTS]
    }
    for name, old, new in EDITS:
        if files[name].count(old) != 1:
            sys.exit(f"{name}: an edit no longer applies: {old!r}")
        files[name] = files[name].replace(old, new)

    lib = git("show", f"{commit}:{CRATE}/src/lib.rs")
    header = lib[: lib.index("\n\n")]
    files["lib.rs"] = (
        f"{header}\n\n"
        "//! TiDB's goroutine scheduler, copied by `update.py`. Don't edit.\n"
        f"//! Source: ngaut/tidb {commit}\n\n"
        "// TiCSE's compiler is older than TiDB's, which has it stable.\n"
        "#![feature(atomic_try_update)]\n"
        "#![deny(unsafe_code)]\n\n"
        + "".join(f"{kind} {name};\n" for name, kind in MODULES.items())
    )

    source = HERE / "src"
    for path in source.rglob("*.rs"):
        path.unlink()
    for name, text in files.items():
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    # Versions that TiDB takes from its workspace, with the features of both.
    crate = git("show", f"{commit}:{CRATE}/Cargo.toml")
    workspace = git("show", f"{commit}:rust/Cargo.toml")

    def entry(text, name):
        return re.search(rf"^{re.escape(name)} = (.*)$", text, re.M)[1]

    def features(value):
        found = re.search(r"features = \[(.*?)\]", value)
        return re.findall(r'"([^"]+)"', found[1]) if found else []

    lines = []
    for name in DEPENDENCIES:
        value = entry(crate, name) if re.search(rf"^{name} = ", crate, re.M) else ""
        if not value or "workspace" in value or re.search(rf"^{name}\.workspace", crate, re.M):
            shared = entry(workspace, name)
            version = re.search(r'"([^"]+)"', shared)[1]
            both = sorted({*features(shared), *features(value)})
            wanted = ", ".join(f'"{feature}"' for feature in both)
            value = f'{{ version = "{version}", features = [{wanted}] }}' if both else f'"{version}"'
        lines.append(f"{name} = {value}\n")
    (HERE / "Cargo.toml").write_text(
        "# Written by update.py.\n"
        '[package]\nname = "tidb-goruntime"\nversion = "0.0.0"\nedition = "2021"\n'
        'license = "Apache-2.0"\npublish = false\n\n'
        "[features]\n# Names that the copied modules test for. Neither is used here.\n"
        "count-allocations = []\nlock-count = []\n\n"
        "[dependencies]\n" + "".join(lines)
    )

    sources = json.loads(SOURCES.read_text())
    [ours] = [e for e in sources["entries"] if e["name"] == "TiDB goroutine scheduler"]
    ours["revisions"] = [commit]
    SOURCES.write_text(json.dumps(sources, indent=2, ensure_ascii=False) + "\n")
    print(f"copied {len(files)} files of {commit}")


if __name__ == "__main__":
    main()
