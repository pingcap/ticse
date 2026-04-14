# Teaching note: record `X_CARGO_FEATURES` the same way we record `X_PACKAGE`

`scripts/run-cargo.sh` always disables Cargo's implicit defaults with `--no-default-features`, then rebuilds the feature set explicitly through `--features=...`.

In this wrapper, `X_CARGO_FEATURES` is the knob that replaces the default feature list. That means the feature seam is just as important as package selection: the script should still target one package by default, but it must swap the feature list when a caller asks for a narrower or different build.

## Playground: use the fake `cargo` recorder with a concrete feature override

Let us try one concrete interaction with the recorder setup from the previous loop:

```bash
PATH="$tmpdir:$PATH" \
CAPTURE_FILE="$capture_file" \
X_CARGO_CMD=build \
X_CARGO_FEATURES='cloud-aws,cloud-gcp' \
bash scripts/run-cargo.sh
```

The recorder shows the wrapper contract directly:

```text
build
--no-default-features
--package=tikv
--features=cloud-aws,cloud-gcp
```

That output is correct, but the playground also exposed a maintenance gap. The explicit feature override was only visible in an ad hoc experiment, so a later edit to the wrapper could quietly regress back to the default feature list.

The correction in this loop is to teach the recorder test one more interaction: keep the default `tikv` package, but replace the feature list through `X_CARGO_FEATURES`.

Now the single teaching command still stays small:

```bash
bash scripts/tests/run-cargo.sh
```

```text
run-cargo.sh package and feature forwarding checks passed
```

The important beginner rule is now pinned in one place: `X_PACKAGE` controls package scoping, `X_CARGO_FEATURES` controls the forwarded feature list, and the wrapper keeps both responsibilities explicit on the final `cargo` command line.
