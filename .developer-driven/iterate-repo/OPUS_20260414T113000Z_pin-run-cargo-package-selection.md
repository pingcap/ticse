# Teaching note: pin `scripts/run-cargo.sh` package selection with a recorder test

`scripts/run-cargo.sh` builds a `cargo` command line from environment variables. In this seam, `X_PACKAGE` matters because an empty package list must still stay scoped to `--package=tikv` instead of widening into a workspace build.

## Playground: keep the fake `cargo`, but turn it into a repeatable check

Let us try the wrapper with the same tiny `cargo` recorder from the previous loop.

The manual interaction is still useful because it shows the exact forwarding contract:

```text
build
--no-default-features
--package=tikv
--features=default
```

That output is correct, but the playground alone exposes a maintenance problem: the rule lives only in a one-off experiment. A later edit to `scripts/run-cargo.sh` could silently drop the default package again.

The correction in this loop is to package that recorder into `scripts/tests/run-cargo.sh`. The test runs two concrete interactions:

1. no `X_PACKAGE`, which must record `--package=tikv`
2. `X_PACKAGE='tikv-server cse-ctl'`, which must record both explicit `--package=...` flags in order

Now the seam is teachable and repeatable from one command:

```bash
bash scripts/tests/run-cargo.sh
```

```text
run-cargo.sh package selection checks passed
```

So the beginner rule is now pinned in one place: `X_PACKAGE` can override package selection, but an absent value still means "build the `tikv` package", and the recorder test keeps that promise visible.