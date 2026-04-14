# Teaching note: `scripts/run-cargo.sh` should always choose a package

`scripts/run-cargo.sh` is a thin wrapper around `cargo`. It builds one command line from environment variables, then forwards that line to `cargo`.

The important knob in this loop is `X_PACKAGE`: when it is present, the wrapper should forward one `--package=...` flag per package. When it is absent, the wrapper still needs a safe default so the command does not accidentally widen from one package build to a whole workspace build.

## The tiny rule

- If `X_PACKAGE` is set, keep forwarding its package list.
- If `X_PACKAGE` is empty, forward `--package=tikv`.

## Playground: replace `cargo` with a tiny recorder

Let us try the wrapper with a fake `cargo` binary that only prints the arguments it received.

With no `X_PACKAGE`, the recorder used to see this:

```text
build
--no-default-features
--features=default
```

That output exposed the gap: the wrapper promised a default package, but it forwarded none.

The fix is to check whether the accumulated `packages` string is empty after reading `X_PACKAGE`. If it is empty, the wrapper now sets:

```bash
packages="--package=tikv"
```

Now the same recorder sees:

```text
build
--no-default-features
--package=tikv
--features=default
```

And an explicit package list still passes through unchanged. For example, `X_PACKAGE='cse-ctl tikv-worker'` becomes:

```text
build
--no-default-features
--package=cse-ctl
--package=tikv-worker
--features=default
```

That is the whole seam: `X_PACKAGE` controls explicit selection, and an empty selection now falls back to the documented `tikv` default instead of silently dropping package scoping.
