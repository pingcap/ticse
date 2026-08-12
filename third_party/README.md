# Third-Party Notices Maintenance

`ThirdPartyNotices.txt` records third-party code and other material copied into
this repository. Maintainers manually record reviewed projects and source
locations in `third_party/sources.json`, add applicable license or notice text
under `third_party/`, then run `make third-party-notices` to regenerate the
notice. Normal Cargo dependencies are outside this workflow's scope.

## Files

Manually maintained inputs:

- `third_party/sources.json`: reviewed inventory and source locations.
- `third_party/licenses/*` and `third_party/notices/*`: reviewed upstream text.

Generated output:

- `ThirdPartyNotices.txt`: do not edit manually.

## What to Include

Include third-party material that is distributed as part of this repository:

- Copied or modified source code, including tests and substantial snippets.
- Vendored code, generated source, test vectors, fonts, images, or other copied
  third-party files.
- Attribution or notice text required by the material's upstream license.

Do not include:

- Dependencies referenced only by `Cargo.toml` or `Cargo.lock` whose source is
  fetched externally.
- Independently written code that only follows an API, algorithm, idea, or
  implementation guide.
- A link or comment that references another project without copying its
  material.

Small snippets, rewritten code that remains substantially similar, and unclear
license requirements need human or legal review before inclusion or exclusion.

## Update Workflow

1. Add, update, or remove the reviewed entry in `third_party/sources.json`.
2. Add any applicable upstream license/NOTICE text under `third_party/`.
3. Record each input's `sha256sum` in the manifest.
4. Generate and review the result:

   ```bash
   make third-party-notices
   ```

5. Review and commit the inputs and generated output together.

A checksum match means the reviewed input is unchanged. A mismatch stops
generation until the text is reviewed and its new digest is recorded.

This experimental workflow is local only and is not enforced in CI.
