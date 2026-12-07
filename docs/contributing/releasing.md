# Releasing

The checklist maintainers follow to cut a release. The policy behind it (versions,
pre-releases, what counts as breaking) is in the
[library policy](library-policy.md#releases). Every workspace crate shares one version and
is published together.

## Toolchain

Use a stable Rust that builds every crate: **1.99 or later** (`krusta-laravel` declares
`rust-version = "1.99"`, `krusta-model-rig` 1.97.1; the others 1.89). `cargo publish
--workspace` needs Cargo 1.90 or later. The Studio UI build needs Node.js and `pnpm`.
`cargo xtask msrv --install` checks each crate against the `rust-version` it declares.

## 1. Prepare the release pull request

On a `chore/<issue>-release-<version>` branch from `main`:

1. **Bump the version.** Set `version` in `[workspace.package]` of the root `Cargo.toml`.
   Every `krusta-*` crate in `[workspace.dependencies]` carries the same version; in a
   pre-release, pin it exactly (`version = "=0.1.0-alpha.N"`), so a published crate never
   resolves a sibling from another pre-release. A crate added since the last release needs
   its entry too. Then run `cargo update --workspace` and refresh the starter kit's lock
   file (`templates/laravel/Cargo.lock`) with
   `cargo update --workspace --manifest-path templates/laravel/Cargo.toml`.
2. **Write the changelog.** Add a `## <version> - Unreleased` section to `CHANGELOG.md`
   from the pull requests merged since the last release, grouped by their `type:*` label,
   breaking changes first, one line per crate or area, each with its pull request numbers.
   List them with
   `gh api "repos/krusta-ai/krusta/pulls?state=closed&base=main&per_page=100&page=N"` and
   keep the ones with `merged_at`. Leave out changes no user sees (CI, tests) unless they
   change how the crates are built or checked.
3. **Update the status lines.** The status in `README.md` (also the crates.io page of
   `krusta`) and in the crate docs of `crates/krusta/src/lib.rs` name the release, and the
   Quick start in `README.md` uses its version.
4. **Run every gate.** `cargo xtask quality --json --strict` prints `"ok": true`.
5. Open the pull request (`Fixes #<issue>`), get it reviewed and merge it. If more pull
   requests land on `main` meanwhile, merge `main` into the branch and add them to the
   changelog.

## 2. Publish

From an up-to-date, clean checkout of `main` at the merge commit:

1. **Build the Studio UI.** `cargo xtask studio` builds `ui/` into
   `crates/krusta-studio/assets/`. The directory is gitignored but listed in the crate's
   `include`: without it, `krusta-studio` ships an empty Studio. The commands below set
   `KRUSTA_STUDIO_REQUIRE_UI=1`, which makes the build of `krusta-studio` fail when the UI
   is missing.
2. **Check that the tree is clean** apart from the Studio assets:
   `git status --porcelain` prints nothing.
3. **Dry run.**

   ```sh
   KRUSTA_STUDIO_REQUIRE_UI=1 cargo publish --workspace --allow-dirty --dry-run
   ```

   `--workspace` packages every crate except those with `publish = false` (the examples
   and `xtask`), builds each one from its packaged sources, and orders them by
   dependency. `--allow-dirty` is required: Cargo counts the gitignored Studio assets as
   uncommitted files of `krusta-studio` and refuses to package it otherwise. That is also
   why step 2 matters: the flag would let any other uncommitted change through.
4. **Publish.**

   ```sh
   KRUSTA_STUDIO_REQUIRE_UI=1 cargo publish --workspace --allow-dirty
   ```

   Cargo uploads the crates in dependency order and waits for each to appear in the
   index before publishing the crates that depend on it. If it stops halfway (network,
   rate limit), fix the cause and publish the rest with `cargo publish -p <crate>` in the
   same order; a version already on crates.io cannot be uploaded again.

## 3. After publishing

1. **Tag** the merge commit and push the tag:
   `git tag -a v<version> -m "v<version>" && git push origin v<version>`
   (for example `v0.1.0-alpha.1`). Pre-release tags are not semver baselines: `cargo xtask
   quality` keeps skipping `cargo-semver-checks` until the first `vX.Y.Z` release (0.1.0).
2. **GitHub release.** Create it from the tag, titled `v<version>`, with the version's
   `CHANGELOG.md` section as its notes; mark a pre-release as such:
   `gh release create v<version> --prerelease --title v<version> --notes-file <section.md>`.
3. **Changelog date.** On `main`, replace `Unreleased` with the release date.
4. **Docs.** docs.rs builds each crate after publishing (`krusta` with every feature, as its
   `[package.metadata.docs.rs]` asks): check that the builds passed. Update the docs site
   to point at the new version.
5. Close the release issue.
