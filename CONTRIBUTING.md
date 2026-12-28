# Contributing to mallops

Thanks for your interest! Read [docs/SPEC.md](https://bighands2304.github.io/mallops/latest/SPEC/) and [docs/ARCHITECTURE.md](https://bighands2304.github.io/mallops/latest/ARCHITECTURE/) first.

## Branches

```mermaid
%%{init: {"theme": "base", "themeVariables": {
  "fontFamily": "ui-sans-serif, system-ui, sans-serif",
  "git0": "#D9652A", "git1": "#2F6F9F", "git2": "#4E8A4B", "git3": "#8A5CB8",
  "gitBranchLabel0": "#FFFFFF", "gitBranchLabel1": "#FFFFFF", "gitBranchLabel2": "#FFFFFF", "gitBranchLabel3": "#FFFFFF",
  "gitInv0": "#FFFFFF", "gitInv1": "#FFFFFF", "gitInv2": "#FFFFFF", "gitInv3": "#FFFFFF",
  "commitLabelColor": "#3A2A22", "commitLabelBackground": "#F6D2A8", "commitLabelFontSize": "12px",
  "tagLabelColor": "#3A2A22", "tagLabelBackground": "#FFFDF8", "tagLabelBorder": "#D9652A", "tagLabelFontSize": "12px"
}, "themeCSS": ".branchLabel text, .branchLabel tspan { fill: #FFFFFF !important; } .commit-label-bkg { opacity: 1 !important; }"}}%%
gitGraph
    commit id: "initial" tag: "v0.1.0"
    branch dev
    checkout dev
    branch feature/csv-ingest
    commit id: "feat: csv ingest"
    checkout dev
    merge feature/csv-ingest
    branch release/0.2.0
    commit id: "chore(release): v0.2.0" tag: "beta.1"
    commit id: "fix: edge case" tag: "beta.2"
    checkout main
    merge release/0.2.0 tag: "v0.2.0"
    checkout dev
    merge main
```

| Branch | From | Into | Merge style |
|---|---|---|---|
| `feature/*`, `fix/*`, `docs/*` | `dev` | `dev` | squash |
| `release/X.Y.Z` | `dev` (via *Start release* workflow) | `main` | merge commit |
| `hotfix/X.Y.Z` | `main` | `main` | merge commit |
| back-merge PR | `main` | `dev` | merge commit |

- `main` contains only released versions; `dev` is the default branch.
- Each push on `release/*` publishes a pre-release `vX.Y.Z-beta.N`.
- A `hotfix/*` branch must bump the patch version (`Cargo.toml`, the internal dependency versions in `crates/*/Cargo.toml`, `Cargo.lock`, `python/pyproject.toml` and the `mallops` entry of `python/uv.lock`) and update `CHANGELOG.md`.

## Commits and PR titles

PRs are squash-merged, so the **PR title** becomes the commit and must follow [Conventional Commits](https://www.conventionalcommits.org):
`feat(core): add artifact store`, `fix(cli): …`, `docs: …`, `refactor: …`, `test: …`, `ci: …`, `build: …`, `chore: …`.
Breaking changes: `feat!: …` or a `BREAKING CHANGE:` footer.

## Developer Certificate of Origin (DCO)

Every commit must be signed off, certifying that you wrote it or otherwise have the right to submit it under the project license, as stated in the [Developer Certificate of Origin](https://developercertificate.org). The sign-off is a trailer matching the commit author:

```
Signed-off-by: Jane Doe <jane@example.com>
```

Add it with `git commit -s`. To fix commits already in a PR:

```sh
git rebase --signoff origin/dev        # adds the trailer to every commit of the branch
git push --force-with-lease
```

The `dco` CI job blocks PRs with unsigned commits and rejects merge commits in feature PRs (rebase onto `dev` instead; verified `dependabot[bot]`/`github-actions[bot]` commits and verified GitHub merge commits in release/back-merge PRs are exempt). Squash merges keep all trailers in the final commit.

## Local checks

```sh
cargo fmt --all
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check --all-features
cargo +1.91 check --workspace --locked   # MSRV 1.91
```

CI also runs, and `ci-ok` requires:

- **Coverage:** `cargo llvm-cov --workspace --all-features --fail-under-lines 85` (install with `cargo install cargo-llvm-cov`).
- **SAST:** CodeQL (`security-and-quality`) on Rust and on the workflows; any error or warning fails the PR. Alerts are in the Security tab.
- **SCA:** `cargo deny check --all-features` on the whole dependency tree (advisories, licenses, sources), plus GitHub dependency review on the dependencies a PR adds or updates.
- **MSRV:** `cargo +1.91 check --workspace --locked` against Rust 1.91 (`rust-version` in `Cargo.toml`).
- **Workflow security:** [zizmor](https://docs.zizmor.sh) on `.github/` (`uvx zizmor .`; config in `.github/zizmor.yml`).

The required checks of the `dev` and `main` rulesets are `ci-ok`, `test (ubuntu-latest)` and `test (windows-latest)`. GitHub reports the matrix as one aggregate result, and a leg cancelled by the runner does not fail `ci-ok`: if a leg is cancelled, re-run it (Re-run failed jobs) before merging.

On pull requests `test` runs on Ubuntu and Windows only; macOS runs on every push to `dev`, `main`, `release/**` and `hotfix/**` (so after a merge into `dev`) and on manual runs, because the hosted macOS queue often cancels jobs without a runner. A macOS failure on `dev` is fixed with a follow-up PR; a cancelled macOS leg is re-run by hand (`gh run rerun <run-id> --failed`).

## Documentation

The site is built with [MkDocs Material](https://squidfunk.github.io/mkdocs-material/) from `docs/` and published on GitHub Pages, versioned with [mike](https://github.com/jimporter/mike): `/dev/` follows the `dev` branch, `/X.Y/` is published at each release, `/latest/` points to the newest stable one, `/beta/` holds the docs of the current pre-release (replaced by each new beta, removed at the stable release).

```sh
pip install -r docs/requirements.txt
mkdocs serve          # live preview on http://127.0.0.1:8000
mkdocs build --strict # what CI runs on PRs
```

**Badges and announcement.** `overrides/hooks/badges.py` renders HTML-comment markers (invisible on GitHub), put on their own line right under a heading or inline (for example right after the bold label of a list item); versions are written without a leading `v`:

| Marker | Badge | Use for |
|---|---|---|
| `<!-- md:since X.Y.Z -->` | "New in vX.Y.Z", later "Added in vX.Y.Z" | a new feature; `since: X.Y.Z` in the front matter marks a whole new page (and its `new` status in the menu) |
| `<!-- md:changed X.Y.Z -->` | "Changed in vX.Y.Z" | a change to something that already existed (behavior, requirement, block version) |
| `<!-- md:deprecated X.Y.Z -->` | "Deprecated in vX.Y.Z" | say what replaces it and when it will be removed |
| `<!-- md:removed X.Y.Z -->` | "Removed in vX.Y.Z" | migration notes (the feature's own section goes away) |
| `<!-- md:feature NAME -->` | "Feature `NAME`" (+ "default") | the `mallops-std` Cargo feature of a block; unknown names fail the build |
| `<!-- md:experimental -->` | "Experimental" | may change in a minor release |
| `{{ mallops.version }}` | the workspace version from `Cargo.toml` | install snippets and dependency examples; works inside code blocks too |

`since` and `changed` are highlighted while their `X.Y` is at or above that of the last stable tag (`git describe --tags --abbrev=0 --match 'v[0-9]*' --exclude '*-*'`) and fade in later versions. The same tag drives the dismissible announcement bar ("mallops vX.Y.Z is out", linking the release notes). Mark only new or changed features, not text fixes. Self-check: `python3 overrides/hooks/badges.py`.

The Rust API reference is generated by rustdoc and hosted on [docs.rs](https://docs.rs/mallops-core).

## Releasing (maintainers)

1. Actions → **Start release** (bump `auto`). This opens `release/X.Y.Z` → `main` and publishes `vX.Y.Z-beta.1` (its docs go to `/beta/`, not to `/latest/`).
   The version comes from the Conventional Commits since the last release (`[bump]` in `cliff.toml`):
   before 1.0 a breaking change (`!`) bumps the minor and everything else the patch; from 1.0 `!` → major, `feat` → minor, others → patch.
   Choose `patch|minor|major` only to override it (e.g. `major` to go to 1.0.0).
2. Test the beta; push fixes to the release branch (each push = new beta, and `/beta/` is redeployed).
3. Merge the PR with **Create a merge commit**. The tag, GitHub Release, binaries, docs (`/X.Y/` + `latest`, `/beta/` removed), crates.io, and PyPI (`mallops` Python SDK, same version) publish automatically.
4. Merge the auto-opened back-merge PR into `dev` (merge commit).

Published releases are immutable (assets cannot be added, replaced or deleted). If a release run fails, use **Re-run failed jobs**:
*Re-run all jobs* would stop on the existing tag (tags `v*` cannot be deleted) or, for a beta, cut the next beta number.

Required secret: `RELEASE_TOKEN` (repository secret, fine-grained PAT or GitHub App token with contents + pull-requests write, so bot-created branches/PRs trigger CI); crates.io and PyPI publishing use Trusted Publishing (OIDC) from the `publish` and `publish-pypi` jobs in the `release` environment, so no crates.io or PyPI token is needed.

## Architecture changes

Significant design changes need an ADR in [docs/adr/](https://bighands2304.github.io/mallops/latest/adr/) submitted with or before the implementation.

## License

By contributing you agree your contributions are licensed under the [Apache-2.0](https://github.com/bighands2304/mallops/blob/dev/LICENSE) license.
