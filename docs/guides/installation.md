# Installation

`mallops` ships as a standalone CLI binary (`mallops`) and as Rust library crates (`mallops-core`, `mallops-std`).

## Prebuilt binaries (GitHub Releases)

> **Note:** Prebuilt binaries and `SHA256SUMS` are published to [GitHub Releases](https://github.com/bighands2304/mallops/releases) **starting with `v0.1.0`**. Before `v0.1.0`, install from a local checkout with Cargo (see below).

Each release publishes archives for five targets together with `SHA256SUMS`:

| Target | Archive |
|---|---|
| Linux `x86_64` | `mallops-<tag>-x86_64-unknown-linux-gnu.tar.gz` |
| Linux `aarch64` | `mallops-<tag>-aarch64-unknown-linux-gnu.tar.gz` |
| macOS `x86_64` | `mallops-<tag>-x86_64-apple-darwin.tar.gz` |
| macOS `aarch64` (Apple Silicon) | `mallops-<tag>-aarch64-apple-darwin.tar.gz` |
| Windows `x86_64` | `mallops-<tag>-x86_64-pc-windows-msvc.zip` |

Each archive unpacks `mallops-<tag>-<target>/` containing `mallops` (`mallops.exe` on Windows), `LICENSE`, and `README.md`.

### Download and verify (`SHA256SUMS`)

Replace `TAG` and `TARGET` with the release tag (e.g. `v{{ mallops.version }}`) and your target triple:

```bash
TAG=v{{ mallops.version }}
TARGET=x86_64-unknown-linux-gnu
ARCHIVE="mallops-${TAG}-${TARGET}.tar.gz"
BASE="https://github.com/bighands2304/mallops/releases/download/${TAG}"

curl -fsSLO "${BASE}/${ARCHIVE}"
curl -fsSLO "${BASE}/SHA256SUMS"
sha256sum -c --ignore-missing SHA256SUMS

tar xzf "${ARCHIVE}"
install -m 0755 "mallops-${TAG}-${TARGET}/mallops" "${HOME}/.local/bin/mallops"
```

- **macOS:** use `TARGET=aarch64-apple-darwin` (or `x86_64-apple-darwin`) and verify with `shasum -a 256 -c --ignore-missing SHA256SUMS`.
- **Windows (PowerShell):** download `mallops-<tag>-x86_64-pc-windows-msvc.zip` and `SHA256SUMS`, verify with `(Get-FileHash $Archive -Algorithm SHA256).Hash.ToLower()` against the matching line in `SHA256SUMS`, unpack with `Expand-Archive`, and add the extracted directory to `PATH`.

## Install with Cargo

The CLI crate `mallops-cli` installs the `mallops` binary. **Requirements:** <!-- md:changed 0.2.0 --> Rust **1.91** or later (MSRV `1.91`, Rust 2024 edition) via [rustup](https://rustup.rs).

```bash
# From crates.io (starting with v0.1.0)
cargo install mallops-cli --locked

# From a local checkout
cargo install --path crates/mallops-cli --locked
```

## Verify the installation

```bash
mallops --version
mallops blocks list
```

`mallops blocks list` prints all built-in blocks (`core/noop` and `std/*`) with their versions, stages, and ports.

## Next steps

- Follow the [Getting started](getting-started.md) guide to validate, run, and serve the customer churn example pipeline.
