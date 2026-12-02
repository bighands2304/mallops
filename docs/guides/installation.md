# Installation

`mallops` ships as a standalone CLI binary (`mallops`) and as Rust library crates (`mallops-core`, `mallops-std`).

## Prebuilt binaries (GitHub Releases)

> **Note:** No release has been published yet. Prebuilt binaries and `SHA256SUMS` will be attached to [GitHub Releases](https://github.com/bighands2304/mallops/releases) **starting with `v0.1.0`**. Until `v0.1.0` is released, install from source with Cargo (see below).

Each release publishes archives for five targets together with a `SHA256SUMS` file:

| Target | Archive |
|---|---|
| Linux `x86_64` | `mallops-<tag>-x86_64-unknown-linux-gnu.tar.gz` |
| Linux `aarch64` | `mallops-<tag>-aarch64-unknown-linux-gnu.tar.gz` |
| macOS `x86_64` | `mallops-<tag>-x86_64-apple-darwin.tar.gz` |
| macOS `aarch64` (Apple Silicon) | `mallops-<tag>-aarch64-apple-darwin.tar.gz` |
| Windows `x86_64` | `mallops-<tag>-x86_64-pc-windows-msvc.zip` |

Each archive unpacks a `mallops-<tag>-<target>/` directory containing `mallops` (`mallops.exe` on Windows), `LICENSE`, and `README.md`.

### Download and verify (`SHA256SUMS`)

Replace `TAG` and `TARGET` with the release tag (e.g. `v0.1.0`) and your target triple from the table above.

**Linux:**

```bash
TAG=v0.1.0
TARGET=x86_64-unknown-linux-gnu
ARCHIVE="mallops-${TAG}-${TARGET}.tar.gz"
BASE="https://github.com/bighands2304/mallops/releases/download/${TAG}"

curl -fsSLO "${BASE}/${ARCHIVE}"
curl -fsSLO "${BASE}/SHA256SUMS"
sha256sum -c --ignore-missing SHA256SUMS

tar xzf "${ARCHIVE}"
install -m 0755 "mallops-${TAG}-${TARGET}/mallops" "${HOME}/.local/bin/mallops"
```

**macOS:**

```bash
TAG=v0.1.0
TARGET=aarch64-apple-darwin
ARCHIVE="mallops-${TAG}-${TARGET}.tar.gz"
BASE="https://github.com/bighands2304/mallops/releases/download/${TAG}"

curl -fsSLO "${BASE}/${ARCHIVE}"
curl -fsSLO "${BASE}/SHA256SUMS"
shasum -a 256 -c --ignore-missing SHA256SUMS

tar xzf "${ARCHIVE}"
install -m 0755 "mallops-${TAG}-${TARGET}/mallops" "${HOME}/.local/bin/mallops"
```

**Windows (PowerShell):**

```powershell
$Tag = "v0.1.0"
$Target = "x86_64-pc-windows-msvc"
$Archive = "mallops-$Tag-$Target.zip"
$Base = "https://github.com/bighands2304/mallops/releases/download/$Tag"

Invoke-WebRequest "$Base/$Archive" -OutFile $Archive
Invoke-WebRequest "$Base/SHA256SUMS" -OutFile SHA256SUMS

$Expected = (Select-String -Path SHA256SUMS -Pattern ([regex]::Escape($Archive))).Line.Split()[0]
$Actual = (Get-FileHash $Archive -Algorithm SHA256).Hash.ToLower()
if ($Actual -ne $Expected) { throw "SHA256 mismatch for $Archive" }

Expand-Archive $Archive -DestinationPath .
```

Add the extracted `mallops-$Tag-$Target` directory to your `PATH`.

## Install with Cargo

The CLI crate is named `mallops-cli` and installs the `mallops` binary.

**Requirements:** Rust **1.88** or later (MSRV `1.88`, Rust 2024 edition). Install or update Rust via [rustup](https://rustup.rs):

```bash
rustc --version   # >= 1.88.0
```

From crates.io (available starting with `v0.1.0`):

```bash
cargo install mallops-cli --locked
```

From the `dev` branch (before `v0.1.0`):

```bash
cargo install --git https://github.com/bighands2304/mallops --branch dev mallops-cli --locked
```

From a local checkout:

```bash
cargo install --path crates/mallops-cli --locked
```

## Verify the installation

```bash
mallops --version
mallops blocks list
```

`mallops blocks list` prints all built-in blocks registered in the CLI (`core/noop` and the `std/*` blocks) along with their versions, stages, and input/output ports.

## Next steps

- Follow the [Getting started](getting-started.md) guide to validate, run, and serve the customer churn example pipeline.
