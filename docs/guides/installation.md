# Installation

mallops ships as a CLI (`mallops`) and as Rust crates (`mallops-core`, `mallops-std`).

## Prebuilt binaries

Every [GitHub Release](https://github.com/bighands2304/mallops/releases) has an archive per target plus `SHA256SUMS`:

| Platform | `TARGET` |
|---|---|
| Linux x86_64 | `x86_64-unknown-linux-gnu` |
| Linux aarch64 | `aarch64-unknown-linux-gnu` |
| macOS Intel | `x86_64-apple-darwin` |
| macOS Apple Silicon | `aarch64-apple-darwin` |
| Windows x86_64 | `x86_64-pc-windows-msvc` (`.zip`) |

Archives are named `mallops-<tag>-<TARGET>.tar.gz` and contain the `mallops` binary, `LICENSE` and `README.md`.

```bash
TAG=v{{ mallops.version }}
TARGET=x86_64-unknown-linux-gnu
BASE="https://github.com/bighands2304/mallops/releases/download/${TAG}"

curl -fsSLO "${BASE}/mallops-${TAG}-${TARGET}.tar.gz"
curl -fsSLO "${BASE}/SHA256SUMS"
sha256sum -c --ignore-missing SHA256SUMS   # macOS: shasum -a 256 -c --ignore-missing SHA256SUMS

tar xzf "mallops-${TAG}-${TARGET}.tar.gz"
install -m 0755 "mallops-${TAG}-${TARGET}/mallops" ~/.local/bin/mallops
```

**Windows:** download the `.zip` and `SHA256SUMS`, compare `(Get-FileHash <zip> -Algorithm SHA256).Hash.ToLower()`
with the matching line, unpack with `Expand-Archive` and add the folder to `PATH`.

## With Cargo

Requires Rust 1.91 or later <!-- md:changed 0.2.0 --> ([rustup](https://rustup.rs)).

```bash
cargo install mallops-cli --locked                    # from crates.io
cargo install --path crates/mallops-cli --locked      # from a checkout
```

## Check it works

```bash
mallops --version
mallops blocks list   # every built-in block with its version, stage and ports
```

Next: [Getting started](getting-started.md).
