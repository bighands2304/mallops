# Python SDK example

Two `std/external` blocks written with the `mallops` Python SDK (standard library only).
Walkthrough: [Python SDK guide](../../docs/guides/python-sdk.md).

```sh
pip install mallops-py
mallops run -f examples/python-sdk/mallops.yaml
```

`python3` in `PATH` must be the interpreter where `mallops-py` is installed (e.g. an active venv).

Or, from a checkout without installing:

```sh
export PYTHONPATH="$(git rev-parse --show-toplevel)/python/src"
mallops run -f examples/python-sdk/mallops.yaml
```
