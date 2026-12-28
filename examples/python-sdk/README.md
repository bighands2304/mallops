# Python SDK example

Two `std/external` blocks written with the `mallops` Python SDK (standard library only).
Walkthrough: [Python SDK guide](../../docs/guides/python-sdk.md).

```sh
pip install mallops
mallops run -f examples/python-sdk/mallops.yaml
```

Or, from a checkout without installing:

```sh
export PYTHONPATH="$(git rev-parse --show-toplevel)/python/src"
mallops run -f examples/python-sdk/mallops.yaml
```
