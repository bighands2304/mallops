# Python SDK example

Two `std/external` blocks written with the `mallops` Python SDK (standard library only):
`make` emits a CSV dataset, `stats` reads it and emits a `metrics` artifact.

```sh
export PYTHONPATH="$(git rev-parse --show-toplevel)/python/src"   # or: pip install -e python
mallops run -f examples/python-sdk/mallops.yaml
```

`env: [PYTHONPATH]` forwards the variable through the cleared child environment. The cache does not
see the SDK or other dependencies: only the scripts in `watch_files` and `params`.
