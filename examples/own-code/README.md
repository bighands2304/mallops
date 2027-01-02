# Own-code example

A two-phase `std/external` preprocessing block (`prep.py`) shared between `build` and `inference`,
trained with `std/train.smartcore` and evaluated with `std/evaluate.regression`.
Walkthrough: [Python SDK guide](../../docs/guides/python-sdk.md).

```sh
pip install mallops-py pyarrow
python3 -m unittest examples/own-code/test_prep.py
mallops run -f examples/own-code/mallops.yaml
mallops serve -f examples/own-code/mallops.yaml --trust-unsafe-flavors
```

Send raw hourly readings to `/predict` (the first two readings per machine return `null` while the
3-hour window fills):

```sh
curl -s http://127.0.0.1:8080/predict -H 'Content-Type: application/json' -d '[
  {"machine":"m1","kind":"pump","hour":0,"temp":65.56},
  {"machine":"m1","kind":"pump","hour":1,"temp":65.68},
  {"machine":"m1","kind":"pump","hour":2,"temp":65.8}
]'
# [null,null,{"prediction":47.41...}]
```

`python3` in `PATH` must be the interpreter where `mallops-py` and `pyarrow` are installed (for
example an active virtual environment).

`mallops run` packs `prep.py` and what it learned in `state/` into `inference.package`, and
`mallops serve --trust-unsafe-flavors` runs it live. Running it in `std/predict.batch` is not
available yet.
