# Own-code example

A two-phase `std/external` preprocessing block (`prep.py`) shared between `build` and `inference`,
trained with `std/train.smartcore` and evaluated with `std/evaluate.regression`.
Walkthrough: [Python SDK guide](../../docs/guides/python-sdk.md).

```sh
pip install mallops-py pyarrow
python3 -m unittest examples/own-code/test_prep.py
mallops run -f examples/own-code/mallops.yaml
```

`python3` in `PATH` must be the interpreter where `mallops-py` and `pyarrow` are installed (for
example an active virtual environment).

`mallops run` packs `prep.py` and what it learned in `state/` into `inference.package`. Running the
script inside `mallops serve` and `std/predict.batch` is not available yet.
