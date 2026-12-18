"""Tests for the mallops SDK (stdlib unittest; Parquet tests skipped without pyarrow)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SRC = str(Path(__file__).resolve().parents[1] / "src")
sys.path.insert(0, SRC)

import mallops.external as mx  # noqa: E402

try:
    import pyarrow as pa
except ImportError:
    pa = None

SCRIPT = """
import mallops.external as m

@m.block
def main(ctx):
    {body}

if __name__ == "__main__":
    main()
"""


class BlockTests(unittest.TestCase):
    def run_block(self, body, inputs_version=1, config_version=1, inputs=None, params=None):
        """Runs a block script in a fresh workdir; returns (process, workdir path)."""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        wd = Path(tmp.name)
        files = {
            "inputs.json": json.dumps({"protocol_version": inputs_version, "inputs": inputs or {}}),
            "config.json": json.dumps(
                {
                    "protocol_version": config_version,
                    "flavor": "f",
                    "params": params or {},
                    "run_id": "r1",
                }
            ),
            "block.py": SCRIPT.format(body=body),
        }
        for name, text in files.items():
            (wd / name).write_text(text, encoding="utf-8")
        env = {**os.environ, "PYTHONPATH": SRC}
        proc = subprocess.run(
            [sys.executable, "block.py"],
            check=False,
            cwd=wd,
            env=env,
            capture_output=True,
            text=True,
        )
        return proc, wd

    def outputs(self, wd):
        return json.loads((wd / "outputs.json").read_text(encoding="utf-8"))

    def test_produced_omits_none_keys(self):
        body = (
            "d = ctx.out('model'); (d / 'm.pkl').write_bytes(b'x'); "
            "return {'model': m.Output(d, kind='model', format='pickle', "
            "metadata=None, flavor=ctx.flavor)}"
        )
        proc, wd = self.run_block(body)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            self.outputs(wd),
            {
                "protocol_version": 1,
                "status": "produced",
                "outputs": {
                    "model": {
                        "path": "out/model",
                        "kind": "model",
                        "format": "pickle",
                        "flavor": "f",
                    }
                },
            },
        )

    def test_metadata_and_io_schema_are_written(self):
        body = (
            "return {'d': m.Output(ctx.out('d'), kind='dataset', format='csv', "
            "io_schema={'a': 1}, metadata={'n': 2})}"
        )
        proc, wd = self.run_block(body)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        entry = self.outputs(wd)["outputs"]["d"]
        self.assertEqual((entry["io_schema"], entry["metadata"]), ({"a": 1}, {"n": 2}))

    def test_output_absolute_path_is_made_relative(self):
        body = (
            "from pathlib import Path; "
            "d = (Path.cwd() / ctx.out('model')).resolve(); "
            "return {'model': m.Output(d, kind='model', format='pickle'), "
            "'str_out': m.Output(str(Path.cwd() / 'out' / 's'), kind='dataset', format='csv')}"
        )
        proc, wd = self.run_block(body)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        outputs = self.outputs(wd)["outputs"]
        self.assertEqual(outputs["model"]["path"], "out/model")
        self.assertEqual(outputs["str_out"]["path"], "out/s")

        outside = (
            "from pathlib import Path; "
            "return {'x': m.Output(Path.cwd().parent / 'outside', kind='dataset', format='csv')}"
        )
        proc, wd = self.run_block(outside)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("ValueError", proc.stderr)
        self.assertFalse((wd / "outputs.json").exists())

    def test_context_and_inputs(self):
        inputs = {"d": {"id": "abc", "path": "inputs/d", "manifest": {"kind": "dataset"}}}
        body = (
            "assert ctx.params == {'k': 1} and ctx.run_id == 'r1'; "
            "i = ctx.inputs['d']; assert i.id == 'abc' and i.manifest['kind'] == 'dataset'; "
            "assert i.path.as_posix() == 'inputs/d'"
        )
        proc, wd = self.run_block(body, inputs=inputs, params={"k": 1})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(self.outputs(wd)["outputs"], {})

    def test_skip(self):
        proc, wd = self.run_block("raise m.Skip('no data')")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        doc = self.outputs(wd)
        self.assertEqual((doc["status"], doc["skip_reason"]), ("skipped", "no data"))

    def test_skip_without_reason_omits_key(self):
        proc, wd = self.run_block("raise m.Skip()")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertNotIn("skip_reason", self.outputs(wd))

    def test_exception_exits_1_without_outputs(self):
        proc, wd = self.run_block("raise ValueError('boom')")
        self.assertEqual(proc.returncode, 1)
        self.assertIn("boom", proc.stderr)
        self.assertFalse((wd / "outputs.json").exists())

    def test_wrong_protocol_version_fails(self):
        for kwargs in ({"inputs_version": 2}, {"config_version": 2}, {"config_version": True}):
            with self.subTest(**kwargs):
                proc, wd = self.run_block("return {}", **kwargs)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("protocol_version", proc.stderr)
                self.assertFalse((wd / "outputs.json").exists())


class TableTests(unittest.TestCase):
    @unittest.skipUnless(pa, "pyarrow not installed")
    def test_write_then_read_table(self):
        assert pa is not None
        table = pa.table({"a": [1, 2, 3]})
        with tempfile.TemporaryDirectory() as tmp:
            out = mx.write_table(table, Path(tmp) / "data", kind="features")
            self.assertEqual((out.kind, out.format), ("features", "parquet"))
            self.assertTrue((Path(tmp) / "data" / "data.parquet").is_file())
            inp = mx.Input("id", Path(tmp) / "data", {})
            self.assertEqual(mx.read_table(inp), table)

    def test_missing_pyarrow_is_clear(self):
        blocked = {"pyarrow": None, "pyarrow.parquet": None}
        with mock.patch.dict(sys.modules, blocked):
            with self.assertRaisesRegex(ImportError, "pip install pyarrow"):
                mx.read_table(mx.Input("i", Path("."), {}))
            with self.assertRaisesRegex(ImportError, "pip install pyarrow"):
                mx.write_table(None, Path("."))


if __name__ == "__main__":
    unittest.main()
