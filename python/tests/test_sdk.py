"""Tests for the mallops SDK (stdlib unittest; pyarrow tests skipped when missing)."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import mallops  # noqa: E402

try:
    import pyarrow as pa
except ImportError:
    pa = None

SRC = str(Path(__file__).resolve().parents[1] / "src")

SCRIPT = """
import mallops as m

@m.block
def main(ctx):
    {body}

if __name__ == "__main__":
    main()
"""


def run_block(body, version=1, inputs=None, params=None):
    """Runs a block script in a fresh workdir; returns (process, workdir path)."""
    tmp = tempfile.TemporaryDirectory()
    wd = Path(tmp.name)
    (wd / "inputs.json").write_text(
        json.dumps({"protocol_version": version, "inputs": inputs or {}})
    )
    (wd / "config.json").write_text(
        json.dumps(
            {
                "protocol_version": version,
                "flavor": "f",
                "params": params or {},
                "run_id": "r1",
            }
        )
    )
    (wd / "block.py").write_text(SCRIPT.format(body=body))
    proc = subprocess.run(
        [sys.executable, "block.py"],
        cwd=wd,
        env={"PYTHONPATH": SRC},
        capture_output=True,
        text=True,
    )
    return proc, wd, tmp


class BlockTests(unittest.TestCase):
    def test_produced_omits_none_keys(self):
        body = (
            "d = ctx.out('model'); (d / 'm.pkl').write_bytes(b'x'); "
            "return {'model': m.Output(d, kind='model', format='pickle', "
            "metadata=None, flavor=ctx.flavor)}"
        )
        proc, wd, tmp = run_block(body)
        with tmp:
            self.assertEqual(proc.returncode, 0, proc.stderr)
            doc = json.loads((wd / "outputs.json").read_text())
            self.assertEqual(
                doc,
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

    def test_context_and_inputs(self):
        inputs = {"d": {"id": "abc", "path": "inputs/d", "manifest": {"kind": "dataset"}}}
        body = (
            "assert ctx.params == {'k': 1} and ctx.run_id == 'r1'; "
            "i = ctx.inputs['d']; assert i.id == 'abc' and i.manifest['kind'] == 'dataset'; "
            "assert i.path.as_posix() == 'inputs/d'"
        )
        proc, wd, tmp = run_block(body, inputs=inputs, params={"k": 1})
        with tmp:
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(json.loads((wd / "outputs.json").read_text())["outputs"], {})

    def test_skip(self):
        proc, wd, tmp = run_block("raise m.Skip('no data')")
        with tmp:
            self.assertEqual(proc.returncode, 0, proc.stderr)
            doc = json.loads((wd / "outputs.json").read_text())
            self.assertEqual(doc["status"], "skipped")
            self.assertEqual(doc["skip_reason"], "no data")

    def test_exception_exits_1_without_outputs(self):
        proc, wd, tmp = run_block("raise ValueError('boom')")
        with tmp:
            self.assertEqual(proc.returncode, 1)
            self.assertIn("boom", proc.stderr)
            self.assertFalse((wd / "outputs.json").exists())

    def test_wrong_protocol_version_fails(self):
        proc, wd, tmp = run_block("return {}", version=2)
        with tmp:
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("protocol_version", proc.stderr)
            self.assertFalse((wd / "outputs.json").exists())


class TableTests(unittest.TestCase):
    @unittest.skipUnless(pa, "pyarrow not installed")
    def test_write_then_read_table(self):
        table = pa.table({"a": [1, 2, 3]})
        with tempfile.TemporaryDirectory() as tmp:
            out = mallops.write_table(table, Path(tmp) / "data", kind="features")
            self.assertEqual((out.kind, out.format), ("features", "parquet"))
            self.assertTrue((Path(tmp) / "data" / "data.parquet").is_file())
            inp = mallops.Input("id", Path(tmp) / "data", {})
            self.assertEqual(mallops.read_table(inp), table)

    @unittest.skipIf(pa, "pyarrow installed")
    def test_missing_pyarrow_is_clear(self):
        with self.assertRaisesRegex(ImportError, "pip install pyarrow"):
            mallops.read_table(mallops.Input("i", Path("."), {}))


if __name__ == "__main__":
    unittest.main()
