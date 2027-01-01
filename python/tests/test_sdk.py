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


class RunTests(unittest.TestCase):
    def make_workdir(self, script, config, inputs=None, state_files=None):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        wd = Path(tmp.name)
        (wd / "step.py").write_text(script, encoding="utf-8")
        (wd / "config.json").write_text(json.dumps(config), encoding="utf-8")
        if inputs is not None:
            (wd / "inputs.json").write_text(
                json.dumps({"protocol_version": 1, "inputs": inputs}), encoding="utf-8"
            )
        if state_files:
            (wd / "state").mkdir()
            for name, content in state_files.items():
                (wd / "state" / name).write_text(content, encoding="utf-8")
        return wd

    def env(self):
        return {**os.environ, "PYTHONPATH": SRC}

    def start_inference(self, wd):
        proc = subprocess.Popen(
            [sys.executable, "step.py"],
            cwd=wd,
            env=self.env(),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
        )
        self.addCleanup(self._close_proc, proc)
        return proc

    @staticmethod
    def _close_proc(proc):
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                stream.close()

    def send_req(self, proc, req):
        assert proc.stdin is not None and proc.stdout is not None
        proc.stdin.write(json.dumps(req) + "\n")
        proc.stdin.flush()
        line = proc.stdout.readline()
        self.assertTrue(line, "worker closed stdout unexpectedly")
        return json.loads(line)

    def test_context_constructor_backwards_compatible(self):
        ctx1 = mx.Context({"k": 1}, None, "r1")
        self.assertEqual(ctx1.inputs, {})
        self.assertEqual(ctx1.input_columns, {})
        inp = mx.Input("i", Path("in"), {})
        ctx2 = mx.Context({}, "f", "r1", {"a": inp})
        self.assertEqual(ctx2.inputs, {"a": inp})
        self.assertEqual(ctx2.input_columns, {})

    def test_build_phase_writes_outputs_and_state(self):
        script = (
            "import json\n"
            "import mallops.external as m\n"
            "def build(ctx):\n"
            "    (ctx.state / 'learned.json').write_text(json.dumps({'offset': ctx.params['n']}))\n"
            "    d = ctx.out('data')\n"
            "    (d / 'a.txt').write_text('ok')\n"
            "    return {'data': m.Output(d, kind='dataset', format='csv')}\n"
            "if __name__ == '__main__':\n"
            "    m.run(build=build)\n"
        )
        for phase_cfg in ({}, {"phase": "build"}):
            with self.subTest(phase_cfg=phase_cfg):
                cfg = {
                    "protocol_version": 1,
                    "flavor": None,
                    "params": {"n": 7},
                    "run_id": "r1",
                    **phase_cfg,
                }
                wd = self.make_workdir(script, cfg, inputs={})
                proc = subprocess.run(
                    [sys.executable, "step.py"],
                    check=False,
                    cwd=wd,
                    env=self.env(),
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(proc.returncode, 0, proc.stderr)
                out = json.loads((wd / "outputs.json").read_text(encoding="utf-8"))
                self.assertEqual(out["status"], "produced")
                self.assertEqual(out["outputs"]["data"]["path"], "out/data")
                learned = json.loads((wd / "state" / "learned.json").read_text(encoding="utf-8"))
                self.assertEqual(learned, {"offset": 7})

    def test_missing_phase_handler_fails(self):
        cases = [
            ("m.run(build=lambda ctx: {})", "inference"),
            ("m.run(inference=lambda ctx: (lambda rows: rows))", "build"),
            ("m.run(build=lambda ctx: {}, inference=lambda ctx: (lambda rows: rows))", "other"),
        ]
        for call, phase in cases:
            with self.subTest(phase=phase):
                script = f"import mallops.external as m\nif __name__ == '__main__':\n    {call}\n"
                cfg = {
                    "protocol_version": 1,
                    "phase": phase,
                    "flavor": None,
                    "params": {},
                    "run_id": None,
                }
                wd = self.make_workdir(script, cfg, inputs={})
                proc = subprocess.run(
                    [sys.executable, "step.py"],
                    check=False,
                    cwd=wd,
                    env=self.env(),
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn(phase, proc.stderr)

    def test_inference_protocol_end_to_end(self):
        script = (
            "import json, math, os\n"
            "from datetime import date, datetime, timedelta, timezone\n"
            "import mallops.external as m\n"
            "def inference(ctx):\n"
            "    assert ctx.run_id is None\n"
            "    assert ctx.inputs == {}\n"
            "    assert ctx.input_columns == {'data': [{'name': 'x', 'type': 'int64'}]}\n"
            "    offset = json.loads((ctx.state / 'learned.json').read_text())['offset']\n"
            "    print('init-print')\n"
            "    os.system('echo init-subproc')\n"
            "    def predict(rows):\n"
            "        mode = rows[0].get('mode') if rows else None\n"
            "        if mode == 'none':\n"
            "            return [None if r.get('skip') else {'y': r['x'] + offset} for r in rows]\n"
            "        if mode == 'reject':\n"
            "            raise m.Reject(1, 'negative value')\n"
            "        if mode == 'reject_oob':\n"
            "            raise m.Reject(5, 'out of range')\n"
            "        if mode == 'boom':\n"
            "            raise ValueError('secret_input_42')\n"
            "        if mode == 'print':\n"
            "            print('req-print')\n"
            "            os.system('echo req-subproc')\n"
            "            return [{'y': r['x'], 'label': 'caf\\u00e9'} for r in rows]\n"
            "        if mode == 'wrong_len':\n"
            "            return [{'y': 1}, {'y': 2}]\n"
            "        if mode == 'bad_elem':\n"
            "            return ['not-a-dict']\n"
            "        if mode == 'types':\n"
            "            return [{\n"
            "                'd': date(2026, 5, 1),\n"
            "                'dt_naive': datetime(2026, 5, 1, 12, 30, 0),\n"
            "                'dt_utc': datetime(2026, 5, 1, 12, 30, 0, tzinfo=timezone.utc),\n"
            "                'dt_off': datetime(\n"
            "                    2026, 5, 1, 12, 30, 0, tzinfo=timezone(timedelta(hours=2))\n"
            "                ),\n"
            "                'nan': float('nan'),\n"
            "                'inf': float('inf'),\n"
            "                'ninf': float('-inf'),\n"
            "                'nested': [float('nan'), date(2026, 1, 2)],\n"
            "            }]\n"
            "        if mode == 'non_json':\n"
            "            return [{'bad': object()}]\n"
            "        return [{'y': r['x'] + offset} for r in rows]\n"
            "    return predict\n"
            "if __name__ == '__main__':\n"
            "    m.run(inference=inference)\n"
        )
        cfg = {
            "protocol_version": 1,
            "phase": "inference",
            "flavor": None,
            "params": {},
            "input_columns": {"data": [{"name": "x", "type": "int64"}]},
            "run_id": None,
        }
        wd = self.make_workdir(
            script, cfg, state_files={"learned.json": json.dumps({"offset": 10})}
        )
        proc = self.start_inference(wd)
        assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None

        # Ready line
        ready = json.loads(proc.stdout.readline())
        self.assertEqual(ready, {"v": 1, "type": "ready"})

        # One row + unknown extra request field ignored
        reply = self.send_req(
            proc,
            {"id": 1, "type": "predict_batch", "inputs": [{"x": 3}], "extra_field": True},
        )
        self.assertEqual(reply, {"id": 1, "ok": True, "outputs": [{"y": 13}]})

        # Batch
        reply = self.send_req(
            proc,
            {"id": 2, "type": "predict_batch", "inputs": [{"x": 1}, {"x": 2}, {"x": 5}]},
        )
        self.assertEqual(reply, {"id": 2, "ok": True, "outputs": [{"y": 11}, {"y": 12}, {"y": 15}]})

        # None (not ready)
        reply = self.send_req(
            proc,
            {
                "id": 3,
                "type": "predict_batch",
                "inputs": [{"mode": "none", "x": 1, "skip": True}, {"x": 2, "skip": False}],
            },
        )
        self.assertEqual(reply, {"id": 3, "ok": True, "outputs": [None, {"y": 12}]})

        # Reject
        reply = self.send_req(
            proc,
            {
                "id": 4,
                "type": "predict_batch",
                "inputs": [{"mode": "reject", "x": 1}, {"x": -1}],
            },
        )
        self.assertEqual(
            reply,
            {"id": 4, "ok": False, "reject": {"index": 1, "message": "negative value"}},
        )

        # Reject out of range becomes error, process continues
        reply = self.send_req(
            proc,
            {"id": 5, "type": "predict_batch", "inputs": [{"mode": "reject_oob", "x": 1}]},
        )
        self.assertEqual(reply, {"id": 5, "ok": False, "error": "ValueError"})

        # Exception: only type in reply, never the message; followed by a good request
        reply = self.send_req(
            proc,
            {"id": 6, "type": "predict_batch", "inputs": [{"mode": "boom"}]},
        )
        self.assertEqual(reply, {"id": 6, "ok": False, "error": "ValueError"})
        reply = self.send_req(
            proc,
            {"id": 7, "type": "predict_batch", "inputs": [{"x": 4}]},
        )
        self.assertEqual(reply, {"id": 7, "ok": True, "outputs": [{"y": 14}]})

        # print() and os.system("echo ...") do not corrupt protocol
        reply = self.send_req(
            proc,
            {"id": 8, "type": "predict_batch", "inputs": [{"mode": "print", "x": 9}]},
        )
        self.assertEqual(reply, {"id": 8, "ok": True, "outputs": [{"y": 9, "label": "caf\u00e9"}]})

        # Wrong number of answers
        reply = self.send_req(
            proc,
            {"id": 9, "type": "predict_batch", "inputs": [{"mode": "wrong_len"}]},
        )
        self.assertEqual(reply, {"id": 9, "ok": False, "error": "ValueError"})

        # Output element that is neither dict nor None
        reply = self.send_req(
            proc,
            {"id": 10, "type": "predict_batch", "inputs": [{"mode": "bad_elem"}]},
        )
        self.assertEqual(reply, {"id": 10, "ok": False, "error": "TypeError"})

        # Dates, datetimes, NaN, infinities
        reply = self.send_req(
            proc,
            {"id": 11, "type": "predict_batch", "inputs": [{"mode": "types"}]},
        )
        self.assertEqual(
            reply,
            {
                "id": 11,
                "ok": True,
                "outputs": [
                    {
                        "d": "2026-05-01",
                        "dt_naive": "2026-05-01T12:30:00Z",
                        "dt_utc": "2026-05-01T12:30:00Z",
                        "dt_off": "2026-05-01T12:30:00+02:00",
                        "nan": None,
                        "inf": None,
                        "ninf": None,
                        "nested": [None, "2026-01-02"],
                    }
                ],
            },
        )

        # Non-JSON value
        reply = self.send_req(
            proc,
            {"id": 12, "type": "predict_batch", "inputs": [{"mode": "non_json"}]},
        )
        self.assertEqual(reply, {"id": 12, "ok": False, "error": "TypeError"})

        # Unknown request type
        reply = self.send_req(proc, {"id": 13, "type": "predict", "input": {"x": 1}})
        self.assertEqual(reply, {"id": 13, "ok": False, "error": "ValueError"})

        # End of stdin -> exit 0
        proc.stdin.close()
        stderr = proc.stderr.read()
        self.assertEqual(proc.wait(timeout=5), 0, stderr)
        self.assertIn("secret_input_42", stderr)
        self.assertIn("init-print", stderr)
        self.assertIn("init-subproc", stderr)
        self.assertIn("req-print", stderr)
        self.assertIn("req-subproc", stderr)


if __name__ == "__main__":
    unittest.main()
