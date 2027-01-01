"""End-to-end tests comparing the build and inference phases of prep.py."""

from __future__ import annotations

import csv
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Optional

import pyarrow as pa
import pyarrow.parquet as pq

EXAMPLE_DIR = Path(__file__).resolve().parent
SCRIPT = EXAMPLE_DIR / "prep.py"
DATA_CSV = EXAMPLE_DIR / "data" / "readings.csv"
BATCH_SIZE = 5
EXPECTED_READY_HOUR = 2


def _load_csv_rows() -> list[dict[str, Any]]:
    with DATA_CSV.open(encoding="utf-8", newline="") as f:
        return [
            {
                "machine": r["machine"],
                "kind": r["kind"],
                "hour": int(r["hour"]),
                "temp": float(r["temp"]),
                "wear": float(r["wear"]),
            }
            for r in csv.DictReader(f)
        ]


def _write_build_workdir(workdir: Path, rows: list[dict[str, Any]]) -> None:
    inp_dir = workdir / "inputs" / "data"
    inp_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), inp_dir / "data.parquet")

    inputs_doc = {
        "protocol_version": 1,
        "inputs": {
            "data": {
                "id": "0" * 64,
                "path": "inputs/data",
                "manifest": {
                    "schema_version": 1,
                    "kind": "dataset",
                    "format": "parquet",
                    "metadata": {},
                    "parents": [],
                },
            }
        },
    }
    config_doc = {
        "protocol_version": 1,
        "phase": "build",
        "flavor": None,
        "params": {"test_fraction": 0.25},
        "run_id": "test-run",
    }
    (workdir / "inputs.json").write_text(json.dumps(inputs_doc), encoding="utf-8")
    (workdir / "config.json").write_text(json.dumps(config_doc), encoding="utf-8")


def _run_build_process(workdir: Path) -> list[dict[str, Any]]:
    proc = subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=workdir,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        msg = f"build failed ({proc.returncode}):\n{proc.stderr}"
        raise AssertionError(msg)

    outputs = json.loads((workdir / "outputs.json").read_text(encoding="utf-8"))
    if outputs["status"] != "produced":
        msg = f"unexpected status: {outputs}"
        raise AssertionError(msg)

    train = pq.read_table(workdir / outputs["outputs"]["train"]["path"]).to_pylist()
    test = pq.read_table(workdir / outputs["outputs"]["test"]["path"]).to_pylist()
    return [{k: v for k, v in row.items() if k != "wear"} for row in [*train, *test]]


def _run_inference_batches(
    workdir: Path,
    batches: list[list[dict[str, Any]]],
) -> list[list[Optional[dict[str, Any]]]]:
    config_doc = {
        "protocol_version": 1,
        "phase": "inference",
        "flavor": None,
        "params": {"test_fraction": 0.25},
        "run_id": None,
    }
    (workdir / "config.json").write_text(json.dumps(config_doc), encoding="utf-8")

    with subprocess.Popen(
        [sys.executable, str(SCRIPT)],
        cwd=workdir,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
    ) as proc:
        assert proc.stdin is not None
        assert proc.stdout is not None
        assert proc.stderr is not None

        try:
            ready_line = proc.stdout.readline()
            ready = json.loads(ready_line)
            if ready != {"v": 1, "type": "ready"}:
                msg = f"unexpected ready message: {ready!r}"
                raise AssertionError(msg)

            answers: list[list[Optional[dict[str, Any]]]] = []
            for req_id, batch in enumerate(batches, start=1):
                req = {"id": req_id, "type": "predict_batch", "inputs": batch}
                proc.stdin.write(json.dumps(req) + "\n")
                proc.stdin.flush()
                resp = json.loads(proc.stdout.readline())
                if not resp.get("ok") or resp.get("id") != req_id:
                    msg = f"request {req_id} failed: {resp!r}"
                    raise AssertionError(msg)
                answers.append(resp["outputs"])
            proc.stdin.close()
            stderr = proc.stderr.read()
            code = proc.wait(timeout=10)
            if code != 0:
                msg = f"inference exited with {code}:\n{stderr}"
                raise AssertionError(msg)
            return answers
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


def _strip_target(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{k: v for k, v in r.items() if k != "wear"} for r in rows]


class TestPrepPhases(unittest.TestCase):
    """Checks that build and inference produce identical features and respect state rules."""

    def _assert_rows_equal(
        self,
        expected: list[dict[str, Any]],
        actual: list[dict[str, Any]],
    ) -> None:
        self.assertEqual(len(expected), len(actual))
        for exp, act in zip(expected, actual):
            self.assertEqual(exp["kind_code"], act["kind_code"])
            self.assertAlmostEqual(exp["temp"], act["temp"], places=9)
            self.assertAlmostEqual(exp["temp_mean_3"], act["temp_mean_3"], places=9)

    def test_row_by_row_and_batched_match_build_parquet(self) -> None:
        """Inference matches build Parquet outputs both row by row and in batches."""
        rows = _load_csv_rows()
        rows.sort(key=lambda r: (r["hour"], r["machine"]))
        live_rows = _strip_target(rows)

        with tempfile.TemporaryDirectory() as tmp:
            workdir = Path(tmp)
            _write_build_workdir(workdir, rows)
            expected = _run_build_process(workdir)

            # Row by row
            single_batches = [[r] for r in live_rows]
            single_out = [
                ans
                for batch in _run_inference_batches(workdir, single_batches)
                for ans in batch
                if ans is not None
            ]
            self._assert_rows_equal(expected, single_out)

            # In batches
            chunked = [live_rows[i : i + BATCH_SIZE] for i in range(0, len(live_rows), BATCH_SIZE)]
            batch_out = [
                ans
                for batch in _run_inference_batches(workdir, chunked)
                for ans in batch
                if ans is not None
            ]
            self._assert_rows_equal(expected, batch_out)

    def test_duplicates_and_late_row(self) -> None:
        """A duplicate repeats its answer; a late row is not counted twice."""
        rows = _load_csv_rows()
        m1 = _strip_target([r for r in rows if r["machine"] == "m1"])
        m1.sort(key=lambda r: r["hour"])

        with tempfile.TemporaryDirectory() as tmp:
            workdir = Path(tmp)
            _write_build_workdir(workdir, rows)
            _run_build_process(workdir)

            # Duplicate: hour 0, 1, 2, 2 (dup), 3
            dup_seq = [[m1[0]], [m1[1]], [m1[2]], [m1[2]], [m1[3]]]
            dup_out = [b[0] for b in _run_inference_batches(workdir, dup_seq)]
            self.assertIsNone(dup_out[0])
            self.assertIsNone(dup_out[1])
            self.assertIsNotNone(dup_out[2])
            self.assertEqual(dup_out[2], dup_out[3])
            expected_h3 = (m1[1]["temp"] + m1[2]["temp"] + m1[3]["temp"]) / 3.0
            assert dup_out[4] is not None
            self.assertAlmostEqual(dup_out[4]["temp_mean_3"], expected_h3, places=9)

            # Late row: hour 0, 1, 3, 2 (late), 2 (late dup), 4
            late_seq = [[m1[0]], [m1[1]], [m1[3]], [m1[2]], [m1[2]], [m1[4]]]
            late_out = [b[0] for b in _run_inference_batches(workdir, late_seq)]
            self.assertIsNone(late_out[0])
            self.assertIsNone(late_out[1])
            # At hour 3, readings are {0, 1, 3} -> ready
            assert late_out[2] is not None
            expected_h3_before_late = (m1[0]["temp"] + m1[1]["temp"] + m1[3]["temp"]) / 3.0
            self.assertAlmostEqual(late_out[2]["temp_mean_3"], expected_h3_before_late, places=9)
            # Late hour 2 sees {0, 1, 2} and its duplicate gets the exact same answer
            assert late_out[3] is not None
            self.assertEqual(late_out[3], late_out[4])
            expected_h2 = (m1[0]["temp"] + m1[1]["temp"] + m1[EXPECTED_READY_HOUR]["temp"]) / 3.0
            self.assertAlmostEqual(late_out[3]["temp_mean_3"], expected_h2, places=9)
            # Hour 4 sees {2, 3, 4} (hour 2 counted once, not twice)
            assert late_out[5] is not None
            expected_h4 = (m1[2]["temp"] + m1[3]["temp"] + m1[4]["temp"]) / 3.0
            self.assertAlmostEqual(late_out[5]["temp_mean_3"], expected_h4, places=9)

    def test_state_unchanged_when_only_test_rows_change(self) -> None:
        """Changing only test rows leaves state/ byte-for-byte identical."""
        rows = _load_csv_rows()
        hours = sorted({r["hour"] for r in rows})
        cutoff = hours[int(len(hours) * 0.75)]
        modified = [
            {**r, "kind": "compressor", "temp": r["temp"] + 50.0}
            if r["hour"] >= cutoff
            else dict(r)
            for r in rows
        ]

        with tempfile.TemporaryDirectory() as tmp1, tempfile.TemporaryDirectory() as tmp2:
            w1, w2 = Path(tmp1), Path(tmp2)
            _write_build_workdir(w1, rows)
            _run_build_process(w1)

            _write_build_workdir(w2, modified)
            _run_build_process(w2)

            state1 = {
                p.relative_to(w1 / "state").as_posix(): p.read_bytes()
                for p in sorted((w1 / "state").rglob("*"))
                if p.is_file()
            }
            state2 = {
                p.relative_to(w2 / "state").as_posix(): p.read_bytes()
                for p in sorted((w2 / "state").rglob("*"))
                if p.is_file()
            }
            self.assertTrue(state1)
            self.assertEqual(state1, state2)


if __name__ == "__main__":
    unittest.main()
