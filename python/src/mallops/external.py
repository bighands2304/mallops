"""SDK for the ``std/external`` CLI contract v1.

A block is either a function decorated with :func:`block` (build-only) or a script
calling :func:`run` with ``build`` and/or ``inference`` functions. In ``build``,
it reads ``inputs.json`` and ``config.json`` from the current directory (the
mallops workdir) and writes ``outputs.json`` only when the function returns. In
``inference``, it stays alive and answers one JSON line per ``predict_batch``
request. Standard library only; ``pyarrow`` is imported lazily by
:func:`read_table` and :func:`write_table`.

See https://bighands2304.github.io/mallops/latest/reference/external/.
"""

from __future__ import annotations

import functools
import io
import json
import math
import os
import sys
import traceback
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, Optional, TextIO, Union

PROTOCOL_VERSION = 1
"""Version of the CLI contract implemented by this module."""


class Skip(Exception):
    """Raised by a block to report ``status: skipped`` instead of outputs.

    The first argument, if any, is written as ``skip_reason``.
    """


class Reject(Exception):
    """Raised by an inference function to refuse a batch because of one row.

    Attributes:
        index: Zero-based index of the offending row in the batch.
        message: Human-readable reason, without row values.
    """

    def __init__(self, index: int, message: str) -> None:
        """Creates a row rejection error.

        Args:
            index: Zero-based index of the offending row in the batch.
            message: Human-readable reason, without row values.
        """
        super().__init__(message)
        self.index = index
        self.message = message


@dataclass
class Input:
    """A materialized input artifact.

    Attributes:
        id: Artifact id.
        path: Payload directory, relative to the workdir.
        manifest: The artifact's ``manifest.json`` as a dict.
    """

    id: str
    path: Path
    manifest: dict[str, Any]


@dataclass
class Output:
    """An output artifact declared in ``outputs.json``.

    Attributes:
        path: File or directory under the workdir, usually ``ctx.out(port)``.
        kind: Artifact kind (``dataset``, ``features``, ``model``, ``metrics``...).
        format: Payload format (``csv``, ``parquet``, ``json``, ``pickle``...).
        flavor: Model flavor; omitted when ``None``.
        io_schema: Model input/output schema; omitted when ``None``.
        metadata: Free-form metadata; omitted when ``None``.
    """

    path: Union[str, Path]
    kind: str
    format: str
    flavor: Optional[str] = None
    io_schema: Optional[Any] = None
    metadata: Optional[dict[str, Any]] = None

    def to_json(self) -> dict[str, Any]:
        """Returns the ``outputs.json`` entry for this output.

        An absolute ``path`` inside the current working directory is made relative to
        it; one outside raises :class:`ValueError`.

        Returns:
            The entry with a POSIX ``path``; keys set to ``None`` are omitted, because
            mallops rejects ``"metadata": null``.

        Raises:
            ValueError: If ``path`` is absolute and outside the current working directory.
        """
        path = Path(self.path)
        if path.is_absolute():
            path = path.relative_to(Path.cwd())
        entry = {
            "path": path.as_posix(),
            "kind": self.kind,
            "format": self.format,
            "flavor": self.flavor,
            "io_schema": self.io_schema,
            "metadata": self.metadata,
        }
        return {k: v for k, v in entry.items() if v is not None}


@dataclass
class Context:
    """Block configuration and inputs, as written by mallops.

    Attributes:
        params: ``with.params`` of the node.
        flavor: ``with.flavor`` of the node, or ``None``.
        run_id: Id of the current run, or ``None`` in ``inference``.
        inputs: Input artifacts by port name (empty in ``inference``).
        input_columns: Input column schemas by port name, as recorded in ``build``.
    """

    params: dict[str, Any]
    flavor: Optional[str]
    run_id: Optional[str]
    inputs: dict[str, Input] = field(default_factory=dict)
    input_columns: dict[str, list[dict[str, str]]] = field(default_factory=dict)
    _create_state: bool = field(default=True, init=False, repr=False, compare=False)

    @property
    def state(self) -> Path:
        """Returns the ``state`` directory carried from ``build`` to ``inference``.

        In the ``build`` phase the relative directory ``state`` is created if
        missing. In ``inference`` it is returned as-is (read-only).

        Returns:
            The relative directory ``state``.
        """
        d = Path("state")
        if self._create_state:
            d.mkdir(parents=True, exist_ok=True)
        return d

    def out(self, port: str) -> Path:
        """Creates the output directory of a port.

        Args:
            port: Output port name.

        Returns:
            The relative directory ``out/<port>``, created if missing.
        """
        d = Path("out") / port
        d.mkdir(parents=True, exist_ok=True)
        return d


def _load(name: str) -> dict[str, Any]:
    data = json.loads(Path(name).read_text(encoding="utf-8"))
    version = data.get("protocol_version")
    # `type is int`: in Python True == 1.
    if type(version) is not int or version != PROTOCOL_VERSION:
        msg = f"{name}: protocol_version must be {PROTOCOL_VERSION}, got {version!r}"
        raise RuntimeError(msg)
    return data


def _build_context(cfg: dict[str, Any]) -> Context:
    inputs = _load("inputs.json")["inputs"]
    return Context(
        params=cfg["params"],
        flavor=cfg["flavor"],
        run_id=cfg["run_id"],
        inputs={port: Input(e["id"], Path(e["path"]), e["manifest"]) for port, e in inputs.items()},
        input_columns=cfg.get("input_columns") or {},
    )


def _inference_context(cfg: dict[str, Any]) -> Context:
    ctx = Context(
        params=cfg["params"],
        flavor=cfg.get("flavor"),
        run_id=cfg.get("run_id"),
        inputs={},
        input_columns=cfg.get("input_columns") or {},
    )
    ctx._create_state = False
    return ctx


def _run_build(
    fn: Callable[[Context], Optional[Mapping[str, Output]]],
    cfg: dict[str, Any],
) -> None:
    ctx = _build_context(cfg)
    doc: dict[str, Any] = {"protocol_version": PROTOCOL_VERSION}
    try:
        outputs = fn(ctx) or {}
    except Skip as s:
        doc["status"] = "skipped"
        if s.args and s.args[0]:
            doc["skip_reason"] = str(s.args[0])
    else:
        doc["status"] = "produced"
        doc["outputs"] = {port: o.to_json() for port, o in outputs.items()}
    Path("outputs.json").write_text(json.dumps(doc, indent=2), encoding="utf-8")


def _format_datetime(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        return value.isoformat() + "Z"
    iso = value.isoformat()
    return iso[:-6] + "Z" if iso.endswith("+00:00") else iso


def _sanitize_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        result: Any = value
    elif isinstance(value, float):
        result = None if (math.isnan(value) or math.isinf(value)) else value
    elif isinstance(value, datetime):
        result = _format_datetime(value)
    elif isinstance(value, date):
        result = value.isoformat()
    elif isinstance(value, dict):
        result = _sanitize_mapping(value)
    elif isinstance(value, (list, tuple)):
        result = [_sanitize_value(v) for v in value]
    else:
        msg = f"value of type {type(value).__name__} is not JSON serializable"
        raise TypeError(msg)
    return result


def _sanitize_mapping(mapping: dict[Any, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in mapping.items():
        if not isinstance(k, str):
            msg = f"object keys must be str, got {type(k).__name__}"
            raise TypeError(msg)
        out[k] = _sanitize_value(v)
    return out


def _sanitize_outputs(raw_outputs: Any, expected: int) -> list[Optional[dict[str, Any]]]:
    if not isinstance(raw_outputs, (list, tuple)):
        msg = f"inference function must return a list, got {type(raw_outputs).__name__}"
        raise TypeError(msg)
    if len(raw_outputs) != expected:
        msg = f"expected {expected} outputs, got {len(raw_outputs)}"
        raise ValueError(msg)
    result: list[Optional[dict[str, Any]]] = []
    for i, row in enumerate(raw_outputs):
        if row is None:
            result.append(None)
        elif isinstance(row, dict):
            result.append(_sanitize_mapping(row))
        else:
            msg = f"output {i} must be a dict or None, got {type(row).__name__}"
            raise TypeError(msg)
    return result


def _send(stream: TextIO, msg: dict[str, Any]) -> None:
    stream.write(json.dumps(msg, allow_nan=False) + "\n")
    stream.flush()


def _handle_request(
    line: str,
    predict: Callable[[list[dict[str, Any]]], Sequence[Optional[dict[str, Any]]]],
) -> dict[str, Any]:
    rid: Any = None
    try:
        req = json.loads(line)
        if not isinstance(req, dict):
            msg = f"request must be a JSON object, got {type(req).__name__}"
            raise TypeError(msg)
        rid = req.get("id")
        req_type = req.get("type")
        if req_type != "predict_batch":
            msg = f"unknown request type {req_type!r}"
            raise ValueError(msg)
        inputs = req.get("inputs")
        if not isinstance(inputs, list):
            msg = f"inputs must be a list, got {type(inputs).__name__}"
            raise TypeError(msg)
        try:
            raw_outputs = predict(inputs)
        except Reject as exc:
            if type(exc.index) is not int or not (0 <= exc.index < len(inputs)):
                msg = f"reject index {exc.index!r} out of range for batch of {len(inputs)}"
                raise ValueError(msg) from exc
            return {
                "id": rid,
                "ok": False,
                "reject": {"index": exc.index, "message": str(exc.message)},
            }
        outputs = _sanitize_outputs(raw_outputs, len(inputs))
    except Exception as exc:
        traceback.print_exc(file=sys.stderr)
        sys.stderr.flush()
        return {"id": rid, "ok": False, "error": type(exc).__name__}
    else:
        return {"id": rid, "ok": True, "outputs": outputs}


def _run_inference(
    fn: Callable[[Context], Callable[[list[dict[str, Any]]], Sequence[Optional[dict[str, Any]]]]],
    cfg: dict[str, Any],
) -> None:
    sys.stdout.flush()
    sys.stderr.flush()
    proto_fd = os.dup(1)
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    if isinstance(sys.stdin, io.TextIOWrapper):
        sys.stdin.reconfigure(encoding="utf-8")
    with os.fdopen(proto_fd, "w", encoding="utf-8") as proto_out:
        predict = fn(_inference_context(cfg))
        _send(proto_out, {"v": PROTOCOL_VERSION, "type": "ready"})
        for line in sys.stdin:
            _send(proto_out, _handle_request(line, predict))


def block(fn: Callable[[Context], Optional[Mapping[str, Output]]]) -> Callable[[], None]:
    """Turns a block function into the command's entry point.

    Calling the returned function reads the contract files, runs ``fn`` and writes
    ``outputs.json``. Raising :class:`Skip` reports a skip; any other exception
    propagates (traceback on stderr, exit code 1, no ``outputs.json``).

    Args:
        fn: Function taking the :class:`Context` and returning outputs by port name.

    Returns:
        A function without arguments, to call from ``if __name__ == "__main__":``.

    Raises:
        RuntimeError: When called, if a contract file has an unsupported
            ``protocol_version``.

    Example:
        >>> @block  # doctest: +SKIP
        ... def main(ctx):
        ...     d = ctx.out("data")
        ...     return {"data": Output(d, kind="dataset", format="csv")}
    """

    @functools.wraps(fn)
    def main() -> None:
        _run_build(fn, _load("config.json"))

    return main


def run(
    build: Optional[Callable[[Context], Optional[Mapping[str, Output]]]] = None,
    inference: Optional[
        Callable[[Context], Callable[[list[dict[str, Any]]], Sequence[Optional[dict[str, Any]]]]]
    ] = None,
) -> None:
    """Runs a two-phase ``std/external`` script according to ``config.json``.

    Reads ``phase`` from ``config.json``:

    - ``"build"`` (or absent): runs ``build(ctx)`` and writes ``outputs.json``,
      identical to :func:`block`. ``ctx.state`` points to ``state/``, created if
      missing.
    - ``"inference"``: redirects stdout (including fd 1) to stderr, calls
      ``inference(ctx)`` once to obtain ``predict(rows) -> list[dict | None]``,
      writes ``{"v": 1, "type": "ready"}``, and answers one JSON line per
      ``predict_batch`` request until stdin closes.

    Args:
        build: Function for the ``build`` phase, returning outputs by port name.
        inference: Setup function for the ``inference`` phase, returning a
            callable that transforms a batch of row dicts into a list of row
            dicts or ``None`` (not ready).

    Raises:
        RuntimeError: If ``config.json`` has an unsupported ``protocol_version``
            or ``phase``, or if the required phase function was not provided.

    Example:
        >>> def build(ctx):
        ...     return {}
        >>> def inference(ctx):
        ...     return lambda rows: rows
        >>> if __name__ == "__main__":  # doctest: +SKIP
        ...     run(build=build, inference=inference)
    """
    cfg = _load("config.json")
    raw_phase = cfg.get("phase")
    phase = "build" if raw_phase is None else raw_phase
    if phase == "build":
        if build is None:
            msg = "config.json: phase is 'build' but no build function was given to run()"
            raise RuntimeError(msg)
        _run_build(build, cfg)
    elif phase == "inference":
        if inference is None:
            msg = "config.json: phase is 'inference' but no inference function was given to run()"
            raise RuntimeError(msg)
        _run_inference(inference, cfg)
    else:
        msg = f"config.json: phase must be 'build' or 'inference', got {phase!r}"
        raise RuntimeError(msg)


def read_table(inp: Input) -> Any:
    """Reads an input's Parquet payload.

    Args:
        inp: Input whose directory holds one or more Parquet files.

    Returns:
        The payload as a ``pyarrow.Table``.

    Raises:
        ImportError: If ``pyarrow`` is not installed.
    """
    return _pyarrow_parquet().read_table(inp.path)


def write_table(table: Any, directory: Union[str, Path], kind: str = "dataset") -> Output:
    """Writes a table as ``<directory>/data.parquet``.

    Args:
        table: A ``pyarrow.Table``.
        directory: Output directory, usually ``ctx.out(port)``; created if missing.
        kind: Artifact kind of the output.

    Returns:
        The matching :class:`Output`, with ``format="parquet"``.

    Raises:
        ImportError: If ``pyarrow`` is not installed.
    """
    pq = _pyarrow_parquet()
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, directory / "data.parquet")
    return Output(directory, kind=kind, format="parquet")


def _pyarrow_parquet() -> Any:
    try:
        import pyarrow.parquet as pq  # noqa: PLC0415 - lazy: pyarrow is optional
    except ImportError as e:
        msg = "mallops.external.read_table/write_table need pyarrow: pip install pyarrow"
        raise ImportError(msg) from e
    return pq
