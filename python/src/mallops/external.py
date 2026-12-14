"""SDK for the ``std/external`` CLI contract v1.

A block is a function decorated with :func:`block`. The decorated function reads
``inputs.json`` and ``config.json`` from the current directory (the mallops workdir)
and writes ``outputs.json`` only when the function returns. Standard library only;
``pyarrow`` is imported lazily by :func:`read_table` and :func:`write_table`.

See https://bighands2304.github.io/mallops/latest/reference/external/.
"""

from __future__ import annotations

import functools
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional, Union

PROTOCOL_VERSION = 1
"""Version of the CLI contract implemented by this module."""


class Skip(Exception):
    """Raised by a block to report ``status: skipped`` instead of outputs.

    The first argument, if any, is written as ``skip_reason``.

    Example:
        >>> raise Skip("empty dataset")  # doctest: +SKIP
    """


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
    manifest: Dict[str, Any]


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
    metadata: Optional[Dict[str, Any]] = None

    def to_json(self) -> Dict[str, Any]:
        """Returns the ``outputs.json`` entry for this output.

        Returns:
            The entry with a POSIX ``path``; keys set to ``None`` are omitted, because
            mallops rejects ``"metadata": null``.
        """
        entry = {
            "path": Path(self.path).as_posix(),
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
        run_id: Id of the current run.
        inputs: Input artifacts by port name.
    """

    params: Dict[str, Any]
    flavor: Optional[str]
    run_id: str
    inputs: Dict[str, Input] = field(default_factory=dict)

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


BlockFn = Callable[[Context], Optional[Mapping[str, Output]]]
"""Signature of a block function: outputs by port name, or ``None`` for none."""


def _load(name: str) -> Dict[str, Any]:
    data = json.loads(Path(name).read_text(encoding="utf-8"))
    version = data.get("protocol_version")
    # `type is int`: in Python True == 1.
    if type(version) is not int or version != PROTOCOL_VERSION:
        msg = f"{name}: protocol_version must be {PROTOCOL_VERSION}, got {version!r}"
        raise RuntimeError(msg)
    return data


def _context() -> Context:
    inputs = _load("inputs.json")["inputs"]
    cfg = _load("config.json")
    return Context(
        params=cfg["params"],
        flavor=cfg["flavor"],
        run_id=cfg["run_id"],
        inputs={port: Input(e["id"], Path(e["path"]), e["manifest"]) for port, e in inputs.items()},
    )


def block(fn: BlockFn) -> Callable[[], None]:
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
        ctx = _context()
        doc: Dict[str, Any] = {"protocol_version": PROTOCOL_VERSION}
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

    return main


def read_table(inp: Input) -> Any:  # noqa: ANN401 - pyarrow.Table, optional dependency
    """Reads an input's Parquet payload.

    Args:
        inp: Input whose directory holds one or more Parquet files.

    Returns:
        The payload as a ``pyarrow.Table``.

    Raises:
        ImportError: If ``pyarrow`` is not installed.
    """
    return _pyarrow_parquet().read_table(inp.path)


def write_table(table: Any, directory: Union[str, Path], kind: str = "dataset") -> Output:  # noqa: ANN401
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


def _pyarrow_parquet() -> Any:  # noqa: ANN401 - module object of an optional dependency
    try:
        import pyarrow.parquet as pq  # noqa: PLC0415 - lazy: pyarrow is optional
    except ImportError as e:
        msg = "mallops.external.read_table/write_table need pyarrow: pip install pyarrow"
        raise ImportError(msg) from e
    return pq
