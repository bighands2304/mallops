"""SDK for the ``std/external`` CLI contract v1 (docs/reference/external.md).

A block is a function decorated with :func:`block`; it reads ``inputs.json`` and
``config.json`` from the current directory (the mallops workdir) and writes
``outputs.json`` only when the function returns.  Standard library only; pyarrow is
imported lazily by :func:`read_table` / :func:`write_table`.
"""

from __future__ import annotations

import functools
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Union

PROTOCOL_VERSION = 1


class Skip(Exception):
    """Raise from a block to report ``status: skipped``; the argument is the reason."""


@dataclass
class Input:
    """A materialized input artifact; ``path`` is the payload directory."""

    id: str
    path: Path
    manifest: Dict[str, Any]


@dataclass
class Output:
    """An output artifact; ``path`` is a file or directory under the workdir."""

    path: Union[str, Path]
    kind: str
    format: str
    flavor: Optional[str] = None
    io_schema: Optional[Any] = None
    metadata: Optional[Dict[str, Any]] = None

    def to_json(self) -> Dict[str, Any]:
        # Keys set to None are omitted: outputs.json rejects ``"metadata": null``.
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
    """Block configuration and inputs, as written by mallops."""

    params: Dict[str, Any]
    flavor: Optional[str]
    run_id: str
    inputs: Dict[str, Input] = field(default_factory=dict)

    def out(self, port: str) -> Path:
        """Creates and returns the relative directory ``out/<port>``."""
        d = Path("out") / port
        d.mkdir(parents=True, exist_ok=True)
        return d


def _load(name: str) -> Dict[str, Any]:
    data = json.loads(Path(name).read_text(encoding="utf-8"))
    version = data.get("protocol_version")
    # `type is int`: in Python True == 1.
    if type(version) is not int or version != PROTOCOL_VERSION:
        raise RuntimeError(
            f"{name}: protocol_version must be {PROTOCOL_VERSION}, got {version!r}"
        )
    return data


def _context() -> Context:
    inputs = _load("inputs.json")["inputs"]
    cfg = _load("config.json")
    return Context(
        params=cfg["params"],
        flavor=cfg["flavor"],
        run_id=cfg["run_id"],
        inputs={
            port: Input(e["id"], Path(e["path"]), e["manifest"])
            for port, e in inputs.items()
        },
    )


def block(fn: Callable[[Context], Optional[Dict[str, Output]]]) -> Callable[[], None]:
    """Turns ``fn(ctx)`` into the command's ``main()``.

    ``fn`` returns ``{port: Output}``; raising :class:`Skip` reports a skip; any other
    exception propagates (traceback on stderr, exit code 1, no ``outputs.json``).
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
            doc.update(
                status="produced",
                outputs={port: o.to_json() for port, o in outputs.items()},
            )
        Path("outputs.json").write_text(json.dumps(doc, indent=2), encoding="utf-8")

    return main


def read_table(inp: Input) -> Any:
    """Reads the input's Parquet payload directory as a ``pyarrow.Table``."""
    return _pyarrow_parquet().read_table(inp.path)


def write_table(table: Any, directory: Path, kind: str = "dataset") -> Output:
    """Writes ``<directory>/data.parquet`` and returns the matching :class:`Output`."""
    pq = _pyarrow_parquet()
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, directory / "data.parquet")
    return Output(directory, kind=kind, format="parquet")


def _pyarrow_parquet() -> Any:
    try:
        import pyarrow.parquet as pq
    except ImportError as e:
        raise ImportError(
            "mallops.external.read_table/write_table need pyarrow: pip install pyarrow"
        ) from e
    return pq
