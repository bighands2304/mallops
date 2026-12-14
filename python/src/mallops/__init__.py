"""mallops for Python.

Write a ``std/external`` block with :mod:`mallops.external` (``import mallops.external as m``).
The top-level namespace is intentionally empty: it is reserved for the engine bindings (#142),
which must be loaded lazily so that ``mallops.external`` never needs a compiled extension.
"""
