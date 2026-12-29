# SPDX-License-Identifier: Apache-2.0
"""Exercise a downstream shared library against the DuckDB C API on Linux."""

import ctypes
from pathlib import Path
import sys
import tempfile


def main(plugin_path):
    # Resolve the C API through the plugin's dependency on libduckdb.
    plugin = ctypes.CDLL(plugin_path)
    plugin.register_sequences.restype = ctypes.c_bool
    db = ctypes.c_void_p()
    conn = ctypes.c_void_p()
    if plugin.duckdb_open(None, ctypes.byref(db)):
        raise RuntimeError("could not open DuckDB")
    try:
        if not plugin.register_sequences(db):
            raise RuntimeError("plugin registration failed")
        if plugin.duckdb_connect(db, ctypes.byref(conn)):
            raise RuntimeError("could not connect to DuckDB")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.seq"
            path.write_bytes(bytes([41]))
            source = str(path).replace("'", "''")
            sql = (
                "SELECT CASE WHEN sum(payload) = 87 THEN 1 ELSE error('wrong rows') END "
                f"FROM scandal_sequence('{source}') WHERE id >= 2"
            )
            if plugin.duckdb_query(conn, sql.encode(), None):
                raise RuntimeError(f"plugin query failed for {source}")
    finally:
        if conn:
            plugin.duckdb_disconnect(ctypes.byref(conn))
        plugin.duckdb_close(ctypes.byref(db))


if __name__ == "__main__":
    main(sys.argv[1])
