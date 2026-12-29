"""Compare a mapped nullable struct with the delta-rs DataFusion reader."""
import json
from pathlib import Path
import sys
from uuid import uuid4

from deltalake import DeltaTable
import pyarrow as pa
import pyarrow.parquet as pq


def field(name, physical, number, dtype):
    return dict(name=name, type=dtype, nullable=True, metadata={
        "delta.columnMapping.physicalName": physical, "delta.columnMapping.id": number,
    })


def stored(name, number, dtype):
    return pa.field(name, dtype, metadata={"PARQUET:field_id": str(number)})


children = [field("renamed", "p.b", 4, "integer"),
            field("added", "missing", 5, "integer"),
            field("b", "pa", 3, "integer")]
schema = dict(type="struct", fields=[field("key", "pk", 1, "integer"),
              field("record", "ps", 2, dict(type="struct", fields=children))])
physical = pa.schema([stored("pk", 1, pa.int32()),
                      stored("ps", 2, pa.struct([stored("pa", 3, pa.int32()),
                                                stored("p.b", 4, pa.int32())]))])
data = pa.Table.from_pylist([
    {"pk": 1, "ps": {"pa": 10, "p.b": 20}},
    {"pk": 2, "ps": None},
    {"pk": 3, "ps": {"pa": 11, "p.b": None}},
], schema=physical)

for mode in ["name", "id"]:
    root = Path(sys.argv[1]) / mode
    log = root / "_delta_log"
    log.mkdir(parents=True)
    file = root / "part.parquet"
    pq.write_table(data, file, row_group_size=2)
    stats = {"numRecords": 3, "minValues": {"ps": {"pa": 10, "p.b": 20}},
             "maxValues": {"ps": {"pa": 11, "p.b": 20}}, "nullCount": {"ps": {"pa": 1, "p.b": 2}}}
    actions = [
        {"protocol": {"minReaderVersion": 2, "minWriterVersion": 5}},
        {"metaData": {"id": str(uuid4()), "format": {"provider": "parquet", "options": {}},
                      "schemaString": json.dumps(schema), "partitionColumns": [],
                      "configuration": {"delta.columnMapping.mode": mode,
                                        "delta.columnMapping.maxColumnId": "5"}}},
        {"add": {"path": file.name, "size": file.stat().st_size, "modificationTime": 1,
                 "partitionValues": {}, "dataChange": True, "stats": json.dumps(stats)}},
    ]
    (log / f"{0:020}.json").write_text("".join(json.dumps(a) + "\n" for a in actions))
    ref = DeltaTable(root).to_pyarrow_table(engine="datafusion").sort_by("key")
    (root / "expected.json").write_text(json.dumps(ref.to_pylist()))
