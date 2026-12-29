"""Generate small Delta tables in a temporary directory for the Rust tests."""
import json
import os
from pathlib import Path
import shutil
import sys
from uuid import uuid4

from deltalake import DeltaTable, write_deltalake
import pyarrow as pa
import pyarrow.parquet as pq


root = Path(sys.argv[1])
table = root / "classic"
log = table / "_delta_log"
for ids, parts in [([1, 2, 3], [7, None, 7]), ([4], [9]), ([5], [10])]:
    batch = pa.table({"id": ids, "part": parts})
    write_deltalake(table, batch, partition_by="part", mode="append")
    if ids == [4]:
        DeltaTable(table).create_checkpoint()

for version in range(3):
    ref = DeltaTable(table, version=version).to_pyarrow_table(engine="datafusion").sort_by("id")
    assert ref["id"].to_pylist() == list(range(1, version + 4))
    assert ref["part"].to_pylist() == [7, None, 7, 9, 10][:version + 3]
    # Known legacy commit modification times, independent of test runtime.
    os.utime(log / f"{version:020}.json", (100 + version, 100 + version))

cp = next(log.glob("*.checkpoint.parquet"))
prefix = cp.name.split(".")[0]
actions = pq.ParquetFile(cp).read()
for mode in ["multipart", "json", "parquet"]:
    dest = root / mode
    shutil.copytree(table, dest)
    target = dest / "_delta_log"
    (target / cp.name).unlink()
    # A successful read now requires the checkpoint and the later commit.
    for version in range(2):
        (target / f"{version:020}.json").unlink()
    if mode == "multipart":
        for n, part in enumerate([actions.slice(0, 2), actions.slice(2)], 1):
            name = f"{prefix}.checkpoint.{n:010}.0000000002.parquet"
            pq.write_table(part, target / name, row_group_size=1)
        continue
    sidecars = target / "_sidecars"
    sidecars.mkdir()
    sidecar = sidecars / f"{prefix}.checkpoint.{uuid4()}.parquet"
    pq.write_table(actions.select(["add"]), sidecar, row_group_size=1)
    entries = [{"checkpointMetadata": {"version": 1}},
               {"sidecar": {"path": sidecar.name, "sizeInBytes": sidecar.stat().st_size,
                            "modificationTime": 1}}]
    for line in (log / f"{0:020}.json").read_text().splitlines():
        action = json.loads(line)
        if "metaData" in action:
            entries.append(action)
    entries.append({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
                                "readerFeatures": ["v2Checkpoint"],
                                "writerFeatures": ["v2Checkpoint"]}})
    path = target / f"{prefix}.checkpoint.{uuid4()}.{mode}"
    if mode == "json":
        path.write_text("".join(json.dumps(entry) + "\n" for entry in entries))
    else:
        types = [pa.field("sidecar", actions.schema.field("sidecar").type),
                 pa.field("checkpointMetadata", pa.struct([("version", pa.int64())])),
                 actions.schema.field("metaData"), actions.schema.field("protocol")]
        pq.write_table(pa.Table.from_pylist(entries, schema=pa.schema(types)), path)

# Mixed encodings, with one group containing only tombstones. Poison pages
# that a projected reader can rule out from the row-group statistics.
dest = root / "parsed"
shutil.copytree(table, dest)
path = dest / "_delta_log" / cp.name
records = actions.to_pylist()
for i, action in enumerate(row for row in records if row["add"]):
    add = action["add"]
    add["stats_parsed"] = json.loads(add["stats"]) if i % 2 == 0 else None
    if add["stats_parsed"]:
        add["stats"] = None
stats = pa.struct([("numRecords", pa.int64()), ("minValues", pa.struct([("id", pa.int64())])),
                   ("maxValues", pa.struct([("id", pa.int64())]))])
add = pa.struct([*actions.schema.field("add").type, pa.field("stats_parsed", stats)])
schema = actions.schema.set(actions.schema.get_field_index("add"), pa.field("add", add))
rows = pa.Table.from_pylist(records, schema=schema)
with pq.ParquetWriter(path, schema) as writer:
    writer.write_table(rows)
    writer.write_table(pa.Table.from_pylist([{"remove": {"path": "old", "dataChange": True}}], schema=schema))
footer = pq.ParquetFile(path).metadata
with path.open("r+b") as f:
    for i in range(footer.num_row_groups):
        group = footer.row_group(i)
        for j in range(group.num_columns):
            column = group.column(j)
            if i == 1 or column.path_in_schema in ("add.dataChange", "add.modificationTime"):
                f.seek(column.data_page_offset)
                f.write(b"\xff" * 5)

# Keep the physical timestamp unit in the checkpoint independent of the
# microsecond data file. Include binary partition bytes that are not UTF-8.
def checkpoint(name, fields, partitions, data, add_fields, values, int96=False):
    dest = root / name
    log = dest / "_delta_log"
    log.mkdir(parents=True)
    file = dest / "data.parquet"
    pq.write_table(data, file)
    schema = {"type": "struct", "fields": [
        dict(name=k, type=t, nullable=True, metadata={}) for k, t in fields.items()]}
    actions = [
        {"protocol": {"minReaderVersion": 3, "readerFeatures": ["deletionVectors"]}},
        {"metaData": {"format": {"provider": "parquet"}, "schemaString": json.dumps(schema),
                      "partitionColumns": partitions}},
        {"add": {"path": file.name, "size": file.stat().st_size, **values}},
    ]
    types = pa.schema([
        ("protocol", pa.struct([("minReaderVersion", pa.int32()),
                                ("readerFeatures", pa.list_(pa.string()))])),
        ("metaData", pa.struct([("format", pa.struct([("provider", pa.string())])),
                                ("schemaString", pa.string()), ("partitionColumns", pa.list_(pa.string()))])),
        ("add", pa.struct([("path", pa.string()), ("size", pa.int64()), *add_fields])),
    ])
    pq.write_table(pa.Table.from_pylist(actions, schema=types), log / f"{0:020}.checkpoint.parquet",
                   use_deprecated_int96_timestamps=int96, write_statistics=name!="plain")

for unit, factor in [("ms", 1), ("us", 1000), ("ns", 1000000), ("plain", 1000)]:
    stamp = pa.int64() if unit=="plain" else pa.timestamp(unit, tz="UTC")
    bound = pa.struct([("ts", stamp)])
    checkpoint(unit, {"part":"timestamp", "raw":"binary", "ts":"timestamp"}, ["part","raw"],
               pa.table({"ts":pa.array([1234500], type=pa.timestamp("us", tz="UTC"))}),
               [("stats", pa.string()), ("partitionValues_parsed", pa.struct([("part", stamp), ("raw", pa.binary())])),
                ("stats_parsed", pa.struct([("numRecords",pa.int64()), ("minValues",bound), ("maxValues",bound)]))],
               {"partitionValues_parsed":{"part":-1234*factor, "raw":b"\xff\x00"},
                "stats_parsed":{"numRecords":1, "minValues":{"ts":1234*factor}, "maxValues":{"ts":1234*factor}}},
               int96=unit=="ns")

# Rows 1 and 3 are deleted nulls. The physical null count equals the live
# row count even though two live rows have values.
checkpoint("wide", {"id":"long", "x":"long"}, [],
           pa.table({"id":range(10), "x":[7, None, 9] + [None]*7}),
           [("deletionVector", pa.struct([("storageType",pa.string()),("pathOrInlineDv",pa.string()),
                                          ("sizeInBytes",pa.int32()),("cardinality",pa.int64())])),
            ("stats_parsed",pa.struct([("numRecords",pa.int64()), ("nullCount",pa.struct([("x",pa.int64())]))]))],
           {"deletionVector":json.loads(sys.argv[2]), "stats_parsed":{"numRecords":10, "nullCount":{"x":8}}})
