"""Compare Iceblood 0.4.2 and the patched CLI on all ClickBench queries."""
import argparse
import csv
import io
import os
import re
import pathlib
import subprocess
import sys
import tempfile
from types import SimpleNamespace

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[3] / "benchmarks"))
import run
from check_clickbench import check_start

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("native")
parser.add_argument("patched")
parser.add_argument("data", type=pathlib.Path)
parser.add_argument("--full", action="store_true", help="read all 100 partitions instead of two")
parser.add_argument("--workers", type=int, default=2)
args = parser.parse_args()
files = [f"hits_{i}.parquet" for i in range(100 if args.full else 2)]
queries = run.queries(SimpleNamespace(data=args.data, workers=args.workers, format="parquet",
                                      suite="clickbench"), None)


def query(binary, sql, key=None, *, options=(), expected_files=files, expressions=(),
          workers=args.workers, total_rows=None):
    if key in ("C0", "C6"):
        options = (*options, "--stats")
    result = subprocess.run([binary, "--no-init", "--workers", str(workers), *options, sql],
                            capture_output=True, timeout=180,
                            env={**os.environ, "SCANDAL_TRACE": "1"})
    if result.returncode:
        raise RuntimeError(result.stderr.decode(errors="replace"))
    if key:
        records = re.findall(rb"scandal reads=(\d+) bytes=(\d+) batches=(\d+) rows=(\d+) file=(.+)", result.stderr)
        check_start(result.stderr, len(expected_files))
        if key in ("C0", "C6"):
            scanned = sum(map(int, re.findall(rb"scandal_files:\s*(\d+)", result.stderr)))
            if scanned != len(expected_files):
                raise AssertionError(f"{key}: expected {len(expected_files)} ScanDAL files, got {scanned}")
        if len(records) != 1 or any(int(v) == 0 for v in records[0][:2]):
            raise AssertionError(f"{key}: expected one completed scan: {result.stderr!r}")
        counts = dict(zip(("reads", "bytes", "batches", "exported_rows"), map(int, records[0][:4])))
        counts["files"] = len(expected_files)
        offers = re.findall(rb"scandal topn=0 column=\d+ descending=(\d) nulls_first=\d want=(\d+) file=", result.stderr)
        if key == "text page" and offers != [(b"1", b"13")]:
            raise AssertionError(f"missing text Top-N request: {offers}")
        if key == "ordered page" and offers != [(b"1", b"17")]:
            raise AssertionError(f"missing ordered limit with offset: {result.stderr!r}")
        # The literal substring and nonempty predicates are exact. Both timestamp and text keys
        # can rank the filtered rows, retaining ties for any trailing key.
        if key in ("C23", "C24", "C25", "C26") and offers != [(b"0", b"10")]:
            raise AssertionError(f"missing filtered Top-N for {key}: {offers}")
        if key == "C17" and offers != [(b"0", b"10")]:
            raise AssertionError(f"missing grouped Top-N for C17: {offers}")
        if key == "grouped ties" and offers != [(b"0", b"2")]:
            raise AssertionError(f"missing grouped Top-N for ties: {offers}")
        if key in ("unordered C17", "residual text order", "residual grouped order") and offers:
            raise AssertionError(f"unsafe row limit for {key}: {offers}")
        totals = re.findall(rb"scandal total_rows=(\d+) file=(.+)", result.stderr)
        counts["total_rows"] = sum(int(n) for n, _ in totals)
        dictionaries = re.findall(rb"scandal dictionaries=(\d+) dictionary_rows=(\d+) entries=(\d+) dictionary_bytes=(\d+)", result.stderr)
        counts["dictionary_rows"] = sum(int(r[1]) for r in dictionaries)
        distinct = re.findall(rb"scandal distinct_rows=(\d+) file=(.+)", result.stderr)
        counts["distinct_rows"] = sum(int(n) for n, _ in distinct) if distinct else None
        if key in ("C10", "C11", "C13"):
            if len(distinct) != 1 or counts["distinct_rows"] != counts["exported_rows"]:
                raise AssertionError(f"{key}: expected partial DISTINCT: {result.stderr!r}")
        counts["weighted_rows"] = sum(map(int, re.findall(rb"scandal weighted_rows=(\d+)", result.stderr)))
        counts["entries"] = sum(int(r[2]) for r in dictionaries)
        counts["expression_rows"] = sum(map(int, re.findall(rb"scandal expression_rows=(\d+)", result.stderr)))
        if key in ("C30", "nonempty count") and (counts["entries"] or counts["dictionary_rows"]):
            raise AssertionError(f"{key}: exported filter-only text: {counts}")
        if key == "C27":
            expressions = ("project=bytes col 3:URL",)
            if counts["dictionary_rows"]:
                raise AssertionError(f"unexpected URL dictionary export: {counts}")
        trace = result.stderr.splitlines()
        for expression in expressions:
            if trace.count(f"scandal {expression}".encode()) != 1:
                raise AssertionError(f"{key}: expected {expression} per scan: {result.stderr!r}")
        if total_rows is None and any(e.startswith("project=") for e in expressions):
            if not 0 < counts["expression_rows"] == counts["exported_rows"]:
                raise AssertionError(f"{key}: expected one expression result per exported row: {counts}")
        if key == "C18" and not 0 < counts["entries"] < counts["dictionary_rows"]:
            raise AssertionError(f"{key}: expected repeated dictionary values: {counts}")
        if total_rows is not None and counts["total_rows"] != total_rows:
            raise AssertionError(f"{key}: expected totals over {total_rows} rows: {counts}")
        if total_rows is not None or key in ("C2", "C3", "C29", "mixed totals"):
            if (len(totals) != 1
                    or (total_rows is None and any(int(n) == 0 for n, _ in totals))
                    or counts["exported_rows"] or counts["batches"]):
                raise AssertionError(f"expected aggregate pushdown: {result.stderr!r}")
        elif totals:
            raise AssertionError(f"unexpected aggregate pushdown: {result.stderr!r}")
        print(key, counts)
        return result.stdout, counts
    return result.stdout


def groups(output):
    rows = csv.reader(io.StringIO(output.decode(), newline=""))
    next(rows)  # CLI header
    return [(int(user), phrase, int(count)) for user, phrase, count in rows]


def unordered_groups(source):
    # Any ten keys are legal. Recount every phrase for their users so that
    # arbitrary text from the result never needs interpolation into SQL.
    select = f'SELECT "UserID", "SearchPhrase", COUNT(*) {source}'
    group = 'GROUP BY "UserID", "SearchPhrase"'
    output, _ = query(args.patched, f"{select} {group} LIMIT 10", "unordered C17")
    actual = groups(output)
    keys = {(user, phrase) for user, phrase, _ in actual}
    if len(actual) != 10 or len(keys) != 10:
        raise AssertionError(f"expected ten distinct groups: {actual}")
    users = ",".join(str(user) for user in sorted({u for u, _ in keys}))
    recount = query(args.native, f'{select} WHERE "UserID" IN ({users}) {group}')
    expected = {(u, p): n for u, p, n in groups(recount)}
    for user, phrase, count in actual:
        if expected.get((user, phrase)) != count:
            raise AssertionError(f"incomplete group: {(user, phrase, count)}")


def check_distinct_text(directory):
    path = pathlib.Path(directory) / "distinct.parquet"
    query(args.native, "COPY (SELECT * FROM (VALUES ('a'), ('a'), (''), (''), (NULL), (NULL)) t(s)) "
                       f"TO '{path}' (FORMAT PARQUET)")
    for select, suffix, weighted_rows in [
        ("COUNT(DISTINCT s)", "", 6),
        ("COUNT(DISTINCT s)", "WHERE s <> ''", 2),
        ("COUNT(DISTINCT s)", "WHERE STRLEN(s) = 0", 2),
        ("COUNT(DISTINCT s)", "WHERE s <> '' AND LENGTH(s) > 1", 0),
        ("COUNT(DISTINCT s), COUNT(*)", "WHERE s <> ''", 0),
        ("COUNT(DISTINCT s), COUNT(*)", "", None),
    ]:
        sql = f'SELECT {select} FROM "{path}" {suffix}'
        expected = query(args.native, sql)
        actual, counts = query(args.patched, sql, select, expected_files=[path.name])
        if actual != expected or (weighted_rows is not None and counts["weighted_rows"] != weighted_rows):
            raise AssertionError(f"{sql}: {actual!r} != {expected!r}, {counts}")

    # Only nonempty, non-null rows contribute weights. Character length
    # stays in Iceblood and requires individual rows at the sink.
    for residual, weight in [("", 2), (" AND LENGTH(s) > 1", 0)]:
        sql = (f'SELECT s, COUNT(*) FROM "{path}" '
               f"WHERE s <> ''{residual} GROUP BY s ORDER BY s")
        expected = query(args.native, sql)
        actual, counts = query(args.patched, sql, "filtered groups", expected_files=[path.name])
        if actual != expected or counts["weighted_rows"] != weight:
            raise AssertionError(f"{sql}: {actual!r} != {expected!r}, {counts}")

    # With no empty string in the file, mapping NULL to '' would add a second key.
    path = pathlib.Path(directory) / "distinct_nulls.parquet"
    query(args.native, "COPY (SELECT * FROM (VALUES ('a'), ('a'), (NULL), (NULL)) t(s)) "
                       f"TO '{path}' (FORMAT PARQUET)")
    sql = f'SELECT COUNT(DISTINCT s) FROM "{path}"'
    actual, counts = query(args.patched, sql, "distinct nulls", expected_files=[path.name])
    if int(actual.splitlines()[-1]) != 1 or counts["weighted_rows"] != 4:
        raise AssertionError(f"expected one non-null histogram key: {actual!r}, {counts}")


def check_integer_groups(directory):
    path = pathlib.Path(directory) / "integer_groups.parquet"
    rows = "(-3), (-3), (0), (4), (4), (4), (NULL), (NULL)"
    query(args.native, f"COPY (SELECT * FROM (VALUES {rows}) t(k)) TO '{path}' (FORMAT PARQUET)")
    for aggregates, predicate, weight in [
        ("COUNT(*), COUNT(k), SUM(k)", "", 8),
        ("COUNT(*)", "WHERE k <> 0", 5),
        ("COUNT(*)", "WHERE k <> 0 AND ABS(k) > 3", 3),
        ("COUNT(*)", "WHERE k <> 0 AND k % 2 = 0", 0),
        ("COUNT(*), COUNT(DISTINCT k)", "", 0),
    ]:
        sql = f'SELECT k, {aggregates} FROM "{path}" {predicate} GROUP BY k ORDER BY k'
        expected = query(args.native, sql)
        actual, counts = query(args.patched, sql, sql, expected_files=[path.name])
        if actual != expected or counts["weighted_rows"] != weight:
            raise AssertionError(f"{sql}: {actual!r} != {expected!r}, {counts}")


def check_weighted_tuples(directory):
    # Repeat keys across files and distinguish NULL text from the empty string.
    names = ["weighted_0.parquet", "weighted_1.parquet"]
    rows = ("(1, 'a', 7), (1, 'a', -2), (2, 'a', 8), (1, '', 4), "
            "(1, NULL, 0), (NULL, 'a', NULL), (NULL, NULL, 5)")
    for name in names:
        path = pathlib.Path(directory) / name
        query(args.native, f"COPY (SELECT * FROM (VALUES {rows}) t(k, s, amount)) TO '{path}' (FORMAT PARQUET)")
    for extra, predicate, weight in [
        ("", "", 14),
        (", COUNT(k), COUNT(s), SUM(k)", "", 14),
        (", SUM(amount)", "", 0),
        (", COUNT(DISTINCT s)", "", 0),
        ("", "WHERE k % 2 = 1", 0),
    ]:
        sql = (f'SELECT k, s, COUNT(*){extra} FROM "{directory}/weighted_*.parquet" '
               f'{predicate} GROUP BY k, s ORDER BY k, s')
        expected = query(args.native, sql)
        actual, counts = query(args.patched, sql, sql, expected_files=names)
        if actual != expected or counts["weighted_rows"] != weight or counts["distinct_rows"] is not None:
            raise AssertionError(f"{sql}: {actual!r} != {expected!r}, {counts}")


def check_grouped_ties(directory):
    # Both secondary keys at the cutoff must survive across files. Only
    # Iceblood can choose the winner after merging the partial counts.
    names = ["ties_0.parquet", "ties_1.parquet"]
    for name, rows in zip(names, ["(1, 'x'), (2, 'z'), (2, 'a'), (2, 'a')",
                                  "(2, 'z'), (2, 'z'), (2, 'a'), (2, 'a')"]):
        query(args.native, f"COPY (SELECT * FROM (VALUES {rows}) t(k, s)) "
                           f"TO '{directory}/{name}' (FORMAT PARQUET)")
    sql = (f'SELECT k, s, COUNT(*) FROM "{directory}/ties_*.parquet" '
           'GROUP BY k, s ORDER BY k, s LIMIT 2')
    actual, counts = query(args.patched, sql, "grouped ties", expected_files=names)
    if actual.splitlines()[1:] != [b"1,x,1", b"2,a,4"]:
        raise AssertionError(f"wrong grouped winners: {actual!r}")
    if counts["weighted_rows"] != 8 or not 3 <= counts["exported_rows"] < 8:
        raise AssertionError(f"expected weighted partials for all cutoff ties: {counts}")

    # The residual removes the leading key. Counting groups before it runs
    # would discard both candidates for the first surviving group.
    sql = (f'SELECT k, s, COUNT(*) FROM "{directory}/ties_*.parquet" '
           'WHERE k % 2 = 0 GROUP BY k, s ORDER BY k, s LIMIT 1')
    actual, counts = query(args.patched, sql, "residual grouped order", expected_files=names)
    if actual != query(args.native, sql) or counts["weighted_rows"] or counts["distinct_rows"] is not None:
        raise AssertionError(f"unsafe grouped reduction: {actual!r}, {counts}")


def check_distinct_tuples(directory):
    # The same user occurs in two groups. NULL must survive as a key even
    # in a group where COUNT(DISTINCT uid) has no non-null input.
    path = pathlib.Path(directory) / "tuples.parquet"
    rows = "(1, 7), (1, 7), (1, 8), (2, 7), (2, 7), (2, NULL), (3, NULL), (3, NULL)"
    query(args.native, f"COPY (SELECT * FROM (VALUES {rows}) t(g, uid)) TO '{path}' (FORMAT PARQUET)")
    for predicate in ("", " WHERE g > 0"):
        for extra in ("", ", COUNT(*)"):
            sql = f'SELECT g, COUNT(DISTINCT uid){extra} FROM "{path}"{predicate} GROUP BY g ORDER BY g'
            expected = query(args.native, sql)
            actual, counts = query(args.patched, sql, sql, expected_files=[path.name])
            # Each partial group can emit the same key again.
            exported = counts["exported_rows"]
            if extra:
                valid = exported == 8 and counts["distinct_rows"] is None
            else:
                valid = 5 <= exported <= 8 and counts["distinct_rows"] == exported
            if actual != expected or not valid or counts["weighted_rows"]:
                raise AssertionError(f"{sql}: {actual!r} != {expected!r}, {counts}")


def check_expressions(directory):
    # Exercise equal byte lengths, repeated long values, and Unicode case mappings.
    values = ["", "é", "é", "abc", "x" * 4096, "💡" * 1025, "y" * 4097,
              "z" * 4100, "y" * 4097, "💡" * 1025, "İΣß"]
    rows = ", ".join(f"({i}, '{v}')" for i, v in enumerate(values))
    path = pathlib.Path(directory) / "expressions.parquet"
    query(args.native, f"COPY (SELECT * FROM (VALUES {rows}) t(i, s)) "
                       f"TO '{path}' (FORMAT PARQUET)")

    def compare(select, suffix, *expressions, total_rows=None):
        sql = f'SELECT {select} FROM "{path}" {suffix}'
        expected = query(args.native, sql)
        actual, counts = query(args.patched, sql, f"{select} {suffix}", expected_files=[path.name],
                               expressions=expressions, total_rows=total_rows)
        if actual != expected:
            raise AssertionError(f"{sql}: {actual[:300]!r} != {expected[:300]!r}")
        return counts

    size = "project=bytes col 1:s"
    compare("i, STRLEN(s)", "ORDER BY i", size)
    compare("i, STRLEN(s)", "WHERE s <> '' ORDER BY i", size)
    compare("i, ABS(STRLEN(s))", "ORDER BY i", size)
    compare("i, s, STRLEN(s)", "ORDER BY i", size)
    compare("SUM(STRLEN(s))", "", size, total_rows=len(values))
    compare("MAX(STRLEN(s))", "", size, total_rows=len(values))
    # Iceblood can lower direct equality to a membership test before matching expressions.
    compare("i", "WHERE s = 'é' ORDER BY i")
    matches = compare("i", "WHERE STRLEN(s) = 2 ORDER BY i", "filter=eq bytes col 1:s int 2")
    if matches["exported_rows"] != values.count("é"):
        raise AssertionError(f"expected only matching rows: {matches}")
    compare("i, LENGTH(s)", "ORDER BY i")
    compare("i, STRLEN(s)", "WHERE s LIKE '%é%' ORDER BY i", size)
    # Iceblood maps İ to a single i. Full Unicode lowercase adds a combining dot.
    fallback = compare("i, LOWER(s)", "ORDER BY i")
    if fallback["expression_rows"]:
        raise AssertionError(f"expected host lowercase: {fallback}")

    # Check validity separately so a NULL cannot be mistaken for zero or false.
    path = pathlib.Path(directory) / "nullable.parquet"
    query(args.native, "COPY (SELECT CAST(i AS INTEGER) AS i, s FROM (VALUES "
                       "(0, ''), (1, 'é'), (2, NULL), (3, '💡é'), (4, NULL)) t(i, s)) "
                       f"TO '{path}' (FORMAT PARQUET)")
    compare("COUNT(*)", "WHERE s IS NULL", total_rows=2)
    compare("COUNT(*)", "WHERE s LIKE 'é%'", total_rows=1)
    compare("COUNT(*)", "WHERE STRLEN(s) = 2", total_rows=1)
    compare("COUNT(*)", "WHERE STRLEN(s) = 3", total_rows=0)
    compare("SUM(STRLEN(s)), COUNT(*)", "WHERE i <> 0", size, total_rows=4)
    compare("SUM(i), COUNT(s), COUNT(*)", "WHERE STRLEN(s) = 2", total_rows=1)
    # The range excludes row 0. The host must still evaluate the OR,
    # which accepts row 2 despite its NULL text and row 3 by character length.
    mixed = compare("COUNT(*)", "WHERE i <> 0 AND (i = 2 OR LENGTH(s) > 1)")
    if mixed["exported_rows"] != 4:
        raise AssertionError(f"expected four candidates for the residual OR: {mixed}")
    residual = compare("COUNT(*)", "WHERE s <> '' AND LENGTH(s) > 1")
    if residual["exported_rows"] != 2:
        raise AssertionError(f"expected two rows for the residual character length test: {residual}")
    compare("i, STRLEN(s)", "ORDER BY i", size)
    compare("i, s, STRLEN(s)", "ORDER BY i", size)
    compare("i, LOWER(s)", "ORDER BY i")
    compare("i, s = 'é'", "ORDER BY i", "project=eq col 1:s str 2:é")
    compare("s, COUNT(*)", "GROUP BY s ORDER BY s")
    compare("i, STRPOS(s, 'é')", "ORDER BY i", "project=strpos col 1:s str 2:é")
    compare("i, COALESCE(STRLEN(s), -1)", "ORDER BY i", "project=coalesce 2 bytes col 1:s int -1")
    compare("i, CASE WHEN s IS NULL THEN -1 WHEN STRLEN(s) = 0 THEN 4 ELSE 9 END", "ORDER BY i",
            "project=cases 2 isnull col 1:s int -1 eq bytes col 1:s int 0 int 4 int 9")
    compare("i, STRLEN(s) IN (2, 3, NULL)", "ORDER BY i", "project=or in 2 0 bytes col 1:s int 2 int 3 nullbool")
    compare("i, i + 1", "ORDER BY i", "project=add col 1:i int 1")

    path = pathlib.Path(directory) / "choices.parquet"
    query(args.native, "COPY (SELECT * FROM (VALUES (0, TRUE, '', 'other'), "
                       "(1, FALSE, NULL, 'é'), (2, NULL, NULL, NULL), (3, TRUE, 'abc', NULL)) "
                       f"t(i, b, s, t)) TO '{path}' (FORMAT PARQUET)")
    compare("i, b, NOT b", "ORDER BY i", "project=not col 1:b")
    compare("i, COALESCE(STRLEN(s), COALESCE(STRLEN(t), -1))", "ORDER BY i",
            "project=coalesce 2 bytes col 1:s coalesce 2 bytes col 1:t int -1")


def check_scalar_subqueries(directory):
    # Distinct sums expose accidental reuse of another subquery's projection.
    path = pathlib.Path(directory) / "scalar.parquet"
    query(args.native, "COPY (SELECT * FROM (VALUES (0, 'hi', 'z'), (1, 'a', 'abcdef'), "
                       f"(2, 'b', 'other')) t(i, s, t)) TO '{path}' (FORMAT PARQUET)")
    sql = (f'SELECT (SELECT SUM(i) FROM "{path}") AS ids, '
           f'(SELECT SUM(STRLEN(s)) FROM "{path}") AS s_bytes, '
           f'(SELECT SUM(STRLEN(t)) FROM "{path}") AS t_bytes')
    expected = query(args.native, sql)
    actual = query(args.patched, sql)
    if expected.splitlines()[1:] != [b"3,4,12"]:
        raise AssertionError(f"expected native sums 3,4,12: {expected!r}")
    if actual != expected:
        raise AssertionError(f"scalar subquery sums: {actual!r} != {expected!r}")


def check_filtered_files(directory):
    # A single worker visits the nonmatching file first. Its physical row count
    # would exhaust LIMIT before the matching file if the filter were forgotten.
    names = ["limit_0.parquet", "limit_1.parquet"]
    for name, rows in zip(names, ["(0, 'a'), (1, 'bb')", "(2, 'abc'), (3, '💡')"]):
        query(args.native, f"COPY (SELECT * FROM (VALUES {rows}) t(i, s)) "
                           f"TO '{directory}/{name}' (FORMAT PARQUET)")
    # ScanDAL can prove both rows in the second file pass from its metadata.
    sql = f'SELECT COUNT(*) FROM "{directory}/limit_*.parquet" WHERE i <> 0'
    actual, _ = query(args.patched, sql, "mixed live count", expected_files=names, workers=1, total_rows=3)
    if int(actual.splitlines()[-1]) != 3:
        raise AssertionError(f"{sql}: {actual!r}")

    source = f'FROM "{directory}/limit_*.parquet" WHERE STRLEN(s) > 3'
    for sql in (f"SELECT i {source} LIMIT 1", f"SELECT COUNT(*) {source}"):
        expected = query(args.native, sql, workers=1)
        actual, _ = query(args.patched, sql, sql, expected_files=names, workers=1,
                          expressions=("filter=lt int 3 bytes col 1:s",),
                          total_rows=1 if "COUNT(*)" in sql else None)
        if actual != expected:
            raise AssertionError(f"{sql}: {actual!r} != {expected!r}")


def check_filtered_totals(directory):
    # Qualifying rows, non-NULL measures and physical rows all differ.
    path = pathlib.Path(directory) / "filtered_totals.parquet"
    rows = "(7, 'a'), (NULL, 'a'), (-2, 'b'), (NULL, 'c'), (11, ''), (13, NULL)"
    query(args.native, f"COPY (SELECT * FROM (VALUES {rows}) t(i, s)) TO '{path}' (FORMAT PARQUET)")
    # A solitary extremum has an order hint. It must still request totals,
    # including when the only matching measure is NULL.
    for measure, suffix, qualifying in [
        ("MIN(i)", "", 6),
        ("MAX(i)", "", 6),
        ("MIN(i)", " WHERE s = 'c'", 1),
    ]:
        sql = f'SELECT {measure} FROM "{path}"{suffix}'
        expected = query(args.native, sql)
        actual, _ = query(args.patched, sql, sql, expected_files=[path.name], total_rows=qualifying)
        if actual != expected:
            raise AssertionError(f"{sql}: {actual!r} != {expected!r}")

    for predicate, qualifying in [
        ("s <> ''", 4),
        ("s = 'c'", 1),
        ("STRLEN(s) = 2", 0),
        ("i <> 7", 3),
        ("s <> '' AND LENGTH(s) = 1", None),
    ]:
        sql = f'SELECT SUM(i), COUNT(i), COUNT(s), COUNT(*) FROM "{path}" WHERE {predicate}'
        expected = query(args.native, sql)
        actual, counts = query(args.patched, sql, sql, expected_files=[path.name], total_rows=qualifying)
        if actual != expected or (qualifying is None and counts["exported_rows"] != 4):
            raise AssertionError(f"{sql}: {actual!r} != {expected!r}, {counts}")


def check_boolean_order(directory):
    # False ties across files must survive until the secondary key selects the winner.
    names = [f"bool_order_{i}.parquet" for i in range(3)]
    for i, name in enumerate(names):
        rows = f"(true, 1), (false, {i}), (NULL, 2)"
        query(args.native, f"COPY (SELECT * FROM (VALUES {rows}) t(b, n)) "
                           f"TO '{directory}/{name}' (FORMAT PARQUET)")
    sql = (f'SELECT b, n FROM "{directory}/bool_order_*.parquet" '
           'ORDER BY b ASC NULLS LAST, n DESC LIMIT 1')
    expected = query(args.native, sql, workers=1)
    actual, _ = query(args.patched, sql, "boolean order", expected_files=names, workers=1)
    if actual != expected:
        raise AssertionError(f"{sql}: {actual!r} != {expected!r}")


with tempfile.TemporaryDirectory() as directory:
    check_boolean_order(directory)
    check_filtered_totals(directory)
    check_distinct_text(directory)
    check_integer_groups(directory)
    check_weighted_tuples(directory)
    check_grouped_ties(directory)
    check_distinct_tuples(directory)
    check_expressions(directory)
    check_scalar_subqueries(directory)
    check_filtered_files(directory)
    for name in files:
        item = args.data / "parquet" / name
        (pathlib.Path(directory) / item.name).symlink_to(item.resolve(strict=True))
    source = f'FROM "{directory}/hits_*.parquet"'
    unordered_groups(source)
    nonempty_sql = f"""SELECT COUNT(*) {source} WHERE "SearchPhrase" <> ''"""
    nonempty_result = query(args.native, nonempty_sql)
    nonempty = int(nonempty_result.splitlines()[-1])
    sql = f"""SELECT SUM("SearchEngineID") {source} WHERE "SearchPhrase" <> ''"""
    expected = query(args.native, sql)
    actual, counts = query(args.patched, sql, "filtered engine sum", total_rows=nonempty)
    if actual != expected or counts["dictionary_rows"]:
        raise AssertionError(f"{sql}: {actual!r} != {expected!r}, {counts}")
    for i in range(43):
        key = f"C{i}"
        sql = queries[key].replace("OCTET_LENGTH", "STRLEN").replace(
            "FROM hits", f'FROM "{directory}/hits_*.parquet"')
        expected = query(args.native, sql)
        if key in ("C0", "C6"):
            sql = sql.replace(source, f"FROM read_scandal('{directory}/hits_*.parquet')")
        total_rows = None
        if key in ("C0", "C1", "C20"):
            total_rows = int(expected.splitlines()[-1])
        elif key == "C6":
            # EventDate extrema must cover the same input as COUNT(*).
            total_rows = input_rows
        actual, counts = query(args.patched, sql, key, total_rows=total_rows)
        if key in ("C5", "C15", "C33", "C34") and not (counts["weighted_rows"] == input_rows > counts["exported_rows"] > 0):
            raise AssertionError(f"{key}: missing grouped counts: {counts}")
        if key == "C16" and counts["weighted_rows"] != input_rows:
            raise AssertionError(f"expected weighted user and phrase pairs: {counts}")
        if key == "C7":
            groups = csv.reader(io.StringIO(expected.decode()))
            next(groups)
            qualifying = sum(int(row[1]) for row in groups)
            if not 0 < counts["exported_rows"] < counts["weighted_rows"] == qualifying:
                raise AssertionError(f"expected integer groups over {qualifying} qualifying rows: {counts}")
        if key == "C12" and not (0 < counts["exported_rows"] < counts["weighted_rows"] == nonempty < input_rows):
            raise AssertionError(f"expected grouped counts over {nonempty} qualifying rows: {counts}")
        if key == "C0":
            input_rows = int(expected.splitlines()[-1])
        if key in ("C2", "C3", "C29") and counts["total_rows"] != input_rows:
            raise AssertionError(f"wrong aggregate row count: {counts}")
        # Distinct leading keys can establish a cutoff within the scan.
        if key == "C17":
            if not 10 <= counts["exported_rows"] <= counts["weighted_rows"] <= input_rows:
                raise AssertionError(f"expected weighted C17 groups: {counts}")
            if args.full and counts["weighted_rows"] == input_rows:
                raise AssertionError(f"missing grouped cutoff: {counts}")
        if actual != expected:
            raise AssertionError(f"{key}: {expected[:300]!r} != {actual[:300]!r}")
        if key == "C25" and args.full:
            if not 0 < counts["exported_rows"] < nonempty:
                raise AssertionError(f"missing text cutoff: {counts}")
            # Character counting stays in Iceblood, so only
            # the sink can supply the cutoff once the rows pass that test.
            residual = (f'SELECT "SearchPhrase" {source} '
                        """WHERE "SearchPhrase" <> '' AND LENGTH("SearchPhrase") > 12 """
                        'ORDER BY "SearchPhrase" LIMIT 10')
            reference = query(args.native, residual)
            page, observed = query(args.patched, residual, "residual text order")
            if page != reference or not 0 < observed["exported_rows"] < nonempty:
                raise AssertionError(f"missing post-filter text cutoff: {observed}")
            # Exercise scan dictionary retirement as well as Top-N compaction.
            # The default memory budget can keep every scan ID alive.
            limited = query(args.patched, sql, options=("--memory", "2048"))
            if limited != expected:
                raise AssertionError("string ordering changed after dictionary retirement")
            # Reused scan IDs must also see the new length in a computed key.
            lengths = (f'SELECT STRLEN("SearchPhrase") AS n, "SearchPhrase" '
                       f'FROM "{directory}/hits_*.parquet" '
                       """WHERE "SearchPhrase" <> '' ORDER BY n DESC, "SearchPhrase" LIMIT 10""")
            if query(args.patched, lengths, options=("--memory", "2048")) != query(args.native, lengths):
                raise AssertionError("stale length or comparison after dictionary retirement")
        if key == "C41":
            # The two-file fixture can have fewer groups than the requested offset.
            first = sql.removesuffix(" OFFSET 10000")
            reference = query(args.native, first)
            page, _ = query(args.patched, first, "first page")
            if page != reference or len(page.splitlines()) < 2:
                raise AssertionError(f"expected a nonempty first page: {page!r}")
        print(key, "passed", flush=True)

    sql = (f'SELECT COUNT("ResolutionWidth"), SUM("AdvEngineID") '
           f'FROM "{directory}/hits_*.parquet"')
    expected = query(args.native, sql)
    actual, counts = query(args.patched, sql, "mixed totals")
    if actual != expected or counts["total_rows"] != input_rows:
        raise AssertionError(f"mixed count and sum mismatch: {actual!r} {counts}")

    sql = (f'SELECT "MobilePhoneModel", COUNT(*) FROM "{directory}/hits_*.parquet" '
           'GROUP BY 1 ORDER BY 1')
    expected = query(args.native, sql)
    actual, counts = query(args.patched, sql, "weighted groups")
    if actual != expected or not (counts["weighted_rows"] == input_rows and 0 < counts["exported_rows"] < input_rows):
        raise AssertionError(f"expected weighted group partials: {counts}")

    models = f"""{source} WHERE "MobilePhoneModel" <> ''"""
    qualifying = int(query(args.native, f"SELECT COUNT(*) {models}").splitlines()[-1])
    sql = f'SELECT COUNT(DISTINCT "MobilePhoneModel") {models}'
    expected = query(args.native, sql)
    actual, counts = query(args.patched, sql, "filtered distinct models")
    if actual != expected or not 0 < counts["exported_rows"] < counts["weighted_rows"] == qualifying:
        raise AssertionError(f"{sql}: {actual!r} != {expected!r}, {counts}")

    # The required literal is necessary but cannot enforce piece order.
    sql = (f'SELECT COUNT(*) FROM "{directory}/hits_*.parquet" '
           """WHERE "URL" LIKE '%google%com%'""")
    expected = query(args.native, sql)
    actual, counts = query(args.patched, sql, "multi-piece LIKE")
    if actual != expected or not 0 < int(expected.splitlines()[-1]) < counts["exported_rows"] < input_rows:
        raise AssertionError(f"expected pushdown and residual filtering: {actual!r} {counts}")

    sql = (f'SELECT SUM("ResolutionWidth"), COUNT(*) FROM "{directory}/hits_*.parquet" '
           'WHERE "AdvEngineID" > 1')
    expected = query(args.native, sql)
    survivors = int(expected.splitlines()[-1].split(b",")[1])
    actual, counts = query(args.patched, sql, "integer range", total_rows=survivors)
    if actual != expected or not 0 < survivors < input_rows:
        raise AssertionError(f"expected range pushdown: {actual!r} {counts}")

    # Multiple hits can share a user. Keep ties for the secondary sort.
    sql = (f'SELECT "UserID", "WatchID" FROM "{directory}/hits_*.parquet" '
           'ORDER BY "UserID" DESC, "WatchID" LIMIT 10 OFFSET 7')
    expected = query(args.native, sql)
    actual, counts = query(args.patched, sql, "ordered page")
    if not 0 < counts["exported_rows"] < input_rows:
        raise AssertionError(f"missing candidate reduction: {counts}")
    if actual != expected:
        raise AssertionError(f"ordered page mismatch: {actual!r} != {expected!r}")

    sql = (f'SELECT "SearchPhrase" FROM "{directory}/hits_*.parquet" '
           'ORDER BY "SearchPhrase" DESC LIMIT 10 OFFSET 3')
    expected = query(args.native, sql)
    actual, counts = query(args.patched, sql, "text page")
    if actual != expected or not 0 < counts["exported_rows"] < input_rows:
        raise AssertionError(f"expected text candidates with ties: {counts}")

    sql = f'SELECT COUNT(*) {source} WHERE "RegionID" <> 0'
    expected = query(args.native, sql)
    actual, _ = query(args.patched, sql, "region count", total_rows=int(expected.splitlines()[-1]))
    if actual != expected:
        raise AssertionError(f"region count: {actual!r} != {expected!r}")

    actual, counts = query(args.patched, nonempty_sql, "nonempty count", total_rows=nonempty)
    if actual != nonempty_result:
        raise AssertionError(f"filter-only count: {actual!r} != {nonempty_result!r}, {counts}")

    # The filtered and unfiltered scans cannot reuse each other's rows.
    whole = f'SELECT SUM("ResolutionWidth") AS c FROM "{directory}/hits_*.parquet"'
    filtered = whole + """ WHERE "SearchPhrase" <> ''"""
    for lhs, rhs in ((whole, filtered), (filtered, whole)):
        sql = f"SELECT c FROM ({lhs} UNION ALL {rhs}) AS u ORDER BY c"
        if query(args.native, sql) != query(args.patched, sql):
            raise AssertionError("nonempty condition lost across reused scans")
