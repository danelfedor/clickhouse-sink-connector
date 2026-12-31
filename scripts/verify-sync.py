#!/usr/bin/env python3
"""Read-only row counts and bounded samples for MySQL -> ClickHouse replication.

python3 scripts/verify-sync.py source:replica other:replica2 --report /tmp/sync.json
Set MYSQL_HOST, MYSQL_PORT, MYSQL_USER, MYSQL_PASSWORD and CLICKHOUSE_* (native
port). Run against quiescent tables after replication catches up. No row values,
query text, connection arguments or exception messages are written to the report.
"""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
import os
from pathlib import Path
import struct
import sys
import tempfile
import time

import pymysql
from clickhouse_driver import Client


def env(name, default=None):
    return os.environ.get(name, default)


@contextmanager
def databases():
    source = pymysql.connect(host=env("MYSQL_HOST", "127.0.0.1"), port=int(env("MYSQL_PORT", 3306)),
                             user=env("MYSQL_USER", "root"), password=os.environ["MYSQL_PASSWORD"],
                             charset="utf8mb4", connect_timeout=15, read_timeout=1800, autocommit=False)
    try:
        with source.cursor() as cursor:
            # TIMESTAMP follows the session timezone. DATETIME retains its wall-clock value.
            cursor.execute("SET SESSION time_zone=%s", (env("MYSQL_TIMESTAMP_TIME_ZONE", "+00:00"),))
            cursor.execute("START TRANSACTION READ ONLY")
            target = Client(host=env("CLICKHOUSE_HOST", "127.0.0.1"), port=int(env("CLICKHOUSE_PORT", 9000)),
                            user=env("CLICKHOUSE_USER", "default"), password=os.environ["CLICKHOUSE_PASSWORD"],
                            connect_timeout=15, send_receive_timeout=1800,
                            settings={"max_threads": 2, "readonly": 1})
            try:
                yield cursor, target
            finally:
                target.disconnect()
    finally:
        source.close()


def ident(name):
    return "`" + name.replace("`", "``") + "`"


def qualified(database, table):
    return ident(database) + "." + ident(table)


def catalog(source, destination):
    with databases() as (mysql, ch):
        mysql.execute("""
            SELECT t.table_name, c.column_name, c.data_type, k.ordinal_position
            FROM information_schema.tables t
            JOIN information_schema.columns c USING (table_schema, table_name)
            LEFT JOIN information_schema.key_column_usage k
                ON k.table_schema=c.table_schema AND k.table_name=c.table_name
                AND k.column_name=c.column_name AND k.constraint_name='PRIMARY'
            WHERE t.table_schema=%s AND t.table_type='BASE TABLE'
            ORDER BY t.table_name, c.ordinal_position""", (source,))
        tables = {}
        for table, name, kind, key_pos in mysql.fetchall():
            tables.setdefault(table, []).append((name, kind.lower(), key_pos))
        targets = {table: (engine, {}) for table, engine in ch.execute(
            "SELECT name, engine FROM system.tables WHERE database=%(db)s", {"db": destination})}
        for table, name, kind in ch.execute(
                "SELECT table, name, type FROM system.columns WHERE database=%(db)s ORDER BY table, position",
                {"db": destination}):
            if table in targets:
                targets[table][1][name] = kind
    return tables, targets


def lookup(names, requested):
    if requested in names:
        return requested
    matches = [name for name in names if name.casefold() == requested.casefold()]
    if len(matches) != 1:
        raise LookupError("missing or ambiguous identifier")
    return matches[0]


def plan_checks(mappings, results):
    # Resolve every mapping before scheduling scans. Different source databases
    # can share a destination, and case folding may collapse distinct table names.
    claims = defaultdict(list)
    for source, destination in mappings:
        try:
            tables, targets = catalog(source, destination)
            if not tables:
                raise LookupError("empty database selection")
        except Exception as exc:
            results.append({"source": source, "destination": destination, "stage": "catalog",
                            "ok": False, **error_info(exc)})
            continue
        for name, columns in tables.items():
            try:
                target = lookup(targets, name.lower())
            except LookupError as exc:
                results.append({"source": source, "destination": destination, "table": name,
                                "stage": "target_table", "ok": False, **error_info(exc)})
                continue
            claims[destination, target].append((source, name, columns, targets))

    for (destination, target), entries in claims.items():
        for source, name, columns, targets in entries:
            if len(entries) > 1:
                results.append({"source": source, "destination": destination, "table": name,
                                "target_table": target, "stage": "mapping", "ok": False,
                                "error": "TargetCollision"})
            else:
                yield source, destination, name, columns, targets


TEMPORAL = {"date", "time", "datetime", "timestamp"}
DECIMAL = {"decimal", "numeric", "tinyint", "smallint", "mediumint", "int", "bigint", "year"}
BINARY = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}


def normalize(value, kind):
    if value is None:
        return None
    if kind in TEMPORAL:
        text = str(value).replace("T", " ")
        return text.rstrip("0").rstrip(".") if "." in text else text
    if kind in DECIMAL:
        return Decimal(int(value)) if isinstance(value, bool) else Decimal(str(value))
    if kind in {"float", "double", "real"}:
        # MySQL prints rounded FLOAT values. Compare at the source's binary precision.
        return struct.pack("!f" if kind == "float" else "!d", float(value))
    if kind == "bit":
        return int.from_bytes(value, "big") if isinstance(value, bytes) else int(value)
    if kind == "json":
        parsed = json.loads(value) if isinstance(value, str) else value
        return json.dumps(parsed, sort_keys=True, ensure_ascii=False)
    if isinstance(value, bytes):
        return value.hex() if kind in BINARY else value.decode("utf-8")
    return str(value)


def sample(mysql, ch, src, dst, columns, mapped, live, size, total):
    keys = sorted((pos, i) for i, (_, _, pos) in enumerate(columns) if pos)
    order = [i for _, i in keys] if keys else list(range(len(columns)))
    fields, targets = [], []
    for (name, kind, _), target in zip(columns, mapped):
        fields.append(f"CAST({ident(name)} AS CHAR)" if kind in TEMPORAL else ident(name))
        targets.append(f"toString({ident(target)})" if kind in TEMPORAL else ident(target))
    # Tables without a key use all columns as a deterministic tie breaker. Use
    # binary ordering for text to avoid differences between MySQL collations.
    mysql_order = []
    for i in order:
        name, kind, _ = columns[i]
        prefix = "" if keys or kind in TEMPORAL | DECIMAL | {"float", "double", "real", "bit"} else "BINARY "
        mysql_order.append(prefix + ident(name))
    n = min(size, total)
    first = (n + 1) // 2 if keys and total > n else n
    rows = []
    for direction, limit in (("ASC", first), ("DESC", n - first)):
        if limit:
            sorting = ", ".join(f"{key} {direction}" for key in mysql_order)
            mysql.execute(f"SELECT {', '.join(fields)} FROM {src} ORDER BY {sorting} LIMIT {limit}")
            rows.extend(mysql.fetchall())
    if len(rows) != n:
        raise RuntimeError("source changed while sampling")
    params = {}
    sql = f"SELECT {', '.join(targets)} FROM {dst} WHERE {live}"
    if keys:
        # Fetch exactly the sampled keys, even when source and target sort text differently.
        names = ", ".join(ident(mapped[i]) for i in order)
        def key_value(row, i):
            value = row[i]
            if isinstance(value, bytes):
                return normalize(value, columns[i][1])
            return value
        values = [tuple(key_value(row, i) for i in order) for row in rows]
        params["keys"] = tuple(key[0] if len(key) == 1 else key for key in values)
        sql = sql.replace("%", "%%") + f" AND ({names.replace('%', '%%')}) IN %(keys)s"
    elif total > n:
        sql += " ORDER BY " + ", ".join(ident(mapped[i]) + " ASC NULLS FIRST" for i in order)
    actual = ch.execute(sql + f" LIMIT {n + 1 if keys else n}", params or None)

    def canonical(row):
        return tuple(normalize(value, kind) for value, (_, kind, _) in zip(row, columns))

    expected = Counter(map(canonical, rows))
    received = Counter(map(canonical, actual))
    return {"sampled": n, "sample_received": len(actual), "sample_matched": sum((expected & received).values()),
            "sample_method": "primary_key" if keys else "all_columns"}


def verify_time_columns(mysql, ch, src, dst, columns, mapped, live):
    """Compare TIME values per primary key. For keyless tables compare the full multiset."""
    indexes = [i for i, (_, kind, _) in enumerate(columns) if kind == "time"]
    if not indexes:
        return {}
    keys = [i for i, (_, _, pos) in enumerate(columns) if pos]
    fields = list(dict.fromkeys(keys + indexes))

    def projection(i, target):
        name, kind, _ = columns[i]
        field = ident(mapped[i] if target else name)
        if kind in TEMPORAL:
            return f"toString({field})" if target else f"CAST({field} AS CHAR)"
        return field

    def normalized(row):
        return tuple(normalize(value, columns[i][1]) for i, value in zip(fields, row))

    source_fields = ", ".join(projection(i, False) for i in fields)
    target_fields = ", ".join(projection(i, True) for i in fields)
    expected = Counter()
    non_null = Counter()
    with mysql.connection.cursor(pymysql.cursors.SSCursor) as stream:
        stream.execute(f"SELECT {source_fields} FROM {src}")
        for row in stream:
            expected[normalized(row)] += 1
            for i in indexes:
                non_null[i] += row[fields.index(i)] is not None
    source_rows = sum(expected.values())
    matched = received = 0
    for row in ch.execute_iter(f"SELECT {target_fields} FROM {dst} WHERE {live}"):
        received += 1
        key = normalized(row)
        if expected[key]:
            matched += 1
            expected[key] -= 1
            if not expected[key]:
                del expected[key]
    return {"time_columns": {columns[i][0]: non_null[i] for i in indexes},
            "time_rows": source_rows, "time_received": received, "time_matched": matched}


def error_info(exc):
    # Exception messages can contain SQL, credentials or raw business data.
    code = getattr(exc, "code", None)
    if code is None and exc.args and isinstance(exc.args[0], int):
        code = exc.args[0]
    return {"error": type(exc).__name__, "code": code if isinstance(code, int) else None}


def replica_status(ch, database, table, engine, required):
    """Check membership and the local replica's queue, including logs not fetched yet."""
    status = {"required": required, "ok": False}
    if not engine.startswith("Replicated"):
        return dict(status, reason="not_replicated")
    fields = ("active_replicas", "total_replicas", "is_readonly", "is_session_expired",
              "queue_size", "log_pointer", "log_max_index")
    rows = ch.execute(
        f"SELECT {', '.join(fields)} FROM system.replicas WHERE database=%(db)s AND table=%(table)s",
        {"db": database, "table": table})
    if len(rows) != 1:
        return dict(status, reason="missing_or_ambiguous_replica")
    status.update(zip(fields, rows[0]))
    # log_pointer is the next replication log entry to fetch. Both fields can be zero on an empty table.
    status["ok"] = (status["active_replicas"] == status["total_replicas"] == required
                    and not status["is_readonly"] and not status["is_session_expired"]
                    and status["queue_size"] == 0
                    and (status["log_max_index"] == 0 or status["log_pointer"] > status["log_max_index"]))
    return status


def verify(source, destination, name, columns, targets, size, full_time=False, require_replicas=None):
    result = {"source": source, "destination": destination, "table": name, "ok": False}
    try:
        stage = "source_count"
        with databases() as (mysql, ch):
            src = qualified(source, name)
            mysql.execute(f"SELECT count(*) FROM {src}")
            result["mysql_rows"] = mysql.fetchone()[0]
            stage = "target_table"
            target = lookup(targets, name.lower())
            result["target_table"] = target
            dst = qualified(destination, target)
            engine, names = targets[target]
            result["engine"] = engine
            # Plain MergeTree (used for keyless tables) does not support FINAL.
            live = "1"
            if engine.endswith(("ReplacingMergeTree", "CollapsingMergeTree")):
                dst += " FINAL"
                source_names = {field.casefold() for field, _, _ in columns}
                marker = next((col for col in ("__is_deleted", "is_deleted", "_is_deleted", "_sign")
                               if col in names and col not in source_names), None)
                if marker:
                    live = ident(marker) + (" > 0" if marker == "_sign" else " = 0")
            stage = "target_count"
            result["clickhouse_rows"] = ch.execute(f"SELECT count() FROM {dst} WHERE {live}")[0][0]
            stage = "target_columns"
            mapped = [lookup(names, field) for field, _, _ in columns]
            stage = "sample"
            if result["mysql_rows"]:
                result.update(sample(mysql, ch, src, dst, columns, mapped, live, size, result["mysql_rows"]))
            else:
                result.update(sampled=0, sample_received=0, sample_matched=0, sample_method="empty")
            result["ok"] = (result["mysql_rows"] == result["clickhouse_rows"] and
                            result["sampled"] == result["sample_received"] == result["sample_matched"])
            if full_time:
                stage = "full_time"
                result.update(verify_time_columns(mysql, ch, src, dst, columns, mapped, live))
                if "time_columns" in result:
                    result["ok"] &= (result["time_matched"] == result["time_rows"] ==
                                     result["time_received"] == result["mysql_rows"])
            if require_replicas is not None:
                stage = "replicas"
                result["replicas"] = replica_status(ch, destination, target, engine, require_replicas)
                result["ok"] &= result["replicas"]["ok"]
    except Exception as exc:
        result.update(ok=False, stage=stage, **error_info(exc))
    return result


def save(path, data):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as out:
        json.dump(data, out, ensure_ascii=False, indent=2)
    os.replace(out.name, path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mapping", nargs="+", metavar="SOURCE:TARGET")
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--sample-size", type=int, default=32)
    parser.add_argument("--full-time", action="store_true",
                        help="Compare all primary key and TIME tuples. Memory scales with the largest TIME table per worker.")
    parser.add_argument("--require-replicas", type=int, metavar="N",
                        help="Require exactly N active replicas per table and a healthy, caught-up local replica")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if not 1 <= args.workers <= 8 or not 1 <= args.sample_size <= 1024:
        parser.error("workers must be 1..8 and sample-size 1..1024")
    if args.require_replicas is not None and args.require_replicas < 1:
        parser.error("--require-replicas must be positive")
    mappings = [item.split(":") for item in dict.fromkeys(args.mapping)]
    if any(len(pair) != 2 or not all(pair) for pair in mappings):
        parser.error("each mapping must be SOURCE:TARGET")
    started = time.monotonic()
    report = {"started_at": datetime.now(timezone.utc).isoformat(), "complete": False, "results": []}
    if args.require_replicas is not None:
        report["require_replicas"] = args.require_replicas
    results = report["results"]
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        jobs = [pool.submit(verify, *check, args.sample_size, args.full_time, args.require_replicas)
                for check in plan_checks(mappings, results)]
        for job in as_completed(jobs):
            results.append(job.result())
            if args.report:
                save(args.report, report)
    results.sort(key=lambda item: (item["source"], item.get("table", "")))
    report.update(complete=True, ok=all(item["ok"] for item in results),
                  tables=sum("table" in item for item in results),
                  failures=sum(not item["ok"] for item in results),
                  elapsed_seconds=round(time.monotonic() - started, 2))
    for metric in ("mysql_rows", "clickhouse_rows", "sampled", "sample_matched"):
        report[metric] = sum(item.get(metric, 0) for item in results)
    if args.report:
        save(args.report, report)
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    sys.exit(main())
