import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch, mock_open

from db import clickhouse as client
from db_compare import clickhouse_table_checksum as ch
from db_compare import clickhouse_table_count as count
from db_compare import mysql_table_checksum as mysql


class ChecksumTest(unittest.TestCase):
    def setUp(self):
        ch.args = SimpleNamespace(clickhouse_database="test", new_rmt=None,
                                  sign_column=None, exclude_columns=None,
                                  debug_output=True, debug_limit=None, json_rows=True,
                                  hex_columns=[], max_datetime_value="9999-12-31 23:59:59.999999")

    def test_live_rows_and_name_collision(self):
        engine = "ReplicatedReplacingMergeTree('/path,a', '{replica}', _version, __is_deleted)"
        excluded, predicate = ch.metadata_columns(engine, {"id", "is_deleted", "__is_deleted", "_version"})
        self.assertEqual({"_version", "__is_deleted"}, excluded)
        sql, = ch.select_table_statements("demo", "id, is_deleted", "id=1 OR id=2", predicate, engine)
        self.assertIn("final where (id=1 OR id=2) and `__is_deleted` = 0", sql)

    def test_plain_mergetree_retains_business_columns_until_overridden(self):
        metadata = ([("id", "Int32", 0, 0), ("is_deleted", "UInt8", 0, 0),
                     ("_version", "UInt64", 0, 0)], "MergeTree ORDER BY tuple()")
        for debug_output in (True, False):
            ch.args.debug_output = debug_output
            ch.args.json_rows = debug_output
            for columns, marker in [(None, None), (["_version,is_deleted"], "is_deleted")]:
                ch.args.exclude_columns = columns
                ch.args.sign_column = marker
                with patch.object(ch, "table_metadata", return_value=metadata):
                    select, predicate, engine = ch.get_table_checksum_query(None, "demo")
                sql, = ch.select_table_statements("demo", select, None, predicate, engine)
                self.assertNotIn(" final ", sql.lower())
                self.assertIn('toString("id")', select)
                if columns is None:
                    self.assertIn('toString("is_deleted")', select)
                    self.assertIn('toString("_version")', select)
                    self.assertEqual(predicate, "")
                else:
                    self.assertNotIn("is_deleted", select)
                    self.assertNotIn("_version", select)
                    self.assertIn("`is_deleted` = 0", sql)

    def test_plain_mergetree_counts_all_rows_unless_marker_is_explicit(self):
        metadata = ([("id",), ("is_deleted",)], "ReplicatedMergeTree('/path', '{replica}') ORDER BY tuple()")
        for marker in (None, "is_deleted"):
            count.args = SimpleNamespace(sign_column=marker, new_rmt=None, ignore_tables_regex=None,
                                         include_partitions_regex=None, clickhouse_database="test", where=None)
            with patch.object(count, "get_connection", return_value=Mock()), \
                    patch.object(count, "table_metadata", return_value=metadata), \
                    patch.object(count, "execute_sql", return_value=([(7,)], 1)) as execute:
                count.calculate_table_count("demo", "id", "user", "pass")
            expected = "select count(*) from `test`.`demo`" + (" where `is_deleted` = 0" if marker else "")
            self.assertEqual(expected, execute.call_args.args[1])

    def test_sign_does_not_hide_business_column(self):
        excluded, predicate = ch.metadata_columns("ReplacingMergeTree(_version)", {"_version", "_sign", "is_deleted"})
        self.assertEqual({"_version", "_sign"}, excluded)
        self.assertEqual("`_sign` > 0", predicate)
        self.assertEqual("`sign` > 0", ch.metadata_columns(
            "ReplicatedCollapsingMergeTree('/path', '{replica}', sign)", {"id", "sign"})[1])

    def test_export_retains_null_and_field_boundaries(self):
        rows = [(None, "", "a#b", "c"), ("", None, "a", "b#c")]
        output = mock_open()
        with patch("builtins.open", output), patch.object(ch, "get_connection", return_value=Mock()), \
                patch.object(ch, "execute_sql", return_value=(rows, len(rows))):
            ch.compute_checksum("demo", "user", "pass", ["select"])
        lines = [call.args[0] for call in output().write.call_args_list]
        self.assertEqual(['[null, "", "a#b", "c"]\n', '["", null, "a", "b#c"]\n'], lines)

    def test_debug_export_only_selects_requested_data(self):
        mysql.args = SimpleNamespace(mysql_database="source", debug_limit=None, debug_output=True, json_rows=True)
        statements = mysql.select_table_statements("order", "`id`, `date`", "id=1")
        self.assertEqual(["set names utf8mb4", "select `id`, `date` from `source`.`order` where id=1"], statements)

    def test_missing_metadata_fails(self):
        with patch.object(client, "execute_sql", return_value=([], 0)):
            with self.assertRaisesRegex(ValueError, "Missing ClickHouse table"):
                ch.get_table_checksum_query(None, "missing")
        mysql.args = SimpleNamespace(mysql_database="source", min_date_value="1900-01-01",
                                     min_datetime_value="0001-01-01", max_date_value="2299-12-31",
                                     max_datetime_value="9999-12-31 23:59:59")
        connection = Mock()
        connection.exec_driver_sql.return_value.mappings.return_value = []
        with self.assertRaisesRegex(ValueError, "Missing MySQL table"):
            mysql.get_table_checksum_query("missing", connection, "hex")

    def test_sign_and_explicit_overrides(self):
        self.assertEqual(({"_sign", "_version"}, "`_sign` > 0"),
                         ch.metadata_columns("ReplacingMergeTree(_version)", {"id", "_sign"}))
        ch.args.sign_column = "deleted"
        ch.args.new_rmt = ch.boolean_option("True")
        ch.args.exclude_columns = ["ver,deleted", "_sign"]
        self.assertEqual(({"ver", "deleted", "_sign"}, "`deleted` = 0"),
                         ch.metadata_columns("", {"deleted"}))
        self.assertFalse(ch.boolean_option("False"))
        with self.assertRaises(ValueError):
            ch.metadata_columns("", {"id"})

    def test_no_wc_does_not_require_result_cursor(self):
        mysql.args = SimpleNamespace(no_wc=True)
        self.assertEqual(["products"], mysql.get_tables_from_regexp(None, "products"))

    def test_count_without_partition_filter_runs_once(self):
        count.args = SimpleNamespace(sign_column=None, new_rmt=None, ignore_tables_regex=None, include_partitions_regex=None,
                                     clickhouse_database="test", where=None)
        with patch.object(count, "get_connection", return_value=Mock()), \
                patch.object(count, "table_metadata", return_value=([("id",)], "ReplacingMergeTree(_version)")), \
                patch.object(count, "execute_sql", return_value=([(7,)], 1)) as execute:
            count.calculate_table_count("demo", "id", "user", "pass")
        execute.assert_called_once()
        self.assertEqual("select count(*) from `test`.`demo` final", execute.call_args.args[1])


    def test_count_filters_tombstones_and_keeps_where_grouped(self):
        count.args = SimpleNamespace(sign_column=None, new_rmt=None, ignore_tables_regex=None, include_partitions_regex=None,
                                     clickhouse_database="test", where="id=1 OR id=2")
        metadata = ([("id",), ("_sign",)], "ReplacingMergeTree(_version)")
        with patch.object(count, "get_connection", return_value=Mock()), \
                patch.object(count, "table_metadata", return_value=metadata), \
                patch.object(count, "execute_sql", return_value=([(2,)], 1)) as execute:
            count.calculate_table_count("demo", "id", "user", "pass")
        self.assertIn("where `_sign` > 0 and (id=1 OR id=2)", execute.call_args.args[1])


class CompareScriptTest(unittest.TestCase):
    def test_comparison_exit_status_and_isolation(self):
        script = Path(__file__).resolve().parents[3] / "tests/diff_datatypes_lightweight_data.sh"
        with tempfile.TemporaryDirectory() as tmp:
            # Replace only the exporters. Exercise real temporary files, sort, diff and exit status.
            exporter = Path(tmp) / "python3"
            exporter.write_text("""#!/usr/bin/env bash
set -eu
if [[ $2 == db_compare.mysql_table_checksum ]]; then
    if [[ $MODE == empty ]]; then touch out.Demo.mysql.txt; exit 0; fi
    if [[ $MODE != none ]]; then printf 'b\\na\\na\\n' > out.Demo.mysql.txt; fi
else
    case "$MODE" in
        same) printf 'a\\nb\\na\\n' > out.demo.ch.txt ;;
        duplicate) printf 'a\\nb\\n' > out.demo.ch.txt ;;
        empty) touch out.demo.ch.txt ;;
        error) exit 7 ;;
    esac
fi
""")
            exporter.chmod(0o755)
            stale = Path(tmp) / "out.demo.ch.txt"
            stale.write_text("a\na\nb\n")
            for mode, success in [("same", True), ("empty", True), ("duplicate", False), ("missing", False),
                                  ("none", False), ("error", False)]:
                with self.subTest(mode=mode):
                    env = dict(os.environ, MODE=mode, PATH=tmp + os.pathsep + os.environ["PATH"])
                    result = subprocess.run([script], cwd=tmp, env=env, capture_output=True)
                    self.assertEqual(result.returncode == 0, success, result.stderr)
            self.assertEqual(stale.read_text(), "a\na\nb\n")


if __name__ == "__main__":
    unittest.main()
