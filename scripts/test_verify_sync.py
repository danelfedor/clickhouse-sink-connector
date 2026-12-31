import importlib
import unittest
from unittest.mock import MagicMock, patch

verify_sync = importlib.import_module("verify-sync")


class VerifySyncTest(unittest.TestCase):
    def test_bit_representations(self):
        normalize = verify_sync.normalize
        self.assertEqual(normalize(b"\x01", "bit"), normalize(True, "bit"))
        self.assertEqual(normalize(b"\x01\x00", "bit"), normalize(256, "bit"))
        self.assertNotEqual(normalize(b"\x00", "bit"), normalize(None, "bit"))

    def test_full_time_compares_values_per_key_and_preserves_null(self):
        columns = [("id", "int", 1), ("duration", "time", None)]
        mysql, ch = MagicMock(), MagicMock()
        stream = mysql.connection.cursor.return_value.__enter__.return_value
        stream.__iter__.return_value = [(1, None), (2, "17:00:00"), (3, "-30:00:00.120000")]
        ch.execute_iter.return_value = [(3, "-30:00:00.12"), (2, None), (1, "17:00:00")]
        result = verify_sync.verify_time_columns(mysql, ch, "s", "t", columns, ["id", "duration"], "1")
        self.assertEqual(3, result["time_rows"])
        self.assertEqual(1, result["time_matched"])
        self.assertEqual({"duration": 2}, result["time_columns"])

    def test_keyless_tables_keep_duplicates_and_skip_final(self):
        mysql, ch = MagicMock(), MagicMock()
        mysql.fetchone.return_value = (2,)
        mysql.fetchall.return_value = [(1,), (1,)]
        ch.execute.side_effect = [[(2,)], [(1,), (2,)]]
        with patch.object(verify_sync, "databases") as databases:
            databases.return_value.__enter__.return_value = (mysql, ch)
            result = verify_sync.verify("src", "dst", "events", [("id", "int", None)],
                                        {"events": ("MergeTree", {"id": "Int32"})}, 32)
        self.assertFalse(result["ok"])
        self.assertEqual(1, result["sample_matched"])
        for call in ch.execute.call_args_list:
            self.assertNotIn("FINAL", call.args[0])

    def test_replicated_mergetree_checks_replica_status_without_final(self):
        mysql, ch = MagicMock(), MagicMock()
        mysql.fetchone.return_value = (1,)
        mysql.fetchall.return_value = [(1,)]
        for active in (1, 2):
            with self.subTest(active=active), patch.object(verify_sync, "databases") as databases:
                databases.return_value.__enter__.return_value = (mysql, ch)
                ch.execute.side_effect = [[(1,)], [(1,)], [(active, 2, 0, 0, 0, 11, 10)]]
                result = verify_sync.verify("src", "dst", "Events", [("id", "int", None)],
                                            {"events": ("ReplicatedMergeTree", {"id": "Int32"})}, 32,
                                            require_replicas=2)
                self.assertEqual(active == 2, result["ok"])
                self.assertEqual(active, result["replicas"]["active_replicas"])
                sql, params = ch.execute.call_args.args
                self.assertIn("FROM system.replicas", sql)
                self.assertEqual({"db": "dst", "table": "events"}, params)
        for call in ch.execute.call_args_list:
            self.assertNotIn("FINAL", call.args[0])

    def test_unhealthy_or_missing_replicas_fail(self):
        ch = MagicMock()
        for rows in ([], [(2, 3, 0, 0, 0, 11, 10)], [(2, 2, 1, 0, 0, 11, 10)],
                     [(2, 2, 0, 1, 0, 11, 10)], [(2, 2, 0, 0, 1, 11, 10)],
                     [(2, 2, 0, 0, 0, 10, 10)]):
            with self.subTest(rows=rows):
                ch.execute.return_value = rows
                self.assertFalse(verify_sync.replica_status(ch, "dst", "t", "ReplicatedReplacingMergeTree", 2)["ok"])
        ch.execute.return_value = [(2, 2, 0, 0, 0, 0, 0)]
        self.assertTrue(verify_sync.replica_status(ch, "dst", "t", "ReplicatedMergeTree", 2)["ok"])
        self.assertFalse(verify_sync.replica_status(ch, "dst", "t", "ReplacingMergeTree", 2)["ok"])

    def test_full_scan_failure_does_not_pass_or_print_data(self):
        mysql, ch = MagicMock(), MagicMock()
        mysql.fetchone.return_value = (0,)
        ch.execute.return_value = [(0,)]
        ch.execute_iter.side_effect = RuntimeError("private value")
        with patch.object(verify_sync, "databases") as databases:
            databases.return_value.__enter__.return_value = (mysql, ch)
            result = verify_sync.verify("src", "dst", "events", [("t", "time", None)],
                                        {"events": ("MergeTree", {"t": "Time"})}, 32, full_time=True)
        self.assertFalse(result["ok"])
        self.assertEqual("full_time", result["stage"])
        self.assertNotIn("private value", str(result))
