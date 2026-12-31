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
