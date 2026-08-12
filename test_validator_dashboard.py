import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import validator_dashboard as dashboard


class DashboardMetricsTests(unittest.TestCase):
    def test_human_bytes(self):
        self.assertEqual(dashboard._human_bytes(0), "0 B")
        self.assertEqual(dashboard._human_bytes(1536), "1.5 KiB")

    def test_walk_batches_counts_only_compressed_xdr(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "partition").mkdir()
            (root / "partition" / "one.xdr.zst").write_bytes(b"1234")
            (root / "ignore.txt").write_text("no")
            result = dashboard._walk_batches(root)
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["bytes"], 4)
        self.assertIsNone(result["error"])

    def test_checkpoint_reads_exporter_state(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / ".metadata-exporter-state.json").write_text(json.dumps({"last_exported_ledger": 123456}))
            result = dashboard._checkpoint(root)
        self.assertEqual(result["last_ledger"], 123456)

    def test_core_status_normalizes_payload(self):
        payload = json.dumps({"info": {"state": "Synced!", "ledger": {"num": 99}, "peers": {"authenticated_count": 6}}}).encode()
        response = mock.MagicMock()
        response.__enter__.return_value = response
        response.__exit__.return_value = None
        response.read.return_value = payload
        with mock.patch("urllib.request.urlopen", return_value=response):
            result = dashboard._core_status("http://example.test/info")
        self.assertTrue(result["synced"])
        self.assertEqual(result["ledger"], 99)
        self.assertEqual(result["peers"], 6)

    def test_container_status_includes_restart_count(self):
        completed = mock.MagicMock(returncode=0, stdout='{"Status":"running","Running":true,"Error":""}|3\n', stderr="")
        with mock.patch("subprocess.run", return_value=completed):
            result = dashboard._container_status("stellar-galexie")
        self.assertTrue(result["running"])
        self.assertEqual(result["status"], "running")
        self.assertEqual(result["restarts"], 3)

    def test_collector_caches_slow_storage_metrics(self):
        settings = dashboard.Settings()
        collector = dashboard.SnapshotCollector(settings)
        core = {"online": True, "state": "Synced!", "synced": True, "ledger": 9, "peers": 2, "error": None}
        process = {"running": True, "pid": 10, "command": "exporter", "error": None}
        batch = {"count": 1, "bytes": 10, "newest": 0, "error": None}
        disk = {"path": "/tmp", "total": 100, "used": 1, "free": 99, "percent": 1, "error": None}
        with (
            mock.patch.object(dashboard, "_core_status", return_value=core),
            mock.patch.object(dashboard, "_find_process", return_value=process),
            mock.patch.object(dashboard, "_checkpoint", return_value={"last_ledger": 8, "error": None}),
            mock.patch.object(dashboard, "_container_status", return_value={"found": True}) as container,
            mock.patch.object(dashboard, "_walk_batches", return_value=batch) as batches,
            mock.patch.object(dashboard, "_disk_status", return_value=disk) as disks,
        ):
            collector.collect()
            collector.collect()
        self.assertEqual(container.call_count, 1)
        self.assertEqual(batches.call_count, 3)
        self.assertEqual(disks.call_count, 2)


if __name__ == "__main__":
    unittest.main()
