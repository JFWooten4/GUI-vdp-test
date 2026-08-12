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

    def test_human_duration(self):
        self.assertEqual(dashboard._human_duration(90), "1m")
        self.assertEqual(dashboard._human_duration(90061), "1d 1h")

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
        payload = json.dumps({"info": {
            "state": "Synced!", "ledger": {"num": 99, "age": 2},
            "peers": {"authenticated_count": 6}, "protocol_version": 27,
            "quorum": {"node": "GTEST", "qset": {"phase": "EXTERNALIZE"}},
        }}).encode()
        response = mock.MagicMock()
        response.__enter__.return_value = response
        response.__exit__.return_value = None
        response.read.return_value = payload
        with mock.patch("urllib.request.urlopen", return_value=response):
            result = dashboard._core_status("http://example.test/info")
        self.assertTrue(result["synced"])
        self.assertEqual(result["ledger"], 99)
        self.assertEqual(result["peers"], 6)
        self.assertEqual(result["node_id"], "GTEST")
        self.assertEqual(result["protocol"], 27)

    def test_peer_status_normalizes_directions(self):
        payload = json.dumps({
            "authenticated_peers": {
                "inbound": [{"id": "GIN", "address": "10.0.0.1:1", "latency": 12, "elapsed": 80, "ver": "stellar-core 27", "flow_control": {"peer_capacity": 99}}],
                "outbound": [{"id": "GOUT", "address": "10.0.0.2:2", "latency": 20, "elapsed": 90, "ver": "stellar-core 26"}],
            },
            "pending_peers": {"inbound": None, "outbound": ["10.0.0.3:3"]},
        }).encode()
        response = mock.MagicMock()
        response.__enter__.return_value = response
        response.__exit__.return_value = None
        response.read.return_value = payload
        with mock.patch("urllib.request.urlopen", return_value=response):
            result = dashboard._peer_status("http://example.test/info")
        self.assertEqual(len(result["authenticated"]), 2)
        self.assertEqual(result["authenticated"][0]["direction"], "inbound")
        self.assertEqual(result["authenticated"][0]["capacity"], 99)
        self.assertEqual(result["pending"], 1)

    def test_transaction_status_selects_operational_metrics(self):
        payload = json.dumps({"metrics": {
            "overlay.flood.relevant-txs": {"1_min_rate": 42.5, "5_min_rate": 40.0},
            "ledger.transaction.apply": {"count": 1000, "95%": 1.25},
            "ledger.transaction.count": {"mean": 300.5, "100%": 450},
            "overlay.recv-transaction.count": {"count": 1200},
            "herder.pending-txs.age0": {"count": 4},
            "herder.pending-soroban-txs.age1": {"count": 3},
        }}).encode()
        response = mock.MagicMock()
        response.__enter__.return_value = response
        response.__exit__.return_value = None
        response.read.return_value = payload
        with mock.patch("urllib.request.urlopen", return_value=response):
            result = dashboard._transaction_status("http://example.test/info")
        self.assertEqual(result["rate_1m"], 42.5)
        self.assertEqual(result["pending"], 7)
        self.assertEqual(result["applied_total"], 1000)

    def test_log_observer_tracks_catchup_and_observation_mode(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            config = root / "stellar-core.cfg"
            log = root / "stellar-core.log"
            config.write_text("NODE_IS_VALIDATOR=false\nCATCHUP_COMPLETE=false\nCATCHUP_RECENT=64\n")
            log.write_text(
                "2026-08-12T14:00:00.000 GTEST [History INFO] Starting catchup with configuration:\n"
                "2026-08-12T14:00:01.000 GTEST [History INFO] Catching up to ledger 63919231: downloading and verifying buckets: 18/36 (50%)\n"
                "2026-08-12T14:00:02.000 GTEST [History ERROR] Failed to download ledger checkpoint from archive bad-one: retry\n"
                "2026-08-12T14:00:03.000 GTEST [History INFO] Local ledger header 63919115 matches archive good-one\n"
                "2026-08-12T14:00:04.000 GTEST [Ledger INFO] Changing state LM_CATCHING_UP_STATE -> LM_SYNCED_STATE\n"
                "2026-08-12T14:00:05.000 GTEST [History INFO] Catchup finished\n"
            )
            settings = dashboard.Settings(core_log=log, core_config=config)
            observer = dashboard.CoreLogObserver(settings)
            core = {"state": "Synced!", "status_detail": "", "synced": True}
            result = observer.collect(core, {"bucketlist_bytes": 100, "archive_bytes": 20})
            again = observer.collect(core, {})
        self.assertEqual(result["mode"], "Observation")
        self.assertEqual(result["catchup_policy"], "Recent 64 ledgers")
        self.assertEqual(result["phase"], "Following network")
        self.assertEqual(result["catchup_runs"], 1)
        self.assertEqual(again["catchup_runs"], 1)
        self.assertEqual(result["archive_failures"], 1)
        self.assertEqual(result["archive_successes"], 1)
        self.assertTrue(result["last_finished"])

    def test_log_observer_exposes_active_reconstruction_progress(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            config = root / "stellar-core.cfg"
            log = root / "stellar-core.log"
            config.write_text("NODE_IS_VALIDATOR=false\nCATCHUP_COMPLETE=true\n")
            log.write_text(
                "2026-08-12T14:00:00.000 GTEST [History INFO] Catching up to ledger 1000: Applying buckets 75%. Currently on level 9\n"
            )
            observer = dashboard.CoreLogObserver(dashboard.Settings(core_log=log, core_config=config))
            result = observer.collect({"state": "Catching up", "status_detail": "", "synced": False}, {})
        self.assertEqual(result["phase"], "State reconstruction")
        self.assertEqual(result["progress"], 75)
        self.assertTrue(result["active"])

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
        collector._log_observer.collect = mock.MagicMock(return_value={"phase": "Following network"})
        core = {"online": True, "state": "Synced!", "synced": True, "ledger": 9, "peers": 2, "error": None}
        process = {"running": True, "pid": 10, "command": "exporter", "error": None}
        batch = {"count": 1, "bytes": 10, "newest": 0, "error": None}
        disk = {"path": "/tmp", "total": 100, "used": 1, "free": 99, "percent": 1, "error": None}
        with (
            mock.patch.object(dashboard, "_core_status", return_value=core),
            mock.patch.object(dashboard, "_peer_status", return_value={"online": True}),
            mock.patch.object(dashboard, "_transaction_status", return_value={"online": True}),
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
