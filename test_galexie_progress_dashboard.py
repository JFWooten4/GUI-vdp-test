import json
import unittest
from unittest import mock

import galexie_progress_dashboard as dashboard


class GalexieProgressTests(unittest.TestCase):
    def test_parse_size_handles_docker_units(self):
        self.assertEqual(dashboard.parse_size("1.5GiB"), 1.5 * 1024**3)
        self.assertEqual(dashboard.parse_size("30.5GB"), 30.5 * 1024**3)

    def test_human_duration(self):
        self.assertEqual(dashboard.human_duration(90061), "1d 1h")
        self.assertEqual(dashboard.human_duration(0), "calculating")

    def test_core_state_extracts_exact_progress(self):
        payload = {"info": {
            "state": "Catching up",
            "ledger": {"num": 1_640_191, "version": 1},
            "peers": {"authenticated_count": 4},
            "status": ["Catching up to ledger 63942911: Download & apply checkpoints: "
                       "num checkpoints left to apply:973480 (2% done)"],
        }}
        with mock.patch.object(dashboard, "docker_json", return_value=payload):
            result = dashboard.core_state("test-container")
        self.assertEqual(result["ledger"], 1_640_191)
        self.assertEqual(result["target"], 63_942_911)
        self.assertEqual(result["checkpoints_left"], 973_480)
        self.assertEqual(result["protocol"], 1)

    def test_recent_activity_reads_docker_stderr(self):
        log = ('time="2026-08-15T06:29:05Z" level=info '
               'msg="History: Selected archive SDF 1 to download transactions.xdr.gz"\n'
               'time="2026-08-15T06:29:06Z" level=info '
               'msg="Uploaded batch.xdr.zst successfully"\n')
        completed = mock.MagicMock(returncode=0, stdout="", stderr=log)
        with mock.patch("subprocess.run", return_value=completed):
            result = dashboard.recent_activity("test-container")
        self.assertEqual(result["archives"], ["SDF 1"])
        self.assertEqual(result["events"][0]["kind"], "write")


if __name__ == "__main__":
    unittest.main()
