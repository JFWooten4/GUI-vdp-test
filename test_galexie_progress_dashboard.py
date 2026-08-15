import json
import tempfile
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

    def test_reverse_dns_resolves_peer_ip_and_is_cached(self):
        dashboard.reverse_dns.cache_clear()
        with mock.patch.object(dashboard, "run", return_value="34.228.228.38 ec2.example.test\n") as command:
            first = dashboard.reverse_dns("34.228.228.38:11625")
            second = dashboard.reverse_dns("34.228.228.38:11625")
        self.assertEqual(first, "ec2.example.test")
        self.assertEqual(second, first)
        command.assert_called_once_with(["getent", "hosts", "34.228.228.38"], timeout=1.5)

    def test_reverse_dns_handles_missing_ptr_record(self):
        dashboard.reverse_dns.cache_clear()
        with mock.patch.object(dashboard, "run", side_effect=RuntimeError("not found")):
            self.assertEqual(dashboard.reverse_dns("192.0.2.10:11625"), "No reverse DNS")

    def test_validator_identities_reads_core_quorum_config(self):
        with tempfile.TemporaryDirectory() as temp:
            config = dashboard.Path(temp) / "stellar-core.conf"
            config.write_text(
                '[[VALIDATORS]]\nNAME = "SDF 1"\nHOME_DOMAIN = "sdf"\n'
                'PUBLIC_KEY = "GKNOWN"\nADDRESS = "core-live-a.stellar.org:11625"\n'
            )
            result = dashboard.validator_identities(config)
        self.assertEqual(result["GKNOWN"]["name"], "SDF 1")
        self.assertEqual(result["GKNOWN"]["home_domain"], "sdf")

    def test_peer_state_distinguishes_overlay_from_scp_validator(self):
        payload = {"authenticated_peers": {"inbound": None, "outbound": [
            {"id": "GKNOWN", "address": "192.0.2.1:11625", "latency": 12, "ver": "stellar-core 27.1.0"},
            {"id": "GOTHER", "address": "192.0.2.2:11625", "latency": 15, "ver": "stellar-core 28.0.0"},
        ]}}
        identities = {"GKNOWN": {"name": "SDF 1", "home_domain": "sdf", "validator_address": "core-live-a.stellar.org:11625"}}
        with mock.patch.object(dashboard, "docker_json", return_value=payload), mock.patch.object(dashboard, "reverse_dns", return_value="host.test"):
            peers = dashboard.peer_state("test-container", identities)
        self.assertEqual(peers[0]["identity"], "SDF 1")
        self.assertEqual(peers[0]["role"], "SCP validator")
        self.assertEqual(peers[1]["identity"], "Unpublished peer")
        self.assertEqual(peers[1]["role"], "Overlay connection")


if __name__ == "__main__":
    unittest.main()
