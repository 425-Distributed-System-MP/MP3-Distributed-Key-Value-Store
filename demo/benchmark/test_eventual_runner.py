import copy
import importlib.util
import json
import pathlib
import shlex
import tempfile
import types
import unittest
from unittest import mock

spec = importlib.util.spec_from_file_location("eventual_runner", pathlib.Path(__file__).with_name("run_eventual_point.py"))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class EventualRunnerTests(unittest.TestCase):
    def setUp(self):
        self.configuration = {"mode": "eventual-noRR", "N": 5, "R": 1, "W": 1,
                              "revision": "revision", "benchmark_sha256": "benchmark",
                              "server_timeout": "5s", "ring_digest": "ring"}
        self.nodes = {}
        for vm in range(1, 11):
            self.nodes[vm] = {"pid": str(100 + vm), "tmux": 0, "revision": "revision",
                              "tracked_changes": "", "server_revision": "revision",
                              "server_sha256": "server", "server_file_sha256": "server",
                              "ntp": "yes", "active": [], "saved_mode": "eventual-noRR",
                              "benchmark_sha256": "benchmark", "ring_digest": "ring",
                              "env": {"MACHINE_ID": f"machine-{vm}", "REPLICATION_FACTOR": "5",
                                      "READ_QUORUM": "1", "WRITE_QUORUM": "1",
                                      "KV_TIMEOUT": "5s", "MACHINE_PORT": "8080"}}

    def test_low_eventual_quorums_are_accepted(self):
        for quorum in [1, 2]:
            config = dict(self.configuration, R=quorum, W=quorum)
            nodes = copy.deepcopy(self.nodes)
            for node in nodes.values():
                node["env"].update(READ_QUORUM=str(quorum), WRITE_QUORUM=str(quorum))
            runner.validate_cluster(nodes, config)

    def test_rejects_wrong_mode_or_unsafe_environment(self):
        changes = [
            {"saved_mode": "strong"}, {"saved_mode": "eventual-RR"},
            {"pid": ""}, {"pid": "1\n2"}, {"tmux": 1}, {"ntp": "no"},
            {"active": ["/tmp/mp3-benchmark-other"]}, {"revision": "other"},
            {"server_revision": "old"}, {"server_file_sha256": "different"},
            {"tracked_changes": " M internal/runtime.go"},
            {"benchmark_sha256": "other"}, {"ring_digest": "other"},
        ]
        for change in changes:
            with self.subTest(change=change):
                nodes = copy.deepcopy(self.nodes)
                nodes[8].update(change)
                with self.assertRaises(RuntimeError):
                    runner.validate_cluster(nodes, self.configuration)
        nodes = copy.deepcopy(self.nodes)
        nodes[8]["env"]["READ_QUORUM"] = "3"
        with self.assertRaises(RuntimeError):
            runner.validate_cluster(nodes, self.configuration)
        with self.assertRaises(RuntimeError):
            runner.validate_cluster(self.nodes, dict(self.configuration, mode="strong"))

    def test_restarts_require_new_snapshot(self):
        baseline = {vm: node["pid"] for vm, node in self.nodes.items()}
        nodes = copy.deepcopy(self.nodes)
        nodes[3]["pid"] = "999"
        with self.assertRaisesRegex(RuntimeError, "restarted"):
            runner.validate_cluster(nodes, self.configuration, baseline)

    def test_prepare_records_new_configuration_and_refuses_overwrite(self):
        args = types.SimpleNamespace(run="eventual-test", read_quorum=1, write_quorum=1)
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory) / args.run
            with mock.patch.object(runner, "health", side_effect=lambda vm: (vm, self.nodes[vm])):
                runner.prepare(args, root)
                with self.assertRaises(RuntimeError):
                    runner.prepare(args, root)
            config = json.loads((root / "configuration.json").read_text())
            nodes = json.loads((root / "preflight.json").read_text())
            self.assertEqual((config["mode"], config["R"], config["W"]), ("eventual-noRR", 1, 1))
            self.assertEqual(len(nodes), 10)

    def test_measurement_requires_complete_matching_preload(self):
        manifest = {"complete": True, "verified_keys": 100000, "verified_replica_copies": 500000,
                    "ring_digest": "ring", "settings": {"requested_keys": 100000,
                    "value_bytes": 1024, "prefix": "bench", "seed": 425}}
        runner.validate_preload(manifest, self.configuration)
        for key, value in [("complete", False), ("verified_keys", 13877),
                           ("verified_replica_copies", 300000), ("ring_digest", "old")]:
            with self.subTest(key=key):
                with self.assertRaises(RuntimeError):
                    runner.validate_preload(dict(manifest, **{key: value}), self.configuration)

    def test_strong_result_directory_is_rejected_before_ssh(self):
        with mock.patch("sys.argv", ["runner", "--prepare", "--run", "strong-r1",
                                     "--read-quorum", "1", "--write-quorum", "1"]):
            with mock.patch.object(runner, "health") as health:
                with self.assertRaisesRegex(RuntimeError, "eventual-"):
                    runner.main()
                health.assert_not_called()

    def test_deploy_idle_check_rejects_active_strong_client(self):
        def remote(vm, command):
            return json.dumps(["/tmp/mp3-benchmark-f12c81a --run-id strong-c1-r2"] if vm == 5 else [])
        with mock.patch.object(runner, "remote", side_effect=remote):
            with self.assertRaisesRegex(RuntimeError, "workloads are still running"):
                runner.check_idle()
        with mock.patch.object(runner, "remote", return_value="[]"):
            runner.check_idle()

    def test_remote_health_and_cancel_payloads_compile_without_ssh(self):
        def inspect_health(vm, command):
            executable, option, source = shlex.split(command)
            self.assertEqual((executable, option), ("python3", "-c"))
            compile(source, "remote-health", "exec")
            self.assertNotIn("capture-pane", source)
            return json.dumps(self.nodes[vm])
        with mock.patch.object(runner, "remote", side_effect=inspect_health):
            vm, result = runner.health(1)
            self.assertEqual((vm, result["saved_mode"]), (1, "eventual-noRR"))
        def inspect_cancel(vm, command):
            source = shlex.split(command)[2]
            compile(source, "remote-cancel", "exec")
            self.assertIn('args[0]==b"/tmp/mp3-benchmark-eventual"', source)
            self.assertIn("bytes([0])", source)
            return ""
        process = mock.Mock()
        process.poll.return_value = None
        with mock.patch.object(runner, "remote", side_effect=inspect_cancel) as remote:
            runner.stop_clients([(1, process, None)], "eventual-test-c1-r1")
            remote.assert_called_once()


if __name__ == "__main__":
    unittest.main()
