import copy
import importlib.util
import json
import os
import pathlib
import shlex
import tempfile
import types
import unittest
from unittest import mock

spec = importlib.util.spec_from_file_location("readrepair_runner", pathlib.Path(__file__).with_name("run_readrepair_point.py"))
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class ReadRepairRunnerTests(unittest.TestCase):
    def setUp(self):
        self.configuration = {"mode": "eventual-noRR", "N": 5, "R": 1, "W": 1,
                              "revision": "revision", "benchmark_sha256": "benchmark",
                              "server_timeout": "5s", "client_timeout": "10s", "ring_digest": "ring",
                              "binary": runner.BINARY, **runner.PROFILE}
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

    def test_accepts_both_modes_but_requires_r1w1_hotspot(self):
        for mode in runner.MODES:
            config = dict(self.configuration, mode=mode)
            nodes = copy.deepcopy(self.nodes)
            for node in nodes.values():
                node["saved_mode"] = mode.lower()
            runner.validate_cluster(nodes, config)
        for change in [{"R": 2}, {"W": 2}, {"prefix": "bench"}, {"hot_probability": .5},
                       {"hot_keys": 9}, {"workload": "uniform"}, {"client_timeout": "5s"}]:
            with self.subTest(change=change):
                with self.assertRaises(RuntimeError):
                    runner.validate_configuration(dict(self.configuration, **change))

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
        args = types.SimpleNamespace(run="readrepair-test", mode="eventual-noRR", rpc_timeout="10s")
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
                    "value_bytes": 1024, "prefix": "rrbench", "seed": 425}}
        runner.validate_preload(manifest, self.configuration)
        for key, value in [("complete", False), ("verified_keys", 13877),
                           ("verified_replica_copies", 300000), ("ring_digest", "old")]:
            with self.subTest(key=key):
                with self.assertRaises(RuntimeError):
                    runner.validate_preload(dict(manifest, **{key: value}), self.configuration)

    def test_strong_result_directory_is_rejected_before_ssh(self):
        with mock.patch("sys.argv", ["runner", "--prepare", "--run", "strong-r1",
                                     "--mode", "eventual-noRR"]):
            with mock.patch.object(runner, "health") as health:
                with self.assertRaisesRegex(RuntimeError, "readrepair-"):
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
            self.assertIn('args[0]==b"/tmp/mp3-benchmark-readrepair"', source)
            self.assertIn("bytes([0])", source)
            return ""
        process = mock.Mock()
        process.poll.return_value = None
        with mock.patch.object(runner, "remote", side_effect=inspect_cancel) as remote:
            runner.stop_clients([(1, process, None)], "readrepair-test-r1")
            remote.assert_called_once()

    def test_ten_clients_and_artifact_collection_on_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory) / "demo/test-results/readrepair-test"
            root.mkdir(parents=True)
            (root / "configuration.json").write_text(json.dumps(self.configuration))
            (root / "preflight.json").write_text(json.dumps([{"vm": vm, "pid": node["pid"]} for vm, node in self.nodes.items()]))
            manifest = {"complete": True, "verified_keys": 100000, "verified_replica_copies": 500000,
                        "ring_digest": "ring", "settings": {"requested_keys": 100000,
                        "value_bytes": 1024, "prefix": "rrbench", "seed": 425}}
            (root / "preload-manifest.json").write_text(json.dumps(manifest))
            (root / "smoke").mkdir()
            (root / "smoke/metadata.json").write_text(json.dumps({"valid": True, "clients": 10}))
            commands = []
            def launch(command, **kwargs):
                commands.append(command)
                process = mock.Mock()
                process.poll.return_value = 1 if command[-2] == "vm8" else 0
                return process
            previous = os.getcwd()
            os.chdir(directory)
            try:
                with mock.patch("sys.argv", ["runner", "--run", "readrepair-test", "--point", "r1"]), \
                     mock.patch.object(runner, "check_cluster", return_value=self.nodes), \
                     mock.patch.object(runner, "remote", return_value="READY: clients=1"), \
                     mock.patch.object(runner.subprocess, "Popen", side_effect=launch), \
                     mock.patch.object(runner.time, "sleep"), \
                     mock.patch.object(runner, "stop_clients") as stop, \
                     mock.patch.object(runner, "collect_artifacts", return_value=[]) as collect:
                    with self.assertRaisesRegex(RuntimeError, "benchmark client failure"):
                        runner.main()
                    self.assertEqual(len(commands), 10)
                    for command in commands:
                        self.assertIn("-workload hotspot -hot-keys 10 -hot-probability 0.99", command[-1])
                        self.assertIn("-prefix rrbench", command[-1])
                        self.assertIn("-clients 1", command[-1])
                    stop.assert_called_once()
                    collect.assert_called_once()
                self.assertFalse(json.loads((root / "r1/metadata.json").read_text())["valid"])
            finally:
                os.chdir(previous)

    def test_rejects_client_counts_other_than_ten_before_ssh(self):
        with mock.patch("sys.argv", ["runner", "--run", "readrepair-test", "--clients", "8"]), \
             mock.patch.object(runner, "health") as health:
            with self.assertRaisesRegex(RuntimeError, "exactly ten"):
                runner.main()
            health.assert_not_called()


if __name__ == "__main__":
    unittest.main()
