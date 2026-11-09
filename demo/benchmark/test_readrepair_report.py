"""Synthetic fixtures only; these are not experiment measurements."""

import csv
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("readrepair_report", Path(__file__).with_name("plot_readrepair_report.py"))
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


def write_json(path, value):
    path.write_text(json.dumps(value))


def fixture(root, mode):
    root.mkdir()
    cfg = {"mode": mode, "N": 5, "R": 1, "W": 1, **report.driver.PROFILE,
           "binary": report.driver.BINARY, "client_timeout": "10s", "server_timeout": "5s",
           "revision": "synthetic-test", "benchmark_sha256": "synthetic-test", "ring_digest": "synthetic-ring"}
    write_json(root / "configuration.json", cfg)
    write_json(root / "preload-manifest.json", {"complete": True, "verified_keys": 100000,
               "verified_replica_copies": 500000, "ring_digest": "synthetic-ring",
               "settings": {"requested_keys": 100000, "value_bytes": 1024, "prefix": "rrbench", "seed": 425}})
    for repetition in range(1, 4):
        point = root / f"r{repetition}"
        point.mkdir()
        trial = f"synthetic-r{repetition}"
        seed = 424 + repetition
        latency = 500000 * repetition
        write_json(point / "metadata.json", {**cfg, "valid": True, "trial": trial,
                   "seed": seed, "duration_seconds": 180, "clients": 10})
        stats = {"attempts": 40, "successful": 40, "get_attempts": 20, "put_attempts": 20,
                 "hot_get_attempts": 10, "cold_get_attempts": 10, "hot_put_attempts": 10,
                 "cold_put_attempts": 10, "total_latency_ns": 40 * latency, "errors_by_status": {}}
        write_json(point / "summary.json", {"settings": {**report.driver.PROFILE,
                   "clients": 10, "duration_ns": 180000000000, "seed": seed, "run_id": trial,
                   "rpc_timeout_ns": 10000000000}, "complete": True, "statistics": stats,
                   "elapsed_seconds": 180, "successful_ops_per_second": 40 / 180,
                   "mean_latency_ms_all_attempts": latency / 1e6,
                   "clients": [{"id": f"vm{i}/1", "complete": True, "elapsed_seconds": 180} for i in range(1, 11)]})
        for vm in range(1, 11):
            client = point / f"vm{vm}"
            client.mkdir()
            with (client / "client-001.csv").open("w", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(["sequence", "operation", "key", "start_offset_ns", "latency_ns", "status", "error", "key_group"])
                for sequence, (op, key, group) in enumerate([("GET", 0, "hot"), ("PUT", 9, "hot"),
                                                           ("GET", 10, "cold"), ("PUT", 99999, "cold")]):
                    writer.writerow([sequence, op, f"rrbench-{key:06d}", sequence * latency, latency, "OK", "", group])


class ReadRepairReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.norr, self.rr = Path(self.temp.name) / "norr", Path(self.temp.name) / "rr"
        fixture(self.norr, "eventual-noRR")
        fixture(self.rr, "eventual-RR")

    def compare(self):
        return report.compare(self.norr, self.rr, ["r1", "r2", "r3"], ["r1", "r2", "r3"])

    def test_means_and_sample_standard_deviations(self):
        rows, groups = self.compare()
        self.assertEqual(len(rows), 6)
        for group in groups:
            self.assertEqual(group["readings"], 3)
            self.assertEqual(group["mean_latency_ms_mean"], 1)
            self.assertEqual(group["mean_latency_ms_sample_stddev"], .5)
            self.assertAlmostEqual(group["throughput_ops_s_mean"], 40 / 180)
            self.assertEqual(group["throughput_ops_s_sample_stddev"], 0)

    def test_rejects_different_timeout(self):
        cfg = report.load_json(self.rr / "configuration.json")
        cfg["client_timeout"] = "11s"
        write_json(self.rr / "configuration.json", cfg)
        with self.assertRaises(ValueError):
            self.compare()

    def test_rejects_raw_failed_or_misclassified_requests(self):
        path = self.norr / "r2/vm8/client-001.csv"
        path.write_text(path.read_text().replace("OK,,hot", "Unavailable,timeout,hot", 1))
        with self.assertRaisesRegex(ValueError, "failed request"):
            self.compare()

    def test_rejects_missing_or_duplicate_readings(self):
        with self.assertRaises(ValueError):
            report.compare(self.norr, self.rr, ["r1", "r1", "r3"], ["r1", "r2", "r3"])

    def test_rejects_aggregate_latency_mismatch(self):
        path = self.norr / "r3/summary.json"
        summary = report.load_json(path)
        summary["mean_latency_ms_all_attempts"] += 1
        write_json(path, summary)
        with self.assertRaisesRegex(ValueError, "incorrect aggregate latency"):
            self.compare()


if __name__ == "__main__":
    unittest.main()
