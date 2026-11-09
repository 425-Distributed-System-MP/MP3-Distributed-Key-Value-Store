#!/usr/bin/env python3
"""Validate experiment (ii) raw samples, then compare three readings per mode."""

import argparse
import csv
import importlib.util
import json
import math
import os
from pathlib import Path
import statistics

spec = importlib.util.spec_from_file_location("readrepair_driver", Path(__file__).with_name("run_readrepair_point.py"))
driver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(driver)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load_json(path):
    return json.loads(path.read_text())


def reconcile_raw(point, combined):
    fields = ("attempts", "successful", "get_attempts", "put_attempts", "total_latency_ns",
              "hot_get_attempts", "hot_put_attempts", "cold_get_attempts", "cold_put_attempts")
    counts = dict.fromkeys(fields, 0)
    for vm in range(1, 11):
        path = point / f"vm{vm}/client-001.csv"
        previous_end = 0
        with path.open(newline="") as handle:
            for sequence, row in enumerate(csv.DictReader(handle)):
                require(row["status"] == "OK" and not row["error"], f"{path}: failed request")
                op = row["operation"].lower()
                require(op in ("get", "put"), f"{path}: invalid operation")
                key = row["key"]
                require(key.startswith("rrbench-"), f"{path}: wrong dataset")
                index = int(key[len("rrbench-"):])
                require(0 <= index < 100000 and key == f"rrbench-{index:06d}", f"{path}: invalid key")
                group = "hot" if index < 10 else "cold"
                require(row["key_group"] == group, f"{path}: wrong hot/cold classification")
                start, latency = int(row["start_offset_ns"]), int(row["latency_ns"])
                require(int(row["sequence"]) == sequence and start >= previous_end and latency > 0,
                        f"{path}: missing/overlapping request")
                previous_end = start + latency
                counts["attempts"] += 1
                counts["successful"] += 1
                counts["total_latency_ns"] += latency
                counts[f"{op}_attempts"] += 1
                counts[f"{group}_{op}_attempts"] += 1
    for field, value in counts.items():
        require(combined["statistics"].get(field, 0) == value, f"{point}: raw/summary mismatch for {field}")
    require(counts["get_attempts"] > 0 and counts["put_attempts"] > 0 and abs(counts["get_attempts"] - counts["put_attempts"]) <= 10,
            f"{point}: invalid GET/PUT mix")
    latency = counts["total_latency_ns"] / counts["attempts"] / 1e6
    require(math.isclose(latency, combined["mean_latency_ms_all_attempts"], rel_tol=1e-9),
            f"{point}: incorrect aggregate latency")
    require(math.isclose(counts["successful"] / combined["elapsed_seconds"],
                         combined["successful_ops_per_second"], rel_tol=1e-9), f"{point}: incorrect throughput")
    return {f"hot_{op}_fraction": counts[f"hot_{op}_attempts"] / counts[f"{op}_attempts"]
            for op in ("get", "put")}


def load_readings(root, mode, points):
    require(len(points) == 3 and len(set(points)) == 3, "select three distinct readings per mode")
    configuration = load_json(root / "configuration.json")
    driver.validate_configuration(configuration)
    require(configuration["mode"] == mode, f"{root}: expected {mode}")
    driver.validate_preload(load_json(root / "preload-manifest.json"), configuration)
    readings = []
    for name in points:
        require(name not in (".", "..", "smoke") and Path(name).name == name, "invalid point label")
        point = root / name
        metadata, summary = load_json(point / "metadata.json"), load_json(point / "summary.json")
        require(metadata.get("valid") and summary["complete"], f"{point}: invalid/incomplete reading")
        require(all(metadata.get(k) == v for k, v in configuration.items()), f"{point}: configuration changed")
        require(metadata["clients"] == summary["settings"]["clients"] == len(summary["clients"]) == 10,
                f"{point}: requires ten clients")
        require(metadata["duration_seconds"] >= 180 and summary["settings"]["duration_ns"] == metadata["duration_seconds"] * 1000000000,
                f"{point}: workload must run for at least three minutes")
        require(summary["settings"]["seed"] == metadata["seed"], f"{point}: seed mismatch")
        require(summary["settings"]["run_id"] == metadata["trial"], f"{point}: trial mismatch")
        for key, value in driver.PROFILE.items():
            require(summary["settings"].get(key) == value, f"{point}: wrong {key}")
        require(summary["settings"]["rpc_timeout_ns"] == round(driver.duration_seconds(configuration["client_timeout"]) * 1e9),
                f"{point}: timeout mismatch")
        require({c["id"] for c in summary["clients"]} == {f"vm{i}/1" for i in range(1, 11)}, f"{point}: wrong client allocation")
        require(all(c["complete"] and c["elapsed_seconds"] >= metadata["duration_seconds"] for c in summary["clients"]),
                f"{point}: client duration/completion")
        require(summary["statistics"]["attempts"] == summary["statistics"]["successful"] and not summary["statistics"]["errors_by_status"],
                f"{point}: unsuccessful operations")
        fractions = reconcile_raw(point, summary)
        readings.append({"mode": mode, "point": name, "seed": metadata["seed"],
                         "duration_seconds": metadata["duration_seconds"],
                         "throughput_ops_s": summary["successful_ops_per_second"],
                         "mean_latency_ms": summary["mean_latency_ms_all_attempts"], **fractions})
    require(len({r["seed"] for r in readings}) == 3, "three different seeds are required")
    return configuration, readings


def compare(norr_root, rr_root, norr_points, rr_points):
    no_config, no_readings = load_readings(norr_root, "eventual-noRR", norr_points)
    rr_config, rr_readings = load_readings(rr_root, "eventual-RR", rr_points)
    require({k: v for k, v in no_config.items() if k != "mode"} ==
            {k: v for k, v in rr_config.items() if k != "mode"}, "variants must share binary/revision, ring, deadlines and workload")
    require(sorted((r["seed"], r["duration_seconds"]) for r in no_readings) ==
            sorted((r["seed"], r["duration_seconds"]) for r in rr_readings), "variants must reuse matching seeds and durations")
    rows = no_readings + rr_readings
    groups = []
    for mode in driver.MODES:
        readings = [r for r in rows if r["mode"] == mode]
        group = {"mode": mode, "readings": len(readings)}
        for metric in ("throughput_ops_s", "mean_latency_ms"):
            values = [r[metric] for r in readings]
            require(all(math.isfinite(v) and v > 0 for v in values), f"{mode}: invalid {metric}")
            group[metric + "_mean"] = statistics.mean(values)
            group[metric + "_sample_stddev"] = statistics.stdev(values)
        groups.append(group)
    return rows, groups


def draw(groups, output):
    os.environ.setdefault("MPLCONFIGDIR", "/tmp/mp3-readrepair-matplotlib")
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError as error:
        raise RuntimeError("install matplotlib in a venv; see READ_REPAIR_EXPERIMENT.md, or use --no-plots for tables only") from error
    for metric, title, ylabel in (("throughput_ops_s", "Performance with read repair: throughput", "Successful operations / second"),
                                   ("mean_latency_ms", "Performance with read repair: mean latency", "Mean end-to-end latency (ms)")):
        fig, ax = plt.subplots(figsize=(6.4, 4.6), layout="constrained")
        ax.bar(["Eventual-noRR", "Eventual-RR"], [g[metric + "_mean"] for g in groups],
               yerr=[g[metric + "_sample_stddev"] for g in groups], capsize=7,
               color=["#2463A6", "#D58124"], width=.55)
        ax.set(ylabel=ylabel, ylim=(0, None))
        ax.set_title(title, pad=32)
        ax.text(.5, 1.01, "N=5 · R=W=1 · 10 clients · 99% hot keys · mean ± sample SD (n=3)",
                ha="center", va="bottom", fontsize=8, transform=ax.transAxes)
        ax.set_axisbelow(True)
        ax.grid(axis="y", alpha=.25)
        for extension in ("png", "pdf"):
            fig.savefig(output / f"{metric}.{extension}", dpi=200)
        plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--norr", type=Path, required=True, help="local noRR run directory")
    parser.add_argument("--rr", type=Path, required=True, help="local RR run directory")
    parser.add_argument("--norr-points", nargs=3, default=["r1", "r2", "r3"])
    parser.add_argument("--rr-points", nargs=3, default=["r1", "r2", "r3"])
    parser.add_argument("--output", type=Path, required=True, help="new output directory")
    parser.add_argument("--no-plots", action="store_true", help="validate and export tables without matplotlib")
    args = parser.parse_args()
    rows, groups = compare(args.norr, args.rr, args.norr_points, args.rr_points)
    args.output.mkdir(parents=True, exist_ok=False)
    for filename, entries in (("readings.csv", rows), ("comparison.csv", groups)):
        with (args.output / filename).open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(entries[0]))
            writer.writeheader()
            writer.writerows(entries)
    (args.output / "comparison.json").write_text(json.dumps({"sources": {"norr": str(args.norr), "rr": str(args.rr)},
                                                          "readings": rows, "groups": groups}, indent=2) + "\n")
    if not args.no_plots:
        draw(groups, args.output)
    print(json.dumps(groups, indent=2))


if __name__ == "__main__":
    main()
