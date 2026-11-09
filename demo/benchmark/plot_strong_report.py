#!/usr/bin/env python3
"""Plot MP3 measurement (i)'s Strong readings; requires matplotlib.

Run from the repository root:
    python3 demo/benchmark/plot_strong_report.py
Raw inputs are read only. All derived files go into the output directory.
"""

import argparse
import csv
import json
import math
import os
from pathlib import Path
import statistics

os.environ.setdefault("MPLCONFIGDIR", "/private/tmp/mp3-report-matplotlib")
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SOURCE = ROOT / "demo/test-results/strong-r1-20261109T001957Z"
COUNTS = (1, 2, 4, 8, 10)
BLUE = "#205C9C"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_json(path):
    return json.loads(path.read_text())


def load_readings(source, mode="strong", repetitions=(1, 2, 3), quorum=(1, 1)):
    readings = []
    for count in COUNTS:
        for repetition in repetitions:
            name = f"c{count}" + (f"-r{repetition}" if repetition > 1 or mode != "strong" else "")
            point = source / name
            summary = read_json(point / "summary.json")
            metadata = read_json(point / "metadata.json")
            settings, stats = summary["settings"], summary["statistics"]
            require(summary["complete"] and metadata["valid"], f"{name}: incomplete/invalid")
            require(metadata["mode"] == mode and metadata["N"] == 5, f"{name}: mode/N")
            if mode == "eventual-noRR":
                require((metadata["R"], metadata["W"]) == quorum, f"{name}: R/W")
            require(settings.get("workload", "uniform") == "uniform", f"{name}: workload")
            require(settings["clients"] == metadata["clients"] == count, f"{name}: clients")
            require(settings["keys"] == 100000 and settings["value_bytes"] == 1024,
                    f"{name}: dataset")
            require(settings["seed"] == metadata["seed"] == 424 + repetition, f"{name}: seed")
            require(settings["duration_ns"] >= 180e9, f"{name}: duration")
            require(len(summary["clients"]) == count, f"{name}: missing clients")
            require(all(c["complete"] and c["elapsed_seconds"] >= 180
                        for c in summary["clients"]), f"{name}: client duration/completion")
            require(stats["attempts"] == stats["successful"] and not stats["errors_by_status"],
                    f"{name}: unsuccessful operations")

            # Independently reconcile every raw request against the merged summary.
            totals = {"attempts": 0, "get_attempts": 0, "put_attempts": 0,
                      "total_latency_ns": 0}
            raw_files = sorted(point.glob("vm*/client-*.csv"))
            require(len(raw_files) == count, f"{name}: missing raw CSVs")
            for path in raw_files:
                with path.open(newline="") as handle:
                    for row in csv.DictReader(handle):
                        require(row["status"] == "OK", f"{path}: failed raw request")
                        require(row["operation"] in ("GET", "PUT"), f"{path}: operation")
                        totals["attempts"] += 1
                        totals[row["operation"].lower() + "_attempts"] += 1
                        totals["total_latency_ns"] += int(row["latency_ns"])
            require(all(value == stats[key] for key, value in totals.items()),
                    f"{name}: raw CSV and summary disagree")
            require(abs(stats["get_attempts"] - stats["put_attempts"]) <= count,
                    f"{name}: GET/PUT mix")
            throughput = stats["successful"] / summary["elapsed_seconds"]
            latency = stats["total_latency_ns"] / stats["attempts"] / 1e6
            require(math.isclose(throughput, summary["successful_ops_per_second"], rel_tol=1e-10),
                    f"{name}: throughput")
            require(math.isclose(latency, summary["mean_latency_ms_all_attempts"], rel_tol=1e-10),
                    f"{name}: latency")
            before, after = (read_json(point / f"health-{when}.json")
                             for when in ("before", "after"))
            require(set(before) == set(after) == {str(n) for n in range(1, 11)},
                    f"{name}: ten-node health snapshots")
            require(all(before[vm]["pid"] == after[vm]["pid"] and before[vm]["pid"]
                        and all(snapshot[vm]["tmux"] == 0 and snapshot[vm]["ntp"] == "yes"
                                and not snapshot[vm]["active"] for snapshot in (before, after))
                        for vm in before), f"{name}: health checks")
            readings.append(dict(clients=count, repetition=repetition, seed=settings["seed"],
                                 throughput_ops_s=throughput, mean_latency_ms=latency,
                                 successful_ops=stats["successful"], failed_ops=0,
                                 elapsed_seconds=summary["elapsed_seconds"],
                                 source=f"{name}/summary.json"))
    return readings


def aggregate(readings):
    rows = []
    for count in COUNTS:
        group = [r for r in readings if r["clients"] == count]
        row = dict(clients=count, readings=len(group))
        for key in ("throughput_ops_s", "mean_latency_ms"):
            values = [r[key] for r in group]
            row[key + "_mean"] = statistics.mean(values)
            row[key + "_sd"] = statistics.stdev(values)
        rows.append(row)
    return rows


def write_csv(path, rows):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def style(ax):
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(alpha=0.2, linewidth=0.7)
    ax.set_axisbelow(True)
    ax.tick_params(length=3)


def save(fig, output, name):
    for extension in ("png", "svg"):
        fig.savefig(output / f"{name}.{extension}", dpi=300, facecolor="white")
    plt.close(fig)


def plot(rows, readings, output):
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11,
                         "axes.labelsize": 11, "svg.fonttype": "none"})
    x = [r["mean_latency_ms_mean"] for r in rows]
    y = [r["throughput_ops_s_mean"] for r in rows]
    xerr = [r["mean_latency_ms_sd"] for r in rows]
    yerr = [r["throughput_ops_s_sd"] for r in rows]

    fig, ax = plt.subplots(figsize=(7.4, 5.2))
    fig.subplots_adjust(left=0.13, right=0.96, bottom=0.24, top=0.82)
    fig.suptitle("Performance (i): Strong", x=0.13, y=0.97, ha="left",
                 fontsize=17, fontweight="bold")
    fig.text(0.13, 0.895, "10 VMs | N = 5 | 1 KiB values | uniform 50% GET / 50% PUT",
             fontsize=10, color="#444444")
    ax.scatter([r["mean_latency_ms"] for r in readings],
               [r["throughput_ops_s"] for r in readings],
               color=BLUE, alpha=0.22, s=22, edgecolors="none", zorder=2)
    ax.errorbar(x, y, xerr=xerr, yerr=yerr, fmt="o-", color=BLUE,
                linewidth=1.8, markersize=6, capsize=4, elinewidth=1.2,
                label="Strong (mean ± 1 sample SD)", zorder=3)
    offsets = [(7, -19), (-16, 24), (9, -23), (8, -21), (9, 11)]
    for clients, latency, throughput, offset in zip(COUNTS, x, y, offsets):
        ax.annotate(f"{clients} client" + ("s" if clients != 1 else ""),
                    (latency, throughput), xytext=offset, textcoords="offset points",
                    fontsize=10)
    ax.set(xlabel="Mean end-to-end latency (ms)",
           ylabel="Aggregate successful throughput (ops/s)",
           xlim=(14, 38), ylim=(0, 410))
    ax.legend(loc="upper left", frameon=False, fontsize=9)
    style(ax)
    fig.text(0.13, 0.115, "3 readings per point; ≥180 s/client; seeds 425, 426, 427. Faint dots: readings.",
             fontsize=9, color="#444444")
    save(fig, output, "performance_i_strong")

    fig, axes = plt.subplots(1, 2, figsize=(10, 4.4))
    fig.subplots_adjust(left=0.08, right=0.98, bottom=0.22, top=0.78, wspace=0.32)
    fig.suptitle("Strong: scaling with concurrent clients", x=0.08, y=0.96,
                 ha="left", fontsize=16, fontweight="bold")
    fig.text(0.08, 0.86, "10 VMs | N = 5 | 1 KiB | uniform 50% GET / 50% PUT | mean ± 1 sample SD",
             fontsize=10, color="#444444")
    for ax, means, errors, ylabel in zip(axes, (y, x), (yerr, xerr),
            ("Aggregate successful throughput (ops/s)", "Mean end-to-end latency (ms)")):
        ax.errorbar(COUNTS, means, yerr=errors, fmt="o-", color=BLUE,
                    capsize=4, linewidth=1.8, markersize=5)
        ax.set(xlabel="Concurrent clients", ylabel=ylabel, xticks=COUNTS, xlim=(0.5, 10.8))
        ax.set_ylim(bottom=0)
        style(ax)
    fig.text(0.08, 0.09, "Supplementary view; 3 readings per point, ≥180 s/client.",
             fontsize=9, color="#444444")
    save(fig, output, "strong_scaling")


def write_notes(source, output, rows, readings):
    table = "\n".join(
        f"| {r['clients']} | {r['throughput_ops_s_mean']:.2f} ± {r['throughput_ops_s_sd']:.2f} "
        f"| {r['mean_latency_ms_mean']:.2f} ± {r['mean_latency_ms_sd']:.2f} |"
        for r in rows)
    first, last = rows[0], rows[-1]
    speedup = last["throughput_ops_s_mean"] / first["throughput_ops_s_mean"]
    increase = (last["mean_latency_ms_mean"] / first["mean_latency_ms_mean"] - 1) * 100
    total_ops = sum(r["successful_ops"] for r in readings)
    notes = f"""# Strong 實驗圖表與報告數據

來源：`{source.name}`。原始測量檔案未修改。

## 圖檔

- `performance_i_strong.png` / `.svg`：符合 Report c(i) 座標要求，x 為 mean latency，y 為 aggregate successful throughput；依 client 數量 1、2、4、8、10 連線，標記每個 client 數，雙軸誤差棒為三次 reading 的平均 ± 1 個樣本標準差。淡色點為各次實測。
- `strong_scaling.png` / `.svg`：補充圖，分開呈現 client 數與吞吐量、延遲的關係；不能取代 c(i) 要求的主圖。
- `readings.csv`：15 次完整實驗的指標及來源。
- `aggregate.csv`：5 個 client 數的三次平均與樣本標準差，保留完整精度。

## 數據

| Concurrent clients | Throughput (ops/s), mean ± SD | Mean latency (ms), mean ± SD |
| ---: | ---: | ---: |
{table}

## 統計方法與驗證

每次 reading 的 throughput = 全部 clients 的成功操作數 / (最晚結束時間 − 最早開始時間)。
每次 reading 的 mean end-to-end latency = 全部操作 latency 總和 / 全部操作數 / 10⁶，單位 ms。
沒有直接平均各 client 的平均延遲，也沒有把各 client 的 duration 加總。

每個 client 數使用 `cC`、`cC-r2`、`cC-r3`，seeds 分別為 425、426、427。
圖上的點是三次完整實驗指標的等權平均；SD 使用樣本標準差（分母 n−1，n=3），不是單次操作延遲的 SD，也不是信賴區間。
主圖沿 client 數量順序連線，因此 1→2 clients 時可能向左移動。

繪圖程式逐筆核對所有原始 CSV 的操作數、GET/PUT 數和 latency 加總，與 merged summary 一致。
15 次測量皆 complete/valid，每個 client ≥180 秒；總共 {total_ops:,} 次操作，失敗 0 次。
測量設定為 100,000-key range、1,024-byte values、Strong、N=5；GET/PUT 數差異每個 client 最多一次。
每次實驗前後的 10-node health snapshots 皆具相同 PID、tmux 正常、NTP 同步且無競爭 benchmark。
這些快照不能證明測量全程完全沒有瞬間網路或負載問題。

## 可放入報告的討論（英文）

For Strong, increasing concurrency from 1 to 10 clients raised aggregate successful
throughput from {first['throughput_ops_s_mean']:.2f} ± {first['throughput_ops_s_sd']:.2f}
to {last['throughput_ops_s_mean']:.2f} ± {last['throughput_ops_s_sd']:.2f} ops/s
({speedup:.2f}×), while mean end-to-end latency increased from
{first['mean_latency_ms_mean']:.2f} ± {first['mean_latency_ms_sd']:.2f} to
{last['mean_latency_ms_mean']:.2f} ± {last['mean_latency_ms_sd']:.2f} ms ({increase:.1f}%).
Error bars show sample standard deviations over three readings. Throughput rose
with concurrency, but sublinearly; the higher latency is consistent with shared
resource contention and coordination costs, although these measurements do not
isolate a bottleneck. The small latency decrease from 1 to 2 clients is smaller
than the observed run-to-run variation. At 10 clients, throughput SD was
{last['throughput_ops_s_sd']:.2f} ops/s, so the final increase over 8 clients should
be interpreted cautiously. This dataset alone cannot establish differences
between consistency configurations.

## 報告完整性限制

1. 這批資料只能提供 c(i) 的 Strong 曲線。完整主圖還需要相同條件下 Eventual-noRR (R=1,W=1) 與 (R=2,W=2) 各 5 個 client 數、每點 ≥3 次測量。比較時每輪要重用相同 seeds 和 client IDs。
2. c(ii) 需要另做熱門 key 工作負載：10 clients、99% 操作均勻選 10 個熱門 keys、其餘 1% 選剩餘 keys，R=W=1，比較 Eventual-noRR 與 Eventual-RR，每個配置 ≥3 次；再各畫 throughput 與 mean latency 的 bar plot。這批 uniform/Strong 資料不能用來替代。
3. 檔名含 r1，但子目錄實際包含三輪；統計採三輪資料。根目錄 experiment-settings 的 repetitions 欄位較舊，實際測量以各 point metadata 與 summary 為準。

## 重現

需 Python 3 與 matplotlib。從 repository root 執行：

```sh
python3 demo/benchmark/plot_strong_report.py
```

可用 `--source <資料目錄> --output <輸出目錄>` 指定來源與輸出位置。
"""
    (output / "README.md").write_text(notes)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    source = args.source.resolve()
    output = args.output or ROOT / "demo/plots/strong"
    readings = load_readings(source)
    rows = aggregate(readings)
    output.mkdir(parents=True, exist_ok=True)
    write_csv(output / "readings.csv", readings)
    write_csv(output / "aggregate.csv", rows)
    plot(rows, readings, output)
    write_notes(source, output, rows, readings)
    print(f"Validated {len(readings)} readings; generated plots and tables in {output}")


if __name__ == "__main__":
    main()
