#!/usr/bin/env python3
"""Compare measured Strong and Eventual-noRR performance; requires matplotlib."""

import argparse
from pathlib import Path

from plot_strong_report import (
    COUNTS, DEFAULT_SOURCE, ROOT, aggregate, load_readings, plt, save, style, write_csv,
)


EVENTUAL_SOURCE = ROOT / "demo/test-results/eventual-norr-r1w1-20261109T023834Z"
EVENTUAL_R2W2_SOURCE = ROOT / "demo/test-results/eventual-norr-r2w2-20261109T034407Z"
VARIANTS = (
    ("Strong", "#205C9C", "o"),
    ("Eventual-noRR (R=1, W=1)", "#BF5B17", "s"),
    ("Eventual-noRR (R=2, W=2)", "#087F77", "^"),
)


def series(rows, metric, statistic="mean"):
    return [row[f"{metric}_{statistic}"] for row in rows]


def plot_comparison(groups, output):
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11,
                         "axes.labelsize": 11, "svg.fonttype": "none"})
    fig, ax = plt.subplots(figsize=(8.6, 6.0))
    fig.subplots_adjust(left=0.12, right=0.97, bottom=0.18, top=0.83)
    fig.suptitle("Performance (i): Strong vs. Eventual-noRR", x=0.12, y=0.97,
                 ha="left", fontsize=16, fontweight="bold")
    fig.text(0.12, 0.895, "10 VMs | N = 5 | 1 KiB values | 100,000 keys | uniform 50% GET / 50% PUT",
             fontsize=9.5, color="#444444")
    offsets = (
        [(12, -4), (-12, 14), (12, -14), (10, -18), (10, 10)],
        [(-20, 12), (-24, 10), (-23, 10), (-28, 18), (-30, 20)],
        [(12, -22), (10, -20), (12, -14), (22, -40), (42, -12)],
    )
    for rows, (label, color, marker), label_offsets in zip(groups, VARIANTS, offsets):
        x, y = series(rows, "mean_latency_ms"), series(rows, "throughput_ops_s")
        ax.errorbar(x, y, xerr=series(rows, "mean_latency_ms", "sd"),
                    yerr=series(rows, "throughput_ops_s", "sd"),
                    fmt=marker + "-", color=color, label=label,
                    markerfacecolor="white" if marker == "^" else color,
                    markersize=6, linewidth=1.8, elinewidth=1.1, capsize=4)
        for clients, latency, throughput, offset in zip(COUNTS, x, y, label_offsets):
            ax.annotate(str(clients),
                        (latency, throughput), xytext=offset,
                        textcoords="offset points", fontsize=10, color=color,
                        bbox=dict(facecolor="white", edgecolor="none", alpha=0.85, pad=0.8),
                        arrowprops=dict(arrowstyle="-", color=color, lw=0.7))
    ax.set(xlabel="Mean end-to-end latency (ms)",
           ylabel="Aggregate successful throughput (ops/s)",
           xlim=(4, 38), ylim=(0, 810))
    ax.legend(loc="upper right", frameon=False, fontsize=10)
    style(ax)
    fig.text(0.12, 0.065,
             "Labels: concurrent clients. Points: run means. Error bars: ±1 sample SD. ≥180 s/client.",
             fontsize=9, color="#444444")
    save(fig, output, "performance_i_comparison")

    fig, axes = plt.subplots(1, 2, figsize=(10.4, 4.7))
    fig.subplots_adjust(left=0.08, right=0.98, bottom=0.22, top=0.77, wspace=0.32)
    fig.suptitle("Strong vs. Eventual-noRR: scaling with clients", x=0.08, y=0.96,
                 ha="left", fontsize=16, fontweight="bold")
    fig.text(0.08, 0.86, "10 VMs | N = 5 | 1 KiB values | uniform 50% GET / 50% PUT",
             fontsize=10, color="#444444")
    for ax, metric, ylabel in zip(axes, ("throughput_ops_s", "mean_latency_ms"),
            ("Aggregate successful throughput (ops/s)", "Mean end-to-end latency (ms)")):
        for rows, (label, color, marker) in zip(groups, VARIANTS):
            ax.errorbar(COUNTS, series(rows, metric), yerr=series(rows, metric, "sd"),
                        fmt=marker + "-", color=color, label=label,
                        markerfacecolor="white" if marker == "^" else color,
                        capsize=4, linewidth=1.8, markersize=5)
        ax.set(xlabel="Concurrent clients", ylabel=ylabel, xticks=COUNTS, xlim=(0.5, 10.8))
        ax.set_ylim(bottom=0)
        style(ax)
    axes[0].legend(loc="upper left", frameon=False, fontsize=8.5)
    fig.text(0.08, 0.085, "Supplementary view. Points: means across measured runs. Error bars: ±1 sample SD.",
             fontsize=9, color="#444444")
    save(fig, output, "performance_i_scaling")


def write_notes(sources, groups, output):
    table = "\n".join(
        f"| {label} | {row['clients']} | {row['throughput_ops_s_mean']:.2f} ± "
        f"{row['throughput_ops_s_sd']:.2f} | {row['mean_latency_ms_mean']:.2f} ± "
        f"{row['mean_latency_ms_sd']:.2f} |"
        for rows, (label, _, _) in zip(groups, VARIANTS) for row in rows)
    strong, eventual, eventual_r2w2 = [group[-1] for group in groups]
    ratio = eventual["throughput_ops_s_mean"] / strong["throughput_ops_s_mean"]
    reduction = (1 - eventual["mean_latency_ms_mean"] / strong["mean_latency_ms_mean"]) * 100
    notes = f"""# Strong 與 Eventual-noRR 效能比較

## 圖檔與資料

- `performance_i_comparison.png` / `.svg`：mean latency 為 x 軸、aggregate successful throughput 為 y 軸，每種配置一條曲線，依序標記 1、2、4、8、10 clients。
- `performance_i_scaling.png` / `.svg`：補充呈現 client 數量對吞吐量、延遲的影響。
- `aggregate.csv`：各配置與 client 數的平均值及樣本標準差。
- `readings.csv`：實測指標及原始 summary 路徑，供重現。

## 方法

使用各配置來源目錄中的正式測量，不包含 smoke。原始資料不變動。
每次測量先以成功操作數除以所有 clients 共用的實際時間區間計算 throughput，
以所有操作 latency 總和除以操作數計算 mean latency。
再針對同配置、同 client 數的實測指標取等權平均與樣本標準差（分母 n−1）。
誤差棒表示 ±1 SD，不是信賴區間，也不是單次操作延遲分布的標準差。
程式核對每個原始 CSV 的操作數、GET/PUT 數及 latency 總和與 merged summary 一致，
並檢查 complete/valid、每個 client ≥180 秒、無失敗操作及前後十台 VM 的 health snapshots。

Strong 來源：`{sources[0].name}`。
Eventual-noRR (R=1,W=1) 來源：`{sources[1].name}`。
Eventual-noRR (R=2,W=2) 來源：`{sources[2].name}`。
主圖的數字標籤代表 concurrent clients，三條曲線皆依 client 數量 1、2、4、8、10 連線。
R=2,W=2 的 benchmark revision 加入 hotspot 支援與 CSV 欄位；這批 settings 為 uniform。
該版本 uniform 的 request RNG 邏輯未改動，三種配置的共同 seeds 及 client IDs 可重用相同的請求序列前綴。

## 數據

| Configuration | Concurrent clients | Throughput (ops/s), mean ± SD | Mean latency (ms), mean ± SD |
| --- | ---: | ---: | ---: |
{table}

## 報告討論（英文）

Both Eventual-noRR configurations achieved higher aggregate successful throughput
and lower mean end-to-end latency than Strong at every measured client count.
At 10 clients, Eventual-noRR (R=1, W=1) reached
{eventual['throughput_ops_s_mean']:.2f} ± {eventual['throughput_ops_s_sd']:.2f}
ops/s, compared with {strong['throughput_ops_s_mean']:.2f} ± {strong['throughput_ops_s_sd']:.2f}
ops/s for Strong ({ratio:.2f}×). Mean latency was
{eventual['mean_latency_ms_mean']:.2f} ± {eventual['mean_latency_ms_sd']:.2f} ms versus
{strong['mean_latency_ms_mean']:.2f} ± {strong['mean_latency_ms_sd']:.2f} ms,
a {reduction:.1f}% reduction. R=2, W=2 reached
{eventual_r2w2['throughput_ops_s_mean']:.2f} ± {eventual_r2w2['throughput_ops_s_sd']:.2f}
ops/s and {eventual_r2w2['mean_latency_ms_mean']:.2f} ± {eventual_r2w2['mean_latency_ms_sd']:.2f}
ms at 10 clients. Its mean throughput was lower than R=1, W=1 at lower client
counts, consistent with waiting for more replica responses. At 10 clients, the
Eventual configurations had nearly identical means relative to their observed
variability, so these readings do not demonstrate a clear separation there.
Strong's lower throughput and higher latency are consistent with its two-phase
quorum coordination. Throughput increased with concurrency in all configurations,
alongside a general increase in latency. The error bars show run-to-run
variability; these measurements alone do not isolate the bottleneck.

## 重現

需 Python 3 與 matplotlib，從 repository root 執行：

```sh
python3 demo/benchmark/plot_performance_report.py
```
"""
    (output / "README.md").write_text(notes)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--strong", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--eventual", type=Path, default=EVENTUAL_SOURCE)
    parser.add_argument("--eventual-r2w2", type=Path, default=EVENTUAL_R2W2_SOURCE)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    sources = [args.strong.resolve(), args.eventual.resolve(), args.eventual_r2w2.resolve()]
    readings = [load_readings(sources[0]),
                load_readings(sources[1], mode="eventual-noRR", repetitions=(1, 2)),
                load_readings(sources[2], mode="eventual-noRR", repetitions=(1, 2), quorum=(2, 2))]
    groups = [aggregate(rows) for rows in readings]
    output = args.output or ROOT / "demo/plots"
    output.mkdir(parents=True, exist_ok=True)
    write_csv(output / "aggregate.csv", [
        {"configuration": label, **{k: v for k, v in row.items() if k != "readings"}}
        for rows, (label, _, _) in zip(groups, VARIANTS) for row in rows])
    write_csv(output / "readings.csv", [
        {"configuration": label, **row, "source": str(source / row["source"])}
        for rows, source, (label, _, _) in zip(readings, sources, VARIANTS) for row in rows])
    plot_comparison(groups, output)
    write_notes(sources, groups, output)
    print(f"Validated source measurements; generated comparison plots in {output}")


if __name__ == "__main__":
    main()
