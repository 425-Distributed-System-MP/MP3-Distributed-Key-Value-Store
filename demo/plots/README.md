# Strong 與 Eventual-noRR 效能比較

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

Strong 來源：`strong-r1-20261109T001957Z`。
Eventual-noRR (R=1,W=1) 來源：`eventual-norr-r1w1-20261109T023834Z`。
Eventual-noRR (R=2,W=2) 來源：`eventual-norr-r2w2-20261109T034407Z`。
主圖的數字標籤代表 concurrent clients，三條曲線皆依 client 數量 1、2、4、8、10 連線。
R=2,W=2 的 benchmark revision 加入 hotspot 支援與 CSV 欄位；這批 settings 為 uniform。
該版本 uniform 的 request RNG 邏輯未改動，三種配置的共同 seeds 及 client IDs 可重用相同的請求序列前綴。

## 數據

| Configuration | Concurrent clients | Throughput (ops/s), mean ± SD | Mean latency (ms), mean ± SD |
| --- | ---: | ---: | ---: |
| Strong | 1 | 53.28 ± 5.97 | 18.91 ± 2.27 |
| Strong | 2 | 111.24 ± 14.89 | 18.16 ± 2.27 |
| Strong | 4 | 170.20 ± 14.75 | 23.59 ± 2.04 |
| Strong | 8 | 292.22 ± 5.05 | 27.35 ± 0.46 |
| Strong | 10 | 334.70 ± 43.09 | 30.19 ± 3.99 |
| Eventual-noRR (R=1, W=1) | 1 | 142.51 ± 4.88 | 6.99 ± 0.24 |
| Eventual-noRR (R=1, W=1) | 2 | 234.84 ± 8.68 | 8.49 ± 0.32 |
| Eventual-noRR (R=1, W=1) | 4 | 376.53 ± 5.96 | 10.59 ± 0.17 |
| Eventual-noRR (R=1, W=1) | 8 | 551.75 ± 25.01 | 14.48 ± 0.65 |
| Eventual-noRR (R=1, W=1) | 10 | 654.24 ± 81.05 | 15.37 ± 1.90 |
| Eventual-noRR (R=2, W=2) | 1 | 122.26 ± 3.28 | 8.16 ± 0.22 |
| Eventual-noRR (R=2, W=2) | 2 | 185.40 ± 20.11 | 10.82 ± 1.18 |
| Eventual-noRR (R=2, W=2) | 4 | 324.12 ± 13.97 | 12.32 ± 0.54 |
| Eventual-noRR (R=2, W=2) | 8 | 541.20 ± 100.71 | 15.01 ± 2.80 |
| Eventual-noRR (R=2, W=2) | 10 | 652.52 ± 54.11 | 15.35 ± 1.28 |

## 報告討論（英文）

Both Eventual-noRR configurations achieved higher aggregate successful throughput
and lower mean end-to-end latency than Strong at every measured client count.
At 10 clients, Eventual-noRR (R=1, W=1) reached
654.24 ± 81.05
ops/s, compared with 334.70 ± 43.09
ops/s for Strong (1.95×). Mean latency was
15.37 ± 1.90 ms versus
30.19 ± 3.99 ms,
a 49.1% reduction. R=2, W=2 reached
652.52 ± 54.11
ops/s and 15.35 ± 1.28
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
