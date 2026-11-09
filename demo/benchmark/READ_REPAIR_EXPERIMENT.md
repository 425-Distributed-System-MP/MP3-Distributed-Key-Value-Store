# 實驗 (ii)：Performance with read repair

這份流程只跑題目的實驗 (ii)：比較 **Eventual-noRR 與 Eventual-RR**。
所有指令在 **local 電腦、專案根目錄**執行；標示為 node CLI 的指令除外。
本次準備只修改本機工具，尚未部署、preload 或開始任何 VM 量測。

| 項目 | 固定設定 |
|---|---|
| Server | 全部 10 台 VM；健康，無故障注入 |
| Replica / quorum | N=5，R=1，W=1 |
| Client | 每台 VM 一個，共 10 個；各自一次只發一個 operation |
| 資料 | 100,000 keys，value 1 KiB；獨立 prefix `rrbench` |
| 工作負載 | 50% GET、50% PUT；每兩筆包含一 GET、一 PUT，順序隨機 |
| Hot keys | `rrbench-000000` 到 `rrbench-000009` |
| 選 key | GET、PUT 各自有 99% 機率均勻選 hot keys，1% 均勻選其餘 99,990 keys |
| PUT value | 1 KiB，隨 trial、client、sequence 不同 |
| 正式量測 | 每個 mode 三次，每個 client 每次至少 180 秒 |
| Seed | 第 1/2/3 輪為 425/426/427；兩個 mode 使用相同 seed 與 client ID |
| 預設 timeout | server `KV_TIMEOUT=5s`；client `10s`；兩個 mode 必須一致 |

正式量測共 **6 次 × 3 分鐘 = 至少 18 分鐘**；另計部署、preload、短測、同步啟動與資料回收。
hot 比例是隨機機率，實際比例會記錄在 metadata，通常不會剛好等於 99%。
兩個 mode 的 seed 產生相同的操作／key 序列；固定時間內完成的筆數可能不同。

## 0. 先準備程式碼，結束其他實驗

將本次 benchmark 與相關工具 commit / push 到要部署的 branch。
`deploy.sh` 會從 Git 拉程式，尚未 push 的 local 修改不會出現在 VM。
請先自行檢視要提交的檔案；本流程不會代替你 commit / push。

```bash
cd ~/Documents/425_Distributed_System/MP3-Distributed-Key-Value-Store
git status --short
export RR_BRANCH="$(git branch --show-current)"

# 唯讀檢查：若仍有其他 benchmark 或 preload，會停止。
bash demo/scripts/readrepair_experiment.sh idle
```

每個階段確認成功再執行下一段。任何階段報錯，先保留輸出並診斷，不直接往下跑。

## 1. 用原本 deploy.sh 部署 R=W=1

以下直接傳原腳本的環境參數，不使用額外的 deploy wrapper。
**會重啟全部 server，執行前須完成其他實驗。** 若改 timeout，兩個 mode 必須使用同一組數字。

```bash
(
  cd demo/scripts
  REPLICATION_FACTOR=5 READ_QUORUM=1 WRITE_QUORUM=1 \
    MACHINE_PORT=8080 INTRODUCER_PORT=8080 KV_TIMEOUT=5s \
    bash deploy.sh "$RR_BRANCH"
)
```

檢查 deploy 輸出沒有 pull/build/啟動錯誤，再編譯實驗二專用的 native client：

```bash
(
  set -e
  for i in {1..10}; do
    ssh -n -o BatchMode=yes -o ConnectTimeout=10 "vm$i" \
      'cd MP3-Distributed-Key-Value-Store && go build -o /tmp/mp3-benchmark-readrepair ./demo/benchmark && pgrep -u "$(id -u)" -x mp3-node && tmux has-session -t mp3'
  done
)
```

此程式與實驗一使用不同的 binary 路徑。不要在兩個 mode 中間重新編譯或切 branch。

## 2. 切換 Eventual-noRR，確認 membership

```bash
TERM=xterm-256color ssh -t vm1 tmux attach-session -t mp3
```

在 **node CLI** 中依序輸入，每次等待完成：

```text
consistency_mode eventual-noRR
list_mem_ids
```

確認顯示 **N=5、R=1、W=1**，membership 有 10 個不同 node 且全是 `up=true`。
等待 mode 傳播與資料清除完成。從 Strong 切到 Eventual 可能清除資料，因此必須先切 mode 再 preload。
按 **Ctrl+B，放開，再按 D** detach；不要輸入 `:q` 或 Ctrl+C。
此流程不使用 `tmux capture-pane`。

## 3. 準備 noRR run，再 preload

```bash
export NORR_RUN="readrepair-norr-$(date -u +%Y%m%dT%H%M%SZ)"
echo "$NORR_RUN"
bash demo/scripts/readrepair_experiment.sh prepare "$NORR_RUN" eventual-noRR 10s
```

成功會顯示 `PREPARED`，並快照十台的 PID、mode、N/R/W、revision、binary hash、ring digest、timeout 與 NTP 狀態。
這一步**只檢查與記錄，不會幫你切 mode 或改 .env**。若顯示 R/W 不符，回到部署參數檢查。

```bash
# local 發起 SSH；真正的 preload 在 vm1 執行，並驗證每個 key 的五個副本。
bash demo/scripts/readrepair_experiment.sh preload "$NORR_RUN" 5
```

預設 workers=5，可設定 1～30；若要用 30，最後一個參數改成 `30`。
完成必須顯示 **100000 keys、500000 replica copies**；失敗不會放行正式量測。
這裡會載入獨立的 `rrbench-*` 資料，實驗一的 `bench-*` preload 不能代用。

## 4. 十個 client 短測

```bash
bash demo/scripts/readrepair_experiment.sh smoke "$NORR_RUN"
```

10 台同時各跑 10 秒。短測也使用 hotspot 負載，會寫入資料；不計入正式三次讀數。
確認最後顯示 `valid: true`，才往下執行。

## 5. noRR 正式量測三次

若要每一輪手動確認：

```bash
bash demo/scripts/readrepair_experiment.sh point "$NORR_RUN" 1
bash demo/scripts/readrepair_experiment.sh point "$NORR_RUN" 2
bash demo/scripts/readrepair_experiment.sh point "$NORR_RUN" 3
```

或者一次依序跑三輪，遇錯會停止：

```bash
bash demo/scripts/readrepair_experiment.sh run "$NORR_RUN"
```

上面兩種方式擇一。每輪固定 10 clients，不需要再跑 1/2/4/8 clients。
三輪之間不重啟、不換 mode、不重新 preload。

## 6. 切到 Eventual-RR，再建立獨立 run

noRR 三輪完成後，重新 attach：

```bash
TERM=xterm-256color ssh -t vm1 tmux attach-session -t mp3
```

在 **node CLI** 輸入：

```text
consistency_mode eventual-RR
list_mem_ids
```

再次確認 N=5、R=W=1、10 個 up node；等待 mode 傳播，再 Ctrl+B、D detach。
不用重新 deploy。noRR 與 RR 之間不會因這次切換清空資料，
但本流程仍**重新 preload 一次相同資料並驗證全部副本**，讓 RR 從一致的初始內容開始。

```bash
export RR_RUN="readrepair-rr-$(date -u +%Y%m%dT%H%M%SZ)"
echo "$RR_RUN"
bash demo/scripts/readrepair_experiment.sh prepare "$RR_RUN" eventual-RR 10s
bash demo/scripts/readrepair_experiment.sh preload "$RR_RUN" 5
bash demo/scripts/readrepair_experiment.sh smoke "$RR_RUN"
```

每一步成功後，跑 RR 的三輪：

```bash
bash demo/scripts/readrepair_experiment.sh point "$RR_RUN" 1
bash demo/scripts/readrepair_experiment.sh point "$RR_RUN" 2
bash demo/scripts/readrepair_experiment.sh point "$RR_RUN" 3
```

或改用 `bash demo/scripts/readrepair_experiment.sh run "$RR_RUN"`，不要兩種都執行。

## 7. 彙整與畫兩張圖

只需在 local 準備 matplotlib；不需要安裝到十台 VM。若已有可用的 Python 環境，可略過 venv 安裝。

```bash
python3 -m venv /tmp/mp3-readrepair-plot-env
/tmp/mp3-readrepair-plot-env/bin/python -m pip install matplotlib

export RR_REPORT="demo/test-results/readrepair-report-$(date -u +%Y%m%dT%H%M%SZ)"
/tmp/mp3-readrepair-plot-env/bin/python demo/benchmark/plot_readrepair_report.py \
  --norr "demo/test-results/$NORR_RUN" \
  --rr "demo/test-results/$RR_RUN" \
  --output "$RR_REPORT"
```

工具會核對兩個 variant 的設定與 seed、每個 client 的完成狀態與時長，
並從十份原始 CSV 重算操作總數、hot/cold 比例與 latency，拒絕失敗或混用 workload 的讀數。

輸出：

- `throughput_ops_s.png` / `.pdf`：successful ops/s 長條圖。
- `mean_latency_ms.png` / `.pdf`：mean end-to-end latency 長條圖。
- `readings.csv`：六次個別讀數與實際 hot 比例。
- `comparison.csv` / `.json`：各 mode 三次讀數的平均值與 **sample standard deviation**。

每輪 throughput = 全部成功 operations / 十個 client 的共同實際時間範圍。
每輪 latency = 全部 operations 的 latency 總和 / operations 數，依操作數加權。
圖表再對三輪指標取平均與標準差；不把十個 client 當成十次獨立重複量測。
若只要資料表，可用系統 Python 加 `--no-plots`，不需要 matplotlib。
報告還需討論兩種 mode 的趨勢、波動與預期是否一致。

## 結果位置與失敗處理

Local 主目錄：`demo/test-results/$NORR_RUN/` 與 `demo/test-results/$RR_RUN/`。
每輪 `r1/`、`r2/`、`r3/` 中含 aggregate `summary.json`、`metadata.json`、前後 health、
各 VM 的原始 `client-001.csv`、summary、console log 與 SSH log。
VM 上亦保留對應 run/point 目錄及該 VM 的檔案；不要刪除失敗證據。

runner 不會自動重跑、重啟 node、調整 timeout 或把失敗讀數當作成功。
失敗時會取消本輪仍執行的專用 client，嘗試回收部分結果，然後停止。
若回收失敗，查看 `collection-errors.json`，遠端檔案仍留在原處。

先診斷錯誤，確認叢集健康且沒有殘留 client，再決定是否重跑。
若 server PID、部署版本、ring 或設定改變，需 `prepare` 新 run 並重新 preload、smoke。
開始過 smoke 的 run 不再允許重新 preload；需要重置資料時改用新 run。

若只是量測失敗、環境與 PID 都未改動，例如重跑第 3 輪：

```bash
bash demo/scripts/readrepair_experiment.sh check "$NORR_RUN"
bash demo/scripts/readrepair_experiment.sh point "$NORR_RUN" 3 r3-retry1
```

不覆蓋舊 `r3/`。彙整時明確選取替代讀數，並在報告說明失敗與重跑原因：

```bash
/tmp/mp3-readrepair-plot-env/bin/python demo/benchmark/plot_readrepair_report.py \
  --norr "demo/test-results/$NORR_RUN" --norr-points r1 r2 r3-retry1 \
  --rr "demo/test-results/$RR_RUN" \
  --output "demo/test-results/readrepair-report-retry-$(date -u +%Y%m%dT%H%M%SZ)"
```

若開新 terminal，重新 `export NORR_RUN="實際的資料夾名稱"` 與 `RR_RUN`。
可用 `ls -d demo/test-results/readrepair-*` 查找；不要重設成新的時間戳來續跑舊 run。
