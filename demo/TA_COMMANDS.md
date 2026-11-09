# TA demo 測試指令

這份指令稿依照 Test 1 → Test 2 → Test 3 執行；三個測試使用同一個 TA 選定的 key。
下方指令都在同一個**控制端 Bash shell** 執行，不要直接貼進節點的 Go CLI。
控制端需有 Bash 4+、`shuf`，並設定 `ssh vm1` 到 `ssh vm10`；建議在 Linux VM 上操作。

`show_cli 7 "ls k3"` 會透過 SSH，把真正的 CLI 指令 `ls k3` 送進 vm7 的 `mp3` tmux session，並顯示結果。
若要讓 TA 直接看節點畫面，另開終端執行 `ssh -t vm7 tmux attach-session -t mp3`；用 **Ctrl-b，再按 d** 離開。

## 0. 準備與 Strong mode

從專案根目錄開始。若尚未部署，先執行以下準備指令；現場測試中不要重新部署。

```bash
cd demo/scripts

# 尚未部署時才執行：N=5、eventual 的 R=2/W=2。
REPLICATION_FACTOR=5 READ_QUORUM=2 WRITE_QUORUM=2 bash deploy.sh main

# 尚未複製資料集時才執行，將路徑換成控制端實際的資料集目錄。
# bash copy_dataset.sh /absolute/path/to/dataset
```

資料集預設在每台 VM 的 `$HOME/dataset/business_1` 到 `business_20`。
接著載入既有 helper；後續各段都沿用這個 shell 的變數。

```bash
source ./demo_common.sh

prepare_out_dirs {1..10}
for n in {1..10}; do
  show_cli "$n" "consistency_mode strong"
done
sleep 5
show_cli 1 "list_mem_ids"
```

確認 10 個固定 ring 成員全部 `up=true`，各節點顯示 Strong、`N=5`、`quorum=3`。
若尚未收斂，稍候後再查 membership。Strong 使用多數決 3/5，R=2/W=2 是 Test 3 的 eventual 設定。

## 1. Put、Get、正確的 ring replicas

### 1.1 TA 選五組 key/file，逐一 put

依照 TA 指定內容修改陣列；`KEYS[i]` 對應 `FILES[i]`。每筆 put 都要顯示 `completed OK` 才繼續。

```bash
WRITER=1
KEYS=(k1 k2 k3 k4 k5)
FILES=(business_1 business_2 business_3 business_4 business_5)

for i in "${!KEYS[@]}"; do
  show_cli "$WRITER" "put ${KEYS[$i]} $(ds "$WRITER" "${FILES[$i]}")"
  read -r -p "確認 put completed OK 後按 Enter；失敗則 Ctrl-C：" _
done
```

### 1.2 TA 選 key 與另一台 reader；get、tail、diff

範例使用 `k3`、reader vm7；依 TA 選擇修改。`READER` 必須不同於 `WRITER`。

```bash
KEY=k3
READER=7

# 找出這個 key 對應的原始資料集檔名。
ORIGINAL_FILE=""
for i in "${!KEYS[@]}"; do
  if [[ "${KEYS[$i]}" == "$KEY" ]]; then ORIGINAL_FILE="${FILES[$i]}"; fi
done
printf 'key=%s original=%s writer=vm%s reader=vm%s\n' "$KEY" "$ORIGINAL_FILE" "$WRITER" "$READER"

show_cli "$READER" "get $KEY $(out "$READER" "t1_get_$KEY")"
remote "$READER" "tail -n 10 $(out "$READER" "t1_get_$KEY")"
diff_on "$READER" "$(out "$READER" "t1_get_$KEY")" "$(ds "$READER" "$ORIGINAL_FILE")"
```

確認 `ORIGINAL_FILE` 非空、get 顯示 `completed OK`，以及 diff 顯示 `[PASS]`。

### 1.3 keyID、sorted membership、replica logs、liststore

```bash
show_cli "$READER" "ls $KEY"
show_cli "$READER" "list_mem_ids"
REPS=($(replicas_of "$KEY" "$READER"))
echo "五個 replica VM（ring 順序）：${REPS[*]}"
[[ ${#REPS[@]} -eq 5 ]] || echo "STOP: 未取得五個 replicas，先確認 ls 輸出與 N 設定"

for n in "${REPS[@]}"; do
  echo "=== vm$n request logs ==="
  remote "$n" "cd $REPO_DIR && grep -F -- '$KEY' logs/machine.$n.log | tail -n 12"
done

# 依 TA 指定修改；若要展示『確實存有該 key』，請從 REPS 中選。
STORE_VM=${REPS[0]}
show_cli "$STORE_VM" "liststore"
```

用 `list_mem_ids` 的排序找第一個 `nodeID >= keyID`，從該點開始的五個節點須與 `ls` 完全一致；
到 ring 尾端時繞回開頭。依 nodeID 判斷順序，不能用 VM 編號排序。
若 TA 選到非 replica，該節點的 `liststore` 應沒有這個 key。

## 2. Failures 與 Strong consistency

沿用 Test 1 的 `KEY`、`REPS`、`ORIGINAL_FILE`。
全程保留 `.env`、`data/` 與 `config/machines.json`；重啟使用既有資料及相同 port、N、MACHINE_ID。
本節直接使用 `kill_vm`，它執行 `pkill -9`；`kill_mp.sh` 使用一般 `kill`，不適合展示這裡要求的 SIGKILL。

### 2.1 TA 選兩個 replicas，kill -9，再 put 新值

以下先隨機選兩個；TA 若自行指定，將 `KILL1` 改成 REPS 中的兩個不同編號，例如 `KILL1=(2 5)`。
coordinator 也可以被選中。

```bash
KILL1=($(printf '%s\n' "${REPS[@]}" | shuf -n 2))
echo "第一次 crash：${KILL1[*]}；全部 replicas：${REPS[*]}"

# writer 必須仍存活；不必是 replica。
WRITER2=$(pick_vm_not_in "${KILL1[@]}")
NEW_FILE=business_6  # 改成 TA 指定的新檔案

for n in "${KILL1[@]}"; do kill_vm "$n"; done
sleep 3
show_cli "$WRITER2" "list_mem_ids"
show_cli "$WRITER2" "ls $KEY"
show_cli "$WRITER2" "put $KEY $(ds "$WRITER2" "$NEW_FILE")"
```

確認兩個成員標成 down，但仍留在 membership 中；`ls` 的五個 replicas 不變。
記錄成功 put 的新 `version=`，等 `completed OK` 後再繼續。

### 2.2 重啟這兩台，再 crash 原本另外三台中的兩台

```bash
bash run_mp.sh "${KILL1[@]}"
sleep 10
show_cli "$WRITER2" "list_mem_ids"
read -r -p "確認重啟兩台都 up=true 且 nodeID 不變後按 Enter；否則 Ctrl-C：" _

REM=()
for n in "${REPS[@]}"; do
  in_list "$n" "${KILL1[@]}" || REM+=("$n")
done
KILL2=($(printf '%s\n' "${REM[@]}" | shuf -n 2))
echo "第二次 crash：${KILL2[*]}；必須從 ${REM[*]} 中挑兩台"
# TA 指定時，在下方 kill 前替換 KILL2=(... ...)。

for n in "${KILL2[@]}"; do kill_vm "$n"; done
sleep 3

ALIVE3=("${KILL1[@]}")
for n in "${REM[@]}"; do
  in_list "$n" "${KILL2[@]}" || ALIVE3+=("$n")
done
echo "目前三個存活 replicas：${ALIVE3[*]}"
```

先確認重啟的兩台已 `up=true`、nodeID 與 Test 1 相同，才執行第二次 crash。
若 10 秒不足以收斂，繼續等候並重查。

### 2.3 Pre-check：只讀取兩個重啟 replicas 的 local value/version

這一步要在 quorum get 之前做，以觀察重啟時的 on-disk 舊資料。

```bash
for n in "${KILL1[@]}"; do
  show_cli "$n" "getfromreplica machine-$n $KEY $(out "$n" "t2_pre_$KEY")"
  remote "$n" "tail -n 5 $(out "$n" "t2_pre_$KEY")"
  diff_on "$n" "$(out "$n" "t2_pre_$KEY")" "$(ds "$n" "$ORIGINAL_FILE")"
done

# TA 選仍存活的 reader；此處先給一台存活 replica 作為預設。
READER2=${ALIVE3[0]}
show_cli "$READER2" "list_mem_ids"
show_cli "$READER2" "ls $KEY"
```

記錄兩台重啟節點的 version，對照 Test 1 的版本與 Test 2 新 put 的版本。
如果 local copy 已是新值，對原始檔的 diff 會失敗，需再對 `NEW_FILE` 比對並說明實際版本；
不要將該 pre-check 的舊檔 diff 當作最終 Strong get 的判定。

### 2.4 TA 選 reader，get 新值並 diff

`READER2` 可改成 TA 指定的任一存活 VM，不可選 `KILL2`。

```bash
show_cli "$READER2" "get $KEY $(out "$READER2" "t2_get_$KEY")"
remote "$READER2" "tail -n 10 $(out "$READER2" "t2_get_$KEY")"
diff_on "$READER2" "$(out "$READER2" "t2_get_$KEY")" "$(ds "$READER2" "$NEW_FILE")"
```

應回傳 Test 2 成功 put 的新值及版本。

### 2.5 對三個存活 replicas 分別 getfromreplica、diff、看 logs

```bash
for n in "${ALIVE3[@]}"; do
  show_cli "$READER2" "getfromreplica machine-$n $KEY $(out "$READER2" "t2_rep${n}_$KEY")"
  diff_on "$READER2" "$(out "$READER2" "t2_rep${n}_$KEY")" "$(ds "$READER2" "$NEW_FILE")"
done

for n in "${ALIVE3[@]:1}"; do
  diff_on "$READER2" "$(out "$READER2" "t2_rep${ALIVE3[0]}_$KEY")" "$(out "$READER2" "t2_rep${n}_$KEY")"
done

for n in "${ALIVE3[@]}"; do
  echo "=== vm$n request logs ==="
  remote "$n" "cd $REPO_DIR && grep -F -- '$KEY' logs/machine.$n.log | tail -n 15"
done
```

確認三份的 `version=` 相同，且所有 diff 通過；logs 應包含實際處理 key 的 `receivedget` / `respondedget`。

## 3. Eventual-RR、七個 clients concurrent puts、read repair

### 3.1 恢復全部節點，切到 eventual-RR

```bash
bash run_mp.sh "${KILL2[@]}"
sleep 10
for n in {1..10}; do
  show_cli "$n" "consistency_mode eventual-RR"
done
sleep 5
show_cli 1 "list_mem_ids"
show_cli 1 "ls $KEY"
```

確認所有節點都 up，mode 顯示 `N=5, R=2, W=2`，且 ring identities 與 replica 集合不變。
**目前實作在 Strong 與 Eventual 間切換會清空 value store，但保留 membership。**
下一步因此必須先重新 put 同一個 `KEY`。模式切換不會修改 R/W；若不為 2，需在 demo 前調整各台 `.env` 並重啟。

### 3.2 Failure-free put、稍候、get

```bash
WRITER3=1
READER3=7
BASE_FILE=business_7  # 依 TA 指定修改
SETTLE=20

show_cli "$WRITER3" "put $KEY $(ds "$WRITER3" "$BASE_FILE")"
sleep "$SETTLE"
show_cli "$READER3" "get $KEY $(out "$READER3" "t3_initial_$KEY")"
remote "$READER3" "tail -n 10 $(out "$READER3" "t3_initial_$KEY")"
diff_on "$READER3" "$(out "$READER3" "t3_initial_$KEY")" "$(ds "$READER3" "$BASE_FILE")"
```

### 3.3 Fail 一個 replica；從至少七個存活 clients multiput

以下隨機選一個 replica。TA 指定時，在 kill 前覆寫 `FAIL_VM`，且須選 REPS 中的一台。

```bash
FAIL_VM=$(printf '%s\n' "${REPS[@]}" | shuf -n 1)
echo "crash replica vm$FAIL_VM"
kill_vm "$FAIL_VM"
sleep 3

# 選七個不同且存活的 clients；同一組也可依 TA 要求手動指定。
LIVE=()
for n in {1..10}; do
  [[ "$n" == "$FAIL_VM" ]] || LIVE+=("$n")
done
MULTI_VMS=($(printf '%s\n' "${LIVE[@]}" | shuf -n 7))
WRITER3=${MULTI_VMS[0]}
READER3=${MULTI_VMS[1]}
ADDRS=()
for n in "${MULTI_VMS[@]}"; do ADDRS+=("machine-$n"); done
ADDR_LIST=$(IFS=,; echo "${ADDRS[*]}")
echo "七個 concurrent clients：${MULTI_VMS[*]}"

show_cli "$WRITER3" "multiput $KEY $ADDR_LIST"
MULTI_OUT="$LAST"
printf '%s\n' "$MULTI_OUT"
```

實際送進 CLI 的語法例如 `multiput k3 machine-1,machine-2,machine-3,machine-4,machine-5,machine-6,machine-8`，
須排除已故障的 VM。確認七個 clients 都各自輸出成功與 `sha256=`，不能只看最後的 `multiput completed`。
每個 client 會使用自己產生的隨機 1 KiB value。

### 3.4 恢復故障 replica，先讀 local version/value

```bash
bash run_mp.sh "$FAIL_VM"
sleep 10
show_cli "$READER3" "list_mem_ids"
show_cli "$FAIL_VM" "getfromreplica machine-$FAIL_VM $KEY $(out "$FAIL_VM" "t3_recovered_$KEY")"
remote "$FAIL_VM" "sha256sum $(out "$FAIL_VM" "t3_recovered_$KEY")"
```

確認恢復為相同 nodeID、`up=true`，記錄此時的 local version。
這一步先不要用一般 get，以免先觸發 read repair。

### 3.5 Get 觸發 read repair，檢查 reader 的 background logs

```bash
show_cli "$READER3" "get $KEY $(out "$READER3" "t3_read_$KEY")"
sleep 3
remote "$READER3" "cd $REPO_DIR && grep READ_REPAIR logs/machine.$READER3.log | grep -F -- '$KEY' | tail -n 15"
```

記錄 get 回傳的 version，查看 background comparison 與 repair 的結果。
R=2/W=2 不保證第一次 get 立即取得所有 replicas 中的最大版本；接著要等 background repair，再確認收斂。

### 3.6 五個 replicas 的 version、value、輸入 SHA-256

```bash
sleep "$SETTLE"
VERSIONS=()
SHAS=()
for n in "${REPS[@]}"; do
  show_cli "$READER3" "getfromreplica machine-$n $KEY $(out "$READER3" "t3_final_rep${n}_$KEY")"
  VERSIONS+=("$(version_of "$LAST")")
  SHAS+=("$(sha_on "$READER3" "$(out "$READER3" "t3_final_rep${n}_$KEY")")")
done

for i in "${!REPS[@]}"; do
  echo "vm${REPS[$i]} ${VERSIONS[$i]} sha256=${SHAS[$i]}"
done

for n in "${REPS[@]:1}"; do
  diff_on "$READER3" "$(out "$READER3" "t3_final_rep${REPS[0]}_$KEY")" "$(out "$READER3" "t3_final_rep${n}_$KEY")"
done

if [[ -n "${VERSIONS[0]}" && $(printf '%s\n' "${VERSIONS[@]}" | sort -u | wc -l) -eq 1 ]]; then
  echo "PASS: 五個 replicas 的 version 相同"
else
  echo "FAIL: 版本尚未收斂，或 getfromreplica 未成功"
fi

if [[ -n "${SHAS[0]}" && $(printf '%s\n' "${SHAS[@]}" | sort -u | wc -l) -eq 1 ]] &&
   grep -Fq "sha256=${SHAS[0]}" <<< "$MULTI_OUT"; then
  echo "PASS: 五份 value 相同，且 SHA-256 符合其中一次 concurrent put 的輸入"
else
  echo "FAIL: value 不一致，或不符合 multiput 的輸入 SHA-256"
fi
```

目前 `multiput` 不接受輸入檔參數，並會刪除隨機值的暫存檔。上述指令可以直接 diff 五個 replica 的輸出，
並以 SHA-256 核對 concurrent put 的輸入值；若 TA 嚴格要求「與保留的原始輸入檔直接 diff」，
現有 CLI 無法完整展示該項，需先修改程式以保留 multiput 的輸入檔，或支援指定各 client 的資料集檔案。

## 已有的自動測試指令

若要使用既有腳本逐步停頓展示，可以另開 shell，從 `demo/scripts` 執行：

```bash
PAUSE=1 KEYS="k1 k2 k3 k4 k5" FILES="business_1 business_2 business_3 business_4 business_5" \
  WRITER=1 READER=7 GET_KEY=k3 STORE_VM=6 bash test1_put_get_replicas.sh

PAUSE=1 KEY=k3 NEW_FILE=business_6 bash test2_failures_strong.sh

# 先用 run_mp.sh 重啟 Test 2 輸出中列出的 KILL2 兩台，再執行：
PAUSE=1 KEY=k3 FILE=business_7 SETTLE=20 bash test3_eventual_rr.sh
```

自動腳本與手動指令稿擇一跑完整流程；Test 1 前需先確認 Strong mode，Test 3 前確認 10 台全部存活。
