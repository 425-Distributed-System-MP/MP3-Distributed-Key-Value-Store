#!/usr/bin/env bash
# Shared helpers for the demo test scripts (source me; do not run directly).
#
# Run the test scripts from a machine that has ssh aliases vm1..vm10 (same as
# deploy.sh / run_mp.sh). Each node's CLI lives in the tmux session "mp3"; we
# type commands into it with `tmux send-keys` and read the result back with
# `tmux capture-pane`, so the TA can still `tmux attach -t mp3` and watch.
#
# Everything below is overridable from the environment, e.g.
#   KEYS="a b c d e" WRITER=3 READER=8 ./test1_put_get_replicas.sh

DEMO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ----------------------------- editable parameters -----------------------------
NUM_VMS="${NUM_VMS:-10}"
REPO_DIR="${REPO_DIR:-MP3-Distributed-Key-Value-Store}"   # on each VM, relative to $HOME
TMUX_SESSION="${TMUX_SESSION:-mp3}"
DATASET_DIR="${DATASET_DIR:-\$HOME/dataset}"               # dir on every VM holding business_1..business_20
OUT_DIR="${OUT_DIR:-\$HOME/demo_out}"                      # where get/getfromreplica write on each VM
CLI_TIMEOUT="${CLI_TIMEOUT:-30}"                           # seconds to wait for one CLI command
REJOIN_WAIT="${REJOIN_WAIT:-10}"                           # seconds to let a restarted node rejoin
PAUSE="${PAUSE:-0}"                                        # PAUSE=1 waits for Enter between steps
# -------------------------------------------------------------------------------

SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

C_B=$'\e[1;36m'; C_G=$'\e[1;32m'; C_R=$'\e[1;31m'; C_Y=$'\e[1;33m'; C_0=$'\e[0m'
banner() { echo; echo "${C_B}=== $* ===${C_0}"; }
step()   { echo; echo "${C_Y}--- $* ---${C_0}"; }
pass()   { echo "${C_G}[PASS]${C_0} $*"; }
failm()  { echo "${C_R}[FAIL]${C_0} $*"; FAILED=1; }
pause()  { if [[ "$PAUSE" == 1 ]]; then read -r -p "(enter to continue) " _; fi; }
FAILED=0

# remote VM_NUM CMD...  -> run a shell command on vmN
remote() { local n=$1; shift; ssh -n "${SSH_OPTS[@]}" "vm$n" "$@"; }

# The Go CLI does not expand $HOME, so resolve it per VM before passing paths.
declare -A _HOME
vm_home() { local n=$1; [[ -n "${_HOME[$n]:-}" ]] || _HOME[$n]=$(remote "$n" 'echo $HOME' | tr -d '\r'); echo "${_HOME[$n]}"; }
abs() { local n=$1 p=$2; echo "${p//\$HOME/$(vm_home "$n")}"; }
ds()  { abs "$1" "$DATASET_DIR/$2"; }   # ds VM FILE  -> absolute dataset path on that VM
out() { abs "$1" "$OUT_DIR/$2"; }       # out VM FILE -> absolute output path on that VM

prepare_out_dirs() { local n; for n in "$@"; do remote "$n" "mkdir -p $(abs "$n" "$OUT_DIR")"; done; }

# ----------------------------- CLI driving -----------------------------
_pane() { remote "$1" "tmux capture-pane -p -J -t $TMUX_SESSION -S -"; }

# cli VM_NUM "command ..."  -> types the command into vmN's CLI, waits for the next
# prompt, and prints the command's output. Capture with x=$(cli ...).
cli() {
  local n=$1; shift; local cmd="$*"
  remote "$n" "tmux clear-history -t $TMUX_SESSION" >/dev/null 2>&1
  local p0; p0=$(_pane "$n" | grep -c '^Enter command')
  remote "$n" "tmux send-keys -t $TMUX_SESSION -l '$cmd'; tmux send-keys -t $TMUX_SESSION Enter"
  local deadline=$((SECONDS + CLI_TIMEOUT)) pane
  while (( SECONDS < deadline )); do
    sleep 0.5
    pane=$(_pane "$n")
    if (( $(grep -c '^Enter command' <<<"$pane") > p0 )); then
      awk -v c="$cmd" '
        { l[NR]=$0; if ($0==c) last=NR }
        END { for (i=last+1;i<=NR;i++) { if (l[i] ~ /^Enter command/) break; if (l[i]=="" || l[i] ~ /^20[0-9][0-9]-.*: (received|responded)/ || index(l[i], "[SYSTEM]")) continue; print l[i] } }' <<<"$pane"
      return 0
    fi
  done
  echo "TIMEOUT waiting for '$cmd' on vm$n" >&2
  return 1
}

# show_cli VM "command" -> run, print with a header, result also left in $LAST
show_cli() {
  local n=$1; shift
  echo "${C_B}vm$n> $*${C_0}"
  LAST=$(cli "$n" "$@")
  echo "$LAST"
}

# ----------------------------- ring helpers -----------------------------
# The ring is built from config/machines.json, so read the VM-number-to-host table
# from vm1's copy of it (once). deploy.sh runs machine-N on vmN.
MACHINE_TABLE="${TMPDIR:-/tmp}/demo_machines.$$"
trap 'rm -f "$MACHINE_TABLE"' EXIT
machine_table() {   # lines of "N host"
  [[ -s "$MACHINE_TABLE" ]] || remote 1 "cat $REPO_DIR/config/machines.json" | tr -d '\r' \
    | sed -n 's/.*"id": *"machine-\([0-9]*\)", *"host": *"\([^"]*\)".*/\1 \2/p' > "$MACHINE_TABLE"
  cat "$MACHINE_TABLE"
}
# vm_addr N -> how to name vmN in a CLI command (the CLI accepts machine IDs)
vm_addr() { echo "machine-$1"; }
# addr_to_vm host:port -> VM number
addr_to_vm() {
  local host=${1%%:*}
  machine_table | awk -v h="$host" '$2 == h { print $1; found = 1 } END { exit !found }' || { echo "unknown"; return 1; }
}
# replicas_of KEY [via_vm] -> VM numbers of the replicas, in ring order
replicas_of() {
  local key=$1 via=${2:-1} addr
  cli "$via" "ls $key" | awk '/nodeID=/ && $1 !~ /^keyID=/ {print $1}' | while read -r addr; do addr_to_vm "$addr"; done
}

# kill_vm N -> kill -9 the process (NOT the VM)
kill_vm() { echo "kill -9 mp3-node on vm$1"; remote "$1" 'pkill -9 -u "$(whoami)" -x mp3-node; true'; }
# start_vm N -> relaunch mp3-node in a fresh tmux session (on-disk data is kept)
start_vm() { echo "restarting mp3-node on vm$1"; (cd "$DEMO_DIR" && REPO_DIR="$REPO_DIR" bash run_mp.sh "$1" >/dev/null); }

in_list() { local v=$1; shift; local x; for x in "$@"; do [[ "$x" == "$v" ]] && return 0; done; return 1; }
pick_random() { shuf -n "$1"; }   # pick_random N < list-one-per-line

# version_of "$output" -> version=...
version_of() { grep -o 'version=[^ ]*' <<<"$1" | head -1; }

# diff_on VM FILE_A FILE_B -> run diff on the VM, print PASS/FAIL
diff_on() {
  local n=$1 a=$2 b=$3
  if remote "$n" "diff -q '$a' '$b'"; then pass "vm$n: $(basename "$a") identical to $(basename "$b")"; else failm "vm$n: $a differs from $b"; fi
}
sha_on() { remote "$1" "sha256sum '$2' | cut -d' ' -f1"; }

pick_vm_not_in() { # excluded VM numbers as args -> a random other VM number
  local n
  for n in $(seq 1 "$NUM_VMS" | shuf); do in_list "$n" "$@" || { echo "$n"; return; }; done
}
