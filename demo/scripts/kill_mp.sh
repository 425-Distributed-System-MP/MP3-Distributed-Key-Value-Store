
vms=()
if [[ $# -eq 0 ]]; then
    for i in $(seq 1 10); do vms+=("$i"); done
else
    for arg in "$@"; do vms+=("$arg"); done
fi

echo "Stopping mp2-node on: ${vms[*]}"
echo

for i in "${vms[@]}"; do
    vm="vm$i"
    echo "$vm:"

    NODE_PID=$(ssh -n -o StrictHostKeyChecking=accept-new "$vm" "pgrep -u \"\$(whoami)\" -x mp2-node")

    if [ -z "$NODE_PID" ]; then
        echo "PID: (No mp2-node running)"
    else
        if ssh -n "$vm" "kill \"$NODE_PID\""; then
            echo "mp2-node PID: ${NODE_PID} (Stopped)"
        else
            echo "Failed to stop mp2-node process ${NODE_PID}"
        fi
    fi

    if ssh -n "$vm" "tmux kill-session -t mp2 2>/dev/null"; then
        echo "tmux session mp2 (Closed)"
    else
        echo "tmux session mp2 (none)"
    fi
    echo
done

echo "Stopped mp2-node on ${vms[*]}"
