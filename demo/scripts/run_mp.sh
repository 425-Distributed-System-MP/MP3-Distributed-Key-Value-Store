
REPO_DIR="${REPO_DIR:-MP3-Distributed-Key-Value-Store}"

# Optional membership port for every node; mp3-node defaults to 8080 when unset.
PORT="${PORT:-}"

vms=()
if [[ $# -eq 0 ]]; then
    for i in $(seq 1 10); do vms+=("$i"); done
else
    for arg in "$@"; do vms+=("$arg"); done
fi

echo "Starting mp3-node on: ${vms[*]}"
echo

for i in "${vms[@]}"; do
    vm="vm$i"
    echo "Starting mp3-node on $vm"

    # The tmux session lives on the VM, so the node survives this SSH connection closing.
    ssh -n -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && mkdir -p logs && tmux kill-session -t mp3 2>/dev/null; tmux new-session -d -s mp3 './mp3-node $PORT'"
    echo "-- attach with: ssh -t $vm tmux attach-session -t mp3"
    echo
done

echo "Launched mp3-node on ${vms[*]}"
