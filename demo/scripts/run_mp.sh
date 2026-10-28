
REPO_DIR="${REPO_DIR:-MP2-Distributed-Group-Membership}"

# Optional membership port for every node; mp2-node defaults to 8080 when unset.
PORT="${PORT:-}"

vms=()
if [[ $# -eq 0 ]]; then
    for i in $(seq 1 10); do vms+=("$i"); done
else
    for arg in "$@"; do vms+=("$arg"); done
fi

echo "Starting mp2-node on: ${vms[*]}"
echo

for i in "${vms[@]}"; do
    vm="vm$i"
    echo "Starting mp2-node on $vm"

    # The tmux session lives on the VM, so the node survives this SSH connection closing.
    ssh -n -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && mkdir -p logs && tmux kill-session -t mp2 2>/dev/null; tmux new-session -d -s mp2 './mp2-node $PORT'"
    echo "-- attach with: ssh -t $vm tmux attach-session -t mp2"
    echo
done

echo "Launched mp2-node on ${vms[*]}"
