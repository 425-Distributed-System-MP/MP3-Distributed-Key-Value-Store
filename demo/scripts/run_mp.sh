
REPO_DIR="${REPO_DIR:-Distributed-Log-Querier}"

vms=()
if [[ $# -eq 0 ]]; then
    for i in $(seq 1 10); do vms+=("$i"); done
else
    for arg in "$@"; do vms+=("$arg"); done
fi

echo "Starting mp1-server on: ${vms[*]}"
echo

for i in "${vms[@]}"; do
    vm="vm$i"
    echo "Starting server on $vm"

    ssh -n -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && mkdir -p logs && { nohup ./mp1-server > logs/${vm}.server.out 2>&1 < /dev/null & echo PID: \$!; }"    
    echo
done

echo "Launched server on ${vms[*]}"