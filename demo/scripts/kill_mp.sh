
vms=()
if [[ $# -eq 0 ]]; then
    for i in $(seq 1 10); do vms+=("$i"); done
else
    for arg in "$@"; do vms+=("$arg"); done
fi

echo "Stopping MP1 on: ${vms[*]}"
echo

for i in "${vms[@]}"; do
    vm="vm$i"
    echo "$vm:"

    SERVER_PID=$(ssh -n -o StrictHostKeyChecking=accept-new "$vm" "pgrep -u \"\$(whoami)\" mp1-server")
    CLIENT_PID=$(ssh -n -o StrictHostKeyChecking=accept-new "$vm" "pgrep -u \"\$(whoami)\" mp1-client")

    if [ -z "$SERVER_PID" ]; then
        echo "PID: (No server running)"
    else
        if ssh -n "$vm" "kill -9 \"$SERVER_PID\""; then
            echo "Server PID: ${SERVER_PID} (Stopped)"
        else
            echo "Failed to stop server process ${SERVER_PID}"
        fi
    fi

    if [ -z "$CLIENT_PID" ]; then
        echo "PID: (No client running)"
    else
        if ssh -n "$vm" "kill "$CLIENT_PID""; then
            echo "Client PID: ${CLIENT_PID} (Stopped)"
        else
            echo "Failed to stop client process ${CLIENT_PID}"
        fi
    fi
    echo
done

echo "Stopped MP1 on ${vms[*]}"