export REPO_DIR="${REPO_DIR:-Distributed-Log-Querier}"

BRANCH="${1:-main}"

echo "Starting deploy..."


if ./kill_mp.sh; then
    echo "Step 1: stop all servers (complete)"
else
    echo "Step 1: stop all servers (failed!)"
fi


for i in $(seq 1 10); do
    vm="vm$i"
    echo "Deploying to $vm"

     if ssh -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && git fetch && git checkout $BRANCH && git pull"; then
        echo "-- $vm pull ok"
        if ssh -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && go build -o mp1-server ./internal/server && go build -o mp1-client ./internal/client"; then
            echo "-- $vm build ok"
        else
            echo "-- $vm build FAILED (server will run on stale binary)"
        fi
    else
        echo "-- $vm pull FAILED"
    fi
    echo
done

if ./run_mp.sh; then
    echo "Step 3: restart all servers (complete)"
else
    echo "Step 3: restart all servers (failed!)"
fi

