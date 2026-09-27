export REPO_DIR="${REPO_DIR:-MP2-Distributed-Group-Membership}"

BRANCH="${1:-main}"

# Written into each VM's repo-root .env (MACHINE_ID and LOGS_FILE follow the VM number).
INTRODUCER_ID="${INTRODUCER_ID:-machine-1}"
INTRODUCER_PORT="${INTRODUCER_PORT:-8080}"
MACHINE_PORT="${MACHINE_PORT:-8080}"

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
        if ssh -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && go build -o mp2-node ./mp2/cmd/mp2"; then
            echo "-- $vm build ok"
        else
            echo "-- $vm build FAILED (server will run on stale binary)"
        fi
        if ssh -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && printf 'MACHINE_ID=machine-$i\nMACHINE_PORT=$MACHINE_PORT\nINTRODUCER_ID=$INTRODUCER_ID\nINTRODUCER_PORT=$INTRODUCER_PORT\nLOGS_FILE=logs/machine.$i.log\n' > .env"; then
            echo "-- $vm .env written"
        else
            echo "-- $vm .env FAILED"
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

