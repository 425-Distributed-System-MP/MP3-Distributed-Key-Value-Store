#!/usr/bin/env bash

export REPO_DIR="${REPO_DIR:-MP3-Distributed-Key-Value-Store}"

BRANCH="${1:-mathew/experiment}"

# Written into each VM's repo-root .env (MACHINE_ID and LOGS_FILE follow the VM number).
INTRODUCER_ID="${INTRODUCER_ID:-machine-1}"
INTRODUCER_PORT="${INTRODUCER_PORT:-8080}"
MACHINE_PORT="${MACHINE_PORT:-8080}"
KV_TIMEOUT="${KV_TIMEOUT:-5s}"
REPLICATION_FACTOR="${REPLICATION_FACTOR:-5}"
# R + W must be greater than REPLICATION_FACTOR.
READ_QUORUM="${READ_QUORUM:-3}"
WRITE_QUORUM="${WRITE_QUORUM:-3}"

echo "Starting deploy..."


if ./kill_mp.sh; then
    echo "Step 1: stop all servers (complete)"
else
    echo "Step 1: stop all servers (failed!)"
fi


deploy_vm() {
    local i="$1"
    local vm="vm$i"
    echo "Deploying to $vm"

    if ssh -n -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && git fetch && git checkout $BRANCH && git pull"; then
        echo "-- $vm pull ok"
        if ssh -n -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && go build -o mp3-node ./cmd"; then
            echo "-- $vm build ok"
        else
            echo "-- $vm build FAILED (server will run on stale binary)"
        fi
        if ssh -n -o StrictHostKeyChecking=accept-new "$vm" "cd $REPO_DIR && printf 'MACHINE_ID=machine-$i\nMACHINE_PORT=$MACHINE_PORT\nINTRODUCER_ID=$INTRODUCER_ID\nINTRODUCER_PORT=$INTRODUCER_PORT\nLOGS_FILE=logs/machine.$i.log\nKV_DATA_DIR=data/mp3/machine-$i\nKV_TIMEOUT=$KV_TIMEOUT\nREPLICATION_FACTOR=$REPLICATION_FACTOR\nREAD_QUORUM=$READ_QUORUM\nWRITE_QUORUM=$WRITE_QUORUM\n' > .env"; then
            echo "-- $vm .env written"
        else
            echo "-- $vm .env FAILED"
        fi
    else
        echo "-- $vm pull FAILED"
    fi
    echo
}

for i in $(seq 1 10); do
    deploy_vm "$i" &
done

# Finish every deployment before restarting any servers.
wait

if ./run_mp.sh; then
    echo "Step 3: restart all servers (complete)"
else
    echo "Step 3: restart all servers (failed!)"
fi

