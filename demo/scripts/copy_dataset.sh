#!/usr/bin/env bash
# Copies the demo dataset (business_1 ... business_20) to ~/dataset on vm1..vm10.
# Usage: ./copy_dataset.sh PATH_TO_DOWNLOADED_DATASET
# Override: DEST (remote directory, default dataset), COUNT (files, default 20).

SRC="${1:?usage: $0 PATH_TO_DOWNLOADED_DATASET}"
DEST="${DEST:-dataset}"
COUNT="${COUNT:-20}"

for f in $(seq 1 "$COUNT"); do
    [ -f "$SRC/business_$f" ] || { echo "missing $SRC/business_$f"; exit 1; }
done

failed=()
for i in $(seq 1 10); do
    vm="vm$i"
    echo "Copying to $vm:$DEST"
    if ssh -n -o StrictHostKeyChecking=accept-new "$vm" "mkdir -p $DEST" \
        && scp -q -o StrictHostKeyChecking=accept-new "$SRC"/business_* "$vm:$DEST/"; then
        have=$(ssh -n "$vm" "ls $DEST | grep -c '^business_'")
        echo "-- $vm has $have files"
        [ "$have" -ge "$COUNT" ] || failed+=("$vm")
    else
        failed+=("$vm")
    fi
done

if [ "${#failed[@]}" -gt 0 ]; then
    echo "FAILED: ${failed[*]}"
    exit 1
fi
echo "Dataset copied to all 10 VMs"
