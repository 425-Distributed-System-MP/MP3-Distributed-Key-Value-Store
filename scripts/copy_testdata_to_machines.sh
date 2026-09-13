#!/usr/bin/env bash
# deploy_testdata_logs.sh
#
# Copies each machineXX log folder to its corresponding VM only:
#   testdata/logs/machine01 -> node 01 (local copy)
#   testdata/logs/machine02 -> node 02 (fa26-cs425-7602)
#   ...
#   testdata/logs/machine10 -> node 10 (fa26-cs425-7610)
#
# Each VM only receives its OWN machineXX folder, not all 10.
# Run this from fa26-cs425-7601 (or wherever SELF_ID's node is).

set -uo pipefail

# ===================== Edit these to match your setup =====================
NETID=""
LOCAL_BASE="$HOME/Distributed-Log-Querier/testdata/logs"
REMOTE_BASE="/home/${NETID}/Distributed-Log-Querier/testdata/logs"
SELF_ID="01"
# ============================================================================

SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 -o BatchMode=yes)

log()  { echo "[*] $*"; }
ok()   { echo "[OK] $*"; }
fail() { echo "[FAIL] $*"; }

succeeded=()
failed=()

for i in $(seq -w 1 10); do
    folder="machine${i}"
    src="${LOCAL_BASE}/${folder}"

    if [ ! -d "$src" ]; then
        fail "local folder not found, skipping: ${src}"
        failed+=("node-${i} (missing local folder)")
        continue
    fi

    if [ "$i" == "$SELF_ID" ]; then
        log "copying ${folder} locally (node ${i})"
        mkdir -p "${LOCAL_BASE}"
        # already local -- nothing to copy, just confirm it's in place
        ok "local (node ${i}) already has ${folder}"
        succeeded+=("local")
        continue
    fi

    host="fa26-cs425-76${i}.cs.illinois.edu"
    log "copying ${folder} to ${host} (node ${i})"

    if ssh "${SSH_OPTS[@]}" "${NETID}@${host}" "mkdir -p ${REMOTE_BASE}" \
        && scp -r "${SSH_OPTS[@]}" "$src" "${NETID}@${host}:${REMOTE_BASE}/"; then
        ok "${host}: ${folder} copied"
        succeeded+=("$host")
    else
        fail "${host}: could not copy ${folder}"
        failed+=("$host")
    fi
done

echo "========================================"
echo "Succeeded (${#succeeded[@]}):"
for h in "${succeeded[@]:-}"; do
    [ -n "$h" ] && echo "  - $h"
done

if [ "${#failed[@]}" -gt 0 ]; then
    echo "Failed/skipped (${#failed[@]}):"
    for h in "${failed[@]}"; do
        echo "  - $h"
    done
    exit 1
fi

echo "All machineXX log folders copied to their respective VMs"