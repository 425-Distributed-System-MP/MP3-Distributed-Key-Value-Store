#!/usr/bin/env bash
# deploy_testdata_logs.sh
#
# Copies each machine.XX.log file to its corresponding VM only:
#   testdata/logs/machine.01.log -> node 01 (local copy)
#   testdata/logs/machine.02.log -> node 02 (fa26-cs425-7602)
#   ...
#   testdata/logs/machine.10.log -> node 10 (fa26-cs425-7610)
#
# Each VM only receives its OWN machine.XX.log file, not all 10.
# Run this from fa26-cs425-7601 (or wherever SELF_ID's node is).

set -uo pipefail

# ===================== Edit these to match your setup =====================
NETID=""
LOCAL_BASE="$HOME/MP2-Distributed-Group-Membership/mp1/testdata/logs"
REMOTE_BASE="/home/${NETID}/MP2-Distributed-Group-Membership/mp1/testdata/logs"
SELF_ID="01"
# ============================================================================

SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 -o BatchMode=yes)

log()  { echo "[*] $*"; }
ok()   { echo "[OK] $*"; }
fail() { echo "[FAIL] $*"; }

succeeded=()
failed=()

for i in $(seq -w 1 10); do
    file="machine.${i}.log"
    src="${LOCAL_BASE}/${file}"

    if [ ! -f "$src" ]; then
        fail "local file not found, skipping: ${src}"
        failed+=("node-${i} (missing local file)")
        continue
    fi

    if [ "$i" == "$SELF_ID" ]; then
        log "${file} already local (node ${i})"
        ok "local (node ${i}) already has ${file}"
        succeeded+=("local")
        continue
    fi

    host="fa26-cs425-76${i}.cs.illinois.edu"
    log "copying ${file} to ${host} (node ${i})"

    if ssh "${SSH_OPTS[@]}" "${NETID}@${host}" "mkdir -p ${REMOTE_BASE}" \
        && scp "${SSH_OPTS[@]}" "$src" "${NETID}@${host}:${REMOTE_BASE}/${file}"; then
        ok "${host}: ${file} copied"
        succeeded+=("$host")
    else
        fail "${host}: could not copy ${file}"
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

echo "All machine.XX.log files copied to their respective VMs"
