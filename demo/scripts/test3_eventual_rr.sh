#!/usr/bin/env bash
# Test 3: concurrent puts under eventual-RR (R=2, W=2). All 10 nodes must be running
# (restart any still down from test 2 first: ./run_mp.sh N ...).
#
# Editable (env vars): KEY (same as tests 1-2), FILE (single-writer put), WRITER,
#   READER, FAIL_VM (replica to crash; default random replica), MULTI_VMS (>=7 live
#   client VMs for multiput; default MULTI_COUNT random live VMs), SETTLE (seconds to
#   wait for read repair).
source "$(dirname "$0")/demo_common.sh"

KEY="${KEY:-k1}"
FILE="${FILE:-business_7}"
WRITER="${WRITER:-1}"
SETTLE="${SETTLE:-15}"
MULTI_COUNT="${MULTI_COUNT:-7}"

banner "Test 3: eventual-RR, concurrent puts on key $KEY"

step "Switch all $NUM_VMS processes to eventual-RR"
for n in $(seq 1 "$NUM_VMS"); do
  echo "vm$n: $(cli "$n" "consistency_mode eventual-RR")"
done
sleep 3
pause

REPS=($(replicas_of "$KEY" "$WRITER"))
(( ${#REPS[@]} == 5 )) || { echo "expected 5 replicas, got: ${REPS[*]}"; exit 1; }
echo "Replicas of $KEY: ${REPS[*]}"
FAIL_VM="${FAIL_VM:-$(printf '%s\n' "${REPS[@]}" | pick_random 1)}"
READER="${READER:-$(pick_vm_not_in "$WRITER" "$FAIL_VM")}"
prepare_out_dirs "$WRITER" "$READER" "${REPS[@]}"

step "Failure-free put + get"
show_cli "$WRITER" "put $KEY $(ds "$WRITER" "$FILE")"
echo "waiting ${SETTLE}s..."; sleep "$SETTLE"
OUTF=$(out "$READER" "t3_get1_$KEY")
show_cli "$READER" "get $KEY $OUTF"
diff_on "$READER" "$OUTF" "$(ds "$READER" "$FILE")"
pause

step "Fail replica vm$FAIL_VM"
kill_vm "$FAIL_VM"; sleep 2
pause

step "Concurrent puts (multiput) from live VMs"
LIVE=(); for n in $(seq 1 "$NUM_VMS"); do [[ "$n" != "$FAIL_VM" ]] && LIVE+=("$n"); done
MULTI_VMS=(${MULTI_VMS:-$(printf '%s\n' "${LIVE[@]}" | pick_random "$MULTI_COUNT" | tr '\n' ' ')})
(( ${#MULTI_VMS[@]} >= 7 )) || echo "${C_Y}warning: spec asks for at least 7 clients${C_0}"
ADDRS=(); for n in "${MULTI_VMS[@]}"; do ADDRS+=("$(vm_addr "$n")"); done
show_cli "$WRITER" "multiput $KEY $(IFS=,; echo "${ADDRS[*]}")"
MULTI_OUT="$LAST"
pause

step "Restart vm$FAIL_VM with existing data; inspect its (possibly stale) value/version"
start_vm "$FAIL_VM"; echo "waiting ${REJOIN_WAIT}s..."; sleep "$REJOIN_WAIT"
show_cli "$FAIL_VM" "getfromreplica $(vm_addr "$FAIL_VM") $KEY $(out "$FAIL_VM" "t3_recovered_before_$KEY")"
pause

step "Get (triggers background comparison / read repair)"
OUTF=$(out "$READER" "t3_get2_$KEY")
show_cli "$READER" "get $KEY $OUTF"
echo "returned $(version_of "$LAST")"
# The node that ran the get logs the comparison and any repair, not the replicas.
sleep 3
echo "Read-repair log on vm$READER (the node that ran the get):"
remote "$READER" "cd $REPO_DIR && grep READ_REPAIR logs/machine.$READER.log | tail -n 6 | cut -c1-400"
pause

step "Check read repair: wait ${SETTLE}s, then getfromreplica on all 5 replicas"
sleep "$SETTLE"
VERSIONS=(); SHAS=()
for n in "${REPS[@]}"; do
  OUTF=$(out "$READER" "t3_final_rep${n}_$KEY")
  show_cli "$READER" "getfromreplica $(vm_addr "$n") $KEY $OUTF"
  VERSIONS+=("$(version_of "$LAST")")
  SHAS+=("$(sha_on "$READER" "$OUTF")")
done
echo
for i in "${!REPS[@]}"; do echo "vm${REPS[$i]} ${VERSIONS[$i]} sha256=${SHAS[$i]}"; done

if [[ $(printf '%s\n' "${VERSIONS[@]}" | sort -u | wc -l) == 1 ]]; then pass "all replicas hold ${VERSIONS[0]}"; else failm "replica versions differ"; fi
if [[ $(printf '%s\n' "${SHAS[@]}" | sort -u | wc -l) == 1 ]]; then pass "all replica values identical"; else failm "replica values differ"; fi
if grep -q "sha256=${SHAS[0]}" <<<"$MULTI_OUT"; then pass "converged value matches one of the multiput values"; else failm "converged value not among multiput sha256 values (check manually)"; fi

if (( FAILED )); then echo "${C_R}Test 3: FAILURES${C_0}"; else echo "${C_G}Test 3: all checks passed${C_0}"; fi
exit $FAILED
