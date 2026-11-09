#!/usr/bin/env bash
# Test 2: Failures + strong consistency. Run after test 1 (same KEY), still in strong mode.
#
# Editable (env vars): KEY (key from test 1), NEW_FILE (TA picks), WRITER, READER,
#   LS_VM, KILL1 (2 VMs to crash first; default random replicas, may include the
#   coordinator), KILL2 (2 of the remaining 3 replicas to crash second; default random).
source "$(dirname "$0")/demo_common.sh"

KEY="${KEY:-k1}"
NEW_FILE="${NEW_FILE:-business_6}"
LS_VM="${LS_VM:-1}"

REPS=($(replicas_of "$KEY" "$LS_VM"))
(( ${#REPS[@]} == 5 )) || { echo "expected 5 replicas for $KEY, got: ${REPS[*]}"; exit 1; }
echo "Replicas of $KEY: ${REPS[*]}"

KILL1=(${KILL1:-$(printf '%s\n' "${REPS[@]}" | pick_random 2 | tr '\n' ' ')})
REM=(); for r in "${REPS[@]}"; do in_list "$r" "${KILL1[@]}" || REM+=("$r"); done
KILL2=(${KILL2:-$(printf '%s\n' "${REM[@]}" | pick_random 2 | tr '\n' ' ')})
# The 3 replicas alive at the end: the 2 restarted ones plus the 1 never-killed survivor.
ALIVE3=("${KILL1[@]}"); for r in "${REM[@]}"; do in_list "$r" "${KILL2[@]}" || ALIVE3+=("$r"); done
WRITER="${WRITER:-$(pick_vm_not_in "${KILL1[@]}" "${KILL2[@]}")}"
READER="${READER:-$(pick_vm_not_in "${KILL1[@]}" "${KILL2[@]}" "$WRITER")}"
echo "Phase 1 crash: ${KILL1[*]} | Phase 2 crash: ${KILL2[*]} | alive at the end: ${ALIVE3[*]}"
echo "writer=vm$WRITER reader=vm$READER"
prepare_out_dirs "$WRITER" "$READER" "${REPS[@]}"
banner "Test 2: strong mode with failures on key $KEY"

step "Crash two replicas (kill -9): ${KILL1[*]}"
for n in "${KILL1[@]}"; do kill_vm "$n"; done
sleep 2
pause

step "Put succeeds with 2 failed nodes"
show_cli "$WRITER" "put $KEY $(ds "$WRITER" "$NEW_FILE")"
if grep -q 'completed' <<<"$LAST" && ! grep -qi 'error\|timeout' <<<"$LAST"; then pass "put succeeded with 2 replicas down"; else failm "put failed with 2 replicas down"; fi
pause

step "Restart ${KILL1[*]}, then crash ${KILL2[*]}"
for n in "${KILL1[@]}"; do start_vm "$n"; done
echo "waiting ${REJOIN_WAIT}s for restarted nodes to rejoin..."; sleep "$REJOIN_WAIT"
for n in "${KILL2[@]}"; do kill_vm "$n"; done
sleep 2
pause

step "Pre-check: getfromreplica on the 2 restarted replicas (local value + version)"
for n in "${KILL1[@]}"; do
  OUTF=$(out "$n" "t2_pre_$KEY")
  show_cli "$n" "getfromreplica $(vm_addr "$n") $KEY $OUTF"
  if remote "$n" "cmp -s '$OUTF' '$(ds "$n" "$NEW_FILE")'"; then echo "vm$n holds the NEW value (written while it was down or repaired)"; else echo "vm$n holds an OLDER value (missed the put while down); the quorum read below must still return the new one"; fi
done
echo "Ring membership from vm$READER (restarted nodes should be up with original IDs):"
show_cli "$READER" "list_mem_ids"
pause

step "Check1: get on vm$READER, show contents, diff against dataset"
OUTF=$(out "$READER" "t2_get_$KEY")
show_cli "$READER" "get $KEY $OUTF"
remote "$READER" "tail -n 5 '$OUTF'"
diff_on "$READER" "$OUTF" "$(ds "$READER" "$NEW_FILE")"
pause

step "Check2: getfromreplica on the 3 alive replicas: ${ALIVE3[*]}"
for n in "${ALIVE3[@]}"; do
  show_cli "$READER" "getfromreplica $(vm_addr "$n") $KEY $(out "$READER" "t2_rep${n}_$KEY")"
done
for n in "${ALIVE3[@]:1}"; do
  diff_on "$READER" "$(out "$READER" "t2_rep${ALIVE3[0]}_$KEY")" "$(out "$READER" "t2_rep${n}_$KEY")"
done
diff_on "$READER" "$(out "$READER" "t2_rep${ALIVE3[0]}_$KEY")" "$(ds "$READER" "$NEW_FILE")"
echo "Logs on the alive replicas:"
for n in "${ALIVE3[@]}"; do echo "--- vm$n"; remote "$n" "cd $REPO_DIR && grep -i '$KEY' logs/machine.$n.log | tail -n 3"; done

echo
echo "NOTE: vms ${KILL2[*]} are still down. Restart before test 3: ./run_mp.sh ${KILL2[*]}"
if (( FAILED )); then echo "${C_R}Test 2: FAILURES${C_0}"; else echo "${C_G}Test 2: all checks passed${C_0}"; fi
exit $FAILED
