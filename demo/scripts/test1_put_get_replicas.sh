#!/usr/bin/env bash
# Test 1: Put + Get + correct replicas on the ring (strong mode).
#
# Editable (env vars): KEYS / FILES (5 parallel lists the TA picks), WRITER,
#   GET_KEY (the key the TA picks), READER (must differ from WRITER),
#   LS_VM (VM for ls/list_mem_ids), STORE_VM (TA-picked VM for liststore).
source "$(dirname "$0")/demo_common.sh"

KEYS=(${KEYS:-k1 k2 k3 k4 k5})
FILES=(${FILES:-business_1 business_2 business_3 business_4 business_5})
WRITER="${WRITER:-1}"
GET_KEY="${GET_KEY:-${KEYS[0]}}"
READER="${READER:-$(pick_vm_not_in "$WRITER")}"
LS_VM="${LS_VM:-$WRITER}"
STORE_VM="${STORE_VM:-$(shuf -i 1-"$NUM_VMS" -n 1)}"
[[ "$READER" != "$WRITER" ]] || { echo "READER must differ from WRITER"; exit 1; }

FILE=""
for i in "${!KEYS[@]}"; do [[ "${KEYS[$i]}" == "$GET_KEY" ]] && FILE="${FILES[$i]}"; done
[[ -n "$FILE" ]] || { echo "GET_KEY $GET_KEY is not in KEYS"; exit 1; }

prepare_out_dirs "$WRITER" "$READER"
banner "Test 1: puts from vm$WRITER, get on vm$READER"

step "Put ${#KEYS[@]} keys from vm$WRITER"
for i in "${!KEYS[@]}"; do
  show_cli "$WRITER" "put ${KEYS[$i]} $(ds "$WRITER" "${FILES[$i]}")"
  if grep -q 'completed' <<<"$LAST" && ! grep -qi 'error\|timeout' <<<"$LAST"; then :; else failm "put ${KEYS[$i]} not acknowledged"; fi
done
pause

step "Check1: get $GET_KEY on vm$READER, show contents, diff against local dataset copy"
OUTF=$(out "$READER" "t1_$GET_KEY")
show_cli "$READER" "get $GET_KEY $OUTF"
remote "$READER" "tail -n 5 '$OUTF'"
diff_on "$READER" "$OUTF" "$(ds "$READER" "$FILE")"
pause

step "Check2: key ID, replicas, and sorted ring"
show_cli "$LS_VM" "ls $GET_KEY"
show_cli "$LS_VM" "list_mem_ids"
REPS=($(replicas_of "$GET_KEY" "$LS_VM"))
echo "Replica VMs in ring order: ${REPS[*]}"
pause

step "Logs on each replica mention the request"
for n in "${REPS[@]}"; do
  echo "--- vm$n (logs/machine.$n.log)"
  remote "$n" "cd $REPO_DIR && grep -i '$GET_KEY' logs/machine.$n.log | tail -n 3" || echo "(no matching log lines)"
done
pause

step "liststore on vm$STORE_VM (TA-picked)"
show_cli "$STORE_VM" "liststore"
if in_list "$STORE_VM" "${REPS[@]}"; then
  if grep -q "^$GET_KEY " <<<"$LAST"; then pass "vm$STORE_VM is a replica and stores $GET_KEY"; else failm "vm$STORE_VM is a replica but does not list $GET_KEY"; fi
else
  if grep -q "^$GET_KEY " <<<"$LAST"; then failm "vm$STORE_VM is not a replica but stores $GET_KEY"; else pass "vm$STORE_VM is not a replica and correctly lacks $GET_KEY"; fi
fi

echo
if (( FAILED )); then echo "${C_R}Test 1: FAILURES${C_0}"; else echo "${C_G}Test 1: all checks passed${C_0}"; fi
exit $FAILED
