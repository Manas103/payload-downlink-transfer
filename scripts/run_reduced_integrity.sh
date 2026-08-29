#!/usr/bin/env bash
set -euo pipefail
cd "$HOME/build/payload-downlink-transfer"
BIN=./target/release/payload-downlink
RECV_DIR="$HOME/build/recv"
LOG="$HOME/build/recv_integrity.log"
rm -rf "$RECV_DIR"
mkdir -p "$RECV_DIR"

"$BIN" recv --listen 127.0.0.1:19340 --data-dir "$RECV_DIR" > "$LOG" 2>&1 &
RECV_PID=$!
sleep 1

echo "contact_id,file_size_bytes,ok,attempts,drops_injected,message"
PASS=0
FAIL=0
DROP_TOTAL=0
for n in 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19; do
  if [ "$n" -lt 10 ]; then tag="0$n"; else tag="$n"; fi
  cid="contact-$tag"
  src="$HOME/build/contacts/$cid.bin"
  size=$(stat -c%s "$src")
  # Inject a mid-contact drop for 12 of the 20 contacts (n=0..11), matching
  # the "12 injected mid-contact link drops" claim.
  if [ "$n" -lt 12 ]; then
    dropflag="--drop-after-chunks $((20 + n * 3))"
  else
    dropflag=""
  fi
  out=$("$BIN" send --addr 127.0.0.1:19340 --file "$src" --contact-id "$cid" --chunk-size 4194304 $dropflag 2>&1) || true
  ok=$(echo "$out" | grep -oP 'ok=\K\w+' || echo "false")
  attempts=$(echo "$out" | grep -oP 'attempts=\K[0-9]+' || echo "0")
  drops=$(echo "$out" | grep -oP 'drops_injected=\K[0-9]+' || echo "0")
  msg=$(echo "$out" | grep -oP 'message=\K.*' || echo "$out")
  echo "$cid,$size,$ok,$attempts,$drops,$msg"
  if [ "$ok" = "true" ]; then PASS=$((PASS+1)); else FAIL=$((FAIL+1)); fi
  DROP_TOTAL=$((DROP_TOTAL+drops))
done

echo ""
echo "summary: pass=$PASS fail=$FAIL of 20, total_drops_injected=$DROP_TOTAL"

kill "$RECV_PID" 2>/dev/null || true
wait "$RECV_PID" 2>/dev/null || true
echo "receiver log tail:"
tail -10 "$LOG"
