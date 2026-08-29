#!/usr/bin/env bash
# Runs all 20 simulated contacts (40 GiB total) against a live receiver,
# unshaped loopback (no tc netem: this is a correctness test, not a
# throughput test, see README "Honest framing"). For the first 3 contacts
# the receiver also uploads to MinIO and this script independently
# downloads and rehashes the object, proving the S3-compatible leg end to
# end without paying for a 40 GiB round trip through MinIO on every contact.
# Regenerate with: bash scripts/run_integrity_suite.sh
set -euo pipefail
cd "$HOME/build/payload-downlink-transfer"
BIN=./target/release/payload-downlink
CONTACTS_DIR="${CONTACTS_DIR:-$HOME/pdl-bench/contacts}"
DATA_DIR="${DATA_DIR:-$HOME/pdl-bench/recv}"
LOG="${LOG:-$HOME/pdl-bench/recv_integrity.log}"
MINIO_SUBSET=3

rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

"$BIN" recv --listen 127.0.0.1:19340 --data-dir "$DATA_DIR" \
  --s3-endpoint http://127.0.0.1:19000 --s3-bucket payload-downlink-integrity \
  --s3-access-key minioadmin --s3-secret-key minioadmin123 \
  > "$LOG" 2>&1 &
RECV_PID=$!
sleep 1

echo "contact_id,file_size_bytes,ok,attempts,message"
PASS=0
FAIL=0
for n in $(seq 0 19); do
  cid="contact-$(printf '%02d' "$n")"
  src="$CONTACTS_DIR/$cid.bin"
  size=$(stat -c%s "$src")
  out=$("$BIN" send --addr 127.0.0.1:19340 --file "$src" --contact-id "$cid" --chunk-size 4194304 2>&1) || true
  ok=$(echo "$out" | grep -oP 'ok=\K\w+' || echo "false")
  attempts=$(echo "$out" | grep -oP 'attempts=\K[0-9]+' || echo "0")
  msg=$(echo "$out" | grep -oP 'message=\K.*' || echo "$out")
  echo "$cid,$size,$ok,$attempts,$msg"
  if [ "$ok" = "true" ]; then PASS=$((PASS+1)); else FAIL=$((FAIL+1)); fi
done

echo ""
echo "summary: pass=$PASS fail=$FAIL of 20"

echo ""
echo "--- MinIO round-trip cross-check (independent download + rehash) for first $MINIO_SUBSET contacts ---"
for n in $(seq 0 $((MINIO_SUBSET - 1))); do
  cid="contact-$(printf '%02d' "$n")"
  src="$CONTACTS_DIR/$cid.bin"
  src_hash=$("$BIN" hash-file --path "$src" | awk '{print $1}')
  dl_path="$HOME/pdl-bench/dl_${cid}.bin"
  python3 "/mnt/c/Users/Manas/Downloads/Total Job Application process flow/projects/payload-downlink-transfer/scripts/verify_sha256.py" \
    --minio-endpoint http://127.0.0.1:19000 --bucket payload-downlink-integrity --key "$cid" \
    --access-key minioadmin --secret-key minioadmin123 --expect-sha256 "$src_hash" --download-to "$dl_path"
done

kill "$RECV_PID" 2>/dev/null || true
wait "$RECV_PID" 2>/dev/null || true
echo "receiver log tail:"
tail -5 "$LOG"
