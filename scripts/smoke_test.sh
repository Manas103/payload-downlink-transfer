#!/usr/bin/env bash
set -euo pipefail
cd "$HOME/build/payload-downlink-transfer"
BIN=./target/release/payload-downlink
rm -rf /tmp/pdl-smoke
mkdir -p /tmp/pdl-smoke/recv
"$BIN" genfile --path /tmp/pdl-smoke/src.bin --size-mb 50 --seed 5

"$BIN" recv --listen 127.0.0.1:19330 --data-dir /tmp/pdl-smoke/recv \
  --s3-endpoint http://127.0.0.1:19000 --s3-bucket payload-downlink-smoke \
  --s3-access-key minioadmin --s3-secret-key minioadmin123 \
  > /tmp/pdl-smoke/recv.log 2>&1 &
RECV_PID=$!
sleep 1

"$BIN" send --addr 127.0.0.1:19330 --file /tmp/pdl-smoke/src.bin --contact-id smoke-1 --chunk-size 1048576
echo "send exit=$?"
sleep 1
echo "---result.json---"
cat /tmp/pdl-smoke/recv/smoke-1.result.json
echo "---recv.log tail---"
tail -20 /tmp/pdl-smoke/recv.log
kill "$RECV_PID" 2>/dev/null || true
wait "$RECV_PID" 2>/dev/null || true
echo done
