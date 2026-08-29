#!/usr/bin/env bash
set -euo pipefail
cd "$HOME/build/payload-downlink-transfer"
BIN=./target/release/payload-downlink
rm -f /tmp/pdl-smoke/big2g.bin
START=$(date +%s)
"$BIN" genfile --path /tmp/pdl-smoke/big2g.bin --size-mb 2048 --seed 1
END=$(date +%s)
echo "elapsed=$((END-START))s"
ls -la /tmp/pdl-smoke/big2g.bin
