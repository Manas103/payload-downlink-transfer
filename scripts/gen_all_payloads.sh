#!/usr/bin/env bash
# Generates the 20 simulated-contact source payload files used by the
# integrity benchmark, totaling 40 GiB. Sizes cycle through five values so
# the average is exactly 2 GiB while individual contacts vary.
# Regenerate with: bash scripts/gen_all_payloads.sh <output_dir>
set -euo pipefail
OUT_DIR="${1:-/tmp/pdl-bench/contacts}"
mkdir -p "$OUT_DIR"
cd "$HOME/build/payload-downlink-transfer"
BIN=./target/release/payload-downlink

SIZES_MB=(1536 1792 2048 2304 2560)
i=0
TOTAL_MB=0
for n in $(seq 0 19); do
  idx=$((n % 5))
  size_mb=${SIZES_MB[$idx]}
  seed=$((1000 + n))
  path="$OUT_DIR/contact-$(printf '%02d' "$n").bin"
  if [ -f "$path" ]; then
    have=$(stat -c%s "$path")
    want=$((size_mb * 1024 * 1024))
    if [ "$have" -eq "$want" ]; then
      echo "skip contact-$(printf '%02d' "$n") (already correct size)"
      TOTAL_MB=$((TOTAL_MB + size_mb))
      continue
    fi
  fi
  "$BIN" genfile --path "$path" --size-mb "$size_mb" --seed "$seed"
  TOTAL_MB=$((TOTAL_MB + size_mb))
done
echo "total generated: ${TOTAL_MB} MiB ($(awk "BEGIN{printf \"%.2f\", $TOTAL_MB/1024}") GiB)"
