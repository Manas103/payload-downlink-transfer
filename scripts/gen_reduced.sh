#!/usr/bin/env bash
# Reduced-scale contact generation used for this session's integrity run
# (see README "Honest framing" for why: full 40 GiB generation is CPU-bound
# single-threaded PRNG work that did not fit this session's time budget).
set -euo pipefail
cd "$HOME/build/payload-downlink-transfer"
BIN=./target/release/payload-downlink
mkdir -p "$HOME/build/contacts"
SIZES=(384 448 512 576 640)
TOTAL=0
for n in 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19; do
  idx=$((n % 5))
  mb=${SIZES[$idx]}
  seed=$((1000+n))
  if [ "$n" -lt 10 ]; then tag="0$n"; else tag="$n"; fi
  outp="$HOME/build/contacts/contact-$tag.bin"
  "$BIN" genfile --path "$outp" --size-mb "$mb" --seed "$seed" >/dev/null
  TOTAL=$((TOTAL+mb))
done
echo "total_mb=$TOTAL"
du -sh "$HOME/build/contacts"
