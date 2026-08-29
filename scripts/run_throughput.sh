#!/usr/bin/env bash
set -euo pipefail
cd "$HOME/build/payload-downlink-transfer"
BIN=./target/release/payload-downlink
DOCS="/mnt/c/Users/Manas/Downloads/Total Job Application process flow/projects/payload-downlink-transfer/docs"
mkdir -p "$DOCS"

echo "=== tc netem setup on lo: 80ms delay, 0.5% loss, ~1Gbps rate cap ===" | tee "$DOCS/tc_netem_config.txt"
sudo tc qdisc del dev lo root 2>/dev/null || true
sudo tc qdisc add dev lo root handle 1: netem delay 80ms loss 0.5% 2>&1 | tee -a "$DOCS/tc_netem_config.txt"
sudo tc qdisc add dev lo parent 1: handle 2: tbf rate 1000mbit burst 32kb latency 400ms 2>&1 | tee -a "$DOCS/tc_netem_config.txt"
tc qdisc show dev lo | tee -a "$DOCS/tc_netem_config.txt"

"$BIN" throughput-server --addr 0.0.0.0:19331 > "$HOME/build/tp_server.log" 2>&1 &
SRV_PID=$!
sleep 1

echo "" | tee -a "$DOCS/tc_netem_config.txt"
echo "=== single stream, 15s ===" | tee "$DOCS/throughput_single_stream.txt"
"$BIN" throughput-client --addr 127.0.0.1:19331 --duration-secs 15 --streams 1 2>&1 | tee -a "$DOCS/throughput_single_stream.txt"

echo "=== 8 parallel streams, 15s ===" | tee "$DOCS/throughput_8_streams.txt"
"$BIN" throughput-client --addr 127.0.0.1:19331 --duration-secs 15 --streams 8 2>&1 | tee -a "$DOCS/throughput_8_streams.txt"

kill "$SRV_PID" 2>/dev/null || true
wait "$SRV_PID" 2>/dev/null || true

sudo tc qdisc del dev lo root 2>&1 | tee -a "$DOCS/tc_netem_config.txt" || true
echo "cleanup done, lo qdisc:" | tee -a "$DOCS/tc_netem_config.txt"
tc qdisc show dev lo | tee -a "$DOCS/tc_netem_config.txt"
