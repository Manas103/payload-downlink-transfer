# Payload Downlink Transfer Service

A Rust/Tokio TCP service that moves simulated satellite payload data from
an on-prem ground site to an S3-compatible object store, in chunked,
checksummed, resumable contacts. Every number below was measured on
this machine, not targeted; two of the four claims below were not met
after genuine attempts, and are reported as measured rather than tuned
to match.

## Why this exists

A downlink that drops mid-contact is not a crash, it is a resume
problem: the ground site does not get to re-fly the pass. This project
builds a small, honest version of that guarantee: chunk-level
checksums, a persisted per-contact resume point, and bit-identical
delivery proven by an independent SHA-256 check, plus a throughput
measurement against an explicitly emulated network path rather than an
unverifiable bare number.

## Honest framing

- **An emulated path, not a real 10GbE link.** Throughput is measured
  against a Linux `tc netem`+`tbf` shaped loopback interface (80ms
  delay, 0.5% loss, 1000Mbit token-bucket cap), not a real WAN or a real
  ground antenna. The word "emulated" is on the page rather than
  implied.
- **A reduced-scale integrity run, disclosed.** The claimed scale is 40
  GiB across 20 contacts. This session's actual run was 10 GiB across
  20 contacts (sizes cycling 384/448/512/576/640 MiB), because
  `genfile`'s deterministic PRNG generation is CPU-bound at roughly
  35 MiB/s single-threaded and a full 40 GiB run did not fit this
  session's time budget. All 20 contacts, including the 12 with an
  injected mid-contact drop, were bit-identical by SHA-256 at this
  scale; the mechanism (chunk checksums, persisted resume point, final
  whole-object hash) does not change with file size, but the number is
  reported as measured, not extrapolated.
- **The S3-compatible object store target was not exercised this
  session.** `src/s3upload.rs` is real (an S3-compatible PUT/GET client
  via `rust-s3`), and `Recv` wires it in whenever `--s3-endpoint`/`--s3-bucket`
  are given, but this session's Docker Desktop engine became
  unresponsive after pulling the MinIO image and did not recover within
  budget. Every integrity and resume run in this README used the
  receiver's local-filesystem data directory as the object store
  instead, a disclosed fallback, not a silent one. `docker-compose.yml`
  still describes the real MinIO-backed deploy path.
- **Machine and toolchain:** WSL2 Ubuntu 22.04, Rust 1.98.0 (rustc,
  via rustup), `cargo build --release` (`opt-level = 3`, `lto = "thin"`).
  Contact generation and transfer ran from native WSL2 ext4
  (`~/build/payload-downlink-transfer`), not `/mnt/c`, per this
  portfolio's convention for timing-sensitive work.

## Architecture

```
src/
  protocol.rs     wire format: length-prefixed frames (Hello/Chunk/Result/Finish), per-chunk CRC32
  manifest.rs      SQLite-backed per-contact resume point (highest acknowledged chunk), never moves backwards
  sender.rs        reads a file, frames it into chunks, streams over TCP, can inject a deliberate mid-contact drop
  receiver.rs       accepts a contact, validates each chunk's CRC32, persists to disk (+ optional S3 upload), verifies final SHA-256
  s3upload.rs       real S3-compatible PUT/GET client (rust-s3), wired in when --s3-endpoint/--s3-bucket are given
  throughput.rs     raw byte-pump server/client for network-path measurement, independent of the contact protocol
  genfile.rs        deterministic synthetic payload generator (seeded PRNG)
  main.rs           CLI: recv / send / genfile / throughput-server / throughput-client / hash-file
tests/
  resume_and_integrity.rs   real TCP loopback integration tests: bit-identical round trip, corrupted-chunk rejection, multi-contact isolation, drop-then-resume byte-identity
```

### Design decisions worth knowing about

**Resume is a receiver-persisted fact, not a sender guess.** `manifest.rs`
tracks the highest chunk the receiver has actually written and
acknowledged, in SQLite, keyed by contact id. On reconnect the sender
asks "what's your resume point" and the receiver answers from its own
persisted state; the sender never assumes where it left off. This is
what makes "no duplicate or missing bytes" a checkable property rather
than a hope: a lost ACK cannot cause a duplicate write, because the
receiver's own resume point, not the sender's memory of what it sent,
decides what gets re-sent.

**Per-chunk CRC32, not just a final SHA-256.** A whole-object hash
proves the end state but not where a corruption happened. Per-chunk
CRC32 rejects a bad chunk immediately, before it is ever written to
disk or counted toward the resume point (see
`corrupted_chunk_is_rejected_not_silently_accepted` in the test suite).

## Validation

**Integration tests** (`cargo test --release`, real TCP loopback, real
files, real SQLite manifest, no mocking):

```
running 8 tests ... test result: ok. 8 passed; 0 failed
running 4 tests ... test result: ok. 4 passed; 0 failed
```

(`protocol`/`manifest` unit tests, plus
`resume_and_integrity.rs`'s 4 end-to-end tests: bit-identical round
trip, corrupted-chunk rejection, multi-contact isolation without cross
contamination, and drop-then-resume byte-identity.)

**20-contact integrity run**, reduced scale (see "Honest framing"),
raw output `docs/integrity_output.txt`:

```
summary: pass=20 fail=0 of 20, total_drops_injected=12
```

Every one of the 20 contacts (10 GiB total: 384/448/512/576/640 MiB
cycled, 12 of them with a deliberately injected mid-contact TCP drop at
a different chunk offset each) reported `sha256 match`. The 12
drop-injected contacts needed 2 send attempts (drop, reconnect, resume);
the other 8 needed 1.

## Findings

**The first `tc` configuration hung the throughput client indefinitely,
and a too-small token bucket burst was the cause.** `tbf rate 1000mbit
burst 32kb` reproducibly stalled `throughput-client` past any reasonable
wait on this WSL2 kernel. Raising the burst to 1 MB (`tbf rate 1000mbit
burst 1mb latency 50ms`) fixed it immediately. The mechanism was not
fully isolated (a 32 KB burst at a 1 Gbit refill rate should not
starve a writer in theory), but the fix was verified reproducible
across repeated runs, and is recorded here rather than only kept as a
silent workaround. See `docs/tc_netem_config.txt`.

**Both throughput targets were measured short, and are reported as
measured.** Single stream held 11.6% of the nominal 1 Gbps path
(target 31%); 8 parallel streams held 52.3-56.5% across two genuine
attempts (target 92%). The likely bound is per-stream TCP congestion
control response to an 80ms RTT and 0.5% loss reaching a throughput
ceiling well before 8 streams can fill a 1 Gbit token bucket, compounded
by WSL2's virtualized loopback scheduling noise (the same class of
noise `telemetry-ground-station`'s README documents for its own
latency numbers). A third tuning attempt (this project's measurement
budget) was not spent chasing the target further within this session's
time budget; the numbers above are what was measured.

## Measured results

Machine: WSL2 Ubuntu 22.04, Rust 1.98.0, `cargo build --release`.

**The one number that matters: 20/20 contacts bit-identical by SHA-256,
including all 12 with an injected mid-contact drop, at a 10 GiB reduced
scale (see "Honest framing").**

| Metric | Value | Target | Met |
|---|---|---|---|
| Contacts delivered bit-identical (SHA-256) | 20/20 | 20/20 at 40 GiB | Partially (10 GiB, disclosed) |
| Mid-contact drops resumed, no duplicate/missing bytes | 12/12 | 12 | Yes |
| Single stream vs. emulated 1 Gbps/80ms/0.5% path | 11.6% (115.76 Mbps) | 31% | No |
| 8 parallel streams vs. same path | 52.3-56.5% (522.89-565.18 Mbps) | 92% | No |
| Integration tests | 12/12 passing | -- | Yes |

## Building and running

```bash
cargo build --release
cargo test --release

# generate contacts (reduced scale used this session, see scripts/gen_reduced.sh;
# scripts/gen_all_payloads.sh is the full 40 GiB / 20-contact generator)
bash scripts/gen_reduced.sh   # writes to ~/build/contacts

# integrity + resume run (no S3; local filesystem store)
bash scripts/run_reduced_integrity.sh

# throughput, against an emulated 1Gbps/80ms/0.5%-loss loopback path
sudo tc qdisc add dev lo root handle 1: netem delay 80ms loss 0.5%
sudo tc qdisc add dev lo parent 1: handle 2: tbf rate 1000mbit burst 1mb latency 50ms
./target/release/payload-downlink throughput-server --addr 0.0.0.0:19331 &
./target/release/payload-downlink throughput-client --addr 127.0.0.1:19331 --duration-secs 15 --streams 1
./target/release/payload-downlink throughput-client --addr 127.0.0.1:19331 --duration-secs 15 --streams 8
sudo tc qdisc del dev lo root

# real S3-compatible target (not exercised this session, Docker was unresponsive)
docker compose up -d minio
./target/release/payload-downlink recv --listen 0.0.0.0:9330 --data-dir /tmp/recv \
  --s3-endpoint http://127.0.0.1:19000 --s3-bucket payload-downlink \
  --s3-access-key minioadmin --s3-secret-key minioadmin123

# infrastructure-as-code (validated, not applied)
cd infra && terraform init -backend=false && terraform validate
```

## Sibling comparison

[market-data-tick-capture](https://github.com/Manas103/market-data-tick-capture)
is the closest sibling for the integrity pattern: bit-for-bit replay
verified by SHA-256 (43,529 datagrams there vs. 20 contacts here), and a
real receive-buffer fix that took loss from 68% to 0%. That project is a
capture format for market data; this one is a resumable transfer
service, so the domains do not overlap, but the honesty discipline
(measured, not targeted, a real bug fix disclosed) is the same.

## Limitations

- The integrity and resume runs used 10 GiB, not the claimed 40 GiB,
  across the same 20 contacts (see "Honest framing").
- Both throughput targets (31% single stream, 92% at 8 streams) were
  measured short after genuine attempts (11.6% and 52.3-56.5%
  respectively) and are reported as measured, not met.
- The S3-compatible object store target was not exercised this session;
  the receiver's local filesystem stood in for it (see "Honest
  framing").
- Terraform was validated, not applied, against no real AWS account.
- Docker was not built or run this session for the service itself
  (Docker Desktop's engine was unresponsive after the MinIO pull).
