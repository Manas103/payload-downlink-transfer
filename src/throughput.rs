//! Raw TCP byte-pump benchmark, deliberately separate from the chunked
//! resume protocol. Claims 3 and 4 (single-stream and 8-parallel-stream
//! throughput against an emulated 1 Gbps / 80ms RTT / 0.5% loss path) are
//! about what the network path allows, not about disk I/O or SQLite
//! checkpoints, so this mode skips both and just pumps bytes for a fixed
//! duration, the same shape of measurement `iperf3` makes.
use anyhow::Result;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

pub async fn run_server(addr: &str) -> Result<()> {
    let listener = TcpListener::bind(addr).await?;
    tracing::info!("throughput server listening on {addr}");
    loop {
        let (mut stream, peer) = listener.accept().await?;
        tokio::spawn(async move {
            let mut buf = vec![0u8; 1 << 20];
            let mut total = 0u64;
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => total += n as u64,
                    Err(_) => break,
                }
            }
            tracing::info!("throughput conn from {peer} closed, received {total} bytes");
        });
    }
}

pub struct StreamResult {
    pub bytes_sent: u64,
}

pub async fn run_client(addr: &str, duration_secs: u64, streams: usize) -> Result<Vec<StreamResult>> {
    let deadline = Instant::now() + Duration::from_secs(duration_secs);
    let mut handles = Vec::new();
    let addr = addr.to_string();
    for _ in 0..streams {
        let addr = addr.clone();
        handles.push(tokio::spawn(async move { pump_one(&addr, deadline).await }));
    }
    let mut results = Vec::new();
    for h in handles {
        results.push(h.await??);
    }
    Ok(results)
}

async fn pump_one(addr: &str, deadline: Instant) -> Result<StreamResult> {
    let mut stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true).ok();
    // A fixed pseudo-random 1 MiB block, reused: generating fresh random
    // bytes per write would make the CPU, not the network, the bottleneck
    // at these rates.
    let mut block = vec![0u8; 1 << 20];
    let mut seed: u64 = 0x9E3779B97F4A7C15;
    for b in block.iter_mut() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        *b = (seed & 0xFF) as u8;
    }
    let counter = Arc::new(AtomicU64::new(0));
    while Instant::now() < deadline {
        stream.write_all(&block).await?;
        counter.fetch_add(block.len() as u64, Ordering::Relaxed);
    }
    stream.shutdown().await.ok();
    Ok(StreamResult {
        bytes_sent: counter.load(Ordering::Relaxed),
    })
}
