//! Ground site sender: hashes the source file once (cached in a sidecar so
//! repeated reconnects for the same contact do not re-hash a multi-GB file),
//! then streams chunks starting from whatever resume point the receiver
//! reports. Supports deliberately dropping the connection mid-stream to
//! exercise the resume path under fault injection.
use crate::protocol::{self, ContactResult, Hello};
use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::path::Path;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufWriter, SeekFrom};
use tokio::net::TcpStream;

pub struct SendConfig<'a> {
    pub addr: &'a str,
    pub file: &'a Path,
    pub contact_id: String,
    pub chunk_size: u32,
    /// If set, the connection is deliberately severed after this many
    /// *newly sent* chunks in a single attempt, simulating a mid-contact
    /// link drop. Only the first attempt honors this (subsequent
    /// reconnects run to completion) so one invocation models exactly one
    /// drop event.
    pub drop_after_chunks: Option<u64>,
    pub max_attempts: u32,
}

pub async fn hash_file_cached(path: &Path) -> Result<[u8; 32]> {
    let sidecar = path.with_extension(format!(
        "{}.sha256",
        path.extension().and_then(|e| e.to_str()).unwrap_or("")
    ));
    let meta = tokio::fs::metadata(path).await?;
    if let Ok(cached) = tokio::fs::read_to_string(&sidecar).await {
        let mut parts = cached.trim().split(' ');
        if let (Some(hex), Some(size_str)) = (parts.next(), parts.next()) {
            if size_str.parse::<u64>().ok() == Some(meta.len()) && hex.len() == 64 {
                let mut out = [0u8; 32];
                for i in 0..32 {
                    out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)?;
                }
                return Ok(out);
            }
        }
    }
    let hash = hash_file(path).await?;
    let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    let _ = tokio::fs::write(&sidecar, format!("{hex} {}\n", meta.len())).await;
    Ok(hash)
}

async fn hash_file(path: &Path) -> Result<[u8; 32]> {
    let mut file = File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}

pub struct SendOutcome {
    pub result: ContactResult,
    pub attempts: u32,
    pub drops_injected: u32,
}

pub async fn send_contact(cfg: SendConfig<'_>) -> Result<SendOutcome> {
    let meta = tokio::fs::metadata(cfg.file).await?;
    let file_size = meta.len();
    let total_chunks = file_size.div_ceil(cfg.chunk_size as u64).max(1);
    let file_sha256 = hash_file_cached(cfg.file).await?;

    let mut attempts = 0u32;
    let mut drops_injected = 0u32;
    let mut drop_pending = cfg.drop_after_chunks;

    loop {
        attempts += 1;
        if attempts > cfg.max_attempts {
            anyhow::bail!("exceeded max_attempts ({}) without completing contact", cfg.max_attempts);
        }
        let mut stream = TcpStream::connect(cfg.addr)
            .await
            .with_context(|| format!("connecting to {}", cfg.addr))?;
        stream.set_nodelay(true).ok();

        let hello = Hello {
            contact_id: cfg.contact_id.clone(),
            file_size,
            chunk_size: cfg.chunk_size,
            total_chunks,
            file_sha256,
        };
        protocol::write_hello(&mut stream, &hello).await?;
        let resume_from = protocol::read_resume_info(&mut stream).await?;

        let mut file = File::open(cfg.file).await?;
        let mut writer = BufWriter::with_capacity(1 << 20, stream);
        let mut buf = vec![0u8; cfg.chunk_size as usize];
        let mut sent_this_attempt = 0u64;
        let mut dropped = false;

        for index in resume_from..total_chunks {
            if let Some(limit) = drop_pending {
                if sent_this_attempt >= limit {
                    drops_injected += 1;
                    dropped = true;
                    drop_pending = None; // only one deliberate drop per invocation
                    break; // `writer` (and its socket) drops when this iteration ends below
                }
            }
            let offset = index * cfg.chunk_size as u64;
            let this_len = std::cmp::min(cfg.chunk_size as u64, file_size - offset) as usize;
            file.seek(SeekFrom::Start(offset)).await?;
            buf.resize(this_len, 0);
            file.read_exact(&mut buf[..this_len]).await?;
            protocol::write_chunk(&mut writer, index, &buf[..this_len]).await?;
            sent_this_attempt += 1;
        }

        if dropped {
            continue; // reconnect and resume
        }

        protocol::write_finish(&mut writer).await?;
        writer.flush().await?;
        let mut stream = writer.into_inner();
        let result = protocol::read_result(&mut stream).await?;
        return Ok(SendOutcome {
            result,
            attempts,
            drops_injected,
        });
    }
}
