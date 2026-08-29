//! Ground-network ingest side: accepts connections, writes chunks to a
//! positional staging file, checkpoints resume state, and on contact
//! completion verifies the assembled object's SHA-256 and (optionally)
//! uploads it to the configured S3-compatible store.
use crate::manifest::{Manifest, CHECKPOINT_EVERY};
use crate::protocol::{self, ContactResult, Frame};
use crate::s3upload::{self, S3Target};
use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::OpenOptions;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, SeekFrom};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

pub struct ReceiverConfig {
    pub listen_addr: String,
    pub data_dir: PathBuf,
    pub s3: Option<S3Target>,
}

fn staging_path(data_dir: &Path, contact_id: &str) -> PathBuf {
    data_dir.join(format!("{contact_id}.partial"))
}

pub fn result_path(data_dir: &Path, contact_id: &str) -> PathBuf {
    data_dir.join(format!("{contact_id}.result.json"))
}

pub async fn run_server(cfg: ReceiverConfig) -> Result<()> {
    let listener = TcpListener::bind(&cfg.listen_addr).await?;
    tracing::info!("receiver listening on {}", cfg.listen_addr);
    run_server_with_listener(listener, cfg.data_dir, cfg.s3).await
}

/// Same as `run_server` but takes an already-bound listener, so tests and
/// benchmark harnesses can bind an ephemeral port (`127.0.0.1:0`) and learn
/// the actual address before the accept loop starts.
pub async fn run_server_with_listener(
    listener: TcpListener,
    data_dir: PathBuf,
    s3: Option<S3Target>,
) -> Result<()> {
    std::fs::create_dir_all(&data_dir)?;
    let manifest_path = data_dir.join("manifest.db");
    let manifest = Arc::new(Mutex::new(Manifest::open(&manifest_path)?));
    let data_dir = Arc::new(data_dir);
    let s3 = Arc::new(s3);
    loop {
        let (stream, peer) = listener.accept().await?;
        tracing::info!("accepted connection from {peer}");
        let manifest = manifest.clone();
        let data_dir = data_dir.clone();
        let s3 = s3.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, &data_dir, manifest, s3).await {
                tracing::warn!("connection from {peer} ended: {e:#}");
            }
        });
    }
}

/// Handles exactly one connection attempt for one contact. Returning `Ok`
/// does not imply the contact finished; a dropped connection before
/// `Finish` is a normal, expected outcome under fault injection and simply
/// leaves the manifest at whatever it last checkpointed.
async fn handle_connection(
    mut stream: TcpStream,
    data_dir: &Path,
    manifest: Arc<Mutex<Manifest>>,
    s3: Arc<Option<S3Target>>,
) -> Result<()> {
    let hello = protocol::read_hello(&mut stream).await?;
    let contact_id = hello.contact_id.clone();

    let resume_from = {
        let m = manifest.lock().await;
        m.resume_point(&contact_id)?
    };
    protocol::write_resume_info(&mut stream, resume_from).await?;
    tracing::info!(
        "contact {contact_id}: resuming from chunk {resume_from} of {} (file_size={})",
        hello.total_chunks, hello.file_size
    );

    let path = staging_path(data_dir, &contact_id);
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .read(true)
        .open(&path)
        .await
        .context("opening staging file")?;
    // Pre-size the file so writes at arbitrary offsets never fail.
    if file.metadata().await?.len() < hello.file_size {
        file.set_len(hello.file_size).await?;
    }

    let mut local_next = resume_from;
    let mut payload_buf: Vec<u8> = Vec::with_capacity(hello.chunk_size as usize);
    let mut since_checkpoint = 0u64;

    loop {
        let frame = protocol::read_frame_header(&mut stream).await?;
        match frame {
            Frame::Chunk(hdr) => {
                protocol::read_chunk_payload(&mut stream, &mut payload_buf, hdr.len as usize).await?;
                let actual_crc = crc32fast::hash(&payload_buf);
                if actual_crc != hdr.crc32 {
                    anyhow::bail!(
                        "chunk {} crc mismatch (expected {:08x}, got {:08x}), dropping connection",
                        hdr.index, hdr.crc32, actual_crc
                    );
                }
                file.seek(SeekFrom::Start(hdr.index * hello.chunk_size as u64)).await?;
                file.write_all(&payload_buf).await?;
                if hdr.index + 1 > local_next {
                    local_next = hdr.index + 1;
                }
                since_checkpoint += 1;
                if since_checkpoint >= CHECKPOINT_EVERY {
                    file.flush().await?;
                    let m = manifest.lock().await;
                    m.checkpoint(&contact_id, local_next)?;
                    since_checkpoint = 0;
                }
            }
            Frame::Finish => {
                file.flush().await?;
                file.sync_all().await?;
                {
                    let m = manifest.lock().await;
                    m.checkpoint(&contact_id, local_next)?;
                }
                break;
            }
        }
    }

    if local_next != hello.total_chunks {
        let result = ContactResult {
            ok: false,
            assembled_sha256: [0u8; 32],
            message: format!(
                "incomplete: have {local_next} of {} chunks",
                hello.total_chunks
            ),
        };
        protocol::write_result(&mut stream, &result).await?;
        return Ok(());
    }

    // Independent re-read of the assembled file to hash it: this does not
    // trust `local_next`'s bookkeeping, it hashes the actual bytes on disk.
    let assembled_sha256 = hash_file(&path).await?;
    let ok = assembled_sha256 == hello.file_sha256;

    {
        let m = manifest.lock().await;
        m.mark_completed(&contact_id, hello.total_chunks, hello.file_size, hello.chunk_size)?;
    }

    let mut message = if ok {
        "sha256 match".to_string()
    } else {
        "sha256 MISMATCH".to_string()
    };

    if ok {
        if let Some(target) = s3.as_ref() {
            match s3upload::upload_file(target, &contact_id, &path).await {
                Ok(()) => message.push_str("; uploaded to object store"),
                Err(e) => {
                    tracing::warn!("s3 upload failed for {contact_id}: {e:#}");
                    message.push_str(&format!("; s3 upload FAILED: {e}"));
                }
            }
        }
    }

    let result = ContactResult {
        ok,
        assembled_sha256,
        message,
    };
    write_result_json(data_dir, &contact_id, &result, &hello)?;
    protocol::write_result(&mut stream, &result).await?;
    Ok(())
}

async fn hash_file(path: &Path) -> Result<[u8; 32]> {
    let file = tokio::fs::File::open(path).await?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}

fn write_result_json(
    data_dir: &Path,
    contact_id: &str,
    result: &ContactResult,
    hello: &protocol::Hello,
) -> Result<()> {
    let path = result_path(data_dir, contact_id);
    let json = format!(
        "{{\n  \"contact_id\": \"{}\",\n  \"ok\": {},\n  \"assembled_sha256\": \"{}\",\n  \"sender_sha256\": \"{}\",\n  \"file_size\": {},\n  \"total_chunks\": {},\n  \"message\": \"{}\"\n}}\n",
        contact_id,
        result.ok,
        hex::encode(result.assembled_sha256),
        hex::encode(hello.file_sha256),
        hello.file_size,
        hello.total_chunks,
        result.message.replace('"', "'"),
    );
    std::fs::write(path, json)?;
    Ok(())
}

pub mod hex {
    pub fn encode(bytes: [u8; 32]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }
}
