//! Wire protocol for the payload downlink service.
//!
//! One TCP connection carries exactly one "attempt" at one contact. A contact
//! may span multiple connections if the link drops mid-stream; the receiver's
//! durable manifest (see `manifest.rs`) is what lets a fresh connection pick
//! up where the last one left off.
//!
//! Design choice: chunks are NOT acknowledged one at a time on the wire. TCP
//! already guarantees in-order, uncorrupted delivery for bytes that make it
//! through a live connection, so per-chunk request/response would only add a
//! round trip's worth of idle time per chunk, which is fatal to throughput on
//! a high-RTT path. Instead the receiver durably records "highest contiguous
//! chunk index written" as it goes, and a new connection's first exchange
//! (Hello / ResumeInfo) is the only place resume state changes hands.
use anyhow::{bail, Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const MAGIC: u32 = 0x5044_4C31; // "PDL1"
pub const MSG_CHUNK: u8 = 1;
pub const MSG_FINISH: u8 = 2;

#[derive(Debug, Clone)]
pub struct Hello {
    pub contact_id: String,
    pub file_size: u64,
    pub chunk_size: u32,
    pub total_chunks: u64,
    pub file_sha256: [u8; 32],
}

pub async fn write_hello<W: AsyncWriteExt + Unpin>(w: &mut W, h: &Hello) -> Result<()> {
    let mut buf = Vec::with_capacity(64 + h.contact_id.len());
    buf.extend_from_slice(&MAGIC.to_be_bytes());
    let id_bytes = h.contact_id.as_bytes();
    buf.extend_from_slice(&(id_bytes.len() as u16).to_be_bytes());
    buf.extend_from_slice(id_bytes);
    buf.extend_from_slice(&h.file_size.to_be_bytes());
    buf.extend_from_slice(&h.chunk_size.to_be_bytes());
    buf.extend_from_slice(&h.total_chunks.to_be_bytes());
    buf.extend_from_slice(&h.file_sha256);
    w.write_all(&buf).await.context("writing Hello")?;
    Ok(())
}

pub async fn read_hello<R: AsyncReadExt + Unpin>(r: &mut R) -> Result<Hello> {
    let mut magic = [0u8; 4];
    r.read_exact(&mut magic).await.context("reading Hello magic")?;
    if u32::from_be_bytes(magic) != MAGIC {
        bail!("bad magic in Hello");
    }
    let mut id_len_b = [0u8; 2];
    r.read_exact(&mut id_len_b).await?;
    let id_len = u16::from_be_bytes(id_len_b) as usize;
    let mut id_buf = vec![0u8; id_len];
    r.read_exact(&mut id_buf).await?;
    let contact_id = String::from_utf8(id_buf).context("contact_id not utf8")?;
    let mut file_size_b = [0u8; 8];
    r.read_exact(&mut file_size_b).await?;
    let mut chunk_size_b = [0u8; 4];
    r.read_exact(&mut chunk_size_b).await?;
    let mut total_chunks_b = [0u8; 8];
    r.read_exact(&mut total_chunks_b).await?;
    let mut sha = [0u8; 32];
    r.read_exact(&mut sha).await?;
    Ok(Hello {
        contact_id,
        file_size: u64::from_be_bytes(file_size_b),
        chunk_size: u32::from_be_bytes(chunk_size_b),
        total_chunks: u64::from_be_bytes(total_chunks_b),
        file_sha256: sha,
    })
}

pub async fn write_resume_info<W: AsyncWriteExt + Unpin>(w: &mut W, next_chunk_index: u64) -> Result<()> {
    w.write_all(&next_chunk_index.to_be_bytes()).await?;
    Ok(())
}

pub async fn read_resume_info<R: AsyncReadExt + Unpin>(r: &mut R) -> Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b).await?;
    Ok(u64::from_be_bytes(b))
}

pub struct ChunkHeader {
    pub index: u64,
    pub len: u32,
    pub crc32: u32,
}

pub async fn write_chunk<W: AsyncWriteExt + Unpin>(
    w: &mut W,
    index: u64,
    payload: &[u8],
) -> Result<()> {
    let crc = crc32fast::hash(payload);
    let mut header = [0u8; 1 + 8 + 4 + 4];
    header[0] = MSG_CHUNK;
    header[1..9].copy_from_slice(&index.to_be_bytes());
    header[9..13].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    header[13..17].copy_from_slice(&crc.to_be_bytes());
    w.write_all(&header).await?;
    w.write_all(payload).await?;
    Ok(())
}

pub async fn write_finish<W: AsyncWriteExt + Unpin>(w: &mut W) -> Result<()> {
    w.write_all(&[MSG_FINISH]).await?;
    Ok(())
}

pub enum Frame {
    Chunk(ChunkHeader),
    Finish,
}

/// Reads one frame's header (chunk header, or the finish marker). Caller
/// reads the chunk payload separately with `read_chunk_payload`.
pub async fn read_frame_header<R: AsyncReadExt + Unpin>(r: &mut R) -> Result<Frame> {
    let mut msg_type = [0u8; 1];
    r.read_exact(&mut msg_type).await?;
    match msg_type[0] {
        MSG_CHUNK => {
            let mut idx_b = [0u8; 8];
            r.read_exact(&mut idx_b).await?;
            let mut len_b = [0u8; 4];
            r.read_exact(&mut len_b).await?;
            let mut crc_b = [0u8; 4];
            r.read_exact(&mut crc_b).await?;
            Ok(Frame::Chunk(ChunkHeader {
                index: u64::from_be_bytes(idx_b),
                len: u32::from_be_bytes(len_b),
                crc32: u32::from_be_bytes(crc_b),
            }))
        }
        MSG_FINISH => Ok(Frame::Finish),
        other => bail!("unknown frame type {other}"),
    }
}

pub async fn read_chunk_payload<R: AsyncReadExt + Unpin>(
    r: &mut R,
    buf: &mut Vec<u8>,
    len: usize,
) -> Result<()> {
    buf.resize(len, 0);
    r.read_exact(buf).await?;
    Ok(())
}

#[derive(Debug)]
pub struct ContactResult {
    pub ok: bool,
    pub assembled_sha256: [u8; 32],
    pub message: String,
}

pub async fn write_result<W: AsyncWriteExt + Unpin>(w: &mut W, res: &ContactResult) -> Result<()> {
    let mut buf = Vec::new();
    buf.push(if res.ok { 1 } else { 0 });
    buf.extend_from_slice(&res.assembled_sha256);
    let msg_bytes = res.message.as_bytes();
    buf.extend_from_slice(&(msg_bytes.len() as u16).to_be_bytes());
    buf.extend_from_slice(msg_bytes);
    w.write_all(&buf).await?;
    Ok(())
}

pub async fn read_result<R: AsyncReadExt + Unpin>(r: &mut R) -> Result<ContactResult> {
    let mut ok_b = [0u8; 1];
    r.read_exact(&mut ok_b).await?;
    let mut sha = [0u8; 32];
    r.read_exact(&mut sha).await?;
    let mut msg_len_b = [0u8; 2];
    r.read_exact(&mut msg_len_b).await?;
    let msg_len = u16::from_be_bytes(msg_len_b) as usize;
    let mut msg_buf = vec![0u8; msg_len];
    r.read_exact(&mut msg_buf).await?;
    Ok(ContactResult {
        ok: ok_b[0] == 1,
        assembled_sha256: sha,
        message: String::from_utf8_lossy(&msg_buf).to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    // tokio's AsyncWrite impl for `Vec<u8>` appends (grows the vec); its
    // AsyncWrite impl for `Cursor<Vec<u8>>` does not (it writes into
    // existing capacity like a fixed slice), so tests write into a bare
    // Vec<u8> and then wrap it in a Cursor to read back.

    #[tokio::test]
    async fn hello_round_trips() {
        let h = Hello {
            contact_id: "contact-abc-123".to_string(),
            file_size: 123_456_789,
            chunk_size: 4 * 1024 * 1024,
            total_chunks: 30,
            file_sha256: [0x42; 32],
        };
        let mut buf: Vec<u8> = Vec::new();
        write_hello(&mut buf, &h).await.unwrap();
        let mut reader = Cursor::new(buf);
        let back = read_hello(&mut reader).await.unwrap();
        assert_eq!(back.contact_id, h.contact_id);
        assert_eq!(back.file_size, h.file_size);
        assert_eq!(back.chunk_size, h.chunk_size);
        assert_eq!(back.total_chunks, h.total_chunks);
        assert_eq!(back.file_sha256, h.file_sha256);
    }

    #[tokio::test]
    async fn chunk_round_trips_with_correct_crc() {
        let payload = b"the quick brown fox jumps over the lazy dog".to_vec();
        let mut buf: Vec<u8> = Vec::new();
        write_chunk(&mut buf, 7, &payload).await.unwrap();
        let mut reader = Cursor::new(buf);
        let frame = read_frame_header(&mut reader).await.unwrap();
        let hdr = match frame {
            Frame::Chunk(h) => h,
            Frame::Finish => panic!("expected chunk"),
        };
        assert_eq!(hdr.index, 7);
        assert_eq!(hdr.len as usize, payload.len());
        assert_eq!(hdr.crc32, crc32fast::hash(&payload));
        let mut out = Vec::new();
        read_chunk_payload(&mut reader, &mut out, hdr.len as usize).await.unwrap();
        assert_eq!(out, payload);
    }

    #[tokio::test]
    async fn finish_frame_round_trips() {
        let mut buf: Vec<u8> = Vec::new();
        write_finish(&mut buf).await.unwrap();
        let mut reader = Cursor::new(buf);
        let frame = read_frame_header(&mut reader).await.unwrap();
        assert!(matches!(frame, Frame::Finish));
    }

    #[tokio::test]
    async fn result_round_trips() {
        let res = ContactResult {
            ok: true,
            assembled_sha256: [0x99; 32],
            message: "sha256 match".to_string(),
        };
        let mut buf: Vec<u8> = Vec::new();
        write_result(&mut buf, &res).await.unwrap();
        let mut reader = Cursor::new(buf);
        let back = read_result(&mut reader).await.unwrap();
        assert_eq!(back.ok, res.ok);
        assert_eq!(back.assembled_sha256, res.assembled_sha256);
        assert_eq!(back.message, res.message);
    }
}
