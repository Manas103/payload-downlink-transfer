//! Deterministic synthetic payload generator. Uses a seeded xorshift64
//! stream instead of `/dev/urandom` or a crypto RNG because generating tens
//! of gigabytes needs to be CPU-cheap; the data is clearly synthetic and
//! the seed is recorded so any file is reproducible.
use anyhow::Result;
use std::io::Write;
use std::path::Path;

pub fn generate(path: &Path, size_bytes: u64, seed: u64) -> Result<()> {
    let mut file = std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(path)?);
    let mut state = seed | 1;
    let mut block = vec![0u8; 1 << 20];
    let mut written = 0u64;
    while written < size_bytes {
        for chunk in block.chunks_mut(8) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let bytes = state.to_le_bytes();
            for (i, b) in chunk.iter_mut().enumerate() {
                *b = bytes[i.min(7)];
            }
        }
        let remaining = size_bytes - written;
        let n = std::cmp::min(remaining, block.len() as u64) as usize;
        file.write_all(&block[..n])?;
        written += n as u64;
    }
    file.flush()?;
    Ok(())
}
