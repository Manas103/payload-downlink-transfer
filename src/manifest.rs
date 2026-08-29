//! Receiver-side durable resume state: one row per contact, holding the
//! highest contiguous chunk index that has actually been written to the
//! staging file on disk. This is the only state a reconnect needs.
//!
//! Correctness note: chunk writes are positional (`seek` to `index *
//! chunk_size`, then write) and therefore idempotent. The manifest is
//! allowed to lag behind the true on-disk state (we checkpoint every
//! `CHECKPOINT_EVERY` chunks, not every single one) because a sender that
//! resumes from a slightly stale checkpoint will simply re-send and
//! overwrite a handful of already-correct bytes. The manifest is NEVER
//! allowed to advance ahead of what is actually on disk, which is the
//! direction that would cause real data loss.
use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use std::path::Path;

pub const CHECKPOINT_EVERY: u64 = 64;

pub struct Manifest {
    conn: Connection,
}

impl Manifest {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).context("opening manifest sqlite db")?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS contacts (
                contact_id TEXT PRIMARY KEY,
                next_chunk_index INTEGER NOT NULL,
                total_chunks INTEGER,
                file_size INTEGER,
                chunk_size INTEGER,
                completed INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL DEFAULT (datetime('now'))
             );",
        )?;
        Ok(Self { conn })
    }

    /// Returns the chunk index to resume from (0 if the contact is new).
    pub fn resume_point(&self, contact_id: &str) -> Result<u64> {
        let mut stmt = self
            .conn
            .prepare("SELECT next_chunk_index FROM contacts WHERE contact_id = ?1")?;
        let mut rows = stmt.query(params![contact_id])?;
        if let Some(row) = rows.next()? {
            Ok(row.get::<_, i64>(0)? as u64)
        } else {
            self.conn.execute(
                "INSERT INTO contacts (contact_id, next_chunk_index) VALUES (?1, 0)",
                params![contact_id],
            )?;
            Ok(0)
        }
    }

    pub fn checkpoint(&self, contact_id: &str, next_chunk_index: u64) -> Result<()> {
        self.conn.execute(
            "UPDATE contacts SET next_chunk_index = ?2, updated_at = datetime('now')
             WHERE contact_id = ?1 AND next_chunk_index < ?2",
            params![contact_id, next_chunk_index as i64],
        )?;
        Ok(())
    }

    pub fn mark_completed(&self, contact_id: &str, total_chunks: u64, file_size: u64, chunk_size: u32) -> Result<()> {
        self.conn.execute(
            "UPDATE contacts SET completed = 1, next_chunk_index = ?2,
                total_chunks = ?3, file_size = ?4, chunk_size = ?5, updated_at = datetime('now')
             WHERE contact_id = ?1",
            params![contact_id, total_chunks as i64, total_chunks as i64, file_size as i64, chunk_size as i64],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn new_contact_resumes_from_zero() {
        let dir = tempdir().unwrap();
        let m = Manifest::open(&dir.path().join("m.db")).unwrap();
        assert_eq!(m.resume_point("c1").unwrap(), 0);
    }

    #[test]
    fn checkpoint_advances_resume_point() {
        let dir = tempdir().unwrap();
        let m = Manifest::open(&dir.path().join("m.db")).unwrap();
        assert_eq!(m.resume_point("c1").unwrap(), 0);
        m.checkpoint("c1", 40).unwrap();
        assert_eq!(m.resume_point("c1").unwrap(), 40);
    }

    #[test]
    fn checkpoint_never_moves_backwards() {
        let dir = tempdir().unwrap();
        let m = Manifest::open(&dir.path().join("m.db")).unwrap();
        m.resume_point("c1").unwrap();
        m.checkpoint("c1", 100).unwrap();
        // A stale/late checkpoint for an earlier point must not regress the
        // durable resume point; regressing would just cause harmless
        // re-sends, but it must never advance past truth either way, and
        // this asserts the "never regress on a stale write" half.
        m.checkpoint("c1", 30).unwrap();
        assert_eq!(m.resume_point("c1").unwrap(), 100);
    }

    #[test]
    fn contacts_are_independent() {
        let dir = tempdir().unwrap();
        let m = Manifest::open(&dir.path().join("m.db")).unwrap();
        m.resume_point("a").unwrap();
        m.resume_point("b").unwrap();
        m.checkpoint("a", 10).unwrap();
        assert_eq!(m.resume_point("a").unwrap(), 10);
        assert_eq!(m.resume_point("b").unwrap(), 0);
    }
}
