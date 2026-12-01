//! SQLite helpers shared by the edge outbox and the cloud store.
//!
//! WAL mode lets readers proceed while one writer commits. Each unit of work opens its own
//! connection, so a `Database` is safe to share across threads.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, Transaction, TransactionBehavior};

#[derive(Debug, Clone)]
pub struct Database {
    path: PathBuf,
}

impl Database {
    pub fn open(path: impl AsRef<Path>, schema: &str) -> rusqlite::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| rusqlite::Error::ToSqlConversionFailure(e.into()))?;
        }
        let db = Self { path };
        let conn = db.connect()?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.execute_batch(schema)?;
        Ok(db)
    }

    /// `synchronous=FULL`: a committed write survives power loss, not just a process crash.
    pub fn connect(&self) -> rusqlite::Result<Connection> {
        self.connect_with("FULL")
    }

    /// `NORMAL` in WAL mode survives process crashes but may lose the last commits on power
    /// loss. Used for high-rate, low-value writes (the per-frame journal) to avoid an fsync each.
    pub fn connect_with(&self, synchronous: &str) -> rusqlite::Result<Connection> {
        let conn = Connection::open(&self.path)?;
        conn.busy_timeout(Duration::from_secs(10))?;
        conn.pragma_update(None, "synchronous", synchronous)?;
        Ok(conn)
    }

    /// `BEGIN IMMEDIATE` takes the write lock up front, so concurrent writers queue on the
    /// busy timeout instead of failing on a read-to-write lock upgrade. Rolls back on error.
    pub fn transaction<T, E: From<rusqlite::Error>>(
        &self,
        f: impl FnOnce(&Transaction) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut conn = self.connect()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let out = f(&tx)?;
        tx.commit()?;
        Ok(out)
    }
}
