//! Filesystem-backed stand-in for an S3-style object store (phase A of the handoff).
//!
//! Keys are deterministic, `{tenant_id}/{store_id}/{event_id}.mp4`, so retrying an upload
//! rewrites the same key with the same bytes: idempotent without any coordination.

use std::io;
use std::path::{Path, PathBuf};

use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ObjectStorage {
    root: PathBuf,
    bucket: String,
}

impl ObjectStorage {
    pub fn new(root: impl AsRef<Path>) -> io::Result<Self> {
        std::fs::create_dir_all(&root)?;
        Ok(Self { root: root.as_ref().canonicalize()?, bucket: "incident-clips".into() })
    }

    pub fn key_for(tenant_id: &str, store_id: &str, event_id: &Uuid) -> String {
        format!("{tenant_id}/{store_id}/{event_id}.mp4")
    }

    pub fn uri_for(&self, key: &str) -> String {
        format!("objstore://{}/{key}", self.bucket)
    }

    pub fn key_from_uri(&self, uri: &str) -> Option<String> {
        uri.strip_prefix(&format!("objstore://{}/", self.bucket)).map(str::to_owned)
    }

    /// Write-to-temp then rename: readers see the old object or the new one, never half.
    pub fn put(&self, key: &str, data: &[u8]) -> io::Result<String> {
        let path = self.path(key)?;
        std::fs::create_dir_all(path.parent().expect("keys always have a parent"))?;
        let tmp = path.with_extension(format!("{}.tmp", Uuid::new_v4().simple()));
        std::fs::write(&tmp, data)?;
        std::fs::rename(&tmp, &path)?;
        Ok(self.uri_for(key))
    }

    pub fn get(&self, key: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.path(key)?)
    }

    pub fn exists(&self, key: &str) -> bool {
        self.path(key).is_ok_and(|p| p.is_file())
    }

    fn path(&self, key: &str) -> io::Result<PathBuf> {
        let safe = !key.starts_with('/') && key.split('/').all(|c| !c.is_empty() && c != "." && c != "..");
        if !safe {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("unsafe object key {key:?}")));
        }
        Ok(self.root.join(key))
    }
}
