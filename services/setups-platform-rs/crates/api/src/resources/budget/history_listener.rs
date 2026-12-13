use super::ComputeBudget;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::net::UnixListener;
use tokio::sync::Semaphore;
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

// Only bind inside a private directory with a single writer. Never unlink on startup.
#[allow(dead_code)]
pub(super) struct HistoryListener {
    listener: UnixListener,
    owner: File,
    path: PathBuf,
    identity: (u64, u64),
    pub(super) slots: Arc<Semaphore>,
}

#[allow(dead_code)]
impl HistoryListener {
    pub(super) fn bind(path: &Path, owner: File) -> io::Result<Self> {
        let listener = UnixListener::bind(path)?;
        let meta = fs::symlink_metadata(path)?;
        Ok(Self {
            listener,
            owner,
            path: path.to_owned(),
            identity: (meta.dev(), meta.ino()),
            slots: Arc::new(Semaphore::new(1)),
        })
    }

    pub(super) async fn run(self, pool: Arc<ComputeBudget>, stop: CancellationToken) -> io::Result<()> {
        loop {
            let (socket, _) = tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(()),
                result = self.listener.accept() => result?,
            };
            let slot = self.slots.clone().try_acquire_owned().expect("serial history listener");
            let deadline = Instant::now() + Duration::from_secs(2);
            tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(()),
                result = pool.serve_history_request(socket, &self.owner, deadline, slot) => {
                    if let Err(error) = result {
                        eprintln!("history request failed: {:?}", error.kind());
                    }
                }
            }
        }
    }

    fn cleanup(&self) -> io::Result<()> {
        let meta = fs::symlink_metadata(&self.path)?;
        if (meta.dev(), meta.ino()) == self.identity {
            fs::remove_file(&self.path)?;
        }
        Ok(())
    }
}

impl Drop for HistoryListener {
    fn drop(&mut self) {
        if let Err(error) = self.cleanup() {
            if error.kind() != io::ErrorKind::NotFound {
                eprintln!("history socket cleanup failed: {:?}", error.kind());
            }
        }
    }
}
