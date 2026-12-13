use super::ComputeBudget;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::net::UnixListener;
use tokio::sync::Semaphore;
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

// Only bind inside a private directory with a single writer. Never unlink on startup.
pub(super) struct HistoryListener {
    listener: UnixListener,
    owner: File,
    path: PathBuf,
    identity: (u64, u64),
    pub(super) slots: Arc<Semaphore>,
}

impl ComputeBudget {
    pub fn start_history_listener(
        self: &Arc<Self>,
        directory: Option<&Path>,
        colocated: bool,
        stop: CancellationToken,
    ) -> io::Result<Option<tokio::task::JoinHandle<()>>> {
        let Some(dir) = directory.filter(|p| !p.as_os_str().is_empty()) else { return Ok(None) };
        if !colocated || !dir.is_absolute() {
            return Err(io::Error::other("history dispatch requires colocated services and an absolute directory"));
        }
        let meta = fs::symlink_metadata(dir)?;
        if !meta.is_dir() || meta.mode() & 0o077 != 0 {
            return Err(io::Error::other("history dispatch requires a private directory"));
        }
        let owner = File::options().read(true).write(true).create(true).truncate(false)
            .mode(0o600).open(dir.join("owner"))?;
        let listener = HistoryListener::bind(&dir.join("dispatcher.sock"), owner.try_clone()?)?;
        self.usage.lock().expect("compute budget poisoned").history_owner = Some(owner);
        let pool = self.clone();
        Ok(Some(tokio::spawn(async move {
            let result = listener.run(pool.clone(), stop).await;
            // Fence stale acknowledgements before shutdown is reported to the caller.
            {
                let mut usage = pool.usage.lock().expect("compute budget poisoned");
                usage.history_epoch = rand::random();
                usage.history = super::HistoryPage::Unknown;
                usage.history_owner = None;
            }
            if let Err(error) = result {
                eprintln!("history listener stopped: {:?}", error.kind());
            }
        })))
    }
}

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
