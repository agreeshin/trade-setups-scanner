use super::ComputeBudget;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::net::UnixListener;
use tokio::sync::Semaphore;
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

// Serialize listener lifetimes independently of the market-data page owner lock.
pub(super) struct HistoryListener {
    _directory_lock: File,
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
        let directory = File::open(path.parent().expect("absolute dispatcher socket"))?;
        directory.try_lock()?;
        let listener = match UnixListener::bind(path) {
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => {
                let old = fs::symlink_metadata(path)?;
                if !old.file_type().is_socket() || old.nlink() != 1
                    || !std::os::unix::net::UnixStream::connect(path)
                        .is_err_and(|e| e.kind() == io::ErrorKind::ConnectionRefused)
                { return Err(error); }
                let current = fs::symlink_metadata(path)?;
                if (old.dev(), old.ino()) != (current.dev(), current.ino()) { return Err(error); }
                fs::remove_file(path)?;
                eprintln!("recovering stale history dispatcher socket");
                UnixListener::bind(path)?
            }
            other => other?,
        };
        let meta = fs::symlink_metadata(path)?;
        Ok(Self {
            _directory_lock: directory,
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

#[tokio::test]
async fn market_data_release_across_restart() -> io::Result<()> {
    use market_data::history_dispatch::Dispatcher;
    use std::os::unix::fs::DirBuilderExt;
    let dir = std::env::temp_dir().join(format!("md-{:x}", rand::random::<u128>()));
    fs::DirBuilder::new().mode(0o700).create(&dir)?;
    let client = Dispatcher::new(&dir)?;
    let first = ComputeBudget::new(1, 0, u64::MAX);
    let stop = CancellationToken::new();
    let server = first.start_history_listener(Some(&dir), true, stop.clone())?.unwrap();
    let page = client.reserve(4096).await?.unwrap();
    stop.cancel();
    server.await.unwrap();
    let next = ComputeBudget::new(1, 0, u64::MAX);
    let stop = CancellationToken::new();
    let server = next.start_history_listener(Some(&dir), true, stop.clone())?.unwrap();
    assert!(Dispatcher::new(&dir)?.reserve(4096).await?.is_none());
    page.release().await?;
    assert_eq!(next.usage.lock().unwrap().history, super::HistoryPage::Idle(1));
    client.reserve(4096).await?.unwrap().release().await?;
    assert_eq!(next.history_releases(), 1);
    stop.cancel();
    server.await.unwrap();
    fs::remove_file(dir.join("owner"))?;
    fs::remove_dir(dir)
}

#[tokio::test]
async fn history_listener_recovers_only_a_dead_socket() -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    let dir = std::env::temp_dir().join(format!("dispatch-{:x}", rand::random::<u64>()));
    fs::DirBuilder::new().mode(0o700).create(&dir)?;
    let path = dir.join("dispatcher.sock");
    let bind = || HistoryListener::bind(&path, File::open(&dir)?);
    fs::write(&path, b"keep")?;
    assert!(bind().is_err());
    assert_eq!(fs::read(&path)?, b"keep");
    fs::remove_file(&path)?;
    let legacy = UnixListener::bind(&path)?;
    assert!(bind().is_err());
    drop(legacy);
    let recovered = bind()?;
    assert!(bind().is_err());
    tokio::net::UnixStream::connect(&path).await?;
    drop(recovered);
    fs::remove_dir(dir)
}
