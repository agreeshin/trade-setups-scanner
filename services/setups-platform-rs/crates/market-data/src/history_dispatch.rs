use serde_json::{Value, json};
use std::{
    fs::{File, TryLockError},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::{Mutex, MutexGuard},
    time::timeout,
};

pub struct Dispatcher {
    directory: PathBuf,
    busy: Mutex<()>,
}

#[must_use = "hold through page completion and call release"]
pub struct Reservation<'a> {
    dispatcher: &'a Dispatcher,
    epoch: String,
    _owner: File,
    _busy: MutexGuard<'a, ()>,
}

fn epoch(value: Value) -> io::Result<String> {
    if let Value::String(id) = value
        && id.parse::<u128>().is_ok_and(|n| n.to_string() == id)
    {
        return Ok(id);
    }
    Err(ErrorKind::InvalidData.into())
}

impl Dispatcher {
    pub(crate) fn busy(&self) -> bool {
        self.busy.try_lock().is_err()
    }

    pub fn new(directory: &Path) -> io::Result<Self> {
        if !directory.is_absolute() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "HISTORY_DISPATCH_DIR must be absolute",
            ));
        }
        Ok(Self {
            directory: directory.into(),
            busy: Mutex::new(()),
        })
    }

    async fn request(&self, args: &Value) -> io::Result<Value> {
        timeout(Duration::from_secs(3), async {
            let mut socket = UnixStream::connect(self.directory.join("dispatcher.sock")).await?;
            socket.write_all(format!("{args}\n").as_bytes()).await?;
            let mut reply = Vec::with_capacity(257);
            socket.take(257).read_to_end(&mut reply).await?;
            if reply.len() > 256 {
                return Err(ErrorKind::InvalidData.into());
            }
            if !reply.ends_with(b"\n") {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            serde_json::from_slice(&reply).map_err(|e| io::Error::new(ErrorKind::InvalidData, e))
        })
        .await
        .map_err(|_| io::Error::from(ErrorKind::TimedOut))?
    }

    // Only replay idempotent decisions, never rotate or the page itself.
    async fn confirmed(&self, args: Value) -> io::Result<bool> {
        let reply = match self.request(&args).await {
            Err(e) if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::UnexpectedEof) => {
                self.request(&args).await?
            }
            result => result?,
        };
        reply.as_bool().ok_or_else(|| ErrorKind::InvalidData.into())
    }

    pub async fn reserve(&self, bytes: u64) -> io::Result<Option<Reservation<'_>>> {
        if !(1..=149 << 20).contains(&bytes) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let Ok(busy) = self.busy.try_lock() else {
            return Ok(None);
        };
        let observed = epoch(self.request(&json!(["epoch"])).await?)?;
        let rotated = self.request(&json!(["rotate", observed])).await?;
        if rotated.is_null() {
            return Ok(None);
        }
        let id = epoch(rotated)?;
        let owner = File::open(self.directory.join("owner"))?;
        match owner.try_lock() {
            Ok(()) => (),
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(e)) => return Err(e),
        }
        if !self.confirmed(json!(["sync", id, 0, null])).await?
            || !self.confirmed(json!(["reserve", id, 1, bytes])).await?
        {
            return Ok(None);
        }
        Ok(Some(Reservation {
            dispatcher: self,
            epoch: id,
            _owner: owner,
            _busy: busy,
        }))
    }
}

impl Reservation<'_> {
    pub async fn release(self) -> io::Result<()> {
        let client = self.dispatcher;
        match client.confirmed(json!(["release", self.epoch, 1])).await {
            Ok(true) => return Ok(()),
            Ok(false) => (),
            Err(e) if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::UnexpectedEof) => (),
            Err(e) => return Err(e),
        }
        // A restarted dispatcher knows nothing about the completed page.
        let current = epoch(client.request(&json!(["epoch"])).await?)?;
        if current == self.epoch || !client.confirmed(json!(["sync", current, 1, null])).await? {
            return Err(io::Error::other("history page release not confirmed"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncBufReadExt, BufReader},
        net::UnixListener,
    };

    async fn exchange(listener: &UnixListener, expected: Value, reply: &str) {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut line = String::new();
        BufReader::new(&mut socket)
            .read_line(&mut line)
            .await
            .unwrap();
        assert!(line.ends_with('\n'));
        assert_eq!(serde_json::from_str::<Value>(&line).unwrap(), expected);
        socket.write_all(reply.as_bytes()).await.unwrap();
    }

    #[tokio::test]
    async fn lost_ack_and_dispatcher_restart() {
        let dir = tempfile::tempdir().unwrap();
        let owner = File::create(dir.path().join("owner")).unwrap();
        let listener = UnixListener::bind(dir.path().join("dispatcher.sock")).unwrap();
        let client = Dispatcher::new(dir.path()).unwrap();
        let server = async {
            let id = u128::MAX.to_string();
            exchange(&listener, json!(["epoch"]), "\"0\"\n").await;
            exchange(&listener, json!(["rotate", "0"]), &format!("\"{id}\"\n")).await;
            exchange(&listener, json!(["sync", id, 0, null]), "true\n").await;
            for reply in ["tru", "true\n"] {
                exchange(&listener, json!(["reserve", id, 1, 123]), reply).await;
            }
            exchange(&listener, json!(["release", id, 1]), "false\n").await;
            exchange(&listener, json!(["epoch"]), "\"2\"\n").await;
            assert!(matches!(owner.try_lock(), Err(TryLockError::WouldBlock)));
            exchange(&listener, json!(["sync", "2", 1, null]), "true\n").await;
        };
        let worker = async {
            let page = client.reserve(123).await.unwrap().unwrap();
            assert!(client.reserve(123).await.unwrap().is_none());
            page.release().await.unwrap();
        };
        tokio::join!(server, worker);
        owner.try_lock().unwrap();
    }

    #[tokio::test]
    async fn no_admission_without_confirmation() {
        let dir = tempfile::tempdir().unwrap();
        let owner = File::create(dir.path().join("owner")).unwrap();
        let listener = UnixListener::bind(dir.path().join("dispatcher.sock")).unwrap();
        let client = Dispatcher::new(dir.path()).unwrap();
        for reply in ["false\n", "", "1\n"] {
            let server = async {
                exchange(&listener, json!(["epoch"]), "\"1\"\n").await;
                exchange(&listener, json!(["rotate", "1"]), "\"2\"\n").await;
                exchange(&listener, json!(["sync", "2", 0, null]), "true\n").await;
                exchange(&listener, json!(["reserve", "2", 1, 42]), reply).await;
                if reply.is_empty() {
                    exchange(&listener, json!(["reserve", "2", 1, 42]), reply).await;
                }
            };
            let (_, result) = tokio::join!(server, client.reserve(42));
            match reply {
                "false\n" => assert!(matches!(result, Ok(None))),
                "" => assert_eq!(result.err().unwrap().kind(), ErrorKind::UnexpectedEof),
                _ => assert_eq!(result.err().unwrap().kind(), ErrorKind::InvalidData),
            }
            owner.try_lock().unwrap();
            owner.unlock().unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_reply_and_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let listener = UnixListener::bind(dir.path().join("dispatcher.sock")).unwrap();
        let client = Dispatcher::new(dir.path()).unwrap();
        let oversized = "x".repeat(257);
        let (_, result) = tokio::join!(
            exchange(&listener, json!(["epoch"]), &oversized),
            client.reserve(1)
        );
        assert_eq!(result.err().unwrap().kind(), ErrorKind::InvalidData);
        let (socket, result) = tokio::join!(listener.accept(), client.reserve(1));
        let _held = socket.unwrap();
        assert_eq!(result.err().unwrap().kind(), ErrorKind::TimedOut);
        assert!(epoch(json!("01")).is_err());
        assert!(epoch(json!(1)).is_err());
    }
}
