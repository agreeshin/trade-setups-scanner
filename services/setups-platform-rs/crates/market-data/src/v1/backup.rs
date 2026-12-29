use super::*;
use axum::{Extension, body::Body, response::IntoResponse};
use sha2::{Digest, Sha256};
use std::{io, process::Stdio};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    process::Command,
    sync::Semaphore,
};
use tokio_util::io::ReaderStream;

const MAGIC: &str = "TRADE_SETUPS_BACKUP_V1";
const HEADER: usize = 4096;

type Failure = (StatusCode, Json<Value>);
fn failure(status: StatusCode, code: &str) -> Failure {
    (status, Json(json!({"error":code})))
}
fn internal(e: io::Error) -> Failure {
    eprintln!("market-data stage failed: {:?}", e.kind());
    failure(StatusCode::INTERNAL_SERVER_ERROR, "restore_failed")
}

struct Upload {
    _lock: tempfile::TempPath,
    _owner: std::fs::File,
}

fn begin_upload(dir: &std::path::Path) -> Result<Upload, Failure> {
    use std::{fs, os::unix::fs::MetadataExt};
    let busy = || failure(StatusCode::CONFLICT, "restore_already_pending");
    let path = dir.join("market-data.restore.owner");
    let owner = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(internal)?;
    owner.try_lock().map_err(|e| match e {
        fs::TryLockError::WouldBlock => busy(),
        fs::TryLockError::Error(e) => internal(e),
    })?;
    // TS uses exclusive creation, not flock. Only reclaim our own hard link.
    let lock = dir.join("market-data.restore.lock");
    if let Err(e) = fs::hard_link(&path, &lock) {
        if e.kind() != io::ErrorKind::AlreadyExists {
            return Err(internal(e));
        }
        let a = owner.metadata().map_err(internal)?;
        let b = lock.symlink_metadata().map_err(internal)?;
        if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
            return Err(busy());
        }
    }
    let guard = Upload {
        _lock: tempfile::TempPath::try_from_path(lock).map_err(internal)?,
        _owner: owner,
    };
    if dir
        .join("market-data.restore.pending")
        .try_exists()
        .map_err(internal)?
    {
        return Err(busy());
    }
    if let Err(e) = fs::remove_file(dir.join("market-data.restore.partial"))
        && e.kind() != io::ErrorKind::NotFound
    {
        return Err(internal(e));
    }
    Ok(guard)
}

#[test]
fn interrupted_upload() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let lock = dir.join("market-data.restore.lock");
    let dump = dir.join("market-data.restore.pending.dump");
    let conflict = || assert_eq!(begin_upload(dir).err().unwrap().0, StatusCode::CONFLICT);
    std::fs::write(&lock, b"").unwrap();
    conflict();
    std::fs::remove_file(&lock).unwrap();
    let active = begin_upload(dir).unwrap();
    std::fs::write(&dump, b"old").unwrap();
    conflict();
    assert!(dump.exists());
    drop(active);
    std::fs::hard_link(dir.join("market-data.restore.owner"), &lock).unwrap();
    drop(begin_upload(dir).unwrap());
    assert!(dump.exists() && !lock.exists());
    std::fs::write(&dump, b"ready").unwrap();
    std::fs::write(dir.join("market-data.restore.pending"), b"{}").unwrap();
    conflict();
    assert_eq!(std::fs::read(dump).unwrap(), b"ready");
}

pub(super) async fn stage(
    State(pool): State<sqlx::PgPool>,
    headers: axum::http::HeaderMap,
    body: Body,
) -> Result<(StatusCode, Json<Value>), Failure> {
    use futures_util::TryStreamExt;
    use tokio_util::io::StreamReader;
    if headers
        .get("x-restore-confirmation")
        .and_then(|v| v.to_str().ok())
        != Some("RESTORE market-data")
    {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "confirmation_required: RESTORE market-data",
        ));
    }
    if !headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| {
            s.split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .eq_ignore_ascii_case("application/octet-stream")
        })
    {
        return Err(failure(StatusCode::BAD_REQUEST, "binary_backup_required"));
    }
    let invalid = || failure(StatusCode::BAD_REQUEST, "invalid_backup");
    let large = || failure(StatusCode::PAYLOAD_TOO_LARGE, "backup_too_large");
    let limit = match std::env::var_os("BACKUP_MAX_UPLOAD_BYTES") {
        None => 120u64 << 30,
        Some(s) => s
            .to_str()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|n| *n > 0)
            .ok_or_else(|| internal(io::Error::other("upload limit")))?,
    };
    if headers
        .get("content-length")
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .is_some_and(|n| n > limit)
    {
        return Err(large());
    }
    let dir = directory();
    tokio::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .await
        .map_err(internal)?;
    let _guard = begin_upload(&dir)?;
    let marker = dir.join("market-data.restore.pending");
    let dump = dir.join("market-data.restore.pending.dump");
    let mut reader = StreamReader::new(body.into_data_stream().map_err(io::Error::other));
    let mut header = [0; HEADER];
    reader
        .read_exact(&mut header)
        .await
        .map_err(|_| invalid())?;
    let mut lines = header.split(|b| *b == b'\n');
    if lines.next() != Some(MAGIC.as_bytes()) {
        return Err(invalid());
    }
    let mut manifest: Value =
        serde_json::from_slice(lines.next().ok_or_else(invalid)?).map_err(|_| invalid())?;
    if manifest["scope"] != "market-data" || manifest["format"] != MAGIC {
        return Err(invalid());
    }
    let size = manifest["payloadBytes"].as_u64().ok_or_else(invalid)?;
    if size > limit.saturating_sub(HEADER as u64) {
        return Err(large());
    }
    let db: i64 = sqlx::query_scalar("SELECT pg_database_size(current_database())")
        .fetch_one(&pool)
        .await
        .map_err(|e| internal(io::Error::other(e)))?;
    let fs = rustix::fs::statvfs(&dir).map_err(|e| internal(e.into()))?;
    if u128::from(fs.f_bavail) * u128::from(fs.f_frsize)
        < u128::from(size) + (db as u128 * 6).div_ceil(5) + (64 << 20)
    {
        return Err(failure(
            StatusCode::INSUFFICIENT_STORAGE,
            "insufficient_restore_space",
        ));
    }
    let partial = dir.join("market-data.restore.partial");
    let file = std::fs::File::create_new(&partial).map_err(internal)?;
    let path = tempfile::TempPath::try_from_path(partial).map_err(internal)?;
    let mut file = tokio::fs::File::from_std(file);
    let mut hash = Sha256::new();
    let mut buf = vec![0; 65536];
    let mut bytes = 0u64;
    loop {
        let n = reader.read(&mut buf).await.map_err(|_| invalid())?;
        if n == 0 {
            break;
        }
        bytes += n as u64;
        if bytes > size {
            return Err(invalid());
        }
        hash.update(&buf[..n]);
        file.write_all(&buf[..n]).await.map_err(internal)?;
    }
    if bytes != size || manifest["payloadSha256"] != format!("{:x}", hash.finalize()) {
        return Err(invalid());
    }
    file.flush().await.map_err(internal)?;
    file.sync_all().await.map_err(internal)?;
    if !Command::new("pg_restore")
        .arg("--list")
        .arg(&path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await
        .map_err(internal)?
        .success()
    {
        return Err(invalid());
    }
    manifest["stagedAt"] =
        json!(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
    let mut meta = tempfile::NamedTempFile::new_in(&dir).map_err(internal)?;
    std::io::Write::write_all(&mut meta, format!("{manifest}\n").as_bytes()).map_err(internal)?;
    meta.as_file().sync_all().map_err(internal)?;
    // No await between publication steps: cancellation must not strand half a pair.
    // Replace an unmarked orphan only after validating the entire new archive.
    path.persist(&dump).map_err(|e| internal(e.error))?;
    if let Err(e) = meta.persist_noclobber(marker) {
        std::fs::remove_file(dump).map_err(internal)?;
        return Err(internal(e.error));
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(
            json!({"status":"staged","scope":"market-data","restartRequired":true,"manifest":manifest}),
        ),
    ))
}

fn directory() -> std::path::PathBuf {
    std::env::var_os("BACKUP_DIR")
        .map(Into::into)
        .unwrap_or_else(|| "./backups".into())
}

pub(super) async fn status() -> Result<Json<Value>, StatusCode> {
    restore_status(&directory()).await.map(Json).map_err(|e| {
        eprintln!("market-data restore status failed: {:?}", e.kind());
        StatusCode::INTERNAL_SERVER_ERROR
    })
}

async fn restore_status(dir: &std::path::Path) -> io::Result<Value> {
    let pending = tokio::fs::try_exists(dir.join("market-data.restore.pending")).await?;
    let last = match tokio::fs::File::open(dir.join("market-data.restore.last.json")).await {
        Ok(file) => {
            let mut bytes = Vec::new();
            file.take(65537).read_to_end(&mut bytes).await?;
            if bytes.len() > 65536 {
                return Err(io::Error::other("oversized restore status"));
            }
            serde_json::from_slice(&bytes)?
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Value::Null,
        Err(e) => return Err(e),
    };
    Ok(json!({"pending":pending,"last":last}))
}

#[tokio::test]
async fn restore_markers() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let dir = temp.path();
    tokio::fs::write(dir.join("platform.restore.pending"), b"").await?;
    assert_eq!(
        restore_status(dir).await?,
        json!({"pending":false,"last":null})
    );
    let marker = dir.join("market-data.restore.pending");
    let last = dir.join("market-data.restore.last.json");
    tokio::fs::write(&marker, b"{}").await?;
    tokio::fs::write(&last, br#"{"status":"failed"}"#).await?;
    assert_eq!(
        restore_status(dir).await?,
        json!({"pending":true,"last":{"status":"failed"}})
    );
    tokio::fs::remove_file(marker).await?;
    assert_eq!(restore_status(dir).await?["pending"], false);
    tokio::fs::write(last, b"{").await?;
    assert!(restore_status(dir).await.is_err());
    Ok(())
}

pub(super) async fn download(
    State(pool): State<sqlx::PgPool>,
    Extension(slot): Extension<Arc<Semaphore>>,
) -> Response {
    let Ok(permit) = slot.try_acquire_owned() else {
        return StatusCode::CONFLICT.into_response();
    };
    match create(&pool).await {
        Ok((file, size, date)) => {
            // Hold the disk reservation until the response ends or the client disconnects.
            let stream = futures_util::StreamExt::map(
                ReaderStream::with_capacity(file, 65536),
                move |chunk| {
                    let _ = &permit;
                    chunk
                },
            );
            (
                [
                    ("content-type", "application/octet-stream".to_owned()),
                    ("cache-control", "no-store".to_owned()),
                    ("content-length", size.to_string()),
                    (
                        "content-disposition",
                        format!(
                            "attachment; filename=\"market-data-{}.tsb\"",
                            date.replace(':', "-")
                        ),
                    ),
                ],
                Body::from_stream(stream),
            )
                .into_response()
        }
        Err(e) => {
            eprintln!("market-data backup failed: {:?}", e.kind());
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"backup_failed"})),
            )
                .into_response()
        }
    }
}

async fn create(pool: &sqlx::PgPool) -> io::Result<(tokio::fs::File, u64, String)> {
    let dir = directory();
    tokio::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .await?;
    // Anonymous spool: no archive path survives errors, cancellation or process exit.
    let mut file = tokio::fs::File::from_std(tempfile::tempfile_in(dir)?);
    file.write_all(&[0; HEADER]).await?;
    let url = reqwest::Url::parse(&std::env::var("DATABASE_URL").map_err(io::Error::other)?)
        .map_err(io::Error::other)?;
    let decode = |s: &str| {
        percent_encoding::percent_decode_str(s)
            .decode_utf8()
            .map(|s| s.into_owned())
            .map_err(io::Error::other)
    };
    let mut child = Command::new("pg_dump")
        .args([
            "--no-password",
            "--format=custom",
            "--compress=6",
            "--no-owner",
            "--no-privileges",
        ])
        .env(
            "PGHOST",
            url.host_str()
                .ok_or_else(|| io::Error::other("missing host"))?
                .trim_matches(['[', ']']),
        )
        .env("PGPORT", url.port().unwrap_or(5432).to_string())
        .env("PGUSER", decode(url.username())?)
        .envs(
            url.password()
                .map(decode)
                .transpose()?
                .map(|password| ("PGPASSWORD", password)),
        )
        .env("PGDATABASE", decode(url.path().trim_start_matches('/'))?)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .stdin(Stdio::null())
        .spawn()?;
    let mut stdout = child.stdout.take().unwrap();
    let mut buf = vec![0; 65536];
    let mut hash = Sha256::new();
    let mut size = 0u64;
    loop {
        let n = stdout.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
        file.write_all(&buf[..n]).await?;
        size += n as u64;
    }
    if !child.wait().await?.success() || size == 0 {
        return Err(io::Error::other("pg_dump failed"));
    }
    let version = Command::new("pg_dump")
        .arg("--version")
        .kill_on_drop(true)
        .output()
        .await?;
    if !version.status.success() {
        return Err(io::Error::other("pg_dump version failed"));
    }
    let schema: String =
        sqlx::query_scalar("SELECT name FROM kysely_migration ORDER BY timestamp DESC LIMIT 1")
            .fetch_one(pool)
            .await
            .map_err(io::Error::other)?;
    let date = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let manifest = json!({"format":MAGIC,"scope":"market-data","createdAt":date,"schemaVersion":schema,"postgresClient":String::from_utf8_lossy(&version.stdout).trim(),"payloadBytes":size,"payloadSha256":format!("{:x}",hash.finalize())});
    let mut header = format!("{MAGIC}\n{manifest}\n").into_bytes();
    if header.len() > HEADER {
        return Err(io::Error::other("oversized manifest"));
    }
    header.resize(HEADER, b' ');
    file.rewind().await?;
    file.write_all(&header).await?;
    file.flush().await?;
    file.rewind().await?;
    Ok((file, size + HEADER as u64, date))
}
