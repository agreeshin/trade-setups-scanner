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
        .env("PGPASSWORD", decode(url.password().unwrap_or_default())?)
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
