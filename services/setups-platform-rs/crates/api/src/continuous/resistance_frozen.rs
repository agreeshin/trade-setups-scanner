//! Opt-in exact-HLC persistence. Await through cancellation: every codec is joined.
//! One input/decoded result plus the existing acknowledged two-chunk pipe budget;
//! there is no snapshot-sized encoded copy or process-wide retained state.
use super::{
    Chunk, ChunkReader, ChunkWriter, HashWriter, encoded_cap, hex_digest, limits, persistence_cap,
};
use crate::optimization::{
    JobError,
    snapshot::resistance::{ResistanceSnapshotBounds, acquire_resistance},
};
use serde::Serialize;
use serde_json::{Value, json};
use setups_db::{
    continuous::{
        frozen::{self as storage, ResistanceSnapshotManifest, resistance as format},
        scheduler::ChainJob,
    },
    optimization::manual,
};
use setups_optimizer::{
    self as core, FrozenInputCodecLimits, FrozenInputDigest, ResistanceStudyInput, StudyInstrument,
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::{
    future::Future,
    io::{self, Read, Write},
    sync::Arc,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

fn invalid(message: impl std::fmt::Display) -> JobError {
    super::error("resistance_frozen_invalid", message)
}
fn corrupt() -> JobError {
    super::error(
        "frozen_input_corrupt",
        "Resistance frozen digest, source, scope or provenance mismatch",
    )
}
fn cancelled() -> JobError {
    super::error(
        "frozen_input_cancelled",
        "Resistance frozen operation cancelled after joined cleanup",
    )
}
fn database(error: setups_db::DbError) -> JobError {
    if matches!(&error,setups_db::DbError::Json(message) if message.contains("manual_snapshot_cancelled"))
    {
        return cancelled();
    }
    super::database(error)
}
fn check(cancel: &CancellationToken) -> Result<(), JobError> {
    if cancel.is_cancelled() {
        Err(cancelled())
    } else {
        Ok(())
    }
}
async fn cancellable<T>(
    cancel: &CancellationToken,
    future: impl Future<Output = Result<T, JobError>>,
) -> Result<T, JobError> {
    tokio::select! {biased;_=cancel.cancelled()=>Err(cancelled()),result=future=>result}
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Scope<'a> {
    pub instruments: &'a [StudyInstrument],
    pub bounds: ResistanceSnapshotBounds,
}
impl Scope<'_> {
    fn validate(&self) -> Result<(), JobError> {
        let b = self.bounds;
        if self.instruments.len() > 1000
            || [
                b.through_unix,
                b.candles_from_unix,
                b.candles_to_unix,
                b.observation_cutoff,
            ]
            .into_iter()
            .any(|t| t < 0 || t % 60 != 0)
            || b.through_unix > b.observation_cutoff
            || b.candles_from_unix > b.candles_to_unix
            || b.candles_to_unix > b.observation_cutoff
            || self.instruments.iter().enumerate().any(|(i, pair)| {
                self.instruments[..i].contains(pair)
                    || [&pair.exchange, &pair.category, &pair.symbol]
                        .into_iter()
                        .any(|s| s.is_empty() || s.len() > 128 || s.chars().any(char::is_control))
            })
        {
            return Err(invalid("Invalid resistance frozen scope"));
        }
        Ok(())
    }
    fn hash(&self) -> String {
        let mut writer = HashWriter(Sha256::new());
        serde_json::to_writer(&mut writer, self).expect("bounded scope hash sink");
        format!("{:x}", writer.0.finalize())
    }
    fn validate_input(
        &self,
        input: &ResistanceStudyInput,
        cancel: &CancellationToken,
    ) -> Result<(), JobError> {
        if input.instruments.len() != self.instruments.len() {
            return Err(corrupt());
        }
        for (item, pair) in input.instruments.iter().zip(self.instruments) {
            check(cancel)?;
            item.source.validate().map_err(invalid)?;
            if item.source.instrument != *pair
                || item.source.source != "saved-canonical-1m-v1"
                || item.source.through_unix != self.bounds.through_unix
                || item.source.observation_cutoff != self.bounds.observation_cutoff
            {
                return Err(corrupt());
            }
            for candle in &item.candles {
                check(cancel)?;
                if candle.open_time_unix < self.bounds.candles_from_unix
                    || candle.open_time_unix >= self.bounds.candles_to_unix
                {
                    return Err(corrupt());
                }
            }
        }
        Ok(())
    }
}
fn sources_hash(input: &ResistanceStudyInput) -> String {
    let mut writer = HashWriter(Sha256::new());
    writer.0.update(b"resistance-sources-v2\0");
    writer
        .0
        .update((input.instruments.len() as u64).to_le_bytes());
    for item in &input.instruments {
        serde_json::to_writer(&mut writer, &item.source).expect("bounded source hash sink");
    }
    format!("{:x}", writer.0.finalize())
}

/// Bind the owner's existing generation/study/spec/deadline identity, without
/// changing any legacy identity function or checkpoint/RNG version constant.
pub(crate) fn bind_identity(base: &Value, scope: &Scope<'_>) -> Result<Value, JobError> {
    scope.validate()?;
    let mut scratch = [0u8; 4096];
    if !base.is_object()
        || serde_json::to_writer(io::Cursor::new(scratch.as_mut_slice()), base).is_err()
    {
        return Err(invalid("Invalid bounded owner identity"));
    }
    if base
        .get("observationCutoff")
        .is_some_and(|cutoff| *cutoff != scope.bounds.observation_cutoff)
    {
        return Err(corrupt());
    }
    let mut identity = base.clone();
    identity["version"] = json!(2);
    identity["codec"] = json!(format::CODEC);
    identity["codecVersion"] = json!(2);
    identity["observationCutoff"] = json!(scope.bounds.observation_cutoff);
    identity["frozenInput"] = json!({"version":format::VERSION,"codec":format::CODEC,"kind":format::KIND,"scopeSha256":scope.hash()});
    format::validate_identity(&identity).map_err(database)?;
    Ok(identity)
}
fn validate_identity(identity: &Value, scope: &Scope<'_>) -> Result<(), JobError> {
    scope.validate()?;
    format::validate_identity(identity).map_err(database)?;
    if identity["version"] != format::VERSION
        || identity["codec"] != format::CODEC
        || identity["codecVersion"] != format::VERSION
        || identity["frozenInput"]["scopeSha256"] != scope.hash()
        || identity["observationCutoff"] != scope.bounds.observation_cutoff
    {
        return Err(corrupt());
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) enum Owner<'a> {
    Manual {
        pool: &'a PgPool,
        job: &'a manual::Job,
        limits: &'a manual::Limits,
    },
    Continuous {
        pool: &'a PgPool,
        job: &'a ChainJob,
        max_runtime_bytes: i64,
        max_database_bytes: i64,
        admission: &'a setups_db::admission::ReplayAdmissionLimits,
    },
}
impl Owner<'_> {
    fn validate(self, identity: &Value, scope: &Scope<'_>) -> Result<(), JobError> {
        validate_identity(identity, scope)?;
        match self {
            Self::Continuous { job, .. } => {
                let mut base = super::identity(job);
                if let Some(hash) = identity.get("nativeStudySha256") {
                    if job.algorithm_id != "resistance_short"
                        || !hash.as_str().is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                    {
                        return Err(corrupt());
                    }
                    base["nativeStudySha256"] = hash.clone();
                }
                if job.observation_cutoff != scope.bounds.observation_cutoff
                    || *identity != bind_identity(&base, scope)?
                {
                    return Err(corrupt());
                }
            }
            Self::Manual { job, .. } => {
                let mut writer = HashWriter(Sha256::new());
                serde_json::to_writer(&mut writer, &job.study.spec).expect("JSON spec hash sink");
                if identity["studyId"] != job.study.id
                    || identity["ownerId"] != job.study.owner_id
                    || identity["specHash"] != format!("{:x}", writer.0.finalize())
                {
                    return Err(corrupt());
                }
            }
        }
        Ok(())
    }
    fn cap(self, decoded: usize) -> Result<usize, JobError> {
        match self {
            Self::Manual { limits, .. } => {
                let available = usize::try_from(limits.max_runtime_bytes)
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| {
                        super::error(
                            "resource_limit",
                            "Manual frozen runtime byte budget is invalid",
                        )
                    })?;
                Ok(encoded_cap(decoded)?.min(available))
            }
            Self::Continuous {
                max_runtime_bytes, ..
            } => persistence_cap(decoded, max_runtime_bytes),
        }
    }
    async fn reserve(
        self,
        identity: &Value,
        scope: &Scope<'_>,
        decoded: usize,
    ) -> Result<(usize, Option<ResistanceSnapshotManifest>), JobError> {
        let cap = self.cap(decoded)?;
        match self {
            Self::Continuous {
                pool,
                job,
                max_runtime_bytes,
                max_database_bytes,
                admission,
            } => Ok((
                cap,
                format::reserve(
                    pool,
                    job,
                    identity,
                    cap,
                    max_runtime_bytes,
                    max_database_bytes,
                    admission,
                )
                .await
                .map_err(database)?,
            )),
            Self::Manual { pool, job, limits } => {
                let cap = manual::resistance::reserve(pool, job, identity, cap, limits)
                    .await
                    .map_err(database)?;
                let existing = manual::resistance::load_manifest(
                    pool,
                    job,
                    identity,
                    scope.bounds.observation_cutoff,
                    cap,
                )
                .await
                .map_err(database)?;
                Ok((cap, existing))
            }
        }
    }
    async fn manifest(
        self,
        identity: &Value,
        scope: &Scope<'_>,
        cap: usize,
    ) -> Result<ResistanceSnapshotManifest, JobError> {
        match self {
            Self::Continuous { pool, job, .. } => format::load_manifest(pool, job, identity, cap)
                .await
                .map_err(database),
            Self::Manual { pool, job, .. } => manual::resistance::load_manifest(
                pool,
                job,
                identity,
                scope.bounds.observation_cutoff,
                cap,
            )
            .await
            .map_err(database)?
            .ok_or_else(corrupt),
        }
    }
    async fn write(
        self,
        identity: &Value,
        index: u32,
        bytes: &[u8],
        cap: usize,
    ) -> Result<(), JobError> {
        match self {
            Self::Continuous { pool, job, .. } => {
                format::write_chunk(pool, job, identity, index, bytes, cap)
                    .await
                    .map_err(database)
            }
            Self::Manual { pool, job, limits } => {
                manual::resistance::write_chunk(pool, job, identity, index, bytes, limits)
                    .await
                    .map_err(database)
            }
        }
    }
    async fn read(
        self,
        identity: &Value,
        manifest: &ResistanceSnapshotManifest,
        index: u32,
    ) -> Result<Vec<u8>, JobError> {
        match self {
            Self::Continuous { pool, job, .. } => {
                format::read_chunk(pool, job, identity, manifest, index)
                    .await
                    .map_err(database)
            }
            Self::Manual { pool, job, .. } => {
                manual::resistance::read_chunk(pool, job, identity, manifest, index)
                    .await
                    .map_err(database)
            }
        }
    }
    async fn seal(
        self,
        identity: &Value,
        scope: &Scope<'_>,
        manifest: &ResistanceSnapshotManifest,
        cap: usize,
    ) -> Result<(), JobError> {
        match self {
            Self::Continuous {
                pool,
                job,
                max_runtime_bytes,
                max_database_bytes,
                admission,
            } => format::seal(
                pool,
                job,
                identity,
                manifest,
                cap,
                max_runtime_bytes,
                max_database_bytes,
                admission,
            )
            .await
            .map_err(database),
            Self::Manual { pool, job, limits } => manual::resistance::seal(
                pool,
                job,
                identity,
                manifest,
                scope.bounds.observation_cutoff,
                limits,
            )
            .await
            .map_err(database),
        }
    }
}

struct CancelIo<T> {
    inner: T,
    cancel: CancellationToken,
}
impl<T: Write> Write for CancelIo<T> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::other("resistance codec cancelled"));
        }
        self.inner.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::other("resistance codec cancelled"));
        }
        self.inner.flush()
    }
}
impl<T: Read> Read for CancelIo<T> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(io::Error::other("resistance codec cancelled"));
        }
        self.inner.read(bytes)
    }
}
async fn encode<F, Fut>(
    input: Arc<ResistanceStudyInput>,
    codec: FrozenInputCodecLimits,
    cancel: &CancellationToken,
    mut consume: F,
) -> Result<(FrozenInputDigest, u32), JobError>
where
    F: FnMut(u32, Vec<u8>) -> Fut,
    Fut: Future<Output = Result<(), JobError>>,
{
    check(cancel)?;
    let (sender, mut receiver) = mpsc::channel::<Chunk>(1);
    let token = cancel.clone();
    let worker = tokio::task::spawn_blocking(move || {
        let mut writer = CancelIo {
            inner: ChunkWriter {
                sender,
                buffer: Vec::with_capacity(storage::CHUNK_BYTES),
                next: 0,
            },
            cancel: token,
        };
        let digest = core::write_resistance_frozen_input(&input, &mut writer, &codec)?;
        writer
            .flush()
            .map_err(|e| core::StudyError::Execution(e.to_string()))?;
        Ok::<_, core::StudyError>((digest, writer.inner.next))
    });
    let pumped=async {
        loop {
            let chunk=tokio::select!{biased;_=cancel.cancelled()=>return Err(cancelled()),next=receiver.recv()=>match next{Some(chunk)=>chunk,None=>break}};
            cancellable(cancel,consume(chunk.index,chunk.bytes)).await?;let _=chunk.ack.send(());
        }Ok::<_,JobError>(())
    }.await;
    drop(receiver);
    let encoded = worker.await.map_err(invalid);
    pumped?;
    check(cancel)?;
    encoded?.map_err(invalid)
}
async fn decode<F, Fut>(
    manifest: &ResistanceSnapshotManifest,
    codec: FrozenInputCodecLimits,
    cancel: &CancellationToken,
    mut fetch: F,
) -> Result<(ResistanceStudyInput, FrozenInputDigest), JobError>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, JobError>>,
{
    check(cancel)?;
    let (sender, receiver) = mpsc::channel::<Chunk>(1);
    let token = cancel.clone();
    let worker = tokio::task::spawn_blocking(move || {
        core::read_resistance_frozen_input(
            &mut CancelIo {
                inner: ChunkReader {
                    receiver,
                    current: None,
                    position: 0,
                },
                cancel: token,
            },
            &codec,
        )
    });
    let pumped = async {
        for index in 0..manifest.chunks {
            let bytes = cancellable(cancel, fetch(index)).await?;
            let (ack, received) = oneshot::channel();
            cancellable(cancel, async {
                sender
                    .send(Chunk { index, bytes, ack })
                    .await
                    .map_err(|_| corrupt())
            })
            .await?;
            cancellable(cancel, async { received.await.map_err(|_| corrupt()) }).await?;
        }
        Ok::<_, JobError>(())
    }
    .await;
    drop(sender);
    let decoded = worker.await.map_err(invalid);
    pumped?;
    check(cancel)?;
    decoded?.map_err(invalid)
}
fn verify(
    input: &ResistanceStudyInput,
    digest: &FrozenInputDigest,
    manifest: &ResistanceSnapshotManifest,
    scope: &Scope<'_>,
    cancel: &CancellationToken,
) -> Result<(), JobError> {
    scope.validate_input(input, cancel)?;
    if digest.encoded_bytes != manifest.encoded_bytes
        || hex_digest(digest) != manifest.sha256
        || input.snapshot_hash != manifest.snapshot_hash
        || input.captured_at != manifest.captured_at
        || sources_hash(input) != manifest.sources_sha256
        || scope.hash() != manifest.scope_sha256
    {
        return Err(corrupt());
    }
    Ok(())
}

/// Trusted acquired input only; token fields alone are not a guard proof.
/// Normal new acquisitions use acquire_or_load below, not a rebuilt float input.
pub(crate) async fn persist(
    owner: Owner<'_>,
    identity: &Value,
    scope: &Scope<'_>,
    input: Arc<ResistanceStudyInput>,
    max_decoded: usize,
    cancel: &CancellationToken,
) -> Result<ResistanceSnapshotManifest, JobError> {
    owner.validate(identity, scope)?;
    scope.validate_input(&input, cancel)?;
    let (cap, existing) = cancellable(cancel, owner.reserve(identity, scope, max_decoded)).await?;
    persist_reserved(
        owner,
        identity,
        scope,
        input,
        cap,
        max_decoded,
        existing,
        cancel,
    )
    .await
}
#[allow(clippy::too_many_arguments)]
async fn persist_reserved(
    owner: Owner<'_>,
    identity: &Value,
    scope: &Scope<'_>,
    input: Arc<ResistanceStudyInput>,
    cap: usize,
    max_decoded: usize,
    existing: Option<ResistanceSnapshotManifest>,
    cancel: &CancellationToken,
) -> Result<ResistanceSnapshotManifest, JobError> {
    let sources_sha256 = sources_hash(&input);
    let snapshot_hash = input.snapshot_hash.clone();
    let captured_at = input.captured_at.clone();
    let old = existing.as_ref();
    let (digest, chunks) = encode(
        input,
        limits(max_decoded, cap),
        cancel,
        |index, bytes| async move {
            if let Some(old) = old {
                if owner.read(identity, old, index).await? != bytes {
                    return Err(corrupt());
                }
                Ok(())
            } else {
                owner.write(identity, index, &bytes, cap).await
            }
        },
    )
    .await?;
    let manifest = ResistanceSnapshotManifest {
        version: format::VERSION,
        codec: format::CODEC.into(),
        kind: format::KIND.into(),
        chunks,
        encoded_bytes: digest.encoded_bytes,
        sha256: hex_digest(&digest),
        scope_sha256: scope.hash(),
        sources_sha256,
        snapshot_hash,
        captured_at,
    };
    if existing.as_ref().is_some_and(|old| old != &manifest) {
        return Err(corrupt());
    }
    cancellable(cancel, owner.seal(identity, scope, &manifest, cap)).await?;
    Ok(manifest)
}
pub(crate) async fn load(
    owner: Owner<'_>,
    identity: &Value,
    scope: &Scope<'_>,
    max_decoded: usize,
    cancel: &CancellationToken,
) -> Result<ResistanceStudyInput, JobError> {
    owner.validate(identity, scope)?;
    let cap = owner.cap(max_decoded)?;
    let manifest = cancellable(cancel, owner.manifest(identity, scope, cap)).await?;
    manifest.validate(cap).map_err(database)?;
    if manifest.scope_sha256 != scope.hash() {
        return Err(corrupt());
    }
    let (input, digest) = decode(&manifest, limits(max_decoded, cap), cancel, |index| {
        owner.read(identity, &manifest, index)
    })
    .await?;
    verify(&input, &digest, &manifest, scope, cancel)?;
    if cancellable(cancel, owner.manifest(identity, scope, cap)).await? != manifest {
        return Err(corrupt());
    }
    Ok(input)
}
/// Existing committed input is restored without ANY fresh market-data read.
pub(crate) async fn acquire_or_load(
    owner: Owner<'_>,
    identity: &Value,
    scope: &Scope<'_>,
    url: &str,
    key: &str,
    max_decoded: usize,
    cancel: &CancellationToken,
) -> Result<Arc<ResistanceStudyInput>, JobError> {
    owner.validate(identity, scope)?;
    let (cap, existing) = cancellable(cancel, owner.reserve(identity, scope, max_decoded)).await?;
    if existing.is_some() {
        return load(owner, identity, scope, max_decoded, cancel)
            .await
            .map(Arc::new);
    }
    let input = Arc::new(
        acquire_resistance(
            scope.instruments,
            scope.bounds,
            url,
            key,
            max_decoded,
            cancel,
        )
        .await?,
    );
    scope.validate_input(&input, cancel)?;
    persist_reserved(
        owner,
        identity,
        scope,
        input.clone(),
        cap,
        max_decoded,
        None,
        cancel,
    )
    .await?;
    Ok(input)
}

#[cfg(test)]
#[path = "resistance_frozen_tests.rs"]
mod tests;
