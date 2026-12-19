use super::{PostAttempt, Store};
use crate::RelayError;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use setups_relay_protocol::v3::{Channel, ChannelStatus, ChannelsResponse};

impl From<rusqlite::Error> for RelayError {
    fn from(_: rusqlite::Error) -> Self { Self::Storage }
}

pub(super) fn upgrade(db: &mut Connection, chat: i64) -> Result<(), RelayError> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    // relay_meta.version describes the unchanged legacy receipt binding. Never
    // reseed a removed/replaced default on restart, even if the registry is empty.
    match tx.query_row("PRAGMA user_version", [], |r| r.get::<_,i64>(0))? {
        0 => {
            tx.execute_batch("CREATE TABLE channels(
                id TEXT PRIMARY KEY NOT NULL DEFAULT (lower(hex(randomblob(16)))),
                chat INTEGER NOT NULL UNIQUE CHECK(chat<0), name TEXT NOT NULL,
                title TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'unknown'
                CHECK(status IN ('unknown','ready','error')), original INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE channel_commands(request_id TEXT PRIMARY KEY, digest TEXT NOT NULL, retain_until INTEGER NOT NULL);
                CREATE INDEX commands_retention ON channel_commands(retain_until);
                PRAGMA user_version=3;")?;
            tx.execute("INSERT INTO channels(chat,name,original) VALUES(?1,'Основной канал',1)",[chat])?;
        }
        3 => { tx.prepare("SELECT id,chat,name,title,status,original FROM channels")?; tx.prepare("SELECT request_id,digest,retain_until FROM channel_commands")?; }
        _ => return Err(RelayError::Config("unsupported_registry_version")),
    }
    tx.commit()?;
    Ok(())
}

fn snapshot(db: &Connection, request_id: String) -> Result<ChannelsResponse, RelayError> {
    let mut statement = db.prepare("SELECT id,name,title,chat,status,original FROM channels ORDER BY rowid")?;
    let channels = statement.query_map([], |row| {
        let id = row.get::<_,i64>(3)?.to_string();
        let masked_chat_id = if id.len() > 9 && id.starts_with("-100") {
            format!("-100*****{}", &id[id.len()-4..])
        } else { "-*****".into() };
        Ok(Channel { id:row.get(0)?, name:row.get(1)?, telegram_title:row.get(2)?, masked_chat_id,
            status:match row.get::<_,String>(4)?.as_str() { "ready" => ChannelStatus::Ready, "error" => ChannelStatus::Error, _ => ChannelStatus::Unknown }, is_default: row.get(5)? })
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(ChannelsResponse { version:3, request_id, channels })
}

pub(crate) enum Change {
    Create { chat:i64, name:String, title:String },
    Update { id:String, old:i64, chat:i64, name:String, title:Option<String> },
    Probe { id:String, title:Option<String> },
    Delete(String),
}
pub(crate) enum RegistryResult { Proceed, Applied, Conflict, Missing, Full, Replay }

impl Store {
    pub async fn channels(&self, request_id:String) -> Result<ChannelsResponse,RelayError> {
        self.operation(move |db| snapshot(db,request_id)).await
    }
    pub async fn destination(&self, id:String) -> Result<Option<i64>,RelayError> {
        self.operation(move |db| Ok(db.query_row("SELECT chat FROM channels WHERE id=?1",[id],|r| r.get(0)).optional()?)).await
    }
    pub async fn registry_attempt(&self, request_id:String, digest:String, attempt:PostAttempt, now:i64) -> Result<RegistryResult,RelayError> {
        let limits = self.limits;
        self.operation(move |db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute("DELETE FROM post_attempts WHERE nonce IN(SELECT nonce FROM post_attempts WHERE valid_until < ?1 LIMIT 256)",[now])?;
            if tx.query_row("SELECT count(*) FROM post_attempts",[],|r| r.get::<_,usize>(0))? >= limits.max_receipts*4 { return Ok(RegistryResult::Full); }
            let recorded = tx.execute("INSERT INTO post_attempts(nonce,id,body_hash,valid_until) VALUES(?1,?2,?3,?4) ON CONFLICT(nonce) DO NOTHING",
                params![attempt.nonce,request_id,digest,attempt.signed_timestamp.saturating_add(60)])?;
            if recorded == 0 { return Ok(RegistryResult::Replay); }
            let old: Option<String> = tx.query_row("SELECT digest FROM channel_commands WHERE request_id=?1",[request_id],|r| r.get(0)).optional()?;
            tx.commit()?;
            Ok(match old { Some(hash) if hash==digest => RegistryResult::Applied, Some(_) => RegistryResult::Conflict, None => RegistryResult::Proceed })
        }).await
    }
    pub async fn change(&self, request_id:String, digest:String, change:Change, now:i64) -> Result<RegistryResult,RelayError> {
        let limits = self.limits;
        self.operation(move |db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            // Recheck after network I/O; cancellation may leave a blocking commit running.
            let old: Option<String> = tx.query_row("SELECT digest FROM channel_commands WHERE request_id=?1",[&request_id],|r| r.get(0)).optional()?;
            if let Some(hash) = old { return Ok(if hash == digest { RegistryResult::Applied } else { RegistryResult::Conflict }); }
            tx.execute("DELETE FROM channel_commands WHERE request_id IN(SELECT request_id FROM channel_commands WHERE retain_until < ?1 LIMIT 256)",[now])?;
            if tx.query_row("SELECT count(*) FROM channel_commands",[],|r| r.get::<_,usize>(0))? >= limits.max_receipts { return Ok(RegistryResult::Full); }
            let changed = match change {
                Change::Create { chat,name,title } => {
                    if tx.execute("INSERT INTO channels(chat,name,title,status) VALUES(?1,?2,?3,'ready') ON CONFLICT(chat) DO NOTHING",params![chat,name,title])? == 0 { return Ok(RegistryResult::Conflict); }
                    1
                }
                Change::Update { id,old,chat,name,title } => {
                    if old != chat && tx.query_row("SELECT 1 FROM channels WHERE chat=?1",[chat],|row|row.get::<_,i64>(0)).optional()?.is_some() { return Ok(RegistryResult::Conflict); }
                    tx.execute("UPDATE channels SET name=?1, title=coalesce(?2,title), status=CASE WHEN ?2 IS NULL THEN status ELSE 'ready' END,
                        id=CASE WHEN chat=?3 THEN id ELSE lower(hex(randomblob(16))) END,
                        original=CASE WHEN chat=?3 THEN original ELSE 0 END,chat=?3 WHERE id=?4 AND chat=?5",params![name,title,chat,id,old])?
                }
                Change::Delete(id) => tx.execute("DELETE FROM channels WHERE id=?1",[id])?,
                Change::Probe { id,title } => tx.execute("UPDATE channels SET title=coalesce(?1,title),status=CASE WHEN ?1 IS NULL THEN 'error' ELSE 'ready' END WHERE id=?2",params![title,id])?,
            };
            if changed == 0 { return Ok(RegistryResult::Missing); }
            // Serialize the actual next list before commit. Unknown is the longest
            // readiness label, leaving space for independent send-status changes.
            let mut list = snapshot(&tx,request_id.clone())?;
            for channel in &mut list.channels { channel.status = ChannelStatus::Unknown; }
            if list.encode().is_err() { return Ok(RegistryResult::Full); }
            tx.execute("INSERT INTO channel_commands VALUES(?1,?2,?3)",params![request_id,digest,now.saturating_add(limits.retention_seconds.max(86400))])?;
            tx.commit()?;
            Ok(RegistryResult::Applied)
        }).await
    }
}
