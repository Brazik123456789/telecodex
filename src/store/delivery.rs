//! Bounded private output archive and immutable operation tombstones.
use super::*;
use crate::delivery::{DeliveryProof, Operation, OutputItem};
use crate::telegram::Message;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Read;

const TEXT_QUOTA: usize = 1024 * 1024;
const FILE_QUOTA: u64 = 32 * 1024 * 1024;
const ARCHIVE_QUOTA: i64 = 256 * 1024 * 1024;
const MAX_ITEMS: i64 = 128;
const TTL_DAYS: i64 = 7;

impl Store {
    pub(super) fn init_delivery_schema(&self) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.execute_batch("CREATE TABLE IF NOT EXISTS produced_outputs(
            turn_id INTEGER PRIMARY KEY, session_id INTEGER NOT NULL,
            archive_path TEXT NOT NULL, source_path TEXT, execution_diagnostic TEXT, provider_state TEXT NOT NULL DEFAULT 'running',
            provider_thread_id TEXT, provider_turn_id TEXT,
            delivery_state TEXT NOT NULL DEFAULT 'pending', delivery_finished_at TEXT, retention_state TEXT NOT NULL DEFAULT 'pending',
            manifest TEXT NOT NULL DEFAULT '[]', bytes INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL, expires_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS produced_items(
            turn_id INTEGER NOT NULL, item_id TEXT NOT NULL, provider_thread_id TEXT NOT NULL,
            provider_turn_id TEXT NOT NULL, phase TEXT NOT NULL, text TEXT NOT NULL,
            PRIMARY KEY(turn_id,item_id));
            CREATE TABLE IF NOT EXISTS delivery_ops(
            op_id TEXT PRIMARY KEY, turn_id INTEGER NOT NULL, item_id TEXT NOT NULL,
            chunk_index INTEGER NOT NULL, revision INTEGER NOT NULL, method TEXT NOT NULL,
            proof TEXT NOT NULL, state TEXT NOT NULL, receipt TEXT,
            UNIQUE(turn_id,item_id,chunk_index,revision,method));")?;
        Ok(())
    }

    pub(super) fn recover_delivery_ops(&self) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute(
            "UPDATE delivery_ops SET state='unknown' WHERE state='sending'",
            [],
        )?;
        self.conn.lock().expect("store mutex poisoned").execute(
            "UPDATE produced_outputs SET provider_state='unknown' WHERE provider_state='running'",
            [],
        )?;
        let sources:Vec<(i64,String)>=self.conn.lock().expect("store mutex poisoned").prepare("SELECT turn_id,source_path FROM produced_outputs WHERE retention_state='pending' AND source_path IS NOT NULL")?.query_map([],|r|Ok((r.get(0)?,r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
        for (turn, source) in sources {
            if let Err(error) = self.retain_files(turn, &PathBuf::from(source).join("out")) {
                tracing::warn!(
                    "interrupted output archive remains held for turn {turn}: {error:#}"
                );
            }
        }
        Ok(())
    }

    /// Expire only archived files, never operation tombstones: expiry cannot
    /// authorize another Telegram send or model turn. No automatic replay.
    pub fn expire_outputs(&self) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let expired: Vec<(i64,String,Option<String>)> = conn.prepare(
            "SELECT turn_id,archive_path,source_path FROM produced_outputs WHERE expires_at<?1 AND retention_state!='expired' AND provider_state!='running'"
        )?.query_map([now_string()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?.collect::<rusqlite::Result<_>>()?;
        for (turn, path, source) in expired {
            match crate::delivery::files::remove_tree(Path::new(&path)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            if let Some(source) = source {
                match crate::delivery::files::remove_tree(Path::new(&source)) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            conn.execute("DELETE FROM produced_items WHERE turn_id=?1", [turn])?;
            conn.execute(
                "UPDATE produced_outputs SET retention_state='expired',bytes=0 WHERE turn_id=?1",
                [turn],
            )?;
        }
        Ok(())
    }

    pub fn register_output(&self, turn: i64, session: i64, archive: &Path) -> Result<()> {
        self.expire_outputs()?;
        let conn = self.conn.lock().expect("store mutex poisoned");
        // Reserve maximum bounded output before provider dispatch. Exhaustion
        // holds a new turn rather than evicting an undelivered result early.
        let reserved:i64=conn.query_row("SELECT coalesce(sum(CASE WHEN provider_state='running' OR retention_state='pending' THEN ?1 ELSE bytes+(SELECT coalesce(sum(length(cast(text AS BLOB))),0) FROM produced_items i WHERE i.turn_id=o.turn_id) END),0) FROM produced_outputs o WHERE retention_state!='expired'",[FILE_QUOTA as i64+TEXT_QUOTA as i64],|r|r.get(0))?;
        anyhow::ensure!(
            reserved + FILE_QUOTA as i64 + TEXT_QUOTA as i64 <= ARCHIVE_QUOTA,
            "output retention quota exhausted; wait for expiry"
        );
        conn.execute("INSERT INTO produced_outputs(turn_id,session_id,archive_path,created_at,expires_at) VALUES(?1,?2,?3,?4,?5)",params![turn,session,archive.to_string_lossy(),now_string(),(Utc::now()+Duration::days(TTL_DAYS)).to_rfc3339()])?;
        Ok(())
    }

    pub fn record_output_diagnostic(&self, turn: i64, diagnostic: &str) -> Result<()> {
        let mut end = diagnostic.len().min(16384);
        while !diagnostic.is_char_boundary(end) {
            end -= 1;
        }
        self.conn.lock().expect("store mutex poisoned").execute(
            "UPDATE produced_outputs SET execution_diagnostic=?2 WHERE turn_id=?1",
            params![turn, &diagnostic[..end]],
        )?;
        Ok(())
    }

    pub fn register_output_source(&self, turn: i64, source: &Path) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute(
            "UPDATE produced_outputs SET source_path=?2 WHERE turn_id=?1",
            params![turn, source.to_string_lossy()],
        )?;
        Ok(())
    }

    pub fn retain_item(&self, turn: i64, item: &OutputItem) -> Result<bool> {
        anyhow::ensure!(
            !item.thread.is_empty()
                && !item.turn.is_empty()
                && !item.item.is_empty()
                && item.thread.len() <= 1024
                && item.turn.len() <= 1024
                && item.item.len() <= 1024
                && item.phase.len() <= 32,
            "output identity too large"
        );
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let existing:Option<(String,String,String,String)>=tx.query_row("SELECT provider_thread_id,provider_turn_id,phase,text FROM produced_items WHERE turn_id=?1 AND item_id=?2",params![turn,item.item],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        if let Some(existing) = existing {
            anyhow::ensure!(
                existing
                    == (
                        item.thread.clone(),
                        item.turn.clone(),
                        item.phase.clone(),
                        item.text.clone()
                    ),
                "completed item identity reused with different content"
            );
            return Ok(false);
        }
        let (count,bytes):(i64,i64)=tx.query_row("SELECT count(*),coalesce(sum(length(cast(text AS BLOB))),0) FROM produced_items WHERE turn_id=?1",[turn],|r|Ok((r.get(0)?,r.get(1)?)))?;
        anyhow::ensure!(
            count < MAX_ITEMS && bytes + item.text.len() as i64 <= TEXT_QUOTA as i64,
            "output text retention quota exceeded"
        );
        tx.execute("INSERT INTO produced_items(turn_id,item_id,provider_thread_id,provider_turn_id,phase,text) VALUES(?1,?2,?3,?4,?5,?6)",params![turn,item.item,item.thread,item.turn,item.phase,item.text])?;
        tx.commit()?;
        Ok(true)
    }

    /// Snapshot flat, regular generated files before any artifact upload and
    /// before temporary workspace cleanup. Symlinks never escape this archive.
    pub fn retain_files(&self, turn: i64, out: &Path) -> Result<crate::delivery::files::Directory> {
        use crate::delivery::files::Directory;
        use std::io::Seek;
        let path: String = self.conn.lock().expect("store mutex poisoned").query_row(
            "SELECT archive_path FROM produced_outputs WHERE turn_id=?1",
            [turn],
            |r| r.get(0),
        )?;
        // Both capabilities pin the actual directory objects. All enumeration,
        // open/create/copy/hash operations below remain relative to these FDs.
        let source = Directory::open(out)?;
        let archive = Directory::create(Path::new(&path))?;
        let names = source.names(1025)?;
        let mut quota_exceeded = names.len() > 1024;
        let mut manifest = Vec::new();
        let mut bytes = 0u64;
        for name in names {
            if !source.is_regular(&name)? {
                continue;
            }
            let mut input = source.open_file(&name)?;
            let size = input.metadata()?.len();
            if manifest.len() >= 64 || size > FILE_QUOTA.saturating_sub(bytes) {
                quota_exceeded = true;
                continue;
            }
            let raw = match archive.create_file(&name) {
                Ok(mut file) => {
                    let copied = std::io::copy(
                        &mut std::io::Read::by_ref(&mut input).take(size + 1),
                        &mut file,
                    )?;
                    anyhow::ensure!(copied == size, "output file changed during snapshot");
                    file.sync_all()?;
                    file.rewind()?;
                    let raw = crate::delivery::read_file(file.try_clone()?, size)?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        file.set_permissions(fs::Permissions::from_mode(0o400))?;
                    }
                    raw
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    // Restart can reuse immutable saved bytes, but never follow
                    // a replacement child symlink or change an old snapshot.
                    let saved = crate::delivery::read_file(archive.open_file(&name)?, size)?;
                    let current = crate::delivery::read_file(input.try_clone()?, size)?;
                    anyhow::ensure!(
                        saved == current,
                        "interrupted archive differs from produced file"
                    );
                    saved
                }
                Err(error) => return Err(error.into()),
            };
            bytes += raw.len() as u64;
            manifest.push(serde_json::json!({"field":crate::delivery::file_field(Path::new(&name)),"filename":name.to_string_lossy(),"size":raw.len(),"sha256":format!("{:x}",Sha256::digest(&raw))}));
        }
        source.ensure_linked()?;
        archive.ensure_linked()?;
        archive.sync()?;
        self.conn.lock().expect("store mutex poisoned").execute(
            "UPDATE produced_outputs SET manifest=?2,bytes=?3,retention_state=?4 WHERE turn_id=?1",
            params![
                turn,
                serde_json::to_string(&manifest)?,
                bytes,
                if quota_exceeded {
                    "quota_exceeded"
                } else {
                    "retained"
                }
            ],
        )?;
        if quota_exceeded {
            self.output_delivery_state(turn, "held_retention_quota")?;
        }
        Ok(archive)
    }

    pub fn output_provider_terminal(
        &self,
        turn: i64,
        thread: &str,
        provider_turn: &str,
        state: &str,
    ) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute("UPDATE produced_outputs SET provider_state=?4,provider_thread_id=?2,provider_turn_id=?3 WHERE turn_id=?1",params![turn,thread,provider_turn,state])?;
        Ok(())
    }
    pub fn artifact_manifest(
        &self,
        turn: i64,
        filename: &str,
    ) -> Result<crate::delivery::FileManifest> {
        let manifest:String=self.conn.lock().expect("store mutex poisoned").query_row("SELECT j.value FROM produced_outputs o,json_each(o.manifest) j WHERE o.turn_id=?1 AND json_extract(j.value,'$.filename')=?2",params![turn,filename],|r|r.get(0))?;
        Ok(serde_json::from_str(&manifest)?)
    }

    pub fn artifact_item(&self, turn: i64, filename: &str) -> Result<OutputItem> {
        let (thread, provider_turn): (Option<String>, Option<String>) =
            self.conn.lock().expect("store mutex poisoned").query_row(
                "SELECT provider_thread_id,provider_turn_id FROM produced_outputs WHERE turn_id=?1",
                [turn],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
        Ok(OutputItem {
            thread: thread.unwrap_or_default(),
            turn: provider_turn.unwrap_or_default(),
            item: format!("artifact:{filename}"),
            phase: "artifact".into(),
            text: String::new(),
        })
    }
    pub fn output_provider_completed(&self, turn: i64) -> Result<bool> {
        Ok(self.conn.lock().expect("store mutex poisoned").query_row("SELECT EXISTS(SELECT 1 FROM produced_outputs WHERE turn_id=?1 AND provider_state='completed')",[turn],|r|r.get(0))?)
    }
    pub fn output_review_completed(&self, turn: i64, thread: Option<&str>) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute("UPDATE produced_outputs SET provider_state='completed',provider_thread_id=?2 WHERE turn_id=?1",params![turn,thread])?;
        Ok(())
    }

    pub fn output_execution_ended(&self, turn: i64) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute("UPDATE produced_outputs SET provider_state='unknown' WHERE turn_id=?1 AND provider_state='running'",[turn])?;
        Ok(())
    }
    pub fn finish_output_delivery(&self, turn: i64, success: bool) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute("UPDATE produced_outputs SET delivery_finished_at=?2,delivery_state=CASE WHEN ?3 AND delivery_state='pending' THEN 'known' WHEN delivery_state='pending' THEN 'unknown' ELSE delivery_state END WHERE turn_id=?1",params![turn,now_string(),success])?;
        Ok(())
    }

    pub fn output_delivery_state(&self, turn: i64, state: &str) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute("UPDATE produced_outputs SET delivery_state=?2 WHERE turn_id=?1 AND (delivery_state='pending' OR ?2!='known')",params![turn,state])?;
        Ok(())
    }

    pub fn begin_output_operation(
        &self,
        turn: i64,
        key: SessionKey,
        item: &OutputItem,
        chunk: usize,
        method: &str,
        payload: &serde_json::Value,
    ) -> Result<Operation> {
        anyhow::ensure!(
            matches!(
                method,
                "sendMessage"
                    | "editMessageText"
                    | "sendDocument"
                    | "sendPhoto"
                    | "sendAudio"
                    | "sendVideo"
            ),
            "unsupported output operation"
        );
        anyhow::ensure!(
            payload.get("chat_id").and_then(|v| v.as_i64()) == Some(key.chat_id)
                && payload
                    .get("message_thread_id")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(key.thread_id)
                    == key.thread_id,
            "output operation payload scope mismatch"
        );
        let digest = crate::activity_send::payload_sha256(payload)?;
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let prior:Option<(String,String,Option<String>)>=tx.query_row("SELECT proof,state,receipt FROM delivery_ops WHERE turn_id=?1 AND item_id=?2 AND chunk_index=?3 ORDER BY revision DESC LIMIT 1",params![turn,item.item,chunk],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let mut revision = 0;
        if let Some((proof, state, receipt)) = prior {
            let proof: DeliveryProof = serde_json::from_str(&proof)?;
            anyhow::ensure!(
                proof.payload_sha256 == digest
                    && proof.method == method
                    && proof.provider_thread_id == item.thread
                    && proof.provider_turn_id == item.turn
                    && proof.chat_id == key.chat_id
                    && proof.message_thread_id == key.thread_id,
                "output operation identity mismatch"
            );
            if state != "rejected" {
                return if state == "known" {
                    Ok(Operation::Known(Box::new(serde_json::from_str(
                        &receipt.context("missing output receipt")?,
                    )?)))
                } else {
                    Ok(Operation::Held)
                };
            }
            revision = proof.revision + 1;
            anyhow::ensure!(revision < 3, "output rejection retry budget exhausted");
        }
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM delivery_ops WHERE turn_id=?1",
            [turn],
            |r| r.get(0),
        )?;
        anyhow::ensure!(count < 512, "output operation quota exceeded");
        let session:i64=tx.query_row("SELECT s.id FROM sessions s JOIN turns t ON t.session_id=s.id JOIN app_instance_lock l ON l.key='main' AND l.instance_id=t.instance_id WHERE t.id=?1 AND t.instance_id=?2 AND s.chat_id=?3 AND s.thread_id=?4",params![turn,self.instance_id,key.chat_id,key.thread_id],|r|r.get(0))?;
        let file_manifest = ["document","photo","audio","video"].iter().find_map(|field|payload.get(*field).map(|value|serde_json::from_value::<crate::delivery::FileManifest>(serde_json::json!({"field":field,"filename":value["filename"],"sha256":value["sha256"],"size":value["size"]})))).transpose()?;
        let proof = DeliveryProof {
            file_manifest,
            schema: 1,
            op_id: Uuid::now_v7().to_string(),
            session_id: session,
            turn_id: turn,
            native_instance_id: self.instance_id.clone(),
            provider_thread_id: item.thread.clone(),
            provider_turn_id: item.turn.clone(),
            item_id: item.item.clone(),
            chunk_index: chunk,
            revision,
            method: method.into(),
            chat_id: key.chat_id,
            message_thread_id: key.thread_id,
            payload_sha256: digest,
        };
        tx.execute("INSERT INTO delivery_ops(op_id,turn_id,item_id,chunk_index,revision,method,proof,state) VALUES(?1,?2,?3,?4,?7,?5,?6,'sending')",params![proof.op_id,turn,item.item,chunk,method,serde_json::to_string(&proof)?,revision])?;
        tx.commit()?;
        Ok(Operation::Send(Box::new(proof)))
    }
    pub fn reject_output_operation(&self, proof: &DeliveryProof) -> Result<()> {
        let changed=self.conn.lock().expect("store mutex poisoned").execute("UPDATE delivery_ops SET state='rejected' WHERE op_id=?1 AND proof=?2 AND state='sending'",params![proof.op_id,serde_json::to_string(proof)?])?;
        anyhow::ensure!(
            changed == 1,
            "output rejection is not the current exact operation"
        );
        Ok(())
    }
    pub fn finish_output_operation(
        &self,
        proof: &DeliveryProof,
        receipt: Option<&Message>,
    ) -> Result<()> {
        if let Some(message) = receipt {
            anyhow::ensure!(
                message.message_id > 0
                    && message.chat.id == proof.chat_id
                    && message.message_thread_id.unwrap_or(0) == proof.message_thread_id,
                "foreign output receipt"
            );
        }
        let conn = self.conn.lock().expect("store mutex poisoned");
        let changed=conn.execute("UPDATE delivery_ops SET state=?3,receipt=?4 WHERE op_id=?1 AND proof=?2 AND state='sending' AND EXISTS(SELECT 1 FROM app_instance_lock WHERE key='main' AND instance_id=?5)",params![proof.op_id,serde_json::to_string(proof)?,if receipt.is_some(){"known"}else{"unknown"},receipt.map(|message|serde_json::json!({"message_id":message.message_id,"chat":{"id":message.chat.id,"type":message.chat.kind},"message_thread_id":message.message_thread_id}).to_string()),self.instance_id])?;
        anyhow::ensure!(
            changed == 1,
            "output receipt is not the current exact operation"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::SearchMode, models::TurnRequest};
    fn defaults(path: &Path) -> SessionDefaults {
        SessionDefaults {
            cwd: path.to_path_buf(),
            model: None,
            reasoning_effort: None,
            session_prompt: None,
            sandbox_mode: "read-only".into(),
            approval_policy: "never".into(),
            search_mode: SearchMode::Disabled,
            add_dirs: vec![],
        }
    }
    fn start(store: &Store, key: SessionKey, defaults: &SessionDefaults) -> i64 {
        let session = store.ensure_session(key, 100, defaults).unwrap();
        let turn = store
            .record_turn_started(
                session.id,
                &TurnRequest {
                    session_key: key,
                    from_user_id: 100,
                    prompt: "synthetic".into(),
                    runtime_instructions: None,
                    attachments: vec![],
                    review_mode: None,
                    override_search_mode: None,
                },
            )
            .unwrap();
        store
            .register_output(
                turn,
                session.id,
                &defaults.cwd.join(format!("archive-{turn}")),
            )
            .unwrap();
        turn
    }
    fn item(id: &str) -> OutputItem {
        OutputItem {
            thread: "provider-thread".into(),
            turn: "provider-turn".into(),
            item: id.into(),
            phase: "final_answer".into(),
            text: "identical text".into(),
        }
    }
    fn payload(key: SessionKey) -> serde_json::Value {
        serde_json::to_value(crate::telegram::SendMessage::html(
            key.chat_id,
            Some(key.thread_id),
            "identical text".into(),
        ))
        .unwrap()
    }
    fn message(key: SessionKey) -> Message {
        serde_json::from_value(serde_json::json!({"message_id":17,"chat":{"id":key.chat_id,"type":"private"},"message_thread_id":key.thread_id})).unwrap()
    }
    fn proof(op: Operation) -> DeliveryProof {
        match op {
            Operation::Send(proof) => *proof,
            _ => panic!("expected a fresh operation"),
        }
    }

    #[test]
    fn output_identity_dedup_is_per_item_not_text_and_rejects_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let defaults = defaults(dir.path());
        let store = Store::open(&dir.path().join("db"), &[100], &defaults).unwrap();
        let turn = start(&store, SessionKey::new(100, Some(7)), &defaults);
        assert!(store.retain_item(turn, &item("first")).unwrap());
        assert!(!store.retain_item(turn, &item("first")).unwrap());
        assert!(store.retain_item(turn, &item("second")).unwrap());
        let mut changed = item("first");
        changed.text.push('!');
        assert!(store.retain_item(turn, &changed).is_err());
        changed.item = "oversized".into();
        changed.text = "x".repeat(TEXT_QUOTA);
        assert!(store.retain_item(turn, &changed).is_err());
    }

    #[test]
    fn output_exact_receipt_and_unknown_survive_restart_scope_and_expiry_without_resubmit() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let defaults = defaults(&root);
        let db = root.join("db");
        let store = Store::open(&db, &[100], &defaults).unwrap();
        let key = SessionKey::new(100, Some(7));
        let turn = start(&store, key, &defaults);
        let known = proof(
            store
                .begin_output_operation(turn, key, &item("known"), 0, "sendMessage", &payload(key))
                .unwrap(),
        );
        let mut foreign = message(key);
        foreign.message_thread_id = Some(8);
        assert!(
            store
                .finish_output_operation(&known, Some(&foreign))
                .is_err()
        );
        store
            .finish_output_operation(&known, Some(&message(key)))
            .unwrap();
        let unknown = proof(
            store
                .begin_output_operation(
                    turn,
                    key,
                    &item("unknown"),
                    0,
                    "sendMessage",
                    &payload(key),
                )
                .unwrap(),
        );
        let other = SessionKey::new(100, Some(8));
        let other_turn = start(&store, other, &defaults);
        let separate = proof(
            store
                .begin_output_operation(
                    other_turn,
                    other,
                    &item("unknown"),
                    0,
                    "sendMessage",
                    &payload(other),
                )
                .unwrap(),
        );
        assert_ne!(unknown.op_id, separate.op_id);
        assert!(
            store
                .begin_output_operation(
                    turn,
                    other,
                    &item("known"),
                    0,
                    "sendMessage",
                    &payload(other)
                )
                .is_err()
        );
        store.output_execution_ended(turn).unwrap();
        store.output_execution_ended(other_turn).unwrap();
        drop(store);
        let store = Store::open(&db, &[100], &defaults).unwrap();
        assert!(
            matches!(store.begin_output_operation(turn,key,&item("known"),0,"sendMessage",&payload(key)).unwrap(),Operation::Known(m) if m.message_id==17)
        );
        assert!(matches!(
            store
                .begin_output_operation(
                    turn,
                    key,
                    &item("unknown"),
                    0,
                    "sendMessage",
                    &payload(key)
                )
                .unwrap(),
            Operation::Held
        ));
        assert!(
            store
                .finish_output_operation(&unknown, Some(&message(key)))
                .is_err()
        );
        store
            .conn
            .lock()
            .unwrap()
            .execute("UPDATE produced_outputs SET expires_at='2000'", [])
            .unwrap();
        store.expire_outputs().unwrap();
        assert!(matches!(
            store
                .begin_output_operation(
                    turn,
                    key,
                    &item("unknown"),
                    0,
                    "sendMessage",
                    &payload(key)
                )
                .unwrap(),
            Operation::Held
        ));
    }

    #[test]
    fn output_files_are_hashed_retained_and_expire_without_changing_provider_status_or_history() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let defaults = defaults(&root);
        let db = root.join("db");
        let store = Store::open(&db, &[100], &defaults).unwrap();
        let key = SessionKey::new(100, Some(7));
        let turn = start(&store, key, &defaults);
        let out = root.join("out");
        fs::create_dir(&out).unwrap();
        fs::write(out.join("answer.txt"), "produced").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("/etc/hostname", out.join("not-an-artifact")).unwrap();
        store
            .output_provider_terminal(turn, "provider-thread", "provider-turn", "completed")
            .unwrap();
        let archive = store.retain_files(turn, &out).unwrap();
        fs::remove_dir_all(&out).unwrap();
        store.record_turn_finished(turn, "failed", None).unwrap();
        assert_eq!(
            store.turn_status(turn).unwrap().as_deref(),
            Some("completed")
        );
        assert_eq!(
            fs::read_to_string(archive.path().join("answer.txt")).unwrap(),
            "produced"
        );
        assert!(!archive.path().join("not-an-artifact").exists());
        let manifest: String = store
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT manifest FROM produced_outputs WHERE turn_id=?1",
                [turn],
                |r| r.get(0),
            )
            .unwrap();
        assert!(manifest.contains(&format!("{:x}", Sha256::digest(b"produced"))));
        let before: Vec<(String, Option<String>, String)> = store
            .conn
            .lock()
            .unwrap()
            .prepare("SELECT status,assistant_text,completed_at FROM turns")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        drop(store);
        let store = Store::open(&db, &[100], &defaults).unwrap();
        let after: Vec<(String, Option<String>, String)> = store
            .conn
            .lock()
            .unwrap()
            .prepare("SELECT status,assistant_text,completed_at FROM turns")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            before, after,
            "additive migration/recovery must preserve historical terminal rows"
        );
        store
            .conn
            .lock()
            .unwrap()
            .execute("UPDATE produced_outputs SET expires_at='2000'", [])
            .unwrap();
        store.expire_outputs().unwrap();
        assert!(!archive.path().exists());
        assert_eq!(
            store.turn_status(turn).unwrap().as_deref(),
            Some("completed")
        );
    }
    #[test]
    fn rejected_operation_gets_a_new_revision_but_unknown_and_method_changes_cannot_retry() {
        let dir = tempfile::tempdir().unwrap();
        let defaults = defaults(dir.path());
        let store = Store::open(&dir.path().join("db"), &[100], &defaults).unwrap();
        let key = SessionKey::new(100, Some(7));
        let turn = start(&store, key, &defaults);
        let first = proof(
            store
                .begin_output_operation(turn, key, &item("rate"), 0, "sendMessage", &payload(key))
                .unwrap(),
        );
        store.reject_output_operation(&first).unwrap();
        let second = proof(
            store
                .begin_output_operation(turn, key, &item("rate"), 0, "sendMessage", &payload(key))
                .unwrap(),
        );
        assert_ne!(first.op_id, second.op_id);
        assert_eq!(second.revision, 1);
        assert!(
            store
                .begin_output_operation(
                    turn,
                    key,
                    &item("rate"),
                    0,
                    "editMessageText",
                    &payload(key)
                )
                .is_err()
        );
        store.finish_output_operation(&second, None).unwrap();
        assert!(store.reject_output_operation(&second).is_err());
        assert!(matches!(
            store
                .begin_output_operation(turn, key, &item("rate"), 0, "sendMessage", &payload(key))
                .unwrap(),
            Operation::Held
        ));
    }

    #[test]
    fn file_quota_is_explicit_and_missing_review_identity_is_not_invented() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let defaults = defaults(&root);
        let store = Store::open(&root.join("db"), &[100], &defaults).unwrap();
        let key = SessionKey::new(100, Some(7));
        let turn = start(&store, key, &defaults);
        let out = root.join("out");
        fs::create_dir(&out).unwrap();
        fs::write(out.join("answer.txt"), "bounded").unwrap();
        fs::File::create(out.join("oversized.bin"))
            .unwrap()
            .set_len(FILE_QUOTA + 1)
            .unwrap();
        let archive = store.retain_files(turn, &out).unwrap();
        assert_eq!(
            fs::read_to_string(archive.path().join("answer.txt")).unwrap(),
            "bounded"
        );
        assert!(!archive.path().join("oversized.bin").exists());
        let state: String = store
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT retention_state FROM produced_outputs WHERE turn_id=?1",
                [turn],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(state, "quota_exceeded");
        store
            .output_review_completed(turn, Some("genuine-review-thread"))
            .unwrap();
        let review = store.artifact_item(turn, "answer.txt").unwrap();
        assert_eq!(review.thread, "genuine-review-thread");
        assert!(review.turn.is_empty());
        let manifest = store.artifact_manifest(turn, "answer.txt").unwrap();
        assert_eq!(manifest.sha256, format!("{:x}", Sha256::digest(b"bounded")));
    }
    #[test]
    fn structured_failure_diagnostic_is_private_durable_state_not_human_output() {
        let dir = tempfile::tempdir().unwrap();
        let defaults = defaults(dir.path());
        let store = Store::open(&dir.path().join("db"), &[100], &defaults).unwrap();
        let turn = start(&store, SessionKey::new(100, Some(7)), &defaults);
        let diagnostic = "provider held | code -12345 | {\"private_contract\":\"diagnostic-only\"}";
        store.record_output_diagnostic(turn, diagnostic).unwrap();
        let stored: String = store
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT execution_diagnostic FROM produced_outputs WHERE turn_id=?1",
                [turn],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(stored, diagnostic);
        assert!(
            !crate::codex::user_failure_message(&anyhow!(diagnostic)).contains("private_contract")
        );
    }
    #[cfg(unix)]
    #[test]
    fn source_boundary_hold_preserves_completed_and_expiry_rejects_archive_parent_link() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let defaults = defaults(&root);
        let store = Store::open(&root.join("db"), &[100], &defaults).unwrap();
        let turn = start(&store, SessionKey::new(100, Some(7)), &defaults);
        let source = root.join("source");
        let out = source.join("out");
        fs::create_dir_all(&out).unwrap();
        fs::write(out.join("answer"), "owned").unwrap();
        store.register_output_source(turn, &source).unwrap();
        store
            .output_provider_terminal(turn, "thread", "turn", "completed")
            .unwrap();
        let outside = root.join("outside");
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("canary"), "private fixture").unwrap();
        fs::rename(&out, source.join("saved-output")).unwrap();
        symlink(&outside, &out).unwrap();
        assert!(store.retain_files(turn, &out).is_err());
        store.record_turn_finished(turn, "failed", None).unwrap();
        assert_eq!(
            store.turn_status(turn).unwrap().as_deref(),
            Some("completed")
        );
        assert!(source.join("saved-output/answer").exists());
        let outside_archive = outside.join("archive");
        fs::create_dir(&outside_archive).unwrap();
        let archive_canary = outside_archive.join("canary");
        fs::write(&archive_canary, "private archive fixture").unwrap();
        let archive_parent = root.join("archive-parent");
        symlink(&outside, &archive_parent).unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE produced_outputs SET archive_path=?2,expires_at='2000' WHERE turn_id=?1",
                params![turn, archive_parent.join("archive").to_string_lossy()],
            )
            .unwrap();
        assert!(store.expire_outputs().is_err());
        assert!(source.exists());
        assert_eq!(
            fs::read_to_string(outside.join("canary")).unwrap(),
            "private fixture"
        );
        assert_eq!(
            fs::read_to_string(&archive_canary).unwrap(),
            "private archive fixture"
        );
        assert_eq!(
            store.turn_status(turn).unwrap().as_deref(),
            Some("completed")
        );
    }
}
