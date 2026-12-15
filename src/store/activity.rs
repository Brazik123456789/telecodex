//! Immutable per-Send identities; current UI pointers are independently retired.
use super::*;
use crate::activity_send::ActivitySendProof;
use crate::telegram::Message;

impl Store {
    pub(super) fn init_activity_send_schema(&self) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        conn.pragma_update(None, "synchronous", "FULL")?;
        add_column_if_missing(&conn, "turns", "instance_id", "TEXT")?;
        add_column_if_missing(&conn, "activity_messages", "op_id", "TEXT")?;
        // No cascading FK: pointer cleanup or history recovery cannot erase an
        // uncertain send's identity. No payload/user text is retained here.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS activity_send_ops(
            op_id TEXT PRIMARY KEY, session_id INTEGER NOT NULL, turn_id INTEGER NOT NULL,
            instance_id TEXT NOT NULL, chat_id INTEGER NOT NULL, thread_id INTEGER NOT NULL,
            payload_sha256 TEXT NOT NULL, state TEXT NOT NULL,
            message_id INTEGER, created_at TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS activity_send_turn ON activity_send_ops(turn_id,state);",
        )?;
        Ok(())
    }

    pub(super) fn recover_activity_send_ops(&self) -> Result<()> {
        self.conn.lock().expect("store mutex poisoned").execute(
            "UPDATE activity_send_ops SET state='unknown' WHERE state='sending' AND instance_id!=?1",
            [&self.instance_id],
        )?;
        Ok(())
    }

    pub fn begin_activity_send(
        &self,
        turn_id: i64,
        key: SessionKey,
        digest: &str,
    ) -> Result<ActivitySendProof> {
        anyhow::ensure!(
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
            "invalid activity payload digest"
        );
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let session_id: i64 = tx.query_row(
            "SELECT s.id FROM turns t JOIN sessions s ON s.id=t.session_id
             JOIN app_instance_lock l ON l.key='main' AND l.instance_id=t.instance_id
             WHERE t.id=?1 AND t.status='running' AND t.instance_id=?2 AND s.chat_id=?3 AND s.thread_id=?4",
            params![turn_id,self.instance_id,key.chat_id,key.thread_id], |r| r.get(0))?;
        let blocked: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM activity_send_ops WHERE turn_id=?1 AND state IN ('sending','unknown'))
             OR EXISTS(SELECT 1 FROM activity_messages WHERE turn_id=?1)", [turn_id], |r| r.get(0))?;
        anyhow::ensure!(
            !blocked,
            "activity chain already has a current or uncertain send"
        );
        let proof = ActivitySendProof {
            schema: 1,
            op_id: Uuid::now_v7().to_string(),
            session_id,
            turn_id,
            native_instance_id: self.instance_id.clone(),
            payload_sha256: digest.to_string(),
        };
        tx.execute("INSERT INTO activity_send_ops(op_id,session_id,turn_id,instance_id,chat_id,thread_id,payload_sha256,state,created_at)
            VALUES(?1,?2,?3,?4,?5,?6,?7,'sending',?8)",
            params![proof.op_id,session_id,turn_id,self.instance_id,key.chat_id,key.thread_id,digest,now_string()])?;
        tx.execute("INSERT INTO activity_messages(turn_id,chat_id,thread_id,state,op_id) VALUES(?1,?2,?3,'sending',?4)",
            params![turn_id,key.chat_id,key.thread_id,proof.op_id])?;
        tx.commit()?;
        Ok(proof)
    }

    pub fn activity_send_receipt(
        &self,
        proof: &ActivitySendProof,
        message: &Message,
    ) -> Result<()> {
        anyhow::ensure!(message.message_id > 0, "invalid activity message receipt");
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let changed = tx.execute("UPDATE activity_send_ops SET state='known',message_id=?7
            WHERE op_id=?1 AND session_id=?2 AND turn_id=?3 AND instance_id=?4 AND payload_sha256=?5 AND state='sending'
            AND chat_id=?6 AND thread_id=?8
            AND EXISTS(SELECT 1 FROM activity_messages a JOIN turns t ON t.id=a.turn_id JOIN sessions s ON s.id=t.session_id
              JOIN app_instance_lock l ON l.key='main' AND l.instance_id=?4
              WHERE a.op_id=?1 AND a.turn_id=?3 AND a.state='sending' AND a.chat_id=?6 AND a.thread_id=?8
              AND t.instance_id=?4 AND s.id=?2 AND s.chat_id=?6 AND s.thread_id=?8)",
            params![proof.op_id,proof.session_id,proof.turn_id,proof.native_instance_id,proof.payload_sha256,
                message.chat.id,message.message_id,message.message_thread_id.unwrap_or(0)])?;
        anyhow::ensure!(
            changed == 1 && proof.schema == 1 && proof.native_instance_id == self.instance_id,
            "activity receipt is not the current exact operation"
        );
        let changed = tx.execute("UPDATE activity_messages SET state='known',message_id=?2 WHERE op_id=?1 AND state='sending'",
            params![proof.op_id,message.message_id])?;
        anyhow::ensure!(changed == 1, "activity pointer receipt unavailable");
        tx.commit()?;
        Ok(())
    }

    /// Only positively undispatched or explicitly rate-rejected attempts can be
    /// retired for another attempt. Unknown blocks this turn even after clear.
    pub fn activity_send_outcome(&self, proof: &ActivitySendProof, state: &str) -> Result<()> {
        anyhow::ensure!(
            matches!(state, "unknown" | "rejected" | "aborted"),
            "invalid activity outcome"
        );
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let changed = tx.execute(
            "UPDATE activity_send_ops SET state=?6 WHERE op_id=?1 AND session_id=?2 AND turn_id=?3
            AND instance_id=?4 AND payload_sha256=?5 AND state='sending'
            AND EXISTS(SELECT 1 FROM app_instance_lock WHERE key='main' AND instance_id=?4)",
            params![
                proof.op_id,
                proof.session_id,
                proof.turn_id,
                self.instance_id,
                proof.payload_sha256,
                state
            ],
        )?;
        anyhow::ensure!(
            changed == 1 && proof.native_instance_id == self.instance_id && proof.schema == 1,
            "activity outcome unavailable"
        );
        if state == "unknown" {
            tx.execute("UPDATE activity_messages SET state='unknown' WHERE turn_id=?1 AND op_id=?2 AND state='sending'", params![proof.turn_id,proof.op_id])?;
        } else {
            tx.execute(
                "DELETE FROM activity_messages WHERE turn_id=?1 AND op_id=?2 AND state='sending'",
                params![proof.turn_id, proof.op_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn retire_activity_anchor(
        &self,
        turn_id: i64,
        key: SessionKey,
        message: i64,
    ) -> Result<()> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let changed = conn.execute("DELETE FROM activity_messages WHERE turn_id=?1 AND chat_id=?2 AND thread_id=?3 AND message_id=?4 AND state='known'
            AND EXISTS(SELECT 1 FROM activity_send_ops o JOIN app_instance_lock l ON l.key='main' AND l.instance_id=o.instance_id
                WHERE o.op_id=activity_messages.op_id AND o.turn_id=?1 AND o.instance_id=?5 AND o.state='known' AND o.message_id=?4 AND o.chat_id=?2 AND o.thread_id=?3)",
            params![turn_id,key.chat_id,key.thread_id,message,self.instance_id])?;
        anyhow::ensure!(
            changed == 1,
            "activity anchor is not the current known receipt"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::SearchMode, models::TurnRequest};

    fn setup() -> (tempfile::TempDir, Store, SessionKey, i64, SessionDefaults) {
        let dir = tempfile::tempdir().unwrap();
        let defaults = SessionDefaults {
            cwd: dir.path().to_path_buf(),
            model: None,
            reasoning_effort: None,
            session_prompt: None,
            sandbox_mode: "read-only".into(),
            approval_policy: "never".into(),
            search_mode: SearchMode::Disabled,
            add_dirs: vec![],
        };
        let store = Store::open(&dir.path().join("native.sqlite"), &[100], &defaults).unwrap();
        let key = SessionKey::new(-11, Some(7));
        let session = store.ensure_session(key, 100, &defaults).unwrap();
        let turn = start(&store, session.id, key);
        (dir, store, key, turn, defaults)
    }
    fn start(store: &Store, session: i64, key: SessionKey) -> i64 {
        store
            .record_turn_started(
                session,
                &TurnRequest {
                    session_key: key,
                    from_user_id: 100,
                    prompt: "synthetic input".into(),
                    runtime_instructions: None,
                    attachments: vec![],
                    review_mode: None,
                    override_search_mode: None,
                },
            )
            .unwrap()
    }
    fn receipt(id: i64) -> Message {
        serde_json::from_value(serde_json::json!({"message_id":id,"chat":{"id":-11,"type":"supergroup"},"message_thread_id":7})).unwrap()
    }
    fn state(store: &Store, op: &str) -> (String, Option<i64>) {
        store
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT state,message_id FROM activity_send_ops WHERE op_id=?1",
                [op],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
    }

    #[test]
    fn activity_send_known_receipt_is_exact_and_old_receipt_cannot_attach_to_reanchor() {
        let (_dir, store, key, turn, _) = setup();
        let first = store
            .begin_activity_send(turn, key, &"a".repeat(64))
            .unwrap();
        let mut foreign = receipt(11);
        foreign.message_thread_id = Some(8);
        assert!(store.activity_send_receipt(&first, &foreign).is_err());
        assert_eq!(state(&store, &first.op_id), ("sending".into(), None));
        store.activity_send_receipt(&first, &receipt(11)).unwrap();
        assert!(store.activity_send_receipt(&first, &receipt(12)).is_err());
        assert!(store.retire_activity_anchor(turn, key, 12).is_err());
        store.retire_activity_anchor(turn, key, 11).unwrap();
        let replacement = store
            .begin_activity_send(turn, key, &"b".repeat(64))
            .unwrap();
        assert_ne!(replacement.op_id, first.op_id);
        assert!(store.activity_send_receipt(&first, &receipt(11)).is_err());
        assert_eq!(state(&store, &replacement.op_id), ("sending".into(), None));
        let mut changed = replacement.clone();
        changed.payload_sha256 = "c".repeat(64);
        assert!(store.activity_send_receipt(&changed, &receipt(12)).is_err());
        store
            .activity_send_receipt(&replacement, &receipt(12))
            .unwrap();
        store.activity_clear(turn).unwrap();
        assert_eq!(state(&store, &first.op_id), ("known".into(), Some(11)));
        assert_eq!(
            state(&store, &replacement.op_id),
            ("known".into(), Some(12))
        );
    }

    #[test]
    fn activity_send_unknown_survives_pointer_clear_and_reopen_without_blocking_a_new_turn() {
        let (dir, store, key, turn, defaults) = setup();
        let first = store
            .begin_activity_send(turn, key, &"a".repeat(64))
            .unwrap();
        store.activity_send_outcome(&first, "unknown").unwrap();
        store.activity_clear(turn).unwrap();
        assert!(
            store
                .begin_activity_send(turn, key, &"b".repeat(64))
                .is_err()
        );
        let session = store.get_session(key).unwrap().unwrap();
        let next = start(&store, session.id, key);
        let interrupted = store
            .begin_activity_send(next, key, &"b".repeat(64))
            .unwrap();
        drop(store);
        let reopened = Store::open(&dir.path().join("native.sqlite"), &[100], &defaults).unwrap();
        assert_eq!(state(&reopened, &first.op_id), ("unknown".into(), None));
        assert_eq!(
            state(&reopened, &interrupted.op_id),
            ("unknown".into(), None)
        );
        assert!(
            reopened
                .activity_send_receipt(&interrupted, &receipt(21))
                .is_err()
        );
        // A previous instance's running turn is not proof of a current operation.
        assert!(
            reopened
                .begin_activity_send(next, key, &"c".repeat(64))
                .is_err()
        );
        let fresh = start(&reopened, session.id, key);
        assert!(
            reopened
                .begin_activity_send(fresh, key, &"d".repeat(64))
                .is_ok()
        );
    }

    #[test]
    fn activity_send_positive_no_write_retirement_uses_a_new_id_and_unknown_cannot_be_reclassified()
    {
        let (_dir, store, key, turn, _) = setup();
        let aborted = store
            .begin_activity_send(turn, key, &"a".repeat(64))
            .unwrap();
        store.activity_send_outcome(&aborted, "aborted").unwrap();
        let rejected = store
            .begin_activity_send(turn, key, &"a".repeat(64))
            .unwrap();
        assert_ne!(rejected.op_id, aborted.op_id);
        store.activity_send_outcome(&rejected, "rejected").unwrap();
        let uncertain = store
            .begin_activity_send(turn, key, &"a".repeat(64))
            .unwrap();
        store.activity_send_outcome(&uncertain, "unknown").unwrap();
        assert!(store.activity_send_outcome(&uncertain, "aborted").is_err());
        assert!(
            store
                .activity_send_receipt(&uncertain, &receipt(31))
                .is_err()
        );
        assert!(
            store
                .begin_activity_send(turn, key, &"a".repeat(64))
                .is_err()
        );
    }
}
